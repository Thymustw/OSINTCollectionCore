//! Capability conformance。adapter crate 的整合測試呼叫這些函式，針對真實後端驗證契約。
//!
//! 關聯式測試用 UUID v7 當資料，不 TRUNCATE 共用表。
//! OpenSearch / S3 測試必須先通過 [`verify_not_opencti_search`] / [`verify_not_opencti_s3`]。
//!
//! 共用開發 Postgres 上，測試建立的 connector 預設 `enabled=false`。只有驗證
//! `list_enabled_connectors`／enabled 過濾／PATCH enabled 時才打開，而且 Postgres
//! 測試必須用 `storage_postgres::DisableConnectorsOnDrop`（Drop 在 panic 時仍會
//! 停用）。SQLite conformance 用一次性檔案，不需要 guard。守門測試：
//! `no_stale_enabled_scheduled_test_connectors`。

use std::collections::BTreeSet;
use std::env;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{NaiveDate, TimeZone, Utc};
use core_model::{
    AbsorberSnapshot, AiRun, Candidate, CandidateEvidence, CandidateStatus, CandidateType,
    Collection, CollectionBudget, Connector, Document, DocumentType, DuplicateGroup, Embedding,
    EmbeddingTarget, Entity, EntityAlias, EntityExtraction, EntityIdentifier, EntityType, Event,
    FailedEvent, Job, JobStatus, MergeHistory, MergedRelationship, NetworkRule, Provenance,
    RawEvidence, Relationship, RelationshipEvidence, RelationshipType, RepointedReference,
    ResolutionCandidate, ResolutionStatus, Seed, SeedOrigin, SeedType, Source, SourceType,
};
use serde_json::{Value, json};
use url::Url;
use uuid::Uuid;

use crate::chunks::{ChunkStore, DocumentChunk, chunk_id};
use crate::cooccurrence::{
    ChunkEntity, ChunkEntitySource, ChunkEntityStore, DocumentMapping, EntityPair, MappingDelta,
    MappingState,
};
use crate::error::StorageError;
#[cfg(feature = "test-support")]
use crate::outbox::{EventOutboxTestSupport, OutboxEvent};
// 只有 test-support 的 outbox 契約用到；不加 cfg 時單獨 `-p` 檢查會報 unused import。
#[cfg(feature = "test-support")]
use crate::traits::CanonicalWriteStore;
use crate::traits::{
    CO_OCCURS_WITH, CanonicalStore, CheckpointUpdate, ConnectorRunStateUpdate, EmbeddedStore,
    GraphEdge, GraphNode, GraphPattern, GraphQuery, GraphStore, GraphTraversalOptions,
    JobPurgeFilter, KeyValueStore, ObjectStore, ProjectionCheckpoint, ProjectionStore,
    RECLAIM_ORPHAN_COLLECT_JOB_ERROR, RECLAIM_ORPHAN_JOB_ERROR, RebuildState, RebuildStatus,
    RelationalStore, SearchDocument, SearchQuery, SearchStore, StructuredSearch,
    TransactionalStore,
};

/// 從 workspace 根目錄載入 `.env`（若存在）。已設定的環境變數不被覆蓋。
pub fn load_workspace_dotenv() {
    if let Some(root) = find_workspace_root() {
        let path = root.join(".env");
        if path.is_file() {
            let _ = dotenvy::from_path(&path);
        }
    }
}

/// 由 `CARGO_MANIFEST_DIR` 往上找含 `config/default.toml` 的目錄。
#[must_use]
pub fn find_workspace_root() -> Option<PathBuf> {
    let mut dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    loop {
        if dir.join("config/default.toml").is_file() {
            return Some(dir);
        }
        if !dir.pop() {
            return None;
        }
    }
}

/// 測試用環境變數。缺值時回傳可讀錯誤，指出要設哪個變數。
pub fn required_env(name: &str) -> Result<String, StorageError> {
    env::var(name).map_err(|_| StorageError::Configuration {
        message: format!(
            "環境變數 `{name}` 未設定。請在 repo 根目錄放 `.env`（可從 `.env.example` 複製），並確認 OpenSearch 用 19200、SeaweedFS 用 8333，不要連到主機 9200 的其他堆疊"
        ),
    })
}

/// 只有本機開發機（同時跑 OpenCTI，9200 canonical 埠被占走）才需要開嚴格埠號檢查。
/// 設 `OSINT_STRICT_PORT_ISOLATION=1`（已寫在本機 `.env`，不進版本庫）才會擋 OpenSearch
/// 的 9200；S3／SeaweedFS 目前不擋任何埠（8333 無已知衝突）。
/// CI 或其他沒有這個埠衝突的機器不要設這個變數，9200 在那裡通常就是我們自己的 OpenSearch。
///
/// 這條規則原本寫死「9200/9000 一律拒絕」，在 GitHub Actions 的第一次 CI run 上就直接把
/// 我們自己乾淨的 OpenSearch/物件儲存（canonical 埠,沒有 OpenCTI 衝突）誤判成 OpenCTI 擋下來——
/// 埠號在不同環境代表不同東西,不能寫死。真正該信任的是連線後的身分驗證
/// （見 [`assert_opensearch_identity`]),埠號檢查只在已知有衝突的這台機器上當額外防線。
fn strict_port_isolation_enabled() -> bool {
    env::var("OSINT_STRICT_PORT_ISOLATION")
        .map(|v| v == "1")
        .unwrap_or(false)
}

/// 驗證 URL 格式正確；只有在本機開了 `OSINT_STRICT_PORT_ISOLATION` 時才額外擋 9200
/// （本機的 OpenCTI Elasticsearch）。實際的服務身分一律以 [`assert_opensearch_identity`] 為準。
pub fn verify_not_opencti_search(url: &str) -> Result<Url, StorageError> {
    let parsed = Url::parse(url).map_err(|err| StorageError::Configuration {
        message: format!("OPENSEARCH_URL `{url}` 不是合法 URL：{err}"),
    })?;
    if strict_port_isolation_enabled() && parsed.port_or_known_default() == Some(9200) {
        return Err(StorageError::Configuration {
            message: format!(
                "OPENSEARCH_URL `{url}` 指向埠 9200。本機 9200 是 OpenCTI Elasticsearch，不是 osint-core-opensearch-1。請改成 http://127.0.0.1:19200"
            ),
        });
    }
    Ok(parsed)
}

/// 驗證 S3 endpoint URL 格式正確。
///
/// 歷史：這個函式原本在 `OSINT_STRICT_PORT_ISOLATION=1` 時擋埠 9000
/// （本機的 OpenCTI MinIO）。2026-09 物件儲存從 MinIO 換成 SeaweedFS 後，
/// S3 埠改為 8333——目前沒有已知的 8333 衝突可擋，所以嚴格模式下也不拒絕
/// 任何 S3 埠。函式骨架保留，之後若真的出現 8333 衝突，在這裡加判斷。
///
/// 「MinIO 沒有等同 [`assert_opensearch_identity`] 的身分驗證 API」這句話
/// 對 SeaweedFS 依然成立：S3 gateway 的 `GET /status` 同樣不驗證身分、
/// 固定回 200，不能拿來當「連到的是不是我們自己的 SeaweedFS」的證明。
pub fn verify_not_opencti_s3(endpoint: &str) -> Result<Url, StorageError> {
    let parsed = Url::parse(endpoint).map_err(|err| StorageError::Configuration {
        message: format!("S3_ENDPOINT `{endpoint}` 不是合法 URL：{err}"),
    })?;
    // 目前無對象可擋。SeaweedFS 用 8333，本機沒有已知衝突
    // （OpenCTI MinIO 仍佔 9000，但本專案已不再使用該埠）。
    // 舊的「嚴格模式擋 9000」已拿掉——擋了也不保護任何東西，反而會讓
    // 誤設 S3_ENDPOINT=http://127.0.0.1:9000 的人看到過期的「請改成 19000」建議。
    // 若未來 8333 也被佔用，在 `strict_port_isolation_enabled()` 為 true 時於這裡加入判斷。
    Ok(parsed)
}

/// 檢查 GET `/` 回應確實是 OpenSearch，且不是 Elasticsearch。
pub fn assert_opensearch_identity(cluster_json: &serde_json::Value) -> Result<(), StorageError> {
    let tagline = cluster_json
        .get("tagline")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let distribution = cluster_json
        .pointer("/version/distribution")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    if tagline.contains("You Know, for Search")
        || distribution.eq_ignore_ascii_case("elasticsearch")
    {
        return Err(StorageError::Configuration {
            message: format!(
                "連到的是 Elasticsearch（tagline={tagline:?}），不是 osint-core OpenSearch。請改用埠 19200"
            ),
        });
    }
    if !distribution.eq_ignore_ascii_case("opensearch") && !tagline.contains("OpenSearch") {
        return Err(StorageError::Configuration {
            message: format!(
                "無法確認是 OpenSearch（distribution={distribution:?}, tagline={tagline:?}）。拒絕繼續，以免寫到錯誤叢集"
            ),
        });
    }
    Ok(())
}

fn fixture_ts() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 9, 10, 12, 0, 0).unwrap()
}

/// 關聯式 CRUD + Raw Evidence 不可變。
///
/// 中間會暫時寫入 `enabled=true` 的 connector 以驗證 `list_enabled_connectors`。
/// Postgres 測試請改呼叫 [`assert_relational_round_trip_with_enabled_hook`]，
/// 把 id 交給 `DisableConnectorsOnDrop`——函式結尾的停用在 panic 時不會跑。
pub async fn assert_relational_round_trip<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    assert_relational_round_trip_with_enabled_hook(store, |_| {}).await
}

/// 同 [`assert_relational_round_trip`]，在寫入 enabled connector 之後呼叫 `on_enabled`。
pub async fn assert_relational_round_trip_with_enabled_hook<S, F>(
    store: &S,
    mut on_enabled: F,
) -> Result<(), StorageError>
where
    S: RelationalStore,
    F: FnMut(Uuid),
{
    store.health().await?;

    let source = Source {
        id: Uuid::now_v7(),
        name: "conformance-rss".into(),
        source_type: SourceType::Rss,
        platform: Some("nvd".into()),
        base_url: Some("https://example.invalid/rss".into()),
        description: Some("conformance".into()),
        language: Some("en".into()),
        country: Some("US".into()),
        enabled: true,
        collection_policy: json!({"interval": "15m"}),
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
        last_seen: Some(fixture_ts()),
    };
    store.put_source(&source).await?;
    let got = store
        .get_source(source.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛寫入的 source 讀不到".into(),
        })?;
    assert_eq_debug("source", &source, &got);
    // 共用表裡有其他測試同時寫入的列，不能假設「剛寫入的一定在第一頁」。
    // 改用 cursor = id+1：strictly-less-than 之下，第一筆必定就是這筆。
    let listed = store.list_sources(Some(next_uuid(source.id)), 10).await?;
    assert_cursor_page("list_sources", source.id, listed.iter().map(|i| i.id))?;
    // cursor 是 strictly-less-than：用自己的 id 當 cursor 就不該再看到自己。
    if store
        .list_sources(Some(source.id), 10)
        .await?
        .iter()
        .any(|item| item.id == source.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_sources 的 cursor 應嚴格小於 after，自己不該再出現".into(),
        });
    }
    // limit 必須真的限制筆數，且 0 被夾成 1（不可變成無界查詢）。
    let clamped = store.list_sources(None, 0).await?;
    if clamped.len() != 1 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_sources(limit=0) 應夾成 1 筆，實際 {} 筆。limit 沒有被夾住等於無界查詢",
                clamped.len()
            ),
        });
    }

    let rule = NetworkRule {
        id: Uuid::now_v7(),
        source_id: source.id,
        cidr_or_host: "10.1.2.0/24".into(),
        ports: Some(vec![443]),
        reason: "conformance private API".into(),
        approved_by: "operator@example.invalid".into(),
        expires_at: None,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    store.put_network_rule(&rule).await?;
    let got = store
        .get_network_rule(rule.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛寫入的 network_rule 讀不到".into(),
        })?;
    assert_eq_debug("network_rule", &rule, &got);
    let listed = store.list_network_rules(source.id).await?;
    if listed.len() != 1 || listed[0] != rule {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_network_rules 應回 1 筆相符規則，實際 {} 筆",
                listed.len()
            ),
        });
    }
    if !store.delete_network_rule(rule.id).await? {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "delete_network_rule 應刪到剛寫入的規則".into(),
        });
    }
    if store.get_network_rule(rule.id).await?.is_some() {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "刪除後 get_network_rule 仍讀得到".into(),
        });
    }

    let connector = Connector {
        id: Uuid::now_v7(),
        source_id: source.id,
        name: "conformance-connector".into(),
        connector_type: "rss".into(),
        version: "0.1.0".into(),
        enabled: true,
        configuration: json!({"url": "https://example.invalid/rss"}),
        credential_reference: Some("env:NVD_TOKEN".into()),
        schedule: Some("*/15 * * * *".into()),
        rate_limit: json!({"rps": 1}),
        timeout: json!({"connect_ms": 5000}),
        proxy_reference: None,
        checkpoint: json!({"etag": "abc"}),
        last_run: Some(fixture_ts()),
        last_success: Some(fixture_ts()),
        status: "idle".into(),
        error_count: 0,
    };
    store.put_connector(&connector).await?;
    on_enabled(connector.id);
    let got = store
        .get_connector(connector.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛寫入的 connector 讀不到".into(),
        })?;
    assert_eq_debug("connector", &connector, &got);
    let enabled = store.list_enabled_connectors().await?;
    if !enabled.iter().any(|item| item.id == connector.id) {
        return Err(StorageError::NotFound {
            message: "剛寫入且 enabled 的 connector 沒有出現在 list_enabled_connectors".into(),
        });
    }
    // 驗證完立刻停用：conformance 跑在共用開發 DB，留下 enabled=true
    // 會被 collector 排程（2026-10-13 log 洪水）。後續只當 FK 用，不需排程。
    let mut disable_after_list = connector.clone();
    disable_after_list.enabled = false;
    store.put_connector(&disable_after_list).await?;
    let listed = store
        .list_connectors(Some(next_uuid(connector.id)), 10)
        .await?;
    assert_cursor_page("list_connectors", connector.id, listed.iter().map(|i| i.id))?;
    // list_connectors 必須含停用的 connector——這正是它和 list_enabled_connectors 的差別。
    let mut disabled = connector.clone();
    disabled.id = Uuid::now_v7();
    disabled.name = "conformance-connector-disabled".into();
    disabled.enabled = false;
    store.put_connector(&disabled).await?;
    let listed = store
        .list_connectors(Some(next_uuid(disabled.id)), 10)
        .await?;
    assert_cursor_page("list_connectors", disabled.id, listed.iter().map(|i| i.id))?;
    if store
        .list_enabled_connectors()
        .await?
        .iter()
        .any(|item| item.id == disabled.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "停用的 connector 不該出現在 list_enabled_connectors".into(),
        });
    }

    let collection = Collection {
        id: Uuid::now_v7(),
        workspace_id: None,
        name: "conformance-collection".into(),
        description: Some("phase2".into()),
        status: "active".into(),
        priority: 3,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    store.put_collection(&collection).await?;
    let listed = store
        .list_collections(Some(next_uuid(collection.id)), 10)
        .await?;
    assert_cursor_page(
        "list_collections",
        collection.id,
        listed.iter().map(|i| i.id),
    )?;
    store
        .link_collection_source(collection.id, source.id)
        .await?;
    store
        .link_collection_connector(collection.id, connector.id)
        .await?;

    let evidence = RawEvidence {
        id: Uuid::now_v7(),
        source_id: source.id,
        connector_id: connector.id,
        external_id: Some("CVE-2026-0001".into()),
        source_url: "https://example.invalid/cve".into(),
        retrieved_at: fixture_ts(),
        content_type: Some("text/xml".into()),
        mime_type: Some("application/xml".into()),
        content_length: Some(2048),
        sha256: "a".repeat(64),
        storage_path: "s3://raw-evidence/ab/cd".into(),
        http_status: Some(200),
        http_headers: json!({"etag": "1"}),
        metadata: json!({"feed": "nvd"}),
        collector_version: "0.1.0".into(),
    };
    store
        .insert_raw_evidence(&evidence, &[collection.id])
        .await?;
    let got = store
        .get_raw_evidence(evidence.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛寫入的 raw_evidence 讀不到".into(),
        })?;
    assert_eq_debug("raw_evidence", &evidence, &got);

    let again = store.insert_raw_evidence(&evidence, &[collection.id]).await;
    match again {
        Err(StorageError::Conflict { .. }) => {}
        other => {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "重複 insert_raw_evidence 應回 Conflict，實際是 {other:?}。Raw Evidence 必須不可變"
                ),
            });
        }
    }

    let listed = store
        .list_raw_evidence(Some(next_uuid(evidence.id)), 10)
        .await?;
    assert_cursor_page(
        "list_raw_evidence",
        evidence.id,
        listed.iter().map(|i| i.id),
    )?;
    let by_source = store
        .list_raw_evidence_by_source(source.id, Some(next_uuid(evidence.id)), 10)
        .await?;
    assert_cursor_page(
        "list_raw_evidence_by_source",
        evidence.id,
        by_source.iter().map(|i| i.id),
    )?;
    if by_source.iter().any(|item| item.source_id != source.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_raw_evidence_by_source 回了不屬於該 source 的列".into(),
        });
    }
    // 換一個不存在的 source id 必須是空結果，不能退化成「全部列出」。
    if !store
        .list_raw_evidence_by_source(Uuid::now_v7(), None, 10)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_raw_evidence_by_source 用不存在的 source_id 應回空頁".into(),
        });
    }

    let document = Document {
        id: Uuid::now_v7(),
        object_type: DocumentType::Advisory,
        schema_version: "1.0".into(),
        title: Some("CVE-2026-0001".into()),
        body: Some("body".into()),
        summary: None,
        language: Some("en".into()),
        author: None,
        published_at: Some(fixture_ts()),
        modified_at: None,
        observed_at: fixture_ts(),
        collected_at: fixture_ts(),
        source_url: Some("https://example.invalid/cve".into()),
        canonical_url: Some("https://example.invalid/cve".into()),
        normalized_content_hash: Some("b".repeat(64)),
        confidence: 0.9,
        labels: vec!["cve".into()],
        attributes: json!({"cve": "CVE-2026-0001"}),
        // dedup 欄位在這裡刻意留空：模擬「normalizer 剛寫完、deduplicator 還沒處理」
        // 的狀態，下面會另外寫一份有值的來驗證 round-trip。
        external_key: None,
        simhash: None,
        duplicate_of: None,
    };
    store.put_document(&document).await?;
    let mut updated = document.clone();
    updated.title = Some("updated-title".into());
    store.put_document(&updated).await?;
    let got = store
        .get_document(document.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛寫入的 document 讀不到".into(),
        })?;
    assert_eq_debug("document", &updated, &got);
    let listed = store
        .list_documents(Some(next_uuid(document.id)), 10)
        .await?;
    assert_cursor_page("list_documents", document.id, listed.iter().map(|i| i.id))?;
    store
        .link_collection_object(collection.id, document.id)
        .await?;

    assert_dedup_queries(store, &updated).await?;

    // ⚠️ `normalized_name` 必須含 run-specific UUID。0005 之後
    // `(entity_type, normalized_name)` 是 UNIQUE，寫死字串的話第二次跑（或 PG 與 SQLite
    // 共用同一顆 DB 時）會直接違反唯一鍵——那不是測到了什麼，只是 fixture 自己撞自己。
    let entity_name = format!("CVE-2026-{}", Uuid::now_v7().simple());
    let entity = Entity {
        id: Uuid::now_v7(),
        entity_type: EntityType::Vulnerability,
        name: entity_name.clone(),
        normalized_name: entity_name.to_ascii_lowercase(),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    store.put_entity(&entity).await?;
    assert_eq_debug(
        "entity",
        &entity,
        &store.get_entity(entity.id).await?.expect("entity"),
    );
    assert_entity_queries(store, &entity).await?;

    let relationship = Relationship {
        id: Uuid::now_v7(),
        source_object_id: document.id,
        relationship_type: RelationshipType::Affects,
        target_object_id: entity.id,
        confidence: 0.8,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        evidence_count: 1,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    store.put_relationship(&relationship).await?;
    assert_eq_debug(
        "relationship",
        &relationship,
        &store
            .get_relationship(relationship.id)
            .await?
            .expect("relationship"),
    );

    let rel_ev = RelationshipEvidence {
        id: Uuid::now_v7(),
        relationship_id: relationship.id,
        object_id: document.id,
        raw_evidence_id: Some(evidence.id),
        excerpt: Some("CVE-2026-0001".into()),
        confidence: 0.7,
        created_at: fixture_ts(),
    };
    store.put_relationship_evidence(&rel_ev).await?;
    assert_eq_debug(
        "relationship_evidence",
        &rel_ev,
        &store
            .get_relationship_evidence(rel_ev.id)
            .await?
            .expect("rel_ev"),
    );
    assert_relationship_queries(store, &relationship, &rel_ev, entity.id).await?;

    let event = Event {
        id: Uuid::now_v7(),
        event_type: "advisory_published".into(),
        title: "published".into(),
        description: None,
        start_time: Some(fixture_ts()),
        end_time: None,
        confidence: 0.5,
        status: "open".into(),
        attributes: json!({}),
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    store.put_event(&event).await?;
    assert_eq_debug(
        "event",
        &event,
        &store.get_event(event.id).await?.expect("event"),
    );
    let listed = store.list_events(Some(next_uuid(event.id)), 10).await?;
    assert_cursor_page("list_events", event.id, listed.iter().map(|i| i.id))?;

    let provenance = Provenance {
        id: Uuid::now_v7(),
        subject_id: document.id,
        action: "normalized".into(),
        parent_id: None,
        raw_evidence_id: Some(evidence.id),
        processor: "normalizer".into(),
        processor_version: "0.1.0".into(),
        timestamp: fixture_ts(),
        metadata: json!({}),
    };
    store.put_provenance(&provenance).await?;
    assert_eq_debug(
        "provenance",
        &provenance,
        &store.get_provenance(provenance.id).await?.expect("prov"),
    );
    let by_raw = store.list_provenance_by_raw_evidence(evidence.id).await?;
    if !by_raw.iter().any(|item| item.id == provenance.id) {
        return Err(StorageError::NotFound {
            message: "剛寫入的 provenance 沒有出現在 list_provenance_by_raw_evidence".into(),
        });
    }
    let by_subject = store.list_provenance_by_subject(document.id).await?;
    if !by_subject.iter().any(|item| item.id == provenance.id) {
        return Err(StorageError::NotFound {
            message: "剛寫入的 provenance 沒有出現在 list_provenance_by_subject".into(),
        });
    }
    if by_subject.iter().any(|item| item.subject_id != document.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_provenance_by_subject 回了不屬於該 subject 的列".into(),
        });
    }

    let job = Job {
        id: Uuid::now_v7(),
        job_type: "collect".into(),
        status: JobStatus::Queued,
        correlation_id: Some(document.id),
        created_at: fixture_ts(),
        started_at: None,
        completed_at: None,
        retry_count: 0,
        error: None,
        parameters: Some(json!({
            "source_id": document.id,
            "raw_evidence_id": evidence.id,
        })),
    };
    store.put_job(&job).await?;
    assert_eq_debug("job", &job, &store.get_job(job.id).await?.expect("job"));
    let listed = store.list_jobs(None, 10).await?;
    if !listed.iter().any(|item| item.id == job.id) {
        return Err(StorageError::NotFound {
            message: "剛寫入的 job 沒有出現在 list_jobs 結果".into(),
        });
    }
    assert_job_status_filter(store, &job).await?;

    let dup = DuplicateGroup {
        id: Uuid::now_v7(),
        canonical_object_id: document.id,
        member_object_id: Some(document.id),
        member_raw_evidence_id: None,
        method: "sha256".into(),
        similarity: 1.0,
        first_seen: fixture_ts(),
        model: None,
    };
    store.put_duplicate_group(&dup).await?;
    assert_eq_debug(
        "duplicate_group",
        &dup,
        &store.get_duplicate_group(dup.id).await?.expect("dup"),
    );

    let extraction = EntityExtraction {
        id: Uuid::now_v7(),
        object_id: document.id,
        entity_id: entity.id,
        extractor: "regex-cve".into(),
        extractor_version: "0.1.0".into(),
        confidence: 0.99,
        text_offset: Some(12),
        excerpt: Some("CVE-2026-0001".into()),
    };
    store.put_entity_extraction(&extraction).await?;
    assert_eq_debug(
        "entity_extraction",
        &extraction,
        &store
            .get_entity_extraction(extraction.id)
            .await?
            .expect("extraction"),
    );
    assert_extraction_queries(store, &extraction).await?;
    assert_list_sources_by_entity(store).await?;
    assert_evidence_collections(store).await?;

    assert_v0_2_resolution_queries(store, &entity, source.id).await?;
    assert_v0_3_discovery_queries(store, &collection, &entity).await?;
    assert_v0_3_budget_queries(store, &collection).await?;
    assert_v0_2_failed_events(store).await?;
    assert_v0_2_failed_events_filtered(store).await?;
    assert_embedding_queries(store, document.id).await?;

    let missing = Uuid::now_v7();
    if store.get_document(missing).await?.is_some() {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "不存在的 document id 不該讀到資料".into(),
        });
    }
    if store.delete_document(missing).await? {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "刪除不存在的 document 應回 false".into(),
        });
    }

    Ok(())
}

/// SPEC §17 的 Entity 反查能力：自然鍵查詢 + cursor 列出。
///
/// 這兩個方法是 entity-worker「同一個 CVE 只建一個 Entity」的**唯一**依據。
/// 少了自然鍵查詢，worker 只能每次都建新的——不會報錯，只會讓 Entity 表無聲地長出
/// 一堆同名列，直到有人去數才發現。
async fn assert_entity_queries<S: RelationalStore>(
    store: &S,
    entity: &Entity,
) -> Result<(), StorageError> {
    let found = store
        .find_entity_by_normalized_name(entity.entity_type, &entity.normalized_name)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: format!(
                "find_entity_by_normalized_name({:?}, `{}`) 查不到剛寫入的 Entity。\
                 entity-worker 靠這個方法重用既有 Entity，查不到就會每篇文章都建一個新的",
                entity.entity_type, entity.normalized_name
            ),
        })?;
    assert_eq_debug("find_entity_by_normalized_name", entity, &found);

    // 同名但 entity_type 不同不可以命中——自然鍵是 (type, name) 兩欄，
    // 只比 name 的話 `example.invalid` 這種 Domain 會跟同名的 Hostname 混在一起。
    if store
        .find_entity_by_normalized_name(EntityType::Location, &entity.normalized_name)
        .await?
        .is_some()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_entity_by_normalized_name 忽略了 entity_type，只比對 normalized_name"
                .into(),
        });
    }

    // 不存在的名字要回 None，不能回「隨便一列」。
    if store
        .find_entity_by_normalized_name(entity.entity_type, &format!("{}-absent", Uuid::now_v7()))
        .await?
        .is_some()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_entity_by_normalized_name 對不存在的名稱回了資料".into(),
        });
    }

    let listed = store.list_entities(None, 100).await?;
    if listed.len() > 100 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_entities 沒有把 limit 夾在 1..=100".into(),
        });
    }
    // cursor 契約：`after` 是「嚴格小於」，所以傳 id+1 必須還看得到自己。
    let page = store.list_entities(Some(next_uuid(entity.id)), 10).await?;
    assert_cursor_page("list_entities", entity.id, page.iter().map(|i| i.id))
}

/// `list_jobs_by_status` 必須在 SQL 裡過濾，而且要維持 cursor 契約。
///
/// 兩個斷言缺一不可：
/// * 用**自己的** status 查得到 → 過濾條件沒有把對的列擋掉。
/// * 用**別的** status 查不到 → 過濾條件真的有生效。少了這一條，
///   一個完全忽略 `status` 參數的實作（等同 `list_jobs`）也會通過測試。
async fn assert_job_status_filter<S: RelationalStore>(
    store: &S,
    job: &Job,
) -> Result<(), StorageError> {
    let page = store
        .list_jobs_by_status(job.status, Some(next_uuid(job.id)), 10)
        .await?;
    assert_cursor_page("list_jobs_by_status", job.id, page.iter().map(|i| i.id))?;
    if page.iter().any(|item| item.status != job.status) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_jobs_by_status 回了其他狀態的 job".into(),
        });
    }

    // fixture 的 job 是 Queued，所以 Cancelled 這一頁不該有它。
    let other = JobStatus::Cancelled;
    if store
        .list_jobs_by_status(other, Some(next_uuid(job.id)), 10)
        .await?
        .iter()
        .any(|item| item.id == job.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_jobs_by_status({other:?}) 回了 status={:?} 的 job——status 參數沒有生效",
                job.status
            ),
        });
    }
    Ok(())
}

/// SPEC §11／§12：Relationship 的物件反查，以及「任何 relationship 必須能回查 evidence」。
async fn assert_relationship_queries<S: RelationalStore>(
    store: &S,
    relationship: &Relationship,
    evidence: &RelationshipEvidence,
    entity_id: Uuid,
) -> Result<(), StorageError> {
    // source 端（Document）與 target 端（Entity）都要查得到同一條邊。
    for (label, object_id) in [
        ("source_object_id", relationship.source_object_id),
        ("target_object_id", entity_id),
    ] {
        let rows = store.list_relationships_by_object(object_id, 100).await?;
        if !rows.iter().any(|r| r.id == relationship.id) {
            return Err(StorageError::NotFound {
                message: format!(
                    "list_relationships_by_object 從 {label} 這一端查不到剛寫入的 Relationship。\
                     SPEC §26 Acceptance E 要從 Entity 往回走，只支援 source 端等於走不通"
                ),
            });
        }
    }

    // 不綁任何一端的全表列出，cursor 契約與其他 list_* 相同。
    let page = store
        .list_relationships(Some(next_uuid(relationship.id)), 10)
        .await?;
    assert_cursor_page(
        "list_relationships",
        relationship.id,
        page.iter().map(|i| i.id),
    )?;
    if store.list_relationships(None, 0).await?.len() != 1 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_relationships(limit=0) 應夾成 1 筆，limit 沒被夾住等於無界查詢".into(),
        });
    }

    let rows = store
        .list_relationship_evidence(relationship.id, 100)
        .await?;
    if !rows.iter().any(|e| e.id == evidence.id) {
        return Err(StorageError::NotFound {
            message: "list_relationship_evidence 查不到剛寫入的 RelationshipEvidence。\
                      SPEC §12 要求任何 relationship 都能回查 evidence"
                .into(),
        });
    }
    if rows.iter().any(|e| e.relationship_id != relationship.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_relationship_evidence 回了不屬於該 relationship 的列".into(),
        });
    }
    // 不存在的 relationship 要回空陣列，不是回全部。
    if !store
        .list_relationship_evidence(Uuid::now_v7(), 100)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_relationship_evidence 對不存在的 relationship_id 回了資料".into(),
        });
    }
    Ok(())
}

/// SPEC §17：extraction 的兩個反查（依 object、依 entity）。
async fn assert_extraction_queries<S: RelationalStore>(
    store: &S,
    extraction: &EntityExtraction,
) -> Result<(), StorageError> {
    let by_object = store
        .list_entity_extractions_by_object(extraction.object_id, 100)
        .await?;
    if !by_object.iter().any(|e| e.id == extraction.id) {
        return Err(StorageError::NotFound {
            message: "list_entity_extractions_by_object 查不到剛寫入的 EntityExtraction".into(),
        });
    }
    if by_object
        .iter()
        .any(|e| e.object_id != extraction.object_id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_entity_extractions_by_object 回了不屬於該 object 的列".into(),
        });
    }

    let by_entity = store
        .list_entity_extractions_by_entity(extraction.entity_id, 100)
        .await?;
    if !by_entity.iter().any(|e| e.id == extraction.id) {
        return Err(StorageError::NotFound {
            message: "list_entity_extractions_by_entity 查不到剛寫入的 EntityExtraction".into(),
        });
    }
    if by_entity
        .iter()
        .any(|e| e.entity_id != extraction.entity_id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_entity_extractions_by_entity 回了不屬於該 entity 的列".into(),
        });
    }

    if !store
        .list_entity_extractions_by_object(Uuid::now_v7(), 100)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_entity_extractions_by_object 對不存在的 object_id 回了資料".into(),
        });
    }
    Ok(())
}

/// `update_connector_run_state` 只動執行狀態，不能把 operator 的 PATCH 蓋掉。
///
/// 驗證：
/// 1. 建 connector 後用 `put_connector` 把 `enabled` 改 false、`schedule` 改掉
///    （模擬 PATCH）→ `update_connector_run_state` 只改 `status`／`error_count`
///    → 讀回 `enabled` 仍 false、`schedule` 仍是新值、執行狀態是新值。
/// 2. 標成「不改」的欄位（`last_run`／`last_success`／`checkpoint`）確實不變。
/// 3. `Merge` 只疊頂層鍵（`last_error`），既有 `etag` 還在。
/// 4. 不存在的 id 回 `false`，不新建列。
pub async fn assert_connector_run_state_partial_update<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    let source = Source {
        id: Uuid::now_v7(),
        name: "run-state-partial-source".into(),
        source_type: SourceType::Rss,
        platform: None,
        base_url: Some("https://example.invalid/rss".into()),
        description: None,
        language: Some("en".into()),
        country: None,
        enabled: true,
        collection_policy: json!({}),
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
        last_seen: None,
    };
    store.put_source(&source).await?;

    let original_run = fixture_ts();
    let original_success = fixture_ts();
    let connector = Connector {
        id: Uuid::now_v7(),
        source_id: source.id,
        name: "run-state-partial-connector".into(),
        connector_type: "rss".into(),
        version: "0.1.0".into(),
        // 不需 list_enabled_connectors／tick。中間狀態若 panic 留下 enabled=true
        // 且有 schedule，collector 會排程（2026-10-15～10-28 累積過這類殘留）。
        enabled: false,
        configuration: json!({"url": "https://example.invalid/rss"}),
        credential_reference: None,
        schedule: Some("*/15 * * * *".into()),
        rate_limit: json!({"rps": 1}),
        timeout: json!({"connect_ms": 5000}),
        proxy_reference: None,
        checkpoint: json!({"etag": "abc"}),
        last_run: Some(original_run),
        last_success: Some(original_success),
        status: "idle".into(),
        error_count: 0,
    };
    store.put_connector(&connector).await?;

    // 模擬 operator PATCH：enabled / schedule 被改掉，執行狀態維持原樣。
    let mut patched = connector.clone();
    patched.enabled = false;
    patched.schedule = Some("0 * * * *".into());
    store.put_connector(&patched).await?;

    let changed = store
        .update_connector_run_state(
            connector.id,
            &ConnectorRunStateUpdate {
                status: Some("error".into()),
                error_count: Some(3),
                ..ConnectorRunStateUpdate::default()
            },
        )
        .await?;
    if !changed {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_connector_run_state 對剛寫入的 connector 回 false".into(),
        });
    }

    let got = store
        .get_connector(connector.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "部分更新後 connector 讀不到".into(),
        })?;
    if got.enabled {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_connector_run_state 把 enabled 蓋回 true 了。\
                      這支方法只能 UPDATE 執行狀態欄位，不能整列 put_connector"
                .into(),
        });
    }
    if got.schedule.as_deref() != Some("0 * * * *") {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "update_connector_run_state 把 schedule 蓋掉了，實際 {:?}",
                got.schedule
            ),
        });
    }
    if got.status != "error" || got.error_count != 3 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "status/error_count 應為 error/3，實際 {}/{}",
                got.status, got.error_count
            ),
        });
    }
    if got.last_run != Some(original_run) || got.last_success != Some(original_success) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "未給值的 last_run/last_success 不該變，實際 last_run={:?} last_success={:?}",
                got.last_run, got.last_success
            ),
        });
    }
    if got.checkpoint != json!({"etag": "abc"}) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("未給值的 checkpoint 不該變，實際 {:?}", got.checkpoint),
        });
    }
    if got.name != connector.name || got.configuration != connector.configuration {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "name/configuration 被執行狀態更新動到了".into(),
        });
    }

    let merged = store
        .update_connector_run_state(
            connector.id,
            &ConnectorRunStateUpdate {
                checkpoint: CheckpointUpdate::Merge(json!({"last_error": "來源不見了"})),
                ..ConnectorRunStateUpdate::default()
            },
        )
        .await?;
    if !merged {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "checkpoint Merge 對既有 connector 回 false".into(),
        });
    }
    let got = store
        .get_connector(connector.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "Merge 之後 connector 讀不到".into(),
        })?;
    if got.checkpoint.get("etag") != Some(&json!("abc"))
        || got.checkpoint.get("last_error") != Some(&json!("來源不見了"))
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "Merge 應保留 etag 並加上 last_error，實際 {:?}",
                got.checkpoint
            ),
        });
    }
    if got.enabled {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "checkpoint Merge 把 enabled 蓋回 true 了".into(),
        });
    }

    let missing = store
        .update_connector_run_state(
            Uuid::now_v7(),
            &ConnectorRunStateUpdate {
                status: Some("error".into()),
                ..ConnectorRunStateUpdate::default()
            },
        )
        .await?;
    if missing {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_connector_run_state 對不存在的 id 回 true".into(),
        });
    }
    Ok(())
}

/// jobs 保留期限：只刪「指定 type + 終態 + completed_at 夠舊」的列。
///
/// 共用開發 DB 有別的 job，所有計數都限定在本次建立的 id 集合內。
/// 結束時刪掉自己建立的 job。
pub async fn assert_jobs_purge<S: RelationalStore>(store: &S) -> Result<(), StorageError> {
    let correlation_id = Uuid::now_v7();
    let now = Utc::now();
    // 用遠古時間當「夠舊」，避免 purge 誤刪共用開發 DB 裡其他 collect|failed。
    // 2026 年的 leftover 其 completed_at 不會小於 2020-06-01。
    let old = Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap();
    let recent = now - chrono::Duration::hours(1);
    let cutoff = Utc.with_ymd_and_hms(2020, 6, 1, 0, 0, 0).unwrap();

    fn make_job(
        job_type: &str,
        status: JobStatus,
        completed_at: Option<chrono::DateTime<Utc>>,
        created_at: chrono::DateTime<Utc>,
        correlation_id: Uuid,
        error: Option<&str>,
    ) -> Job {
        Job {
            id: Uuid::now_v7(),
            job_type: job_type.into(),
            status,
            correlation_id: Some(correlation_id),
            created_at,
            started_at: completed_at,
            completed_at,
            retry_count: 0,
            error: error.map(str::to_string),
            parameters: None,
        }
    }

    let collect_failed_old_a = make_job(
        "collect",
        JobStatus::Failed,
        Some(old),
        old,
        correlation_id,
        Some("timeout"),
    );
    let collect_failed_old_b = make_job(
        "collect",
        JobStatus::Failed,
        Some(old),
        old,
        correlation_id,
        Some("timeout"),
    );
    let collect_failed_old_c = make_job(
        "collect",
        JobStatus::Failed,
        Some(old),
        old,
        correlation_id,
        Some("timeout"),
    );
    let collect_failed_recent = make_job(
        "collect",
        JobStatus::Failed,
        Some(recent),
        recent,
        correlation_id,
        Some("timeout"),
    );
    let collect_failed_null_completed = make_job(
        "collect",
        JobStatus::Failed,
        None,
        old,
        correlation_id,
        Some("anomaly"),
    );
    let collect_completed_old = make_job(
        "collect",
        JobStatus::Completed,
        Some(old),
        old,
        correlation_id,
        None,
    );
    let collect_cancelled_old = make_job(
        "collect",
        JobStatus::Cancelled,
        Some(old),
        old,
        correlation_id,
        None,
    );
    let collect_queued_old = make_job(
        "collect",
        JobStatus::Queued,
        None,
        old,
        correlation_id,
        None,
    );
    let collect_running_old = make_job(
        "collect",
        JobStatus::Running,
        None,
        old,
        correlation_id,
        None,
    );
    let collect_retrying_old = make_job(
        "collect",
        JobStatus::Retrying,
        None,
        old,
        correlation_id,
        None,
    );
    let stix_failed_old = make_job(
        "stix_export",
        JobStatus::Failed,
        Some(old),
        old,
        correlation_id,
        Some("export failed"),
    );

    let all: Vec<Job> = vec![
        collect_failed_old_a.clone(),
        collect_failed_old_b.clone(),
        collect_failed_old_c.clone(),
        collect_failed_recent.clone(),
        collect_failed_null_completed.clone(),
        collect_completed_old.clone(),
        collect_cancelled_old.clone(),
        collect_queued_old.clone(),
        collect_running_old.clone(),
        collect_retrying_old.clone(),
        stix_failed_old.clone(),
    ];
    let all_ids: Vec<Uuid> = all.iter().map(|j| j.id).collect();

    let cleanup = async {
        for id in &all_ids {
            let _ = store.delete_job(*id).await;
        }
    };

    for job in &all {
        if let Err(err) = store.put_job(job).await {
            cleanup.await;
            return Err(err);
        }
    }

    let run = async {
        let target_ids = [
            collect_failed_old_a.id,
            collect_failed_old_b.id,
            collect_failed_old_c.id,
        ];
        let keep_ids = [
            collect_failed_recent.id,
            collect_failed_null_completed.id,
            collect_completed_old.id,
            collect_cancelled_old.id,
            collect_queued_old.id,
            collect_running_old.id,
            collect_retrying_old.id,
            stix_failed_old.id,
        ];

        let filter_all = JobPurgeFilter {
            job_type: "collect".into(),
            statuses: vec![JobStatus::Failed],
            older_than: cutoff,
            limit: 5000,
        };
        let counted = store.count_purgeable_jobs(&filter_all).await?;
        // 共用 DB 可能有其他舊的 collect|failed；只比對「我們這批裡有幾筆符合」。
        let mut ours_purgeable = 0u64;
        for id in target_ids {
            if store.get_job(id).await?.is_some() {
                ours_purgeable += 1;
            }
        }
        if counted < ours_purgeable {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "count_purgeable_jobs 回 {counted}，少於本次建立的可清列 {ours_purgeable}"
                ),
            });
        }

        let filter_one = JobPurgeFilter {
            job_type: "collect".into(),
            statuses: vec![JobStatus::Failed],
            older_than: cutoff,
            limit: 1,
        };
        let deleted_one = store.purge_jobs(&filter_one).await?;
        if deleted_one > 1 {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!("purge_jobs(limit=1) 刪了 {deleted_one} 列，limit 沒生效"),
            });
        }

        let mut remaining_targets = 0u64;
        for id in target_ids {
            if store.get_job(id).await?.is_some() {
                remaining_targets += 1;
            }
        }
        if remaining_targets != ours_purgeable.saturating_sub(deleted_one) {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "limit=1 之後剩餘可清列 {remaining_targets}，預期 {}",
                    ours_purgeable.saturating_sub(deleted_one)
                ),
            });
        }

        let deleted_rest = store.purge_jobs(&filter_all).await?;
        for id in target_ids {
            if store.get_job(id).await?.is_some() {
                return Err(StorageError::Unknown {
                    backend: "conformance",
                    message: format!("purge 後 collect|failed|舊 的 {id} 還在"),
                });
            }
        }
        if deleted_one + deleted_rest < ours_purgeable {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "兩次 purge 共刪 {}，少於本次可清列 {ours_purgeable}",
                    deleted_one + deleted_rest
                ),
            });
        }

        for id in keep_ids {
            if store.get_job(id).await?.is_none() {
                return Err(StorageError::Unknown {
                    backend: "conformance",
                    message: format!(
                        "不該被刪的 job {id} 消失了（其他 type／非終態／較新／completed_at 為空）"
                    ),
                });
            }
        }

        let non_terminal = JobPurgeFilter {
            job_type: "collect".into(),
            statuses: vec![JobStatus::Queued],
            older_than: cutoff,
            limit: 10,
        };
        match store.purge_jobs(&non_terminal).await {
            Err(StorageError::ConstraintViolation { message }) => {
                if !message.contains("queued") {
                    return Err(StorageError::Unknown {
                        backend: "conformance",
                        message: format!("非終態錯誤訊息應指出 queued，實際：{message}"),
                    });
                }
            }
            other => {
                return Err(StorageError::Unknown {
                    backend: "conformance",
                    message: format!("purge 含 queued 應回 ConstraintViolation，實際 {other:?}"),
                });
            }
        }

        let empty_statuses = JobPurgeFilter {
            job_type: "collect".into(),
            statuses: vec![],
            older_than: cutoff,
            limit: 10,
        };
        match store.purge_jobs(&empty_statuses).await {
            Err(StorageError::ConstraintViolation { .. }) => {}
            other => {
                return Err(StorageError::Unknown {
                    backend: "conformance",
                    message: format!("statuses 為空應回 ConstraintViolation，實際 {other:?}"),
                });
            }
        }

        let counted_after = store.count_purgeable_jobs(&filter_all).await?;
        // 我們這批的舊 collect|failed 已刪光；count 可以 > 0（共用 DB 其他列），
        // 但不能再含我們的 keep 列。上面已確認 keep 都還在。
        let _ = counted_after;

        Ok(())
    };

    let result = run.await;
    cleanup.await;
    result
}

/// 啟動回收：running 的 collect job → failed（設 completed_at 與固定 error）、
/// running 的 connector → idle（不碰 error_count）。
///
/// 斷言只針對本次建立的 id。共用開發 Postgres 可能有上次 `docker stop` 留下的
/// running collect job／connector，回傳計數可以 > 1。
pub async fn assert_reclaim_orphan_collect_runs<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    let now = Utc::now();
    let source = Source {
        id: Uuid::now_v7(),
        name: format!("reclaim-source-{}", Uuid::now_v7().simple()),
        source_type: SourceType::Rss,
        platform: None,
        base_url: Some("https://example.invalid/rss".into()),
        description: None,
        language: Some("en".into()),
        country: None,
        enabled: true,
        collection_policy: json!({}),
        created_at: now,
        updated_at: now,
        last_seen: None,
    };

    let running_connector = Connector {
        id: Uuid::now_v7(),
        source_id: source.id,
        name: "reclaim-running".into(),
        connector_type: "rss".into(),
        version: "0.1.0".into(),
        enabled: false,
        configuration: json!({}),
        credential_reference: None,
        schedule: Some("*/15 * * * *".into()),
        rate_limit: json!({}),
        timeout: json!({}),
        proxy_reference: None,
        checkpoint: json!({"etag": "keep-me"}),
        last_run: Some(now),
        last_success: None,
        status: "running".into(),
        error_count: 2,
    };
    let idle_connector = Connector {
        id: Uuid::now_v7(),
        source_id: source.id,
        name: "reclaim-idle".into(),
        connector_type: "rss".into(),
        version: "0.1.0".into(),
        enabled: false,
        configuration: json!({}),
        credential_reference: None,
        schedule: Some("*/15 * * * *".into()),
        rate_limit: json!({}),
        timeout: json!({}),
        proxy_reference: None,
        checkpoint: json!({}),
        last_run: Some(now),
        last_success: Some(now),
        status: "idle".into(),
        error_count: 0,
    };

    fn make_job(
        job_type: &str,
        status: JobStatus,
        completed_at: Option<chrono::DateTime<Utc>>,
        correlation_id: Uuid,
        created_at: chrono::DateTime<Utc>,
    ) -> Job {
        Job {
            id: Uuid::now_v7(),
            job_type: job_type.into(),
            status,
            correlation_id: Some(correlation_id),
            created_at,
            started_at: Some(created_at),
            completed_at,
            retry_count: 0,
            error: None,
            parameters: None,
        }
    }

    let collect_running = make_job(
        "collect",
        JobStatus::Running,
        None,
        running_connector.id,
        now,
    );
    let collect_completed = make_job(
        "collect",
        JobStatus::Completed,
        Some(now),
        idle_connector.id,
        now,
    );
    let collect_failed = make_job(
        "collect",
        JobStatus::Failed,
        Some(now),
        idle_connector.id,
        now,
    );
    let other_running = make_job(
        "stix_export",
        JobStatus::Running,
        None,
        idle_connector.id,
        now,
    );

    let job_ids = [
        collect_running.id,
        collect_completed.id,
        collect_failed.id,
        other_running.id,
    ];
    let connector_ids = [running_connector.id, idle_connector.id];
    let source_id = source.id;

    let cleanup = async {
        for id in &job_ids {
            let _ = store.delete_job(*id).await;
        }
        for id in &connector_ids {
            let _ = store.delete_connector(*id).await;
        }
        let _ = store.delete_source(source_id).await;
    };

    if let Err(err) = store.put_source(&source).await {
        cleanup.await;
        return Err(err);
    }
    for connector in [&running_connector, &idle_connector] {
        if let Err(err) = store.put_connector(connector).await {
            cleanup.await;
            return Err(err);
        }
    }
    for job in [
        &collect_running,
        &collect_completed,
        &collect_failed,
        &other_running,
    ] {
        if let Err(err) = store.put_job(job).await {
            cleanup.await;
            return Err(err);
        }
    }

    let run = async {
        let (jobs_n, connectors_n) = store.reclaim_orphan_collect_runs(now).await?;
        if jobs_n < 1 {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "reclaim_orphan_collect_runs 回 jobs={jobs_n}，至少應收回本次建立的 1 筆 running collect job"
                ),
            });
        }
        if connectors_n < 1 {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "reclaim_orphan_collect_runs 回 connectors={connectors_n}，至少應收回本次建立的 1 個 running connector"
                ),
            });
        }

        let reclaimed =
            store
                .get_job(collect_running.id)
                .await?
                .ok_or_else(|| StorageError::Unknown {
                    backend: "conformance",
                    message: format!("回收後 collect running job {} 消失了", collect_running.id),
                })?;
        if reclaimed.status != JobStatus::Failed {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "回收後 collect running job 應為 failed，實際 {:?}",
                    reclaimed.status
                ),
            });
        }
        if reclaimed.completed_at.is_none() {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: "回收後必須設 completed_at，否則步驟 3 保留期限永遠清不到這列".into(),
            });
        }
        if reclaimed.error.as_deref() != Some(RECLAIM_ORPHAN_COLLECT_JOB_ERROR) {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "回收後 error 應為「{RECLAIM_ORPHAN_COLLECT_JOB_ERROR}」，實際 {:?}",
                    reclaimed.error
                ),
            });
        }

        let still_completed =
            store
                .get_job(collect_completed.id)
                .await?
                .ok_or_else(|| StorageError::Unknown {
                    backend: "conformance",
                    message: "不該動的 completed collect job 消失了".into(),
                })?;
        if still_completed.status != JobStatus::Completed {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "completed collect job 不該被回收，實際 {:?}",
                    still_completed.status
                ),
            });
        }

        let still_failed =
            store
                .get_job(collect_failed.id)
                .await?
                .ok_or_else(|| StorageError::Unknown {
                    backend: "conformance",
                    message: "不該動的 failed collect job 消失了".into(),
                })?;
        if still_failed.status != JobStatus::Failed {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "failed collect job 不該被回收改寫，實際 {:?}",
                    still_failed.status
                ),
            });
        }

        let still_other =
            store
                .get_job(other_running.id)
                .await?
                .ok_or_else(|| StorageError::Unknown {
                    backend: "conformance",
                    message: "不該動的 stix_export running job 消失了".into(),
                })?;
        if still_other.status != JobStatus::Running {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "其他 type 的 running job 不該被回收，實際 {:?}",
                    still_other.status
                ),
            });
        }

        let connector = store
            .get_connector(running_connector.id)
            .await?
            .ok_or_else(|| StorageError::Unknown {
                backend: "conformance",
                message: "回收後 running connector 消失了".into(),
            })?;
        if connector.status != "idle" {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "回收後 running connector 應為 idle，實際 {}",
                    connector.status
                ),
            });
        }
        if connector.error_count != 2 {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "回收不得改 error_count（被中斷不是來源的錯），收集前是 2，實際 {}",
                    connector.error_count
                ),
            });
        }
        if connector.checkpoint.get("etag").and_then(|v| v.as_str()) != Some("keep-me") {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "回收不得改 checkpoint，etag 應保留，實際 {}",
                    connector.checkpoint
                ),
            });
        }

        let idle = store
            .get_connector(idle_connector.id)
            .await?
            .ok_or_else(|| StorageError::Unknown {
                backend: "conformance",
                message: "不該動的 idle connector 消失了".into(),
            })?;
        if idle.status != "idle" {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!("idle connector 不該被改，實際 {}", idle.status),
            });
        }
        if idle.error_count != 0 {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "idle connector 的 error_count 不該被改，實際 {}",
                    idle.error_count
                ),
            });
        }

        Ok(())
    };

    let result = run.await;
    cleanup.await;
    result
}

/// [`RelationalStore::reclaim_orphan_jobs`]：只收「指定類型 ∧ running」，設 Failed＋completed_at＋固定 error；
/// 其他類型的 running、指定類型的 queued／completed 都不動；空清單不動任何列。
///
/// 用一次性 DB（`TestDatabase`）跑時表裡只有這裡建的 job；共用 DB 跑時只斷言自己建的列。
pub async fn assert_reclaim_orphan_jobs<S: RelationalStore>(store: &S) -> Result<(), StorageError> {
    let now = Utc::now();
    let job = |job_type: &str, status: JobStatus| Job {
        id: Uuid::now_v7(),
        job_type: job_type.into(),
        status,
        correlation_id: None,
        created_at: now,
        started_at: (status != JobStatus::Queued).then_some(now),
        completed_at: (status == JobStatus::Completed).then_some(now),
        retry_count: 0,
        error: None,
        parameters: None,
    };
    let rebuild_running = job("graph_rebuild", JobStatus::Running);
    let import_running = job("stix_import", JobStatus::Running);
    let rebuild_queued = job("graph_rebuild", JobStatus::Queued);
    let rebuild_completed = job("graph_rebuild", JobStatus::Completed);
    let collect_running = job("collect", JobStatus::Running);
    let all = [
        &rebuild_running,
        &import_running,
        &rebuild_queued,
        &rebuild_completed,
        &collect_running,
    ];
    let ids: Vec<Uuid> = all.iter().map(|j| j.id).collect();

    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };
    let run = async {
        for j in all {
            store.put_job(j).await?;
        }
        if store.reclaim_orphan_jobs(&[], now).await? != 0 {
            return Err(fail("job_types 為空時不得回收任何列".into()));
        }
        let n = store
            .reclaim_orphan_jobs(&["graph_rebuild", "stix_import"], now)
            .await?;
        if n < 2 {
            return Err(fail(format!(
                "應至少收回本次建立的 2 筆 running job，實際 {n}"
            )));
        }
        for (j, want) in [
            (&rebuild_running, JobStatus::Failed),
            (&import_running, JobStatus::Failed),
            (&rebuild_queued, JobStatus::Queued),
            (&rebuild_completed, JobStatus::Completed),
            (&collect_running, JobStatus::Running),
        ] {
            let got = store
                .get_job(j.id)
                .await?
                .ok_or_else(|| fail(format!("job {}（{}）消失了", j.id, j.job_type)))?;
            if got.status != want {
                return Err(fail(format!(
                    "{} {:?} 回收後應為 {want:?}，實際 {:?}",
                    j.job_type, j.status, got.status
                )));
            }
            if want == JobStatus::Failed {
                if got.completed_at.is_none() {
                    return Err(fail("回收後必須設 completed_at（保留期限靠它）".into()));
                }
                if got.error.as_deref() != Some(RECLAIM_ORPHAN_JOB_ERROR) {
                    return Err(fail(format!(
                        "回收後 error 應為「{RECLAIM_ORPHAN_JOB_ERROR}」，實際 {:?}",
                        got.error
                    )));
                }
            }
        }
        Ok(())
    };
    let result = run.await;
    for id in ids {
        let _ = store.delete_job(id).await;
    }
    result
}

/// 這個 Entity 出現在哪些 Source：entity_extractions → provenance
/// （action=`derived_from`）→ raw_evidence.source_id。SQL 層 DISTINCT。
pub async fn assert_list_sources_by_entity<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    async fn put_chain<S: RelationalStore>(
        store: &S,
        entity_id: Uuid,
        source: &Source,
        suffix: &str,
    ) -> Result<(), StorageError> {
        store.put_source(source).await?;
        let connector = Connector {
            id: Uuid::now_v7(),
            source_id: source.id,
            name: format!("src-by-entity-{suffix}"),
            connector_type: "rss".into(),
            version: "0.1.0".into(),
            // 只當 raw_evidence 的 FK；不需 collector 排程。
            enabled: false,
            configuration: json!({}),
            credential_reference: None,
            schedule: None,
            rate_limit: json!({}),
            timeout: json!({}),
            proxy_reference: None,
            checkpoint: json!({}),
            last_run: None,
            last_success: None,
            status: "idle".into(),
            error_count: 0,
        };
        store.put_connector(&connector).await?;
        let evidence = RawEvidence {
            id: Uuid::now_v7(),
            source_id: source.id,
            connector_id: connector.id,
            external_id: Some(suffix.into()),
            source_url: format!("https://example.invalid/{suffix}"),
            retrieved_at: fixture_ts(),
            content_type: Some("text/plain".into()),
            mime_type: Some("text/plain".into()),
            content_length: Some(16),
            sha256: format!("{:0<64}", Uuid::now_v7().simple()),
            storage_path: format!("s3://raw-evidence/{suffix}"),
            http_status: Some(200),
            http_headers: json!({}),
            metadata: json!({}),
            collector_version: "0.1.0".into(),
        };
        store.insert_raw_evidence(&evidence, &[]).await?;
        let document = Document {
            id: Uuid::now_v7(),
            object_type: DocumentType::Advisory,
            schema_version: "1.0".into(),
            title: Some(suffix.into()),
            body: Some("body".into()),
            summary: None,
            language: Some("en".into()),
            author: None,
            published_at: None,
            modified_at: None,
            observed_at: fixture_ts(),
            collected_at: fixture_ts(),
            source_url: None,
            canonical_url: None,
            normalized_content_hash: None,
            confidence: 0.9,
            labels: vec![],
            attributes: json!({}),
            external_key: None,
            simhash: None,
            duplicate_of: None,
        };
        store.put_document(&document).await?;
        store
            .put_provenance(&Provenance {
                id: Uuid::now_v7(),
                subject_id: document.id,
                action: "derived_from".into(),
                parent_id: Some(evidence.id),
                raw_evidence_id: Some(evidence.id),
                processor: "normalizer".into(),
                processor_version: "0.1.0".into(),
                timestamp: fixture_ts(),
                metadata: json!({}),
            })
            .await?;
        store
            .put_entity_extraction(&EntityExtraction {
                id: Uuid::now_v7(),
                object_id: document.id,
                entity_id,
                extractor: "regex-cve".into(),
                extractor_version: "0.1.0".into(),
                confidence: 0.99,
                text_offset: Some(0),
                excerpt: Some(suffix.into()),
            })
            .await?;
        Ok(())
    }

    fn sample_source(name: &str) -> Source {
        Source {
            id: Uuid::now_v7(),
            name: name.into(),
            source_type: SourceType::Rss,
            platform: Some("nvd".into()),
            base_url: Some("https://example.invalid/rss".into()),
            description: None,
            language: Some("en".into()),
            country: None,
            enabled: true,
            collection_policy: json!({}),
            created_at: fixture_ts(),
            updated_at: fixture_ts(),
            last_seen: None,
        }
    }

    // ---- 案例 1：同一 entity 關聯兩個 source，其中一個 source 出現兩次必須去重
    let linked_name = format!("src-entity-{}", Uuid::now_v7().simple());
    let linked = Entity {
        id: Uuid::now_v7(),
        entity_type: EntityType::Organization,
        name: linked_name.clone(),
        normalized_name: linked_name.to_ascii_lowercase(),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    store.put_entity(&linked).await?;

    let source_a = sample_source("source-a");
    let source_b = sample_source("source-b");
    // source_a 寫兩次（兩篇 document、兩筆 extraction），SQL DISTINCT 後只算一次。
    put_chain(
        store,
        linked.id,
        &source_a,
        &format!("{}-a1", linked.id.simple()),
    )
    .await?;
    put_chain(
        store,
        linked.id,
        &source_a,
        &format!("{}-a2", linked.id.simple()),
    )
    .await?;
    put_chain(
        store,
        linked.id,
        &source_b,
        &format!("{}-b1", linked.id.simple()),
    )
    .await?;

    let found = store.list_sources_by_entity(linked.id, 100).await?;
    if found.len() != 2 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_sources_by_entity 應對兩個 source 去重後回 2 筆，實際 {} 筆：{found:?}",
                found.len()
            ),
        });
    }
    if !found.contains(&source_a.id) || !found.contains(&source_b.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_sources_by_entity 應含 {} 與 {}，實際 {found:?}",
                source_a.id, source_b.id
            ),
        });
    }

    // ---- 案例 2：沒有任何關聯的 entity 回空陣列
    let lonely_name = format!("src-lonely-{}", Uuid::now_v7().simple());
    let lonely = Entity {
        id: Uuid::now_v7(),
        entity_type: EntityType::Organization,
        name: lonely_name.clone(),
        normalized_name: lonely_name.to_ascii_lowercase(),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    store.put_entity(&lonely).await?;
    let empty = store.list_sources_by_entity(lonely.id, 100).await?;
    if !empty.is_empty() {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "沒有 extraction 的 entity 應回空陣列，實際 {} 筆：{empty:?}",
                empty.len()
            ),
        });
    }
    Ok(())
}

/// 原始證據 ↔ 集合多對多：寫入／反查／unlink／刪文件會清掉 `collection_objects`。
pub async fn assert_evidence_collections<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    let suffix = Uuid::now_v7().simple().to_string();
    let source = Source {
        id: Uuid::now_v7(),
        name: format!("ev-col-src-{suffix}"),
        source_type: SourceType::Rss,
        platform: None,
        base_url: Some("https://example.invalid/ev-col".into()),
        description: None,
        language: None,
        country: None,
        enabled: true,
        collection_policy: json!({}),
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
        last_seen: None,
    };
    store.put_source(&source).await?;
    let connector = Connector {
        id: Uuid::now_v7(),
        source_id: source.id,
        name: format!("ev-col-conn-{suffix}"),
        connector_type: "rss".into(),
        version: "0.1.0".into(),
        // 只當 raw_evidence 的 FK；不需 collector 排程。
        enabled: false,
        configuration: json!({}),
        credential_reference: None,
        schedule: None,
        rate_limit: json!({}),
        timeout: json!({}),
        proxy_reference: None,
        checkpoint: json!({}),
        last_run: None,
        last_success: None,
        status: "idle".into(),
        error_count: 0,
    };
    store.put_connector(&connector).await?;
    let collection_a = Collection {
        id: Uuid::now_v7(),
        workspace_id: None,
        name: format!("ev-col-a-{suffix}"),
        description: None,
        status: "active".into(),
        priority: 1,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    let collection_b = Collection {
        id: Uuid::now_v7(),
        workspace_id: None,
        name: format!("ev-col-b-{suffix}"),
        description: None,
        status: "active".into(),
        priority: 1,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    store.put_collection(&collection_a).await?;
    store.put_collection(&collection_b).await?;
    store
        .link_collection_source(collection_a.id, source.id)
        .await?;
    store
        .link_collection_source(collection_b.id, source.id)
        .await?;
    store
        .link_collection_connector(collection_a.id, connector.id)
        .await?;

    let by_source = store.list_collections_by_source(source.id, 100).await?;
    if by_source.len() != 2
        || !by_source.contains(&collection_a.id)
        || !by_source.contains(&collection_b.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("list_collections_by_source 應對到兩個集合，實際 {by_source:?}"),
        });
    }
    let by_connector = store
        .list_collections_by_connector(connector.id, 100)
        .await?;
    if by_connector != vec![collection_a.id] {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_collections_by_connector 應只含 {}，實際 {by_connector:?}",
                collection_a.id
            ),
        });
    }

    let evidence = RawEvidence {
        id: Uuid::now_v7(),
        source_id: source.id,
        connector_id: connector.id,
        external_id: Some(format!("ev-col-{suffix}")),
        source_url: format!("https://example.invalid/ev-col/{suffix}"),
        retrieved_at: fixture_ts(),
        content_type: Some("text/plain".into()),
        mime_type: Some("text/plain".into()),
        content_length: Some(4),
        sha256: format!("{:0<64}", Uuid::now_v7().simple()),
        storage_path: format!("s3://raw-evidence/ev-col/{suffix}"),
        http_status: Some(200),
        http_headers: json!({}),
        metadata: json!({}),
        collector_version: "0.1.0".into(),
    };
    // 重複 id 應被去重，不能寫兩列或失敗。
    store
        .insert_raw_evidence(
            &evidence,
            &[collection_a.id, collection_b.id, collection_a.id],
        )
        .await?;
    let linked = store
        .list_collections_by_raw_evidence(evidence.id, 100)
        .await?;
    if linked.len() != 2 || !linked.contains(&collection_a.id) || !linked.contains(&collection_b.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "insert_raw_evidence 應把證據掛上兩個集合（重複 id 去重），實際 {linked:?}"
            ),
        });
    }

    let unlinked = RawEvidence {
        id: Uuid::now_v7(),
        source_id: source.id,
        connector_id: connector.id,
        external_id: Some(format!("ev-col-none-{suffix}")),
        source_url: format!("https://example.invalid/ev-col/none/{suffix}"),
        retrieved_at: fixture_ts(),
        content_type: Some("text/plain".into()),
        mime_type: Some("text/plain".into()),
        content_length: Some(4),
        sha256: format!("{:0<64}", Uuid::now_v7().simple()),
        storage_path: format!("s3://raw-evidence/ev-col/none/{suffix}"),
        http_status: Some(200),
        http_headers: json!({}),
        metadata: json!({}),
        collector_version: "0.1.0".into(),
    };
    store.insert_raw_evidence(&unlinked, &[]).await?;
    if !store
        .list_collections_by_raw_evidence(unlinked.id, 100)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "空的 collection_ids 應讓證據不屬於任何集合".into(),
        });
    }

    let missing_id = Uuid::now_v7();
    let doomed = RawEvidence {
        id: Uuid::now_v7(),
        source_id: source.id,
        connector_id: connector.id,
        external_id: Some(format!("ev-col-fk-{suffix}")),
        source_url: format!("https://example.invalid/ev-col/fk/{suffix}"),
        retrieved_at: fixture_ts(),
        content_type: Some("text/plain".into()),
        mime_type: Some("text/plain".into()),
        content_length: Some(4),
        sha256: format!("{:0<64}", Uuid::now_v7().simple()),
        storage_path: format!("s3://raw-evidence/ev-col/fk/{suffix}"),
        http_status: Some(200),
        http_headers: json!({}),
        metadata: json!({}),
        collector_version: "0.1.0".into(),
    };
    match store.insert_raw_evidence(&doomed, &[missing_id]).await {
        Err(StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "不存在的 collection_id 應回 ConstraintViolation，實際是 {other:?}"
                ),
            });
        }
    }
    if store.get_raw_evidence(doomed.id).await?.is_some() {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "FK 失敗後不該留下「證據寫了、關聯沒寫」的半套狀態".into(),
        });
    }

    if !store
        .unlink_collection_source(collection_b.id, source.id)
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "unlink_collection_source 對已掛上的來源應回 true".into(),
        });
    }
    if store
        .unlink_collection_source(collection_b.id, source.id)
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "unlink_collection_source 對已經拿掉的來源應回 false".into(),
        });
    }
    let after_unlink = store.list_collections_by_source(source.id, 100).await?;
    if after_unlink != vec![collection_a.id] {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "unlink 之後 list_collections_by_source 應只剩 {}，實際 {after_unlink:?}",
                collection_a.id
            ),
        });
    }
    if !store
        .unlink_collection_connector(collection_a.id, connector.id)
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "unlink_collection_connector 對已掛上的連接器應回 true".into(),
        });
    }
    if store
        .unlink_collection_connector(collection_a.id, connector.id)
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "unlink_collection_connector 對已經拿掉的連接器應回 false".into(),
        });
    }

    let document = Document {
        id: Uuid::now_v7(),
        object_type: DocumentType::Advisory,
        schema_version: "1.0".into(),
        title: Some(format!("ev-col-doc-{suffix}")),
        body: Some("body".into()),
        summary: None,
        language: None,
        author: None,
        published_at: None,
        modified_at: None,
        observed_at: fixture_ts(),
        collected_at: fixture_ts(),
        source_url: None,
        canonical_url: None,
        normalized_content_hash: None,
        confidence: 0.9,
        labels: vec![],
        attributes: json!({}),
        external_key: None,
        simhash: None,
        duplicate_of: None,
    };
    store.put_document(&document).await?;
    store
        .link_collection_object(collection_a.id, document.id)
        .await?;
    if !store
        .list_collection_objects(collection_a.id, 100)
        .await?
        .contains(&document.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "剛寫入的 collection_objects 讀不到".into(),
        });
    }
    if !store.delete_document(document.id).await? {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "刪剛寫入的 document 應回 true".into(),
        });
    }
    if store
        .list_collection_objects(collection_a.id, 100)
        .await?
        .contains(&document.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "刪文件後 collection_objects 應被 FK CASCADE 清掉".into(),
        });
    }
    Ok(())
}

fn conformance_err(message: String) -> StorageError {
    StorageError::Unknown {
        backend: "conformance",
        message,
    }
}

fn conformance_collection(name: String) -> Collection {
    Collection {
        id: Uuid::now_v7(),
        workspace_id: None,
        name,
        description: None,
        status: "active".into(),
        priority: 1,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    }
}

/// 集合↔來源／連接器的**批次**關聯寫入必須是全有或全無。
///
/// 1. `link_collection_members` 一批全部合法 → 全部掛上；重送同一批不報錯（冪等）。
/// 2. 一批中有一筆不存在的 source id → `ConstraintViolation`，**同批其他合法的也不能掛上**。
/// 3. 一批中有一筆不存在的 connector id → 同上（source 與 connector 混在同一批）。
/// 4. `create_collection_with_members` 關聯有一筆無效 → 集合本身也不存在。
/// 5. `create_collection_with_members` 全部合法 → 集合與關聯都寫入。
pub async fn assert_collection_member_links_atomic<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    let suffix = Uuid::now_v7().simple().to_string();
    let mut sources = Vec::new();
    for i in 0..2 {
        let source = Source {
            id: Uuid::now_v7(),
            name: format!("link-batch-src-{i}-{suffix}"),
            source_type: SourceType::Rss,
            platform: None,
            base_url: Some("https://example.invalid/link-batch".into()),
            description: None,
            language: None,
            country: None,
            enabled: true,
            collection_policy: json!({}),
            created_at: fixture_ts(),
            updated_at: fixture_ts(),
            last_seen: None,
        };
        store.put_source(&source).await?;
        sources.push(source.id);
    }
    let connector = Connector {
        id: Uuid::now_v7(),
        source_id: sources[0],
        name: format!("link-batch-conn-{suffix}"),
        connector_type: "rss".into(),
        version: "0.1.0".into(),
        enabled: false,
        configuration: json!({}),
        credential_reference: None,
        schedule: None,
        rate_limit: json!({}),
        timeout: json!({}),
        proxy_reference: None,
        checkpoint: json!({}),
        last_run: None,
        last_success: None,
        status: "idle".into(),
        error_count: 0,
    };
    store.put_connector(&connector).await?;

    // 1. 全部合法。
    let ok = conformance_collection(format!("link-batch-ok-{suffix}"));
    store.put_collection(&ok).await?;
    store
        .link_collection_members(ok.id, &sources, &[connector.id])
        .await?;
    store
        .link_collection_members(ok.id, &sources, &[connector.id])
        .await?;
    let linked = store.list_collection_sources(ok.id, 100).await?;
    if linked.len() != 2 || !sources.iter().all(|s| linked.contains(s)) {
        return Err(conformance_err(format!(
            "link_collection_members 應掛上兩個來源（重送冪等），實際 {linked:?}"
        )));
    }
    if store.list_collection_connectors(ok.id, 100).await? != vec![connector.id] {
        return Err(conformance_err(
            "link_collection_members 應掛上 connector".into(),
        ));
    }

    // 2. 一批中夾一筆不存在的 source。
    let partial = conformance_collection(format!("link-batch-partial-{suffix}"));
    store.put_collection(&partial).await?;
    let missing = Uuid::now_v7();
    match store
        .link_collection_members(partial.id, &[sources[0], missing, sources[1]], &[])
        .await
    {
        Err(StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(conformance_err(format!(
                "批次中有不存在的 source id 應回 ConstraintViolation，實際 {other:?}"
            )));
        }
    }
    let after = store.list_collection_sources(partial.id, 100).await?;
    if !after.is_empty() {
        return Err(conformance_err(format!(
            "批次失敗後不可留下部分關聯（同批合法的也要回滾），實際 {after:?}"
        )));
    }

    // 3. source 合法、connector 不存在，混在同一批。
    match store
        .link_collection_members(partial.id, &sources, &[Uuid::now_v7()])
        .await
    {
        Err(StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(conformance_err(format!(
                "批次中有不存在的 connector id 應回 ConstraintViolation，實際 {other:?}"
            )));
        }
    }
    if !store
        .list_collection_sources(partial.id, 100)
        .await?
        .is_empty()
    {
        return Err(conformance_err(
            "connector 寫入失敗時，同批的 source 關聯也必須回滾".into(),
        ));
    }

    // 4. 建集合 + 關聯，有一筆無效 → 集合也不存在。
    let doomed = conformance_collection(format!("link-batch-doomed-{suffix}"));
    match store
        .create_collection_with_members(&doomed, &[sources[0], Uuid::now_v7()], &[])
        .await
    {
        Err(StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(conformance_err(format!(
                "create_collection_with_members 關聯無效應回 ConstraintViolation，實際 {other:?}"
            )));
        }
    }
    if store.get_collection(doomed.id).await?.is_some() {
        return Err(conformance_err(
            "create_collection_with_members 失敗後不可留下集合本身".into(),
        ));
    }
    if store
        .list_collections_by_source(sources[0], 100)
        .await?
        .contains(&doomed.id)
    {
        return Err(conformance_err(
            "create_collection_with_members 失敗後不可留下關聯".into(),
        ));
    }

    // 5. 全部合法。
    let created = conformance_collection(format!("link-batch-created-{suffix}"));
    store
        .create_collection_with_members(&created, &sources, &[connector.id])
        .await?;
    if store.get_collection(created.id).await?.is_none()
        || store.list_collection_sources(created.id, 100).await?.len() != 2
        || store.list_collection_connectors(created.id, 100).await? != vec![connector.id]
    {
        return Err(conformance_err(
            "create_collection_with_members 成功後集合與關聯都要讀得到".into(),
        ));
    }
    Ok(())
}

/// Candidate 自然鍵 `(collection_id, candidate_type, normalized_value)` 查重
/// （`record_candidate_discovery`）。
///
/// 1. 第一次寫入 → `created = true`、`evidence_added = true`。
/// 2. 同自然鍵、新 id、同一份證據 → 沿用既有候選，`created = false`、
///    `evidence_added = false`；候選數與證據數都不變。
/// 3. 同自然鍵、不同證據 → 附加到既有候選（`evidence.candidate_id` 被改指既有候選）。
/// 4. 既有候選已 `rejected` → 再次發現後仍是 `rejected`、不新增候選，只附加證據。
/// 5. 不同集合的同值 → 各自一筆（自然鍵包含 collection_id）。
/// 6. 不同 candidate_type 的同值 → 各自一筆。
/// 7. 直接用 `put_candidate` 寫同自然鍵、不同 id → `Conflict`（唯一索引真的存在，
///    不是只有應用層在擋）。
pub async fn assert_candidate_natural_key<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    let suffix = Uuid::now_v7().simple().to_string();
    let col_a = conformance_collection(format!("cand-nk-a-{suffix}"));
    let col_b = conformance_collection(format!("cand-nk-b-{suffix}"));
    store.put_collection(&col_a).await?;
    store.put_collection(&col_b).await?;
    let value = format!("cand-nk-{suffix}");

    let make = |collection_id: Uuid, candidate_type: CandidateType| Candidate {
        id: Uuid::now_v7(),
        candidate_type,
        value: value.clone(),
        normalized_value: value.to_lowercase(),
        collection_id: Some(collection_id),
        discovered_by: "conformance".into(),
        discovery_method: "graph_expansion".into(),
        confidence: 0.4,
        score: 0.4,
        status: CandidateStatus::Pending,
        depth: 1,
        created_at: fixture_ts(),
        reviewed_at: None,
    };
    let evidence = |reason: &str| CandidateEvidence {
        id: Uuid::now_v7(),
        // 刻意放一個不相干的 id：契約是「以實際落地的候選為準」。
        candidate_id: Uuid::now_v7(),
        object_id: None,
        entity_id: None,
        relationship_id: None,
        raw_evidence_id: None,
        reason: reason.into(),
        weight: 0.4,
        created_at: fixture_ts(),
    };
    let count_in = |collection_id: Uuid| async move {
        store
            .list_candidates_by_collection(collection_id, None, None, 100)
            .await
            .map(|v| v.len())
    };

    // 1.
    let first = store
        .record_candidate_discovery(&make(col_a.id, CandidateType::Entity), &evidence("r1"))
        .await?;
    if !first.created || !first.evidence_added {
        return Err(conformance_err(format!(
            "第一次寫入應新建候選與證據，實際 {first:?}"
        )));
    }

    // 2. 重跑同一個發現。
    let again = store
        .record_candidate_discovery(&make(col_a.id, CandidateType::Entity), &evidence("r1"))
        .await?;
    if again.created || again.evidence_added || again.candidate_id != first.candidate_id {
        return Err(conformance_err(format!(
            "同自然鍵同證據應沿用既有候選且不重複附加證據，實際 {again:?}（既有 {}）",
            first.candidate_id
        )));
    }
    if count_in(col_a.id).await? != 1 {
        return Err(conformance_err("重跑後候選數應仍為 1".into()));
    }
    let ev = store
        .list_candidate_evidence_by_candidate(first.candidate_id, 100)
        .await?;
    if ev.len() != 1 {
        return Err(conformance_err(format!(
            "重跑後證據數應仍為 1，實際 {ev:?}"
        )));
    }

    // 3. 同自然鍵、不同證據。
    let more = store
        .record_candidate_discovery(&make(col_a.id, CandidateType::Entity), &evidence("r2"))
        .await?;
    if more.created || !more.evidence_added || more.candidate_id != first.candidate_id {
        return Err(conformance_err(format!(
            "不同證據應附加到既有候選，實際 {more:?}"
        )));
    }
    let ev = store
        .list_candidate_evidence_by_candidate(first.candidate_id, 100)
        .await?;
    if ev.len() != 2 || ev.iter().any(|e| e.candidate_id != first.candidate_id) {
        return Err(conformance_err(format!(
            "附加的證據必須指向既有候選，實際 {ev:?}"
        )));
    }

    // 4. 已拒絕的不復活。
    store
        .update_candidate_status(first.candidate_id, CandidateStatus::Rejected, fixture_ts())
        .await?;
    let revived = store
        .record_candidate_discovery(&make(col_a.id, CandidateType::Entity), &evidence("r3"))
        .await?;
    let status = store
        .get_candidate(first.candidate_id)
        .await?
        .map(|c| c.status);
    if revived.created
        || revived.candidate_id != first.candidate_id
        || status != Some(CandidateStatus::Rejected)
        || count_in(col_a.id).await? != 1
    {
        return Err(conformance_err(format!(
            "被拒的候選再次被發現應維持 rejected、不新增，實際 outcome={revived:?} status={status:?}"
        )));
    }
    if !revived.evidence_added {
        return Err(conformance_err("被拒的候選再次被發現仍要附加新證據".into()));
    }

    // 5. 不同集合。
    let other_col = store
        .record_candidate_discovery(&make(col_b.id, CandidateType::Entity), &evidence("r1"))
        .await?;
    if !other_col.created || other_col.candidate_id == first.candidate_id {
        return Err(conformance_err(format!(
            "不同集合的同值應各自一筆候選，實際 {other_col:?}"
        )));
    }

    // 6. 不同 candidate_type。
    let other_type = store
        .record_candidate_discovery(&make(col_a.id, CandidateType::Source), &evidence("r1"))
        .await?;
    if !other_type.created || count_in(col_a.id).await? != 2 {
        return Err(conformance_err(format!(
            "不同 candidate_type 的同值應各自一筆候選，實際 {other_type:?}"
        )));
    }

    // 7. 唯一索引在 DB 層真的存在。
    match store
        .put_candidate(&make(col_a.id, CandidateType::Entity))
        .await
    {
        Err(StorageError::Conflict { .. }) => {}
        other => {
            return Err(conformance_err(format!(
                "直接寫入同自然鍵、不同 id 的候選應撞唯一索引回 Conflict，實際 {other:?}"
            )));
        }
    }
    Ok(())
}

/// 候選已存在時，兩個寫入者**同時**對它附加同一份證據：兩邊都不能回錯，
/// 最後只能多一列證據，且恰好一邊回 `evidence_added`。
///
/// 只給有真正併發寫入的後端用（Postgres）。`rounds` 輪各自用新的自然鍵，
/// 用來提高撞上競態的機率——單輪通過不代表沒有競態。
pub async fn assert_candidate_discovery_concurrent<S>(
    store: &S,
    rounds: usize,
) -> Result<(), StorageError>
where
    S: RelationalStore + Clone + Send + Sync + 'static,
{
    let suffix = Uuid::now_v7().simple().to_string();
    let col = conformance_collection(format!("cand-conc-{suffix}"));
    store.put_collection(&col).await?;

    for round in 0..rounds {
        let value = format!("cand-conc-{suffix}-{round}");
        let make = || Candidate {
            id: Uuid::now_v7(),
            candidate_type: CandidateType::Entity,
            value: value.clone(),
            normalized_value: value.clone(),
            collection_id: Some(col.id),
            discovered_by: "conformance".into(),
            discovery_method: "graph_expansion".into(),
            confidence: 0.4,
            score: 0.4,
            status: CandidateStatus::Pending,
            depth: 1,
            created_at: fixture_ts(),
            reviewed_at: None,
        };
        let evidence = || CandidateEvidence {
            id: Uuid::now_v7(),
            candidate_id: Uuid::now_v7(),
            object_id: None,
            entity_id: None,
            relationship_id: None,
            raw_evidence_id: None,
            reason: "concurrent".into(),
            weight: 0.4,
            created_at: fixture_ts(),
        };
        // 先讓候選存在：「新建候選」那條路被唯一索引排隊（輸家等贏家 commit，
        // 那時證據已一併 commit），不會出現重複證據。競態只在「候選已存在、
        // 兩邊同時附加同一份新證據」時發生——兩邊都走 DO NOTHING，沒有東西讓它們互等。
        let seed = store
            .record_candidate_discovery(
                &make(),
                &CandidateEvidence {
                    reason: "seed".into(),
                    ..evidence()
                },
            )
            .await?;
        if !seed.created {
            return Err(conformance_err(format!(
                "第 {round} 輪 seed 應新建候選，實際 {seed:?}"
            )));
        }
        let (a, b) = (store.clone(), store.clone());
        let (ca, ea, cb, eb) = (make(), evidence(), make(), evidence());
        let (ra, rb) = tokio::join!(
            tokio::spawn(async move { a.record_candidate_discovery(&ca, &ea).await }),
            tokio::spawn(async move { b.record_candidate_discovery(&cb, &eb).await }),
        );
        let ra = ra.map_err(|e| conformance_err(format!("第 {round} 輪任務 panic：{e}")))??;
        let rb = rb.map_err(|e| conformance_err(format!("第 {round} 輪任務 panic：{e}")))??;

        if ra.candidate_id != seed.candidate_id
            || rb.candidate_id != seed.candidate_id
            || ra.created
            || rb.created
            || (ra.evidence_added as u8 + rb.evidence_added as u8) != 1
        {
            return Err(conformance_err(format!(
                "第 {round} 輪併發附加同一份證據：兩邊都應沿用 seed 候選、恰好一邊附加證據，實際 a={ra:?} b={rb:?}"
            )));
        }
        let ev = store
            .list_candidate_evidence_by_candidate(ra.candidate_id, 100)
            .await?;
        if ev.len() != 2 {
            return Err(conformance_err(format!(
                "第 {round} 輪 seed + 併發寫入同一份證據後應只有 2 列證據，實際 {}",
                ev.len()
            )));
        }
    }
    Ok(())
}

/// SPEC §15／§16 的查詢能力：Stage 1～4 的候選查詢 + duplicate group 的兩個反查。
///
/// 每次呼叫用新的 UUID 當鍵（`external_key`／`canonical_url`／content hash 都含 UUID），
/// 因為 e2e 共用同一個 Postgres，寫死字串會被其他測試的殘留資料干擾。
async fn assert_dedup_queries<S: RelationalStore>(
    store: &S,
    base: &Document,
) -> Result<(), StorageError> {
    let run = Uuid::now_v7();
    let key = format!("conformance-platform|{run}");
    let url = format!("https://example.invalid/conformance/{run}");
    // 假裝成 SHA256（64 個十六進位字元）：真實資料長這樣，欄位長度限制才測得到。
    let hash = format!("{}{}", run.simple(), run.simple());

    // canonical 先寫（id 較小），duplicate 後寫。查詢契約是「依 id 升序」，
    // 所以 canonical 必須是候選清單的第一筆。
    let mut canonical = base.clone();
    canonical.id = Uuid::now_v7();
    canonical.external_key = Some(key.clone());
    canonical.canonical_url = Some(url.clone());
    canonical.normalized_content_hash = Some(hash.clone());
    // 0x0F0F... 與下面 duplicate 的 fingerprint 只差 1 個 bit。
    canonical.simhash = Some(0x0F0F_0F0F_0F0F_0F0F);
    canonical.duplicate_of = None;
    store.put_document(&canonical).await?;

    let mut duplicate = base.clone();
    duplicate.id = Uuid::now_v7();
    duplicate.external_key = Some(key.clone());
    duplicate.canonical_url = Some(url.clone());
    duplicate.normalized_content_hash = Some(hash.clone());
    duplicate.simhash = Some(0x0F0F_0F0F_0F0F_0F0E);
    duplicate.duplicate_of = Some(canonical.id);
    store.put_document(&duplicate).await?;

    // 三個 dedup 欄位必須能原樣讀回來——特別是 simhash：它是 u64 的位元重解讀，
    // backend 若把它當數值轉換（例如走浮點）會靜默改值。
    let got = store
        .get_document(duplicate.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛寫入的 duplicate document 讀不到".into(),
        })?;
    assert_eq_debug("document_dedup_fields", &duplicate, &got);

    let by_key = store
        .find_document_ids_by_external_key(&key, duplicate.id, 10)
        .await?;
    assert_only(&by_key, canonical.id, "find_document_ids_by_external_key")?;
    let by_url = store
        .find_document_ids_by_canonical_url(&url, duplicate.id, 10)
        .await?;
    assert_only(&by_url, canonical.id, "find_document_ids_by_canonical_url")?;
    let by_hash = store
        .find_document_ids_by_content_hash(&hash, duplicate.id, 10)
        .await?;
    assert_only(&by_hash, canonical.id, "find_document_ids_by_content_hash")?;

    // `before` 是嚴格小於：用 canonical 自己當 before 時，比它新的 duplicate 不該出現
    // （否則 duplicate_of 會形成環），它自己當然也不該出現。
    let earlier_than_canonical = store
        .find_document_ids_by_external_key(&key, canonical.id, 10)
        .await?;
    if earlier_than_canonical.contains(&canonical.id)
        || earlier_than_canonical.contains(&duplicate.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "find_document_ids_by_external_key 的 before 必須是嚴格小於，實際回 {earlier_than_canonical:?}"
            ),
        });
    }

    // Stage 4：距離 1 的候選要找得到；距離上限 0 時同一筆不該出現。
    let near = store
        .find_simhash_candidates(duplicate.simhash.expect("simhash"), 3, duplicate.id, 500)
        .await?;
    if !near.iter().any(|c| c.id == canonical.id) {
        return Err(StorageError::NotFound {
            message: format!(
                "find_simhash_candidates(max_distance=3) 應找到距離 1 的 canonical {}，實際回 {} 筆",
                canonical.id,
                near.len()
            ),
        });
    }
    let exact = store
        .find_simhash_candidates(duplicate.simhash.expect("simhash"), 0, duplicate.id, 500)
        .await?;
    if exact.iter().any(|c| c.id == canonical.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_simhash_candidates(max_distance=0) 不該回距離 1 的候選".into(),
        });
    }

    let group = DuplicateGroup {
        id: Uuid::now_v7(),
        canonical_object_id: canonical.id,
        member_object_id: Some(duplicate.id),
        member_raw_evidence_id: None,
        method: "content_sha256".into(),
        similarity: 1.0,
        first_seen: fixture_ts(),
        model: None,
    };
    store.put_duplicate_group(&group).await?;
    let by_member = store
        .get_duplicate_group_by_member(duplicate.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "get_duplicate_group_by_member 讀不到剛寫入的 group".into(),
        })?;
    assert_eq_debug("duplicate_group_by_member", &group, &by_member);
    let by_canonical = store
        .list_duplicate_groups_by_canonical(canonical.id, 10)
        .await?;
    if by_canonical.len() != 1 || by_canonical[0] != group {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_duplicate_groups_by_canonical 應回 1 筆相符 group，實際 {} 筆",
                by_canonical.len()
            ),
        });
    }
    Ok(())
}

/// ADR-018 M-a：`upsert_resolution_candidate` 依 `(a,b,method)` 的語意，
/// 以及 `update_resolution_candidate_status_if`／`update_pending_resolution_candidates_for_pair`。
///
/// 驗的是**做錯了不會報錯**的地方：換回 `ON CONFLICT (id)` 會在第二次寫入撞 UNIQUE；
/// 少了 `WHERE status = pending` 會讓重跑把人審過的 rejected 的分數改掉；
/// 把 id 換成新值會讓外部參照（Review 畫面、ai_runs）失效。
async fn assert_resolution_candidate_upsert<S: RelationalStore>(
    store: &S,
    template: &Entity,
    run: Uuid,
) -> Result<(), StorageError> {
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };
    // 專屬的一對 Entity：pair 結案的筆數斷言不能被其他段落寫進同一對的候選干擾。
    let mut pair = Vec::new();
    for side in ["x", "y"] {
        let name = format!("conformance-upsert-{side}-{run}");
        let e = Entity {
            id: Uuid::now_v7(),
            name: name.clone(),
            normalized_name: name,
            ..template.clone()
        };
        store.put_entity(&e).await?;
        pair.push(e);
    }
    let (first, second) = (&pair[0], &pair[1]);
    // 用一個專屬 method 名，避免與上面那段 fixture 的 (a,b,method) 撞在一起。
    let method = format!("conformance-upsert-{run}");
    let (a, b) = ResolutionCandidate::ordered_pair(first.id, second.id);
    let original = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id: a,
        entity_b_id: b,
        score: 0.30,
        method: method.clone(),
        evidence: json!({"round": 1}),
        status: ResolutionStatus::Pending,
        created_at: fixture_ts(),
        reviewed_at: None,
    };
    let stored = store.upsert_resolution_candidate(&original).await?;
    if stored != original {
        return Err(fail(format!(
            "首次 upsert 應原樣寫入並回傳，實際 {stored:?}"
        )));
    }

    // 同一對同一 method、新 id 再寫 → 一列、score／evidence 更新、id 不變。
    let rerun = ResolutionCandidate {
        id: Uuid::now_v7(),
        score: 0.65,
        evidence: json!({"round": 2}),
        created_at: fixture_ts() + chrono::Duration::seconds(60),
        ..original.clone()
    };
    let stored = store.upsert_resolution_candidate(&rerun).await?;
    if stored.id != original.id
        || stored.score != 0.65
        || stored.evidence != json!({"round": 2})
        || stored.status != ResolutionStatus::Pending
        || stored.created_at != original.created_at
    {
        return Err(fail(format!(
            "重跑 upsert 應沿用第一次的 id／created_at、刷新 score／evidence，實際 {stored:?}。\
             若這裡報 Conflict，代表 adapter 還是 ON CONFLICT (id)"
        )));
    }
    if store.get_resolution_candidate(rerun.id).await?.is_some() {
        return Err(fail("重跑 upsert 不該用新 id 長出第二列".into()));
    }
    let same_pair: Vec<_> = store
        .list_resolution_candidates_by_entity(a, None, None, 100)
        .await?
        .into_iter()
        .filter(|c| c.method == method)
        .collect();
    if same_pair.len() != 1 {
        return Err(fail(format!(
            "同一對同一 method 應只有一列，實際 {}",
            same_pair.len()
        )));
    }

    // 反向傳入仍由 CHECK 擋下（不自動排序）。
    let reversed = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id: b,
        entity_b_id: a,
        ..original.clone()
    };
    match store.upsert_resolution_candidate(&reversed).await {
        Err(StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(fail(format!(
                "upsert 反向的候選對應回 ConstraintViolation，實際 {other:?}"
            )));
        }
    }

    // 不同 method → 兩列。
    let other_method = ResolutionCandidate {
        id: Uuid::now_v7(),
        method: format!("{method}-other"),
        ..original.clone()
    };
    let stored_other = store.upsert_resolution_candidate(&other_method).await?;
    if stored_other.id != other_method.id {
        return Err(fail("不同 method 應是另一列".into()));
    }

    // CAS：expected 不符 → false 且不動；符合 → true。
    let reviewed_at = fixture_ts() + chrono::Duration::seconds(90);
    if store
        .update_resolution_candidate_status_if(
            original.id,
            ResolutionStatus::Confirmed,
            ResolutionStatus::Rejected,
            reviewed_at,
        )
        .await?
    {
        return Err(fail(
            "update_resolution_candidate_status_if 在 status 不符時應回 false".into(),
        ));
    }
    if !store
        .update_resolution_candidate_status_if(
            original.id,
            ResolutionStatus::Pending,
            ResolutionStatus::Rejected,
            reviewed_at,
        )
        .await?
    {
        return Err(fail(
            "update_resolution_candidate_status_if 在 status 相符時應回 true".into(),
        ));
    }

    // 已 Rejected 的再 upsert → 完全不變，回傳既有列。
    let after_reject = ResolutionCandidate {
        id: Uuid::now_v7(),
        score: 0.99,
        evidence: json!({"round": 3}),
        ..original.clone()
    };
    let stored = store.upsert_resolution_candidate(&after_reject).await?;
    if stored.id != original.id
        || stored.status != ResolutionStatus::Rejected
        || stored.score != 0.65
        || stored.evidence != json!({"round": 2})
        || stored.reviewed_at != Some(reviewed_at)
    {
        return Err(fail(format!(
            "已 Rejected 的候選重跑 upsert 必須完全不變（不能打回 Pending、不能改分數），\
             實際 {stored:?}"
        )));
    }

    // 依 pair 結案：只動 pending，傳入順序顛倒也要找得到。
    let changed = store
        .update_pending_resolution_candidates_for_pair(
            b,
            a,
            ResolutionStatus::Confirmed,
            reviewed_at,
        )
        .await?;
    if changed != 1 {
        return Err(fail(format!(
            "update_pending_resolution_candidates_for_pair 應只改到 1 筆 pending（另一筆已 Rejected），\
             實際 {changed}"
        )));
    }
    let closed = store
        .get_resolution_candidate(other_method.id)
        .await?
        .ok_or_else(|| fail("pair 結案後讀不到候選".into()))?;
    let still_rejected = store
        .get_resolution_candidate(original.id)
        .await?
        .ok_or_else(|| fail("pair 結案後讀不到候選".into()))?;
    if closed.status != ResolutionStatus::Confirmed
        || still_rejected.status != ResolutionStatus::Rejected
    {
        return Err(fail(format!(
            "pair 結案應只把 pending 改成 Confirmed、Rejected 不動，實際 {:?}／{:?}",
            closed.status, still_rejected.status
        )));
    }
    Ok(())
}

/// V0.2 §3／§4／§5／§7：alias／identifier／resolution candidate／merge history。
///
/// 這裡驗的重點不是「寫得進去讀得回來」，而是**做錯了不會報錯的地方**：
///
/// 1. `(namespace, normalized_value)` 的唯一鍵真的存在——沒有它，兩個 Entity
///    可以各自宣稱同一個 domain，「exact identifier」就不再是合併依據。
/// 2. `entity_a_id < entity_b_id` 的 CHECK 真的擋得住——沒有它，同一對候選
///    會存成兩列，Review 畫面出現重複項目而且不會有任何錯誤。
/// 3. `(a, b, method)` 的唯一鍵真的存在——沒有它，每跑一次 resolver 就長一批新列。
/// 4. `repointed_references` 原樣讀得回來——它是 undo 的**全部**依據，
///    少一筆就少還原一個參照（SPEC Acceptance C）。
/// 5. `merged_into` 與 `merged_relationships` 原樣讀得回來（Phase 1e）。
///    漏掉的話下一棒 merge 實作寫進去、讀出來卻永遠是空，而且不會報錯。
/// 6. `update_resolution_candidate_status` 真的改到列、不存在的 id 回 false
///    （ADR-012 Step 0）。漏掉的話下一棒自動核准寫進去、讀出來卻永遠是 Pending。
/// 7. `auto_approval_audit` 原樣讀得回來（ADR-012 Step 0）。漏掉的話稽核 JSON
///    寫進去讀出來永遠是 None，出事時分不出哪些合併沒有人類看過。
async fn assert_v0_2_resolution_queries<S: RelationalStore>(
    store: &S,
    entity: &Entity,
    source_id: Uuid,
) -> Result<(), StorageError> {
    let run = Uuid::now_v7();

    // --- §3 alias ---------------------------------------------------------
    let alias = EntityAlias {
        id: Uuid::now_v7(),
        entity_id: entity.id,
        alias: format!("conformance-alias-{run}"),
        alias_type: "localized_name".into(),
        source_id: Some(source_id),
        confidence: 0.75,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
    };
    store.put_entity_alias(&alias).await?;
    assert_eq_debug(
        "entity_alias",
        &alias,
        &store
            .get_entity_alias(alias.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 entity_alias 讀不到".into(),
            })?,
    );
    // source_id 可為 NULL——resolver 自己推導的 alias 沒有來源可指。
    let derived = EntityAlias {
        id: Uuid::now_v7(),
        source_id: None,
        ..alias.clone()
    };
    store.put_entity_alias(&derived).await?;
    assert_eq_debug(
        "entity_alias_without_source",
        &derived,
        &store.get_entity_alias(derived.id).await?.expect("alias"),
    );

    let listed = store.list_entity_aliases_by_entity(entity.id, 100).await?;
    if !listed.iter().any(|a| a.id == alias.id) {
        return Err(StorageError::NotFound {
            message: "list_entity_aliases_by_entity 查不到剛寫入的 alias".into(),
        });
    }
    if listed.iter().any(|a| a.entity_id != entity.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_entity_aliases_by_entity 回了不屬於該 entity 的列".into(),
        });
    }
    if !store
        .list_entity_aliases_by_entity(Uuid::now_v7(), 100)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_entity_aliases_by_entity 對不存在的 entity_id 回了資料".into(),
        });
    }

    // --- §4 identifier ----------------------------------------------------
    let namespace = format!("conformance-ns-{run}");
    // `normalized_value` 必須帶 run id：conformance 不 TRUNCATE 共用表，
    // `find_entity_identifiers_by_normalized_value` 的 limit 夾在 1..=100，
    // 固定用 `example.com` 時舊列累積超過 100 筆，新列就被 ASC LIMIT 擠掉，
    // 看起來像「剛寫入的識別碼查不到」。2026-09-16 本機 Postgres 實測
    // `normalized_value = 'example.com'` 已有 102 列。
    let normalized_value = format!("example.com-{run}");
    let identifier = EntityIdentifier {
        id: Uuid::now_v7(),
        entity_id: entity.id,
        namespace: namespace.clone(),
        value: format!("Example.COM-{run}"),
        normalized_value: normalized_value.clone(),
        confidence: 0.95,
        source_id: None,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
    };
    store.put_entity_identifier(&identifier).await?;
    assert_eq_debug(
        "entity_identifier",
        &identifier,
        &store
            .get_entity_identifier(identifier.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 entity_identifier 讀不到".into(),
            })?,
    );
    let listed = store
        .list_entity_identifiers_by_entity(entity.id, 100)
        .await?;
    if !listed.iter().any(|i| i.id == identifier.id) {
        return Err(StorageError::NotFound {
            message: "list_entity_identifiers_by_entity 查不到剛寫入的識別碼".into(),
        });
    }

    // 同一個 (namespace, normalized_value) 換一個 id 再寫 → 必須是 Conflict。
    // 這個衝突是 resolution 的訊號，不是可以忽略的雜訊（見 trait 說明）。
    let clashing = EntityIdentifier {
        id: Uuid::now_v7(),
        ..identifier.clone()
    };
    match store.put_entity_identifier(&clashing).await {
        Err(StorageError::Conflict { .. }) => {}
        other => {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "(namespace, normalized_value) 應為 UNIQUE，重複寫入卻得到 {other:?}。\
                     少了這個唯一鍵，兩個 Entity 可以各自宣稱同一個識別碼，\
                     SPEC §6 的 exact identifier 就不再是合併依據"
                ),
            });
        }
    }
    // 同一個值換 namespace 必須寫得進去——namespace 存在的意義就是把
    // 「40 位 hex 是 SHA-1 還是 git commit」這種歧義分開（V0.1 報告 T10）。
    let other_namespace = EntityIdentifier {
        id: Uuid::now_v7(),
        namespace: format!("{namespace}-other"),
        ..identifier.clone()
    };
    store.put_entity_identifier(&other_namespace).await?;

    // 反查既有 owner：UNIQUE (namespace, normalized_value) 保證最多一筆。
    // 兩個欄位都要比到——只比其中一個會讓 resolver 把別人的識別碼當成自己的。
    let owner = store
        .find_entity_identifier_owner(&namespace, &normalized_value)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "find_entity_identifier_owner 查不到剛寫入的識別碼".into(),
        })?;
    assert_eq_debug("find_entity_identifier_owner", &identifier, &owner);
    if store
        .find_entity_identifier_owner(&namespace, &format!("absent-{run}"))
        .await?
        .is_some()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_entity_identifier_owner 對不存在的 normalized_value 回了資料".into(),
        });
    }
    if store
        .find_entity_identifier_owner(&format!("{namespace}-absent"), &normalized_value)
        .await?
        .is_some()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_entity_identifier_owner 只比對了 normalized_value、忽略了 namespace"
                .into(),
        });
    }

    // 不限 namespace：同一個 normalized_value 掛在兩個 namespace 下都要回。
    // 這是 account_handle 的查詢形狀，不是 exact_identifier 的精確 owner 查詢。
    let by_value = store
        .find_entity_identifiers_by_normalized_value(&normalized_value, 100)
        .await?;
    if !by_value.iter().any(|i| i.id == identifier.id) {
        return Err(StorageError::NotFound {
            message: "find_entity_identifiers_by_normalized_value 查不到剛寫入的識別碼".into(),
        });
    }
    if !by_value.iter().any(|i| i.id == other_namespace.id) {
        return Err(StorageError::NotFound {
            message:
                "find_entity_identifiers_by_normalized_value 必須回所有 namespace 底下同值的列，\
                 不能只回第一筆"
                    .into(),
        });
    }
    if !store
        .find_entity_identifiers_by_normalized_value(&format!("absent-{run}"), 100)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_entity_identifiers_by_normalized_value 對不存在的值回了資料".into(),
        });
    }

    // --- §5 resolution candidate -----------------------------------------
    // 需要第二個 Entity。normalized_name 必須含 run-specific UUID，理由同上面
    // 的 entity fixture：(entity_type, normalized_name) 是 UNIQUE。
    let other_name = format!("conformance-entity-{run}");
    let other_entity = Entity {
        id: Uuid::now_v7(),
        entity_type: entity.entity_type,
        name: other_name.clone(),
        normalized_name: other_name.to_ascii_lowercase(),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    store.put_entity(&other_entity).await?;

    // 反向查詢 alias 文字：兩個不同 Entity 可以共用同一個別名（「Apple」可以是
    // 公司也可以是水果）。SPEC §6 的 alias 方法就是靠這條找出候選對。
    let shared_alias_text = format!("shared-alias-{run}");
    let alias_on_first = EntityAlias {
        id: Uuid::now_v7(),
        entity_id: entity.id,
        alias: shared_alias_text.clone(),
        alias_type: "shared".into(),
        source_id: Some(source_id),
        confidence: 0.6,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
    };
    let alias_on_second = EntityAlias {
        id: Uuid::now_v7(),
        entity_id: other_entity.id,
        alias: shared_alias_text.clone(),
        alias_type: "shared".into(),
        source_id: None,
        confidence: 0.55,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
    };
    store.put_entity_alias(&alias_on_first).await?;
    store.put_entity_alias(&alias_on_second).await?;
    let by_text = store
        .find_entity_aliases_by_text(&shared_alias_text, 100)
        .await?;
    if !by_text.iter().any(|a| a.id == alias_on_first.id)
        || !by_text.iter().any(|a| a.id == alias_on_second.id)
    {
        return Err(StorageError::NotFound {
            message: format!(
                "find_entity_aliases_by_text 應回兩個 Entity 的同名 alias，實際 {} 筆",
                by_text.len()
            ),
        });
    }
    if by_text.iter().any(|a| a.alias != shared_alias_text) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_entity_aliases_by_text 回了 alias 文字不符的列".into(),
        });
    }
    if !store
        .find_entity_aliases_by_text(&format!("absent-alias-{run}"), 100)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_entity_aliases_by_text 對不存在的文字回了資料".into(),
        });
    }

    let (a, b) = ResolutionCandidate::ordered_pair(entity.id, other_entity.id);
    let candidate = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id: a,
        entity_b_id: b,
        score: 0.91,
        method: "exact_identifier".into(),
        evidence: json!({"namespace": namespace, "normalized_value": "example.com"}),
        status: ResolutionStatus::Pending,
        created_at: fixture_ts(),
        reviewed_at: None,
    };
    store.put_resolution_candidate(&candidate).await?;
    assert_eq_debug(
        "resolution_candidate",
        &candidate,
        &store
            .get_resolution_candidate(candidate.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 resolution_candidate 讀不到".into(),
            })?,
    );

    // CHECK constraint：反過來寫必須被擋下。擋不住的話同一對會有兩列。
    let reversed = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id: b,
        entity_b_id: a,
        ..candidate.clone()
    };
    match store.put_resolution_candidate(&reversed).await {
        Err(StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "entity_a_id < entity_b_id 的 CHECK 應擋下反向的候選對，實際得到 {other:?}。\
                     候選對是無向的，(A,B) 與 (B,A) 存成兩列會讓 Review 出現重複項目"
                ),
            });
        }
    }

    // UNIQUE (entity_a_id, entity_b_id, method)：換 id 重寫同一組必須是 Conflict。
    // 少了它，每跑一次 resolver 就長一批新列。
    let duplicate_method = ResolutionCandidate {
        id: Uuid::now_v7(),
        ..candidate.clone()
    };
    match store.put_resolution_candidate(&duplicate_method).await {
        Err(StorageError::Conflict { .. }) => {}
        other => {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "(entity_a_id, entity_b_id, method) 應為 UNIQUE，實際得到 {other:?}"
                ),
            });
        }
    }
    // 換一個 method 則是不同的候選，必須寫得進去。
    let other_method = ResolutionCandidate {
        id: Uuid::now_v7(),
        method: "normalized_name".into(),
        ..candidate.clone()
    };
    store.put_resolution_candidate(&other_method).await?;

    // cursor + status 過濾。
    let page = store
        .list_resolution_candidates(None, None, Some(next_uuid(other_method.id)), 10)
        .await?;
    assert_cursor_page(
        "list_resolution_candidates",
        other_method.id,
        page.iter().map(|i| i.id),
    )?;
    let pending = store
        .list_resolution_candidates(
            Some(ResolutionStatus::Pending),
            None,
            Some(next_uuid(other_method.id)),
            10,
        )
        .await?;
    assert_cursor_page(
        "list_resolution_candidates(pending)",
        other_method.id,
        pending.iter().map(|i| i.id),
    )?;
    if pending
        .iter()
        .any(|c| c.status != ResolutionStatus::Pending)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_resolution_candidates 回了其他狀態的候選".into(),
        });
    }
    // 反向斷言：少了它，一個完全忽略 status 參數的實作也會通過上面那一條。
    if store
        .list_resolution_candidates(
            Some(ResolutionStatus::Rejected),
            None,
            Some(next_uuid(other_method.id)),
            10,
        )
        .await?
        .iter()
        .any(|c| c.id == other_method.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message:
                "list_resolution_candidates(Rejected) 回了 pending 的候選——status 參數沒有生效"
                    .into(),
        });
    }
    if store
        .list_resolution_candidates(None, None, None, 0)
        .await?
        .len()
        != 1
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_resolution_candidates(limit=0) 應夾成 1 筆，limit 沒被夾住等於無界查詢"
                .into(),
        });
    }

    // method 過濾（全域待審佇列 GET /resolution-candidates?method=）：只回該 method。
    let by_method = store
        .list_resolution_candidates(
            None,
            Some("normalized_name"),
            Some(next_uuid(other_method.id)),
            10,
        )
        .await?;
    if !by_method.iter().any(|c| c.id == other_method.id)
        || by_method.iter().any(|c| c.method != "normalized_name")
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_resolution_candidates(method=normalized_name) 應只回該 method 且含剛寫入那筆，\
                 實際 {:?}",
                by_method.iter().map(|c| &c.method).collect::<Vec<_>>()
            ),
        });
    }

    assert_resolution_candidate_upsert(store, entity, run).await?;

    // 依 entity 反查：entity_a 或 entity_b 命中都算，不相關的那筆不能出現，
    // status 過濾要在 SQL 裡生效。
    let partner_small = Entity {
        id: Uuid::now_v7(),
        entity_type: entity.entity_type,
        name: format!("by-entity-small-{run}"),
        normalized_name: format!("by-entity-small-{run}"),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    let target = Entity {
        id: Uuid::now_v7(),
        entity_type: entity.entity_type,
        name: format!("by-entity-target-{run}"),
        normalized_name: format!("by-entity-target-{run}"),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    let partner_large = Entity {
        id: Uuid::now_v7(),
        entity_type: entity.entity_type,
        name: format!("by-entity-large-{run}"),
        normalized_name: format!("by-entity-large-{run}"),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    let unrelated_a = Entity {
        id: Uuid::now_v7(),
        entity_type: entity.entity_type,
        name: format!("by-entity-unrelated-a-{run}"),
        normalized_name: format!("by-entity-unrelated-a-{run}"),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    let unrelated_b = Entity {
        id: Uuid::now_v7(),
        entity_type: entity.entity_type,
        name: format!("by-entity-unrelated-b-{run}"),
        normalized_name: format!("by-entity-unrelated-b-{run}"),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    };
    store.put_entity(&partner_small).await?;
    store.put_entity(&target).await?;
    store.put_entity(&partner_large).await?;
    store.put_entity(&unrelated_a).await?;
    store.put_entity(&unrelated_b).await?;

    let hit_as_a = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id: target.id,
        entity_b_id: partner_large.id,
        score: 0.4,
        method: "normalized_name".into(),
        evidence: json!({"side": "a"}),
        status: ResolutionStatus::Pending,
        created_at: fixture_ts(),
        reviewed_at: None,
    };
    let hit_as_b = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id: partner_small.id,
        entity_b_id: target.id,
        score: 0.5,
        method: "alias".into(),
        evidence: json!({"side": "b"}),
        status: ResolutionStatus::Rejected,
        created_at: fixture_ts(),
        reviewed_at: None,
    };
    let unrelated = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id: unrelated_a.id,
        entity_b_id: unrelated_b.id,
        score: 0.9,
        method: "exact_identifier".into(),
        evidence: json!({"side": "unrelated"}),
        status: ResolutionStatus::Pending,
        created_at: fixture_ts(),
        reviewed_at: None,
    };
    store.put_resolution_candidate(&hit_as_a).await?;
    store.put_resolution_candidate(&hit_as_b).await?;
    store.put_resolution_candidate(&unrelated).await?;

    let by_entity = store
        .list_resolution_candidates_by_entity(target.id, None, None, 100)
        .await?;
    if !by_entity.iter().any(|c| c.id == hit_as_a.id) {
        return Err(StorageError::NotFound {
            message: "list_resolution_candidates_by_entity 從 entity_a_id 這一端查不到候選".into(),
        });
    }
    if !by_entity.iter().any(|c| c.id == hit_as_b.id) {
        return Err(StorageError::NotFound {
            message: "list_resolution_candidates_by_entity 從 entity_b_id 這一端查不到候選".into(),
        });
    }
    if by_entity.iter().any(|c| c.id == unrelated.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_resolution_candidates_by_entity 回了完全不相關的候選".into(),
        });
    }
    let pending_only = store
        .list_resolution_candidates_by_entity(target.id, Some(ResolutionStatus::Pending), None, 100)
        .await?;
    if !pending_only.iter().any(|c| c.id == hit_as_a.id) {
        return Err(StorageError::NotFound {
            message:
                "list_resolution_candidates_by_entity(Pending) 應回 entity_a 那筆 pending 候選"
                    .into(),
        });
    }
    if pending_only.iter().any(|c| c.id == hit_as_b.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message:
                "list_resolution_candidates_by_entity(Pending) 回了 Rejected 的候選——status 參數沒有生效"
                    .into(),
        });
    }

    // ADR-012 Step 0：`update_resolution_candidate_status` 必須真的改到列，
    // 不存在的 id 回 false（比照 mark_replayed）。這支方法現在還沒有生產呼叫端，
    // 漏掉的話下一棒自動核准會寫進去、讀出來卻永遠是 Pending，而且不會報錯。
    let reviewed_at = fixture_ts() + chrono::Duration::seconds(30);
    if !store
        .update_resolution_candidate_status(
            hit_as_a.id,
            ResolutionStatus::AutoConfirmed,
            reviewed_at,
        )
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_resolution_candidate_status 對既有列應回 true".into(),
        });
    }
    let after_status = store
        .get_resolution_candidate(hit_as_a.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛更新 status 的 resolution_candidate 讀不到".into(),
        })?;
    if after_status.status != ResolutionStatus::AutoConfirmed
        || after_status.reviewed_at != Some(reviewed_at)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "update_resolution_candidate_status 之後 status 應為 auto_confirmed、\
                 reviewed_at 應為呼叫端傳入的時間，實際是 status={:?} reviewed_at={:?}",
                after_status.status, after_status.reviewed_at
            ),
        });
    }
    if store
        .update_resolution_candidate_status(Uuid::now_v7(), ResolutionStatus::Rejected, reviewed_at)
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_resolution_candidate_status 對不存在的 id 應回 false".into(),
        });
    }

    // --- §7 merge history -------------------------------------------------
    let history = MergeHistory {
        id: Uuid::now_v7(),
        survivor_id: entity.id,
        merged_id: other_entity.id,
        reason: format!("conformance merge {run}"),
        operator: "conformance@example.invalid".into(),
        timestamp: fixture_ts(),
        repointed_references: vec![
            RepointedReference {
                table: "relationships".into(),
                row_id: Uuid::now_v7(),
                column: "target_object_id".into(),
                previous_value: other_entity.id,
            },
            RepointedReference {
                table: "entity_extractions".into(),
                row_id: Uuid::now_v7(),
                column: "entity_id".into(),
                previous_value: other_entity.id,
            },
        ],
        merged_relationships: Vec::new(),
        undone_at: None,
        auto_approval_audit: None,
    };
    store.put_merge_history(&history).await?;
    // repointed_references 是 undo 的全部依據：少一筆或順序錯掉都會少還原一個參照。
    assert_eq_debug(
        "merge_history",
        &history,
        &store
            .get_merge_history(history.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 merge_history 讀不到".into(),
            })?,
    );

    // 兩端都要查得到：「這個 canonical 吃掉了誰」與「這個 id 被併去哪了」。
    for (label, entity_id) in [
        ("survivor_id", history.survivor_id),
        ("merged_id", history.merged_id),
    ] {
        let rows = store.list_merge_history_by_entity(entity_id, 100).await?;
        if !rows.iter().any(|h| h.id == history.id) {
            return Err(StorageError::NotFound {
                message: format!(
                    "list_merge_history_by_entity 從 {label} 這一端查不到剛寫入的 merge。\
                     只支援單邊等於「舊 entity id 被併去哪了」查不到"
                ),
            });
        }
    }

    // Acceptance C：undo 之後這一列還在，只是多了 undone_at，
    // repointed_references 必須原封不動——否則歷史 evidence 就遺失了。
    let undone = MergeHistory {
        undone_at: Some(fixture_ts()),
        ..history.clone()
    };
    store.put_merge_history(&undone).await?;
    let after_undo =
        store
            .get_merge_history(history.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "標記 undone 之後 merge_history 讀不到了——歷史不可以消失".into(),
            })?;
    assert_eq_debug("merge_history_undone", &undone, &after_undo);
    if !store
        .list_merge_history_by_entity(history.survivor_id, 100)
        .await?
        .iter()
        .any(|h| h.id == history.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "已撤銷的 merge 不該從 list_merge_history_by_entity 消失（Acceptance C）"
                .into(),
        });
    }

    if !store
        .list_merge_history_by_entity(Uuid::now_v7(), 100)
        .await?
        .is_empty()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_merge_history_by_entity 對不存在的 entity_id 回了資料".into(),
        });
    }

    // Phase 1e：merged_into 與 merged_relationships 必須原樣讀回來。
    // 不驗證 merge 業務邏輯——只證明欄位能寫進去讀出來。漏掉的話下一棒
    // 的 merge 實作會把標記寫進去、讀出來卻永遠是 None／空陣列，而且不會報錯。
    let marked = Entity {
        merged_into: Some(entity.id),
        ..other_entity.clone()
    };
    store.put_entity(&marked).await?;
    assert_eq_debug(
        "entity_merged_into",
        &marked,
        &store
            .get_entity(marked.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入 merged_into 的 Entity 讀不到".into(),
            })?,
    );

    let absorbed = Relationship {
        id: Uuid::now_v7(),
        source_object_id: other_entity.id,
        relationship_type: RelationshipType::Affects,
        target_object_id: Uuid::now_v7(),
        confidence: 0.6,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        evidence_count: 1,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    let with_merged_rels = MergeHistory {
        merged_relationships: vec![MergedRelationship {
            absorbed_relationship_id: absorbed.id,
            absorber_relationship_id: Some(Uuid::now_v7()),
            absorbed_snapshot: absorbed,
            absorber_pre_merge: Some(AbsorberSnapshot {
                evidence_count: 3,
                confidence: 0.9,
                first_seen: fixture_ts(),
                last_seen: fixture_ts(),
            }),
            moved_evidence_ids: vec![Uuid::now_v7()],
        }],
        ..undone.clone()
    };
    store.put_merge_history(&with_merged_rels).await?;
    assert_eq_debug(
        "merge_history_merged_relationships",
        &with_merged_rels,
        &store
            .get_merge_history(history.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入 merged_relationships 的 merge_history 讀不到".into(),
            })?,
    );

    // ADR-012 Step 0：`auto_approval_audit` 必須能寫進去讀出來。
    // 漏掉的話下一棒自動核准會把稽核 JSON 寫進去、讀出來卻永遠是 None，
    // 而且不會報錯——出事時分不出哪些合併沒有人類看過。
    let with_audit = MergeHistory {
        auto_approval_audit: Some(json!({
            "decision_path": "score",
            "score": 0.95,
            "method": "exact_identifier",
        })),
        ..with_merged_rels.clone()
    };
    store.put_merge_history(&with_audit).await?;
    assert_eq_debug(
        "merge_history_auto_approval_audit",
        &with_audit,
        &store
            .get_merge_history(history.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入 auto_approval_audit 的 merge_history 讀不到".into(),
            })?,
    );

    Ok(())
}

/// V0.2 Phase 3 Step 1：Embedding metadata。
///
/// 驗四件事：put→find 命中、找不到回 None、UNIQUE 撞號回 Conflict、
/// list_embeddings_by_target 多筆依 id 升序。
async fn assert_embedding_queries<S: RelationalStore>(
    store: &S,
    target_id: Uuid,
) -> Result<(), StorageError> {
    let minilm = "huggingface/sentence-transformers/all-MiniLM-L6-v2";
    let e5 = "intfloat/multilingual-e5-small-int8";
    let hash_a = "a".repeat(64);
    let hash_b = "b".repeat(64);

    // id 先產生再排序：UUID v7 同一毫秒內後 74 bit 是隨機的，
    // 不能假設「後寫的一定比較大」。主鍵仍用 now_v7，避免共用 Postgres
    // 重跑 conformance 時撞到上一輪留下的固定 id。
    let mut ids = [Uuid::now_v7(), Uuid::now_v7()];
    ids.sort();
    let first_id = ids[0];
    let second_id = ids[1];
    let first = Embedding {
        id: first_id,
        target_id,
        target_type: EmbeddingTarget::DocumentBody,
        model: minilm.into(),
        model_version: "c".repeat(64),
        dimensions: 384,
        content_hash: hash_a.clone(),
        created_at: fixture_ts(),
    };
    store.put_embedding(&first).await?;
    let found = store
        .find_embedding(target_id, EmbeddingTarget::DocumentBody, minilm, &hash_a)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "find_embedding 查不到剛寫入的 Embedding。\
                 embedding-worker 靠這個方法判斷要不要重算，查不到就會每來一份文件都重跑推論"
                .into(),
        })?;
    assert_eq_debug("find_embedding", &first, &found);

    if store
        .find_embedding(target_id, EmbeddingTarget::DocumentBody, minilm, &hash_b)
        .await?
        .is_some()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_embedding 對不存在的 content_hash 應回 None".into(),
        });
    }
    if store
        .find_embedding(
            Uuid::now_v7(),
            EmbeddingTarget::DocumentBody,
            minilm,
            &hash_a,
        )
        .await?
        .is_some()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "find_embedding 對不存在的 target_id 應回 None".into(),
        });
    }

    let clash = Embedding {
        id: Uuid::now_v7(),
        ..first.clone()
    };
    match store.put_embedding(&clash).await {
        Err(StorageError::Conflict { .. }) => {}
        other => {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "(target_id, target_type, model, content_hash) 應為 UNIQUE，重複寫入卻得到 {other:?}。\
                     put_embedding 不是 upsert——同一個 key 出現第二次代表呼叫端沒先 find"
                ),
            });
        }
    }

    // 第二筆用不同模型，同一目標應能並存（英文 MiniLM 與多語 e5 各留一筆）。
    let second = Embedding {
        id: second_id,
        target_id,
        target_type: EmbeddingTarget::DocumentBody,
        model: e5.into(),
        model_version: "d".repeat(64),
        dimensions: 384,
        content_hash: hash_a,
        created_at: fixture_ts(),
    };
    store.put_embedding(&second).await?;

    let listed = store
        .list_embeddings_by_target(target_id, EmbeddingTarget::DocumentBody, 10)
        .await?;
    let ours: Vec<_> = listed
        .iter()
        .filter(|e| e.id == first.id || e.id == second.id)
        .collect();
    if ours.len() != 2 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_embeddings_by_target 應回剛寫的 2 筆（不同模型），實際 {} 筆",
                ours.len()
            ),
        });
    }
    if ours[0].id >= ours[1].id {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "list_embeddings_by_target 應依 id 升序，實際 {} 然後 {}",
                ours[0].id, ours[1].id
            ),
        });
    }
    if listed
        .iter()
        .any(|e| e.target_id != target_id || e.target_type != EmbeddingTarget::DocumentBody)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_embeddings_by_target 回了不屬於該目標的列".into(),
        });
    }

    let other_type = store
        .list_embeddings_by_target(target_id, EmbeddingTarget::DocumentTitle, 10)
        .await?;
    if other_type
        .iter()
        .any(|e| e.id == first.id || e.id == second.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_embeddings_by_target 不該把 DocumentBody 的列算進 DocumentTitle".into(),
        });
    }
    Ok(())
}

/// V0.3 Phase 0：Discovery Foundation 的四張新表（seed／candidate／candidate_evidence／
/// ai_run）。
///
/// 驗證的不是「每張表都能 put/get」這種至少在機器上能跑的冒煙測，而是逐條對齊
/// SPEC_V0.3 的語意——Angular/Console 與 Discovery Engine 都靠這些方法回答產品問題，
/// 少了哪一條都不會報錯，只會在整合時靜默得到空清單：
///
/// 1. `put_seed`／`get_seed` 把 `collection_id`／`entity_id` 都填 `Some` 完整往返——空 Option 的欄位最容易被 adapter 靜默丟掉，兩個都填才能抓到。
/// 2. `list_seeds` 的 `status` 過濾在 SQL 端生效——取回一頁再在程式端 filter，「沒有 pending seed」與「最新一頁沒有 pending seed」會變成同一個答案。
/// 3. `list_seeds_by_collection` 只回該 collection 的 seed——range 是 `GET /collections/{id}/discovery` 的邊界，越界資料等於洩漏。
/// 4. `update_seed_status` 真的改到列、不存在的 id 回 `false`——回傳值驅動呼叫端「到底改到沒」的判斷。
/// 5. `put_candidate`／`get_candidate` 往返。
/// 6. `list_candidates` 的 `status` 過濾生效（同 #2，換成封閉列舉 `CandidateStatus`）。
/// 7. `list_candidates_by_collection` 只回該 collection 的 candidate（同 #3）。
/// 8. `update_candidate_status` 真的改到列且 `reviewed_at` 寫入、不存在的 id 回 `false`。
/// 9. `put_candidate_evidence`／`get_candidate_evidence` 往返——`object_id` 填任意 `Uuid`（無 FK）、`entity_id` 填 `Some(entity.id)`、其餘參照留 `None`，證明 Option 欄位能空能填。
/// 10. `list_candidate_evidence_by_candidate` 只回該 candidate 的證據、且**非空**——Acceptance C「能回答 Why was this discovered?」在這裡驗證資料真的讀得回來。
/// 11. `put_ai_run`／`get_ai_run` 往返——`input_reference`／`output` 用非空 JSON，確保不是靜默存成 `{}`。
/// 12. `list_ai_runs` 的 `task_type` 過濾生效（同 #2）。
async fn assert_v0_3_discovery_queries<S: RelationalStore>(
    store: &S,
    collection: &Collection,
    entity: &Entity,
) -> Result<(), StorageError> {
    let run = Uuid::now_v7();

    // --- Seed ---------------------------------------------------------------
    let seed = Seed {
        id: Uuid::now_v7(),
        collection_id: Some(collection.id),
        seed_type: SeedType::Account,
        value: format!("conformance-seed-{run}"),
        entity_id: Some(entity.id),
        priority: 5,
        confidence: 0.9,
        origin: SeedOrigin::Manual,
        status: "pending".into(),
        depth: 1,
        created_at: fixture_ts(),
    };
    store.put_seed(&seed).await?;
    assert_eq_debug(
        "seed",
        &seed,
        &store
            .get_seed(seed.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 seed 讀不到".into(),
            })?,
    );
    // status 過濾必須在 SQL 端生效：pending 該看到、不相干的 status 不該看到。
    let pending = store.list_seeds(Some("pending"), None, 100).await?;
    if !pending.iter().any(|s| s.id == seed.id) {
        return Err(StorageError::NotFound {
            message: "list_seeds 用 status=pending 過濾不到剛寫入的 seed".into(),
        });
    }
    let confirmed = store.list_seeds(Some("confirmed"), None, 100).await?;
    if confirmed.iter().any(|s| s.id == seed.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_seeds 用不相干的 status 過濾卻回傳了這筆 seed".into(),
        });
    }
    // 一筆屬於這個 collection、一筆 `collection_id: None`——by_collection 只該看到前者。
    let orphan_seed = Seed {
        id: Uuid::now_v7(),
        collection_id: None,
        seed_type: SeedType::Keyword,
        value: format!("conformance-orphan-seed-{run}"),
        entity_id: None,
        priority: 1,
        confidence: 0.5,
        origin: SeedOrigin::Connector,
        status: "pending".into(),
        depth: 0,
        created_at: fixture_ts(),
    };
    store.put_seed(&orphan_seed).await?;
    let by_collection = store
        .list_seeds_by_collection(collection.id, None, None, 100)
        .await?;
    if !by_collection.iter().any(|s| s.id == seed.id) {
        return Err(StorageError::NotFound {
            message: "list_seeds_by_collection 查不到屬於該 collection 的 seed".into(),
        });
    }
    if by_collection.iter().any(|s| s.id == orphan_seed.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_seeds_by_collection 把 collection_id=None 的 seed 也算了進來".into(),
        });
    }
    if !store.update_seed_status(seed.id, "confirmed").await? {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_seed_status 對剛寫入的 seed 回 false".into(),
        });
    }
    let refreshed = store.get_seed(seed.id).await?.expect("seed");
    if refreshed.status != "confirmed" {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "update_seed_status 之後 status 應為 confirmed，實際是 {}",
                refreshed.status
            ),
        });
    }
    if store.update_seed_status(Uuid::now_v7(), "x").await? {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_seed_status 對不存在的 id 回 true".into(),
        });
    }

    // --- Candidate ------------------------------------------------------------
    let candidate = Candidate {
        id: Uuid::now_v7(),
        candidate_type: CandidateType::Account,
        value: format!("conformance-candidate-{run}"),
        normalized_value: format!("conformance-candidate-{run}"),
        collection_id: Some(collection.id),
        discovered_by: format!("seed:{}", seed.id),
        discovery_method: "account_expansion".into(),
        confidence: 0.85,
        score: 0.9,
        status: CandidateStatus::Pending,
        depth: 1,
        created_at: fixture_ts(),
        reviewed_at: None,
    };
    store.put_candidate(&candidate).await?;
    assert_eq_debug(
        "candidate",
        &candidate,
        &store
            .get_candidate(candidate.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 candidate 讀不到".into(),
            })?,
    );
    let pending_candidates = store
        .list_candidates(Some(CandidateStatus::Pending), None, 100)
        .await?;
    if !pending_candidates.iter().any(|c| c.id == candidate.id) {
        return Err(StorageError::NotFound {
            message: "list_candidates 過濾不到剛寫入的 pending candidate".into(),
        });
    }
    let approved_candidates = store
        .list_candidates(Some(CandidateStatus::Approved), None, 100)
        .await?;
    if approved_candidates.iter().any(|c| c.id == candidate.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_candidates 用不相干的 status 過濾卻回傳了這筆 candidate".into(),
        });
    }
    let orphan_candidate = Candidate {
        id: Uuid::now_v7(),
        collection_id: None,
        ..candidate.clone()
    };
    store.put_candidate(&orphan_candidate).await?;
    let by_collection_candidates = store
        .list_candidates_by_collection(collection.id, None, None, 100)
        .await?;
    if !by_collection_candidates
        .iter()
        .any(|c| c.id == candidate.id)
    {
        return Err(StorageError::NotFound {
            message: "list_candidates_by_collection 查不到屬於該 collection 的 candidate".into(),
        });
    }
    if by_collection_candidates
        .iter()
        .any(|c| c.id == orphan_candidate.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_candidates_by_collection 把 collection_id=None 的 candidate 算了進來"
                .into(),
        });
    }
    if !store
        .update_candidate_status(candidate.id, CandidateStatus::Approved, fixture_ts())
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_candidate_status 對剛寫入的 candidate 回 false".into(),
        });
    }
    let refreshed_candidate = store.get_candidate(candidate.id).await?.expect("candidate");
    if refreshed_candidate.status != CandidateStatus::Approved
        || refreshed_candidate.reviewed_at.is_none()
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "update_candidate_status 之後 status 應為 approved 且 reviewed_at 有值，\
                 實際 status={:?} reviewed_at={:?}",
                refreshed_candidate.status, refreshed_candidate.reviewed_at
            ),
        });
    }
    if store
        .update_candidate_status(candidate.id, CandidateStatus::Approved, fixture_ts())
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_candidate_status 對已經是目標狀態的列應回 false（條件 UPDATE，避免重複發 outbox）".into(),
        });
    }
    if store
        .update_candidate_status(Uuid::now_v7(), CandidateStatus::Rejected, fixture_ts())
        .await?
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "update_candidate_status 對不存在的 id 回 true".into(),
        });
    }

    // --- CandidateEvidence（先 put_candidate 成功後才能引用它的 id，順序錯會撞
    // postgres 的外鍵；sqlite 不強制外鍵，但兩邊都照正確順序寫）------------------
    let evidence = CandidateEvidence {
        id: Uuid::now_v7(),
        candidate_id: candidate.id,
        object_id: Some(Uuid::now_v7()),
        entity_id: Some(entity.id),
        relationship_id: None,
        raw_evidence_id: None,
        reason: format!("discovered via seed {run}"),
        weight: 0.8,
        created_at: fixture_ts(),
    };
    store.put_candidate_evidence(&evidence).await?;
    assert_eq_debug(
        "candidate_evidence",
        &evidence,
        &store
            .get_candidate_evidence(evidence.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 candidate_evidence 讀不到".into(),
            })?,
    );
    let by_candidate = store
        .list_candidate_evidence_by_candidate(candidate.id, 100)
        .await?;
    if by_candidate.is_empty() {
        return Err(StorageError::NotFound {
            message: "list_candidate_evidence_by_candidate 對剛寫入證據的 candidate 回空頁".into(),
        });
    }
    if !by_candidate.iter().any(|e| e.id == evidence.id) {
        return Err(StorageError::NotFound {
            message: "list_candidate_evidence_by_candidate 查不到剛寫入的證據".into(),
        });
    }
    if by_candidate.iter().any(|e| e.candidate_id != candidate.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_candidate_evidence_by_candidate 回了不屬於該 candidate 的證據".into(),
        });
    }

    // --- AiRun ---------------------------------------------------------------
    let input_reference = json!({ "seed_id": seed.id.to_string() });
    let output = json!({ "candidate_id": candidate.id.to_string(), "score": 0.87 });
    let ai_run = AiRun {
        id: Uuid::now_v7(),
        task_type: "candidate_scoring".into(),
        provider: "llamacpp".into(),
        model: "Qwen3.8-27B-UD-Q4_K_XL".into(),
        model_version: "1".into(),
        prompt_version: "v1".into(),
        input_reference: input_reference.clone(),
        output: output.clone(),
        confidence: 0.7,
        tokens: 120,
        estimated_cost: 0.0012,
        duration_ms: 850,
        created_at: fixture_ts(),
    };
    store.put_ai_run(&ai_run).await?;
    let got_run = store
        .get_ai_run(ai_run.id)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "剛寫入的 ai_run 讀不到".into(),
        })?;
    // 非空 JSON 才防得住 adapter 靜默把 value 存成 `{}` 後文字對不上。
    assert_eq_debug("ai_run", &ai_run, &got_run);
    let scoring_runs = store
        .list_ai_runs(Some("candidate_scoring"), None, 100)
        .await?;
    if !scoring_runs.iter().any(|r| r.id == ai_run.id) {
        return Err(StorageError::NotFound {
            message: "list_ai_runs 用 task_type 過濾不到剛寫入的 run".into(),
        });
    }
    let summary_runs = store.list_ai_runs(Some("summarization"), None, 100).await?;
    if summary_runs.iter().any(|r| r.id == ai_run.id) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "list_ai_runs 用不相干的 task_type 過濾卻回傳了這筆 run".into(),
        });
    }

    Ok(())
}

/// V0.3 Phase 2：Discovery Budget（SPEC_V0.3 §10／§11）。
///
/// 最關鍵的一條是 #3——併發正確性：這是整個 Phase 2 存在的理由（防止
/// runaway crawling／runaway AI cost），如果併發下會超額或漏算，這個機制
/// 就完全沒有達到目的，而且不會報錯，只會在事後對帳時才發現。
///
/// 1. `put_collection_budget`／`get_collection_budget` 完整往返。
/// 2. `get_daily_usage` 對「從沒用過的一天」回全零，不是 `NotFound`。
/// 3. **併發消耗不超額也不漏算**：budget=5，8 個平行呼叫各消耗 1，
///    必須剛好 5 個成功、3 個拒絕，且 `get_daily_usage` 讀回的值剛好是 5——
///    多了代表超額放行，少了代表 lost update。
/// 4. 拒絕時 `used_after` 回目前的既有用量（不是 0、不是被拒的那個值）。
/// 5. `daily_request_budget` 與 `daily_ai_budget` 是獨立的兩個計數器，
///    消耗其中一個不影響另一個。
/// 6. 單次 `by` 就超過 `budget`（全新一天，目前用量是 0）必須直接拒絕——
///    這是兩段式 SQL 要防的那個邊界情況（見派工說明的「關鍵設計」一節），
///    不能因為是全新一天就無條件放行第一筆。
/// 7. `list_daily_usage` 只回有用量的列，且 `ai_calls_used DESC` 排在前面。
///    日期綁 collection id：這支 API 是整天跨 collection 的清單，固定日期
///    會被共用 Postgres 上前幾輪 conformance 殘留列塞滿 `limit`，把本輪
///    新建的 collection 擠掉（2022-06-15 實測過）。
async fn assert_v0_3_budget_queries<S: RelationalStore>(
    store: &S,
    collection: &Collection,
) -> Result<(), StorageError> {
    // --- CollectionBudget 往返 ---------------------------------------------
    let budget_cfg = CollectionBudget {
        collection_id: collection.id,
        max_candidates_per_run: 200,
        max_requests_per_run: 500,
        max_ai_calls_per_run: 50,
        max_depth: 3,
        daily_request_budget: 5_000,
        daily_ai_budget: 500,
        created_at: fixture_ts(),
        updated_at: fixture_ts(),
    };
    store.put_collection_budget(&budget_cfg).await?;
    assert_eq_debug(
        "collection_budget",
        &budget_cfg,
        &store
            .get_collection_budget(collection.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "剛寫入的 collection_budget 讀不到".into(),
            })?,
    );

    // --- 從沒用過的一天回全零 -------------------------------------------------
    let fresh_date = NaiveDate::from_ymd_opt(2020, 1, 1).expect("合法日期");
    let never_used = store.get_daily_usage(collection.id, fresh_date).await?;
    if never_used.requests_used != 0 || never_used.ai_calls_used != 0 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("從沒消耗過的一天 get_daily_usage 應該全零，實際 {never_used:?}"),
        });
    }

    // --- 併發消耗：budget=5，8 個平行呼叫各消耗 1 ------------------------------
    // `collection` 本身在 assert_relational_round_trip 裡每次呼叫都是新建的
    // `Uuid::now_v7()`，所以 (collection_id, concurrency_date) 這個自然鍵
    // 只要 collection_id 不同就不會跟其他測試撞到；這裡併發的日期是固定的
    // 也安全（每個 run 都用自己的 collection id）。斷言邏輯才是重點。
    let concurrency_date = NaiveDate::from_ymd_opt(2021, 1, 1).expect("合法日期");
    let daily_budget = 5i64;
    let (r0, r1, r2, r3, r4, r5, r6, r7) = tokio::join!(
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
        store.try_consume_daily_request_budget(collection.id, concurrency_date, 1, daily_budget),
    );
    let results = [r0, r1, r2, r3, r4, r5, r6, r7];
    let mut allowed_count = 0usize;
    let mut rejected_used_after: Option<i64> = None;
    for result in results {
        let consumption = result?;
        if consumption.allowed {
            allowed_count += 1;
        } else {
            rejected_used_after = Some(consumption.used_after);
        }
    }
    if allowed_count != 5 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "budget=5，8 個平行呼叫各消耗 1，應該剛好 5 個成功，實際 {allowed_count} 個\
                 ——代表 try_consume_daily_request_budget 的原子性有問題\
                 （要嘛超額放行，要嘛少算，不管哪一種都是嚴重 bug）"
            ),
        });
    }
    // 拒絕時 used_after 必須是「已經用滿的 5」，不是別的值。
    if rejected_used_after != Some(5) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "被拒絕的呼叫，used_after 應該回既有用量 5，實際 {rejected_used_after:?}"
            ),
        });
    }
    let usage_after = store
        .get_daily_usage(collection.id, concurrency_date)
        .await?;
    if usage_after.requests_used != 5 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "併發消耗後 get_daily_usage 應回 5，實際 {}——最終用量與允許次數不一致",
                usage_after.requests_used
            ),
        });
    }

    // --- daily_request_budget 與 daily_ai_budget 是獨立計數器 -------------------
    // 日期從 1970-01-01 起算、綁 collection id，範圍停在 1997 之前，
    // 避開本函式其他固定日期（2019-01-01／2020-01-01／2021-01-01／2023-03-03）。
    let ai_date = NaiveDate::from_ymd_opt(1970, 1, 1).expect("合法日期")
        + chrono::Duration::days((collection.id.as_u128() % 10_000) as i64);
    let ai_result = store
        .try_consume_daily_ai_budget(collection.id, ai_date, 3, 10)
        .await?;
    if !ai_result.allowed || ai_result.used_after != 3 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "try_consume_daily_ai_budget 第一次消耗應該成功且回 3，實際 {ai_result:?}"
            ),
        });
    }
    let ai_usage = store.get_daily_usage(collection.id, ai_date).await?;
    if ai_usage.ai_calls_used != 3 || ai_usage.requests_used != 0 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "消耗 ai budget 不該影響 requests_used（應該是 0），實際 {ai_usage:?}"
            ),
        });
    }

    // --- 全新一天，單次 by 就超過 budget，必須直接拒絕（兩段式 SQL 要防的邊界）---
    let overflow_date = NaiveDate::from_ymd_opt(2023, 3, 3).expect("合法日期");
    let overflow_result = store
        .try_consume_daily_request_budget(collection.id, overflow_date, 10, 5)
        .await?;
    if overflow_result.allowed {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "全新一天單次 by=10 > budget=5，理論上必須被拒絕，實際卻放行了\
                       ——這正是兩段式 SQL 要防的邊界情況，代表退化回單一 ON CONFLICT \
                       DO UPDATE 的漏洞"
                .into(),
        });
    }
    if overflow_result.used_after != 0 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "被拒絕且是全新一天，used_after 應該是 0，實際 {}",
                overflow_result.used_after
            ),
        });
    }

    // --- list_daily_usage：只回有用量的列，用量高的排前面 -------------------
    let other = conformance_collection(format!("list-usage-{}", collection.id));
    store.put_collection(&other).await?;
    let other_ai = store
        .try_consume_daily_ai_budget(other.id, ai_date, 7, 10)
        .await?;
    if !other_ai.allowed || other_ai.used_after != 7 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("排序對照 collection 消耗 7 次應該成功，實際 {other_ai:?}"),
        });
    }
    let listed = store.list_daily_usage(ai_date, 10).await?;
    let pos_self = listed
        .iter()
        .position(|row| row.collection_id == collection.id && row.ai_calls_used == 3);
    let pos_other = listed
        .iter()
        .position(|row| row.collection_id == other.id && row.ai_calls_used == 7);
    match (pos_self, pos_other) {
        (Some(self_idx), Some(other_idx)) if other_idx < self_idx => {}
        _ => {
            return Err(StorageError::Unknown {
                backend: "conformance",
                message: format!(
                    "list_daily_usage({ai_date}) 應含 ai_calls_used=7 的對照 collection，\
                     且排在本 collection（ai_calls_used=3）前面，實際 {listed:?}"
                ),
            });
        }
    }
    let empty_day = NaiveDate::from_ymd_opt(2019, 1, 1).expect("合法日期");
    let empty_list = store.list_daily_usage(empty_day, 10).await?;
    if empty_list
        .iter()
        .any(|row| row.collection_id == collection.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("沒用量的一天不該列出本 collection，實際 {empty_list:?}"),
        });
    }

    Ok(())
}

/// ADR-008 的 `failed_events`：自然鍵 upsert、`attempt_count` 累加、重放標記。
///
/// 這裡最關鍵的一條是**回傳列的 `id` 是既有列的 id，不是傳進去那個**。
/// 若 adapter 只回 `()`，呼叫端會拿著自己產生的 id 去查而永遠查不到，
/// 表面上看起來就只是「DLQ 裡沒有這筆」——正是 ADR-008 想避免的靜默損失。
async fn assert_v0_2_failed_events<S: RelationalStore>(store: &S) -> Result<(), StorageError> {
    let run = Uuid::now_v7();
    // topic 帶 run id：共用的 Postgres 上有其他測試的殘留列，
    // (topic, partition, offset) 撞到的話測的就不是自己寫的那一筆。
    let topic = format!("conformance.failed.{run}");
    let first = FailedEvent {
        id: Uuid::now_v7(),
        topic: topic.clone(),
        partition: 2,
        // 超過 i32 的 offset：欄位若是 32 位會在這裡溢位。
        offset: 4_294_967_400,
        consumer_group: "conformance-group".into(),
        failure_reason: "payload 缺少 document_id".into(),
        attempt_count: 1,
        envelope: json!({"id": run.to_string(), "event_type": "object.normalized"}),
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        replayed_at: None,
    };
    let stored = store.put_failed_event(&first).await?;
    assert_eq_debug("failed_event", &first, &stored);

    // 同一則事件再次失敗：換一個 id、換 last_seen、attempt_count 故意傳 1。
    let again = FailedEvent {
        id: Uuid::now_v7(),
        failure_reason: "第二次仍然缺少 document_id".into(),
        attempt_count: 1,
        first_seen: fixture_ts() + chrono::Duration::seconds(60),
        last_seen: fixture_ts() + chrono::Duration::seconds(60),
        ..first.clone()
    };
    let merged = store.put_failed_event(&again).await?;
    if merged.id != first.id {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "put_failed_event 應以 (topic, partition, offset) 為自然鍵沿用既有列，\
                 實際回了新 id {}（原本是 {}）",
                merged.id, first.id
            ),
        });
    }
    if merged.attempt_count != 2 {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "attempt_count 應由資料庫 +1（1 → 2），實際是 {}。\
                 用傳入值覆寫的話「試了幾次」永遠停在 1",
                merged.attempt_count
            ),
        });
    }
    if merged.first_seen != first.first_seen {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "first_seen 應保留既有列的值（第一次失敗的時間），不可被覆寫".into(),
        });
    }
    if merged.last_seen != again.last_seen || merged.failure_reason != again.failure_reason {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "last_seen／failure_reason 應以本次傳入值覆寫".into(),
        });
    }
    // 只有一列，不是兩列。
    let stored_row =
        store
            .get_failed_event(first.id)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                message: "get_failed_event 讀不到既有列".into(),
            })?;
    assert_eq_debug("failed_event_merged", &merged, &stored_row);
    if store.get_failed_event(again.id).await?.is_some() {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "同一則事件不該產生第二列——DLQ 的筆數會失去意義".into(),
        });
    }

    let page = store
        .list_failed_events(Some(next_uuid(first.id)), 10)
        .await?;
    assert_cursor_page("list_failed_events", first.id, page.iter().map(|i| i.id))?;

    // 重放標記。
    let replayed_at = fixture_ts() + chrono::Duration::seconds(120);
    if !store.mark_replayed(first.id, replayed_at).await? {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "mark_replayed 對既有列應回 true".into(),
        });
    }
    let after = store
        .get_failed_event(first.id)
        .await?
        .expect("failed_event");
    if after.replayed_at != Some(replayed_at) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "mark_replayed 之後 replayed_at 應為呼叫端傳入的時間，實際是 {:?}",
                after.replayed_at
            ),
        });
    }
    // 已重放的列仍要列得出來——「上次那批補回去了沒」只能靠它回答。
    if !store
        .list_failed_events(Some(next_uuid(first.id)), 10)
        .await?
        .iter()
        .any(|e| e.id == first.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "已重放的 failed event 不該從 list_failed_events 消失".into(),
        });
    }
    if store.mark_replayed(Uuid::now_v7(), replayed_at).await? {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: "mark_replayed 對不存在的 id 應回 false".into(),
        });
    }
    Ok(())
}

/// ADR-008 的 `failed_events` 過濾查詢：依 topic、是否未重放、以及兩者合併。
///
/// 單獨列出與重放標記已經由上面 `assert_v0_2_failed_events` 覆蓋，這裡只驗證
/// 新增的 `list_failed_events_filtered` 三種組合沒有把過濾條件放錯欄位。
/// 同一個 topic 放兩筆：一筆未重放、一筆已重放。
async fn assert_v0_2_failed_events_filtered<S: RelationalStore>(
    store: &S,
) -> Result<(), StorageError> {
    let run = Uuid::now_v7();
    // topic 帶 run id：共用的 Postgres 上有其他測試的殘留列，避免撞到。
    let topic = format!("conformance.failed.filtered.{run}");
    let unreplayed = FailedEvent {
        id: Uuid::now_v7(),
        topic: topic.clone(),
        partition: 1,
        offset: 100,
        consumer_group: "conformance-group".into(),
        failure_reason: "未重放的那筆".into(),
        attempt_count: 1,
        envelope: json!({}),
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        replayed_at: None,
    };
    store.put_failed_event(&unreplayed).await?;
    let replayed = FailedEvent {
        id: Uuid::now_v7(),
        topic: topic.clone(),
        partition: 1,
        offset: 101,
        consumer_group: "conformance-group".into(),
        failure_reason: "已重放的那筆".into(),
        attempt_count: 1,
        envelope: json!({}),
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        replayed_at: Some(fixture_ts() + chrono::Duration::seconds(60)),
    };
    store.put_failed_event(&replayed).await?;

    // (a) 依 topic 過濾（unreplayed_only=false）：該 topic 的兩筆都要回。
    let by_topic = store
        .list_failed_events_filtered(Some(&topic), false, None, 10)
        .await?;
    if by_topic.len() != 2
        || !by_topic.iter().any(|e| e.id == unreplayed.id)
        || !by_topic.iter().any(|e| e.id == replayed.id)
    {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "依 topic 過濾應回該 topic 的兩筆（{0}、{1}），實際 {by_topic:?}",
                unreplayed.id, replayed.id,
            ),
        });
    }

    // (b) unreplayed_only=true 不限 topic：只回未重放的列。共用表上有其他測試的
    // 資料，所以在這裡用 `e.topic == topic` 收窄到本測試建立的那一欄。
    let only_unreplayed: Vec<Uuid> = store
        .list_failed_events_filtered(None, true, None, 10)
        .await?
        .iter()
        .filter(|e| e.topic == topic)
        .map(|e| e.id)
        .collect();
    if only_unreplayed != [unreplayed.id] {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "unreplayed_only=true 應只回未重放的那筆（{0}），實際 {only_unreplayed:?}",
                unreplayed.id,
            ),
        });
    }

    // (c) 兩個條件同時給：只回該 topic、未重放的那筆。
    let both = store
        .list_failed_events_filtered(Some(&topic), true, None, 10)
        .await?;
    if both.len() != 1 || both[0].id != unreplayed.id {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "topic + unreplayed_only 合併過濾應只回 {0}，實際 {both:?}",
                unreplayed.id,
            ),
        });
    }
    Ok(())
}

fn assert_only(ids: &[Uuid], expected: Uuid, label: &str) -> Result<(), StorageError> {
    if ids != [expected] {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("{label} 應只回 [{expected}]，實際 {ids:?}"),
        });
    }
    Ok(())
}

/// UUID 的「下一個值」（big-endian +1）。
///
/// list 方法的 cursor 是 strictly-less-than，所以拿 `id + 1` 當 cursor 時，
/// 目標列必定是結果的第一筆——共用表裡有多少其他測試的資料都不影響。
/// 直接用 `list_*(None, 10)` 再找自己的 id 是不可靠的：其他 e2e 測試會同時
/// 往同一個 Postgres 寫入更新的 UUID v7，把這筆擠出第一頁。
fn next_uuid(id: Uuid) -> Uuid {
    let mut bytes = id.into_bytes();
    for byte in bytes.iter_mut().rev() {
        if *byte == 0xff {
            *byte = 0;
        } else {
            *byte += 1;
            break;
        }
    }
    Uuid::from_bytes(bytes)
}

/// 驗證一頁 cursor 結果：非空、第一筆是預期的 id、整體依 id 由大到小。
fn assert_cursor_page(
    label: &str,
    expected_first: Uuid,
    ids: impl Iterator<Item = Uuid>,
) -> Result<(), StorageError> {
    let ids: Vec<Uuid> = ids.collect();
    let Some(&first) = ids.first() else {
        return Err(StorageError::NotFound {
            message: format!("{label} 以 cursor=id+1 查詢卻回空頁，剛寫入的那筆不見了"),
        });
    };
    if first != expected_first {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("{label} 第一筆應為 {expected_first}，實際是 {first}"),
        });
    }
    if ids.windows(2).any(|w| w[0] <= w[1]) {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!("{label} 必須依 id 嚴格遞減（最新在前），實際順序：{ids:?}"),
        });
    }
    Ok(())
}

/// `TransactionalStore` 的契約：commit／rollback／drop 回滾／部分失敗不留半套／隔離性。
///
/// 這五條合起來才是 V0.2 Entity Merge 能成立的前提——merge 橫跨五張表，
/// 只要其中一條不成立，「repoint 到一半」的狀態就會留在 canonical store 裡，
/// 而且沒有任何錯誤訊息會提到它。
///
/// ⚠️ 用的 fixture 都帶 run-specific UUID，不 TRUNCATE 共用表（同 `assert_relational_round_trip`）。
pub async fn assert_transactional_contract<S: TransactionalStore>(
    store: &S,
    backend: &'static str,
) -> Result<(), StorageError> {
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };

    // --- 1. commit：三張表一起進去 --------------------------------------
    let committed = tx_entity("commit");
    let alias = tx_alias(committed.id);
    let identifier = tx_identifier(committed.id, "commit");

    let tx = store.begin().await?;
    {
        let db = tx.store();
        db.put_entity(&committed).await?;
        db.put_entity_alias(&alias).await?;
        db.put_entity_identifier(&identifier).await?;

        // --- 5. 隔離性：commit 之前，交易外讀不到 ---------------------
        // 這一條在交易還開著的時候檢查，所以必須在 commit 之前。
        // PostgreSQL 是 READ COMMITTED 預設，SQLite（WAL）讀的是交易開始前的快照，
        // 兩者對「未提交的資料不可見」的結論一致。
        if store.get_entity(committed.id).await?.is_some() {
            return Err(fail(format!(
                "{backend}：交易尚未 commit，交易外卻讀得到 entity。\
                 這代表寫入沒有真的進交易（executor 接錯），\
                 之後 rollback 也不會把它收回去"
            )));
        }
    }
    tx.commit().await?;

    if store.get_entity(committed.id).await?.is_none() {
        return Err(fail(format!("{backend}：commit 之後讀不到 entity")));
    }
    if store
        .list_entity_aliases_by_entity(committed.id, 100)
        .await?
        .iter()
        .all(|a| a.id != alias.id)
    {
        return Err(fail(format!("{backend}：commit 之後讀不到 entity_alias")));
    }
    if store.get_entity_identifier(identifier.id).await?.is_none() {
        return Err(fail(format!(
            "{backend}：commit 之後讀不到 entity_identifier"
        )));
    }

    // --- 2. rollback：兩張表一起不見 ------------------------------------
    let rolled_back = tx_entity("rollback");
    let rolled_back_alias = tx_alias(rolled_back.id);
    let tx = store.begin().await?;
    {
        let db = tx.store();
        db.put_entity(&rolled_back).await?;
        db.put_entity_alias(&rolled_back_alias).await?;
    }
    tx.rollback().await?;
    if store.get_entity(rolled_back.id).await?.is_some() {
        return Err(fail(format!("{backend}：rollback 之後 entity 還在")));
    }
    if store
        .get_entity_alias(rolled_back_alias.id)
        .await?
        .is_some()
    {
        return Err(fail(format!("{backend}：rollback 之後 entity_alias 還在")));
    }

    // --- 3. drop 不 commit：一樣要回滾 ----------------------------------
    //
    // **這條是防「忘了 commit 卻留下資料」與「連線沒歸還」兩件事。**
    // 只斷言資料不在是不夠的：交易還開著的話資料本來就看不到，兩種狀態從外面
    // 長得一模一樣。所以 drop 之後還要再寫一筆——寫得進去才證明那條連線真的
    // 被 ROLLBACK 後歸還了（SQLite 尤其明顯：交易沒結束的話寫入會卡到 busy_timeout）。
    let dropped = tx_entity("drop");
    let tx = store.begin().await?;
    tx.store().put_entity(&dropped).await?;
    drop(tx);
    if store.get_entity(dropped.id).await?.is_some() {
        return Err(fail(format!(
            "{backend}：交易被 drop 卻沒有 commit，entity 仍然存在。\
             sqlx 的 Transaction::drop 應該排一個 ROLLBACK"
        )));
    }
    let after_drop = tx_entity("after-drop");
    store.put_entity(&after_drop).await?;
    if store.get_entity(after_drop.id).await?.is_none() {
        return Err(fail(format!(
            "{backend}：drop 交易之後連線沒有回到可用狀態（後續寫入讀不到）"
        )));
    }

    // --- 4. 交易內部分失敗 → 不留半套 -----------------------------------
    let partial = tx_entity("partial");
    let first = tx_identifier(partial.id, "partial");
    // 同一個 (namespace, normalized_value) 換一個 id：UNIQUE 必須擋下來。
    let clashing = EntityIdentifier {
        id: Uuid::now_v7(),
        ..first.clone()
    };
    let tx = store.begin().await?;
    {
        let db = tx.store();
        db.put_entity(&partial).await?;
        db.put_entity_identifier(&first).await?;
        match db.put_entity_identifier(&clashing).await {
            Err(StorageError::Conflict { .. }) => {}
            other => {
                return Err(fail(format!(
                    "{backend}：交易內違反 (namespace, normalized_value) UNIQUE 應回 Conflict，\
                     實際 {other:?}"
                )));
            }
        }
    }
    // PostgreSQL 在錯誤之後整個交易進入 aborted 狀態，只能 rollback；
    // 這裡本來就要 rollback，不再對同一條交易下任何寫入。
    tx.rollback().await?;
    if store.get_entity(partial.id).await?.is_some() {
        return Err(fail(format!(
            "{backend}：交易內某一步失敗後回滾，先前寫入的 entity 卻留下來了。\
             這就是「合併到一半」的狀態，Entity Merge 不能接受"
        )));
    }
    if store.get_entity_identifier(first.id).await?.is_some() {
        return Err(fail(format!(
            "{backend}：交易內某一步失敗後回滾，先前寫入的 entity_identifier 卻留下來了"
        )));
    }

    Ok(())
}

/// 記錄這輪 conformance 寫進共用 DB 的 id，給 Drop guard 與函式結尾清理用。
#[cfg(feature = "test-support")]
#[derive(Clone, Default)]
pub struct OutboxContractTracker {
    pub outbox_ids: std::sync::Arc<std::sync::Mutex<Vec<Uuid>>>,
    pub entity_ids: std::sync::Arc<std::sync::Mutex<Vec<Uuid>>>,
}

#[cfg(feature = "test-support")]
impl OutboxContractTracker {
    pub fn track_outbox(&self, id: Uuid) {
        self.outbox_ids
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(id);
    }

    pub fn track_entity(&self, id: Uuid) {
        self.entity_ids
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(id);
    }
}

/// `EventOutboxStore` 契約：enqueue／claim／失敗退避／已送／purge，以及與業務寫入
/// 同一個交易的原子性（rollback 兩邊都沒有、commit 兩邊都有、commit 前交易外看不到）。
///
/// 開發 Postgres 是共用的，不對 `count_pending_outbox` 做精確值斷言（其他測試可能
/// 同時有待送列）。SQLite conformance 用一次性檔，可以驗精確計數。
///
/// 不呼叫 `claim_pending_outbox` 掃共用表。結尾會刪自己建立的 outbox 列與
/// commit 的 entity；失敗路徑也刪。Postgres 測試請再掛
/// `CleanupOutboxConformanceOnDrop`，panic 時才清得掉。
#[cfg(feature = "test-support")]
pub async fn assert_event_outbox_contract<S>(
    store: &S,
    backend: &'static str,
) -> Result<(), StorageError>
where
    S: CanonicalWriteStore + EventOutboxTestSupport,
{
    let tracker = OutboxContractTracker::default();
    assert_event_outbox_contract_tracked(store, backend, &tracker).await
}

/// 同 [`assert_event_outbox_contract`]，但把 id 寫進呼叫端的 tracker，方便
/// Postgres Drop guard 在 panic 時刪列。
#[cfg(feature = "test-support")]
pub async fn assert_event_outbox_contract_tracked<S>(
    store: &S,
    backend: &'static str,
    tracker: &OutboxContractTracker,
) -> Result<(), StorageError>
where
    S: CanonicalWriteStore + EventOutboxTestSupport,
{
    let result = assert_event_outbox_contract_inner(store, backend, tracker).await;
    cleanup_outbox_contract(store, tracker).await;
    result
}

#[cfg(feature = "test-support")]
async fn cleanup_outbox_contract<S>(store: &S, tracker: &OutboxContractTracker)
where
    S: EventOutboxTestSupport + crate::traits::RelationalStore,
{
    let outbox_ids = tracker
        .outbox_ids
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone();
    let entity_ids = tracker
        .entity_ids
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone();
    for id in outbox_ids {
        let _ = store.delete_outbox(id).await;
    }
    for id in entity_ids {
        let _ = store.delete_entity(id).await;
    }
}

#[cfg(feature = "test-support")]
async fn assert_event_outbox_contract_inner<S>(
    store: &S,
    backend: &'static str,
    tracker: &OutboxContractTracker,
) -> Result<(), StorageError>
where
    S: CanonicalWriteStore + EventOutboxTestSupport,
{
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };
    let isolated = backend == "sqlite";
    let run = Uuid::now_v7();
    let topic = format!("osint.conformance.outbox.{run}");
    let now = Utc::now();
    let lease = now + chrono::Duration::seconds(5);

    // --- 1. enqueue 後 claim 拿得到，attempts 至少 +1 --------------------------
    let pending = outbox_fixture(
        topic.clone(),
        run.to_string(),
        Some(run),
        json!({"kind": "claim"}),
    );
    let pending_id = pending.id;
    store.enqueue_outbox(&pending).await?;
    tracker.track_outbox(pending_id);
    if isolated {
        let count = store.count_pending_outbox().await?;
        if count != 1 {
            return Err(fail(format!(
                "{backend}：enqueue 一筆後 pending 應為 1，實際 {count}"
            )));
        }
    }
    let claimed = store
        .claim_outbox_by_id(pending_id, now, lease)
        .await?
        .ok_or_else(|| {
            fail(format!(
                "{backend}：enqueue 後 claim_outbox_by_id 拿不到 `{pending_id}`"
            ))
        })?;
    if claimed.attempts < 1 {
        return Err(fail(format!(
            "{backend}：claim 之後 attempts 應 ≥ 1，實際 {}",
            claimed.attempts
        )));
    }
    if claimed.topic != topic {
        return Err(fail(format!(
            "{backend}：claim 到的 topic 不符：{}",
            claimed.topic
        )));
    }
    // 租約內再 claim 不該再拿到同一列（next_attempt_at 已被推到 lease）。
    if store
        .claim_outbox_by_id(pending_id, now, lease)
        .await?
        .is_some()
    {
        return Err(fail(format!(
            "{backend}：剛 claim 過的列在租約結束前又被 claim 到"
        )));
    }

    // --- 2. 失敗標記：attempts 不再加（claim 時已加），next_attempt_at 改成未來 --
    let backoff_at = now + chrono::Duration::seconds(60);
    store
        .mark_outbox_failed(pending_id, "conformance 模擬 broker 失敗", backoff_at)
        .await?;
    if store
        .claim_outbox_by_id(pending_id, now, lease)
        .await?
        .is_some()
    {
        return Err(fail(format!(
            "{backend}：mark_outbox_failed 之後、尚未到期的列又被 claim 到"
        )));
    }
    let due_now = now + chrono::Duration::seconds(61);
    let retried = store
        .claim_outbox_by_id(pending_id, due_now, due_now + chrono::Duration::seconds(5))
        .await?
        .ok_or_else(|| {
            fail(format!(
                "{backend}：退避到期後 claim_outbox_by_id 拿不到 `{pending_id}`"
            ))
        })?;
    if retried.attempts < 2 {
        return Err(fail(format!(
            "{backend}：第二次 claim 之後 attempts 應 ≥ 2，實際 {}",
            retried.attempts
        )));
    }

    // --- 3. 標記已送後不再待送；purge 只在隔離的 SQLite 上跑（避免掃共用表） --
    let published_at = Utc::now();
    store
        .mark_outbox_published(pending_id, published_at)
        .await?;
    if store
        .claim_outbox_by_id(pending_id, due_now + chrono::Duration::seconds(120), lease)
        .await?
        .is_some()
    {
        return Err(fail(format!(
            "{backend}：mark_outbox_published 之後還能 claim 到同一列"
        )));
    }
    if isolated {
        let purged = store
            .purge_published_outbox(published_at + chrono::Duration::seconds(1), 50)
            .await?;
        if purged != 1 {
            return Err(fail(format!("{backend}：purge 應刪 1 列，實際 {purged}")));
        }
    }

    // --- 4. 同一交易：rollback 後業務列與 outbox 列都不在 --------------------
    let rolled_entity = tx_entity("outbox-rollback");
    let rolled_event = outbox_fixture(
        format!("osint.conformance.outbox.rollback.{run}"),
        rolled_entity.id.to_string(),
        Some(rolled_entity.id),
        json!({"kind": "rollback"}),
    );
    let rolled_event_id = rolled_event.id;
    let tx = store.begin().await?;
    {
        tx.store().put_entity(&rolled_entity).await?;
        tx.outbox().enqueue_outbox(&rolled_event).await?;
        if store.get_entity(rolled_entity.id).await?.is_some() {
            return Err(fail(format!(
                "{backend}：交易尚未 commit，交易外卻讀得到 entity。\
                 outbox 與業務寫入沒有真的進同一條交易"
            )));
        }
    }
    tx.rollback().await?;
    if store.get_entity(rolled_entity.id).await?.is_some() {
        return Err(fail(format!("{backend}：rollback 之後 entity 還在")));
    }
    if store.get_outbox(rolled_event_id).await?.is_some() {
        return Err(fail(format!(
            "{backend}：rollback 之後 outbox 列還在。\
             業務回滾時事件不該留下"
        )));
    }

    // --- 5. 同一交易：commit 後兩邊都看得到 ----------------------------------
    let committed_entity = tx_entity("outbox-commit");
    let committed_event = outbox_fixture(
        format!("osint.conformance.outbox.commit.{run}"),
        committed_entity.id.to_string(),
        Some(committed_entity.id),
        json!({"kind": "commit"}),
    );
    let committed_event_id = committed_event.id;
    let tx = store.begin().await?;
    {
        tx.store().put_entity(&committed_entity).await?;
        tx.outbox().enqueue_outbox(&committed_event).await?;
        if store.get_entity(committed_entity.id).await?.is_some() {
            return Err(fail(format!("{backend}：commit 前交易外讀得到 entity")));
        }
    }
    tx.commit().await?;
    tracker.track_entity(committed_entity.id);
    tracker.track_outbox(committed_event_id);
    if store.get_entity(committed_entity.id).await?.is_none() {
        return Err(fail(format!("{backend}：commit 之後讀不到 entity")));
    }
    let committed_claimed = store
        .claim_outbox_by_id(
            committed_event_id,
            Utc::now() + chrono::Duration::seconds(5),
            Utc::now() + chrono::Duration::seconds(10),
        )
        .await?
        .ok_or_else(|| {
            fail(format!(
                "{backend}：commit 後 claim_outbox_by_id 拿不到 `{committed_event_id}`"
            ))
        })?;
    if committed_claimed
        .payload
        .get("kind")
        .and_then(Value::as_str)
        != Some("commit")
    {
        return Err(fail(format!(
            "{backend}：commit 後 claim 到的 payload 不是這筆"
        )));
    }
    store
        .mark_outbox_published(committed_event_id, Utc::now())
        .await?;

    Ok(())
}

/// 組一筆 conformance 用的 outbox 列。`next_attempt_at` 設成 epoch，讓
/// 呼叫端先抓 `now` 再 enqueue 時，`claim_outbox_by_id` 的
/// `next_attempt_at <= now` 仍看得到這列。
#[cfg(feature = "test-support")]
fn outbox_fixture(
    topic: impl Into<String>,
    partition_key: impl Into<String>,
    correlation_id: Option<Uuid>,
    payload: Value,
) -> OutboxEvent {
    let mut event =
        OutboxEvent::pending(topic, partition_key, correlation_id, payload, "conformance");
    let epoch = chrono::DateTime::<Utc>::UNIX_EPOCH;
    event.created_at = epoch;
    event.next_attempt_at = epoch;
    event
}

/// 交易 conformance 用的 Entity fixture。`normalized_name` 帶 run-specific UUID，
/// 理由同 `assert_relational_round_trip`：`(entity_type, normalized_name)` 是 UNIQUE。
fn tx_entity(label: &str) -> Entity {
    let name = format!("conformance-tx-{label}-{}", Uuid::now_v7().simple());
    Entity {
        id: Uuid::now_v7(),
        entity_type: EntityType::Vulnerability,
        name: name.clone(),
        normalized_name: name.to_ascii_lowercase(),
        description: None,
        confidence: 1.0,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
        merged_into: None,
        attributes: json!({}),
    }
}

fn tx_alias(entity_id: Uuid) -> EntityAlias {
    EntityAlias {
        id: Uuid::now_v7(),
        entity_id,
        alias: format!("conformance-tx-alias-{}", Uuid::now_v7().simple()),
        alias_type: "localized_name".into(),
        source_id: None,
        confidence: 0.75,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
    }
}

fn tx_identifier(entity_id: Uuid, label: &str) -> EntityIdentifier {
    let value = format!("tx-{label}-{}.example.invalid", Uuid::now_v7().simple());
    EntityIdentifier {
        id: Uuid::now_v7(),
        entity_id,
        namespace: format!("conformance-tx-ns-{}", Uuid::now_v7().simple()),
        value: value.to_ascii_uppercase(),
        normalized_value: value,
        confidence: 0.95,
        source_id: None,
        first_seen: fixture_ts(),
        last_seen: fixture_ts(),
    }
}

fn assert_eq_debug<T: PartialEq + std::fmt::Debug>(label: &str, expected: &T, actual: &T) {
    assert_eq!(
        expected, actual,
        "{label} round-trip 不符\nexpected: {expected:?}\nactual: {actual:?}"
    );
}

/// 段落 capability（ADR-016 D5）：整批取代、重切縮短、冪等、輸入檢查、刪文件連帶刪段落。
pub async fn assert_chunk_store<S>(store: &S) -> Result<(), StorageError>
where
    S: RelationalStore + ChunkStore,
{
    fn fail(message: impl Into<String>) -> StorageError {
        StorageError::Unknown {
            backend: "conformance",
            message: message.into(),
        }
    }
    fn chunks_for(document_id: Uuid, texts: &[&str]) -> Vec<DocumentChunk> {
        let mut start = 0_u32;
        texts
            .iter()
            .enumerate()
            .map(|(seq, text)| {
                let seq = u32::try_from(seq).expect("測試段落數很小");
                let len = u32::try_from(text.chars().count()).expect("測試段落很短");
                let chunk = DocumentChunk {
                    id: chunk_id(document_id, "fixed", 1, seq),
                    document_id,
                    seq,
                    start_char: start,
                    end_char: start + len,
                    text: (*text).to_string(),
                    header: (seq == 0).then(|| "標題".to_string()),
                    token_count: len + 1,
                    strategy: "fixed".into(),
                    strategy_version: 1,
                    simhash: (seq == 1).then_some(-42),
                    group_id: None,
                    created_at: fixture_ts(),
                };
                start += len;
                chunk
            })
            .collect()
    }

    let document = Document {
        id: Uuid::now_v7(),
        object_type: DocumentType::Article,
        schema_version: "1.0".into(),
        title: Some("chunk-conformance".into()),
        body: Some("第一段。第二段。第三段。".into()),
        summary: None,
        language: Some("zh".into()),
        author: None,
        published_at: None,
        modified_at: None,
        observed_at: fixture_ts(),
        collected_at: fixture_ts(),
        source_url: None,
        canonical_url: None,
        normalized_content_hash: None,
        confidence: 0.9,
        labels: vec![],
        attributes: json!({}),
        external_key: None,
        simhash: None,
        duplicate_of: None,
    };
    store.put_document(&document).await?;
    let before = store.chunk_stats().await?;

    // document_collection_ids：沒有關聯回空；掛兩個集合依 id 升序回來。
    if !store.document_collection_ids(document.id).await?.is_empty() {
        return Err(fail("沒掛任何集合的文件 document_collection_ids 應回空"));
    }
    let col_b = conformance_collection(format!("chunk-col-b-{}", document.id));
    let col_a = conformance_collection(format!("chunk-col-a-{}", document.id));
    store.put_collection(&col_b).await?;
    store.put_collection(&col_a).await?;
    store.link_collection_object(col_b.id, document.id).await?;
    store.link_collection_object(col_a.id, document.id).await?;
    let mut want = vec![col_a.id, col_b.id];
    want.sort();
    let got = store.document_collection_ids(document.id).await?;
    if got != want {
        return Err(fail(format!(
            "document_collection_ids 應為 {want:?}，實際 {got:?}"
        )));
    }

    let three = chunks_for(document.id, &["第一段。", "第二段。", "第三段。"]);
    store.replace_document_chunks(document.id, &three).await?;
    if store.list_document_chunks(document.id).await? != three {
        return Err(fail("寫入的三個段落讀回來不一致（欄位或 seq 順序）"));
    }
    // 冪等：同一批再寫一次，結果不變、不撞 UNIQUE。
    store.replace_document_chunks(document.id, &three).await?;
    if store.list_document_chunks(document.id).await? != three {
        return Err(fail("同一批段落重寫一次後內容變了"));
    }
    let stats = store.chunk_stats().await?;
    if stats.chunks != before.chunks + 3 || stats.documents != before.documents + 1 {
        return Err(fail(format!("chunk_stats 不對：{before:?} → {stats:?}")));
    }
    if stats.max_token_count < 5 {
        return Err(fail(format!(
            "max_token_count 應 ≥ 5，實際 {}",
            stats.max_token_count
        )));
    }
    let ids = store.list_chunked_document_ids(None, 1000).await?;
    if !ids.contains(&document.id) {
        return Err(fail("list_chunked_document_ids 沒列出剛切段的文件"));
    }
    if ids.windows(2).any(|w| w[0] >= w[1]) {
        return Err(fail(
            "list_chunked_document_ids 不是嚴格升序（DISTINCT／ORDER BY 失效）",
        ));
    }
    let after_self = store
        .list_chunked_document_ids(Some(document.id), 1000)
        .await?;
    if after_self.iter().any(|id| *id <= document.id) {
        return Err(fail(
            "list_chunked_document_ids 的 after 游標沒有排除 ≤ after 的 id",
        ));
    }

    // 重切變短：舊的第三段必須消失，不能殘留。
    let two = chunks_for(document.id, &["第一段。第二段。", "第三段。"]);
    store.replace_document_chunks(document.id, &two).await?;
    if store.list_document_chunks(document.id).await? != two {
        return Err(fail("重切成兩段後讀回不是那兩段（舊段落殘留？）"));
    }

    // 輸入檢查：seq 跳號、別的文件的段落 → Configuration，且原段落不受影響。
    let mut gap = chunks_for(document.id, &["a", "b"]);
    gap[1].seq = 2;
    let other = chunks_for(Uuid::now_v7(), &["x"]);
    for (label, bad) in [("seq 跳號", gap), ("別的文件", other)] {
        match store.replace_document_chunks(document.id, &bad).await {
            Err(StorageError::Configuration { .. }) => {}
            other => return Err(fail(format!("{label} 應回 Configuration，實際 {other:?}"))),
        }
    }
    if store.list_document_chunks(document.id).await? != two {
        return Err(fail("被拒絕的寫入動到了既有段落"));
    }

    // 空批次＝刪光。
    store.replace_document_chunks(document.id, &[]).await?;
    if !store.list_document_chunks(document.id).await?.is_empty() {
        return Err(fail("空批次應刪光該文件段落"));
    }

    // FK CASCADE：刪文件連帶刪段落。
    store.replace_document_chunks(document.id, &three).await?;
    if !store.delete_document(document.id).await? {
        return Err(fail("刪剛寫入的 document 應回 true"));
    }
    if !store.list_document_chunks(document.id).await?.is_empty() {
        return Err(fail("刪文件後段落應被 FK CASCADE 清掉"));
    }
    Ok(())
}

fn cooc_document(label: &str) -> Document {
    Document {
        id: Uuid::now_v7(),
        object_type: DocumentType::Article,
        schema_version: "1.0".into(),
        title: Some(format!("cooc-conformance-{label}")),
        body: Some("甲與乙。乙與丙。".into()),
        summary: None,
        language: Some("zh".into()),
        author: None,
        published_at: None,
        modified_at: None,
        observed_at: fixture_ts(),
        collected_at: fixture_ts(),
        source_url: None,
        canonical_url: None,
        normalized_content_hash: None,
        confidence: 0.9,
        labels: vec![],
        attributes: json!({}),
        external_key: None,
        simhash: None,
        duplicate_of: None,
    }
}

/// 一份文件的 mapping：每個實體一列（全掛在 `chunk` 上），配對由 `pairs` 決定。
fn cooc_mapping(
    document_id: Uuid,
    chunk: Uuid,
    entities: &[Uuid],
    pairs: &[EntityPair],
    hour: u32,
) -> DocumentMapping {
    DocumentMapping {
        document_id,
        entities: entities
            .iter()
            .enumerate()
            .map(|(i, e)| ChunkEntity {
                chunk_id: chunk,
                document_id,
                entity_id: *e,
                source: if i % 2 == 0 {
                    ChunkEntitySource::Extraction
                } else {
                    ChunkEntitySource::Gazetteer
                },
                mention_count: u32::try_from(i).expect("小") + 1,
                first_char: u32::try_from(i).expect("小") * 3,
            })
            .collect(),
        pairs: pairs.iter().copied().collect(),
        state: MappingState {
            chunk_strategy: "fixed".into(),
            chunk_strategy_version: 1,
            chunk_ids_hash: format!("hash-{chunk}"),
            extractor_version: "conformance-1".into(),
            mapper_version: 1,
            skipped_chunks: hour % 3,
            mapped_at: fixture_ts() + chrono::Duration::hours(i64::from(hour)),
        },
    }
}

/// 段落實體對應與共現（ADR-016 D9）：diff-replace 計數、冪等重送、跨文件計數、clear、
/// 輸入檢查不寫入、keyset 分頁、對帳統計（含孤兒）、刪文件 CASCADE 不減計數。
///
/// 需要一次性資料庫：`cooccurrence_stats` 是全表計數，這裡比的是前後差值，
/// 但同一 DB 上若有別的測試同時寫共現表，差值會被干擾。
pub async fn assert_chunk_entity_store<S>(store: &S) -> Result<(), StorageError>
where
    S: RelationalStore + ChunkStore + ChunkEntityStore,
{
    fn fail(message: impl Into<String>) -> StorageError {
        StorageError::Unknown {
            backend: "conformance",
            message: message.into(),
        }
    }
    fn sorted(mut v: Vec<EntityPair>) -> Vec<EntityPair> {
        v.sort();
        v
    }
    async fn count<S: ChunkEntityStore>(store: &S, pair: EntityPair) -> Result<u32, StorageError> {
        Ok(store
            .get_cooccurrence(pair)
            .await?
            .map_or(0, |c| c.document_count))
    }

    let stats0 = store.cooccurrence_stats().await?;

    let mut ents = Vec::new();
    for i in 0..4 {
        let e = tx_entity(&format!("cooc-{i}"));
        store.put_entity(&e).await?;
        ents.push(e.id);
    }
    let p = |i: usize, j: usize| EntityPair::new(ents[i], ents[j]).expect("不同實體");
    let doc1 = cooc_document("doc1");
    let doc2 = cooc_document("doc2");
    store.put_document(&doc1).await?;
    store.put_document(&doc2).await?;

    // doc1 有真的段落；doc2 的 chunk_id 指向不存在的段落（孤兒，對帳要數到）。
    let chunk1 = chunk_id(doc1.id, "fixed", 1, 0);
    store
        .replace_document_chunks(
            doc1.id,
            &[DocumentChunk {
                id: chunk1,
                document_id: doc1.id,
                seq: 0,
                start_char: 0,
                end_char: 8,
                text: "甲與乙。乙與丙。".into(),
                header: None,
                token_count: 8,
                strategy: "fixed".into(),
                strategy_version: 1,
                simhash: None,
                group_id: None,
                created_at: fixture_ts(),
            }],
        )
        .await?;
    let orphan_chunk = chunk_id(doc2.id, "fixed", 1, 0);

    // 1. 新增：兩對各 +1。
    let m1 = cooc_mapping(doc1.id, chunk1, &ents[0..3], &[p(0, 1), p(1, 2)], 0);
    let d = store.replace_document_mapping(&m1).await?;
    let want = MappingDelta {
        pairs_added: sorted(vec![p(0, 1), p(1, 2)]),
        ..MappingDelta::default()
    };
    if d != want {
        return Err(fail(format!("第一次寫入 delta 應為 {want:?}，實際 {d:?}")));
    }
    for pair in [p(0, 1), p(1, 2)] {
        let c = store
            .get_cooccurrence(pair)
            .await?
            .ok_or_else(|| fail(format!("{pair:?} 寫入後查不到")))?;
        if c.document_count != 1
            || c.first_seen != m1.state.mapped_at
            || c.last_seen != m1.state.mapped_at
        {
            return Err(fail(format!(
                "{pair:?} 應為 count=1、first=last=mapped_at，實際 {c:?}"
            )));
        }
    }
    let mut want_entities = m1.entities.clone();
    want_entities.sort_by_key(|e| (e.chunk_id, e.entity_id));
    if store.list_document_chunk_entities(doc1.id).await? != want_entities {
        return Err(fail(
            "list_document_chunk_entities 讀回與寫入不一致（欄位或排序）",
        ));
    }
    if store.get_mapping_state(doc1.id).await? != Some(m1.state.clone()) {
        return Err(fail("get_mapping_state 讀回與寫入不一致"));
    }

    // 2. 同一 mapping 重送：delta 全空、計數與時間都不變。
    let before = store.get_cooccurrence(p(0, 1)).await?;
    let d = store.replace_document_mapping(&m1).await?;
    if d != MappingDelta::default() {
        return Err(fail(format!("同一 mapping 重送 delta 應全空，實際 {d:?}")));
    }
    if store.get_cooccurrence(p(0, 1)).await? != before {
        return Err(fail("同一 mapping 重送後共現列變了"));
    }
    if store.list_document_chunk_entities(doc1.id).await? != want_entities {
        return Err(fail("同一 mapping 重送後 chunk_entities 變了"));
    }

    // 3. 兩份文件貢獻同一對 → 2。
    let m2 = cooc_mapping(doc2.id, orphan_chunk, &[ents[0], ents[1]], &[p(0, 1)], 2);
    let d = store.replace_document_mapping(&m2).await?;
    if d.pairs_added != vec![p(0, 1)] || !d.pairs_removed.is_empty() {
        return Err(fail(format!("doc2 加入 (0,1) 的 delta 不對：{d:?}")));
    }
    let c = store
        .get_cooccurrence(p(0, 1))
        .await?
        .ok_or_else(|| fail("(0,1) 消失了"))?;
    if c.document_count != 2 {
        return Err(fail(format!("兩份文件貢獻同一對 count 應為 2，實際 {c:?}")));
    }
    if c.first_seen != m1.state.mapped_at || c.last_seen != m2.state.mapped_at {
        return Err(fail(format!(
            "(0,1) first_seen 應保留最早、last_seen 推進到 doc2 的 mapped_at，實際 {c:?}"
        )));
    }

    // 4. doc2 改掉 (0,1)、換成 (2,3) → (0,1) 回到 1，不刪列。
    let m2b = cooc_mapping(doc2.id, orphan_chunk, &[ents[2], ents[3]], &[p(2, 3)], 3);
    let d = store.replace_document_mapping(&m2b).await?;
    let want = MappingDelta {
        pairs_added: vec![p(2, 3)],
        pairs_removed: vec![p(0, 1)],
        pairs_deleted: vec![],
    };
    if d != want {
        return Err(fail(format!("doc2 改配對 delta 應為 {want:?}，實際 {d:?}")));
    }
    if count(store, p(0, 1)).await? != 1 {
        return Err(fail("doc2 拿掉 (0,1) 後 count 應回到 1"));
    }
    if d.changed_pairs() != [p(0, 1), p(2, 3)].into() {
        return Err(fail("MappingDelta::changed_pairs 應為 added ∪ removed"));
    }

    // 5. doc1 也改掉 (0,1)（保留 (1,2)、mapped_at 推進）→ (0,1) 歸零刪列、出現在 pairs_deleted；
    //    (1,2) 兩邊都有 → 只推進 last_seen、count 不變。
    let m1b = cooc_mapping(doc1.id, chunk1, &ents[1..3], &[p(1, 2)], 5);
    let d = store.replace_document_mapping(&m1b).await?;
    let want = MappingDelta {
        pairs_added: vec![],
        pairs_removed: vec![p(0, 1)],
        pairs_deleted: vec![p(0, 1)],
    };
    if d != want {
        return Err(fail(format!(
            "doc1 拿掉最後一份 (0,1) delta 應為 {want:?}，實際 {d:?}"
        )));
    }
    if store.get_cooccurrence(p(0, 1)).await?.is_some() {
        return Err(fail("(0,1) 歸零後應刪列，get_cooccurrence 要回 None"));
    }
    let c = store
        .get_cooccurrence(p(1, 2))
        .await?
        .ok_or_else(|| fail("(1,2) 消失了"))?;
    if c.document_count != 1
        || c.first_seen != m1.state.mapped_at
        || c.last_seen != m1b.state.mapped_at
    {
        return Err(fail(format!(
            "(1,2) 兩邊都有：count 應維持 1、只推進 last_seen，實際 {c:?}"
        )));
    }
    if store.get_mapping_state(doc1.id).await? != Some(m1b.state.clone()) {
        return Err(fail("mapping state 沒有被 upsert 成新值"));
    }

    // 6. 輸入檢查：document_id 不符、mention_count=0、配對實體不在對應裡 → Configuration，什麼都不寫。
    let snapshot = (
        store.list_document_chunk_entities(doc1.id).await?,
        store.get_mapping_state(doc1.id).await?,
        store.get_cooccurrence(p(1, 2)).await?,
        store.cooccurrence_stats().await?,
    );
    let mut wrong_doc = cooc_mapping(doc1.id, chunk1, &ents[0..2], &[p(0, 1)], 9);
    wrong_doc.entities[1].document_id = doc2.id;
    let mut zero = cooc_mapping(doc1.id, chunk1, &ents[0..2], &[p(0, 1)], 9);
    zero.entities[0].mention_count = 0;
    // 配對用到的實體不在這份文件的 chunk_entities 裡（ents[2] 沒有對應列）→ 呼叫端算錯，要擋。
    let stray_pair = cooc_mapping(doc1.id, chunk1, &ents[0..2], &[p(0, 2)], 9);
    for (label, bad) in [
        ("document_id 不符", wrong_doc),
        ("mention_count=0", zero),
        ("配對實體不在對應裡", stray_pair),
    ] {
        match store.replace_document_mapping(&bad).await {
            Err(StorageError::Configuration { .. }) => {}
            other => return Err(fail(format!("{label} 應回 Configuration，實際 {other:?}"))),
        }
        let now = (
            store.list_document_chunk_entities(doc1.id).await?,
            store.get_mapping_state(doc1.id).await?,
            store.get_cooccurrence(p(1, 2)).await?,
            store.cooccurrence_stats().await?,
        );
        if now != snapshot {
            return Err(fail(format!("{label} 被拒絕但資料有變動")));
        }
        if store.get_cooccurrence(p(0, 1)).await?.is_some() {
            return Err(fail(format!("{label} 被拒絕卻寫進了 (0,1)")));
        }
    }

    // 7. 對帳統計（差值）：doc1、doc2 已對應；chunk_entities = 2 + 2；配對 (1,2)、(2,3)；
    //    doc2 的兩列指向不存在的段落 → 孤兒 2。skipped = 5%3 + 3%3 = 2。
    let stats = store.cooccurrence_stats().await?;
    let want_delta = (2, 4, 2, 2, 2);
    let got_delta = (
        stats.mapped_documents - stats0.mapped_documents,
        stats.chunk_entities - stats0.chunk_entities,
        stats.pairs - stats0.pairs,
        stats.orphan_chunk_entities - stats0.orphan_chunk_entities,
        stats.skipped_chunks - stats0.skipped_chunks,
    );
    if got_delta != want_delta {
        return Err(fail(format!(
            "cooccurrence_stats 差值（文件、對應列、配對、孤兒、跳過段）應為 {want_delta:?}，\
             實際 {got_delta:?}（{stats0:?} → {stats:?}）"
        )));
    }
    // 重切段落：doc1 的舊段落消失 → 它的兩列對應也變孤兒（chunk_id 沒 FK，不會被 CASCADE 刪）。
    store.replace_document_chunks(doc1.id, &[]).await?;
    let stats_rechunk = store.cooccurrence_stats().await?;
    if stats_rechunk.orphan_chunk_entities != stats.orphan_chunk_entities + 2
        || stats_rechunk.chunk_entities != stats.chunk_entities
    {
        return Err(fail(format!(
            "段落刪掉後 chunk_entities 應保留、孤兒 +2，實際 {stats:?} → {stats_rechunk:?}"
        )));
    }

    // 8. keyset 分頁：多造幾對，limit=1 逐頁走完要嚴格升序、不重不漏。
    let m1c = cooc_mapping(
        doc1.id,
        chunk1,
        &ents,
        &[p(0, 1), p(0, 2), p(0, 3), p(1, 2), p(1, 3)],
        6,
    );
    store.replace_document_mapping(&m1c).await?;
    let all = store.list_cooccurrences(None, 1000).await?;
    let mut paged = Vec::new();
    let mut after = None;
    loop {
        let page = store.list_cooccurrences(after, 1).await?;
        if page.len() > 1 {
            return Err(fail(format!("limit=1 回了 {} 列", page.len())));
        }
        let Some(row) = page.into_iter().next() else {
            break;
        };
        after = Some(row.pair);
        paged.push(row);
        if paged.len() > all.len() {
            return Err(fail("keyset 分頁沒有前進（游標失效）"));
        }
    }
    if paged != all {
        return Err(fail("limit=1 逐頁走完的結果與一次取完不同"));
    }
    if all.windows(2).any(|w| w[0].pair >= w[1].pair) {
        return Err(fail("list_cooccurrences 不是依 (a, b) 嚴格升序"));
    }
    let ours: BTreeSet<EntityPair> = [p(0, 1), p(0, 2), p(0, 3), p(1, 2), p(1, 3), p(2, 3)].into();
    let listed: BTreeSet<EntityPair> = all.iter().map(|c| c.pair).collect();
    if !ours.is_subset(&listed) {
        return Err(fail(format!(
            "list_cooccurrences 漏了配對：{:?}",
            ours.difference(&listed)
        )));
    }
    // 游標停在同一個 a 的中間：要接著回同一個 a 的下一個 b（不能整個 a 跳過）。
    // ents 是 UUID v7 依序產生，所以 (0,1)、(0,2) 的 a 都是 ents[0]、且緊鄰。
    let mid = all
        .iter()
        .position(|c| c.pair == p(0, 1))
        .ok_or_else(|| fail("找不到分頁中段的配對"))?;
    let next = store.list_cooccurrences(Some(all[mid].pair), 1).await?;
    if next.first().map(|c| c.pair) != all.get(mid + 1).map(|c| c.pair) {
        return Err(fail(
            "keyset 游標在同一個 entity_a 中間時，下一頁不是緊接著的那一對",
        ));
    }
    if store.list_cooccurrences(None, 0).await?.len() != 1 {
        return Err(fail("limit=0 應夾成 1"));
    }

    // 9. clear：doc2 的 (2,3) 只有它貢獻 → 刪列；doc1 的對應不受影響。
    let d = store.clear_document_mapping(doc2.id).await?;
    let want = MappingDelta {
        pairs_added: vec![],
        pairs_removed: vec![p(2, 3)],
        pairs_deleted: vec![p(2, 3)],
    };
    if d != want {
        return Err(fail(format!("clear doc2 delta 應為 {want:?}，實際 {d:?}")));
    }
    if !store
        .list_document_chunk_entities(doc2.id)
        .await?
        .is_empty()
        || store.get_mapping_state(doc2.id).await?.is_some()
    {
        return Err(fail("clear 後 doc2 的 chunk_entities／state 應清空"));
    }
    if store.clear_document_mapping(doc2.id).await? != MappingDelta::default() {
        return Err(fail("對已清空的文件再 clear 應是 no-op"));
    }
    // doc2 再貢獻 (0,1)，clear 後 (0,1) 從 2 減回 1（遞減而不是刪列）。
    store
        .replace_document_mapping(&cooc_mapping(
            doc2.id,
            orphan_chunk,
            &ents[0..2],
            &[p(0, 1)],
            7,
        ))
        .await?;
    if count(store, p(0, 1)).await? != 2 {
        return Err(fail("doc2 重新貢獻 (0,1) 後 count 應為 2"));
    }
    let d = store.clear_document_mapping(doc2.id).await?;
    if d.pairs_removed != vec![p(0, 1)] || !d.pairs_deleted.is_empty() {
        return Err(fail(format!("clear 遞減但未歸零：delta 不對 {d:?}")));
    }
    if count(store, p(0, 1)).await? != 1 {
        return Err(fail("clear doc2 後 (0,1) 應從 2 減回 1"));
    }

    // 10. 刪文件（沒先 clear）：FK CASCADE 帶走 chunk_entities／pairs／state，
    //     但 entity_cooccurrences 是跨文件彙總、沒有 document_id 可 CASCADE，計數**不會**減。
    //     這是 schema 的既定行為（所以呼叫端刪文件前必須先 clear_document_mapping）；
    //     這裡用斷言寫死，哪天有人「順手」加了 trigger 讓它自動減，這支會提醒要同步改文件與呼叫端。
    let before_delete: Vec<_> = {
        let mut v = Vec::new();
        for pair in &m1c.pairs {
            v.push((*pair, count(store, *pair).await?));
        }
        v
    };
    if !store.delete_document(doc1.id).await? {
        return Err(fail("刪 doc1 應回 true"));
    }
    if !store
        .list_document_chunk_entities(doc1.id)
        .await?
        .is_empty()
        || store.get_mapping_state(doc1.id).await?.is_some()
    {
        return Err(fail("刪文件後 chunk_entities／state 應被 FK CASCADE 清掉"));
    }
    for (pair, n) in before_delete {
        if count(store, pair).await? != n {
            return Err(fail(format!(
                "刪文件後 {pair:?} 的 document_count 變了（預期 CASCADE 不減計數，維持 {n}）"
            )));
        }
    }
    // 文件沒了，它的配對貢獻（chunk_entity_pairs）也被 CASCADE 帶走：clear 已無從減起 → no-op。
    if store.clear_document_mapping(doc1.id).await? != MappingDelta::default() {
        return Err(fail("對已刪除的文件 clear 應是 no-op"));
    }
    // 寫入不存在的文件 → NotFound，不建任何列。
    match store
        .replace_document_mapping(&cooc_mapping(doc1.id, chunk1, &ents[0..2], &[p(0, 1)], 8))
        .await
    {
        Err(StorageError::NotFound { .. }) => {}
        other => {
            return Err(fail(format!(
                "寫入不存在的文件應回 NotFound，實際 {other:?}"
            )));
        }
    }

    // 11. list_document_mentions：不截斷（150 筆 > list_entity_extractions_by_object 的 100 上限）、
    //     只回有 offset 的、依 (offset, entity_id) 升序。
    let doc3 = cooc_document("mentions");
    store.put_document(&doc3).await?;
    let mention_entity = tx_entity("cooc-mention");
    store.put_entity(&mention_entity).await?;
    for i in 0..150_i32 {
        store
            .put_entity_extraction(&cooc_extraction(doc3.id, mention_entity.id, Some(i * 2)))
            .await?;
    }
    for _ in 0..7 {
        store
            .put_entity_extraction(&cooc_extraction(doc3.id, mention_entity.id, None))
            .await?;
    }
    let mentions = store.list_document_mentions(doc3.id).await?;
    if mentions.len() != 150 {
        return Err(fail(format!(
            "list_document_mentions 應恰好回 150 筆有 offset 的抽取（不截斷、不含無 offset），實際 {}",
            mentions.len()
        )));
    }
    let offsets: Vec<u32> = mentions.iter().map(|m| m.offset).collect();
    let want_offsets: Vec<u32> = (0..150_u32).map(|i| i * 2).collect();
    if offsets != want_offsets {
        return Err(fail("list_document_mentions 的 offset 不對或不是升序"));
    }
    if mentions
        .iter()
        .any(|m| m.entity_id != mention_entity.id || m.extractor_version != "conformance-1")
    {
        return Err(fail(
            "list_document_mentions 的 entity_id／extractor_version 讀回不一致",
        ));
    }
    if !store
        .list_document_mentions(Uuid::now_v7())
        .await?
        .is_empty()
    {
        return Err(fail("不存在的文件 list_document_mentions 應回空"));
    }

    // 12. 對帳數：merged_entity_refs、unmapped_ready_documents（差值）。
    let base = store.cooccurrence_stats().await?;
    // doc4：有段落＋有 entity_extracted claim、還沒對應 → unmapped_ready +1。
    // doc5：有段落、沒有 claim → 不算（還沒抽取，不是「就緒」）。
    let doc4 = cooc_document("ready");
    let doc5 = cooc_document("not-ready");
    store.put_document(&doc4).await?;
    store.put_document(&doc5).await?;
    let chunk4 = chunk_id(doc4.id, "fixed", 1, 0);
    for (doc, chunk) in [(&doc4, chunk4), (&doc5, chunk_id(doc5.id, "fixed", 1, 0))] {
        store
            .replace_document_chunks(
                doc.id,
                &[DocumentChunk {
                    id: chunk,
                    document_id: doc.id,
                    seq: 0,
                    start_char: 0,
                    end_char: 8,
                    text: "甲與乙。乙與丙。".into(),
                    header: None,
                    token_count: 8,
                    strategy: "fixed".into(),
                    strategy_version: 1,
                    simhash: None,
                    group_id: None,
                    created_at: fixture_ts(),
                }],
            )
            .await?;
    }
    store
        .put_provenance(&cooc_claim(doc4.id, "entity_extracted"))
        .await?;
    // 別的 action 的 provenance 不算 claim。
    store
        .put_provenance(&cooc_claim(doc5.id, "deduplicated"))
        .await?;
    let after_ready = store.cooccurrence_stats().await?;
    if after_ready.unmapped_ready_documents != base.unmapped_ready_documents + 1 {
        return Err(fail(format!(
            "有段落＋有 entity_extracted claim、未對應的文件應 +1（只有 doc4），實際 {base:?} → {after_ready:?}"
        )));
    }
    // doc4 對應後 → 回到原值；對應裡掛一個之後會被 merge 的實體。
    let loser = tx_entity("cooc-merged-loser");
    let survivor = tx_entity("cooc-merged-survivor");
    store.put_entity(&loser).await?;
    store.put_entity(&survivor).await?;
    store
        .replace_document_mapping(&cooc_mapping(
            doc4.id,
            chunk4,
            &[loser.id, survivor.id],
            &[EntityPair::new(loser.id, survivor.id).expect("不同實體")],
            10,
        ))
        .await?;
    let mapped = store.cooccurrence_stats().await?;
    if mapped.unmapped_ready_documents != base.unmapped_ready_documents
        || mapped.merged_entity_refs != base.merged_entity_refs
    {
        return Err(fail(format!(
            "doc4 對應後 unmapped_ready 應回原值、merged_entity_refs 不變，實際 {base:?} → {mapped:?}"
        )));
    }
    let merged = Entity {
        merged_into: Some(survivor.id),
        ..loser.clone()
    };
    store.put_entity(&merged).await?;
    let after_merge = store.cooccurrence_stats().await?;
    if after_merge.merged_entity_refs != base.merged_entity_refs + 1 {
        return Err(fail(format!(
            "對應指向已 merge 的實體應讓 merged_entity_refs +1，實際 {base:?} → {after_merge:?}"
        )));
    }
    Ok(())
}

fn cooc_extraction(document_id: Uuid, entity_id: Uuid, offset: Option<i32>) -> EntityExtraction {
    EntityExtraction {
        id: Uuid::now_v7(),
        object_id: document_id,
        entity_id,
        extractor: "conformance".into(),
        extractor_version: "conformance-1".into(),
        confidence: 1.0,
        text_offset: offset,
        excerpt: None,
    }
}

fn cooc_claim(document_id: Uuid, action: &str) -> Provenance {
    Provenance {
        id: Uuid::now_v7(),
        subject_id: document_id,
        action: action.into(),
        parent_id: None,
        raw_evidence_id: None,
        processor: "conformance".into(),
        processor_version: "0".into(),
        timestamp: fixture_ts(),
        metadata: json!({}),
    }
}

/// 並發：多份文件同時貢獻同一對、同時拿掉同一對，計數要正確；同一份文件被多個 worker
/// 同時處理同一個 mapping，結果仍冪等（只有一個 delta 有 +1）。
pub async fn assert_chunk_entity_concurrent<S>(
    store: &S,
    writers: usize,
) -> Result<(), StorageError>
where
    S: RelationalStore + ChunkEntityStore + Clone + Send + Sync + 'static,
{
    fn replace<S: ChunkEntityStore + Send + Sync + 'static>(
        s: S,
        m: DocumentMapping,
    ) -> DeltaFuture {
        Box::pin(async move { s.replace_document_mapping(&m).await })
    }
    fn clear<S: ChunkEntityStore + Send + Sync + 'static>(s: S, doc: Uuid) -> DeltaFuture {
        Box::pin(async move { s.clear_document_mapping(doc).await })
    }
    chunk_entity_concurrent_inner(store, writers, replace::<S>, clear::<S>).await
}

type DeltaFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<MappingDelta, StorageError>> + Send>>;

/// 並發測試本體。`replace`／`clear` 決定寫入路徑：直接呼叫 store（自開交易），或
/// 外部交易＋outbox（[`assert_chunk_entity_concurrent_in_tx`]）。兩條路徑的計數語意必須相同。
async fn chunk_entity_concurrent_inner<S>(
    store: &S,
    writers: usize,
    replace: fn(S, DocumentMapping) -> DeltaFuture,
    clear: fn(S, Uuid) -> DeltaFuture,
) -> Result<(), StorageError>
where
    S: RelationalStore + ChunkEntityStore + Clone + Send + Sync + 'static,
{
    fn fail(message: impl Into<String>) -> StorageError {
        StorageError::Unknown {
            backend: "conformance",
            message: message.into(),
        }
    }
    async fn join_all<T: Send + 'static>(
        handles: Vec<tokio::task::JoinHandle<Result<T, StorageError>>>,
    ) -> Result<Vec<T>, StorageError> {
        let mut out = Vec::with_capacity(handles.len());
        for h in handles {
            out.push(h.await.map_err(|e| fail(format!("task panic：{e}")))??);
        }
        Ok(out)
    }

    let (ea, eb) = (tx_entity("cooc-conc-a"), tx_entity("cooc-conc-b"));
    store.put_entity(&ea).await?;
    store.put_entity(&eb).await?;
    let pair = EntityPair::new(ea.id, eb.id).expect("不同實體");
    let mut docs = Vec::with_capacity(writers);
    for i in 0..writers {
        let d = cooc_document(&format!("conc-{i}"));
        store.put_document(&d).await?;
        docs.push(d.id);
    }

    // 不同文件同時 +1。
    let handles = docs
        .iter()
        .map(|doc| {
            let s = store.clone();
            let m = cooc_mapping(*doc, Uuid::now_v7(), &[ea.id, eb.id], &[pair], 1);
            tokio::spawn(replace(s, m))
        })
        .collect();
    join_all(handles).await?;
    let n = store
        .get_cooccurrence(pair)
        .await?
        .map_or(0, |c| c.document_count);
    if n as usize != writers {
        return Err(fail(format!(
            "{writers} 份文件同時貢獻同一對，count 應為 {writers}，實際 {n}"
        )));
    }

    // 同一份文件被多個 worker 同時重送同一個 mapping：計數不變、沒有任何 delta。
    let resend = cooc_mapping(docs[0], Uuid::now_v7(), &[ea.id, eb.id], &[pair], 1);
    let handles = (0..writers)
        .map(|_| {
            let (s, m) = (store.clone(), resend.clone());
            tokio::spawn(replace(s, m))
        })
        .collect();
    let deltas = join_all(handles).await?;
    if deltas.iter().any(|d| *d != MappingDelta::default()) {
        return Err(fail(format!(
            "同一份文件並發重送應全是空 delta，實際 {deltas:?}"
        )));
    }
    let n = store
        .get_cooccurrence(pair)
        .await?
        .map_or(0, |c| c.document_count);
    if n as usize != writers {
        return Err(fail(format!("並發重送後 count 應維持 {writers}，實際 {n}")));
    }

    // 不同文件同時 −1：最後歸零刪列，且恰好一個 delta 回報 pairs_deleted。
    let handles = docs
        .iter()
        .map(|doc| {
            let (s, doc) = (store.clone(), *doc);
            tokio::spawn(clear(s, doc))
        })
        .collect();
    let deltas = join_all(handles).await?;
    if store.get_cooccurrence(pair).await?.is_some() {
        return Err(fail("所有文件都拿掉該對後應刪列"));
    }
    let deleted = deltas
        .iter()
        .filter(|d| d.pairs_deleted == vec![pair])
        .count();
    if deleted != 1 || deltas.iter().any(|d| d.pairs_removed != vec![pair]) {
        return Err(fail(format!(
            "並發 clear：應每個都 removed、恰一個 deleted，實際 {deltas:?}"
        )));
    }

    // 同一份新文件從零開始被多個 worker 同時寫：只能有一個 +1。
    let fresh = cooc_document("conc-fresh");
    store.put_document(&fresh).await?;
    let first = cooc_mapping(fresh.id, Uuid::now_v7(), &[ea.id, eb.id], &[pair], 2);
    let handles = (0..writers)
        .map(|_| {
            let (s, m) = (store.clone(), first.clone());
            tokio::spawn(replace(s, m))
        })
        .collect();
    let deltas = join_all(handles).await?;
    let adders = deltas
        .iter()
        .filter(|d| d.pairs_added == vec![pair])
        .count();
    let n = store
        .get_cooccurrence(pair)
        .await?
        .map_or(0, |c| c.document_count);
    if adders != 1 || n != 1 {
        return Err(fail(format!(
            "同一份文件並發首次寫入：應恰一個 +1、count=1，實際 adders={adders}、count={n}"
        )));
    }
    Ok(())
}

/// 外部交易版的並發測試（ADR-016 D9 M4-2）：每次寫入都是
/// `begin → tx.chunk_entities().replace/clear → delta 非空才 tx.outbox().enqueue_outbox → commit`，
/// 與 cooccurrence-worker 的路徑相同。計數語意必須與自開交易版完全一致。
///
/// SQLite 的重點：外部交易不能再 `BEGIN IMMEDIATE`，「先讀舊配對、後寫」在多連線下若升級寫鎖失敗
/// 會回 SQLITE_BUSY——這支測試就是用來抓那種失敗的。
#[cfg(feature = "test-support")]
pub async fn assert_chunk_entity_concurrent_in_tx<S>(
    store: &S,
    writers: usize,
) -> Result<(), StorageError>
where
    S: RelationalStore
        + ChunkEntityStore
        + TransactionalStore
        + EventOutboxTestSupport
        + Clone
        + Send
        + Sync
        + 'static,
{
    async fn write_in_tx<S: TransactionalStore>(
        s: S,
        document_id: Uuid,
        mapping: Option<DocumentMapping>,
    ) -> Result<MappingDelta, StorageError> {
        let tx = s.begin().await?;
        let result = match &mapping {
            Some(m) => tx.chunk_entities().replace_document_mapping(m).await,
            None => {
                tx.chunk_entities()
                    .clear_document_mapping(document_id)
                    .await
            }
        };
        let delta = match result {
            Ok(delta) => delta,
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(err);
            }
        };
        if delta != MappingDelta::default() {
            let pairs: Vec<[Uuid; 2]> = delta
                .changed_pairs()
                .into_iter()
                .map(|p| [p.a(), p.b()])
                .collect();
            let event = OutboxEvent::pending(
                CONFORMANCE_COOC_TOPIC,
                document_id.to_string(),
                Some(document_id),
                json!({ "document_id": document_id, "pairs": pairs }),
                "conformance",
            );
            if let Err(err) = tx.outbox().enqueue_outbox(&event).await {
                let _ = tx.rollback().await;
                return Err(err);
            }
        }
        tx.commit().await?;
        Ok(delta)
    }
    fn replace<S: TransactionalStore + Clone + Send + Sync + 'static>(
        s: S,
        m: DocumentMapping,
    ) -> DeltaFuture {
        Box::pin(async move { write_in_tx(s, m.document_id, Some(m)).await })
    }
    fn clear<S: TransactionalStore + Clone + Send + Sync + 'static>(
        s: S,
        doc: Uuid,
    ) -> DeltaFuture {
        Box::pin(async move { write_in_tx(s, doc, None).await })
    }
    chunk_entity_concurrent_inner(store, writers, replace::<S>, clear::<S>).await
}

#[cfg(feature = "test-support")]
const CONFORMANCE_COOC_TOPIC: &str = "osint.conformance.cooccurrence";

/// 交易內寫對應＋outbox 的原子性（ADR-016 D9 M4-2）：
/// - drop 不 commit → 對應、計數、state、outbox 列**都不存在**；
/// - 交易未 commit 前，交易外讀不到對應與 outbox 列；
/// - commit → 都存在，且 outbox payload 帶的就是 delta 的配對；
/// - 交易內 clear 後明確 rollback → 計數不變。
#[cfg(feature = "test-support")]
pub async fn assert_chunk_entity_transactional<S>(
    store: &S,
    backend: &'static str,
) -> Result<(), StorageError>
where
    S: RelationalStore + ChunkEntityStore + TransactionalStore + EventOutboxTestSupport,
{
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };
    let (ea, eb) = (tx_entity("cooc-tx-a"), tx_entity("cooc-tx-b"));
    store.put_entity(&ea).await?;
    store.put_entity(&eb).await?;
    let pair = EntityPair::new(ea.id, eb.id).expect("不同實體");
    let doc = cooc_document("tx");
    store.put_document(&doc).await?;
    let mapping = cooc_mapping(doc.id, Uuid::now_v7(), &[ea.id, eb.id], &[pair], 1);
    let event_for = |delta: &MappingDelta| {
        let pairs: Vec<[Uuid; 2]> = delta
            .changed_pairs()
            .into_iter()
            .map(|p| [p.a(), p.b()])
            .collect();
        OutboxEvent::pending(
            CONFORMANCE_COOC_TOPIC,
            doc.id.to_string(),
            Some(doc.id),
            json!({ "document_id": doc.id, "pairs": pairs }),
            "conformance",
        )
    };

    // --- 1. drop 不 commit：兩者都不存在 ---------------------------------
    let dropped_id;
    {
        let tx = store.begin().await?;
        let delta = tx
            .chunk_entities()
            .replace_document_mapping(&mapping)
            .await?;
        if delta.pairs_added != vec![pair] {
            return Err(fail(format!(
                "{backend}：交易內首次寫入應 +1 該對，實際 {delta:?}"
            )));
        }
        let event = event_for(&delta);
        dropped_id = event.id;
        tx.outbox().enqueue_outbox(&event).await?;
        // 交易內讀得到自己的寫入（同一條連線）。
        if tx.chunk_entities().get_cooccurrence(pair).await?.is_none() {
            return Err(fail(format!(
                "{backend}：交易內讀不到剛寫的共現列——chunk_entities() 沒有接到交易連線"
            )));
        }
        // 隔離性：未 commit，交易外看不到。
        if store.get_cooccurrence(pair).await?.is_some()
            || store.get_outbox(dropped_id).await?.is_some()
        {
            return Err(fail(format!(
                "{backend}：交易尚未 commit，交易外卻讀得到共現列或 outbox 列"
            )));
        }
        drop(tx);
    }
    if store.get_cooccurrence(pair).await?.is_some()
        || store.get_mapping_state(doc.id).await?.is_some()
        || !store.list_document_chunk_entities(doc.id).await?.is_empty()
    {
        return Err(fail(format!(
            "{backend}：交易 drop 未 commit，對應／共現／state 卻留下來了"
        )));
    }
    if store.get_outbox(dropped_id).await?.is_some() {
        return Err(fail(format!(
            "{backend}：交易 drop 未 commit，outbox 列卻留下來了"
        )));
    }

    // --- 2. commit：兩者都存在 ------------------------------------------
    let tx = store.begin().await?;
    if !matches!(tx.store().get_entity(ea.id).await, Ok(Some(_))) {
        return Err(fail(format!("{backend}：交易內讀不到既有實體")));
    }
    let delta = tx
        .chunk_entities()
        .replace_document_mapping(&mapping)
        .await?;
    let event = event_for(&delta);
    let committed_id = event.id;
    tx.outbox().enqueue_outbox(&event).await?;
    tx.commit().await?;
    let row = store
        .get_cooccurrence(pair)
        .await?
        .ok_or_else(|| fail(format!("{backend}：commit 後讀不到共現列")))?;
    if row.document_count != 1 {
        return Err(fail(format!(
            "{backend}：commit 後 document_count 應為 1（drop 的那次不該算），實際 {}",
            row.document_count
        )));
    }
    if store.get_mapping_state(doc.id).await?.is_none() {
        return Err(fail(format!(
            "{backend}：commit 後讀不到 chunk_entity_state"
        )));
    }
    let outbox = store
        .get_outbox(committed_id)
        .await?
        .ok_or_else(|| fail(format!("{backend}：commit 後讀不到 outbox 列")))?;
    if outbox.payload["pairs"] != json!([[pair.a(), pair.b()]]) {
        return Err(fail(format!(
            "{backend}：outbox payload 的 pairs 不對：{}",
            outbox.payload
        )));
    }

    // --- 3. 交易內 clear 後明確 rollback：計數不動 ------------------------
    let tx = store.begin().await?;
    let delta = tx.chunk_entities().clear_document_mapping(doc.id).await?;
    if delta.pairs_deleted != vec![pair] {
        return Err(fail(format!(
            "{backend}：交易內 clear 應刪掉該對，實際 {delta:?}"
        )));
    }
    tx.rollback().await?;
    if store
        .get_cooccurrence(pair)
        .await?
        .map_or(0, |c| c.document_count)
        != 1
    {
        return Err(fail(format!(
            "{backend}：rollback 後 document_count 應維持 1"
        )));
    }

    let _ = store.delete_outbox(committed_id).await;
    Ok(())
}

/// Canonical adapter 必須宣告 backend id，且 health 為 healthy。
pub async fn assert_canonical_health<S: CanonicalStore>(store: &S) -> Result<(), StorageError> {
    if store.canonical_backend_id() != "postgres" {
        return Err(StorageError::Unknown {
            backend: "conformance",
            message: format!(
                "V0.1 CanonicalStore 應為 postgres，實際是 {}",
                store.canonical_backend_id()
            ),
        });
    }
    let health = store.health().await?;
    if !health.healthy {
        return Err(StorageError::Unavailable {
            backend: "postgres",
            message: health.message,
        });
    }
    Ok(())
}

/// Embedded adapter 必須能指出檔案路徑。
pub async fn assert_embedded_health<S: EmbeddedStore>(store: &S) -> Result<(), StorageError> {
    if store.database_path().as_os_str().is_empty() {
        return Err(StorageError::Configuration {
            message: "EmbeddedStore 的 database_path 是空的".into(),
        });
    }
    let health = store.health().await?;
    if !health.healthy {
        return Err(StorageError::Unavailable {
            backend: "sqlite",
            message: health.message,
        });
    }
    Ok(())
}

/// SearchStore：index / bulk / query / delete。呼叫前必須已通過 identity check。
pub async fn assert_search_round_trip<S: SearchStore>(
    store: &S,
    index: &str,
) -> Result<(), StorageError> {
    let health = store.health().await?;
    if !health.healthy {
        return Err(StorageError::Unavailable {
            backend: "opensearch",
            message: health.message,
        });
    }

    let id_a = Uuid::now_v7().to_string();
    let id_b = Uuid::now_v7().to_string();
    let token = format!("osint-core-conformance-{}", &id_a[..8]);
    store
        .index(SearchDocument {
            index: index.to_string(),
            id: id_a.clone(),
            body: json!({"title": token, "kind": "single"}),
        })
        .await?;
    let bulk = store
        .bulk_index(vec![SearchDocument {
            index: index.to_string(),
            id: id_b.clone(),
            body: json!({"title": token, "kind": "bulk"}),
        }])
        .await?;
    if bulk.errors > 0 {
        return Err(StorageError::Unknown {
            backend: "opensearch",
            message: format!("bulk_index 回報 {} 筆錯誤", bulk.errors),
        });
    }

    let mut hits = None;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let result = store
            .query(SearchQuery {
                index: index.to_string(),
                query_string: token.clone(),
                from: 0,
                size: 10,
            })
            .await?;
        if result.hits.iter().any(|h| h.id == id_a) && result.hits.iter().any(|h| h.id == id_b) {
            hits = Some(result);
            break;
        }
    }
    let hits = hits.ok_or_else(|| StorageError::NotFound {
        message: format!(
            "index `{index}` 寫入後 4 秒內查不到 token `{token}`。請確認 refresh 與 query_string 實作"
        ),
    })?;
    if hits.total < 2 {
        return Err(StorageError::Unknown {
            backend: "opensearch",
            message: format!("預期至少 2 筆，total={}", hits.total),
        });
    }

    if !store.delete(index, &id_a).await? {
        return Err(StorageError::Unknown {
            backend: "opensearch",
            message: "刪除剛寫入的文件應回 true".into(),
        });
    }
    Ok(())
}

/// `SearchStore::bulk_upsert_fields` 必須建立新文件、且**不清空呼叫端沒寫進 body 的欄位**。
///
/// 這是 indexer 與 embedding-worker 共用 `osint-documents` 的契約：indexer 重寫
/// 文件本體時，不能把 embedding-worker 事後疊加的向量欄位整份取代掉。
/// `bulk_index`（`"index"` action）會整份覆寫 `_source`，這支驗的就是改用
/// `"update"` + `doc_as_upsert` 之後那個行為真的成立——組錯 NDJSON 在單元測試
/// 就能抓到，但「合併語意」只能對真實後端證明。
///
/// 未來任何新 `SearchStore` adapter 都必須通過這一支。
pub async fn assert_bulk_upsert_preserves_unknown_fields<S: SearchStore>(
    store: &S,
    index: &str,
) -> Result<(), StorageError> {
    let fail = |message: String| StorageError::Unknown {
        backend: "search",
        message,
    };

    let created_id = Uuid::now_v7().to_string();
    let created = store
        .bulk_upsert_fields(vec![SearchDocument {
            index: index.to_string(),
            id: created_id.clone(),
            body: json!({"title": "fresh", "kind": "created"}),
        }])
        .await?;
    if created.errors > 0 || created.indexed != 1 {
        return Err(fail(format!(
            "文件不存在時 bulk_upsert_fields 應建立一份，實際 indexed={} errors={} failures={:?}",
            created.indexed, created.errors, created.failures
        )));
    }

    let overlay_id = Uuid::now_v7().to_string();
    store
        .index(SearchDocument {
            index: index.to_string(),
            id: overlay_id.clone(),
            body: json!({"title": "original", "kind": "keep"}),
        })
        .await?;
    store
        .update_fields(
            index,
            &overlay_id,
            json!({"overlay": "must-survive", "overlay_version": "v1"}),
        )
        .await?;

    let upserted = store
        .bulk_upsert_fields(vec![SearchDocument {
            index: index.to_string(),
            id: overlay_id.clone(),
            body: json!({"title": "rewritten", "kind": "keep"}),
        }])
        .await?;
    if upserted.errors > 0 || upserted.indexed != 1 {
        return Err(fail(format!(
            "對既有文件 bulk_upsert_fields 應成功，實際 indexed={} errors={} failures={:?}",
            upserted.indexed, upserted.errors, upserted.failures
        )));
    }

    let mut source = None;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let hits = store.query(SearchQuery::new(index, "kind:keep")).await?;
        if let Some(hit) = hits.hits.iter().find(|h| h.id == overlay_id) {
            source = Some(hit.source.clone());
            break;
        }
    }
    let source = source.ok_or_else(|| StorageError::NotFound {
        message: format!("bulk_upsert_fields 之後 4 秒內查不到 `{overlay_id}`"),
    })?;

    if source.get("title").and_then(Value::as_str) != Some("rewritten") {
        return Err(fail(format!(
            "indexer 自己的欄位應被更新，實際 title={}",
            source.get("title").unwrap_or(&Value::Null)
        )));
    }
    if source.get("overlay").and_then(Value::as_str) != Some("must-survive") {
        return Err(fail(format!(
            "呼叫端沒寫進 body 的 overlay 被清掉了。這就是 indexer 用 bulk_index \
             整份覆寫時會發生的事；bulk_upsert_fields 必須留下它。實際：{source}"
        )));
    }
    if source.get("overlay_version").and_then(Value::as_str) != Some("v1") {
        return Err(fail(format!("overlay_version 也被清掉了：{source}")));
    }

    let created_hits = store.query(SearchQuery::new(index, "kind:created")).await?;
    if !created_hits.hits.iter().any(|h| h.id == created_id) {
        return Err(fail(
            "文件不存在時 bulk_upsert_fields 宣稱建立成功，但查詢找不到那份文件".into(),
        ));
    }

    let _ = store.delete(index, &created_id).await;
    let _ = store.delete(index, &overlay_id).await;
    Ok(())
}

/// `SearchStore::search`（[`StructuredSearch`]）的後端契約。
///
/// **未來新增任何 SearchStore adapter 都必須通過這一支。** 這裡驗的五件事全部都是
/// 「做錯了不會報錯，只會讓搜尋悄悄變得不對」的那一類：
///
/// 1. 過濾條件真的過濾（不是被忽略）；
/// 2. `Not` 真的排除（只有 `must_not` 的 bool 在某些後端等於不篩選）；
/// 3. hit 帶得回 `sort`（沒有它就翻不了頁）；
/// 4. `search_after` 真的接續（不是每次都從頭回同一頁）。
/// 5. `normalized` 逐葉子配對（整棵樹分開比對，繁體單字＋其他詞會整題落空）。
///
/// # 呼叫端要先準備好 index
///
/// `index` 必須已經存在且宣告了三個欄位：
///
/// | 欄位 | 需要的能力 |
/// |---|---|
/// | `doc_id` | **可排序的精確值**（OpenSearch 是 `keyword`） |
/// | `title` | 全文檢索 |
/// | `kind` | 精確比對過濾 |
///
/// 刻意不由這裡建立：建 index 的語法是後端專屬的，寫進 conformance 就等於
/// 把 OpenSearch 的 mapping DSL 塞進後端中立的介面。
/// 靠 dynamic mapping 也不行——OpenSearch 會把 `doc_id` 猜成 `text`，
/// 排序會直接 400（text 欄位沒有 fielddata）。
pub async fn assert_structured_search<S: SearchStore>(
    store: &S,
    index: &str,
) -> Result<(), StorageError> {
    use crate::traits::{QueryExpr, SearchField, SearchFilter, SortField};

    let token = format!("osintconf{}", Uuid::now_v7().simple());
    let docs: Vec<SearchDocument> = (0..3)
        .map(|i| SearchDocument {
            index: index.to_string(),
            id: format!("{token}-{i}"),
            body: json!({
                "doc_id": format!("{token}-{i}"),
                "title": format!("{token} item {i}"),
                "kind": if i == 0 { "special" } else { "ordinary" },
            }),
        })
        .collect();
    let bulk = store.bulk_index(docs).await?;
    if bulk.errors > 0 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!("conformance 資料寫入失敗：{:?}", bulk.failures),
        });
    }

    let base = |expr: Option<QueryExpr>, filters: Vec<SearchFilter>| StructuredSearch {
        index: index.to_string(),
        expression: expr,
        fields: vec![SearchField::new("title", 1.0)],
        filters,
        size: 10,
        search_after: None,
        sort: vec![SortField {
            field: "doc_id".into(),
            ascending: true,
        }],
        highlight_fields: vec!["title".into()],
        highlight_expression: None,
        normalized: None,
    };

    // 1) 全文條件命中三筆。
    let all = retry_search(
        store,
        base(Some(QueryExpr::Term(token.clone())), Vec::new()),
        3,
    )
    .await?;
    if all.total != 3 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!("預期 3 筆，實際 {}", all.total),
        });
    }

    // 2) term 過濾要真的過濾。
    let filtered = store
        .search(base(
            Some(QueryExpr::Term(token.clone())),
            vec![SearchFilter::Term {
                field: "kind".into(),
                value: "special".into(),
            }],
        ))
        .await?;
    if filtered.total != 1 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!(
                "term 過濾後預期 1 筆，實際 {}——過濾條件被忽略了",
                filtered.total
            ),
        });
    }

    // 2b) terms：命中其中任一值；空陣列必須是 0 筆，不是「不過濾」。
    let terms_two = store
        .search(base(
            None,
            vec![SearchFilter::Terms {
                field: "doc_id".into(),
                values: vec![format!("{token}-0"), format!("{token}-2")],
            }],
        ))
        .await?;
    if terms_two.total != 2 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!("terms 兩個 id 預期 2 筆，實際 {}", terms_two.total),
        });
    }
    let terms_empty = store
        .search(base(
            None,
            vec![SearchFilter::Terms {
                field: "doc_id".into(),
                values: Vec::new(),
            }],
        ))
        .await?;
    if terms_empty.total != 0 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!(
                "terms 空陣列預期 0 筆，實際 {}——空陣列被當成不過濾",
                terms_empty.total
            ),
        });
    }

    // 3) Not 要真的排除。
    let negated = store
        .search(base(
            Some(QueryExpr::And(vec![
                QueryExpr::Term(token.clone()),
                QueryExpr::Not(Box::new(QueryExpr::Term("0".into()))),
            ])),
            Vec::new(),
        ))
        .await?;
    if negated.total != 2 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!(
                "NOT 之後預期 2 筆，實際 {}——排除條件沒有生效",
                negated.total
            ),
        });
    }

    // 3b) normalized 要逐葉子配對。原文樹第二個詞、正規化樹第一個詞都不存在：
    //     逐葉子「任一命中」→ 3 筆；整棵樹 OR、或只用正規化樹 → 0 筆（ADR-017，
    //     2026-11-16 第一版就是只用轉簡樹，繁體單字整題落空）。
    let missing = format!("{token}absent");
    let mut paired = base(
        Some(QueryExpr::And(vec![
            QueryExpr::Term(token.clone()),
            QueryExpr::Term(missing.clone()),
        ])),
        Vec::new(),
    );
    paired.normalized = Some(crate::traits::NormalizedSearch {
        expression: QueryExpr::And(vec![
            QueryExpr::Term(missing),
            QueryExpr::Term(token.clone()),
        ]),
        fields: vec![SearchField::new("title", 1.0)],
        variants: Vec::new(),
    });
    let paired_hits = store.search(paired).await?;
    if paired_hits.total != 3 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!(
                "normalized 逐葉子配對預期 3 筆，實際 {}——後端把兩棵樹整棵分開比對了",
                paired_hits.total
            ),
        });
    }

    // 4) sort 值與 search_after 接續。
    let mut first = base(Some(QueryExpr::Term(token.clone())), Vec::new());
    first.size = 2;
    let page1 = store.search(first.clone()).await?;
    let cursor = page1
        .hits
        .last()
        .map(|hit| hit.sort.clone())
        .filter(|sort| !sort.is_empty())
        .ok_or_else(|| StorageError::Unknown {
            backend: "search",
            message: "hit 沒有帶 sort 值，cursor pagination 無法運作".into(),
        })?;
    let mut second = first;
    second.search_after = Some(cursor);
    let page2 = store.search(second).await?;
    if page2.hits.len() != 1 {
        return Err(StorageError::Unknown {
            backend: "search",
            message: format!("第二頁預期 1 筆，實際 {}", page2.hits.len()),
        });
    }
    let page1_ids: Vec<&str> = page1.hits.iter().map(|h| h.id.as_str()).collect();
    if page1_ids.contains(&page2.hits[0].id.as_str()) {
        return Err(StorageError::Unknown {
            backend: "search",
            message: "search_after 沒有接續，第二頁又回了第一頁的文件".into(),
        });
    }

    for hit in &all.hits {
        store.delete(index, &hit.id).await?;
    }
    Ok(())
}

/// 寫入後可能還沒 refresh，重試幾次再放棄。
async fn retry_search<S: SearchStore>(
    store: &S,
    query: StructuredSearch,
    expected: u64,
) -> Result<crate::traits::SearchHits, StorageError> {
    let mut last = store.search(query.clone()).await?;
    for _ in 0..20 {
        if last.total >= expected {
            return Ok(last);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        last = store.search(query.clone()).await?;
    }
    Ok(last)
}

/// `ProjectionStore` 的契約（V0.2 Phase 0f）。
///
/// **未來的 `storage-neo4j` 也必須通過這一支。** 這裡驗的五件事全部都是
/// 「做錯了不會報錯，只會讓運維看到一個假的數字」的那一類：
///
/// 1. 沒有 checkpoint 時 lag 是 `None` 而不是 `0`——0 會被讀成「沒落後」，
///    一個從來沒跑過的投影在儀表板上就變成健康的。
/// 2. checkpoint 寫完立刻讀得到（OpenSearch 需要明確 refresh）。
///    讀到舊值的話下一批的累加會從舊值開始，計數永遠停在原地。
/// 3. 沒有重建記錄時回 `Idle` 而不是 `Err`。
/// 4. `save_checkpoint` 與 `set_rebuild_status` **不會互相蓋掉**——
///    兩者若存在同一列而用整列覆寫實作，寫 checkpoint 就會清掉上次的重建紀錄。
/// 5. `reset_projection` 之後回到初始狀態，且對不存在的投影也是 `Ok`（冪等）。
///
/// `projection` 必須是**本次測試專屬**的名字：這一列的鍵就是投影名，
/// 寫死的話多個測試會互相覆寫對方的 checkpoint。
pub async fn assert_projection_store_contract<S: ProjectionStore>(
    store: &S,
    projection: &str,
) -> Result<(), StorageError> {
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };

    let health = store.health().await?;
    if !health.healthy {
        return Err(StorageError::Unavailable {
            backend: "projection",
            message: health.message,
        });
    }

    // --- 1. 初始狀態 ------------------------------------------------------
    if store.checkpoint(projection).await?.is_some() {
        return Err(fail(format!(
            "投影 `{projection}` 從沒寫過，checkpoint 卻有值——測試用的投影名撞到了別人"
        )));
    }
    let now = fixture_ts();
    let lag = store.projection_lag(projection, now).await?;
    if lag.lag_seconds.is_some() || lag.checkpoint.is_some() {
        return Err(fail(format!(
            "沒有 checkpoint 時 lag 必須是 None，實際 {:?}。\
             回 0 會被讀成「沒落後」，而實際狀況是這個投影從來沒寫過東西",
            lag.lag_seconds
        )));
    }
    let status = store.rebuild_status(projection).await?;
    if status.state != RebuildState::Idle {
        return Err(fail(format!(
            "沒有重建記錄時 rebuild_status 應為 Idle，實際 {:?}",
            status.state
        )));
    }

    // --- 2. checkpoint round-trip ----------------------------------------
    let source_at = fixture_ts() - chrono::Duration::seconds(300);
    let object_id = Uuid::now_v7();
    let mut checkpoint = ProjectionCheckpoint::empty(projection, now);
    checkpoint.advance(Some(source_at), Some(object_id), 42, now);
    store.save_checkpoint(&checkpoint).await?;

    let got = store
        .checkpoint(projection)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: format!(
                "save_checkpoint 之後立刻 checkpoint() 讀不到 `{projection}`。\
                 OpenSearch 類後端要用 refresh=wait_for 寫入，否則下一批的累加會從舊值開始"
            ),
        })?;
    assert_eq_debug("projection_checkpoint", &checkpoint, &got);

    let lag = store.projection_lag(projection, now).await?;
    if lag.lag_seconds != Some(300) {
        return Err(fail(format!(
            "lag 應為 now - last_source_at = 300 秒，實際 {:?}",
            lag.lag_seconds
        )));
    }

    // --- 3. rebuild 狀態 round-trip --------------------------------------
    let running = RebuildStatus {
        projection: projection.to_string(),
        state: RebuildState::Running,
        started_at: Some(now),
        finished_at: None,
        scanned: 7,
        written: 5,
        failed: 2,
        last_error: Some("conformance 寫入的假錯誤".into()),
        cooccurrence: None,
    };
    store.set_rebuild_status(&running).await?;
    assert_eq_debug(
        "rebuild_status_running",
        &running,
        &store.rebuild_status(projection).await?,
    );

    // --- 4. 兩者不可互相蓋掉 ----------------------------------------------
    // checkpoint 與重建狀態常常被實作成同一列。整列覆寫的話，一次 flush 的
    // checkpoint 寫入就會把「上次 rebuild 何時、寫了幾筆」清掉——而那正是
    // SPEC_V0.2 §27 要顯示的東西。
    let mut advanced = got.clone();
    advanced.advance(
        Some(source_at + chrono::Duration::seconds(60)),
        Some(Uuid::now_v7()),
        8,
        now,
    );
    store.save_checkpoint(&advanced).await?;
    let status = store.rebuild_status(projection).await?;
    if status.state != RebuildState::Running || status.scanned != 7 {
        return Err(fail(format!(
            "寫 checkpoint 之後重建狀態被蓋掉了（state={:?} scanned={}）。\
             兩者必須能各自更新，否則每次 flush 都會清掉上次 rebuild 的紀錄",
            status.state, status.scanned
        )));
    }
    let completed = RebuildStatus {
        state: RebuildState::Completed,
        finished_at: Some(now + chrono::Duration::seconds(30)),
        last_error: None,
        ..running.clone()
    };
    store.set_rebuild_status(&completed).await?;
    let after = store
        .checkpoint(projection)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: "寫重建狀態之後 checkpoint 不見了——兩者必須能各自更新".into(),
        })?;
    assert_eq_debug("projection_checkpoint_after_status", &advanced, &after);

    // --- 5. reset ---------------------------------------------------------
    store.reset_projection(projection).await?;
    if store.checkpoint(projection).await?.is_some() {
        return Err(fail(
            "reset_projection 之後 checkpoint 應回到 None（`--rebuild --drop` 要重新計數)".into(),
        ));
    }
    let status = store.rebuild_status(projection).await?;
    if status.state != RebuildState::Idle || status.written != 0 {
        return Err(fail(format!(
            "reset_projection 之後 rebuild_status 應回到 Idle 零值，實際 {status:?}"
        )));
    }
    // 冪等：清一個不存在的投影不是錯誤。`--drop` 在第一次重建時就會走到這條路。
    store
        .reset_projection(&format!("{projection}-absent"))
        .await?;
    Ok(())
}

/// GraphStore 契約（V0.2 Phase 2 `storage-neo4j`）。
///
/// 用 per-run UUID 當 entity_id／relationship_id，測完 `delete_node` 清掉。
/// **不刪 constraint**——那是全域 schema，重複 `CREATE CONSTRAINT IF NOT EXISTS` 是安全的。
///
/// 覆蓋：
/// - upsert_node 後用 `shortest_path(id, id)` 讀回一致（trait 沒有 get_node）
/// - upsert_edge 後 neighbors 雙向都找得到（邊當無向）
/// - `relationship_types`／`min_confidence`／`time_range`（重疊語意）過濾生效
/// - shortest_path 找得到／找不到（含節點不存在）
/// - `query` 對空 `starts` 回 `ConstraintViolation`
/// - delete_edge 只刪那條邊
/// - delete_node 連帶刪邊
pub async fn assert_graph_store_contract<S: GraphStore>(store: &S) -> Result<(), StorageError> {
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };

    let health = store.health().await?;
    if !health.healthy {
        return Err(StorageError::Unavailable {
            backend: "neo4j",
            message: health.message,
        });
    }

    let a = Uuid::now_v7();
    let b = Uuid::now_v7();
    let c = Uuid::now_v7();
    let missing = Uuid::now_v7();
    let e_ab = Uuid::now_v7();
    let e_bc = Uuid::now_v7();
    let e_ac = Uuid::now_v7();
    let cleanup = [a, b, c];

    let run = async {
        let node = |id: Uuid, ty: &str, name: &str| GraphNode {
            entity_id: id,
            entity_type: ty.into(),
            display_name: name.into(),
            attributes: json!({"k": name}),
        };
        let t0 = fixture_ts();
        let t100 = t0 + chrono::Duration::seconds(100);
        let t200 = t0 + chrono::Duration::seconds(200);
        let t300 = t0 + chrono::Duration::seconds(300);

        store.upsert_node(&node(a, "person", "Alice")).await?;
        store.upsert_node(&node(a, "person", "Alicia")).await?;
        let me = store
            .shortest_path(&a, &a, &GraphTraversalOptions::one_hop())
            .await?
            .ok_or_else(|| fail("upsert_node 之後 shortest_path(自己, 自己) 讀不到節點".into()))?;
        if me.nodes.len() != 1 || !me.edges.is_empty() {
            return Err(fail(format!(
                "shortest_path(a, a) 應為單節點無邊，實際 nodes={} edges={}",
                me.nodes.len(),
                me.edges.len()
            )));
        }
        if me.nodes[0].display_name != "Alicia" || me.nodes[0].entity_type != "person" {
            return Err(fail(format!(
                "upsert_node 覆寫後讀回不符：{:?}",
                me.nodes[0]
            )));
        }
        if me.nodes[0].attributes.get("k").and_then(Value::as_str) != Some("Alicia") {
            return Err(fail(format!(
                "attributes 沒 round-trip，實際 {:?}",
                me.nodes[0].attributes
            )));
        }

        store
            .upsert_node(&node(b, "organization", "ExampleOrg"))
            .await?;
        store.upsert_node(&node(c, "domain", "example.com")).await?;

        let edge = |id: Uuid, src: Uuid, tgt: Uuid, ty: &str, conf: f64, from, to| GraphEdge {
            relationship_id: id,
            source: src,
            target: tgt,
            relationship_type: ty.into(),
            confidence: conf,
            first_seen: from,
            last_seen: to,
            document_count: None,
        };
        store
            .upsert_edge(&edge(e_ab, a, b, "mentions", 0.9, t0, t100))
            .await?;
        store
            .upsert_edge(&edge(e_bc, b, c, "associated_with", 0.4, t100, t200))
            .await?;
        store
            .upsert_edge(&edge(e_ac, a, c, "belongs_to", 0.8, t200, t300))
            .await?;

        let mut n = store
            .neighbors(&a, &GraphTraversalOptions::one_hop())
            .await?;
        n.sort_by_key(|x| x.entity_id);
        let got_set: std::collections::BTreeSet<_> = n.iter().map(|x| x.entity_id).collect();
        let expect: std::collections::BTreeSet<_> = [b, c].into_iter().collect();
        if got_set != expect {
            return Err(fail(format!(
                "一跳 neighbors(a) 應為 {{b,c}}（無向），實際 {got_set:?}"
            )));
        }

        let mut only_mentions = GraphTraversalOptions::one_hop();
        only_mentions.relationship_types = Some(vec!["mentions".into()]);
        let n = store.neighbors(&a, &only_mentions).await?;
        if n.len() != 1 || n[0].entity_id != b {
            return Err(fail(format!(
                "relationship_types=[mentions] 應只回 b，實際 {:?}",
                n.iter().map(|x| x.entity_id).collect::<Vec<_>>()
            )));
        }

        let mut high = GraphTraversalOptions::one_hop();
        high.min_confidence = Some(0.85);
        let n = store.neighbors(&a, &high).await?;
        if n.len() != 1 || n[0].entity_id != b {
            return Err(fail(format!(
                "min_confidence=0.85 應只留 mentions(0.9)，實際 {} 筆",
                n.len()
            )));
        }

        let mut window = GraphTraversalOptions::one_hop();
        window.time_range = Some((
            t0 - chrono::Duration::seconds(10),
            t0 + chrono::Duration::seconds(50),
        ));
        let n = store.neighbors(&a, &window).await?;
        if n.len() != 1 || n[0].entity_id != b {
            return Err(fail(
                "time_range 重疊語意失敗：區間只跟 mentions 的 [t0,t100] 重疊，應只回 b".into(),
            ));
        }

        let path = store
            .shortest_path(&a, &c, &{
                let mut o = GraphTraversalOptions::one_hop();
                o.max_hops = 2;
                o
            })
            .await?
            .ok_or_else(|| fail("a 到 c 應找得到路徑（直連 belongs_to 或經 b）".into()))?;
        if path.nodes.is_empty() || path.nodes[0].entity_id != a {
            return Err(fail(format!(
                "shortest_path 起點應為 a，實際 {:?}",
                path.nodes
            )));
        }
        if path.nodes.last().map(|n| n.entity_id) != Some(c) {
            return Err(fail(format!(
                "shortest_path 終點應為 c，實際 {:?}",
                path.nodes.last()
            )));
        }

        let none = store
            .shortest_path(&a, &missing, &GraphTraversalOptions::one_hop())
            .await?;
        if none.is_some() {
            return Err(fail(
                "終點不存在時 shortest_path 應為 None，不是 Err 也不是 Some".into(),
            ));
        }

        let err = store
            .query(&GraphQuery {
                starts: vec![],
                pattern: GraphPattern::Neighbors,
                options: GraphTraversalOptions::one_hop(),
            })
            .await
            .err()
            .ok_or_else(|| fail("空 starts 的 query 應回 Err".into()))?;
        if !matches!(err, StorageError::ConstraintViolation { .. }) {
            return Err(fail(format!(
                "空 starts 應為 ConstraintViolation，實際 {err}"
            )));
        }

        store.delete_edge(&e_ac).await?;
        let n = store
            .neighbors(&a, &GraphTraversalOptions::one_hop())
            .await?;
        if n.iter().any(|x| x.entity_id == c) {
            return Err(fail(
                "delete_edge(belongs_to) 之後 neighbors(a) 仍看得到 c".into(),
            ));
        }
        if !n.iter().any(|x| x.entity_id == b) {
            return Err(fail("delete_edge 不該把另一條 mentions 一起刪掉".into()));
        }

        store.delete_node(&b).await?;
        let to_b = store
            .shortest_path(&a, &b, &GraphTraversalOptions::one_hop())
            .await?;
        if to_b.is_some() {
            return Err(fail(
                "delete_node 之後不該還找得到路徑（邊必須連帶刪）".into(),
            ));
        }
        let n = store
            .neighbors(&a, &GraphTraversalOptions::one_hop())
            .await?;
        if n.iter().any(|x| x.entity_id == b) {
            return Err(fail("delete_node(b) 之後 neighbors(a) 仍有 b".into()));
        }

        // ⚠️ 實測過（2026-09-13）：`wipe()` 刪的是**整個資料庫**的 `:Entity`，
        // 不是只刪這個測試自己建立的節點。對本機共用 Neo4j 跑這個 conformance
        // 測試，會把 `osint-graph-worker --rebuild` 投影出來的真實資料也一起
        // 清空（親身遇到：跑完這段之後 `MATCH (n:Entity) RETURN count(n)` 從
        // 1482 變成 0）。不是資料遺失——PostgreSQL 才是 canonical truth，重跑
        // `osint-graph-worker --rebuild` 就補回來——但這是會讓人嚇一跳的副作用，
        // 跑 `cargo test -p storage-neo4j` 之前要有心理準備，跑完如果需要圖投影
        // 請記得重新 rebuild。
        //
        // wipe 必須在既有 cleanup 之前測：測完還要讓外層 `delete_node` 清掉殘留。
        // 用新的節點／邊，避免跟上面已經刪掉的 a/b/c 狀態糾纏。
        let w1 = Uuid::now_v7();
        let w2 = Uuid::now_v7();
        let e_w = Uuid::now_v7();
        store.upsert_node(&node(w1, "person", "WipeA")).await?;
        store
            .upsert_node(&node(w2, "organization", "WipeB"))
            .await?;
        store
            .upsert_edge(&edge(e_w, w1, w2, "associated_with", 0.5, t0, t100))
            .await?;
        store.wipe().await?;
        let n = store
            .neighbors(&w1, &GraphTraversalOptions::one_hop())
            .await?;
        if !n.is_empty() {
            return Err(fail(format!(
                "wipe 之後 neighbors(w1) 應為空，實際 {} 筆",
                n.len()
            )));
        }
        let path = store
            .shortest_path(&w1, &w2, &GraphTraversalOptions::one_hop())
            .await?;
        if path.is_some() {
            return Err(fail(
                "wipe 之後 shortest_path 仍找得到路徑。wipe 必須連帶刪邊".into(),
            ));
        }
        let health_after = store.health().await?;
        if !health_after.healthy {
            return Err(fail(format!(
                "wipe 不該把連線弄壞，health={}",
                health_after.message
            )));
        }
        // 連線還能寫才算沒壞。寫完立刻刪，避免外層 cleanup 漏掉這顆。
        store.upsert_node(&node(w1, "person", "AfterWipe")).await?;
        store.delete_node(&w1).await?;

        Ok(())
    };

    let result = run.await;
    for id in cleanup {
        let _ = store.delete_node(&id).await;
    }
    result
}

/// 共現邊讀取端排除契約（ADR-016 D9 M4-1）。
///
/// 建一個只有既有型別邊的小圖，記錄所有讀取路徑的結果；再 `upsert_edge` 幾條
/// `co_occurs_with` 邊——刻意製造**更短的路徑**與**原本不存在的鄰居**——斷言
/// 每一個結果都與插入前**完全相同**。
///
/// `stored_edge` 是 adapter 自己的「不經過濾直接讀那條邊」（不在 `GraphStore`
/// trait 上）。用它確認共現邊真的寫進去了，否則「讀不到」可能只是沒寫入，
/// 這個測試就證明不了排除生效。
///
/// 另外驗證：
/// - 共現邊的 `document_count` round-trip；既有型別讀回是 `None`
/// - `relationship_types` 含 `co_occurs_with`（含大小寫、連字號變體）時，
///   neighbors／relationships／shortest_path／query 都回 `ConstraintViolation`，
///   包括 `max_hops=0`、`from == to` 這些原本會 early return 的情況
pub async fn assert_graph_cooccurrence_excluded<S, P, Fut>(
    store: &S,
    stored_edge: P,
) -> Result<(), StorageError>
where
    S: GraphStore,
    P: Fn(Uuid) -> Fut,
    Fut: std::future::Future<Output = Result<Option<GraphEdge>, StorageError>>,
{
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };

    // a ─mentions─ b ─associated_with─ c ─belongs_to─ d；x 只靠共現邊連上。
    let a = Uuid::now_v7();
    let b = Uuid::now_v7();
    let c = Uuid::now_v7();
    let d = Uuid::now_v7();
    let x = Uuid::now_v7();
    let cleanup = [a, b, c, d, x];

    let run = async {
        let node = |id: Uuid, ty: &str, name: &str| GraphNode {
            entity_id: id,
            entity_type: ty.into(),
            display_name: name.into(),
            attributes: json!({"k": name}),
        };
        let t0 = fixture_ts();
        let t100 = t0 + chrono::Duration::seconds(100);
        let edge = |src: Uuid, tgt: Uuid, ty: &str, dc: Option<u32>| GraphEdge {
            relationship_id: Uuid::now_v7(),
            source: src,
            target: tgt,
            relationship_type: ty.into(),
            confidence: 0.9,
            first_seen: t0,
            last_seen: t100,
            document_count: dc,
        };

        store.upsert_node(&node(a, "person", "CoA")).await?;
        store.upsert_node(&node(b, "organization", "CoB")).await?;
        store.upsert_node(&node(c, "domain", "co.example")).await?;
        store.upsert_node(&node(d, "person", "CoD")).await?;
        store.upsert_node(&node(x, "person", "CoX")).await?;
        let base = [
            edge(a, b, "mentions", None),
            edge(b, c, "associated_with", None),
            edge(c, d, "belongs_to", None),
        ];
        for e in &base {
            store.upsert_edge(e).await?;
        }

        let snapshot = || async {
            let mut out: Vec<(String, String)> = Vec::new();
            let mut option_sets = Vec::new();
            for hops in [1_u32, 2, 3] {
                let mut o = GraphTraversalOptions::one_hop();
                o.max_hops = hops;
                option_sets.push((format!("hops={hops}"), o));
            }
            let mut filtered = GraphTraversalOptions::one_hop();
            filtered.max_hops = 3;
            filtered.relationship_types = Some(vec![
                "mentions".into(),
                "associated_with".into(),
                "belongs_to".into(),
            ]);
            filtered.min_confidence = Some(0.5);
            option_sets.push(("hops=3+filters".into(), filtered));
            let mut typed = GraphTraversalOptions::one_hop();
            typed.max_hops = 3;
            typed.entity_types = Some(vec!["person".into()]);
            option_sets.push(("hops=3+entity_types=person".into(), typed));

            for (label, o) in &option_sets {
                for (sname, start) in [("a", a), ("b", b), ("d", d), ("x", x)] {
                    let n = store.neighbors(&start, o).await?;
                    out.push((format!("neighbors({sname}) {label}"), snapshot_json(&n)));
                    let r = store.relationships(&start, o).await?;
                    out.push((format!("relationships({sname}) {label}"), snapshot_json(&r)));
                }
                for (pname, from, to) in
                    [("a→d", a, d), ("a→c", a, c), ("a→x", a, x), ("b→d", b, d)]
                {
                    let p = store.shortest_path(&from, &to, o).await?;
                    out.push((format!("shortest_path({pname}) {label}"), snapshot_json(&p)));
                }
                for (qname, pattern) in [
                    ("neighbors", GraphPattern::Neighbors),
                    ("relationships", GraphPattern::Relationships),
                    ("shortest_path→d", GraphPattern::ShortestPath { to: d }),
                    ("bounded_walk", GraphPattern::BoundedWalk { end: None }),
                    (
                        "bounded_walk→d,x",
                        GraphPattern::BoundedWalk {
                            end: Some(vec![d, x]),
                        },
                    ),
                ] {
                    let mut paths = store
                        .query(&GraphQuery {
                            starts: vec![a, b],
                            pattern,
                            options: o.clone(),
                        })
                        .await?;
                    // 多條 path 的回傳順序不是契約（Neo4j 的 bounded walk 沒有 ORDER BY），
                    // 用序列化字串排序後比內容。
                    let mut encoded: Vec<String> =
                        paths.drain(..).map(|p| snapshot_json(&p)).collect();
                    encoded.sort();
                    out.push((format!("query({qname}) {label}"), encoded.join("\n")));
                }
            }
            Ok::<_, StorageError>(out)
        };

        let before = snapshot().await?;

        // 健全性：插入前 a→d 最短是 3 跳、x 沒有任何鄰居。共現邊若沒被排除，
        // 下面這些值一定會變，否則這個測試的圖設計就沒意義。
        let mut o3 = GraphTraversalOptions::one_hop();
        o3.max_hops = 3;
        let ad = store
            .shortest_path(&a, &d, &o3)
            .await?
            .ok_or_else(|| fail("插入共現邊前 a→d（3 跳）應找得到路徑".into()))?;
        if ad.edges.len() != 3 {
            return Err(fail(format!(
                "插入共現邊前 a→d 應為 3 跳，實際 {} 跳",
                ad.edges.len()
            )));
        }
        if !store.neighbors(&x, &o3).await?.is_empty() {
            return Err(fail("插入共現邊前 x 應沒有鄰居".into()));
        }

        // 共現邊：a─d、b─d（縮短路徑）、a─x、x─c（新鄰居、新路徑）。
        let co = [
            edge(a, d, CO_OCCURS_WITH, Some(7)),
            edge(b, d, CO_OCCURS_WITH, Some(2)),
            edge(a, x, CO_OCCURS_WITH, Some(1)),
            edge(x, c, CO_OCCURS_WITH, Some(u32::MAX)),
        ];
        for e in &co {
            store.upsert_edge(e).await?;
        }
        for e in &co {
            let got = stored_edge(e.relationship_id).await?.ok_or_else(|| {
                fail(format!(
                    "共現邊 {} upsert 後在儲存層找不到。讀不到必須是排除生效，不能是沒寫入",
                    e.relationship_id
                ))
            })?;
            if got.relationship_type != CO_OCCURS_WITH || got.document_count != e.document_count {
                return Err(fail(format!(
                    "共現邊讀回不符：relationship_type={} document_count={:?}，預期 {} {:?}",
                    got.relationship_type, got.document_count, CO_OCCURS_WITH, e.document_count
                )));
            }
        }
        let plain = stored_edge(base[0].relationship_id)
            .await?
            .ok_or_else(|| fail("既有 mentions 邊在儲存層找不到".into()))?;
        if plain.document_count.is_some() {
            return Err(fail(format!(
                "既有型別的邊讀回 document_count 應為 None，實際 {:?}",
                plain.document_count
            )));
        }

        let after = snapshot().await?;
        if before.len() != after.len() {
            return Err(fail(format!(
                "快照筆數不同：插入前 {} 插入後 {}",
                before.len(),
                after.len()
            )));
        }
        for ((label, was), (_, now)) in before.iter().zip(after.iter()) {
            if was != now {
                return Err(fail(format!(
                    "插入共現邊後 `{label}` 的結果變了（共現邊沒被排除）。\n插入前：{was}\n插入後：{now}"
                )));
            }
        }

        // relationship_types 指名共現邊 → ConstraintViolation，不靜默忽略。
        let expect_cv = |what: &str, r: Result<(), StorageError>| match r {
            Err(StorageError::ConstraintViolation { message })
                if message.contains(CO_OCCURS_WITH) =>
            {
                Ok(())
            }
            Err(other) => Err(fail(format!(
                "{what}：relationship_types 含共現邊應回 ConstraintViolation，實際 {other}"
            ))),
            Ok(()) => Err(fail(format!(
                "{what}：relationship_types 含共現邊應回錯誤，實際成功（靜默忽略）"
            ))),
        };
        for (variant, hops) in [
            ("co_occurs_with", 1_u32),
            ("CO_OCCURS_WITH", 2),
            ("co-occurs-with", 1),
            ("co_occurs_with", 0),
        ] {
            let mut o = GraphTraversalOptions::one_hop();
            o.max_hops = hops;
            o.relationship_types = Some(vec!["mentions".into(), variant.into()]);
            let tag = format!("[{variant}, hops={hops}]");
            expect_cv(
                &format!("neighbors {tag}"),
                store.neighbors(&a, &o).await.map(drop),
            )?;
            expect_cv(
                &format!("relationships {tag}"),
                store.relationships(&a, &o).await.map(drop),
            )?;
            expect_cv(
                &format!("shortest_path {tag}"),
                store.shortest_path(&a, &d, &o).await.map(drop),
            )?;
            expect_cv(
                &format!("shortest_path(自己, 自己) {tag}"),
                store.shortest_path(&a, &a, &o).await.map(drop),
            )?;
            for pattern in [
                GraphPattern::Neighbors,
                GraphPattern::Relationships,
                GraphPattern::ShortestPath { to: d },
                GraphPattern::BoundedWalk { end: None },
            ] {
                expect_cv(
                    &format!("query({pattern:?}) {tag}"),
                    store
                        .query(&GraphQuery {
                            starts: vec![a],
                            pattern,
                            options: o.clone(),
                        })
                        .await
                        .map(drop),
                )?;
            }
        }

        // delete_edge 對共現邊有效，且對已不存在的邊冪等（graph-worker 歸零刪邊靠它，M4-3）。
        for e in &co {
            store.delete_edge(&e.relationship_id).await?;
            if stored_edge(e.relationship_id).await?.is_some() {
                return Err(fail(format!(
                    "共現邊 {} delete_edge 後仍在儲存層",
                    e.relationship_id
                )));
            }
            store
                .delete_edge(&e.relationship_id)
                .await
                .map_err(|err| fail(format!("刪除已不存在的共現邊應成功（冪等），實際 {err}")))?;
        }

        Ok(())
    };

    let result = run.await;
    for id in cleanup {
        let _ = store.delete_node(&id).await;
    }
    result
}

/// 快照用：把讀取結果編成穩定字串（struct 欄位順序固定），比對插入前後是否相同。
fn snapshot_json<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_else(|err| format!("<序列化失敗：{err}>"))
}

/// KeyValueStore：get/set/del/expire。
pub async fn assert_kv_round_trip<S: KeyValueStore>(store: &S) -> Result<(), StorageError> {
    let health = store.health().await?;
    if !health.healthy {
        return Err(StorageError::Unavailable {
            backend: "redis",
            message: health.message,
        });
    }
    let key = format!("osint-core:conformance:{}", Uuid::now_v7());
    store.set(&key, b"hello").await?;
    let got = store
        .get(&key)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: format!("剛 SET 的 key `{key}` 讀不到"),
        })?;
    if got != b"hello" {
        return Err(StorageError::Unknown {
            backend: "redis",
            message: format!("GET 內容不符：{got:?}"),
        });
    }
    if !store.del(&key).await? {
        return Err(StorageError::Unknown {
            backend: "redis",
            message: "DEL 既有 key 應回 true".into(),
        });
    }
    if store.get(&key).await?.is_some() {
        return Err(StorageError::Unknown {
            backend: "redis",
            message: "DEL 之後不該還讀得到".into(),
        });
    }

    let ttl_key = format!("osint-core:conformance:ttl:{}", Uuid::now_v7());
    store
        .set_ex(&ttl_key, b"temp", Duration::from_secs(2))
        .await?;
    if store.get(&ttl_key).await?.as_deref() != Some(&b"temp"[..]) {
        return Err(StorageError::Unknown {
            backend: "redis",
            message: "set_ex 後立刻讀不到值".into(),
        });
    }
    // 把 TTL 縮短，再等它過期。
    if !store.expire(&ttl_key, Duration::from_millis(200)).await? {
        return Err(StorageError::Unknown {
            backend: "redis",
            message: "對既有 key 設 expire 應回 true".into(),
        });
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    if store.get(&ttl_key).await?.is_some() {
        return Err(StorageError::Unknown {
            backend: "redis",
            message: "expire 後仍讀得到值".into(),
        });
    }
    Ok(())
}

/// ObjectStore：put/get/delete/exists。呼叫前必須已通過 endpoint 埠號檢查。
pub async fn assert_object_round_trip<S: ObjectStore>(
    store: &S,
    key_prefix: &str,
) -> Result<(), StorageError> {
    let health = store.health().await?;
    if !health.healthy {
        return Err(StorageError::Unavailable {
            backend: "s3",
            message: health.message,
        });
    }
    let key = format!("{key_prefix}/{}", Uuid::now_v7());
    store
        .put(&key, b"raw-evidence-bytes", Some("text/plain"))
        .await?;
    if !store.exists(&key).await? {
        return Err(StorageError::Unknown {
            backend: "s3",
            message: format!("put 之後 exists(`{key}`) 應為 true"),
        });
    }
    let got = store
        .get(&key)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: format!("put 之後 get(`{key}`) 是 None"),
        })?;
    if got != b"raw-evidence-bytes" {
        return Err(StorageError::Unknown {
            backend: "s3",
            message: format!("get 內容不符：{} bytes", got.len()),
        });
    }
    if !store.delete(&key).await? {
        return Err(StorageError::Unknown {
            backend: "s3",
            message: "delete 既有物件應回 true".into(),
        });
    }
    if store.exists(&key).await? {
        return Err(StorageError::Unknown {
            backend: "s3",
            message: "delete 之後 exists 應為 false".into(),
        });
    }
    if store.get(&key).await?.is_some() {
        return Err(StorageError::Unknown {
            backend: "s3",
            message: "delete 之後 get 應為 None".into(),
        });
    }
    Ok(())
}

/// SQLite 路徑不可由任意使用者輸入直接組出。
pub fn assert_sqlite_path_safe(path: &Path) -> Result<(), StorageError> {
    if path.as_os_str().is_empty() {
        return Err(StorageError::Configuration {
            message: "SQLite 路徑是空的。請在設定裡指定 storage.sqlite_local.path".into(),
        });
    }
    let raw = path.to_string_lossy();
    if raw.contains('\0') {
        return Err(StorageError::Configuration {
            message: "SQLite 路徑含 NUL，已拒絕".into(),
        });
    }
    Ok(())
}

/// 共現邊 sweep 與圖計數契約（ADR-016 D9 M4-4）。`CooccurrenceEdgeStore` + `GraphProjectionCounts`。
///
/// **會 `wipe()` 整張圖**（計數要從已知的 0 開始）——只能對測試用／空的圖後端跑。
///
/// 驗證：
/// - 計數：`:Entity`、非共現邊、共現邊三項分開數
/// - `upsert_cooccurrence_edge` 拒絕非共現型別；覆寫 `document_count`
/// - sweep 只刪「epoch ≠ 本次 且 寫入時間 < 門檻」的共現邊：本次 epoch 的保留、門檻之後寫入的
///   （含 epoch = null 的事件路徑寫入）保留、非共現邊不動
/// - 分批：`limit` 小於過時邊數時一次只刪 `limit` 條，迴圈到 < limit 為止
pub async fn assert_cooccurrence_sweep_and_counts<S>(store: &S) -> Result<(), StorageError>
where
    S: GraphStore
        + crate::graph_projection::CooccurrenceEdgeStore
        + crate::graph_projection::GraphProjectionCounts,
{
    use crate::graph_projection::GraphProjectionCountsSnapshot;
    let fail = |message: String| StorageError::Unknown {
        backend: "conformance",
        message,
    };
    store.wipe().await?;
    let zero = store.graph_projection_counts().await?;
    if zero != GraphProjectionCountsSnapshot::default() {
        return Err(fail(format!("wipe 後計數應全為 0，實際 {zero:?}")));
    }

    let ids: Vec<Uuid> = (0..12).map(|_| Uuid::now_v7()).collect();
    for (i, id) in ids.iter().enumerate() {
        store
            .upsert_node(&GraphNode {
                entity_id: *id,
                entity_type: "organization".into(),
                display_name: format!("sweep-{i}"),
                attributes: json!({}),
            })
            .await?;
    }
    let t0 = fixture_ts();
    let edge = |s: usize, t: usize, ty: &str, dc: Option<u32>| GraphEdge {
        relationship_id: Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("{}|{}|{ty}", ids[s], ids[t]).as_bytes(),
        ),
        source: ids[s],
        target: ids[t],
        relationship_type: ty.into(),
        confidence: 0.0,
        first_seen: t0,
        last_seen: t0,
        document_count: dc,
    };

    // 非共現邊 1 條（sweep 不能動它）。
    let plain = edge(0, 1, "associated_with", None);
    store.upsert_edge(&plain).await?;
    // 非共現型別給 upsert_cooccurrence_edge → ConstraintViolation。
    match store.upsert_cooccurrence_edge(&plain, None).await {
        Err(StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(fail(format!(
                "upsert_cooccurrence_edge 收非共現型別應回 ConstraintViolation，實際 {other:?}"
            )));
        }
    }

    let old_epoch = Uuid::now_v7();
    let epoch = Uuid::now_v7();
    // 舊 epoch 5 條 + 事件路徑（null）1 條：都在門檻之前寫 → 過時。
    let stale: Vec<GraphEdge> = (1..6)
        .map(|i| edge(i, i + 6, CO_OCCURS_WITH, Some(1)))
        .collect();
    for e in &stale {
        store.upsert_cooccurrence_edge(e, Some(old_epoch)).await?;
    }
    let stale_event = edge(0, 6, CO_OCCURS_WITH, Some(1));
    store.upsert_cooccurrence_edge(&stale_event, None).await?;
    // 本次 epoch 改寫其中一條（document_count 也要被覆寫）。
    let rewritten = GraphEdge {
        document_count: Some(9),
        ..stale[0].clone()
    };

    // Neo4j timestamp() 是毫秒；隔開，確保門檻嚴格大於前面的寫入時間。
    tokio::time::sleep(Duration::from_millis(20)).await;
    let threshold = store.projection_clock_ms().await?;
    tokio::time::sleep(Duration::from_millis(20)).await;

    store
        .upsert_cooccurrence_edge(&rewritten, Some(epoch))
        .await?;
    // 門檻之後的事件路徑寫入（epoch = null）：rebuild 期間另一個行程寫的，不能刪。
    let fresh_event = edge(10, 11, CO_OCCURS_WITH, Some(2));
    store.upsert_cooccurrence_edge(&fresh_event, None).await?;

    let before = store.graph_projection_counts().await?;
    let expect_before = GraphProjectionCountsSnapshot {
        entity_nodes: 12,
        relationship_edges: 1,
        cooccurrence_edges: 7,
    };
    if before != expect_before {
        return Err(fail(format!(
            "sweep 前計數應為 {expect_before:?}，實際 {before:?}"
        )));
    }

    // 過時：stale[1..5]（4 條）+ stale_event（1 條）= 5。批次 2 → 2、2、1。
    let mut batches = Vec::new();
    loop {
        let n = store
            .sweep_stale_cooccurrence_edges(epoch, threshold, 2)
            .await?;
        batches.push(n);
        if n < 2 {
            break;
        }
        if batches.len() > 10 {
            return Err(fail(format!("sweep 迴圈沒有收斂：{batches:?}")));
        }
    }
    if batches != vec![2, 2, 1] {
        return Err(fail(format!(
            "sweep 批次應為 [2, 2, 1]（limit 必須生效），實際 {batches:?}"
        )));
    }
    let again = store
        .sweep_stale_cooccurrence_edges(epoch, threshold, 2)
        .await?;
    if again != 0 {
        return Err(fail(format!("已 sweep 完再跑一次應刪 0 條，實際 {again}")));
    }

    let after = store.graph_projection_counts().await?;
    let expect_after = GraphProjectionCountsSnapshot {
        entity_nodes: 12,
        relationship_edges: 1,
        cooccurrence_edges: 2,
    };
    if after != expect_after {
        return Err(fail(format!(
            "sweep 後計數應為 {expect_after:?}（本次 epoch 1 條 + 門檻後事件寫入 1 條），實際 {after:?}"
        )));
    }
    // 留下的是哪兩條：透過讀取端看不到共現邊，用 delete 前後計數驗——刪 rewritten 應剩 1。
    store.delete_edge(&rewritten.relationship_id).await?;
    let one = store.graph_projection_counts().await?.cooccurrence_edges;
    store.delete_edge(&fresh_event.relationship_id).await?;
    let none = store.graph_projection_counts().await?.cooccurrence_edges;
    if (one, none) != (1, 0) {
        return Err(fail(format!(
            "留下的應恰好是本次 epoch 那條與門檻後事件那條：依序刪掉後計數應為 (1, 0)，實際 ({one}, {none})"
        )));
    }

    store.wipe().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// ReferenceListStore（ADR-018 M-b）
// ---------------------------------------------------------------------------

/// 參考名單契約。每次呼叫用獨一無二的名單名稱，可在共用 DB 上重複跑（但建議一次性 DB）。
///
/// 驗：匯入→查得到（繁簡、全形、空白同 key）；同 sha256 再匯 → `Unchanged`、筆數不變；
/// 新版本 → 舊版查不到、新版查得到、舊版資料仍在（可追溯）；匯入中途失敗（同版本 `external_id`
/// 重複違反 UNIQUE）→ 整個回滾、舊 active 不變、沒有殘留版本；版本標籤重複 → `Conflict`；
/// `activate_version` 切回舊版；alias 截斷計數；entity_type 過濾；空 key 回空；同一 list 最多一個 active。
pub async fn assert_reference_list_store<S>(store: &S) -> Result<(), StorageError>
where
    S: crate::reference_list::ReferenceListStore,
{
    use crate::reference_list::{
        ImportOutcome, REFERENCE_ALIASES_PER_ENTRY_MAX, ReferenceAliasInput, ReferenceEntryInput,
        ReferenceListMeta, ReferenceVersionMeta, reference_lookup_key,
    };

    fn fail(message: impl Into<String>) -> StorageError {
        StorageError::Unknown {
            backend: "conformance",
            message: message.into(),
        }
    }
    fn entry(id: &str, t: EntityType, aliases: &[(&str, Option<&str>)]) -> ReferenceEntryInput {
        ReferenceEntryInput {
            external_id: id.into(),
            entity_type: t,
            canonical_name: aliases.first().map_or("x", |a| a.0).into(),
            aliases: aliases
                .iter()
                .map(|(a, l)| ReferenceAliasInput::new(a, *l))
                .collect(),
        }
    }
    let tag = Uuid::now_v7().simple().to_string();
    let name = format!("conf-{}", &tag[tag.len() - 20..]);
    let list = ReferenceListMeta {
        name: name.clone(),
        source_url: "https://example.invalid/list".into(),
        license: "conformance".into(),
        attribution: "© conformance".into(),
    };
    let sha = |c: char| c.to_string().repeat(64);
    let ver = |label: &str, c: char| ReferenceVersionMeta {
        version: label.into(),
        fetched_at: Utc::now(),
        source_sha256: sha(c),
        imported_by: "conformance".into(),
    };
    // 唯一 key：避免共用 DB 上與其他名單撞 key 讓查詢筆數不準。
    let mss = format!("國家安全部{tag}");
    let apt = format!("APT{tag}");
    let many: Vec<String> = (0..REFERENCE_ALIASES_PER_ENTRY_MAX + 3)
        .map(|i| format!("alias{i}-{tag}"))
        .collect();
    let many_refs: Vec<(&str, Option<&str>)> = many.iter().map(|a| (a.as_str(), None)).collect();
    let v1_entries = vec![
        entry(
            "Q1",
            EntityType::Organization,
            &[(&mss, Some("zh-tw")), ("MSS", Some("en"))],
        ),
        entry(
            "G0001",
            EntityType::ThreatActor,
            &[(&apt, Some("en")), (&format!("APT {tag}"), Some("en"))],
        ),
        entry("G0002", EntityType::ThreatActor, &many_refs),
    ];

    // 1. 第一次匯入。
    let r1 = store
        .import_version(&list, &ver("v1", 'a'), &v1_entries)
        .await?;
    if r1.outcome != ImportOutcome::Imported || !r1.active || r1.previous_active_version.is_some() {
        return Err(fail(format!("第一次匯入結果不對：{r1:?}")));
    }
    if r1.entry_count != 3 {
        return Err(fail(format!("entry_count 應為 3，得到 {}", r1.entry_count)));
    }
    // Q1: 2、G0001: 1（APT{tag} 與 APT {tag} 同 key 合併）、G0002: 截到上限。
    let expected_aliases = 2 + 1 + REFERENCE_ALIASES_PER_ENTRY_MAX as u64;
    if r1.alias_count != expected_aliases || r1.aliases_truncated != 3 || r1.aliases_merged != 1 {
        return Err(fail(format!(
            "alias 計數不對（預期 {expected_aliases}／截斷 3／合併 1）：{r1:?}"
        )));
    }

    // 2. 繁簡、全形、空白同 key 查得到。
    let simplified = reference_lookup_key(&format!("国家 安全部{tag}"));
    let hits = store
        .find_entries_by_normalized_key(&simplified, None, 10)
        .await?;
    if hits.len() != 1 || hits[0].entry.external_id != "Q1" || hits[0].list.name != name {
        return Err(fail(format!("繁簡同 key 查不到或筆數不對：{hits:?}")));
    }
    if hits[0].aliases.len() != 2 || !hits[0].version.active || hits[0].version.version != "v1" {
        return Err(fail(format!("命中的別名／版本不對：{:?}", hits[0])));
    }
    if hits[0].list.attribution != "© conformance" {
        return Err(fail("命中沒有帶回顯名聲明"));
    }
    let fullwidth = reference_lookup_key(&format!("ＡＰＴ　{tag}"));
    let hits = store
        .find_entries_by_normalized_key(&fullwidth, Some(EntityType::ThreatActor), 10)
        .await?;
    if hits.len() != 1 || hits[0].entry.external_id != "G0001" {
        return Err(fail(format!("全形＋空白同 key 查不到：{hits:?}")));
    }
    let wrong_type = store
        .find_entries_by_normalized_key(&fullwidth, Some(EntityType::Organization), 10)
        .await?;
    if !wrong_type.is_empty() {
        return Err(fail("entity_type 過濾沒有作用"));
    }
    if !store
        .find_entries_by_normalized_key("", None, 10)
        .await?
        .is_empty()
    {
        return Err(fail("空 key 應回空"));
    }
    let g2 = store
        .find_entries_by_normalized_key(&reference_lookup_key(&many[0]), None, 10)
        .await?;
    let g2_aliases = store.get_entry_aliases(g2[0].entry.id, 1000).await?;
    if g2_aliases.len() != REFERENCE_ALIASES_PER_ENTRY_MAX {
        return Err(fail(format!(
            "get_entry_aliases 應回 {REFERENCE_ALIASES_PER_ENTRY_MAX}，得到 {}",
            g2_aliases.len()
        )));
    }
    let truncated_key = reference_lookup_key(&many[REFERENCE_ALIASES_PER_ENTRY_MAX + 2]);
    if !store
        .find_entries_by_normalized_key(&truncated_key, None, 10)
        .await?
        .is_empty()
    {
        return Err(fail("被截斷的別名不應查得到"));
    }

    // 3. 同 sha256 再匯 → Unchanged、筆數不變、版本數不變。
    let r_same = store
        .import_version(&list, &ver("v1-again", 'a'), &v1_entries)
        .await?;
    if r_same.outcome != ImportOutcome::Unchanged
        || r_same.version_id != r1.version_id
        || r_same.entry_count != r1.entry_count
        || r_same.alias_count != r1.alias_count
    {
        return Err(fail(format!(
            "同 sha256 應回 Unchanged 與既有計數：{r_same:?}"
        )));
    }
    let versions = store.list_reference_versions(&name, 100).await?;
    if versions.len() != 1 {
        return Err(fail(format!(
            "Unchanged 不應建新版本，現有 {}",
            versions.len()
        )));
    }

    // 4. 匯入中途失敗（同版本 external_id 重複 → UNIQUE）→ 整個回滾。
    let broken = vec![
        entry(
            "Q9",
            EntityType::Organization,
            &[(&format!("broken{tag}"), None)],
        ),
        entry(
            "Q9",
            EntityType::Organization,
            &[(&format!("broken2{tag}"), None)],
        ),
    ];
    match store
        .import_version(&list, &ver("broken", 'b'), &broken)
        .await
    {
        Err(StorageError::Conflict { .. } | StorageError::ConstraintViolation { .. }) => {}
        other => {
            return Err(fail(format!(
                "external_id 重複應回 Conflict，得到 {other:?}"
            )));
        }
    }
    let versions = store.list_reference_versions(&name, 100).await?;
    if versions.len() != 1 || !versions[0].active || versions[0].version != "v1" {
        return Err(fail(format!("失敗的匯入沒有完全回滾：{versions:?}")));
    }
    if !store
        .find_entries_by_normalized_key(&reference_lookup_key(&format!("broken{tag}")), None, 10)
        .await?
        .is_empty()
    {
        return Err(fail("失敗的匯入留下了查得到的 entry"));
    }
    if store
        .find_entries_by_normalized_key(&simplified, None, 10)
        .await?
        .len()
        != 1
    {
        return Err(fail("失敗的匯入之後舊 active 版本查不到了"));
    }

    // 5. 版本標籤重複（換檔案卻沿用 v1）→ Conflict，舊 active 不變。
    match store
        .import_version(&list, &ver("v1", 'c'), &v1_entries)
        .await
    {
        Err(StorageError::Conflict { .. }) => {}
        other => return Err(fail(format!("版本標籤重複應回 Conflict，得到 {other:?}"))),
    }

    // 6. 新版本：舊版查不到、新版查得到、舊版資料仍在。
    let v2_entries = vec![entry(
        "Q1",
        EntityType::Organization,
        &[(&format!("外交部{tag}"), Some("zh-tw"))],
    )];
    let r2 = store
        .import_version(&list, &ver("v2", 'd'), &v2_entries)
        .await?;
    if r2.outcome != ImportOutcome::Imported || r2.previous_active_version.as_deref() != Some("v1")
    {
        return Err(fail(format!("第二版匯入結果不對：{r2:?}")));
    }
    if !store
        .find_entries_by_normalized_key(&simplified, None, 10)
        .await?
        .is_empty()
    {
        return Err(fail("新版 active 後舊版仍查得到"));
    }
    let v2_hits = store
        .find_entries_by_normalized_key(&reference_lookup_key(&format!("外交部{tag}")), None, 10)
        .await?;
    if v2_hits.len() != 1 || v2_hits[0].version.version != "v2" {
        return Err(fail(format!("新版查不到：{v2_hits:?}")));
    }
    let versions = store.list_reference_versions(&name, 100).await?;
    let active: Vec<_> = versions.iter().filter(|v| v.active).collect();
    if versions.len() != 2 || active.len() != 1 || active[0].version != "v2" {
        return Err(fail(format!(
            "應有 2 版、恰 1 個 active（v2）：{versions:?}"
        )));
    }
    let old = versions
        .iter()
        .find(|v| v.version == "v1")
        .ok_or_else(|| fail("舊版 v1 不見了"))?;
    if old.entry_count != 3 || old.alias_count != expected_aliases {
        return Err(fail(format!("舊版計數被改了：{old:?}")));
    }
    // 舊版資料仍在：entry 的別名還讀得到。
    if store
        .get_entry_aliases(g2[0].entry.id, 10)
        .await?
        .is_empty()
    {
        return Err(fail("舊版 entry 的別名被刪了（應可追溯）"));
    }

    // 7. 回退：切回 v1。
    let act = store.activate_version(&name, "v1").await?;
    if act.previous_active_version.as_deref() != Some("v2") || !act.activated.active {
        return Err(fail(format!("activate_version 結果不對：{act:?}")));
    }
    if store
        .find_entries_by_normalized_key(&simplified, None, 10)
        .await?
        .len()
        != 1
        || !store
            .find_entries_by_normalized_key(
                &reference_lookup_key(&format!("外交部{tag}")),
                None,
                10,
            )
            .await?
            .is_empty()
    {
        return Err(fail("切回 v1 後查詢結果不對"));
    }
    let again = store.activate_version(&name, "v1").await?;
    if again.previous_active_version.is_some() {
        return Err(fail("對已 active 的版本 activate 應是 no-op"));
    }
    match store.activate_version(&name, "nope").await {
        Err(StorageError::NotFound { .. }) => {}
        other => return Err(fail(format!("不存在的版本應回 NotFound，得到 {other:?}"))),
    }

    // 8. list_reference_lists 帶 active 版本、版本數、顯名。
    let lists = store.list_reference_lists().await?;
    let info = lists
        .iter()
        .find(|i| i.list.name == name)
        .ok_or_else(|| fail("list_reference_lists 找不到這份名單"))?;
    if info.version_count != 2
        || info.active_version.as_ref().map(|v| v.version.as_str()) != Some("v1")
        || info.list.attribution != "© conformance"
    {
        return Err(fail(format!("list_reference_lists 內容不對：{info:?}")));
    }

    // 9. 輸入檢查：不合法 sha256 回 Configuration、不寫入。
    match store
        .import_version(
            &list,
            &ReferenceVersionMeta {
                source_sha256: "XYZ".into(),
                ..ver("bad", 'e')
            },
            &v2_entries,
        )
        .await
    {
        Err(StorageError::Configuration { .. }) => {}
        other => {
            return Err(fail(format!(
                "不合法 sha256 應回 Configuration，得到 {other:?}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// `OSINT_STRICT_PORT_ISOLATION` 是行程環境變數；測試必須序列化，否則會互相覆蓋。
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn with_strict_isolation<T>(f: impl FnOnce() -> T) -> T {
        let _guard = ENV_LOCK.lock().unwrap();
        unsafe { env::set_var("OSINT_STRICT_PORT_ISOLATION", "1") };
        let result = f();
        unsafe { env::remove_var("OSINT_STRICT_PORT_ISOLATION") };
        result
    }

    #[test]
    fn rejects_opensearch_canonical_port_when_strict() {
        with_strict_isolation(|| {
            let err = verify_not_opencti_search("http://127.0.0.1:9200").unwrap_err();
            assert!(format!("{err}").contains("19200"));
        });
    }

    #[test]
    fn accepts_opensearch_canonical_port_by_default() {
        // 沒開 OSINT_STRICT_PORT_ISOLATION 時（CI、其他沒有 OpenCTI 衝突的機器），
        // 9200 就是普通的 OpenSearch 埠，不該被拒絕——真正的身分驗證交給
        // assert_opensearch_identity，這裡只驗證 URL 格式。
        let _guard = ENV_LOCK.lock().unwrap();
        unsafe { env::remove_var("OSINT_STRICT_PORT_ISOLATION") };
        verify_not_opencti_search("http://127.0.0.1:9200").unwrap();
    }

    #[test]
    fn accepts_opensearch_dev_port() {
        verify_not_opencti_search("http://127.0.0.1:19200").unwrap();
    }

    #[test]
    fn does_not_block_s3_ports_even_when_strict() {
        // SeaweedFS 8333 目前無衝突可擋；9000 也不再擋（我們已不使用該埠）。
        with_strict_isolation(|| {
            verify_not_opencti_s3("http://127.0.0.1:8333").unwrap();
            verify_not_opencti_s3("http://127.0.0.1:9000").unwrap();
        });
    }

    #[test]
    fn accepts_s3_canonical_port_by_default() {
        let _guard = ENV_LOCK.lock().unwrap();
        unsafe { env::remove_var("OSINT_STRICT_PORT_ISOLATION") };
        verify_not_opencti_s3("http://127.0.0.1:8333").unwrap();
        verify_not_opencti_s3("http://127.0.0.1:9000").unwrap();
    }

    #[test]
    fn elasticsearch_identity_is_rejected() {
        let json = json!({
            "tagline": "You Know, for Search",
            "version": {"number": "8.19.16"}
        });
        assert!(assert_opensearch_identity(&json).is_err());
    }

    #[test]
    fn opensearch_identity_is_accepted() {
        let json = json!({
            "tagline": "The OpenSearch Project: https://opensearch.org/",
            "version": {"distribution": "opensearch", "number": "2.19.6"}
        });
        assert_opensearch_identity(&json).unwrap();
    }

    #[tokio::test]
    async fn mock_graph_store_satisfies_contract() {
        let g = crate::mock::MockGraphStore::new();
        assert_graph_store_contract(&g).await.unwrap();
    }

    #[tokio::test]
    async fn mock_graph_store_excludes_cooccurrence_edges() {
        let g = crate::mock::MockGraphStore::new();
        assert_graph_cooccurrence_excluded(&g, |rid| std::future::ready(Ok(g.stored_edge(&rid))))
            .await
            .unwrap();
    }

    /// ADR-018 M-b：mock 與兩個 adapter 跑同一套名單契約。
    #[tokio::test]
    async fn mock_reference_list_store_conformance() {
        let store = crate::mock::MockReferenceListStore::new();
        assert_reference_list_store(&store).await.unwrap();
    }
}
