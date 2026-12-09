//! [`ResolverService`]：對一個 Entity 跑目前已實作的 resolution method。

use chrono::Utc;
use core_model::{
    Entity, EntityId, EntityType, RESOLUTION_METHODS, ResolutionCandidate, ResolutionStatus,
};
use core_observability::MetricsRegistry;
use serde_json::json;
use storage_core::{EmbeddingProvider, RelationalStore};
use tracing::warn;
use uuid::Uuid;

use crate::error::ResolverError;
use crate::identifier_methods::{check_account_handle, check_alias, check_domain};
use crate::persist::persist_candidate;
use crate::reference_list::check_reference_list;
use crate::reference_list_wiring::{
    METRIC_REFERENCE_LIST_ERRORS, ReferenceListWiring, record_stats, register_metrics,
};
use crate::semantic::check_semantic_similarity;

/// SPEC §10 的既有型別加上 STIX 對應的 ThreatActor／Malware／Indicator，
/// 以及 V0.3 Acceptance A 補上的 Product。
/// 新增變體時下面的 match 會編譯失敗，強迫 resolver 決定要不要把新型別
/// 納入 `normalized_name` 掃描。
pub const ALL_ENTITY_TYPES: [EntityType; 17] = [
    EntityType::Person,
    EntityType::Organization,
    EntityType::Account,
    EntityType::Domain,
    EntityType::Hostname,
    EntityType::Ip,
    EntityType::Url,
    EntityType::Email,
    EntityType::Vulnerability,
    EntityType::Software,
    EntityType::Product,
    EntityType::Repository,
    EntityType::Hash,
    EntityType::Location,
    EntityType::ThreatActor,
    EntityType::Malware,
    EntityType::Indicator,
];

/// 新增 [`EntityType`] 變體時這個 match 會編譯失敗，強迫更新 [`ALL_ENTITY_TYPES`]。
const fn assert_entity_type_known(t: EntityType) {
    match t {
        EntityType::Person
        | EntityType::Organization
        | EntityType::Account
        | EntityType::Domain
        | EntityType::Hostname
        | EntityType::Ip
        | EntityType::Url
        | EntityType::Email
        | EntityType::Vulnerability
        | EntityType::Software
        | EntityType::Product
        | EntityType::Repository
        | EntityType::Hash
        | EntityType::Location
        | EntityType::ThreatActor
        | EntityType::Malware
        | EntityType::Indicator => {}
    }
}

/// 跨 type、相同 `normalized_name` 的分數。
///
/// 同 type 同名在 UUID v5 自然鍵下去重後已經是同一個 Entity，走不到這裡。
/// 跨 type 同名（Person「acme」vs Organization「acme」）只是弱訊號，
/// 0.40 夠進 Review，遠不到自動合併。
pub const NORMALIZED_NAME_CROSS_TYPE_SCORE: f64 = 0.40;

/// `check_semantic_similarity` 的 cosine 門檻。
///
/// 先給合理預設，之後應該可設定，不是最終定案。
pub const SEMANTIC_SIMILARITY_THRESHOLD: f64 = 0.85;

/// `check_graph_context` 的 Jaccard 門檻。
///
/// 先給合理預設，之後應該可設定，不是最終定案。
pub const GRAPH_CONTEXT_THRESHOLD: f64 = 0.5;

const METHOD_NORMALIZED_NAME: &str = RESOLUTION_METHODS[1];

/// 對 Entity 跑**只需要 Postgres** 的 resolution method、把新候選寫進 store。
///
/// `graph_context` 不在這裡：它依賴 Neo4j，獨立成 [`crate::GraphContextResolver`]，
/// 避免圖後端斷線拖累另外幾個方法。`semantic_similarity` 目前仍由
/// [`Self::resolve_entity`] 聚合，另有獨立入口 [`Self::resolve_semantic_similarity`]
/// 預留給 Phase 3——接上 ml-commons 時若也需要解耦合，可再比照
/// `GraphContextResolver` 抽一次。
pub struct ResolverService<S: RelationalStore, E: EmbeddingProvider> {
    store: S,
    embedder: E,
    /// 名單方法（ADR-018 M-c）。`None` = 沒注入或設定停用，`resolve_entity` 不查名單。
    /// 刻意不做成泛型參數：名單 store 是 `Arc<dyn ..>`，既有的型別別名都不用改。
    reference_lists: Option<ReferenceListWiring>,
    /// 名單方法的指標。只在 `reference_lists` 有值時使用。
    metrics: Option<MetricsRegistry>,
}

impl<S: RelationalStore, E: EmbeddingProvider> ResolverService<S, E> {
    #[must_use]
    pub fn new(store: S, embedder: E) -> Self {
        Self {
            store,
            embedder,
            reference_lists: None,
            metrics: None,
        }
    }

    /// 接上名單方法（ADR-018 M-c）。`wiring.config` 應該來自
    /// [`crate::assemble_reference_list_config`]（已檢查過型別、已記啟動 log）。
    ///
    /// * `wiring.config.enabled = false` → **不接**，等同沒呼叫這個方法（也不登錄指標）。
    /// * 有給 `metrics` 且啟用 → 先把 [`crate::reference_list_metric_names`] 全部登錄成 0，
    ///   所以 `/metrics` 上「沒有這組名稱」＝沒接上或停用，「有而且是 0」＝接上了但還沒跑過。
    ///
    /// 沒有名單 store 可用（例如沒接上 canonical store）時不要呼叫，維持 [`Self::new`] 的狀態。
    #[must_use]
    pub fn with_reference_lists(
        mut self,
        wiring: ReferenceListWiring,
        metrics: Option<MetricsRegistry>,
    ) -> Self {
        if !wiring.config.enabled {
            self.reference_lists = None;
            self.metrics = None;
            return self;
        }
        if let Some(metrics) = &metrics {
            register_metrics(metrics);
        }
        self.reference_lists = Some(wiring);
        self.metrics = metrics;
        self
    }

    /// 名單方法有沒有接上（有注入且設定啟用）。給組裝端的啟動 log 與測試用。
    #[must_use]
    pub fn reference_list_enabled(&self) -> bool {
        self.reference_lists.is_some()
    }

    /// 依序跑所有目前已實作、只需要 Postgres 的掃描方法，回傳**這次新寫入**的 candidate。
    ///
    /// 聚合順序：`normalized_name` → `alias` → `domain` → `semantic_similarity`
    /// → `account_handle` → `reference_list`（有接上才跑）。`graph_context` 已抽到
    /// [`crate::GraphContextResolver`]，不在這條呼叫鏈上——Neo4j 有獨立的後端可用性，
    /// 不能拖累另外幾個方法。
    ///
    /// 寫入走 [`crate::persist::persist_candidate`]（依 `(a,b,method)` upsert，
    /// ADR-018 M-a）：已存在且仍 pending 的候選會刷新 score／evidence、沿用原 id；
    /// 已被處理的不動。兩者都**不**出現在回傳值裡（回傳值仍是「這次新寫入」）。
    /// storage 錯誤（含 Conflict）一律用 `?` 往上傳播——**唯一的例外是 `reference_list`**：
    /// 它查詢出錯時降級（記 warn、計 `osint_resolver_reference_list_errors_total`、
    /// 這次不產生名單候選），其他方法的候選照常寫入與回傳。代價是呼叫端從回傳值看不出
    /// 名單段降級了，只能看指標與 log。
    pub async fn resolve_entity(
        &self,
        entity_id: EntityId,
    ) -> Result<Vec<ResolutionCandidate>, ResolverError> {
        let entity = self
            .store
            .get_entity(entity_id)
            .await?
            .ok_or(ResolverError::EntityNotFound { entity_id })?;

        let mut candidates = self.check_normalized_name(&entity).await?;
        candidates.extend(check_alias(&self.store, &entity).await?);
        candidates.extend(check_domain(&self.store, &entity).await?);
        candidates.extend(
            check_semantic_similarity(
                &self.store,
                &self.embedder,
                &entity,
                SEMANTIC_SIMILARITY_THRESHOLD,
            )
            .await?,
        );
        candidates.extend(check_account_handle(&self.store, &entity).await?);
        candidates.extend(self.reference_list_candidates(&entity).await);

        let mut written = Vec::new();
        for candidate in candidates {
            if let Some(kept) = persist_candidate(&self.store, candidate).await?.inserted() {
                written.push(kept);
            }
        }
        Ok(written)
    }

    /// 名單方法的候選；沒接上回空。**不回 `Err`**：查詢出錯時降級成空清單
    /// （名單是輔助證據，不該讓其他方法已經組好的候選一起丟掉）。
    async fn reference_list_candidates(&self, entity: &Entity) -> Vec<ResolutionCandidate> {
        let Some(wiring) = &self.reference_lists else {
            return Vec::new();
        };
        match check_reference_list(&self.store, &*wiring.store, entity, &wiring.config).await {
            Ok(outcome) => {
                if let Some(metrics) = &self.metrics {
                    record_stats(metrics, &outcome.stats);
                }
                outcome.candidates
            }
            Err(err) => {
                if let Some(metrics) = &self.metrics {
                    metrics.inc(METRIC_REFERENCE_LIST_ERRORS, 1);
                }
                warn!(
                    entity_id = %entity.id,
                    entity_type = ?entity.entity_type,
                    error = %err,
                    "reference_list 方法查詢失敗，這次 resolve 不產生名單候選；其他方法照常。\
                     請檢查 canonical store 與參考名單資料表是否可用"
                );
                Vec::new()
            }
        }
    }

    /// 只跑 `semantic_similarity`，回傳**這次新寫入**的 candidate。
    ///
    /// 預留給 Phase 3：現在 embedder 還是 mock，行為與聚合路徑相同；
    /// 之後接上 ml-commons 時，呼叫端可以走這條入口，不必經過
    /// [`Self::resolve_entity`] 的另外幾個方法。找不到 Entity 回
    /// [`ResolverError::EntityNotFound`]，與 `resolve_entity` 一致。
    pub async fn resolve_semantic_similarity(
        &self,
        entity_id: EntityId,
    ) -> Result<Vec<ResolutionCandidate>, ResolverError> {
        let entity = self
            .store
            .get_entity(entity_id)
            .await?
            .ok_or(ResolverError::EntityNotFound { entity_id })?;

        let candidates = check_semantic_similarity(
            &self.store,
            &self.embedder,
            &entity,
            SEMANTIC_SIMILARITY_THRESHOLD,
        )
        .await?;

        let mut written = Vec::new();
        for candidate in candidates {
            if let Some(kept) = persist_candidate(&self.store, candidate).await?.inserted() {
                written.push(kept);
            }
        }
        Ok(written)
    }

    /// SPEC §6「normalized name」：對每個 EntityType 查相同 `normalized_name`。
    ///
    /// 命中且不是 entity 自己 → 建一筆 pending candidate
    /// （`method="normalized_name"`，跨 type 分數 0.40）。
    ///
    /// **跳過 entity 自己的 entity_type**：同 type 同名在既有 UUID v5 去重下
    /// 已經是同一個 Entity，不會走到這裡。仍做防禦性檢查——查到的
    /// `entity.id == 傳入的 entity.id` 也跳過，不要對自己產生 candidate。
    ///
    /// 這個方法**不寫入 store**，只組出候選；寫入由 [`Self::resolve_entity`]
    /// 經 [`crate::persist::persist_candidate`] 負責，方便單測直接斷言組出來的內容。
    pub async fn check_normalized_name(
        &self,
        entity: &Entity,
    ) -> Result<Vec<ResolutionCandidate>, ResolverError> {
        let mut out = Vec::new();
        for entity_type in ALL_ENTITY_TYPES {
            assert_entity_type_known(entity_type);
            if entity_type == entity.entity_type {
                continue;
            }
            let Some(other) = self
                .store
                .find_entity_by_normalized_name(entity_type, &entity.normalized_name)
                .await?
            else {
                continue;
            };
            if other.id == entity.id {
                continue;
            }
            out.push(normalized_name_candidate(entity, &other));
        }
        Ok(out)
    }
}

fn normalized_name_candidate(entity: &Entity, other: &Entity) -> ResolutionCandidate {
    let (entity_a_id, entity_b_id) = ResolutionCandidate::ordered_pair(entity.id, other.id);
    let (entity_a_type, entity_b_type) = if entity_a_id == entity.id {
        (entity.entity_type, other.entity_type)
    } else {
        (other.entity_type, entity.entity_type)
    };
    ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id,
        entity_b_id,
        score: NORMALIZED_NAME_CROSS_TYPE_SCORE,
        method: METHOD_NORMALIZED_NAME.to_string(),
        evidence: json!({
            "method": METHOD_NORMALIZED_NAME,
            "normalized_name": entity.normalized_name,
            "entity_a_type": entity_a_type,
            "entity_b_type": entity_b_type,
            "match_type": "cross_type_exact",
        }),
        status: ResolutionStatus::Pending,
        created_at: Utc::now(),
        reviewed_at: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use chrono::{TimeZone, Utc};
    use core_model::{EntityAlias, EntityIdentifier};
    use serde_json::json;
    use storage_core::StorageError;
    use storage_core::mock::{MockEmbeddingProvider, MockGraphStore};
    use storage_core::{GraphEdge, GraphNode, GraphStore};

    use crate::GraphContextResolver;
    use crate::test_support::MemoryStore;

    fn ts() -> chrono::DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 9, 12, 8, 0, 0).unwrap()
    }

    fn entity(id: EntityId, entity_type: EntityType, normalized_name: &str) -> Entity {
        Entity {
            id,
            entity_type,
            name: normalized_name.into(),
            normalized_name: normalized_name.into(),
            description: None,
            confidence: 1.0,
            first_seen: ts(),
            last_seen: ts(),
            merged_into: None,
            attributes: json!({}),
        }
    }

    fn alias(entity_id: EntityId, text: &str, confidence: f64) -> EntityAlias {
        EntityAlias {
            id: Uuid::now_v7(),
            entity_id,
            alias: text.into(),
            alias_type: "name".into(),
            source_id: None,
            confidence,
            first_seen: ts(),
            last_seen: ts(),
        }
    }

    fn svc(store: MemoryStore) -> ResolverService<MemoryStore, MockEmbeddingProvider> {
        ResolverService::new(store, MockEmbeddingProvider::unsupported())
    }

    #[tokio::test]
    async fn check_normalized_name_cross_type_hit() {
        let store = MemoryStore::new();
        let person_id = Uuid::from_u128(0x1111);
        let org_id = Uuid::from_u128(0x2222);
        let person = entity(person_id, EntityType::Person, "acme");
        let org = entity(org_id, EntityType::Organization, "acme");
        store.seed(person.clone());
        store.seed(org);
        let svc = svc(store);
        let hits = svc.check_normalized_name(&person).await.expect("check");
        assert_eq!(hits.len(), 1);
        let c = &hits[0];
        assert_eq!(c.entity_a_id, person_id);
        assert_eq!(c.entity_b_id, org_id);
        assert!(c.entity_a_id < c.entity_b_id);
        assert_eq!(c.score, NORMALIZED_NAME_CROSS_TYPE_SCORE);
        assert_eq!(c.method, "normalized_name");
        assert_eq!(c.status, ResolutionStatus::Pending);
        assert!(c.reviewed_at.is_none());
        assert_eq!(c.evidence["method"], "normalized_name");
        assert_eq!(c.evidence["normalized_name"], "acme");
        assert_eq!(c.evidence["match_type"], "cross_type_exact");
        assert_eq!(c.evidence["entity_a_type"], "person");
        assert_eq!(c.evidence["entity_b_type"], "organization");
    }

    #[tokio::test]
    async fn check_normalized_name_no_other_type_hit_returns_empty() {
        let store = MemoryStore::new();
        let person = entity(Uuid::from_u128(1), EntityType::Person, "lonely");
        store.seed(person.clone());
        let svc = svc(store);
        let hits = svc.check_normalized_name(&person).await.expect("check");
        assert!(hits.is_empty(), "{hits:?}");
    }

    #[tokio::test]
    async fn check_normalized_name_skips_own_entity_type() {
        let store = MemoryStore::new();
        let person_id = Uuid::from_u128(0xaaaa);
        let twin_id = Uuid::from_u128(0xbbbb);
        let person = entity(person_id, EntityType::Person, "acme");
        // 同 type 同名的另一個 Entity——生產環境被自然鍵擋住，這裡刻意種進去，
        // 用來證明跳過是程式邏輯，不是「根本查不到第二個 Person」。
        let twin = entity(twin_id, EntityType::Person, "acme");
        store.seed(person.clone());
        store.seed(twin);
        let svc = svc(store);
        let hits = svc.check_normalized_name(&person).await.expect("check");
        assert!(hits.is_empty(), "同 type 不該產生 candidate，得到 {hits:?}");
        let queried = svc.store.queried_types();
        assert!(
            !queried.contains(&EntityType::Person),
            "不該對自己的 entity_type 發查詢，實際查了 {queried:?}"
        );
        assert_eq!(
            queried.len(),
            ALL_ENTITY_TYPES.len() - 1,
            "應掃過其餘 type，實際 {queried:?}"
        );
    }

    #[tokio::test]
    async fn resolve_entity_unexpected_conflict_propagates() {
        // ADR-018 M-a：upsert 之後不該再有「同一對同一方法」的 Conflict；
        // 真的撞到代表異常，不能像以前一樣吞掉。
        let store = MemoryStore::new();
        let person_id = Uuid::from_u128(0x1111);
        let org_id = Uuid::from_u128(0x2222);
        store.seed(entity(person_id, EntityType::Person, "acme"));
        store.seed(entity(org_id, EntityType::Organization, "acme"));
        store.force_next_put_conflict();
        let svc = svc(store);
        let err = svc.resolve_entity(person_id).await.expect_err("應傳播");
        assert!(
            matches!(err, ResolverError::Storage(StorageError::Conflict { .. })),
            "實際：{err:?}"
        );
    }

    #[tokio::test]
    async fn resolve_entity_rerun_refreshes_pending_and_keeps_id() {
        let store = MemoryStore::new();
        let person_id = Uuid::from_u128(0x1111);
        let org_id = Uuid::from_u128(0x2222);
        store.seed(entity(person_id, EntityType::Person, "acme"));
        store.seed(entity(org_id, EntityType::Organization, "acme"));
        let svc = svc(store);
        let first = svc.resolve_entity(person_id).await.expect("first");
        assert_eq!(first.len(), 1);
        // 模擬舊分數：直接改記憶體裡那一列的 score，重跑後應被刷新回 0.40。
        {
            let mut inner = svc.store.inner.lock().expect("mutex");
            for c in inner.candidates.values_mut() {
                c.score = 0.01;
            }
        }
        let second = svc.resolve_entity(person_id).await.expect("second");
        assert!(second.is_empty(), "重跑不是新寫入：{second:?}");
        let inner = svc.store.inner.lock().expect("mutex");
        assert_eq!(inner.candidates.len(), 1, "同一對同一方法只能一列");
        let stored = inner.candidates.values().next().unwrap();
        assert_eq!(stored.id, first[0].id, "id 必須保持第一次寫入的值");
        assert_eq!(
            stored.score, NORMALIZED_NAME_CROSS_TYPE_SCORE,
            "pending 應刷新分數"
        );
    }

    #[tokio::test]
    async fn resolve_entity_rerun_does_not_touch_reviewed() {
        let store = MemoryStore::new();
        let person_id = Uuid::from_u128(0x1111);
        let org_id = Uuid::from_u128(0x2222);
        store.seed(entity(person_id, EntityType::Person, "acme"));
        store.seed(entity(org_id, EntityType::Organization, "acme"));
        let svc = svc(store);
        svc.resolve_entity(person_id).await.expect("first");
        {
            let mut inner = svc.store.inner.lock().expect("mutex");
            for c in inner.candidates.values_mut() {
                c.status = ResolutionStatus::Rejected;
                c.score = 0.01;
            }
        }
        svc.resolve_entity(person_id).await.expect("second");
        let inner = svc.store.inner.lock().expect("mutex");
        let stored = inner.candidates.values().next().unwrap();
        assert_eq!(
            stored.status,
            ResolutionStatus::Rejected,
            "不能被打回 Pending"
        );
        assert_eq!(stored.score, 0.01, "已處理的分數不能被改");
    }

    #[tokio::test]
    async fn resolve_entity_missing_is_error() {
        let store = MemoryStore::new();
        let svc = svc(store);
        let missing = Uuid::from_u128(0xdead);
        let err = svc.resolve_entity(missing).await.expect_err("missing");
        match err {
            ResolverError::EntityNotFound { entity_id } => assert_eq!(entity_id, missing),
            other => panic!("預期 EntityNotFound，得到 {other:?}"),
        }
    }

    #[tokio::test]
    async fn resolve_entity_aggregates_normalized_name_and_alias() {
        let store = MemoryStore::new();
        let person_id = Uuid::from_u128(0x1111);
        let org_id = Uuid::from_u128(0x2222);
        let person = entity(person_id, EntityType::Person, "acme");
        let org = entity(org_id, EntityType::Organization, "acme");
        store.seed(person);
        store.seed(org);
        store.seed_alias(alias(person_id, "微軟", 0.9));
        store.seed_alias(alias(org_id, "微軟", 0.7));
        let svc = svc(store);
        let written = svc.resolve_entity(person_id).await.expect("resolve");
        let methods: Vec<&str> = written.iter().map(|c| c.method.as_str()).collect();
        assert!(
            methods.contains(&"normalized_name"),
            "跨 type 同名應命中 normalized_name，實際 {written:?}"
        );
        assert!(
            methods.contains(&"alias"),
            "共用別名應命中 alias，實際 {written:?}"
        );
        assert_eq!(
            written
                .iter()
                .filter(|c| c.method == "normalized_name" || c.method == "alias")
                .count(),
            2,
            "兩種方法各應寫入一筆，實際 {written:?}"
        );
        for c in &written {
            assert_eq!(c.entity_a_id, person_id);
            assert_eq!(c.entity_b_id, org_id);
            assert_eq!(c.status, ResolutionStatus::Pending);
        }
    }

    fn identifier(entity_id: EntityId, namespace: &str, handle: &str) -> EntityIdentifier {
        EntityIdentifier {
            id: Uuid::now_v7(),
            entity_id,
            namespace: namespace.into(),
            value: handle.into(),
            normalized_value: handle.to_ascii_lowercase(),
            confidence: 0.75,
            source_id: None,
            first_seen: ts(),
            last_seen: ts(),
        }
    }

    #[tokio::test]
    async fn resolve_entity_aggregates_account_handle() {
        let store = MemoryStore::new();
        let a_id = Uuid::from_u128(0x1111);
        let b_id = Uuid::from_u128(0x2222);
        store.seed(entity(a_id, EntityType::Account, "github:alice"));
        store.seed(entity(b_id, EntityType::Account, "twitter:alice"));
        store.seed_identifier(identifier(a_id, "github_handle", "alice"));
        store.seed_identifier(identifier(b_id, "twitter_handle", "alice"));
        let svc = svc(store);
        let written = svc.resolve_entity(a_id).await.expect("resolve");
        let hits: Vec<_> = written
            .iter()
            .filter(|c| c.method == "account_handle")
            .collect();
        assert_eq!(
            hits.len(),
            1,
            "Account 跨平台同 handle 應出現在 resolve_entity 聚合結果，實際 {written:?}"
        );
        assert_eq!(hits[0].entity_a_id, a_id);
        assert_eq!(hits[0].entity_b_id, b_id);
        assert_eq!(
            hits[0].score,
            crate::identifier_methods::ACCOUNT_HANDLE_SCORE
        );
    }

    #[tokio::test]
    async fn resolve_semantic_similarity_writes_hit() {
        let store = MemoryStore::new();
        let a_id = Uuid::from_u128(0x1111);
        let b_id = Uuid::from_u128(0x2222);
        store.seed(entity(a_id, EntityType::Person, "alice example"));
        store.seed(entity(b_id, EntityType::Person, "alice example"));
        let svc = ResolverService::new(store, MockEmbeddingProvider::new());
        let written = svc
            .resolve_semantic_similarity(a_id)
            .await
            .expect("resolve_semantic");
        assert_eq!(
            written.len(),
            1,
            "相同文字應寫入一筆 semantic_similarity 候選，實際 {written:?}"
        );
        assert_eq!(written[0].method, "semantic_similarity");
        assert_eq!(written[0].entity_a_id, a_id);
        assert_eq!(written[0].entity_b_id, b_id);
        assert_eq!(written[0].status, ResolutionStatus::Pending);
    }

    #[tokio::test]
    async fn resolve_semantic_similarity_missing_is_error() {
        let store = MemoryStore::new();
        let svc = ResolverService::new(store, MockEmbeddingProvider::new());
        let missing = Uuid::from_u128(0xdead);
        let err = svc
            .resolve_semantic_similarity(missing)
            .await
            .expect_err("missing");
        match err {
            ResolverError::EntityNotFound { entity_id } => assert_eq!(entity_id, missing),
            other => panic!("預期 EntityNotFound，得到 {other:?}"),
        }
    }

    #[tokio::test]
    async fn resolve_semantic_similarity_unsupported_embedder_writes_nothing() {
        let store = MemoryStore::new();
        let a_id = Uuid::from_u128(0x1111);
        store.seed(entity(a_id, EntityType::Person, "lonely"));
        let svc = ResolverService::new(store, MockEmbeddingProvider::unsupported());
        let written = svc
            .resolve_semantic_similarity(a_id)
            .await
            .expect("resolve_semantic");
        assert!(
            written.is_empty(),
            "unsupported embedder 應誠實回空，實際 {written:?}"
        );
    }

    fn graph_node(id: EntityId, name: &str) -> GraphNode {
        GraphNode {
            entity_id: id,
            entity_type: "person".into(),
            display_name: name.into(),
            attributes: json!({}),
        }
    }

    fn graph_edge(id: u128, src: EntityId, dst: EntityId) -> GraphEdge {
        GraphEdge {
            relationship_id: Uuid::from_u128(id + 1000),
            source: src,
            target: dst,
            relationship_type: "associated_with".into(),
            confidence: 1.0,
            first_seen: ts(),
            last_seen: ts(),
            document_count: None,
        }
    }

    async fn seed_diamond(
        graph: &MockGraphStore,
        a: EntityId,
        b: EntityId,
        c: EntityId,
        d: EntityId,
    ) {
        for (id, name) in [(a, "a"), (b, "b"), (c, "c"), (d, "d")] {
            graph
                .upsert_node(&graph_node(id, name))
                .await
                .expect("upsert_node");
        }
        // A-B、A-C、D-B、D-C
        graph
            .upsert_edge(&graph_edge(1, a, b))
            .await
            .expect("upsert_edge");
        graph
            .upsert_edge(&graph_edge(2, a, c))
            .await
            .expect("upsert_edge");
        graph
            .upsert_edge(&graph_edge(3, d, b))
            .await
            .expect("upsert_edge");
        graph
            .upsert_edge(&graph_edge(4, d, c))
            .await
            .expect("upsert_edge");
    }

    #[tokio::test]
    async fn graph_context_resolver_writes_diamond_hit() {
        let store = MemoryStore::new();
        let a_id = Uuid::from_u128(1);
        let b_id = Uuid::from_u128(2);
        let c_id = Uuid::from_u128(3);
        let d_id = Uuid::from_u128(4);
        store.seed(entity(a_id, EntityType::Person, "a"));
        store.seed(entity(d_id, EntityType::Person, "d"));
        let graph = MockGraphStore::new();
        seed_diamond(&graph, a_id, b_id, c_id, d_id).await;
        let resolver = GraphContextResolver::new(store, graph);
        let written = resolver.resolve(a_id).await.expect("resolve");
        assert_eq!(
            written.len(),
            1,
            "菱形圖應寫入一筆 graph_context 候選，實際 {written:?}"
        );
        assert_eq!(written[0].method, "graph_context");
        let (left, right) = ResolutionCandidate::ordered_pair(a_id, d_id);
        assert_eq!(written[0].entity_a_id, left);
        assert_eq!(written[0].entity_b_id, right);
        assert_eq!(written[0].status, ResolutionStatus::Pending);
    }

    #[tokio::test]
    async fn graph_context_resolver_missing_entity_is_error() {
        let store = MemoryStore::new();
        let graph = MockGraphStore::new();
        let resolver = GraphContextResolver::new(store, graph);
        let missing = Uuid::from_u128(0xdead);
        let err = resolver.resolve(missing).await.expect_err("missing");
        match err {
            ResolverError::EntityNotFound { entity_id } => assert_eq!(entity_id, missing),
            other => panic!("預期 EntityNotFound，得到 {other:?}"),
        }
    }

    #[tokio::test]
    async fn graph_context_resolver_isolated_node_writes_nothing() {
        let store = MemoryStore::new();
        let a_id = Uuid::from_u128(1);
        store.seed(entity(a_id, EntityType::Person, "lonely"));
        let graph = MockGraphStore::new();
        graph
            .upsert_node(&graph_node(a_id, "lonely"))
            .await
            .expect("upsert_node");
        let resolver = GraphContextResolver::new(store, graph);
        let written = resolver.resolve(a_id).await.expect("resolve");
        assert!(written.is_empty(), "沒有鄰居應回空清單，實際 {written:?}");
    }

    // ---- ADR-018 M-c 第 2 步：名單方法接線、降級、指標 ----

    use std::sync::Arc;

    use core_observability::MetricsRegistry;
    use storage_core::mock::MockReferenceListStore;
    use storage_core::{
        ReferenceAliasInput, ReferenceEntryInput, ReferenceListMeta, ReferenceListStore,
        ReferenceVersionMeta,
    };

    use crate::reference_list::{ReferenceListConfig, check_reference_list};
    use crate::reference_list_wiring::{
        METRIC_REFERENCE_LIST_ERRORS, ReferenceListWiring, reference_list_metric_names,
        stat_counters,
    };
    use crate::test_support::FailingLists;

    /// 名稱保留原文、`normalized_name` 用生產端同一支函式算（名單方法兩個都要用）。
    fn named(id: u128, entity_type: EntityType, name: &str) -> Entity {
        let mut e = entity(Uuid::from_u128(id), entity_type, name);
        e.normalized_name = core_model::normalize_person_or_org(name);
        e
    }

    async fn attack_g0007() -> MockReferenceListStore {
        let lists = MockReferenceListStore::new();
        let report = lists
            .import_version(
                &ReferenceListMeta {
                    name: "mitre-attack-enterprise".into(),
                    source_url: "https://example.invalid/list".into(),
                    license: "test".into(),
                    attribution: "test".into(),
                },
                &ReferenceVersionMeta {
                    version: "20.1".into(),
                    fetched_at: ts(),
                    source_sha256: "a".repeat(64),
                    imported_by: "unit-test".into(),
                },
                &[ReferenceEntryInput {
                    external_id: "G0007".into(),
                    entity_type: EntityType::ThreatActor,
                    canonical_name: "APT28".into(),
                    aliases: ["APT28", "Fancy Bear", "Sofacy"]
                        .iter()
                        .map(|a| ReferenceAliasInput::new(a, None))
                        .collect(),
                }],
            )
            .await
            .expect("匯入名單");
        assert_eq!(report.entry_count, 1, "名單真的有種進去");
        lists
    }

    fn wiring(store: impl ReferenceListStore + 'static, enabled: bool) -> ReferenceListWiring {
        ReferenceListWiring {
            store: Arc::new(store),
            config: ReferenceListConfig {
                enabled,
                ..ReferenceListConfig::default()
            },
        }
    }

    fn metric(metrics: &MetricsRegistry, name: &str) -> Option<u64> {
        let prefix = format!("{name} ");
        metrics
            .render_prometheus()
            .lines()
            .find_map(|l| l.strip_prefix(&prefix).map(|v| v.parse().expect("數字")))
    }

    fn reference_list_rows(store: &MemoryStore) -> Vec<ResolutionCandidate> {
        let inner = store.inner.lock().expect("mutex");
        inner
            .candidates
            .values()
            .filter(|c| c.method == "reference_list")
            .cloned()
            .collect()
    }

    // 計畫 §8 案例 9。
    #[tokio::test]
    async fn reference_list_store_error_degrades_and_keeps_other_methods() {
        let store = MemoryStore::new();
        let person_id = Uuid::from_u128(0x1111);
        let org_id = Uuid::from_u128(0x2222);
        // Person 在預設 entity_types 內，所以名單段真的會去查（並撞到錯誤）。
        store.seed(entity(person_id, EntityType::Person, "acme"));
        store.seed(entity(org_id, EntityType::Organization, "acme"));
        let metrics = MetricsRegistry::new();
        let svc =
            svc(store).with_reference_lists(wiring(FailingLists, true), Some(metrics.clone()));
        assert!(svc.reference_list_enabled());

        let written = svc
            .resolve_entity(person_id)
            .await
            .expect("名單 store 出錯不可讓 resolve 失敗");
        let methods: Vec<&str> = written.iter().map(|c| c.method.as_str()).collect();
        assert_eq!(methods, ["normalized_name"], "其他方法的候選照常回傳");
        assert_eq!(
            svc.store.inner.lock().expect("mutex").candidates.len(),
            1,
            "也照常寫入"
        );
        assert_eq!(metric(&metrics, METRIC_REFERENCE_LIST_ERRORS), Some(1));
        assert_eq!(
            metric(&metrics, "osint_resolver_reference_list_runs_total"),
            Some(0),
            "出錯的那次沒有 stats 可記，runs 維持 0"
        );

        // 對照組：沒降級的話同一個錯誤會讓 check 回 Err——證明上面真的走到了錯誤路徑。
        let person = svc.store.get_entity(person_id).await.unwrap().unwrap();
        let direct = check_reference_list(
            &svc.store,
            &FailingLists,
            &person,
            &ReferenceListConfig::default(),
        )
        .await;
        assert!(direct.is_err(), "FailingLists 應該讓 check 回 Err");
    }

    // 計畫 §8 案例 10（沒注入）。
    #[tokio::test]
    async fn reference_list_not_injected_is_noop() {
        let apt28 = named(1, EntityType::ThreatActor, "APT28");
        let bear = named(2, EntityType::ThreatActor, "Fancy Bear");
        let store = MemoryStore::new();
        store.seed(apt28.clone());
        store.seed(bear);
        let svc = svc(store);
        assert!(!svc.reference_list_enabled());
        let written = svc.resolve_entity(apt28.id).await.expect("resolve");
        assert!(written.is_empty(), "{written:?}");
        assert!(reference_list_rows(&svc.store).is_empty());
    }

    // 計畫 §8 案例 10（enabled=false）。
    #[tokio::test]
    async fn reference_list_disabled_is_noop_and_registers_no_metrics() {
        let apt28 = named(1, EntityType::ThreatActor, "APT28");
        let bear = named(2, EntityType::ThreatActor, "Fancy Bear");
        let store = MemoryStore::new();
        store.seed(apt28.clone());
        store.seed(bear);
        let metrics = MetricsRegistry::new();
        // 名單裡明明配得到（見下一支測試），關掉後不可以有候選。
        let svc = svc(store)
            .with_reference_lists(wiring(attack_g0007().await, false), Some(metrics.clone()));
        assert!(!svc.reference_list_enabled());
        let written = svc.resolve_entity(apt28.id).await.expect("resolve");
        assert!(written.is_empty(), "{written:?}");
        assert!(reference_list_rows(&svc.store).is_empty());
        let text = metrics.render_prometheus();
        assert!(
            !text.contains("osint_resolver_reference_list_"),
            "停用時不登錄指標（/metrics 沒有這組名稱 = 沒接上或停用）：{text}"
        );
    }

    // 計畫 §8 案例 11，外加「指標等於 ReferenceListStats」。
    #[tokio::test]
    async fn reference_list_both_directions_one_row_same_evidence_and_metrics_match_stats() {
        let apt28 = named(1, EntityType::ThreatActor, "APT28");
        let bear = named(2, EntityType::ThreatActor, "Fancy Bear");
        let store = MemoryStore::new();
        store.seed(apt28.clone());
        store.seed(bear.clone());
        let lists = attack_g0007().await;
        let metrics = MetricsRegistry::new();
        let svc =
            svc(store).with_reference_lists(wiring(lists.clone(), true), Some(metrics.clone()));

        // 接上後、還沒跑過：全部名稱都在而且是 0。
        for name in reference_list_metric_names() {
            assert_eq!(metric(&metrics, name), Some(0), "{name} 應預先登錄成 0");
        }

        let first = svc.resolve_entity(apt28.id).await.expect("第一次");
        assert_eq!(first.len(), 1, "{first:?}");
        assert_eq!(first[0].method, "reference_list");
        assert_eq!(
            (first[0].entity_a_id, first[0].entity_b_id),
            (apt28.id, bear.id)
        );
        assert_eq!(first[0].score, crate::REFERENCE_LIST_SCORE);

        // 指標 = 同一個輸入直接呼叫 check 拿到的 stats。
        let expected =
            check_reference_list(&svc.store, &lists, &apt28, &ReferenceListConfig::default())
                .await
                .expect("check")
                .stats;
        assert_eq!(expected.runs, 1);
        assert_eq!(expected.candidates, 1);
        assert!(expected.name_lookups > 0 && expected.list_lookups > 0);
        for (name, n) in stat_counters(&expected) {
            assert_eq!(metric(&metrics, name), Some(n), "{name}");
        }
        assert_eq!(metric(&metrics, METRIC_REFERENCE_LIST_ERRORS), Some(0));

        // 從另一邊再跑：不是新寫入、仍只有一列、id 不變、evidence 相同。
        let second = svc.resolve_entity(bear.id).await.expect("第二次");
        assert!(second.is_empty(), "同一對同一方法不是新寫入：{second:?}");
        let rows = reference_list_rows(&svc.store);
        assert_eq!(rows.len(), 1, "兩邊各 resolve 一次只能有一列");
        assert_eq!(rows[0].id, first[0].id);
        assert_eq!(rows[0].evidence, first[0].evidence);
        assert_eq!(
            metric(&metrics, "osint_resolver_reference_list_runs_total"),
            Some(2)
        );
        assert_eq!(
            metric(&metrics, "osint_resolver_reference_list_candidates_total"),
            Some(2),
            "candidates_total 數的是組出的候選（含刷新），不是新寫入的列"
        );
    }

    // 型別不在 entity_types 內：計 skipped_type、不查名單。
    #[tokio::test]
    async fn reference_list_skipped_type_is_counted() {
        let store = MemoryStore::new();
        let id = Uuid::from_u128(7);
        store.seed(entity(id, EntityType::Domain, "example.org"));
        let metrics = MetricsRegistry::new();
        let svc = svc(store)
            .with_reference_lists(wiring(attack_g0007().await, true), Some(metrics.clone()));
        svc.resolve_entity(id).await.expect("resolve");
        assert_eq!(
            metric(&metrics, "osint_resolver_reference_list_skipped_type_total"),
            Some(1)
        );
        assert_eq!(
            metric(&metrics, "osint_resolver_reference_list_runs_total"),
            Some(0)
        );
    }
}
