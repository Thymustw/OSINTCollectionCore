//! cooccurrence-worker e2e：一次性 PostgreSQL DB（TestDatabase）＋一次性 topic namespace（TestTopics），
//! 不碰開發 DB、不跟執行中的服務共用 topic。需要 compose（Postgres、Redpanda）。
//!
//! 事件走真的 Redpanda：producer 發 `document.chunked`／`entity.extracted`，consumer 同時訂兩個 topic
//! （與 main.rs 相同），收到的 payload 交給 service。驗的是「兩個 topic 的 payload 都能被吃」與就緒合流。

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use chrono::Utc;
use cooccurrence::MapperConfig;
use cooccurrence_worker::{CooccurrenceWorker, MapOutcome, WaitingReason};
use core_events::{EventConsumer, EventTopic, TestTopics};
use core_model::{Document, DocumentType, Entity, EntityExtraction, EntityType, Provenance};
use core_observability::MetricsRegistry;
use serde_json::{Value, json};
use storage_core::conformance::{load_workspace_dotenv, required_env};
use storage_core::{
    ChunkEntityStore, ChunkStore, DocumentChunk, EntityPair, RelationalStore, chunk_id,
};
use storage_postgres::{PostgresCanonicalStore, TestDatabase};
use uuid::Uuid;

fn brokers() -> String {
    let b = required_env("REDPANDA_BROKERS")
        .or_else(|_| required_env("OSINT__BROKER__BROKERS"))
        .unwrap_or_else(|_| "127.0.0.1:9092".into());
    assert!(
        b.contains("127.0.0.1") || b.contains("localhost"),
        "e2e 只連本機 Redpanda，實際 brokers={b}"
    );
    b
}

fn document() -> Document {
    let now = Utc::now();
    Document {
        id: Uuid::now_v7(),
        object_type: DocumentType::WebPage,
        schema_version: "1".into(),
        title: Some("cooccurrence-worker e2e".into()),
        body: Some("甲乙丙丁戊己庚辛".repeat(10)),
        summary: None,
        language: Some("zh".into()),
        author: None,
        published_at: None,
        modified_at: None,
        observed_at: now,
        collected_at: now,
        source_url: None,
        canonical_url: None,
        normalized_content_hash: None,
        confidence: 1.0,
        labels: vec![],
        attributes: json!({}),
        external_key: None,
        simhash: None,
        duplicate_of: None,
    }
}

fn entity(label: &str) -> Entity {
    let now = Utc::now();
    let name = format!("cooc-e2e-{label}-{}", Uuid::now_v7().simple());
    Entity {
        id: Uuid::now_v7(),
        entity_type: EntityType::Vulnerability,
        name: name.clone(),
        normalized_name: name,
        description: None,
        confidence: 1.0,
        first_seen: now,
        last_seen: now,
        merged_into: None,
        attributes: json!({}),
    }
}

/// 兩段：[0, 40)、[40, 80)。
async fn put_chunks(pg: &PostgresCanonicalStore, doc: Uuid) {
    let chunks: Vec<DocumentChunk> = (0..2_u32)
        .map(|seq| DocumentChunk {
            id: chunk_id(doc, "fixed", 1, seq),
            document_id: doc,
            seq,
            start_char: seq * 40,
            end_char: seq * 40 + 40,
            text: "段落".into(),
            header: None,
            token_count: 10,
            strategy: "fixed".into(),
            strategy_version: 1,
            simhash: None,
            group_id: None,
            created_at: Utc::now(),
        })
        .collect();
    pg.replace_document_chunks(doc, &chunks).await.unwrap();
}

async fn put_extraction(
    pg: &PostgresCanonicalStore,
    doc: Uuid,
    entity: Uuid,
    offset: Option<i32>,
) -> EntityExtraction {
    let row = EntityExtraction {
        id: Uuid::now_v7(),
        object_id: doc,
        entity_id: entity,
        extractor: "e2e".into(),
        extractor_version: "e2e-1".into(),
        confidence: 1.0,
        text_offset: offset,
        excerpt: None,
    };
    pg.put_entity_extraction(&row).await.unwrap();
    row
}

async fn put_claim(pg: &PostgresCanonicalStore, doc: Uuid) {
    pg.put_provenance(&Provenance {
        id: Uuid::now_v7(),
        subject_id: doc,
        action: "entity_extracted".into(),
        parent_id: None,
        raw_evidence_id: None,
        processor: "entity-worker".into(),
        processor_version: "e2e".into(),
        timestamp: Utc::now(),
        metadata: json!({}),
    })
    .await
    .unwrap();
}

/// 等到收到指定 topic、指定文件的事件，回傳 payload。
async fn next_for(consumer: &EventConsumer, event_type: &str, doc: Uuid) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "20 秒內沒收到 {event_type}（{doc}）");
        if let Ok(env) = consumer.next_envelope(remaining).await
            && env.event_type == event_type
            && env.payload["document_id"] == json!(doc)
        {
            return env.payload;
        }
    }
}

fn worker(
    pg: &PostgresCanonicalStore,
    metrics: MetricsRegistry,
) -> CooccurrenceWorker<PostgresCanonicalStore> {
    CooccurrenceWorker::new(pg.clone(), MapperConfig::default(), metrics).expect("worker")
}

fn metric(metrics: &MetricsRegistry, name: &str) -> u64 {
    metrics
        .render_prometheus()
        .lines()
        .find_map(|l| {
            l.strip_prefix(&format!("{name} "))
                .map(|v| v.trim().parse().unwrap())
        })
        .unwrap_or(0)
}

#[tokio::test]
async fn chunked_first_waits_then_extracted_maps_and_redelivery_is_noop() {
    load_workspace_dotenv();
    let db = TestDatabase::create().await;
    let pg: PostgresCanonicalStore = db.store().clone();
    let topics = TestTopics::create(&brokers());
    let producer = topics
        .producer("cooccurrence-worker-e2e")
        .expect("producer");
    let consumer = topics
        .consumer(
            "cooc",
            &[
                EventTopic::EntityExtracted.as_str(),
                EventTopic::DocumentChunked.as_str(),
            ],
        )
        .expect("consumer");
    let metrics = MetricsRegistry::new();
    let w = worker(&pg, metrics.clone());

    let doc = document();
    pg.put_document(&doc).await.unwrap();
    let (a, b, c) = (entity("a"), entity("b"), entity("c"));
    for e in [&a, &b, &c] {
        pg.put_entity(e).await.unwrap();
    }
    // 段 0：a@3、b@10；段 1：c@50、a@60；另有一筆無 offset（組織類）不該進對應。
    put_extraction(&pg, doc.id, a.id, Some(3)).await;
    put_extraction(&pg, doc.id, b.id, Some(10)).await;
    put_extraction(&pg, doc.id, c.id, Some(50)).await;
    put_extraction(&pg, doc.id, a.id, Some(60)).await;
    put_extraction(&pg, doc.id, b.id, None).await;
    put_chunks(&pg, doc.id).await;

    // (a) document.chunked 先到、claim 還沒有 → waiting、不寫。
    producer
        .publish(
            EventTopic::DocumentChunked,
            Some(&doc.id.to_string()),
            None,
            json!({"document_id": doc.id, "chunk_count": 2}),
        )
        .await
        .unwrap();
    let payload = next_for(&consumer, "document.chunked", doc.id).await;
    let outcome = w.handle_payload(&payload).await.unwrap();
    assert_eq!(
        outcome,
        MapOutcome::Waiting {
            document_id: doc.id,
            reason: WaitingReason::NotExtracted
        }
    );
    assert!(
        pg.get_mapping_state(doc.id).await.unwrap().is_none(),
        "waiting 不該寫 state"
    );
    assert!(
        pg.list_document_chunk_entities(doc.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        metric(
            &metrics,
            "osint_cooccurrence_worker_documents_waiting_total"
        ),
        1
    );
    let stats = pg.cooccurrence_stats().await.unwrap();
    assert_eq!(
        stats.unmapped_ready_documents, 0,
        "還沒 claim 不算就緒：{stats:?}"
    );

    // claim 寫入（entity-worker write-then-claim 的最後一步）→ 就緒但未對應。
    put_claim(&pg, doc.id).await;
    assert_eq!(
        pg.cooccurrence_stats()
            .await
            .unwrap()
            .unmapped_ready_documents,
        1
    );

    // entity.extracted 到 → mapped。
    producer
        .publish(
            EventTopic::EntityExtracted,
            Some(&doc.id.to_string()),
            Some(doc.id),
            json!({"document_id": doc.id, "extractor_version": "e2e-1"}),
        )
        .await
        .unwrap();
    let payload = next_for(&consumer, "entity.extracted", doc.id).await;
    let MapOutcome::Mapped {
        delta,
        chunk_entities,
        pairs,
        skipped_chunks,
        ..
    } = w.handle_payload(&payload).await.unwrap()
    else {
        panic!("claim 與段落都齊了應 mapped");
    };
    // 段 0 → (a,b)；段 1 → (a,c)。
    let want: BTreeSet<EntityPair> = [
        EntityPair::new(a.id, b.id).unwrap(),
        EntityPair::new(a.id, c.id).unwrap(),
    ]
    .into();
    assert_eq!(
        delta.pairs_added.iter().copied().collect::<BTreeSet<_>>(),
        want
    );
    assert!(delta.pairs_removed.is_empty());
    assert_eq!(chunk_entities, 4, "段0 a,b；段1 a,c");
    assert_eq!(pairs, 2);
    assert_eq!(skipped_chunks, 0);
    for pair in &want {
        let row = pg
            .get_cooccurrence(*pair)
            .await
            .unwrap()
            .expect("配對要存在");
        assert_eq!(row.document_count, 1);
    }
    assert!(
        pg.get_cooccurrence(EntityPair::new(b.id, c.id).unwrap())
            .await
            .unwrap()
            .is_none(),
        "b 與 c 不同段，不該配對"
    );
    let state = pg.get_mapping_state(doc.id).await.unwrap().expect("state");
    assert_eq!(state.extractor_version, "e2e-1");
    assert_eq!(state.mapper_version, cooccurrence::MAPPER_VERSION);
    let stats = pg.cooccurrence_stats().await.unwrap();
    assert_eq!(stats.unmapped_ready_documents, 0, "{stats:?}");
    assert_eq!(stats.mapped_documents, 1, "{stats:?}");
    assert_eq!(
        metric(&metrics, "osint_cooccurrence_worker_documents_mapped_total"),
        1
    );
    assert_eq!(
        metric(&metrics, "osint_cooccurrence_worker_pairs_added_total"),
        2
    );

    // (b) 同一事件重送 → delta 空、計數不變。
    let MapOutcome::Mapped { delta, .. } = w.handle_payload(&payload).await.unwrap() else {
        panic!("重送仍應 mapped");
    };
    assert_eq!(
        delta,
        storage_core::MappingDelta::default(),
        "重送 delta 應全空"
    );
    for pair in &want {
        assert_eq!(
            pg.get_cooccurrence(*pair)
                .await
                .unwrap()
                .unwrap()
                .document_count,
            1
        );
    }
    assert_eq!(
        metric(&metrics, "osint_cooccurrence_worker_pairs_added_total"),
        2
    );
    assert_eq!(
        metric(&metrics, "osint_cooccurrence_worker_pairs_removed_total"),
        0
    );

    // 壞 payload → 錯誤並計 failed。
    assert!(
        w.handle_payload(&json!({"document_id": "不是 uuid"}))
            .await
            .is_err()
    );
    assert_eq!(
        metric(&metrics, "osint_cooccurrence_worker_documents_failed_total"),
        1
    );
}

/// 有 claim 但沒有段落 → waiting（NotChunked），**不是**寫空對應。
#[tokio::test]
async fn claim_without_chunks_waits_instead_of_writing_empty_mapping() {
    load_workspace_dotenv();
    let db = TestDatabase::create().await;
    let pg: PostgresCanonicalStore = db.store().clone();
    let w = worker(&pg, MetricsRegistry::new());
    let doc = document();
    pg.put_document(&doc).await.unwrap();
    put_claim(&pg, doc.id).await;
    let outcome = w
        .handle_payload(&json!({"document_id": doc.id}))
        .await
        .unwrap();
    assert_eq!(
        outcome,
        MapOutcome::Waiting {
            document_id: doc.id,
            reason: WaitingReason::NotChunked
        }
    );
    assert!(pg.get_mapping_state(doc.id).await.unwrap().is_none());
}

/// `--rebuild` 的 service 函式：多份文件、分頁、不就緒跳過、merge 後重算清掉過時對應、停止訊號。
#[tokio::test]
async fn rebuild_maps_ready_documents_skips_waiting_and_refreshes_after_merge() {
    load_workspace_dotenv();
    let db = TestDatabase::create().await;
    let pg: PostgresCanonicalStore = db.store().clone();
    let w = worker(&pg, MetricsRegistry::new());

    let (x, y) = (entity("x"), entity("y"));
    pg.put_entity(&x).await.unwrap();
    pg.put_entity(&y).await.unwrap();
    let mut y_extractions = Vec::new();
    for _ in 0..5 {
        let doc = document();
        pg.put_document(&doc).await.unwrap();
        put_chunks(&pg, doc.id).await;
        put_extraction(&pg, doc.id, x.id, Some(1)).await;
        y_extractions.push(put_extraction(&pg, doc.id, y.id, Some(2)).await);
        put_claim(&pg, doc.id).await;
    }
    // 有段落但沒 claim → rebuild 要算 waiting。
    let not_ready = document();
    pg.put_document(&not_ready).await.unwrap();
    put_chunks(&pg, not_ready.id).await;

    let (_tx, mut stop) = tokio::sync::watch::channel(false);
    // page_size 2：驗分頁游標沒有漏頁。
    let first = w.rebuild(2, &mut stop).await.unwrap();
    assert_eq!(first.scanned, 6, "{first:?}");
    assert_eq!(first.mapped, 5, "{first:?}");
    assert_eq!(first.waiting, 1, "{first:?}");
    assert_eq!(first.failed, 0);
    assert_eq!(first.pairs_added, 5, "5 份文件各貢獻一次 (x,y)：{first:?}");
    assert!(!first.interrupted);
    let pair = EntityPair::new(x.id, y.id).unwrap();
    assert_eq!(
        pg.get_cooccurrence(pair)
            .await
            .unwrap()
            .unwrap()
            .document_count,
        5
    );

    // 冪等：第二次 rebuild 沒有任何配對變化。
    let second = w.rebuild(2, &mut stop).await.unwrap();
    assert_eq!(
        (second.mapped, second.pairs_added, second.pairs_removed),
        (5, 0, 0),
        "{second:?}"
    );

    // merge：y 併入 x。merge service 的行為是標 merged_into 並把抽取（同 id upsert）改寫成 survivor，
    // 但不會重算對應 → 對帳看得到過時對應。
    let merged_y = Entity {
        merged_into: Some(x.id),
        ..y.clone()
    };
    pg.put_entity(&merged_y).await.unwrap();
    for row in &y_extractions {
        pg.put_entity_extraction(&EntityExtraction {
            entity_id: x.id,
            ..row.clone()
        })
        .await
        .unwrap();
    }
    let stats = pg.cooccurrence_stats().await.unwrap();
    assert_eq!(
        stats.merged_entity_refs, 5,
        "每份文件一列 y 的過時對應：{stats:?}"
    );

    // rebuild 重算：每份文件只剩 x（自環不配對）→ (x,y) 被 5 份文件各 −1、歸零刪列。
    let third = w.rebuild(2, &mut stop).await.unwrap();
    assert_eq!(
        (third.mapped, third.pairs_added, third.pairs_removed),
        (5, 0, 5),
        "{third:?}"
    );
    assert!(
        pg.get_cooccurrence(pair).await.unwrap().is_none(),
        "(x,y) 應歸零刪列"
    );
    let stats = pg.cooccurrence_stats().await.unwrap();
    assert_eq!(
        stats.merged_entity_refs, 0,
        "rebuild 後不應再有過時對應：{stats:?}"
    );

    // 停止訊號在開始前就到：一份都不處理。
    let (tx, mut stopped) = tokio::sync::watch::channel(false);
    tx.send(true).unwrap();
    let report = w.rebuild(2, &mut stopped).await.unwrap();
    assert!(report.interrupted);
    assert_eq!(report.scanned, 0);
}
