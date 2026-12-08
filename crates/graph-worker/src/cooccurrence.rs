//! `cooccurrence.changed` → Neo4j 共現邊（ADR-016 D9 M4-3）。
//!
//! # 事件只是「這幾對要重讀」的通知
//!
//! payload 不帶計數。每一對都回 PostgreSQL 讀 `entity_cooccurrences` 的**當下值**
//! （[`ChunkEntityStore::get_cooccurrence`]），所以重送、亂序都不影響正確性：
//! 兩則講同一對的事件不論誰先處理，最後一次處理寫進去的都是 PG 當下的 `document_count`。
//!
//! # 邊的形狀
//!
//! * 型別 [`CO_OCCURS_WITH`]（Neo4j 上是 `CO_OCCURS_WITH`），方向固定 `a → b`（`a < b`，
//!   同 [`EntityPair`]）。共現是無向關係，方向只是為了讓一對只有一條邊。
//! * `relationship_id` = [`cooccurrence_relationship_id`]：由 (a, b) 推導的 UUID v5，
//!   namespace 是 [`COOCCURRENCE_EDGE_NAMESPACE`]。同一對永遠同一個 id，刪邊不用查表。
//! * `confidence = 0.0`：共現不是語意關係，不能拿來跟抽取出的關係比信心。
//! * `first_seen`／`last_seen` 取 `entity_cooccurrences` 的欄位——那是**對應計算時間**
//!   （`chunk_entity_state.mapped_at`），不是文件發布時間。
//! * `document_count = Some(n)`。
//!
//! # 什麼時候跳過
//!
//! 任一端 `get_entity` 回 `None`（`skipped_missing`）或已被合併（`merged_into` 有值，
//! `skipped_merged`）→ 不寫邊，並**刪掉**圖上可能殘留的同 id 邊（冪等）。這是預期行為，不報錯：
//! 合併後的過時對應要等 `osint-cooccurrence-worker --rebuild` 重算才會換成存活實體。
//!
//! # 有界
//!
//! 單則最多 [`COOCCURRENCE_CHANGED_MAX_PAIRS`] 對，循序處理，不 spawn（CLAUDE.md §6）。

use core_events::{COOCCURRENCE_CHANGED_MAX_PAIRS, CooccurrenceChanged};
use core_model::Entity;
use serde_json::Value;
use storage_core::{
    CO_OCCURS_WITH, COOCCURRENCE_LIST_LIMIT_MAX, ChunkEntityStore, CooccurrenceEdgeStore,
    CooccurrenceRebuildStatus, EntityCooccurrence, EntityPair, GraphEdge, GraphStore,
    ProjectionStore, RebuildStatus, RelationalStore, SweepState,
};
use uuid::Uuid;

use crate::error::GraphWorkerError;
use crate::service::{GraphWorker, RebuildOptions, graph_node};

/// 共現邊 `relationship_id` 的 UUID v5 namespace。**不可更改**：改了之後新舊 id 對不上，
/// 刪邊會找不到舊邊（只能 `--rebuild --drop` 收拾）。
pub const COOCCURRENCE_EDGE_NAMESPACE: Uuid =
    Uuid::from_u128(0xc866_9c54_e4df_4959_a034_8385_f226_a5fa);

/// 由配對推導共現邊的 `relationship_id`。輸入 `"{a}|{b}"`（小寫連字號 UUID、`a < b`）。
#[must_use]
pub fn cooccurrence_relationship_id(pair: EntityPair) -> Uuid {
    let key = format!("{}|{}", pair.a(), pair.b());
    Uuid::new_v5(&COOCCURRENCE_EDGE_NAMESPACE, key.as_bytes())
}

pub(crate) const METRIC_APPLIED: &str = "osint_graph_worker_cooccurrence_applied_total";
pub(crate) const METRIC_DELETED: &str = "osint_graph_worker_cooccurrence_deleted_total";
pub(crate) const METRIC_SKIPPED_MERGED: &str =
    "osint_graph_worker_cooccurrence_skipped_merged_total";
pub(crate) const METRIC_SKIPPED_MISSING: &str =
    "osint_graph_worker_cooccurrence_skipped_missing_total";
pub(crate) const METRIC_INVALID: &str = "osint_graph_worker_cooccurrence_invalid_total";
pub(crate) const METRIC_SWEPT: &str = "osint_graph_worker_cooccurrence_swept_total";
pub(crate) const METRIC_REBUILD_FAILED: &str =
    "osint_graph_worker_cooccurrence_rebuild_failed_total";

/// 驗過的 `cooccurrence.changed`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCooccurrenceChanged {
    pub document_id: Uuid,
    pub pairs: Vec<EntityPair>,
    pub part: u32,
    pub parts: u32,
}

/// 解析並驗證 payload。任何違反契約的地方都回
/// [`GraphWorkerError::InvalidCooccurrencePayload`]（毒訊息，重送一樣壞）。
///
/// 檢查：JSON 形狀、`parts ≥ 1`、`1 ≤ part ≤ parts`、`pairs` 不超過
/// [`COOCCURRENCE_CHANGED_MAX_PAIRS`]、每對 `a < b`（`a == b` 也拒絕）。
/// `pairs` 為空不算錯（生產者不會發，但收到也只是 no-op）。
pub fn parse_cooccurrence_changed(
    payload: &Value,
) -> Result<ParsedCooccurrenceChanged, GraphWorkerError> {
    let invalid = |reason: String| GraphWorkerError::InvalidCooccurrencePayload { reason };
    let msg: CooccurrenceChanged = serde_json::from_value(payload.clone())
        .map_err(|err| invalid(format!("JSON 形狀不符：{err}")))?;
    if msg.parts == 0 {
        return Err(invalid("parts 為 0（至少 1）".into()));
    }
    if msg.part == 0 || msg.part > msg.parts {
        return Err(invalid(format!(
            "part={} 不在 1..={} 範圍內",
            msg.part, msg.parts
        )));
    }
    if msg.pairs.len() > COOCCURRENCE_CHANGED_MAX_PAIRS {
        return Err(invalid(format!(
            "pairs 有 {} 對，超過單則上限 {COOCCURRENCE_CHANGED_MAX_PAIRS}",
            msg.pairs.len()
        )));
    }
    let mut pairs = Vec::with_capacity(msg.pairs.len());
    for (i, [x, y]) in msg.pairs.iter().copied().enumerate() {
        if x >= y {
            return Err(invalid(format!(
                "第 {i} 對 [{x}, {y}] 不是 a < b（自環或順序顛倒）"
            )));
        }
        // x < y 已確認，new 必回 Some 且不會交換順序。
        let pair = EntityPair::new(x, y).ok_or_else(|| invalid(format!("第 {i} 對是自環")))?;
        pairs.push(pair);
    }
    Ok(ParsedCooccurrenceChanged {
        document_id: msg.document_id,
        pairs,
        part: msg.part,
        parts: msg.parts,
    })
}

/// 一則 `cooccurrence.changed` 處理完的逐對計數。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CooccurrenceReport {
    /// PG 有列、兩端都是未合併 Entity，已 upsert 邊。
    pub applied: u64,
    /// PG 沒有列（歸零已刪），已刪邊（不存在也算）。
    pub deleted: u64,
    /// 任一端已被合併。
    pub skipped_merged: u64,
    /// 任一端 Entity 不存在。
    pub skipped_missing: u64,
}

/// 單一配對的處理結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PairOutcome {
    Applied,
    Deleted,
    SkippedMerged,
    SkippedMissing,
}

/// 把一則（已驗過的）事件的每一對投影進圖。循序、不 spawn。
///
/// 任何 `StorageError` 直接往上丟：暫時性的由呼叫端 `retry_in_place` 原地重做整則（KNOWN_GAPS §32），
/// 永久性的寫 failed_events 後提交——每對都是冪等的
/// upsert／delete，重做已完成的對不會出錯。
pub async fn apply_cooccurrence_changed<R, G>(
    store: &R,
    graph: &G,
    parsed: &ParsedCooccurrenceChanged,
) -> Result<CooccurrenceReport, GraphWorkerError>
where
    R: RelationalStore + ChunkEntityStore,
    G: GraphStore + CooccurrenceEdgeStore,
{
    let mut report = CooccurrenceReport::default();
    for pair in &parsed.pairs {
        // 事件路徑不帶 epoch（寫 null）。sweep 靠 projected_at_ms 保護 rebuild 期間的事件寫入。
        match apply_pair(store, graph, *pair, None).await? {
            PairOutcome::Applied => report.applied += 1,
            PairOutcome::Deleted => report.deleted += 1,
            PairOutcome::SkippedMerged => report.skipped_merged += 1,
            PairOutcome::SkippedMissing => report.skipped_missing += 1,
        }
    }
    Ok(report)
}

/// 一對的投影。事件路徑（`epoch = None`）與 `--rebuild` 共現階段（`Some(本次 epoch)`）
/// **共用這一支**，不要複製一份。
pub(crate) async fn apply_pair<R, G>(
    store: &R,
    graph: &G,
    pair: EntityPair,
    epoch: Option<Uuid>,
) -> Result<PairOutcome, GraphWorkerError>
where
    R: RelationalStore + ChunkEntityStore,
    G: GraphStore + CooccurrenceEdgeStore,
{
    let rid = cooccurrence_relationship_id(pair);
    let Some(row) = store.get_cooccurrence(pair).await? else {
        graph.delete_edge(&rid).await?;
        return Ok(PairOutcome::Deleted);
    };
    let a = store.get_entity(pair.a()).await?;
    let b = store.get_entity(pair.b()).await?;
    let (Some(a), Some(b)) = (a, b) else {
        // 圖上若有舊邊（實體後來被刪）也一併拿掉，避免投影與「不該上圖」的判斷不一致。
        graph.delete_edge(&rid).await?;
        tracing::debug!(a = %pair.a(), b = %pair.b(), "共現配對有一端 Entity 不存在，跳過");
        return Ok(PairOutcome::SkippedMissing);
    };
    if a.merged_into.is_some() || b.merged_into.is_some() {
        graph.delete_edge(&rid).await?;
        tracing::debug!(
            a = %pair.a(),
            b = %pair.b(),
            "共現配對有一端已被合併，跳過（過時對應要 osint-cooccurrence-worker --rebuild 重算）"
        );
        return Ok(PairOutcome::SkippedMerged);
    }
    graph.upsert_node(&graph_node(&a)?).await?;
    graph.upsert_node(&graph_node(&b)?).await?;
    graph
        .upsert_cooccurrence_edge(&cooccurrence_edge(&a, &b, &row), epoch)
        .await?;
    Ok(PairOutcome::Applied)
}

fn cooccurrence_edge(a: &Entity, b: &Entity, row: &EntityCooccurrence) -> GraphEdge {
    GraphEdge {
        relationship_id: cooccurrence_relationship_id(row.pair),
        source: a.id,
        target: b.id,
        relationship_type: CO_OCCURS_WITH.to_string(),
        // 共現不是語意關係，不給信心值。
        confidence: 0.0,
        // 對應計算時間（mapped_at），不是文件發布時間。
        first_seen: row.first_seen,
        last_seen: row.last_seen,
        document_count: Some(row.document_count),
    }
}

impl<R, G> GraphWorker<R, G>
where
    R: RelationalStore + ChunkEntityStore,
    G: GraphStore + CooccurrenceEdgeStore,
{
    /// 處理一則 `cooccurrence.changed` payload，並累加指標。
    ///
    /// 回 [`GraphWorkerError::InvalidCooccurrencePayload`] 時 `invalid` 已 +1、圖未動；
    /// 呼叫端以 [`GraphWorkerError::is_poison`] 判斷要寫 failed_events 並提交。
    pub async fn process_cooccurrence_changed(
        &self,
        payload: &Value,
    ) -> Result<CooccurrenceReport, GraphWorkerError> {
        let parsed = match parse_cooccurrence_changed(payload) {
            Ok(parsed) => parsed,
            Err(err) => {
                self.metrics().inc(METRIC_INVALID, 1);
                return Err(err);
            }
        };
        let report = apply_cooccurrence_changed(self.store(), self.graph(), &parsed).await?;
        let m = self.metrics();
        m.inc(METRIC_APPLIED, report.applied);
        m.inc(METRIC_DELETED, report.deleted);
        m.inc(METRIC_SKIPPED_MERGED, report.skipped_merged);
        m.inc(METRIC_SKIPPED_MISSING, report.skipped_missing);
        tracing::debug!(
            document_id = %parsed.document_id,
            part = parsed.part,
            parts = parsed.parts,
            ?report,
            "cooccurrence.changed 已投影"
        );
        Ok(report)
    }
}

impl<R, G> GraphWorker<R, G>
where
    R: RelationalStore + ChunkEntityStore,
    G: GraphStore + ProjectionStore + CooccurrenceEdgeStore,
{
    /// `--rebuild` 第二階段（ADR-016 D9 M4-4）：`list_cooccurrences` 分頁，每對走 [`apply_pair`]
    /// （帶本次 `epoch`），全部成功後分批 sweep 過時共現邊。
    ///
    /// # 什麼時候不 sweep
    ///
    /// * 任何 `Err`（分頁讀取失敗、停止訊號）：直接往上丟，**不會走到 sweep**。
    ///   這時還沒重寫的有效邊仍是舊 epoch，sweep 會把它們刪掉。
    /// * 有配對寫入失敗（`failed > 0`）：那幾對的舊邊仍是舊 epoch，sweep 會刪掉有效邊，
    ///   所以標 [`SweepState::Skipped`] 回 `Ok`（同 relationship 階段：單筆失敗仍是 Completed）。
    ///
    /// sweep 判準與正確性論證見 `storage_core::graph_projection` 模組說明與
    /// `docs/developer/graph-worker.md`「共現階段與 sweep」。
    pub(crate) async fn rebuild_cooccurrence_stage(
        &self,
        options: &RebuildOptions,
        epoch: Uuid,
        status: &mut RebuildStatus,
        stop: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<CooccurrenceRebuildStatus, GraphWorkerError> {
        let page_size = options.page_size.clamp(1, COOCCURRENCE_LIST_LIMIT_MAX);
        // 共現階段開始時的圖後端時間。之後（不論哪個行程）寫入的共現邊 projected_at_ms ≥ 它，
        // sweep 不會動。必須在掃第一頁**之前**取。
        let phase_started_ms = self.graph().projection_clock_ms().await?;
        let mut cooc = CooccurrenceRebuildStatus {
            epoch: Some(epoch),
            ..CooccurrenceRebuildStatus::default()
        };
        status.cooccurrence = Some(cooc.clone());
        self.record_rebuild_status(status).await;

        let m = self.metrics();
        let mut cursor: Option<EntityPair> = None;
        loop {
            let page = self.store().list_cooccurrences(cursor, page_size).await?;
            let got = page.len() as u32;
            if page.is_empty() {
                break;
            }
            cursor = page.last().map(|row| row.pair);
            for row in page {
                cooc.scanned += 1;
                match apply_pair(self.store(), self.graph(), row.pair, Some(epoch)).await {
                    Ok(PairOutcome::Applied) => {
                        cooc.applied += 1;
                        m.inc(METRIC_APPLIED, 1);
                    }
                    Ok(PairOutcome::Deleted) => {
                        // 掃到之後、處理之前被歸零刪列（race）。
                        cooc.deleted += 1;
                        m.inc(METRIC_DELETED, 1);
                    }
                    Ok(PairOutcome::SkippedMerged) => {
                        cooc.skipped_merged += 1;
                        m.inc(METRIC_SKIPPED_MERGED, 1);
                    }
                    Ok(PairOutcome::SkippedMissing) => {
                        cooc.skipped_missing += 1;
                        m.inc(METRIC_SKIPPED_MISSING, 1);
                    }
                    Err(err) => {
                        cooc.failed += 1;
                        m.inc(METRIC_REBUILD_FAILED, 1);
                        tracing::error!(
                            error = %err,
                            a = %row.pair.a(),
                            b = %row.pair.b(),
                            "rebuild 寫入一對共現邊失敗。這一對不會出現在圖上，\
                             而且本次 rebuild 不會 sweep 過時共現邊（否則會連這對的舊邊一起刪）；\
                             修好後再跑 --rebuild"
                        );
                    }
                }
            }
            status.cooccurrence = Some(cooc.clone());
            self.record_rebuild_status(status).await;
            tracing::info!(
                scanned = cooc.scanned,
                applied = cooc.applied,
                skipped_merged = cooc.skipped_merged,
                skipped_missing = cooc.skipped_missing,
                failed = cooc.failed,
                "rebuild 共現階段進度"
            );
            if got < page_size {
                break;
            }
            check_stop(stop, cooc.scanned)?;
        }

        if cooc.failed > 0 {
            cooc.sweep = SweepState::Skipped;
            tracing::warn!(
                failed = cooc.failed,
                "共現階段有配對寫入失敗，不 sweep 過時共現邊。圖上可能仍有 PG 已沒有的共現邊；\
                 修好寫入失敗的原因後再跑 --rebuild"
            );
            return Ok(cooc);
        }
        check_stop(stop, cooc.scanned)?;

        let batch = storage_core::clamp_sweep_batch(options.sweep_batch);
        loop {
            let n = self
                .graph()
                .sweep_stale_cooccurrence_edges(epoch, phase_started_ms, batch)
                .await?;
            cooc.swept += n;
            m.inc(METRIC_SWEPT, n);
            if n < u64::from(batch) {
                break;
            }
            status.cooccurrence = Some(cooc.clone());
            self.record_rebuild_status(status).await;
            // 停在批與批之間：已刪的都是過時邊，部分 sweep 無害。
            check_stop(stop, cooc.scanned)?;
        }
        cooc.sweep = SweepState::Completed;
        tracing::info!(
            %epoch,
            scanned = cooc.scanned,
            applied = cooc.applied,
            deleted = cooc.deleted,
            skipped_merged = cooc.skipped_merged,
            skipped_missing = cooc.skipped_missing,
            swept = cooc.swept,
            "rebuild 共現階段完成"
        );
        Ok(cooc)
    }
}

fn check_stop(
    stop: Option<&tokio::sync::watch::Receiver<bool>>,
    scanned: u64,
) -> Result<(), GraphWorkerError> {
    if stop.is_some_and(|s| *s.borrow()) {
        tracing::warn!(scanned, "收到停止訊號，rebuild 共現階段中斷，不 sweep");
        return Err(GraphWorkerError::Interrupted { scanned });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use chrono::{DateTime, TimeZone, Utc};
    use core_model::{Document, DocumentType, EntityType};
    use core_observability::MetricsRegistry;
    use serde_json::json;
    use storage_core::conformance::find_workspace_root;
    use storage_core::mock::MockGraphStore;
    use storage_core::{
        ChunkEntity, ChunkEntitySource, DocumentMapping, GraphTraversalOptions, MappingState,
    };

    use crate::error::GraphWorkerError;
    use storage_sqlite::SqliteEmbeddedStore;

    use super::*;

    fn ts(hour: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 8, hour, 0, 0).unwrap()
    }

    fn entity(name: &str) -> Entity {
        Entity {
            id: Uuid::now_v7(),
            entity_type: EntityType::Organization,
            name: name.into(),
            normalized_name: name.to_ascii_lowercase(),
            description: None,
            confidence: 0.9,
            first_seen: ts(0),
            last_seen: ts(0),
            merged_into: None,
            attributes: json!({}),
        }
    }

    fn document() -> Document {
        Document {
            id: Uuid::now_v7(),
            object_type: DocumentType::Article,
            schema_version: "1.0".into(),
            title: Some("cooc-graph-test".into()),
            body: Some("甲與乙".into()),
            summary: None,
            language: Some("zh".into()),
            author: None,
            published_at: None,
            modified_at: None,
            observed_at: ts(0),
            collected_at: ts(0),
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

    /// 一份文件的 mapping：`entities` 全在同一段，`with_pair` 決定這份文件是否貢獻該對。
    fn mapping(doc: Uuid, entities: &[Uuid], with_pair: bool, hour: u32) -> DocumentMapping {
        let chunk = Uuid::new_v5(&Uuid::NAMESPACE_OID, doc.as_bytes());
        DocumentMapping {
            document_id: doc,
            entities: entities
                .iter()
                .enumerate()
                .map(|(i, e)| ChunkEntity {
                    chunk_id: chunk,
                    document_id: doc,
                    entity_id: *e,
                    source: ChunkEntitySource::Extraction,
                    mention_count: 1,
                    first_char: u32::try_from(i).unwrap() * 3,
                })
                .collect(),
            pairs: if with_pair {
                EntityPair::new(entities[0], entities[1])
                    .into_iter()
                    .collect()
            } else {
                Default::default()
            },
            state: MappingState {
                chunk_strategy: "fixed".into(),
                chunk_strategy_version: 1,
                chunk_ids_hash: format!("hash-{chunk}"),
                extractor_version: "graph-worker-test".into(),
                mapper_version: 1,
                skipped_chunks: 0,
                mapped_at: ts(hour),
            },
        }
    }

    fn event(doc: Uuid, pairs: &[[Uuid; 2]]) -> Value {
        json!({ "document_id": doc, "pairs": pairs, "part": 1, "parts": 1 })
    }

    struct Harness {
        worker: GraphWorker<SqliteEmbeddedStore, MockGraphStore>,
        path: PathBuf,
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", self.path.display()));
            }
        }
    }

    impl Harness {
        async fn open() -> Self {
            let root = find_workspace_root().expect("workspace root");
            let path = root.join(format!("var/osint-graph-cooc-{}.sqlite", Uuid::now_v7()));
            let store = SqliteEmbeddedStore::connect(&path)
                .await
                .expect("開 SQLite");
            store.migrate().await.expect("migrate");
            let worker = GraphWorker::new(
                store,
                MockGraphStore::new(),
                MetricsRegistry::new(),
                "osint-graph-test",
            );
            Self { worker, path }
        }

        fn db(&self) -> &SqliteEmbeddedStore {
            self.worker.store()
        }

        fn graph(&self) -> &MockGraphStore {
            self.worker.graph()
        }

        /// 兩個實體（回傳時已排成 a < b）＋ 一份貢獻該對的文件。
        async fn seed_pair(&self) -> (Entity, Entity, Uuid) {
            let mut x = entity("acme");
            let mut y = entity("globex");
            if x.id > y.id {
                std::mem::swap(&mut x, &mut y);
            }
            self.db().put_entity(&x).await.unwrap();
            self.db().put_entity(&y).await.unwrap();
            let doc = self.add_doc(&[x.id, y.id], true, 1).await;
            (x, y, doc)
        }

        async fn add_doc(&self, entities: &[Uuid], with_pair: bool, hour: u32) -> Uuid {
            let doc = document();
            self.db().put_document(&doc).await.unwrap();
            self.db()
                .replace_document_mapping(&mapping(doc.id, entities, with_pair, hour))
                .await
                .unwrap();
            doc.id
        }

        fn metric(&self, name: &str) -> u64 {
            self.worker
                .metrics()
                .render_prometheus()
                .lines()
                .find_map(|l| l.strip_prefix(&format!("{name} ")))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0)
        }

        /// 繞過 FK 直接刪實體列，模擬「配對還在、一端實體已不存在」（正式流程不刪 entity，
        /// 但投影不能因此寫出指向不存在節點的邊）。
        async fn force_delete_entity(&self, id: Uuid) {
            let opts = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&self.path)
                .foreign_keys(false);
            let pool = sqlx::SqlitePool::connect_with(opts).await.unwrap();
            sqlx::query("DELETE FROM entities WHERE id = ?1")
                .bind(id.to_string())
                .execute(&pool)
                .await
                .unwrap();
            pool.close().await;
        }
    }

    #[test]
    fn relationship_id_is_stable_v5_golden_value() {
        // 釘住 namespace 與 key 格式：改任何一個都會讓舊邊刪不掉。
        let a = Uuid::parse_str("00000000-0000-7000-8000-000000000001").unwrap();
        let b = Uuid::parse_str("00000000-0000-7000-8000-000000000002").unwrap();
        let pair = EntityPair::new(b, a).unwrap();
        let rid = cooccurrence_relationship_id(pair);
        assert_eq!(rid.get_version_num(), 5);
        assert_eq!(rid.to_string(), "0b91443e-31d6-5ed8-80e5-e977d45094ce");
        assert_eq!(
            rid,
            cooccurrence_relationship_id(EntityPair::new(a, b).unwrap())
        );
    }

    #[tokio::test]
    async fn applied_edge_has_count_direction_and_v5_id() {
        let h = Harness::open().await;
        let (a, b, _) = h.seed_pair().await;
        h.add_doc(&[a.id, b.id], true, 3).await;

        let report = h
            .worker
            .process_cooccurrence_changed(&event(Uuid::now_v7(), &[[a.id, b.id]]))
            .await
            .unwrap();
        assert_eq!(report.applied, 1);

        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        let edge = h.graph().stored_edge(&rid).expect("共現邊應已寫入");
        assert_eq!(edge.relationship_type, CO_OCCURS_WITH);
        assert_eq!(edge.source, a.id, "方向固定 a → b");
        assert_eq!(edge.target, b.id);
        assert_eq!(edge.document_count, Some(2));
        assert!(
            edge.confidence.abs() < f64::EPSILON,
            "共現邊 confidence 應為 0"
        );
        assert_eq!(edge.first_seen, ts(1), "first_seen 是第一次對應計算時間");
        assert_eq!(edge.last_seen, ts(3), "last_seen 是最近一次對應計算時間");
        assert_eq!(h.metric(METRIC_APPLIED), 1);
    }

    #[tokio::test]
    async fn replaying_same_event_is_idempotent() {
        let h = Harness::open().await;
        let (a, b, doc) = h.seed_pair().await;
        let payload = event(doc, &[[a.id, b.id]]);
        h.worker
            .process_cooccurrence_changed(&payload)
            .await
            .unwrap();
        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        let first = h.graph().stored_edge(&rid).unwrap();
        for _ in 0..3 {
            h.worker
                .process_cooccurrence_changed(&payload)
                .await
                .unwrap();
        }
        assert_eq!(h.graph().stored_edge(&rid).unwrap(), first);
    }

    #[tokio::test]
    async fn zeroed_pair_deletes_edge_and_missing_edge_delete_is_ok() {
        let h = Harness::open().await;
        let (a, b, doc) = h.seed_pair().await;
        let payload = event(doc, &[[a.id, b.id]]);
        h.worker
            .process_cooccurrence_changed(&payload)
            .await
            .unwrap();
        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        assert!(h.graph().stored_edge(&rid).is_some());

        // 這份文件不再貢獻該對 → 計數歸零、PG 刪列。
        h.db()
            .replace_document_mapping(&mapping(doc, &[a.id, b.id], false, 2))
            .await
            .unwrap();
        let report = h
            .worker
            .process_cooccurrence_changed(&payload)
            .await
            .unwrap();
        assert_eq!(report.deleted, 1);
        assert!(h.graph().stored_edge(&rid).is_none(), "歸零後邊應被刪");

        // 邊已不存在，再收一次仍成功。
        let report = h
            .worker
            .process_cooccurrence_changed(&payload)
            .await
            .unwrap();
        assert_eq!(report.deleted, 1);
        assert_eq!(h.metric(METRIC_DELETED), 2);
    }

    #[tokio::test]
    async fn out_of_order_events_converge_to_pg_value() {
        // 同一對兩則事件：doc1 對應後（count=1）發 e1、doc2 對應後（count=2）發 e2。
        // 兩種處理順序，最終邊上的 document_count 都必須是 PG 當下值。
        for reversed in [false, true] {
            let h = Harness::open().await;
            let (a, b, doc1) = h.seed_pair().await;
            let e1 = event(doc1, &[[a.id, b.id]]);
            let doc2 = h.add_doc(&[a.id, b.id], true, 2).await;
            let e2 = event(doc2, &[[a.id, b.id]]);
            let order = if reversed { [&e2, &e1] } else { [&e1, &e2] };
            for e in order {
                h.worker.process_cooccurrence_changed(e).await.unwrap();
            }
            let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
            let pg = h
                .db()
                .get_cooccurrence(EntityPair::new(a.id, b.id).unwrap())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pg.document_count, 2);
            assert_eq!(
                h.graph().stored_edge(&rid).unwrap().document_count,
                Some(pg.document_count),
                "reversed={reversed}"
            );

            // 再讓計數往下掉（doc2 不再貢獻），舊的 e2 晚到也只會寫 PG 當下值 1。
            h.db()
                .replace_document_mapping(&mapping(doc2, &[a.id, b.id], false, 4))
                .await
                .unwrap();
            h.worker.process_cooccurrence_changed(&e2).await.unwrap();
            h.worker.process_cooccurrence_changed(&e1).await.unwrap();
            assert_eq!(
                h.graph().stored_edge(&rid).unwrap().document_count,
                Some(1),
                "reversed={reversed}"
            );
        }
    }

    #[tokio::test]
    async fn merged_endpoint_is_skipped_and_counted() {
        let h = Harness::open().await;
        let (a, b, doc) = h.seed_pair().await;
        let survivor = entity("survivor");
        h.db().put_entity(&survivor).await.unwrap();
        let mut merged = b.clone();
        merged.merged_into = Some(survivor.id);
        h.db().put_entity(&merged).await.unwrap();

        let report = h
            .worker
            .process_cooccurrence_changed(&event(doc, &[[a.id, b.id]]))
            .await
            .unwrap();
        assert_eq!(report.skipped_merged, 1);
        assert_eq!(report.applied, 0);
        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        assert!(h.graph().stored_edge(&rid).is_none());
        assert_eq!(h.metric(METRIC_SKIPPED_MERGED), 1);
    }

    #[tokio::test]
    async fn merged_endpoint_removes_previously_projected_edge() {
        let h = Harness::open().await;
        let (a, b, doc) = h.seed_pair().await;
        let payload = event(doc, &[[a.id, b.id]]);
        h.worker
            .process_cooccurrence_changed(&payload)
            .await
            .unwrap();
        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        assert!(h.graph().stored_edge(&rid).is_some());

        let survivor = entity("survivor");
        h.db().put_entity(&survivor).await.unwrap();
        let mut merged = a.clone();
        merged.merged_into = Some(survivor.id);
        h.db().put_entity(&merged).await.unwrap();
        h.worker
            .process_cooccurrence_changed(&payload)
            .await
            .unwrap();
        assert!(
            h.graph().stored_edge(&rid).is_none(),
            "一端合併後圖上不該留指向被併實體的共現邊"
        );
    }

    #[tokio::test]
    async fn missing_endpoint_is_skipped_and_counted() {
        let h = Harness::open().await;
        let (a, b, doc) = h.seed_pair().await;
        h.force_delete_entity(b.id).await;
        assert!(h.db().get_entity(b.id).await.unwrap().is_none());
        assert!(
            h.db()
                .get_cooccurrence(EntityPair::new(a.id, b.id).unwrap())
                .await
                .unwrap()
                .is_some(),
            "前提：PG 仍有這對的列"
        );

        let report = h
            .worker
            .process_cooccurrence_changed(&event(doc, &[[a.id, b.id]]))
            .await
            .unwrap();
        assert_eq!(report.skipped_missing, 1);
        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        assert!(h.graph().stored_edge(&rid).is_none());
        assert_eq!(h.metric(METRIC_SKIPPED_MISSING), 1);
    }

    #[tokio::test]
    async fn invalid_payloads_are_poison_and_do_not_touch_graph() {
        let h = Harness::open().await;
        let (a, b, doc) = h.seed_pair().await;
        let too_many: Vec<[Uuid; 2]> = (0..=COOCCURRENCE_CHANGED_MAX_PAIRS)
            .map(|_| {
                let x = Uuid::now_v7();
                let y = Uuid::now_v7();
                [x.min(y), x.max(y)]
            })
            .collect();
        let cases = [
            ("a>b", event(doc, &[[b.id, a.id]])),
            ("a==b", event(doc, &[[a.id, a.id]])),
            ("超過 500 對", event(doc, &too_many)),
            (
                "parts=0",
                json!({ "document_id": doc, "pairs": [[a.id, b.id]], "part": 1, "parts": 0 }),
            ),
            (
                "part>parts",
                json!({ "document_id": doc, "pairs": [[a.id, b.id]], "part": 3, "parts": 2 }),
            ),
            (
                "part=0",
                json!({ "document_id": doc, "pairs": [[a.id, b.id]], "part": 0, "parts": 1 }),
            ),
            (
                "缺欄位",
                json!({ "document_id": doc, "pairs": [[a.id, b.id]] }),
            ),
        ];
        for (label, payload) in &cases {
            let err = h
                .worker
                .process_cooccurrence_changed(payload)
                .await
                .expect_err(label);
            assert!(err.is_poison(), "{label}：{err}");
        }
        assert_eq!(h.metric(METRIC_INVALID), cases.len() as u64);
        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        assert!(h.graph().stored_edge(&rid).is_none(), "壞 payload 不寫圖");
        assert_eq!(h.metric(METRIC_APPLIED), 0);

        // 剛好 500 對是合法上限。
        let ok: Vec<[Uuid; 2]> = too_many[..COOCCURRENCE_CHANGED_MAX_PAIRS].to_vec();
        let parsed = parse_cooccurrence_changed(&event(doc, &ok)).unwrap();
        assert_eq!(parsed.pairs.len(), COOCCURRENCE_CHANGED_MAX_PAIRS);
    }

    #[tokio::test]
    async fn projected_edge_is_hidden_from_readers_but_stored() {
        let h = Harness::open().await;
        let (a, b, doc) = h.seed_pair().await;
        h.worker
            .process_cooccurrence_changed(&event(doc, &[[a.id, b.id]]))
            .await
            .unwrap();
        let rid = cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap());
        assert!(h.graph().stored_edge(&rid).is_some(), "儲存層看得到");
        for id in [a.id, b.id] {
            let n = h
                .graph()
                .neighbors(&id, &GraphTraversalOptions::one_hop())
                .await
                .unwrap();
            assert!(n.is_empty(), "M4-1 讀取端排除：neighbors 不含共現鄰居");
        }
    }

    // ------------------------------------------------------------- M4-4 rebuild

    fn rebuild_opts(page_size: u32, sweep_batch: u32) -> RebuildOptions {
        RebuildOptions {
            drop_graph: false,
            page_size,
            sweep_batch,
        }
    }

    fn rid(a: &Entity, b: &Entity) -> Uuid {
        cooccurrence_relationship_id(EntityPair::new(a.id, b.id).unwrap())
    }

    impl Harness {
        /// 兩個新實體＋一份貢獻該對的文件，回傳 (a, b) 已排成 a < b。
        async fn seed_named_pair(&self, x: &str, y: &str) -> (Entity, Entity) {
            let mut x = entity(x);
            let mut y = entity(y);
            if x.id > y.id {
                std::mem::swap(&mut x, &mut y);
            }
            self.db().put_entity(&x).await.unwrap();
            self.db().put_entity(&y).await.unwrap();
            self.add_doc(&[x.id, y.id], true, 1).await;
            (x, y)
        }

        /// 直接在圖上放一條共現邊（含節點），epoch 由呼叫端指定，模擬「之前某次 rebuild 寫的」。
        async fn put_graph_cooc(&self, a: &Entity, b: &Entity, count: u32, epoch: Option<Uuid>) {
            self.graph()
                .upsert_node(&graph_node(a).unwrap())
                .await
                .unwrap();
            self.graph()
                .upsert_node(&graph_node(b).unwrap())
                .await
                .unwrap();
            let edge = GraphEdge {
                relationship_id: rid(a, b),
                source: a.id,
                target: b.id,
                relationship_type: CO_OCCURS_WITH.into(),
                confidence: 0.0,
                first_seen: ts(0),
                last_seen: ts(0),
                document_count: Some(count),
            };
            self.graph()
                .upsert_cooccurrence_edge(&edge, epoch)
                .await
                .unwrap();
        }

        fn cooc_edge_count(&self) -> usize {
            // 測試圖上只有共現邊。
            self.graph().stored_edge_count()
        }
    }

    /// 漂移三種：圖上多一條（PG 沒有、舊 epoch）、少一條（PG 有、圖上沒有）、計數錯一條。
    /// rebuild 後三者都與 PG 對齊，且報告／ProjectionState 計數正確。
    #[tokio::test]
    async fn rebuild_realigns_extra_missing_and_wrong_count_edges() {
        let h = Harness::open().await;
        let (a, b) = h.seed_named_pair("alpha", "beta").await; // 少一條
        let (c, d) = h.seed_named_pair("gamma", "delta").await; // 計數錯
        h.add_doc(&[c.id, d.id], true, 2).await; // PG count = 2
        h.put_graph_cooc(&c, &d, 7, Some(Uuid::now_v7())).await;
        // 多一條：圖上有、PG 沒有（實體在 PG 存在，但沒有任何文件貢獻）。
        let mut e = entity("epsilon");
        let mut f = entity("zeta");
        if e.id > f.id {
            std::mem::swap(&mut e, &mut f);
        }
        h.db().put_entity(&e).await.unwrap();
        h.db().put_entity(&f).await.unwrap();
        h.put_graph_cooc(&e, &f, 3, Some(Uuid::now_v7())).await;
        assert_eq!(h.cooc_edge_count(), 2, "前提：圖上 c-d、e-f 兩條");

        let report = h.worker.rebuild(rebuild_opts(1, 1000)).await.unwrap();
        let c_report = &report.cooccurrence;
        assert_eq!(c_report.scanned, 2);
        assert_eq!(c_report.applied, 2);
        assert_eq!(c_report.swept, 1, "只刪 e-f");
        assert_eq!(c_report.sweep, SweepState::Completed);

        assert!(h.graph().stored_edge(&rid(&a, &b)).is_some(), "缺的補上");
        assert_eq!(
            h.graph().stored_edge(&rid(&c, &d)).unwrap().document_count,
            Some(2),
            "計數改成 PG 值"
        );
        assert!(
            h.graph().stored_edge(&rid(&e, &f)).is_none(),
            "多的被 sweep"
        );
        assert_eq!(h.cooc_edge_count(), 2);
        assert_eq!(
            h.graph().cooccurrence_epoch(&rid(&a, &b)),
            Some(c_report.epoch),
            "rebuild 寫的邊帶本次 epoch"
        );

        let status = h.graph().rebuild_status("osint-graph-test").await.unwrap();
        assert_eq!(status.state, storage_core::RebuildState::Completed);
        assert_eq!(status.cooccurrence.as_ref(), Some(c_report));
        assert_eq!(h.metric(METRIC_SWEPT), 1);
    }

    /// rebuild 進行中另一個行程（事件路徑，epoch = null）寫入的共現邊，sweep 不能刪。
    ///
    /// 情境：rebuild 的掃描游標已經過了 (c, d) 的位置之後，cooccurrence-worker 才新增這一對並發事件，
    /// graph-worker 常駐 consumer 寫入（epoch = null）。rebuild 本次沒掃到它，epoch 不是本次——
    /// 只看 epoch 的 sweep 會把這條**有效**的邊刪掉。這裡讓 rebuild 掃不到它（PG 掃描時沒有這列），
    /// 並在 rebuild 寫第一條邊之後注入事件寫入。
    #[tokio::test]
    async fn rebuild_sweep_keeps_edges_written_by_events_during_rebuild() {
        let h = Harness::open().await;
        let (a, b) = h.seed_named_pair("alpha", "beta").await;
        let mut c = entity("gamma");
        let mut d = entity("delta");
        if c.id > d.id {
            std::mem::swap(&mut c, &mut d);
        }
        h.db().put_entity(&c).await.unwrap();
        h.db().put_entity(&d).await.unwrap();
        h.graph()
            .upsert_node(&graph_node(&c).unwrap())
            .await
            .unwrap();
        h.graph()
            .upsert_node(&graph_node(&d).unwrap())
            .await
            .unwrap();
        h.graph().inject_event_write_during_rebuild(GraphEdge {
            relationship_id: rid(&c, &d),
            source: c.id,
            target: d.id,
            relationship_type: CO_OCCURS_WITH.into(),
            confidence: 0.0,
            first_seen: ts(1),
            last_seen: ts(1),
            document_count: Some(1),
        });

        let report = h.worker.rebuild(rebuild_opts(1, 1000)).await.unwrap();
        assert_eq!(report.cooccurrence.scanned, 1, "前提：rebuild 只掃到 a-b");
        assert_eq!(report.cooccurrence.sweep, SweepState::Completed);
        assert!(h.graph().stored_edge(&rid(&a, &b)).is_some());
        assert_eq!(
            h.graph().cooccurrence_epoch(&rid(&c, &d)),
            Some(None),
            "前提：注入的邊是事件路徑寫的（epoch = null）"
        );
        assert!(
            h.graph().stored_edge(&rid(&c, &d)).is_some(),
            "rebuild 期間事件寫入的邊不能被 sweep 誤刪"
        );
        assert_eq!(report.cooccurrence.swept, 0);
    }

    /// 另一半：epoch = null 的邊不是「永遠不刪」。事件路徑在共現階段開始**之前**寫入、
    /// PG 之後歸零但刪除事件遺失（KNOWN_GAPS §32）的邊，sweep 要能清掉——
    /// 這是「只刪 epoch 非 null」方案做不到的。
    #[tokio::test]
    async fn sweep_uses_write_time_not_only_epoch() {
        let h = Harness::open().await;
        let (a, b) = h.seed_named_pair("alpha", "beta").await;
        // 舊的事件路徑邊：階段開始前寫的、PG 沒有 → 應刪。
        let mut e = entity("old-event");
        let mut f = entity("old-event-2");
        if e.id > f.id {
            std::mem::swap(&mut e, &mut f);
        }
        h.db().put_entity(&e).await.unwrap();
        h.db().put_entity(&f).await.unwrap();
        h.put_graph_cooc(&e, &f, 1, None).await;

        let report = h.worker.rebuild(rebuild_opts(1000, 1000)).await.unwrap();
        assert!(h.graph().stored_edge(&rid(&a, &b)).is_some());
        assert!(
            h.graph().stored_edge(&rid(&e, &f)).is_none(),
            "epoch=null 且早於階段開始、PG 沒有的邊要被 sweep（刪除事件遺失時靠這個收斂）"
        );
        assert_eq!(report.cooccurrence.swept, 1);
    }

    /// 停止訊號在共現階段頁與頁之間 → 回 Interrupted、ProjectionState 標 Failed、sweep 沒做。
    #[tokio::test]
    async fn interrupted_rebuild_does_not_sweep() {
        let h = Harness::open().await;
        h.seed_named_pair("alpha", "beta").await;
        h.seed_named_pair("gamma", "delta").await;
        let mut e = entity("stale-1");
        let mut f = entity("stale-2");
        if e.id > f.id {
            std::mem::swap(&mut e, &mut f);
        }
        h.db().put_entity(&e).await.unwrap();
        h.db().put_entity(&f).await.unwrap();
        h.put_graph_cooc(&e, &f, 1, Some(Uuid::now_v7())).await;

        let (_tx, stop) = tokio::sync::watch::channel(true);
        let err = h
            .worker
            .rebuild_interruptible(rebuild_opts(1, 1000), Some(&stop))
            .await
            .expect_err("停止訊號應中斷");
        assert!(matches!(err, GraphWorkerError::Interrupted { .. }), "{err}");
        assert!(
            h.graph().stored_edge(&rid(&e, &f)).is_some(),
            "中途中斷不 sweep：過時邊仍在（下一次完整 rebuild 才清）"
        );
        let status = h.graph().rebuild_status("osint-graph-test").await.unwrap();
        assert_eq!(status.state, storage_core::RebuildState::Failed);
        assert!(status.last_error.is_some());
        let cooc = status.cooccurrence.expect("共現階段有開始，狀態要留下");
        assert_eq!(cooc.sweep, SweepState::Skipped);
        assert_eq!(cooc.swept, 0);
        assert_eq!(h.metric(METRIC_SWEPT), 0);
    }

    /// 共現階段有一對寫入失敗 → rebuild 照樣 Completed，但不 sweep（否則會刪掉那對的舊有效邊）。
    #[tokio::test]
    async fn pair_write_failure_skips_sweep() {
        let h = Harness::open().await;
        let (a, b) = h.seed_named_pair("alpha", "beta").await;
        let (c, d) = h.seed_named_pair("gamma", "delta").await;
        // c-d 圖上有舊邊（舊 epoch），這次重寫會失敗。
        h.put_graph_cooc(&c, &d, 1, Some(Uuid::now_v7())).await;
        h.graph().fail_cooccurrence_upsert(rid(&c, &d));

        let report = h.worker.rebuild(rebuild_opts(1000, 1000)).await.unwrap();
        assert_eq!(report.cooccurrence.failed, 1);
        assert_eq!(report.cooccurrence.sweep, SweepState::Skipped);
        assert!(h.graph().stored_edge(&rid(&a, &b)).is_some());
        assert!(
            h.graph().stored_edge(&rid(&c, &d)).is_some(),
            "寫入失敗那對的舊邊不能被 sweep 刪掉"
        );
        let status = h.graph().rebuild_status("osint-graph-test").await.unwrap();
        assert_eq!(status.state, storage_core::RebuildState::Completed);
        assert_eq!(
            status.cooccurrence.map(|c| c.sweep),
            Some(SweepState::Skipped)
        );
    }

    /// sweep 分批：過時邊數超過一批（batch=2、過時 5 條）→ 全刪，且回報總數正確。
    #[tokio::test]
    async fn sweep_runs_in_multiple_batches() {
        let h = Harness::open().await;
        h.seed_named_pair("alpha", "beta").await;
        let old_epoch = Some(Uuid::now_v7());
        for i in 0..5 {
            let mut e = entity(&format!("stale-{i}-a"));
            let mut f = entity(&format!("stale-{i}-b"));
            if e.id > f.id {
                std::mem::swap(&mut e, &mut f);
            }
            h.db().put_entity(&e).await.unwrap();
            h.db().put_entity(&f).await.unwrap();
            h.put_graph_cooc(&e, &f, 1, old_epoch).await;
        }
        assert_eq!(h.cooc_edge_count(), 5);
        let report = h.worker.rebuild(rebuild_opts(1000, 2)).await.unwrap();
        assert_eq!(report.cooccurrence.swept, 5);
        assert_eq!(report.cooccurrence.sweep, SweepState::Completed);
        assert_eq!(h.cooc_edge_count(), 1, "只剩 PG 有的那條");
    }

    /// 合併端點的配對：rebuild 不寫、刪殘留邊，計入 skipped_merged；不算 failed、不擋 sweep。
    #[tokio::test]
    async fn rebuild_counts_merged_pairs_as_skipped() {
        let h = Harness::open().await;
        let (a, b) = h.seed_named_pair("alpha", "beta").await;
        h.put_graph_cooc(&a, &b, 1, Some(Uuid::now_v7())).await;
        let survivor = entity("survivor");
        h.db().put_entity(&survivor).await.unwrap();
        let mut merged = b.clone();
        merged.merged_into = Some(survivor.id);
        h.db().put_entity(&merged).await.unwrap();

        let report = h.worker.rebuild(rebuild_opts(1000, 1000)).await.unwrap();
        assert_eq!(report.cooccurrence.skipped_merged, 1);
        assert_eq!(report.cooccurrence.sweep, SweepState::Completed);
        assert!(h.graph().stored_edge(&rid(&a, &b)).is_none());
    }
}
