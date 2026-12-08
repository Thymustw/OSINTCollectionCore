//! `relationship.changed` → Neo4j 圖投影。
//!
//! # 為什麼事件內容不可信
//!
//! payload 只告訴我們「哪條邊變了」。`confidence`／時間戳／型別一律重讀
//! PostgreSQL——那才是 canonical。直接拿 payload 當內容會讓亂序或重放的
//! 事件覆蓋掉較新的狀態。payload 裡的 `relationship_type` **刻意不用**。
//!
//! # 冪等
//!
//! `upsert_node`／`upsert_edge`／`delete_edge` 都是冪等的。同一則事件重送
//! 一萬次還是同一條邊。刻意沒有 provenance claim：投影是可重建的衍生資料。

use chrono::{DateTime, Utc};
use core_jobs::{JobError, JobService};
use core_model::{Entity, JobStatus, Relationship, RelationshipId};
use core_observability::MetricsRegistry;
use serde_json::Value;
use storage_core::codec::encode_enum;
use storage_core::{
    ChunkEntityStore, CooccurrenceEdgeStore, CooccurrenceRebuildStatus, GraphEdge, GraphNode,
    GraphStore, ProjectionCheckpoint, ProjectionStore, RebuildState, RebuildStatus,
    RelationalStore, StorageError, SweepState,
};
use uuid::Uuid;

use crate::error::GraphWorkerError;

/// `job.dispatched` 上 graph-worker 認得的唯一 job type。
/// 其他 type（例如之後的 `collect`）在這個 topic 上也會出現，忽略即可。
pub const GRAPH_REBUILD_JOB_TYPE: &str = "graph_rebuild";

pub const PROCESSOR: &str = "graph-worker";

/// 一則 `relationship.changed` 處理完的結果。給呼叫端記 log 與 metrics。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOutcome {
    /// 兩端都是 Entity，已 upsert 節點與邊。
    Applied {
        relationship_id: RelationshipId,
        /// 這條邊在 canonical 上的 `last_seen`，給 checkpoint 當來源時間戳。
        last_seen: DateTime<Utc>,
    },
    /// 任一端不是 Entity（例如 Document → Entity 的 `mentions`）。
    /// 這是**預期行為**，不是錯誤——那種邊不該投影進圖。
    SkippedNonEntity { relationship_id: RelationshipId },
    /// `change_kind: upserted` 但 PostgreSQL 已查不到這條邊（發出後又被刪，race）。
    /// 已當刪除處理。
    SkippedRace { relationship_id: RelationshipId },
    /// `change_kind: deleted`，已呼叫 `delete_edge`（冪等）。
    Deleted { relationship_id: RelationshipId },
}

impl ProcessOutcome {
    #[must_use]
    pub fn relationship_id(&self) -> RelationshipId {
        match *self {
            Self::Applied {
                relationship_id, ..
            }
            | Self::SkippedNonEntity { relationship_id }
            | Self::SkippedRace { relationship_id }
            | Self::Deleted { relationship_id } => relationship_id,
        }
    }

    fn metric_name(&self) -> &'static str {
        match self {
            Self::Applied { .. } => "osint_graph_worker_applied_total",
            Self::SkippedNonEntity { .. } => "osint_graph_worker_skipped_non_entity_total",
            Self::SkippedRace { .. } => "osint_graph_worker_race_total",
            Self::Deleted { .. } => "osint_graph_worker_deleted_total",
        }
    }
}

/// 一則 `job.dispatched` 處理完的結果。給呼叫端記 log 與 metrics。
///
/// # 為什麼跟 [`ProcessOutcome`] 分開
///
/// `relationship.changed` 的失敗代表「這則事件還沒處理完，不該 commit」；
/// job 的失敗代表「這份工作本身跑失敗了，事件已經消費完」。兩者 commit 語意
/// 相反，混在同一個 enum 會讓呼叫端用錯分支。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobDispatchOutcome {
    /// `job_type` 不是 `graph_rebuild`。已忽略，不是錯誤。
    Ignored { job_type: String },
    /// rebuild 跑完且成功。Job 已轉 `Completed`。
    Completed { job_id: Uuid },
    /// rebuild 回 `Err`。Job 已轉 `Failed`（錯誤訊息寫進 job.error）。
    Failed { job_id: Uuid },
    /// `JobService::transition` 本身失敗（例如 job_id 在 Postgres 查不到）。
    /// 重送也不會讓那個 id 出現，呼叫端仍應 commit。
    TransitionFailed { job_id: Option<Uuid> },
}

impl JobDispatchOutcome {
    fn metric_name(&self) -> &'static str {
        match self {
            Self::Ignored { .. } => "osint_graph_worker_job_ignored_total",
            Self::Completed { .. } => "osint_graph_worker_job_completed_total",
            Self::Failed { .. } | Self::TransitionFailed { .. } => {
                "osint_graph_worker_job_failed_total"
            }
        }
    }
}

/// 從 payload 抽出的變更。`relationship_type` 欄位即使存在也不收——
/// 一律以 PostgreSQL 查到的為準。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedChange {
    pub relationship_id: RelationshipId,
    pub source_object_id: Uuid,
    pub target_object_id: Uuid,
    pub kind: ChangeKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    Upserted,
    Deleted,
}

/// 生產用 graph-worker。`R`／`G` 泛型是為了單元測試能注入
/// `SqliteEmbeddedStore` + `MockGraphStore`；生產路徑是
/// `PostgresCanonicalStore` + `Neo4jStore`。
#[derive(Clone)]
pub struct GraphWorker<R, G> {
    store: R,
    graph: G,
    metrics: MetricsRegistry,
    projection: String,
}

impl<R, G> GraphWorker<R, G> {
    #[must_use]
    pub fn new(
        store: R,
        graph: G,
        metrics: MetricsRegistry,
        projection: impl Into<String>,
    ) -> Self {
        Self {
            store,
            graph,
            metrics,
            projection: projection.into(),
        }
    }

    #[must_use]
    pub fn projection(&self) -> &str {
        &self.projection
    }

    #[must_use]
    pub fn store(&self) -> &R {
        &self.store
    }

    #[must_use]
    pub fn graph(&self) -> &G {
        &self.graph
    }

    #[must_use]
    pub fn metrics(&self) -> &MetricsRegistry {
        &self.metrics
    }
}

impl<R: RelationalStore, G: GraphStore> GraphWorker<R, G> {
    /// 從 `relationship.changed` payload 處理一則變更。
    ///
    /// 事件只用來知道「哪條邊變了」；內容一律重讀 PostgreSQL。
    pub async fn process_change(
        &self,
        payload: &Value,
    ) -> Result<ProcessOutcome, GraphWorkerError> {
        let parsed = parse_change(payload)?;
        let outcome = apply_change(&self.store, &self.graph, parsed).await?;
        self.metrics.inc(outcome.metric_name(), 1);
        Ok(outcome)
    }
}

impl<R, G> GraphWorker<R, G>
where
    R: RelationalStore + ChunkEntityStore,
    G: GraphStore + ProjectionStore + CooccurrenceEdgeStore,
{
    /// 把一批的進度寫進 projection checkpoint。
    ///
    /// # 失敗只 warn，不回錯
    ///
    /// checkpoint 是**可觀測性**，不是資料路徑：邊已經進 Neo4j 了，
    /// 為了一筆進度寫不進去而讓事件重送只會把問題放大。
    /// 但 warn 必須講清楚後果——**lag 會停在舊值**，儀表板上看起來像投影卡住，
    /// 而實際卡住的只有這個計數器。
    pub async fn record_checkpoint(
        &self,
        source_at: Option<DateTime<Utc>>,
        object_id: Option<Uuid>,
    ) {
        let now = Utc::now();
        let existing = match self.graph.checkpoint(&self.projection).await {
            Ok(existing) => existing,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    projection = %self.projection,
                    "讀不到 projection checkpoint，本則的進度不會被累加。\
                     圖投影本身不受影響；後果是 projection lag 會停在舊值（看起來像投影落後）"
                );
                return;
            }
        };
        let mut checkpoint =
            existing.unwrap_or_else(|| ProjectionCheckpoint::empty(&self.projection, now));
        checkpoint.advance(source_at, object_id, 1, now);
        if let Err(err) = self.graph.save_checkpoint(&checkpoint).await {
            tracing::warn!(
                error = %err,
                projection = %self.projection,
                objects_written = checkpoint.objects_written,
                "寫不進 projection checkpoint。圖投影本身不受影響（邊已經在 Neo4j 裡），\
                 後果是 projection lag 會停在舊值、累積計數少算這一則——\
                 看起來像投影落後，實際落後的只有這個計數器"
            );
        }
    }

    /// 寫重建狀態；失敗只 warn。理由同 [`GraphWorker::record_checkpoint`]。
    pub(crate) async fn record_rebuild_status(&self, status: &RebuildStatus) {
        if let Err(err) = self.graph.set_rebuild_status(status).await {
            tracing::warn!(
                error = %err,
                projection = %self.projection,
                state = ?status.state,
                "寫不進 rebuild 狀態。重建本身照常進行；後果是 Operations Center 會顯示\
                 過時的（或完全沒有）重建進度，`--rebuild` 的最終結果請看本行之後的 log 與 exit code"
            );
        }
    }

    /// 從 PostgreSQL 全量重建 Neo4j 投影（CLAUDE.md §5：Neo4j 是可重建的 projection）。
    ///
    /// # 兩個階段
    ///
    /// 1. relationships：`list_relationships` 分頁，每筆走 [`apply_relationship`]。
    /// 2. 共現（ADR-016 D9 M4-4）：`list_cooccurrences` 分頁，每對走 M4-3 的同一支 `apply_pair`
    ///    （帶本次 `rebuild_epoch`），成功後分批 sweep 過時 `CO_OCCURS_WITH`。
    ///    階段 1 回 `Err` 就不進階段 2。
    ///
    /// # 這是「補上缺的」還是「完整重建」
    ///
    /// `drop_graph = false` 時，relationship 邊是**補上缺的**：既有邊會被覆寫成最新內容，
    /// 但**已經不該存在的節點／relationship 邊不會被刪掉**（例如 Entity 在 PostgreSQL 被刪除之後）。
    /// 共現邊則會 sweep（多餘的會被刪）。要真正的完整重建請用 `drop_graph = true`（呼叫 [`GraphStore::wipe`]）。
    ///
    /// Neo4j 沒有 OpenSearch 那種 `refresh`；重建結束不需要額外一步。
    pub async fn rebuild(
        &self,
        options: RebuildOptions,
    ) -> Result<RebuildReport, GraphWorkerError> {
        self.rebuild_interruptible(options, None).await
    }

    /// 同 [`Self::rebuild`]，但每頁之間檢查 `stop`（`core_observability::shutdown_watch`）。
    /// 收到停止訊號回 [`GraphWorkerError::Interrupted`]——呼叫端（job 路徑）會把 job 標 Failed，
    /// 而不是讓行程被 SIGKILL、job 卡在 running。CLI `--rebuild` 用不可中斷的版本。
    pub async fn rebuild_interruptible(
        &self,
        options: RebuildOptions,
        stop: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<RebuildReport, GraphWorkerError> {
        let started_at = Utc::now();
        if options.drop_graph {
            // 狀態要在 wipe **之前**清掉，順序不能反：先寫 Running 再 reset，
            // 那個 Running 會被 reset 一起清掉，於是重建過程中 rebuild_status 是 Idle——
            // 看起來像沒有人在重建，於是有人再開一個。
            if let Err(err) = self.graph.reset_projection(&self.projection).await {
                tracing::warn!(
                    error = %err,
                    projection = %self.projection,
                    "清不掉舊的 projection 狀態。重建照常進行，但 objects_written 會從舊值\
                     繼續累加（--drop 之後應該歸零），那個計數之後會偏高"
                );
            }
            self.graph.wipe().await?;
            tracing::warn!(
                projection = %self.projection,
                "已清空 :Entity 節點與邊（:ProjectionState 未動），將從零重建。\
                 重建完成前圖查詢會回較少的結果（或空結果）"
            );
        }

        let mut status = RebuildStatus {
            projection: self.projection.clone(),
            state: RebuildState::Running,
            started_at: Some(started_at),
            finished_at: None,
            scanned: 0,
            written: 0,
            failed: 0,
            last_error: None,
            cooccurrence: None,
        };
        self.record_rebuild_status(&status).await;

        let epoch = Uuid::now_v7();
        let result = async {
            let mut report = self.rebuild_pages(options, &mut status, stop).await?;
            // 進共現階段前就把 relationship 階段的最終計數寫進 status，
            // 否則共現階段每頁寫回的 status 會停在 relationship 最後一頁的計數。
            status.scanned = report.scanned;
            status.written = report.applied;
            status.failed = report.failed;
            match self
                .rebuild_cooccurrence_stage(&options, epoch, &mut status, stop)
                .await
            {
                Ok(cooc) => {
                    report.cooccurrence = cooc;
                    Ok(report)
                }
                Err(err) => {
                    // 中途失敗：sweep 沒做。標 Skipped 讓 /ops/graph 看得出來。
                    if let Some(cooc) = status.cooccurrence.as_mut() {
                        cooc.sweep = SweepState::Skipped;
                    }
                    Err(err)
                }
            }
        }
        .await;

        status.finished_at = Some(Utc::now());
        match &result {
            Ok(report) => {
                status.state = RebuildState::Completed;
                status.scanned = report.scanned;
                status.written = report.applied;
                status.failed = report.failed;
                status.cooccurrence = Some(report.cooccurrence.clone());
            }
            Err(err) => {
                status.state = RebuildState::Failed;
                status.last_error = Some(StorageError::sanitize(&err.to_string()));
            }
        }
        self.record_rebuild_status(&status).await;
        result
    }

    /// `rebuild` 的主迴圈。拆出來是為了讓外層無論成功或失敗都能寫一次最終狀態——
    /// 內層到處是 `?`，混在一起寫的話早退路徑會讓狀態永遠停在 `Running`。
    async fn rebuild_pages(
        &self,
        options: RebuildOptions,
        status: &mut RebuildStatus,
        stop: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<RebuildReport, GraphWorkerError> {
        let page_size = options.page_size.clamp(1, 100);
        let mut report = RebuildReport::default();
        let mut cursor: Option<RelationshipId> = None;
        let started = std::time::Instant::now();

        loop {
            let page = self.store.list_relationships(cursor, page_size).await?;
            let got = page.len() as u32;
            if page.is_empty() {
                break;
            }
            cursor = page.last().map(|rel| rel.id);

            for rel in page {
                report.scanned += 1;
                match apply_relationship(&self.store, &self.graph, &rel).await {
                    Ok(ProcessOutcome::Applied { last_seen, .. }) => {
                        report.applied += 1;
                        self.metrics.inc("osint_graph_worker_applied_total", 1);
                        self.record_checkpoint(Some(last_seen), Some(rel.id)).await;
                    }
                    Ok(ProcessOutcome::SkippedNonEntity { .. }) => {
                        report.skipped_non_entity += 1;
                        self.metrics
                            .inc("osint_graph_worker_skipped_non_entity_total", 1);
                    }
                    Ok(ProcessOutcome::Deleted { .. } | ProcessOutcome::SkippedRace { .. }) => {
                        // rebuild 掃的是現存的 Relationship 列，不會走到刪除／race。
                    }
                    Err(err) => {
                        report.failed += 1;
                        self.metrics.inc("osint_graph_worker_errors_total", 1);
                        tracing::error!(
                            error = %err,
                            relationship_id = %rel.id,
                            "rebuild 寫入一條邊失敗。這條邊不會出現在圖上；\
                             其餘繼續。要補回請修好後再跑 --rebuild"
                        );
                    }
                }
            }

            status.scanned = report.scanned;
            status.written = report.applied;
            status.failed = report.failed;
            self.record_rebuild_status(status).await;

            tracing::info!(
                scanned = report.scanned,
                applied = report.applied,
                skipped_non_entity = report.skipped_non_entity,
                failed = report.failed,
                elapsed_secs = started.elapsed().as_secs(),
                "rebuild 進度"
            );

            if got < page_size {
                break;
            }
            // 一頁最多 100 筆，實測 12k 筆約要數分鐘；只在頁與頁之間停，避免半頁狀態。
            if stop.is_some_and(|s| *s.borrow()) {
                tracing::warn!(
                    scanned = report.scanned,
                    "收到停止訊號，rebuild 在頁與頁之間中斷"
                );
                return Err(GraphWorkerError::Interrupted {
                    scanned: report.scanned,
                });
            }
        }

        tracing::info!(
            projection = %self.projection,
            scanned = report.scanned,
            applied = report.applied,
            skipped_non_entity = report.skipped_non_entity,
            failed = report.failed,
            elapsed_secs = started.elapsed().as_secs(),
            "rebuild 完成"
        );
        Ok(report)
    }

    /// 處理一則 `job.dispatched` payload。
    ///
    /// `JobService` 由呼叫端持有，不塞進 [`GraphWorker`]：這個 struct 的職責是
    /// 「處理一則 relationship 變更／跑 rebuild」，job 狀態轉移是呼叫端的事。
    /// 方法放在這裡是為了讓單元測試能用同一個 harness 覆蓋三條路徑，
    /// 不要把分流邏輯全堆在 `main.rs`。
    ///
    /// # offset 一律由呼叫端提交
    ///
    /// 這個方法**永遠回 `Ok`**——「job 跑失敗」不是「消費事件失敗」。
    /// 重送同一則 `job.dispatched` 只會讓 already-failed 的 job 再走一次
    /// `Running → Completed/Failed`，`can_transition` 擋下後變成處理失敗、
    /// offset 又不 commit……迴圈。執行完（不管成敗）就該 commit。
    pub async fn process_dispatched_job(
        &self,
        jobs: &JobService<R>,
        payload: &Value,
        page_size: u32,
        stop: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> JobDispatchOutcome {
        let outcome = self
            .process_dispatched_job_inner(jobs, payload, page_size, stop)
            .await;
        self.metrics.inc(outcome.metric_name(), 1);
        outcome
    }

    async fn process_dispatched_job_inner(
        &self,
        jobs: &JobService<R>,
        payload: &Value,
        page_size: u32,
        stop: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> JobDispatchOutcome {
        let job_type = payload
            .get("job_type")
            .and_then(Value::as_str)
            .unwrap_or("");
        if job_type != GRAPH_REBUILD_JOB_TYPE {
            tracing::debug!(
                job_type,
                "job.dispatched 的 job_type 不是 graph_rebuild，graph-worker 忽略"
            );
            return JobDispatchOutcome::Ignored {
                job_type: job_type.to_string(),
            };
        }

        let Some(job_id) = payload
            .get("job_id")
            .and_then(Value::as_str)
            .and_then(|s| Uuid::parse_str(s).ok())
        else {
            tracing::error!(
                payload = %payload,
                "graph_rebuild job.dispatched 缺少合法 job_id。重送也不會讓它出現在 Postgres，提交 offset"
            );
            return JobDispatchOutcome::TransitionFailed { job_id: None };
        };

        tracing::info!(%job_id, "收到 graph_rebuild job，開始非破壞性重建（drop_graph=false）");

        if let Err(err) = jobs.transition(job_id, JobStatus::Running, None).await {
            log_job_transition_error(job_id, "Running", &err);
            return JobDispatchOutcome::TransitionFailed {
                job_id: Some(job_id),
            };
        }

        let rebuild = self
            .rebuild_interruptible(
                RebuildOptions {
                    drop_graph: false,
                    page_size: page_size.max(1),
                    ..RebuildOptions::default()
                },
                stop,
            )
            .await;

        match rebuild {
            Ok(report) => {
                if let Err(err) = jobs.transition(job_id, JobStatus::Completed, None).await {
                    log_job_transition_error(job_id, "Completed", &err);
                    return JobDispatchOutcome::TransitionFailed {
                        job_id: Some(job_id),
                    };
                }
                tracing::info!(
                    %job_id,
                    scanned = report.scanned,
                    applied = report.applied,
                    skipped_non_entity = report.skipped_non_entity,
                    failed = report.failed,
                    cooccurrence = ?report.cooccurrence,
                    "graph_rebuild job 完成"
                );
                JobDispatchOutcome::Completed { job_id }
            }
            Err(err) => {
                if let Err(trans_err) = jobs
                    .transition(job_id, JobStatus::Failed, Some(err.to_string()))
                    .await
                {
                    tracing::error!(
                        error = %trans_err,
                        rebuild_error = %err,
                        %job_id,
                        "graph_rebuild 失敗，且標記 Failed 也失敗。重送不會讓 already-failed 的 job 重跑，提交 offset"
                    );
                    return JobDispatchOutcome::TransitionFailed {
                        job_id: Some(job_id),
                    };
                }
                tracing::error!(
                    error = %err,
                    %job_id,
                    "graph_rebuild job 失敗，已標記 Failed"
                );
                JobDispatchOutcome::Failed { job_id }
            }
        }
    }
}

fn log_job_transition_error(job_id: Uuid, to: &str, err: &JobError) {
    tracing::error!(
        error = %err,
        %job_id,
        to,
        "graph_rebuild job 狀態轉移失敗。重送也不會讓這個 job_id 變成可轉移，提交 offset"
    );
}

/// `--rebuild` 的選項。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildOptions {
    /// 重建前先清空 `:Entity` 節點與邊（不碰 `:ProjectionState`）。
    ///
    /// Entity 在 Postgres 被刪之後，Neo4j 裡對應的節點不會自動消失；
    /// 只有 upsert 沒有 diff-delete。要真正從零開始必須開這個。
    pub drop_graph: bool,
    /// 一次從 PostgreSQL 取幾筆 Relationship（`RelationalStore` 夾在 1..=100）；
    /// 共現階段的 `list_cooccurrences` 也用這個值（夾在 1..=1000）。
    pub page_size: u32,
    /// 共現 sweep 一批最多刪幾條（夾在 1..=`COOCCURRENCE_SWEEP_BATCH_MAX`）。
    /// 正式路徑用預設值；測試設小值驗「超過一批」。
    pub sweep_batch: u32,
}

/// 共現 sweep 預設批次。單批是一個 Neo4j 交易，1,000 條刪除很小。
pub const DEFAULT_SWEEP_BATCH: u32 = 1_000;

impl Default for RebuildOptions {
    fn default() -> Self {
        Self {
            drop_graph: false,
            page_size: 100,
            sweep_batch: DEFAULT_SWEEP_BATCH,
        }
    }
}

/// 重建結果。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RebuildReport {
    /// 掃過的 Relationship 列數（含 Document→Entity）。
    pub scanned: u64,
    /// 成功寫進圖的 Entity→Entity 邊數。
    pub applied: u64,
    /// 因為有一端不是 Entity 而跳過的數量。
    pub skipped_non_entity: u64,
    /// 寫入失敗的筆數。
    pub failed: u64,
    /// 共現階段（ADR-016 D9 M4-4）。上面四個欄位只算 relationship 階段。
    pub cooccurrence: CooccurrenceRebuildStatus,
}

/// 解析 `relationship.changed` payload。
///
/// `relationship_type` 欄位即使存在也**不讀**——一律以 PostgreSQL 查到的為準。
/// 漏用這個欄位不是 bug。
pub fn parse_change(payload: &Value) -> Result<ParsedChange, GraphWorkerError> {
    let relationship_id = required_uuid(payload, "relationship_id")?;
    let source_object_id = required_uuid(payload, "source_object_id")?;
    let target_object_id = required_uuid(payload, "target_object_id")?;
    let kind = match payload.get("change_kind").and_then(Value::as_str) {
        Some("upserted") => ChangeKind::Upserted,
        Some("deleted") => ChangeKind::Deleted,
        Some(other) => {
            return Err(GraphWorkerError::InvalidChangeKind {
                got: other.to_string(),
            });
        }
        None => {
            return Err(GraphWorkerError::MissingField {
                field: "change_kind".into(),
            });
        }
    };
    Ok(ParsedChange {
        relationship_id,
        source_object_id,
        target_object_id,
        kind,
    })
}

fn required_uuid(payload: &Value, field: &str) -> Result<Uuid, GraphWorkerError> {
    payload
        .get(field)
        .and_then(Value::as_str)
        .and_then(|s| Uuid::parse_str(s).ok())
        .ok_or_else(|| GraphWorkerError::MissingField {
            field: field.into(),
        })
}

async fn apply_change<R: RelationalStore, G: GraphStore>(
    store: &R,
    graph: &G,
    parsed: ParsedChange,
) -> Result<ProcessOutcome, GraphWorkerError> {
    match parsed.kind {
        ChangeKind::Deleted => {
            graph.delete_edge(&parsed.relationship_id).await?;
            tracing::info!(
                relationship_id = %parsed.relationship_id,
                source_object_id = %parsed.source_object_id,
                target_object_id = %parsed.target_object_id,
                "圖邊已刪（change_kind=deleted；delete_edge 冪等，邊不存在也 Ok）"
            );
            Ok(ProcessOutcome::Deleted {
                relationship_id: parsed.relationship_id,
            })
        }
        ChangeKind::Upserted => {
            let Some(rel) = store.get_relationship(parsed.relationship_id).await? else {
                // 邊在事件發出後又被刪了。視同 deleted，不是錯誤。
                graph.delete_edge(&parsed.relationship_id).await?;
                tracing::info!(
                    relationship_id = %parsed.relationship_id,
                    source_object_id = %parsed.source_object_id,
                    target_object_id = %parsed.target_object_id,
                    "upserted 事件對應的 Relationship 已不在 Postgres（race：發出後被刪），\
                     已當刪除處理。這不是錯誤"
                );
                return Ok(ProcessOutcome::SkippedRace {
                    relationship_id: parsed.relationship_id,
                });
            };
            apply_relationship(store, graph, &rel).await
        }
    }
}

/// 把一條 canonical Relationship 投影進圖。事件路徑與 rebuild 共用，不要複製一份。
///
/// 兩端都必須是 Entity；任一端 `get_entity` 回 `None` 就跳過。
pub async fn apply_relationship<R: RelationalStore, G: GraphStore>(
    store: &R,
    graph: &G,
    rel: &Relationship,
) -> Result<ProcessOutcome, GraphWorkerError> {
    let source = store.get_entity(rel.source_object_id).await?;
    let target = store.get_entity(rel.target_object_id).await?;
    let (Some(source), Some(target)) = (source, target) else {
        tracing::debug!(
            relationship_id = %rel.id,
            source_object_id = %rel.source_object_id,
            target_object_id = %rel.target_object_id,
            "這條邊有一端不是 Entity，不投影進圖。Document→Entity（例如 mentions）是預期行為，不是錯誤"
        );
        return Ok(ProcessOutcome::SkippedNonEntity {
            relationship_id: rel.id,
        });
    };

    graph.upsert_node(&graph_node(&source)?).await?;
    graph.upsert_node(&graph_node(&target)?).await?;
    graph.upsert_edge(&graph_edge(rel)?).await?;
    tracing::debug!(
        relationship_id = %rel.id,
        source = %source.id,
        target = %target.id,
        "圖邊已 upsert"
    );
    Ok(ProcessOutcome::Applied {
        relationship_id: rel.id,
        last_seen: rel.last_seen,
    })
}

pub(crate) fn graph_node(entity: &Entity) -> Result<GraphNode, GraphWorkerError> {
    Ok(GraphNode {
        entity_id: entity.id,
        // 用 serde 的 snake_case，與寫進資料庫、API 請求是同一套。
        // 用 Debug 會變成 `Vulnerability`，過濾永遠比不中而且不會報錯。
        entity_type: encode_enum(&entity.entity_type)?,
        display_name: entity.name.clone(),
        attributes: entity.attributes.clone(),
    })
}

fn graph_edge(rel: &Relationship) -> Result<GraphEdge, GraphWorkerError> {
    Ok(GraphEdge {
        relationship_id: rel.id,
        source: rel.source_object_id,
        target: rel.target_object_id,
        relationship_type: encode_enum(&rel.relationship_type)?,
        confidence: rel.confidence,
        first_seen: rel.first_seen,
        last_seen: rel.last_seen,
        // canonical relationship 沒有共現權重；共現邊由 crate::cooccurrence 另外寫。
        document_count: None,
    })
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use chrono::{TimeZone, Utc};
    use core_jobs::JobService;
    use core_model::{Entity, EntityType, JobStatus, Relationship, RelationshipType};
    use serde_json::json;
    use storage_core::conformance::find_workspace_root;
    use storage_core::mock::MockGraphStore;
    use storage_core::{GraphStore, GraphTraversalOptions, RelationalStore};
    use storage_sqlite::SqliteEmbeddedStore;

    use super::*;

    fn ts() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 9, 13, 10, 0, 0).unwrap()
    }

    fn entity(name: &str, entity_type: EntityType) -> Entity {
        Entity {
            id: Uuid::now_v7(),
            entity_type,
            name: name.into(),
            normalized_name: name.to_ascii_lowercase(),
            description: None,
            confidence: 0.9,
            first_seen: ts(),
            last_seen: ts(),
            merged_into: None,
            attributes: json!({}),
        }
    }

    fn relationship(source: Uuid, ty: RelationshipType, target: Uuid) -> Relationship {
        Relationship {
            id: Uuid::now_v7(),
            source_object_id: source,
            relationship_type: ty,
            target_object_id: target,
            confidence: 0.8,
            first_seen: ts(),
            last_seen: ts(),
            evidence_count: 1,
            created_at: ts(),
            updated_at: ts(),
        }
    }

    fn payload(rel: &Relationship, kind: &str) -> Value {
        json!({
            "relationship_id": rel.id,
            "source_object_id": rel.source_object_id,
            "target_object_id": rel.target_object_id,
            "relationship_type": "mentions",
            "change_kind": kind,
        })
    }

    struct Harness {
        worker: GraphWorker<SqliteEmbeddedStore, MockGraphStore>,
        db: SqliteEmbeddedStore,
        path: PathBuf,
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
            let _ = std::fs::remove_file(format!("{}-wal", self.path.display()));
            let _ = std::fs::remove_file(format!("{}-shm", self.path.display()));
        }
    }

    fn cleanup(path: &Path) {
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    async fn open_harness() -> Harness {
        let root = find_workspace_root().expect("workspace root");
        let path: PathBuf = root.join(format!("var/osint-graph-worker-{}.sqlite", Uuid::now_v7()));
        cleanup(&path);
        let writer = SqliteEmbeddedStore::connect(&path)
            .await
            .expect("開 SQLite writer");
        writer.migrate().await.expect("migrate");
        let db = SqliteEmbeddedStore::connect(&path)
            .await
            .expect("開 SQLite reader");
        let worker = GraphWorker::new(
            writer,
            MockGraphStore::new(),
            MetricsRegistry::new(),
            "osint-graph-test",
        );
        Harness { worker, db, path }
    }

    #[test]
    fn payload_without_relationship_id_is_an_error() {
        let err = parse_change(&json!({
            "source_object_id": Uuid::now_v7(),
            "target_object_id": Uuid::now_v7(),
            "change_kind": "upserted",
        }))
        .unwrap_err();
        assert!(matches!(err, GraphWorkerError::MissingField { .. }));
        assert!(err.to_string().contains("relationship_id"), "{err}");
    }

    #[test]
    fn payload_without_change_kind_is_an_error() {
        let err = parse_change(&json!({
            "relationship_id": Uuid::now_v7(),
            "source_object_id": Uuid::now_v7(),
            "target_object_id": Uuid::now_v7(),
        }))
        .unwrap_err();
        assert!(matches!(err, GraphWorkerError::MissingField { .. }));
        assert!(err.to_string().contains("change_kind"), "{err}");
    }

    #[test]
    fn unknown_change_kind_is_an_error() {
        let err = parse_change(&json!({
            "relationship_id": Uuid::now_v7(),
            "source_object_id": Uuid::now_v7(),
            "target_object_id": Uuid::now_v7(),
            "change_kind": "updated",
        }))
        .unwrap_err();
        assert!(matches!(err, GraphWorkerError::InvalidChangeKind { .. }));
        assert!(err.to_string().contains("updated"), "{err}");
    }

    #[test]
    fn relationship_type_in_payload_is_ignored() {
        // 這個欄位存在但 parse_change 不讀它。漏用不是 bug。
        let id = Uuid::now_v7();
        let parsed = parse_change(&json!({
            "relationship_id": id,
            "source_object_id": Uuid::now_v7(),
            "target_object_id": Uuid::now_v7(),
            "relationship_type": "this-is-not-used",
            "change_kind": "upserted",
        }))
        .unwrap();
        assert_eq!(parsed.relationship_id, id);
        assert_eq!(parsed.kind, ChangeKind::Upserted);
    }

    #[tokio::test]
    async fn entity_to_entity_is_applied() {
        let h = open_harness().await;
        let a = entity("alice", EntityType::Person);
        let b = entity("acme", EntityType::Organization);
        h.db.put_entity(&a).await.unwrap();
        h.db.put_entity(&b).await.unwrap();
        let rel = relationship(a.id, RelationshipType::AssociatedWith, b.id);
        h.db.put_relationship(&rel).await.unwrap();

        let outcome = h
            .worker
            .process_change(&payload(&rel, "upserted"))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            ProcessOutcome::Applied {
                relationship_id: rel.id,
                last_seen: rel.last_seen,
            }
        );

        let neighbors = h
            .worker
            .graph()
            .neighbors(&a.id, &GraphTraversalOptions::one_hop())
            .await
            .unwrap();
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0].entity_id, b.id);
        assert_eq!(neighbors[0].entity_type, "organization");
        assert_eq!(neighbors[0].display_name, "acme");
    }

    #[tokio::test]
    async fn document_to_entity_is_skipped() {
        let h = open_harness().await;
        let entity = entity("cve-2026-0001", EntityType::Vulnerability);
        h.db.put_entity(&entity).await.unwrap();
        // source 是一個不存在於 entities 的 UUID，模擬 Document id。
        let document_id = Uuid::now_v7();
        let rel = relationship(document_id, RelationshipType::Mentions, entity.id);
        h.db.put_relationship(&rel).await.unwrap();

        let outcome = h
            .worker
            .process_change(&payload(&rel, "upserted"))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            ProcessOutcome::SkippedNonEntity {
                relationship_id: rel.id
            }
        );
        let neighbors = h
            .worker
            .graph()
            .neighbors(&entity.id, &GraphTraversalOptions::one_hop())
            .await
            .unwrap();
        assert!(neighbors.is_empty(), "Document→Entity 不該進圖");
    }

    #[tokio::test]
    async fn missing_relationship_is_treated_as_race_delete() {
        let h = open_harness().await;
        let a = entity("alice", EntityType::Person);
        let b = entity("acme", EntityType::Organization);
        h.db.put_entity(&a).await.unwrap();
        h.db.put_entity(&b).await.unwrap();
        let rel = relationship(a.id, RelationshipType::AssociatedWith, b.id);
        h.db.put_relationship(&rel).await.unwrap();
        h.worker
            .process_change(&payload(&rel, "upserted"))
            .await
            .unwrap();
        h.db.delete_relationship(rel.id).await.unwrap();

        let outcome = h
            .worker
            .process_change(&payload(&rel, "upserted"))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            ProcessOutcome::SkippedRace {
                relationship_id: rel.id
            }
        );
        let neighbors = h
            .worker
            .graph()
            .neighbors(&a.id, &GraphTraversalOptions::one_hop())
            .await
            .unwrap();
        assert!(neighbors.is_empty(), "race 刪除後圖上不該還有這條邊");
    }

    #[tokio::test]
    async fn deleted_change_kind_removes_edge() {
        let h = open_harness().await;
        let a = entity("alice", EntityType::Person);
        let b = entity("acme", EntityType::Organization);
        h.db.put_entity(&a).await.unwrap();
        h.db.put_entity(&b).await.unwrap();
        let rel = relationship(a.id, RelationshipType::AssociatedWith, b.id);
        h.db.put_relationship(&rel).await.unwrap();
        h.worker
            .process_change(&payload(&rel, "upserted"))
            .await
            .unwrap();

        let outcome = h
            .worker
            .process_change(&payload(&rel, "deleted"))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            ProcessOutcome::Deleted {
                relationship_id: rel.id
            }
        );
        let neighbors = h
            .worker
            .graph()
            .neighbors(&a.id, &GraphTraversalOptions::one_hop())
            .await
            .unwrap();
        assert!(neighbors.is_empty());
    }

    fn job_payload(job_id: Uuid, job_type: &str) -> Value {
        json!({
            "job_id": job_id,
            "job_type": job_type,
            "status": "queued",
            "retry_count": 0,
        })
    }

    #[tokio::test]
    async fn dispatched_job_of_other_type_is_ignored() {
        let h = open_harness().await;
        let jobs = JobService::new(h.db.clone(), None);
        let outcome = h
            .worker
            .process_dispatched_job(&jobs, &job_payload(Uuid::now_v7(), "collect"), 100, None)
            .await;
        assert_eq!(
            outcome,
            JobDispatchOutcome::Ignored {
                job_type: "collect".into()
            }
        );
    }

    #[tokio::test]
    async fn graph_rebuild_job_runs_and_completes() {
        let h = open_harness().await;
        let a = entity("alice", EntityType::Person);
        let b = entity("acme", EntityType::Organization);
        h.db.put_entity(&a).await.unwrap();
        h.db.put_entity(&b).await.unwrap();
        let rel = relationship(a.id, RelationshipType::AssociatedWith, b.id);
        h.db.put_relationship(&rel).await.unwrap();

        let jobs = JobService::new(h.db.clone(), None);
        let job = jobs
            .create(GRAPH_REBUILD_JOB_TYPE, None, None)
            .await
            .unwrap();
        assert_eq!(job.status, JobStatus::Queued);

        let outcome = h
            .worker
            .process_dispatched_job(
                &jobs,
                &job_payload(job.id, GRAPH_REBUILD_JOB_TYPE),
                100,
                None,
            )
            .await;
        assert_eq!(outcome, JobDispatchOutcome::Completed { job_id: job.id });

        let finished = jobs.get(job.id).await.unwrap();
        assert_eq!(finished.status, JobStatus::Completed);
        assert!(finished.started_at.is_some());
        assert!(finished.completed_at.is_some());

        let neighbors = h
            .worker
            .graph()
            .neighbors(&a.id, &GraphTraversalOptions::one_hop())
            .await
            .unwrap();
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0].entity_id, b.id);
    }

    #[tokio::test]
    async fn graph_rebuild_job_marks_failed_when_rebuild_errors() {
        // rebuild 讀的是 GraphWorker 自己的 store。給它一個沒跑過 migrate 的
        // SQLite，list_relationships 會失敗；Job 仍寫在已 migrate 的那份，
        // 才能斷言狀態真的走到 Failed 而不是卡在 Running。
        let jobs_harness = open_harness().await;
        let jobs = JobService::new(jobs_harness.db.clone(), None);
        let job = jobs
            .create(GRAPH_REBUILD_JOB_TYPE, None, None)
            .await
            .unwrap();

        let root = find_workspace_root().expect("workspace root");
        let broken_path: PathBuf = root.join(format!(
            "var/osint-graph-worker-broken-{}.sqlite",
            Uuid::now_v7()
        ));
        cleanup(&broken_path);
        let broken = SqliteEmbeddedStore::connect(&broken_path)
            .await
            .expect("開未 migrate 的 SQLite");
        let worker = GraphWorker::new(
            broken,
            MockGraphStore::new(),
            MetricsRegistry::new(),
            "osint-graph-test",
        );

        let outcome = worker
            .process_dispatched_job(
                &jobs,
                &job_payload(job.id, GRAPH_REBUILD_JOB_TYPE),
                100,
                None,
            )
            .await;
        assert_eq!(outcome, JobDispatchOutcome::Failed { job_id: job.id });

        let finished = jobs.get(job.id).await.unwrap();
        assert_eq!(finished.status, JobStatus::Failed);
        assert!(
            finished.error.as_ref().is_some_and(|e| !e.is_empty()),
            "Failed 必須留下錯誤訊息：{:?}",
            finished.error
        );

        let _ = std::fs::remove_file(&broken_path);
        let _ = std::fs::remove_file(format!("{}-wal", broken_path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", broken_path.display()));
    }

    /// 停止訊號已設時，rebuild 在第一頁後中斷，job 標 Failed（不是卡在 Running）。
    /// 2026-11-18 實測：沒有這個檢查時 docker stop 遇到 12k 筆 rebuild 要等到 SIGKILL，
    /// job 永遠停在 running。
    #[tokio::test]
    async fn graph_rebuild_job_is_interrupted_by_stop_signal_and_marked_failed() {
        let h = open_harness().await;
        // 兩頁（page_size=1、兩條邊），才有「頁與頁之間」可以停。
        for (x, y) in [("alice", "acme"), ("bob", "globex")] {
            let a = entity(x, EntityType::Person);
            let b = entity(y, EntityType::Organization);
            h.db.put_entity(&a).await.unwrap();
            h.db.put_entity(&b).await.unwrap();
            h.db.put_relationship(&relationship(a.id, RelationshipType::AssociatedWith, b.id))
                .await
                .unwrap();
        }
        let jobs = JobService::new(h.db.clone(), None);
        let job = jobs
            .create(GRAPH_REBUILD_JOB_TYPE, None, None)
            .await
            .unwrap();
        let (_tx, stop) = tokio::sync::watch::channel(true);

        let outcome = h
            .worker
            .process_dispatched_job(
                &jobs,
                &job_payload(job.id, GRAPH_REBUILD_JOB_TYPE),
                1,
                Some(&stop),
            )
            .await;
        assert_eq!(outcome, JobDispatchOutcome::Failed { job_id: job.id });

        let finished = jobs.get(job.id).await.unwrap();
        assert_eq!(finished.status, JobStatus::Failed);
        assert!(
            finished.completed_at.is_some(),
            "Failed 要有 completed_at，保留期限靠它"
        );
        let error = finished.error.unwrap_or_default();
        assert!(
            error.contains("停止訊號"),
            "錯誤訊息要說明是被停止訊號中斷：{error}"
        );
    }

    #[tokio::test]
    async fn rebuild_without_stop_signal_is_unaffected() {
        let h = open_harness().await;
        let a = entity("carol", EntityType::Person);
        let b = entity("initech", EntityType::Organization);
        h.db.put_entity(&a).await.unwrap();
        h.db.put_entity(&b).await.unwrap();
        h.db.put_relationship(&relationship(a.id, RelationshipType::AssociatedWith, b.id))
            .await
            .unwrap();
        let (_tx, stop) = tokio::sync::watch::channel(false);
        let report = h
            .worker
            .rebuild_interruptible(
                RebuildOptions {
                    drop_graph: false,
                    page_size: 1,
                    ..RebuildOptions::default()
                },
                Some(&stop),
            )
            .await
            .expect("沒有停止訊號時應該跑完");
        assert_eq!(report.applied, 1);
    }
}
