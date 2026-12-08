//! `entity.extracted`／`document.chunked` → 就緒檢查 → `cooccurrence::map_document`
//! → `ChunkEntityStore::replace_document_mapping`。
//!
//! # 就緒合流
//!
//! 對應需要兩個輸入：段落（chunk-worker）與有 offset 的抽取（entity-worker）。兩個 worker 都訂
//! `dedup.completed`、互不等待，所以兩則事件的先後不固定。收到任一則就檢查：
//!
//! - (a) 文件有 `entity_extracted` provenance claim（判準同 entity-worker `already_claimed`）；
//! - (b) 文件有段落（`list_document_chunks` 非空）。
//!
//! 缺一 → [`MapOutcome::Waiting`]，ack 不寫（另一則事件到時會做）。**文件沒有段落但有 claim 是
//! waiting，不是寫空對應**：空對應會蓋掉 `chunk_entity_state`，讓對帳以為它已對應完成。
//!
//! 為什麼用 claim 而不是「有沒有抽取列」：claim 是 entity-worker write-then-claim 的最後一步，
//! 有 claim 才代表抽取列已寫完；只看抽取列會在寫到一半時讀到殘缺集合。
//!
//! # 冪等
//!
//! 不用 provenance claim 做冪等：`replace_document_mapping` 本身是 diff-replace，同一份輸入
//! 重送 delta 全空、計數不變。兩則事件都到、或 rebuild 重跑，都只會算出同一個結果。
//!
//! # `cooccurrence.changed`（ADR-016 D9 M4-2，裁決 D9-8）
//!
//! 開交易 → `tx.chunk_entities().replace_document_mapping` → 依 delta 的
//! [`storage_core::MappingDelta::changed_pairs`] 寫 0..N 列 outbox（每則最多
//! [`core_events::COOCCURRENCE_CHANGED_MAX_PAIRS`] 對）→ commit。任一步失敗整個回滾：
//! 不會有「計數改了但沒通知投影」或「通知了但計數沒改」。delta 為空（重送）不寫 outbox。
//! 郵差在 `osint-api` 背景任務；消費者是 M4-3 graph-worker（未完成）。

use std::collections::BTreeSet;
use std::time::Instant;

use chrono::Utc;
use cooccurrence::{MapperConfig, MappingInputs, Mention, map_document};
use core_events::{CooccurrenceChanged, to_payload_value};
use core_observability::MetricsRegistry;
use serde_json::Value;
use storage_core::{
    CanonicalWriteStore, ChunkEntityStore, ChunkStore, MappingDelta, OutboxEvent, RelationalStore,
    StorageError, Transaction,
};
use tokio::sync::watch;
use uuid::Uuid;

use crate::error::CooccurrenceWorkerError;

/// entity-worker 的 claim 動作名（`entity_worker::ACTION_ENTITY_EXTRACTED`）。
///
/// 不依賴 entity-worker crate（會把整個抽取器拉進來），字串重複一次，由
/// `claim_action_matches_entity_worker` 測試與 migration 0005 的部分索引釘住。
pub const ACTION_ENTITY_EXTRACTED: &str = "entity_extracted";

/// 指標名稱。`MetricsRegistry` 只接受 `[a-z0-9_]`（沒有 label），所以 outcome 拆成三個名稱，
/// 同 chunk-worker 的寫法（`osint_chunk_documents_total`／`osint_chunk_unchanged_total`…）。
pub const METRIC_MAPPED: &str = "osint_cooccurrence_worker_documents_mapped_total";
pub const METRIC_WAITING: &str = "osint_cooccurrence_worker_documents_waiting_total";
pub const METRIC_FAILED: &str = "osint_cooccurrence_worker_documents_failed_total";
pub const METRIC_PAIRS_ADDED: &str = "osint_cooccurrence_worker_pairs_added_total";
pub const METRIC_PAIRS_REMOVED: &str = "osint_cooccurrence_worker_pairs_removed_total";
pub const METRIC_SKIPPED_CHUNKS: &str = "osint_cooccurrence_worker_skipped_chunks_total";
/// 寫進 outbox 的 `cooccurrence.changed` 則數（一份文件可能切成多則）。
pub const METRIC_EVENTS_ENQUEUED: &str = "osint_cooccurrence_worker_events_enqueued_total";

/// outbox 列的 `source_service`。
pub const SOURCE_SERVICE: &str = "cooccurrence-worker";

/// 為什麼還不能對應。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitingReason {
    /// 還沒有 `entity_extracted` claim（entity-worker 還沒處理，或文件是重複文件）。
    NotExtracted,
    /// 還沒有段落（chunk-worker 還沒處理，或文件是重複文件）。
    NotChunked,
}

/// 單份文件的處理結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MapOutcome {
    /// 已寫入對應。`delta` 為空代表結果與上次相同（重送），此時 `events_enqueued == 0`。
    Mapped {
        document_id: Uuid,
        delta: MappingDelta,
        /// 與對應同一交易寫進 outbox 的 `cooccurrence.changed` 則數。
        events_enqueued: usize,
        chunk_entities: usize,
        pairs: usize,
        skipped_chunks: u32,
    },
    /// 輸入還沒齊，沒寫任何東西。
    Waiting {
        document_id: Uuid,
        reason: WaitingReason,
    },
}

impl MapOutcome {
    #[must_use]
    pub fn document_id(&self) -> Uuid {
        match self {
            Self::Mapped { document_id, .. } | Self::Waiting { document_id, .. } => *document_id,
        }
    }
}

/// `--rebuild` 的統計。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RebuildReport {
    pub scanned: u64,
    pub mapped: u64,
    pub waiting: u64,
    pub failed: u64,
    pub pairs_added: u64,
    pub pairs_removed: u64,
    /// 寫進 outbox 的 `cooccurrence.changed` 則數。
    pub events_enqueued: u64,
    /// 收到停止訊號而提前結束。
    pub interrupted: bool,
}

pub struct CooccurrenceWorker<S> {
    store: S,
    config: MapperConfig,
    metrics: MetricsRegistry,
}

impl<S> CooccurrenceWorker<S>
where
    S: RelationalStore + ChunkStore + ChunkEntityStore + CanonicalWriteStore + Clone + 'static,
{
    pub fn new(store: S, config: MapperConfig, metrics: MetricsRegistry) -> Result<Self, String> {
        if config.max_entities_per_chunk == 0 {
            return Err(
                "cooccurrence_worker.max_entities_per_chunk 必須 ≥ 1（0 會讓所有段落都不產生配對）"
                    .into(),
            );
        }
        Ok(Self {
            store,
            config,
            metrics,
        })
    }

    /// 處理一則 `entity.extracted` 或 `document.chunked` payload（兩者都帶 `document_id`）。
    pub async fn handle_payload(
        &self,
        payload: &Value,
    ) -> Result<MapOutcome, CooccurrenceWorkerError> {
        let document_id = payload
            .get("document_id")
            .and_then(Value::as_str)
            .and_then(|s| Uuid::parse_str(s).ok())
            .ok_or_else(|| CooccurrenceWorkerError::MissingField {
                field: "document_id".into(),
            });
        let document_id = match document_id {
            Ok(id) => id,
            Err(err) => {
                self.metrics.inc(METRIC_FAILED, 1);
                self.metrics.inc_failed_jobs(1);
                return Err(err);
            }
        };
        self.map_document_id(document_id).await
    }

    /// 就緒檢查 → 讀輸入 → 對應 → 寫入。指標在這裡記（事件與 rebuild 共用）。
    pub async fn map_document_id(
        &self,
        document_id: Uuid,
    ) -> Result<MapOutcome, CooccurrenceWorkerError> {
        let started = Instant::now();
        let result = self.map_inner(document_id).await;
        self.metrics.observe_processing_latency_ms(
            u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );
        match &result {
            Ok(MapOutcome::Mapped {
                delta,
                skipped_chunks,
                events_enqueued,
                ..
            }) => {
                self.metrics.inc(METRIC_MAPPED, 1);
                self.metrics
                    .inc(METRIC_EVENTS_ENQUEUED, *events_enqueued as u64);
                self.metrics
                    .inc(METRIC_PAIRS_ADDED, delta.pairs_added.len() as u64);
                self.metrics
                    .inc(METRIC_PAIRS_REMOVED, delta.pairs_removed.len() as u64);
                if *skipped_chunks > 0 {
                    self.metrics
                        .inc(METRIC_SKIPPED_CHUNKS, u64::from(*skipped_chunks));
                }
            }
            Ok(MapOutcome::Waiting { .. }) => self.metrics.inc(METRIC_WAITING, 1),
            Err(_) => {
                self.metrics.inc(METRIC_FAILED, 1);
                self.metrics.inc_failed_jobs(1);
            }
        }
        result
    }

    async fn map_inner(&self, document_id: Uuid) -> Result<MapOutcome, CooccurrenceWorkerError> {
        // (a) claim：同 entity-worker `already_claimed`。
        let claimed = self
            .store
            .list_provenance_by_subject(document_id)
            .await?
            .iter()
            .any(|p| p.action == ACTION_ENTITY_EXTRACTED);
        if !claimed {
            tracing::debug!(%document_id, "還沒有 entity_extracted claim，等 entity.extracted");
            return Ok(MapOutcome::Waiting {
                document_id,
                reason: WaitingReason::NotExtracted,
            });
        }
        // (b) 段落。
        let chunks = self.store.list_document_chunks(document_id).await?;
        if chunks.is_empty() {
            tracing::debug!(%document_id, "還沒有段落，等 document.chunked");
            return Ok(MapOutcome::Waiting {
                document_id,
                reason: WaitingReason::NotChunked,
            });
        }

        let doc_mentions = self.store.list_document_mentions(document_id).await?;
        let versions: BTreeSet<&str> = doc_mentions
            .iter()
            .map(|m| m.extractor_version.as_str())
            .collect();
        let extractor_version = versions.into_iter().collect::<Vec<_>>().join(",");
        let mentions: Vec<Mention> = doc_mentions
            .iter()
            .map(|m| Mention {
                entity_id: m.entity_id,
                offset: m.offset,
            })
            .collect();

        // 純計算：段落數 × 出現數（上限 500），一份文件毫秒級，直接在 executor 上跑。
        // 若之後放寬抽取上限或段落數暴增，改 spawn_blocking（同 chunk-worker 的切段）。
        let (mapping, report) = map_document(
            &MappingInputs {
                document_id,
                chunks: &chunks,
                mentions: &mentions,
                extractor_version,
                mapped_at: Utc::now(),
            },
            self.config,
        );
        let chunk_entities = mapping.entities.len();
        let pairs = mapping.pairs.len();
        let skipped_chunks = mapping.state.skipped_chunks;
        let (delta, events_enqueued) = self.write_mapping_with_outbox(&mapping).await?;
        if report.unmapped_mentions > 0 {
            // 抽取掃描範圍（max_scan_bytes）與段落範圍（max_source_bytes）不同，或段落過時。
            tracing::debug!(
                %document_id,
                unmapped_mentions = report.unmapped_mentions,
                "有出現位置沒落在任何段落"
            );
        }
        tracing::info!(
            %document_id,
            chunks = chunks.len(),
            mentions = mentions.len(),
            chunk_entities,
            pairs,
            skipped_chunks,
            pairs_added = delta.pairs_added.len(),
            pairs_removed = delta.pairs_removed.len(),
            events_enqueued,
            excluded_same_offset = report.excluded_same_offset,
            "段落實體對應已寫入"
        );
        Ok(MapOutcome::Mapped {
            document_id,
            delta,
            events_enqueued,
            chunk_entities,
            pairs,
            skipped_chunks,
        })
    }

    /// 同一交易：寫對應 → 依 delta 寫 0..N 列 `cooccurrence.changed` outbox → commit。
    /// 任一步失敗就明確回滾並回錯（呼叫端走既有 failed_events 流程）。回傳 (delta, 寫入則數)。
    async fn write_mapping_with_outbox(
        &self,
        mapping: &storage_core::DocumentMapping,
    ) -> Result<(MappingDelta, usize), CooccurrenceWorkerError> {
        let tx = self.store.begin().await?;
        match enqueue_in_tx(tx.as_ref(), mapping).await {
            Ok(result) => {
                tx.commit().await?;
                Ok(result)
            }
            Err(err) => {
                if let Err(rollback_err) = tx.rollback().await {
                    tracing::warn!(
                        document_id = %mapping.document_id,
                        error = %rollback_err,
                        "對應交易回滾失敗（連線歸還時仍會回滾）"
                    );
                }
                Err(err)
            }
        }
    }

    /// 掃全部有段落的文件（`list_chunked_document_ids` keyset 分頁），逐份做同樣流程。
    ///
    /// 不就緒的跳過並計數；單份失敗只計數、記 error，不中斷。每份之間檢查 `stop`。
    /// 用途：merge 之後清掉過時對應（`merged_entity_refs`）、規則版本（`MAPPER_VERSION`）或
    /// K 值改了之後重算、補 worker 停機期間漏掉的文件（`unmapped_ready_documents`）。
    pub async fn rebuild(
        &self,
        page_size: u32,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<RebuildReport, CooccurrenceWorkerError> {
        let mut report = RebuildReport::default();
        let mut after = None;
        'pages: loop {
            if *stop.borrow() {
                report.interrupted = true;
                break;
            }
            let page = self
                .store
                .list_chunked_document_ids(after, page_size)
                .await?;
            let Some(last) = page.last() else { break };
            after = Some(*last);
            for document_id in page {
                if *stop.borrow() {
                    report.interrupted = true;
                    break 'pages;
                }
                report.scanned += 1;
                match self.map_document_id(document_id).await {
                    Ok(MapOutcome::Mapped {
                        delta,
                        events_enqueued,
                        ..
                    }) => {
                        report.mapped += 1;
                        report.events_enqueued += events_enqueued as u64;
                        report.pairs_added += delta.pairs_added.len() as u64;
                        report.pairs_removed += delta.pairs_removed.len() as u64;
                    }
                    Ok(MapOutcome::Waiting { .. }) => report.waiting += 1,
                    Err(err) => {
                        report.failed += 1;
                        tracing::error!(%document_id, error = %err, "rebuild：這份文件對應失敗，繼續下一份");
                    }
                }
            }
            tracing::info!(
                scanned = report.scanned,
                mapped = report.mapped,
                waiting = report.waiting,
                failed = report.failed,
                "rebuild 進度"
            );
        }
        Ok(report)
    }
}

/// 交易內的兩步：寫對應、依 delta 寫 outbox。拆出來讓 commit／rollback 只寫一次。
async fn enqueue_in_tx(
    tx: &dyn Transaction,
    mapping: &storage_core::DocumentMapping,
) -> Result<(MappingDelta, usize), CooccurrenceWorkerError> {
    let delta = tx
        .chunk_entities()
        .replace_document_mapping(mapping)
        .await?;
    let messages = CooccurrenceChanged::split(
        mapping.document_id,
        delta.changed_pairs().into_iter().map(|p| (p.a(), p.b())),
    );
    for message in &messages {
        let payload = to_payload_value(message).map_err(|err| {
            CooccurrenceWorkerError::Storage(StorageError::Unknown {
                backend: "cooccurrence-worker",
                message: format!("序列化 cooccurrence.changed payload 失敗：{err}"),
            })
        })?;
        let event = OutboxEvent::pending(
            CooccurrenceChanged::topic().as_str(),
            message.partition_key(),
            Some(mapping.document_id),
            payload,
            SOURCE_SERVICE,
        );
        tx.outbox().enqueue_outbox(&event).await?;
    }
    Ok((delta, messages.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 與 entity-worker 的 claim 字串、migration 0005 的部分索引同一個值；改任一處要三處一起改。
    #[test]
    fn claim_action_matches_entity_worker() {
        assert_eq!(ACTION_ENTITY_EXTRACTED, "entity_extracted");
    }

    #[test]
    fn metric_names_are_valid_prometheus_names() {
        for name in [
            METRIC_MAPPED,
            METRIC_WAITING,
            METRIC_FAILED,
            METRIC_PAIRS_ADDED,
            METRIC_PAIRS_REMOVED,
            METRIC_SKIPPED_CHUNKS,
            METRIC_EVENTS_ENQUEUED,
        ] {
            assert!(
                name.starts_with("osint_cooccurrence_worker_")
                    && name.ends_with("_total")
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
                "{name}"
            );
        }
    }
}
