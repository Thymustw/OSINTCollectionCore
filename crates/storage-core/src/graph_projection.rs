//! 圖投影的對帳與共現邊 sweep（ADR-016 D9 M4-4）。
//!
//! 三個獨立 capability，**刻意不塞進 [`crate::GraphStore`]**（CLAUDE.md §13）：
//!
//! * [`CooccurrenceEdgeStore`]（圖後端）：寫共現邊時順便蓋上「誰、何時寫的」，
//!   以及 `--rebuild` 結束時分批刪掉過時共現邊。Graph API 讀取端拿不到這些方法。
//! * [`GraphProjectionCounts`]（圖後端）：`/ops/graph` 用的節點／邊計數。
//! * [`GraphSourceCounts`]（canonical 端）：同一組計數在 PostgreSQL 上「應該是多少」。
//!
//! # sweep 的判準（為什麼不是單純 `epoch ≠ 本次`）
//!
//! 每條共現邊帶兩個屬性：
//!
//! * `rebuild_epoch`：最後一次寫它的 rebuild 的 id（UUID v7）；事件路徑寫入時為 null。
//! * `projected_at_ms`：最後一次寫入時**圖後端自己的時鐘**（Neo4j `timestamp()`）。
//!
//! sweep 只刪「`rebuild_epoch ≠ 本次` **而且** `projected_at_ms < 本次共現階段開始時的圖後端時間`」的邊。
//! 只看 epoch 的話，rebuild 期間事件路徑（另一個行程，不知道本次 epoch）寫進來的新配對會被誤刪；
//! 只刪 epoch 非 null 的話，事件路徑寫過、之後 PG 已歸零但刪除事件遺失（KNOWN_GAPS §32）的邊永遠清不掉。
//! 時鐘取圖後端的，兩個行程（CLI `--rebuild` 與常駐 consumer）比的是同一個時鐘。
//! 正確性論證見 `docs/developer/graph-worker.md`「共現階段與 sweep」。

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::StorageError;
use crate::health::HealthProvider;
use crate::traits::GraphEdge;

/// 單次 [`CooccurrenceEdgeStore::sweep_stale_cooccurrence_edges`] 最多刪幾條。
/// 呼叫端自己迴圈；一次 DELETE 全部會在大圖上變成一個無界交易。
pub const COOCCURRENCE_SWEEP_BATCH_MAX: u32 = 10_000;

/// 夾 sweep 批次大小到 `1..=COOCCURRENCE_SWEEP_BATCH_MAX`。
#[must_use]
pub fn clamp_sweep_batch(limit: u32) -> u32 {
    limit.clamp(1, COOCCURRENCE_SWEEP_BATCH_MAX)
}

/// 共現階段的 sweep 走到哪裡。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SweepState {
    /// 共現階段進行中（還沒輪到 sweep）。
    #[default]
    Pending,
    /// 已刪完所有過時共現邊。
    Completed,
    /// 沒做 sweep：rebuild 中途失敗／被中斷，或共現階段有配對寫入失敗。
    /// 這時刪過時邊會連「本次還沒（或沒能）重寫的有效邊」一起刪掉。
    Skipped,
}

/// `--rebuild` 共現階段的計數，寫進 [`crate::RebuildStatus::cooccurrence`]（ProjectionState）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CooccurrenceRebuildStatus {
    /// 本次 rebuild 的 epoch（UUID v7）。共現邊的 `rebuild_epoch` 屬性就是這個值。
    pub epoch: Option<Uuid>,
    /// 從 `list_cooccurrences` 掃過的配對數。
    pub scanned: u64,
    /// upsert 的邊數。
    pub applied: u64,
    /// 掃描當下 PG 已無該列（掃到之後被歸零刪除）而刪邊的數量。
    pub deleted: u64,
    pub skipped_merged: u64,
    pub skipped_missing: u64,
    /// 單對寫入失敗數。> 0 時不 sweep（[`SweepState::Skipped`]）。
    pub failed: u64,
    /// sweep 刪掉的過時共現邊數。
    pub swept: u64,
    pub sweep: SweepState,
}

/// 共現邊的寫入與過時清理。圖投影 worker 專用，不給 Graph API。
#[async_trait]
pub trait CooccurrenceEdgeStore: HealthProvider {
    /// upsert 一條共現邊（`edge.relationship_type` 必須是 [`crate::CO_OCCURS_WITH`]，
    /// 否則 `ConstraintViolation`）。端點節點要先存在（同 [`crate::GraphStore::upsert_edge`]）。
    ///
    /// 同時寫 `rebuild_epoch`（`None` → 清掉，事件路徑）與 `projected_at_ms`（圖後端當下時間）。
    /// 內容欄位（`document_count`、`first_seen`、`last_seen`）一律覆寫成傳入值：PG 才是 truth。
    async fn upsert_cooccurrence_edge(
        &self,
        edge: &GraphEdge,
        rebuild_epoch: Option<Uuid>,
    ) -> Result<(), StorageError>;

    /// 圖後端當下時間（毫秒）。與 `upsert_cooccurrence_edge` 寫進 `projected_at_ms` 的是同一個時鐘。
    async fn projection_clock_ms(&self) -> Result<i64, StorageError>;

    /// 刪掉最多 `limit` 條「`rebuild_epoch ≠ epoch`（含 null）且 `projected_at_ms < written_before_ms`
    /// （缺屬性視為 0）」的共現邊，回傳刪了幾條。`limit` 先過 [`clamp_sweep_batch`]。
    /// 回傳值 < limit 代表已刪完。只動 `CO_OCCURS_WITH`，不碰其他型別的邊與節點。
    async fn sweep_stale_cooccurrence_edges(
        &self,
        epoch: Uuid,
        written_before_ms: i64,
        limit: u32,
    ) -> Result<u64, StorageError>;
}

/// 圖後端上的計數。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct GraphProjectionCountsSnapshot {
    /// `:Entity` 節點數（不含 `:ProjectionState`）。
    pub entity_nodes: u64,
    /// 非共現邊（canonical relationship 投影）數。
    pub relationship_edges: u64,
    /// `CO_OCCURS_WITH` 邊數。
    pub cooccurrence_edges: u64,
}

/// 圖後端計數。查詢要便宜（Neo4j 走 count store），`/ops/graph` 每次請求都會叫。
#[async_trait]
pub trait GraphProjectionCounts: HealthProvider {
    async fn graph_projection_counts(&self) -> Result<GraphProjectionCountsSnapshot, StorageError>;
}

/// canonical 端「圖上應該有多少」。定義與 graph-worker 的投影條件一致：
///
/// * relationship 邊：`apply_relationship` 只要求兩端 `get_entity` 有值（**不看** `merged_into`），
///   自環 `upsert_edge` 會拒絕，所以這裡是「兩端都在 entities 表、且 source ≠ target」。
/// * 共現邊：`apply_pair` 要求兩端存在**且未合併**。
/// * 節點：上面兩種邊的端點聯集（graph-worker 只在寫邊時 upsert 端點節點）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct GraphSourceCountsSnapshot {
    /// 應投影的 relationship 數。
    pub relationship_edges: u64,
    /// 其中一端已合併的（仍會投影，僅供判讀；merge 會改寫端點，正常應為 0）。
    pub relationship_edges_touching_merged: u64,
    /// `entity_cooccurrences` 總列數（同 `CooccurrenceStats::pairs`）。
    pub cooccurrence_pairs: u64,
    /// 兩端存在且未合併、應上圖的配對數。
    pub cooccurrence_pairs_projectable: u64,
    /// 一端已合併而不上圖的配對數（過時對應，要 cooccurrence-worker `--rebuild`）。
    pub cooccurrence_pairs_merged_endpoint: u64,
    /// 一端 entity 不存在而不上圖的配對數（PG 有 FK，正常為 0）。
    pub cooccurrence_pairs_missing_endpoint: u64,
    /// 上面兩種應投影邊的端點聯集。
    pub entity_nodes: u64,
}

#[async_trait]
pub trait GraphSourceCounts: Send + Sync {
    async fn graph_source_counts(&self) -> Result<GraphSourceCountsSnapshot, StorageError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_batch_is_bounded() {
        assert_eq!(clamp_sweep_batch(0), 1);
        assert_eq!(clamp_sweep_batch(500), 500);
        assert_eq!(clamp_sweep_batch(u32::MAX), COOCCURRENCE_SWEEP_BATCH_MAX);
    }
}
