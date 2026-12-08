//! 把 [`ResolutionCandidate`] 寫進 canonical store（依自然鍵 upsert）。
//!
//! 走 [`RelationalStore::upsert_resolution_candidate`]：同一對同一 method 重跑時
//! 刷新 pending 列的 score／evidence、沿用第一次的 `id`；已被處理
//! （confirmed／rejected／auto_confirmed）的列完全不動。ADR-018 M-a 之前這裡是
//! `put_resolution_candidate`（`ON CONFLICT (id)`），重跑一定撞 `(a,b,method)`
//! UNIQUE 回 `Conflict`、被這一層吞掉，score／evidence 永遠停在第一次的值。
//!
//! 現在 `Conflict` **不再吞**：upsert 之後還撞到衝突代表 id 主鍵碰撞之類的
//! 真異常，往上傳播讓它被看見。
//!
//! [`ResolverService`] 與 [`GraphContextResolver`] 共用這條路徑，不要各寫一份。
//!
//! [`ResolutionCandidate`]: core_model::ResolutionCandidate
//! [`ResolverService`]: crate::ResolverService
//! [`GraphContextResolver`]: crate::GraphContextResolver

use core_model::{ResolutionCandidate, ResolutionStatus};
use storage_core::RelationalStore;
use tracing::{debug, info};

use crate::error::ResolverError;

/// 一次 upsert 的結果。
#[derive(Debug, Clone, PartialEq)]
pub enum PersistOutcome {
    /// 這一對這個 method 第一次出現，以傳入值插入。
    Inserted(ResolutionCandidate),
    /// 既有 pending 列，score／evidence 已刷新為這次的值；`id` 是既有列的。
    Refreshed(ResolutionCandidate),
    /// 既有列已被處理（人工或自動），沒有改動；回傳既有列。
    AlreadyReviewed(ResolutionCandidate),
}

impl PersistOutcome {
    /// 只有 [`PersistOutcome::Inserted`] 回 `Some`——`resolve_entity`／graph-context
    /// 的 HTTP 回應契約是「這次新寫入的候選」，沿用 ADR-018 之前的語意。
    #[must_use]
    pub fn inserted(self) -> Option<ResolutionCandidate> {
        match self {
            Self::Inserted(c) => Some(c),
            Self::Refreshed(_) | Self::AlreadyReviewed(_) => None,
        }
    }
}

/// 依 `(entity_a_id, entity_b_id, method)` upsert 一筆 resolution candidate。
///
/// 任何 storage 錯誤（含 `Conflict`）往上傳播。
pub async fn persist_candidate<S: RelationalStore>(
    store: &S,
    candidate: ResolutionCandidate,
) -> Result<PersistOutcome, ResolverError> {
    let stored = store.upsert_resolution_candidate(&candidate).await?;
    if stored.id == candidate.id {
        return Ok(PersistOutcome::Inserted(stored));
    }
    if stored.status == ResolutionStatus::Pending {
        debug!(
            candidate_id = %stored.id,
            method = %stored.method,
            score = stored.score,
            "resolution candidate 已存在且仍待審，已刷新 score／evidence"
        );
        Ok(PersistOutcome::Refreshed(stored))
    } else {
        info!(
            candidate_id = %stored.id,
            method = %stored.method,
            status = ?stored.status,
            "resolution candidate 已被處理，重跑不覆寫"
        );
        Ok(PersistOutcome::AlreadyReviewed(stored))
    }
}
