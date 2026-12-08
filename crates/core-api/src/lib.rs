//! Axum API skeleton。
//!
//! # 這裡沒有測試用的 app 與密鑰
//!
//! Phase 6a 之前 `test_jwt()` / `test_app()` / `issue_test_jwt()` 就放在這個檔，
//! 用一個「32 個相同位元組」的字面量當 JWT 密鑰，而且**沒有 `#[cfg(test)]`**——
//! 也就是說那段硬編碼密鑰會被編進 `libcore_api` 與 `osint-api` 的 release binary。
//! 它們已經搬到 `tests/common/mod.rs`（整合測試的 crate 裡，不會進生產產物）。
//!
//! `tests/no_test_secret_in_src.rs` 會掃這個目錄，防止同樣的東西被放回來。
//! （那支測試是純字串比對，所以這裡連舉例都不能寫出那個字面量。）
//!
//! 沒有改用 `#[cfg(feature = "test-util")]` 的理由：那需要 crate 自己
//! dev-depend 自己才能在整合測試裡打開 feature，會出現「同一個 crate 兩份」
//! 的型別不相容問題。搬到 `tests/common/` 沒有這個風險，
//! 而且讓「生產 build 不含測試密鑰」變成結構上必然，不是靠設定正確。

mod chunk_search;
mod error;
mod extractors;
mod import;
mod jobs;
mod middleware;
mod ops;
mod outbox;
mod pagination;
mod rate_limit;
mod ready;
mod resources;
mod routes;
mod search;
mod search_hybrid;
mod semantic_search;
mod state;
mod tokens;

pub use chunk_search::{ChunkSearchState, MatchedChunk, Retrieval};
pub use error::{ApiError, ErrorBody};
pub use extractors::ClientIp;
pub use import::{AUDIT_ACTION as IMPORT_AUDIT_ACTION, ImportRequest};
pub use jobs::{AUDIT_JOB_CREATE, AUDIT_JOB_DISPATCH, AUDIT_JOB_RETRY, AUDIT_JOB_TRANSITION};
pub use middleware::{AUDIT_AUTH_FAILED, AUDIT_AUTHZ_DENIED};
pub use ops::{
    AUDIT_CONNECTOR_BACKOFF_RESET, AUDIT_FAILED_EVENT_REPLAY, AUDIT_JOBS_PURGE, BackendCheck,
    BrokerCheck, CandidateBacklogSummary, ConnectorHealth, ConnectorsView, CooccurrenceCountPair,
    CountPair, DiscoveryOpsView, DlqView, GraphCheck, GraphCountsView, GraphProjectionView,
    LateCheck, OpsHealth, ProcessMetrics, QueueBinding, QueueEntry, QueueInspector, QueueSummary,
    RelationshipCountPair,
};
pub use outbox::{
    METRIC_OUTBOX_OLDEST_AGE, METRIC_OUTBOX_PENDING, METRIC_OUTBOX_PUBLISH_FAILURES,
    METRIC_OUTBOX_PUBLISHED, OutboxPublisher, envelope_from_outbox, event_outbox_loop, relay_once,
};
pub use pagination::{CursorPage, Pagination};
pub use rate_limit::RateLimiter;
pub use ready::{PostgresReady, ReadyCheck, ReadyProbe};
pub use resources::collections::CollectionDetail;
pub use resources::entities::EntityDetail;
pub use resources::objects::{ExtractedEntity, ObjectDetail};
pub use resources::relationships::RelationshipDetail;
pub use resources::{
    AUDIT_CANDIDATE_APPROVE, AUDIT_CANDIDATE_REJECT, AUDIT_COLLECTION_BUDGET_UPDATE,
    AUDIT_COLLECTION_CREATE, AUDIT_COLLECTION_LINK_CONNECTOR, AUDIT_COLLECTION_LINK_SOURCE,
    AUDIT_COLLECTION_UNLINK_CONNECTOR, AUDIT_COLLECTION_UNLINK_SOURCE, AUDIT_CONNECTOR_CREATE,
    AUDIT_CONNECTOR_UPDATE, AUDIT_DISCOVERY_RUN, AUDIT_ENTITY_MERGE, AUDIT_ENTITY_RESOLVE,
    AUDIT_ENTITY_RESOLVE_GRAPH_CONTEXT, AUDIT_GRAPH_REBUILD, AUDIT_MERGE_UNDO, AUDIT_OBJECT_CREATE,
    AUDIT_REFERENCE_LIST_ACTIVATE, AUDIT_REFERENCE_LIST_IMPORT, AUDIT_RESOLUTION_CANDIDATE_APPROVE,
    AUDIT_RESOLUTION_CANDIDATE_REJECT, AUDIT_SEED_CREATE, AUDIT_SOURCE_CREATE, AUDIT_SOURCE_UPDATE,
    AUDIT_STIX_EXPORT, AUDIT_STIX_IMPORT,
};
pub use routes::router;
pub use search::{EntitySummary, SearchHitBody, SearchResponse};
pub use search_hybrid::{
    HybridSearchHit, HybridSearchRequest, HybridSearchResponse, RRF_K, fuse_ranks,
    unimplemented_hybrid_signals, warn_unimplemented_hybrid_weights,
};
pub use semantic_search::{SemanticSearchHit, SemanticSearchRequest, SemanticSearchResponse};
pub use state::{
    AppState, AuthState, AutoApprovalState, ChunkOpsState, CooccurrenceOpsState,
    GraphProjectionState, ImportState, Late, SearchState, SemanticSearchState,
    SharedAutoApprovalState, SharedGraphProjection, SharedGraphStore, SharedObjects,
    SharedReferenceLists, SharedStore, SharedTokenStore,
};
pub use tokens::{
    AUDIT_TOKEN_ISSUE, AUDIT_TOKEN_LIST, AUDIT_TOKEN_REVOKE, IssueTokenBody, TokenSummary,
};

/// 不接下游的 readiness（測試／Postgres 掛掉時仍讓行程活著）。
#[must_use]
pub fn ready_always() -> ReadyProbe {
    ReadyProbe::always_ready()
}
