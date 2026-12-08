//! Capability-based storage ports。
//!
//! Domain 只依賴這裡的 trait，不依賴具體後端。
//! 後端只實作它真正支援的 capability，不要做成萬能 `UniversalDatabase`。

pub mod capability;
pub mod chunks;
pub mod codec;
pub mod conformance;
pub mod cooccurrence;
pub mod error;
pub mod graph_projection;
pub mod health;
pub mod mock;
pub mod outbox;
pub mod reference_list;
pub mod source_text;
pub mod traits;

pub use capability::{CapabilityDescriptor, StorageAdapter};
pub use chunks::{
    CHUNK_LIST_LIMIT_MAX, CHUNK_NAMESPACE, ChunkStats, ChunkStore, DocumentChunk, chunk_id,
    clamp_chunk_list_limit, validate_chunks,
};
pub use cooccurrence::{
    COOCCURRENCE_LIST_LIMIT_MAX, ChunkEntity, ChunkEntitySource, ChunkEntityStore,
    CooccurrenceStats, DocumentMapping, DocumentMention, EntityCooccurrence, EntityPair,
    MappingDelta, MappingState, pair_set_diff, validate_mapping,
};
pub use error::StorageError;
pub use graph_projection::{
    COOCCURRENCE_SWEEP_BATCH_MAX, CooccurrenceEdgeStore, CooccurrenceRebuildStatus,
    GraphProjectionCounts, GraphProjectionCountsSnapshot, GraphSourceCounts,
    GraphSourceCountsSnapshot, SweepState, clamp_sweep_batch,
};
pub use health::{HealthProvider, StorageHealth};
#[cfg(feature = "test-support")]
pub use outbox::EventOutboxTestSupport;
pub use outbox::{EventOutboxStore, OUTBOX_CLAIM_LIMIT_MAX, OutboxEvent, clamp_outbox_limit};
pub use reference_list::{
    ActivateReport, ImportOutcome, ImportReport, PreparedReferenceEntry, PreparedReferenceImport,
    REFERENCE_ALIASES_PER_ENTRY_MAX, REFERENCE_ENTRIES_PER_IMPORT_MAX, REFERENCE_FIND_LIMIT_MAX,
    REFERENCE_LISTS_MAX, REFERENCE_VERSION_LIST_LIMIT_MAX, ReferenceAlias, ReferenceAliasInput,
    ReferenceEntry, ReferenceEntryInput, ReferenceList, ReferenceListInfo, ReferenceListMeta,
    ReferenceListStore, ReferenceListVersion, ReferenceMatch, ReferenceVersionMeta,
    is_valid_reference_list_name, is_valid_sha256_hex, prepare_reference_import, reference_count,
    reference_count_i32, reference_lookup_key, validate_reference_import,
};
pub use source_text::{chunk_source_text, truncate_on_char_boundary};
pub use traits::{
    BudgetConsumption, BulkFailure, BulkIndexResult, CO_OCCURS_WITH, CO_OCCURS_WITH_GRAPH_TYPE,
    COOCCURRENCE_QUERY_DISABLED_MESSAGE, CandidateDiscoveryOutcome, CanonicalStore,
    CanonicalWriteStore, CheckpointUpdate, CollectionDailyUsage, ConnectorRunStateUpdate,
    DailyUsage, EMBEDDING_CACHE_KEY_PREFIX, EmbeddedStore, EmbeddingKind, EmbeddingModelRef,
    EmbeddingProvider, EmbeddingRequest, EmbeddingVector, GraphEdge, GraphNode, GraphPath,
    GraphPattern, GraphQuery, GraphStore, GraphTraversalOptions, JobPurgeFilter, KeyValueStore,
    NormalizedSearch, ObjectStore, ProjectionCheckpoint, ProjectionLag, ProjectionStore, QueryExpr,
    RECLAIM_ORPHAN_COLLECT_JOB_ERROR, RECLAIM_ORPHAN_JOB_ERROR, RebuildState, RebuildStatus,
    RelationalStore, SearchDocument, SearchField, SearchFilter, SearchHit, SearchHits, SearchQuery,
    SearchStore, SimhashCandidate, SortField, StructuredSearch, Transaction, TransactionalStore,
    VectorSearch, embedding_cache_key, embedding_content_hash, is_cooccurrence_relationship_type,
    merge_json_objects, reject_cooccurrence_filter,
};
