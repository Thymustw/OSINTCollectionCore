//! resolver 單元測試共用的記憶體 [`RelationalStore`]（只在 `cfg(test)` 編譯）。
//!
//! 原本定義在 `service.rs` 的測試模組裡；ADR-018 M-c 的名單方法測試也要用同一份
//! （`get_entity`／`find_entity_by_normalized_name`／alias 查詢／candidate upsert），
//! 所以抽出來共用，不再多抄一份九百行的 trait 實作。
//!
//! `identifier_methods.rs`、`semantic.rs` 的測試各自還有一份同名的 `MemoryStore`
//! （欄位與行為不同），這次沒有合併。

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::Utc;
use core_model::{
    AiRun, AiRunId, Candidate, CandidateEvidence, CandidateEvidenceId, CandidateId,
    CandidateStatus, Collection, CollectionId, Connector, ConnectorId, Document, DocumentId,
    DocumentType, DuplicateGroup, DuplicateGroupId, Embedding, EmbeddingTarget, Entity,
    EntityAlias, EntityAliasId, EntityExtraction, EntityExtractionId, EntityId, EntityIdentifier,
    EntityIdentifierId, EntityType, Event, EventId, FailedEvent, FailedEventId, Job, JobId,
    JobStatus, MergeHistory, MergeHistoryId, NetworkRule, NetworkRuleId, ObjectId, Provenance,
    ProvenanceId, RawEvidence, RawEvidenceId, Relationship, RelationshipEvidence,
    RelationshipEvidenceId, RelationshipId, RelationshipType, ResolutionCandidate,
    ResolutionCandidateId, ResolutionStatus, Seed, SeedId, Source, SourceId,
};
use storage_core::health::{HealthProvider, StorageHealth};
use storage_core::traits::SimhashCandidate;
use storage_core::{
    ActivateReport, ImportReport, ReferenceAlias, ReferenceEntryInput, ReferenceListInfo,
    ReferenceListMeta, ReferenceListStore, ReferenceListVersion, ReferenceMatch,
    ReferenceVersionMeta, RelationalStore, StorageError,
};
use uuid::Uuid;

/// resolver 單元測試用的最小 RelationalStore。
///
/// 實作 `get_entity`／`find_entity_by_normalized_name`／
/// `put_resolution_candidate`／alias 查詢／`list_relationships_by_object`／
/// identifier 反查；其餘方法回 `UnsupportedCapability`。**不要**把這個當生產 adapter。
pub(crate) struct MemoryStore {
    pub(crate) inner: Mutex<Inner>,
}

pub(crate) struct Inner {
    entities: HashMap<EntityId, Entity>,
    /// `(entity_type, normalized_name)` → Entity。同鍵後寫覆蓋。
    by_name: HashMap<(EntityType, String), Entity>,
    pub(crate) candidates: HashMap<(EntityId, EntityId, String), ResolutionCandidate>,
    aliases: Vec<EntityAlias>,
    relationships: Vec<Relationship>,
    identifiers: Vec<EntityIdentifier>,
    queried_types: Vec<EntityType>,
    /// 下一次 `put_resolution_candidate` 強制回 Conflict，測完自動清掉。
    force_conflict: bool,
}

impl MemoryStore {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                entities: HashMap::new(),
                by_name: HashMap::new(),
                candidates: HashMap::new(),
                aliases: Vec::new(),
                relationships: Vec::new(),
                identifiers: Vec::new(),
                queried_types: Vec::new(),
                force_conflict: false,
            }),
        }
    }

    pub(crate) fn seed(&self, e: Entity) {
        let mut inner = self.inner.lock().expect("mutex");
        inner
            .by_name
            .insert((e.entity_type, e.normalized_name.clone()), e.clone());
        inner.entities.insert(e.id, e);
    }

    pub(crate) fn seed_alias(&self, row: EntityAlias) {
        self.inner.lock().expect("mutex").aliases.push(row);
    }

    pub(crate) fn seed_identifier(&self, row: EntityIdentifier) {
        self.inner.lock().expect("mutex").identifiers.push(row);
    }

    pub(crate) fn force_next_put_conflict(&self) {
        self.inner.lock().expect("mutex").force_conflict = true;
    }

    pub(crate) fn queried_types(&self) -> Vec<EntityType> {
        self.inner.lock().expect("mutex").queried_types.clone()
    }

    fn unsupported<T>(capability: &'static str) -> Result<T, StorageError> {
        Err(StorageError::UnsupportedCapability {
            backend: "memory-resolver-test",
            capability,
        })
    }
}

#[async_trait]
impl HealthProvider for MemoryStore {
    async fn health(&self) -> Result<StorageHealth, StorageError> {
        Ok(StorageHealth::ok(
            "memory-resolver-test",
            "resolver 單元測試用記憶體 store",
        ))
    }
}

#[async_trait]
impl RelationalStore for MemoryStore {
    async fn get_entity(&self, id: EntityId) -> Result<Option<Entity>, StorageError> {
        Ok(self.inner.lock().expect("mutex").entities.get(&id).cloned())
    }

    async fn find_entity_by_normalized_name(
        &self,
        entity_type: EntityType,
        normalized_name: &str,
    ) -> Result<Option<Entity>, StorageError> {
        let mut inner = self.inner.lock().expect("mutex");
        inner.queried_types.push(entity_type);
        Ok(inner
            .by_name
            .get(&(entity_type, normalized_name.to_string()))
            .cloned())
    }

    async fn put_resolution_candidate(
        &self,
        candidate: &ResolutionCandidate,
    ) -> Result<(), StorageError> {
        if candidate.entity_a_id >= candidate.entity_b_id {
            return Err(StorageError::ConstraintViolation {
                message: "entity_a_id 必須小於 entity_b_id".into(),
            });
        }
        let mut inner = self.inner.lock().expect("mutex");
        if inner.force_conflict {
            inner.force_conflict = false;
            return Err(StorageError::Conflict {
                message: "測試注入：同一對同一方法已存在".into(),
            });
        }
        let key = (
            candidate.entity_a_id,
            candidate.entity_b_id,
            candidate.method.clone(),
        );
        if inner.candidates.contains_key(&key) {
            return Err(StorageError::Conflict {
                message: "同一對同一方法已存在".into(),
            });
        }
        inner.candidates.insert(key, candidate.clone());
        Ok(())
    }

    /// 語意比照 PG／SQLite adapter：pending 只刷新 score／evidence，
    /// 已處理的不動；`force_conflict` 讓下一次呼叫回 Conflict（測傳播）。
    async fn upsert_resolution_candidate(
        &self,
        candidate: &ResolutionCandidate,
    ) -> Result<ResolutionCandidate, StorageError> {
        if candidate.entity_a_id >= candidate.entity_b_id {
            return Err(StorageError::ConstraintViolation {
                message: "entity_a_id 必須小於 entity_b_id".into(),
            });
        }
        let mut inner = self.inner.lock().expect("mutex");
        if inner.force_conflict {
            inner.force_conflict = false;
            return Err(StorageError::Conflict {
                message: "測試注入：非預期的寫入衝突".into(),
            });
        }
        let key = (
            candidate.entity_a_id,
            candidate.entity_b_id,
            candidate.method.clone(),
        );
        let stored = match inner.candidates.get_mut(&key) {
            Some(existing) if existing.status == ResolutionStatus::Pending => {
                existing.score = candidate.score;
                existing.evidence = candidate.evidence.clone();
                existing.clone()
            }
            Some(existing) => existing.clone(),
            None => {
                inner.candidates.insert(key, candidate.clone());
                candidate.clone()
            }
        };
        Ok(stored)
    }

    async fn put_source(&self, _: &Source) -> Result<(), StorageError> {
        Self::unsupported("put_source")
    }
    async fn get_source(&self, _: SourceId) -> Result<Option<Source>, StorageError> {
        Self::unsupported("get_source")
    }
    async fn delete_source(&self, _: SourceId) -> Result<bool, StorageError> {
        Self::unsupported("delete_source")
    }
    async fn list_sources(&self, _: Option<SourceId>, _: u32) -> Result<Vec<Source>, StorageError> {
        Self::unsupported("list_sources")
    }
    async fn put_network_rule(&self, _: &NetworkRule) -> Result<(), StorageError> {
        Self::unsupported("put_network_rule")
    }
    async fn get_network_rule(
        &self,
        _: NetworkRuleId,
    ) -> Result<Option<NetworkRule>, StorageError> {
        Self::unsupported("get_network_rule")
    }
    async fn list_network_rules(&self, _: SourceId) -> Result<Vec<NetworkRule>, StorageError> {
        Self::unsupported("list_network_rules")
    }
    async fn delete_network_rule(&self, _: NetworkRuleId) -> Result<bool, StorageError> {
        Self::unsupported("delete_network_rule")
    }
    async fn put_connector(&self, _: &Connector) -> Result<(), StorageError> {
        Self::unsupported("put_connector")
    }
    async fn get_connector(&self, _: ConnectorId) -> Result<Option<Connector>, StorageError> {
        Self::unsupported("get_connector")
    }
    async fn delete_connector(&self, _: ConnectorId) -> Result<bool, StorageError> {
        Self::unsupported("delete_connector")
    }
    async fn list_enabled_connectors(&self) -> Result<Vec<Connector>, StorageError> {
        Self::unsupported("list_enabled_connectors")
    }
    async fn list_connectors(
        &self,
        _: Option<ConnectorId>,
        _: u32,
    ) -> Result<Vec<Connector>, StorageError> {
        Self::unsupported("list_connectors")
    }
    async fn list_connectors_by_enabled(
        &self,
        _: Option<bool>,
        _: Option<ConnectorId>,
        _: u32,
    ) -> Result<Vec<Connector>, StorageError> {
        Self::unsupported("list_connectors_by_enabled")
    }
    async fn put_collection(&self, _: &Collection) -> Result<(), StorageError> {
        Self::unsupported("put_collection")
    }
    async fn get_collection(&self, _: CollectionId) -> Result<Option<Collection>, StorageError> {
        Self::unsupported("get_collection")
    }
    async fn delete_collection(&self, _: CollectionId) -> Result<bool, StorageError> {
        Self::unsupported("delete_collection")
    }
    async fn list_collections(
        &self,
        _: Option<CollectionId>,
        _: u32,
    ) -> Result<Vec<Collection>, StorageError> {
        Self::unsupported("list_collections")
    }
    async fn link_collection_source(
        &self,
        _: CollectionId,
        _: SourceId,
    ) -> Result<(), StorageError> {
        Self::unsupported("link_collection_source")
    }
    async fn link_collection_connector(
        &self,
        _: CollectionId,
        _: ConnectorId,
    ) -> Result<(), StorageError> {
        Self::unsupported("link_collection_connector")
    }
    async fn link_collection_object(
        &self,
        _: CollectionId,
        _: ObjectId,
    ) -> Result<(), StorageError> {
        Self::unsupported("link_collection_object")
    }
    async fn list_collection_sources(
        &self,
        _: CollectionId,
        _: u32,
    ) -> Result<Vec<SourceId>, StorageError> {
        Self::unsupported("list_collection_sources")
    }
    async fn list_collection_connectors(
        &self,
        _: CollectionId,
        _: u32,
    ) -> Result<Vec<ConnectorId>, StorageError> {
        Self::unsupported("list_collection_connectors")
    }
    async fn list_collection_objects(
        &self,
        _: CollectionId,
        _: u32,
    ) -> Result<Vec<ObjectId>, StorageError> {
        Self::unsupported("list_collection_objects")
    }
    async fn list_collections_by_source(
        &self,
        _: SourceId,
        _: u32,
    ) -> Result<Vec<CollectionId>, StorageError> {
        Self::unsupported("list_collections_by_source")
    }
    async fn list_collections_by_connector(
        &self,
        _: ConnectorId,
        _: u32,
    ) -> Result<Vec<CollectionId>, StorageError> {
        Self::unsupported("list_collections_by_connector")
    }
    async fn list_collections_by_raw_evidence(
        &self,
        _: RawEvidenceId,
        _: u32,
    ) -> Result<Vec<CollectionId>, StorageError> {
        Self::unsupported("list_collections_by_raw_evidence")
    }
    async fn unlink_collection_source(
        &self,
        _: CollectionId,
        _: SourceId,
    ) -> Result<bool, StorageError> {
        Self::unsupported("unlink_collection_source")
    }
    async fn unlink_collection_connector(
        &self,
        _: CollectionId,
        _: ConnectorId,
    ) -> Result<bool, StorageError> {
        Self::unsupported("unlink_collection_connector")
    }
    async fn link_collection_members(
        &self,
        _: CollectionId,
        _: &[SourceId],
        _: &[ConnectorId],
    ) -> Result<(), StorageError> {
        Self::unsupported("link_collection_members")
    }
    async fn create_collection_with_members(
        &self,
        _: &Collection,
        _: &[SourceId],
        _: &[ConnectorId],
    ) -> Result<(), StorageError> {
        Self::unsupported("create_collection_with_members")
    }
    async fn insert_raw_evidence(
        &self,
        _: &RawEvidence,
        _: &[CollectionId],
    ) -> Result<(), StorageError> {
        Self::unsupported("insert_raw_evidence")
    }
    async fn get_raw_evidence(
        &self,
        _: RawEvidenceId,
    ) -> Result<Option<RawEvidence>, StorageError> {
        Self::unsupported("get_raw_evidence")
    }
    async fn list_raw_evidence(
        &self,
        _: Option<RawEvidenceId>,
        _: u32,
    ) -> Result<Vec<RawEvidence>, StorageError> {
        Self::unsupported("list_raw_evidence")
    }
    async fn list_raw_evidence_by_source(
        &self,
        _: SourceId,
        _: Option<RawEvidenceId>,
        _: u32,
    ) -> Result<Vec<RawEvidence>, StorageError> {
        Self::unsupported("list_raw_evidence_by_source")
    }
    async fn put_document(&self, _: &Document) -> Result<(), StorageError> {
        Self::unsupported("put_document")
    }
    async fn get_document(&self, _: DocumentId) -> Result<Option<Document>, StorageError> {
        Self::unsupported("get_document")
    }
    async fn delete_document(&self, _: DocumentId) -> Result<bool, StorageError> {
        Self::unsupported("delete_document")
    }
    async fn list_documents(
        &self,
        _: Option<DocumentId>,
        _: u32,
    ) -> Result<Vec<Document>, StorageError> {
        Self::unsupported("list_documents")
    }
    async fn list_documents_filtered(
        &self,
        _: Option<DocumentType>,
        _: bool,
        _: Option<DocumentId>,
        _: u32,
    ) -> Result<Vec<Document>, StorageError> {
        Self::unsupported("list_documents_filtered")
    }
    async fn put_entity(&self, _: &Entity) -> Result<(), StorageError> {
        Self::unsupported("put_entity")
    }
    async fn delete_entity(&self, _: EntityId) -> Result<bool, StorageError> {
        Self::unsupported("delete_entity")
    }
    async fn list_entities(
        &self,
        _: Option<EntityId>,
        _: u32,
    ) -> Result<Vec<Entity>, StorageError> {
        Self::unsupported("list_entities")
    }
    async fn list_entities_by_type(
        &self,
        entity_type: Option<EntityType>,
        after: Option<EntityId>,
        limit: u32,
    ) -> Result<Vec<Entity>, StorageError> {
        let inner = self.inner.lock().expect("mutex");
        let mut items: Vec<Entity> = inner
            .entities
            .values()
            .filter(|e| entity_type.is_none_or(|t| e.entity_type == t))
            .cloned()
            .collect();
        items.sort_by_key(|a| std::cmp::Reverse(a.id));
        if let Some(after) = after {
            items.retain(|e| e.id < after);
        }
        items.truncate(limit as usize);
        Ok(items)
    }
    async fn put_relationship(&self, _: &Relationship) -> Result<(), StorageError> {
        Self::unsupported("put_relationship")
    }
    async fn get_relationship(
        &self,
        _: RelationshipId,
    ) -> Result<Option<Relationship>, StorageError> {
        Self::unsupported("get_relationship")
    }
    async fn delete_relationship(&self, _: RelationshipId) -> Result<bool, StorageError> {
        Self::unsupported("delete_relationship")
    }
    async fn list_relationships_by_object(
        &self,
        object_id: ObjectId,
        limit: u32,
    ) -> Result<Vec<Relationship>, StorageError> {
        let inner = self.inner.lock().expect("mutex");
        let mut items: Vec<Relationship> = inner
            .relationships
            .iter()
            .filter(|r| r.source_object_id == object_id || r.target_object_id == object_id)
            .cloned()
            .collect();
        items.sort_by_key(|a| std::cmp::Reverse(a.id));
        items.truncate(limit as usize);
        Ok(items)
    }
    async fn list_relationships(
        &self,
        _: Option<RelationshipId>,
        _: u32,
    ) -> Result<Vec<Relationship>, StorageError> {
        Self::unsupported("list_relationships")
    }
    async fn list_relationships_by_type(
        &self,
        _: Option<RelationshipType>,
        _: Option<RelationshipId>,
        _: u32,
    ) -> Result<Vec<Relationship>, StorageError> {
        Self::unsupported("list_relationships_by_type")
    }
    async fn put_relationship_evidence(
        &self,
        _: &RelationshipEvidence,
    ) -> Result<(), StorageError> {
        Self::unsupported("put_relationship_evidence")
    }
    async fn get_relationship_evidence(
        &self,
        _: RelationshipEvidenceId,
    ) -> Result<Option<RelationshipEvidence>, StorageError> {
        Self::unsupported("get_relationship_evidence")
    }
    async fn list_relationship_evidence(
        &self,
        _: RelationshipId,
        _: u32,
    ) -> Result<Vec<RelationshipEvidence>, StorageError> {
        Self::unsupported("list_relationship_evidence")
    }
    async fn put_event(&self, _: &Event) -> Result<(), StorageError> {
        Self::unsupported("put_event")
    }
    async fn get_event(&self, _: EventId) -> Result<Option<Event>, StorageError> {
        Self::unsupported("get_event")
    }
    async fn delete_event(&self, _: EventId) -> Result<bool, StorageError> {
        Self::unsupported("delete_event")
    }
    async fn list_events(&self, _: Option<EventId>, _: u32) -> Result<Vec<Event>, StorageError> {
        Self::unsupported("list_events")
    }
    async fn put_provenance(&self, _: &Provenance) -> Result<(), StorageError> {
        Self::unsupported("put_provenance")
    }
    async fn get_provenance(&self, _: ProvenanceId) -> Result<Option<Provenance>, StorageError> {
        Self::unsupported("get_provenance")
    }
    async fn list_provenance_by_raw_evidence(
        &self,
        _: RawEvidenceId,
    ) -> Result<Vec<Provenance>, StorageError> {
        Self::unsupported("list_provenance_by_raw_evidence")
    }
    async fn list_provenance_by_subject(
        &self,
        _: ObjectId,
    ) -> Result<Vec<Provenance>, StorageError> {
        Self::unsupported("list_provenance_by_subject")
    }
    async fn put_job(&self, _: &Job) -> Result<(), StorageError> {
        Self::unsupported("put_job")
    }
    async fn get_job(&self, _: JobId) -> Result<Option<Job>, StorageError> {
        Self::unsupported("get_job")
    }
    async fn delete_job(&self, _: JobId) -> Result<bool, StorageError> {
        Self::unsupported("delete_job")
    }
    async fn list_jobs(&self, _: Option<JobId>, _: u32) -> Result<Vec<Job>, StorageError> {
        Self::unsupported("list_jobs")
    }
    async fn list_jobs_by_status(
        &self,
        _: JobStatus,
        _: Option<JobId>,
        _: u32,
    ) -> Result<Vec<Job>, StorageError> {
        Self::unsupported("list_jobs_by_status")
    }
    async fn find_document_ids_by_external_key(
        &self,
        _: &str,
        _: DocumentId,
        _: u32,
    ) -> Result<Vec<DocumentId>, StorageError> {
        Self::unsupported("find_document_ids_by_external_key")
    }
    async fn find_document_ids_by_canonical_url(
        &self,
        _: &str,
        _: DocumentId,
        _: u32,
    ) -> Result<Vec<DocumentId>, StorageError> {
        Self::unsupported("find_document_ids_by_canonical_url")
    }
    async fn find_document_ids_by_content_hash(
        &self,
        _: &str,
        _: DocumentId,
        _: u32,
    ) -> Result<Vec<DocumentId>, StorageError> {
        Self::unsupported("find_document_ids_by_content_hash")
    }
    async fn find_simhash_candidates(
        &self,
        _: i64,
        _: u32,
        _: DocumentId,
        _: u32,
    ) -> Result<Vec<SimhashCandidate>, StorageError> {
        Self::unsupported("find_simhash_candidates")
    }
    async fn put_duplicate_group(&self, _: &DuplicateGroup) -> Result<(), StorageError> {
        Self::unsupported("put_duplicate_group")
    }
    async fn get_duplicate_group(
        &self,
        _: DuplicateGroupId,
    ) -> Result<Option<DuplicateGroup>, StorageError> {
        Self::unsupported("get_duplicate_group")
    }
    async fn get_duplicate_group_by_member(
        &self,
        _: ObjectId,
    ) -> Result<Option<DuplicateGroup>, StorageError> {
        Self::unsupported("get_duplicate_group_by_member")
    }
    async fn list_duplicate_groups_by_canonical(
        &self,
        _: ObjectId,
        _: u32,
    ) -> Result<Vec<DuplicateGroup>, StorageError> {
        Self::unsupported("list_duplicate_groups_by_canonical")
    }
    async fn put_entity_extraction(&self, _: &EntityExtraction) -> Result<(), StorageError> {
        Self::unsupported("put_entity_extraction")
    }
    async fn get_entity_extraction(
        &self,
        _: EntityExtractionId,
    ) -> Result<Option<EntityExtraction>, StorageError> {
        Self::unsupported("get_entity_extraction")
    }
    async fn list_entity_extractions_by_object(
        &self,
        _: ObjectId,
        _: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError> {
        Self::unsupported("list_entity_extractions_by_object")
    }
    async fn list_entity_extractions_by_entity(
        &self,
        _: EntityId,
        _: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError> {
        Self::unsupported("list_entity_extractions_by_entity")
    }
    async fn list_sources_by_entity(
        &self,
        _: EntityId,
        _: u32,
    ) -> Result<Vec<SourceId>, StorageError> {
        Self::unsupported("list_sources_by_entity")
    }
    async fn put_entity_alias(&self, _: &EntityAlias) -> Result<(), StorageError> {
        Self::unsupported("put_entity_alias")
    }
    async fn get_entity_alias(
        &self,
        _: EntityAliasId,
    ) -> Result<Option<EntityAlias>, StorageError> {
        Self::unsupported("get_entity_alias")
    }
    async fn list_entity_aliases_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityAlias>, StorageError> {
        let inner = self.inner.lock().expect("mutex");
        let mut items: Vec<EntityAlias> = inner
            .aliases
            .iter()
            .filter(|a| a.entity_id == entity_id)
            .cloned()
            .collect();
        items.sort_by_key(|a| a.id);
        items.truncate(limit as usize);
        Ok(items)
    }
    async fn find_entity_aliases_by_text(
        &self,
        alias: &str,
        limit: u32,
    ) -> Result<Vec<EntityAlias>, StorageError> {
        let inner = self.inner.lock().expect("mutex");
        let mut items: Vec<EntityAlias> = inner
            .aliases
            .iter()
            .filter(|a| a.alias == alias)
            .cloned()
            .collect();
        items.sort_by_key(|a| a.id);
        items.truncate(limit as usize);
        Ok(items)
    }
    async fn put_entity_identifier(&self, _: &EntityIdentifier) -> Result<(), StorageError> {
        Self::unsupported("put_entity_identifier")
    }
    async fn get_entity_identifier(
        &self,
        _: EntityIdentifierId,
    ) -> Result<Option<EntityIdentifier>, StorageError> {
        Self::unsupported("get_entity_identifier")
    }
    async fn list_entity_identifiers_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityIdentifier>, StorageError> {
        let inner = self.inner.lock().expect("mutex");
        let mut items: Vec<EntityIdentifier> = inner
            .identifiers
            .iter()
            .filter(|i| i.entity_id == entity_id)
            .cloned()
            .collect();
        items.sort_by_key(|a| a.id);
        items.truncate(limit as usize);
        Ok(items)
    }
    async fn find_entity_identifier_owner(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<EntityIdentifier>, StorageError> {
        Self::unsupported("find_entity_identifier_owner")
    }
    async fn find_entity_identifiers_by_normalized_value(
        &self,
        normalized_value: &str,
        limit: u32,
    ) -> Result<Vec<EntityIdentifier>, StorageError> {
        let inner = self.inner.lock().expect("mutex");
        let mut items: Vec<EntityIdentifier> = inner
            .identifiers
            .iter()
            .filter(|i| i.normalized_value == normalized_value)
            .cloned()
            .collect();
        items.sort_by_key(|a| a.id);
        items.truncate(limit as usize);
        Ok(items)
    }
    async fn get_resolution_candidate(
        &self,
        _: ResolutionCandidateId,
    ) -> Result<Option<ResolutionCandidate>, StorageError> {
        Self::unsupported("get_resolution_candidate")
    }
    async fn list_resolution_candidates(
        &self,
        _: Option<ResolutionStatus>,
        _: Option<&str>,
        _: Option<ResolutionCandidateId>,
        _: u32,
    ) -> Result<Vec<ResolutionCandidate>, StorageError> {
        Self::unsupported("list_resolution_candidates")
    }
    async fn list_resolution_candidates_by_entity(
        &self,
        _: EntityId,
        _: Option<ResolutionStatus>,
        _: Option<ResolutionCandidateId>,
        _: u32,
    ) -> Result<Vec<ResolutionCandidate>, StorageError> {
        Self::unsupported("list_resolution_candidates_by_entity")
    }
    async fn update_resolution_candidate_status(
        &self,
        _: ResolutionCandidateId,
        _: ResolutionStatus,
        _: chrono::DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        Self::unsupported("update_resolution_candidate_status")
    }
    async fn update_resolution_candidate_status_if(
        &self,
        _: ResolutionCandidateId,
        _: ResolutionStatus,
        _: ResolutionStatus,
        _: chrono::DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        Self::unsupported("update_resolution_candidate_status_if")
    }
    async fn update_pending_resolution_candidates_for_pair(
        &self,
        _: EntityId,
        _: EntityId,
        _: ResolutionStatus,
        _: chrono::DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        Self::unsupported("update_pending_resolution_candidates_for_pair")
    }
    async fn put_seed(&self, _: &Seed) -> Result<(), StorageError> {
        Self::unsupported("put_seed")
    }
    async fn get_seed(&self, _: SeedId) -> Result<Option<Seed>, StorageError> {
        Self::unsupported("get_seed")
    }
    async fn list_seeds(
        &self,
        _: Option<&str>,
        _: Option<SeedId>,
        _: u32,
    ) -> Result<Vec<Seed>, StorageError> {
        Self::unsupported("list_seeds")
    }
    async fn list_seeds_by_collection(
        &self,
        _: CollectionId,
        _: Option<&str>,
        _: Option<SeedId>,
        _: u32,
    ) -> Result<Vec<Seed>, StorageError> {
        Self::unsupported("list_seeds_by_collection")
    }
    async fn update_seed_status(&self, _: SeedId, _: &str) -> Result<bool, StorageError> {
        Self::unsupported("update_seed_status")
    }
    async fn put_candidate(&self, _: &Candidate) -> Result<(), StorageError> {
        Self::unsupported("put_candidate")
    }
    async fn get_candidate(&self, _: CandidateId) -> Result<Option<Candidate>, StorageError> {
        Self::unsupported("get_candidate")
    }
    async fn list_candidates(
        &self,
        _: Option<CandidateStatus>,
        _: Option<CandidateId>,
        _: u32,
    ) -> Result<Vec<Candidate>, StorageError> {
        Self::unsupported("list_candidates")
    }
    async fn list_candidates_by_collection(
        &self,
        _: CollectionId,
        _: Option<CandidateStatus>,
        _: Option<CandidateId>,
        _: u32,
    ) -> Result<Vec<Candidate>, StorageError> {
        Self::unsupported("list_candidates_by_collection")
    }
    async fn update_candidate_status(
        &self,
        _: CandidateId,
        _: CandidateStatus,
        _: chrono::DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        Self::unsupported("update_candidate_status")
    }
    async fn put_candidate_evidence(&self, _: &CandidateEvidence) -> Result<(), StorageError> {
        Self::unsupported("put_candidate_evidence")
    }
    async fn record_candidate_discovery(
        &self,
        _: &Candidate,
        _: &CandidateEvidence,
    ) -> Result<storage_core::CandidateDiscoveryOutcome, StorageError> {
        Self::unsupported("record_candidate_discovery")
    }
    async fn get_candidate_evidence(
        &self,
        _: CandidateEvidenceId,
    ) -> Result<Option<CandidateEvidence>, StorageError> {
        Self::unsupported("get_candidate_evidence")
    }
    async fn list_candidate_evidence_by_candidate(
        &self,
        _: CandidateId,
        _: u32,
    ) -> Result<Vec<CandidateEvidence>, StorageError> {
        Self::unsupported("list_candidate_evidence_by_candidate")
    }
    async fn put_ai_run(&self, _: &AiRun) -> Result<(), StorageError> {
        Self::unsupported("put_ai_run")
    }
    async fn get_ai_run(&self, _: AiRunId) -> Result<Option<AiRun>, StorageError> {
        Self::unsupported("get_ai_run")
    }
    async fn list_ai_runs(
        &self,
        _: Option<&str>,
        _: Option<AiRunId>,
        _: u32,
    ) -> Result<Vec<AiRun>, StorageError> {
        Self::unsupported("list_ai_runs")
    }
    async fn put_collection_budget(
        &self,
        _: &core_model::CollectionBudget,
    ) -> Result<(), StorageError> {
        Self::unsupported("put_collection_budget")
    }
    async fn get_collection_budget(
        &self,
        _: CollectionId,
    ) -> Result<Option<core_model::CollectionBudget>, StorageError> {
        Self::unsupported("get_collection_budget")
    }
    async fn try_consume_daily_request_budget(
        &self,
        _: CollectionId,
        _: chrono::NaiveDate,
        _: i64,
        _: i64,
    ) -> Result<storage_core::BudgetConsumption, StorageError> {
        Self::unsupported("try_consume_daily_request_budget")
    }
    async fn try_consume_daily_ai_budget(
        &self,
        _: CollectionId,
        _: chrono::NaiveDate,
        _: i64,
        _: i64,
    ) -> Result<storage_core::BudgetConsumption, StorageError> {
        Self::unsupported("try_consume_daily_ai_budget")
    }
    async fn get_daily_usage(
        &self,
        _: CollectionId,
        _: chrono::NaiveDate,
    ) -> Result<storage_core::DailyUsage, StorageError> {
        Self::unsupported("get_daily_usage")
    }
    async fn list_daily_usage(
        &self,
        _: chrono::NaiveDate,
        _: u32,
    ) -> Result<Vec<storage_core::CollectionDailyUsage>, StorageError> {
        Self::unsupported("list_daily_usage")
    }
    async fn put_merge_history(&self, _: &MergeHistory) -> Result<(), StorageError> {
        Self::unsupported("put_merge_history")
    }
    async fn get_merge_history(
        &self,
        _: MergeHistoryId,
    ) -> Result<Option<MergeHistory>, StorageError> {
        Self::unsupported("get_merge_history")
    }
    async fn list_merge_history_by_entity(
        &self,
        _: EntityId,
        _: u32,
    ) -> Result<Vec<MergeHistory>, StorageError> {
        Self::unsupported("list_merge_history_by_entity")
    }
    async fn put_failed_event(&self, _: &FailedEvent) -> Result<FailedEvent, StorageError> {
        Self::unsupported("put_failed_event")
    }
    async fn get_failed_event(
        &self,
        _: FailedEventId,
    ) -> Result<Option<FailedEvent>, StorageError> {
        Self::unsupported("get_failed_event")
    }
    async fn list_failed_events(
        &self,
        _: Option<FailedEventId>,
        _: u32,
    ) -> Result<Vec<FailedEvent>, StorageError> {
        Self::unsupported("list_failed_events")
    }
    async fn list_failed_events_filtered(
        &self,
        _: Option<&str>,
        _: bool,
        _: Option<FailedEventId>,
        _: u32,
    ) -> Result<Vec<FailedEvent>, StorageError> {
        Self::unsupported("list_failed_events_filtered")
    }
    async fn mark_replayed(
        &self,
        _: FailedEventId,
        _: chrono::DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        Self::unsupported("mark_replayed")
    }
    async fn put_embedding(&self, _: &Embedding) -> Result<(), StorageError> {
        Self::unsupported("put_embedding")
    }
    async fn find_embedding(
        &self,
        _: ObjectId,
        _: EmbeddingTarget,
        _: &str,
        _: &str,
    ) -> Result<Option<Embedding>, StorageError> {
        Self::unsupported("find_embedding")
    }
    async fn list_embeddings_by_target(
        &self,
        _: ObjectId,
        _: EmbeddingTarget,
        _: u32,
    ) -> Result<Vec<Embedding>, StorageError> {
        Self::unsupported("list_embeddings_by_target")
    }
}

/// 每個方法都回錯的名單 store：模擬名單資料表不可用。
pub(crate) struct FailingLists;

fn lists_down<T>() -> Result<T, StorageError> {
    Err(StorageError::Unknown {
        backend: "test",
        message: "測試注入：名單 store 不可用".into(),
    })
}

#[async_trait]
impl ReferenceListStore for FailingLists {
    async fn import_version(
        &self,
        _: &ReferenceListMeta,
        _: &ReferenceVersionMeta,
        _: &[ReferenceEntryInput],
    ) -> Result<ImportReport, StorageError> {
        lists_down()
    }
    async fn activate_version(&self, _: &str, _: &str) -> Result<ActivateReport, StorageError> {
        lists_down()
    }
    async fn find_entries_by_normalized_key(
        &self,
        _: &str,
        _: Option<EntityType>,
        _: u32,
    ) -> Result<Vec<ReferenceMatch>, StorageError> {
        lists_down()
    }
    async fn list_reference_lists(&self) -> Result<Vec<ReferenceListInfo>, StorageError> {
        lists_down()
    }
    async fn list_reference_versions(
        &self,
        _: &str,
        _: u32,
    ) -> Result<Vec<ReferenceListVersion>, StorageError> {
        lists_down()
    }
    async fn get_entry_aliases(
        &self,
        _: Uuid,
        _: u32,
    ) -> Result<Vec<ReferenceAlias>, StorageError> {
        lists_down()
    }
}

/// 一筆被擷取的 log：等級與「訊息＋全部欄位」攤平成的一行文字。
#[derive(Debug, Clone)]
pub(crate) struct CapturedLog {
    pub(crate) level: tracing::Level,
    pub(crate) text: String,
}

/// 測試用的最小 `tracing::Subscriber`：只收 event（不追 span），存進記憶體。
///
/// 自己實作而不引入 `tracing-subscriber`：resolver 沒有那個相依，為了幾支測試加一個不值得。
#[derive(Clone, Default)]
pub(crate) struct LogCapture {
    logs: std::sync::Arc<Mutex<Vec<CapturedLog>>>,
}

impl LogCapture {
    /// 裝成**這個執行緒**的預設 subscriber；回傳的 guard 活著的期間有效。
    /// `#[tokio::test]` 預設是 current-thread runtime，跨 `.await` 仍在同一條執行緒上。
    pub(crate) fn install() -> (Self, tracing::subscriber::DefaultGuard) {
        let capture = Self::default();
        let guard = tracing::subscriber::set_default(capture.clone());
        (capture, guard)
    }

    pub(crate) fn logs(&self) -> Vec<CapturedLog> {
        self.logs.lock().expect("log mutex").clone()
    }

    /// 指定等級、文字含 `needle` 的 log 筆數。
    pub(crate) fn count(&self, level: tracing::Level, needle: &str) -> usize {
        self.logs()
            .iter()
            .filter(|l| l.level == level && l.text.contains(needle))
            .count()
    }
}

struct FieldText(String);

impl tracing::field::Visit for FieldText {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl tracing::Subscriber for LogCapture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut text = FieldText(String::new());
        event.record(&mut text);
        self.logs.lock().expect("log mutex").push(CapturedLog {
            level: *event.metadata().level(),
            text: text.0,
        });
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
