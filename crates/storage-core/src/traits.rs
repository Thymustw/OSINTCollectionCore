//! Capability traits。每個 trait 對應一種真實能力，不要合成巨型萬能介面。

use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use core_model::{
    AiRun, AiRunId, Candidate, CandidateEvidence, CandidateEvidenceId, CandidateId,
    CandidateStatus, Collection, CollectionBudget, CollectionId, Connector, ConnectorId, Document,
    DocumentId, DocumentType, DuplicateGroup, DuplicateGroupId, Embedding, EmbeddingTarget, Entity,
    EntityAlias, EntityAliasId, EntityExtraction, EntityExtractionId, EntityId, EntityIdentifier,
    EntityIdentifierId, EntityType, Event, EventId, FailedEvent, FailedEventId, Job, JobId,
    JobStatus, MergeHistory, MergeHistoryId, NetworkRule, NetworkRuleId, ObjectId, Provenance,
    ProvenanceId, RawEvidence, RawEvidenceId, Relationship, RelationshipEvidence,
    RelationshipEvidenceId, RelationshipId, RelationshipType, ResolutionCandidate,
    ResolutionCandidateId, ResolutionStatus, Seed, SeedId, Source, SourceId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::cooccurrence::ChunkEntityStore;
use crate::error::StorageError;
use crate::health::HealthProvider;
use crate::outbox::EventOutboxStore;

/// `connectors.checkpoint` 的部分更新方式。
///
/// collector 對 checkpoint 有兩種寫法：成功時用 HTTP 快取欄位**替換**一組鍵、
/// 失敗時只**合併** `last_error`。若只提供替換，呼叫端就得先讀再寫，中間若有
/// 另一個 collector 更新 etag，`last_error` 寫回會把 etag 蓋掉。
///
/// `Merge` 在 PostgreSQL 是 `jsonb ||`、SQLite 是 `json_patch`，都在單一
/// `UPDATE` 裡完成，不另外 SELECT。頂層鍵合併；JSON `null` 的語意見
/// [`CheckpointUpdate::Merge`]。
#[derive(Debug, Clone, Default, PartialEq)]
pub enum CheckpointUpdate {
    /// 不改 `checkpoint`。
    #[default]
    Unchanged,
    /// 整個 JSON 替換。
    Replace(Value),
    /// 合併頂層鍵，其他鍵保留。
    ///
    /// JSON `null`：PostgreSQL `||` 會把該鍵設成 `null`；SQLite `json_patch`
    /// 會刪掉該鍵。對 `serde` 的 `Option` 欄位兩者都是 `None`，呼叫端不要依賴
    /// 「鍵還在、值是 null」。
    Merge(Value),
}

/// connector 執行狀態的部分更新。每個欄位 `None`／[`CheckpointUpdate::Unchanged`]
/// 代表不改。
///
/// 這是給 collector 標記 running／成功／失敗用的，**不要**拿來改
/// `enabled`／`schedule`／`configuration`——那些走 `put_connector`
/// （API PATCH 的整列編輯）。
///
/// `last_run`／`last_success` 的 `None` 是「不改」，沒有「清成 SQL NULL」的路徑；
/// collector 從來不會清這兩個欄位。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConnectorRunStateUpdate {
    pub status: Option<String>,
    pub last_run: Option<DateTime<Utc>>,
    pub last_success: Option<DateTime<Utc>>,
    pub error_count: Option<i32>,
    pub checkpoint: CheckpointUpdate,
}

impl ConnectorRunStateUpdate {
    /// `Replace`／`Merge` 的值必須是 JSON 物件，否則回 [`StorageError::ConstraintViolation`]。
    pub fn validate(&self) -> Result<(), StorageError> {
        match &self.checkpoint {
            CheckpointUpdate::Unchanged => Ok(()),
            CheckpointUpdate::Replace(value) | CheckpointUpdate::Merge(value) => {
                if value.is_object() {
                    Ok(())
                } else {
                    Err(StorageError::ConstraintViolation {
                        message: format!(
                            "connector checkpoint 更新必須是 JSON 物件，實際是 {}。\
                             請改傳 object，例如 `{{\"last_error\": \"...\"}}`",
                            json_value_kind(value)
                        ),
                    })
                }
            }
        }
    }

    /// 把這次更新套到記憶體中的 connector。給 trait 預設實作與測試替身用。
    pub fn apply_to(&self, connector: &mut Connector) {
        if let Some(status) = &self.status {
            connector.status = status.clone();
        }
        if let Some(last_run) = self.last_run {
            connector.last_run = Some(last_run);
        }
        if let Some(last_success) = self.last_success {
            connector.last_success = Some(last_success);
        }
        if let Some(error_count) = self.error_count {
            connector.error_count = error_count;
        }
        match &self.checkpoint {
            CheckpointUpdate::Unchanged => {}
            CheckpointUpdate::Replace(value) => connector.checkpoint = value.clone(),
            CheckpointUpdate::Merge(patch) => {
                connector.checkpoint = merge_json_objects(&connector.checkpoint, patch);
            }
        }
    }

    /// adapter 組 SQL 用：模式字串 + 可選的 JSON 值。
    #[must_use]
    pub fn checkpoint_sql_parts(&self) -> (&'static str, Option<&Value>) {
        match &self.checkpoint {
            CheckpointUpdate::Unchanged => ("unchanged", None),
            CheckpointUpdate::Replace(value) => ("replace", Some(value)),
            CheckpointUpdate::Merge(value) => ("merge", Some(value)),
        }
    }
}

/// 合併 JSON 物件的頂層鍵。`patch` 的鍵覆寫 `base`；`null` 值會寫入該鍵
/// （不是刪除），對齊 PostgreSQL `jsonb ||`。`base` 不是物件時從空物件開始。
#[must_use]
pub fn merge_json_objects(base: &Value, patch: &Value) -> Value {
    let mut out = match base {
        Value::Object(map) => map.clone(),
        _ => serde_json::Map::new(),
    };
    if let Value::Object(patch_map) = patch {
        for (key, value) in patch_map {
            out.insert(key.clone(), value.clone());
        }
    }
    Value::Object(out)
}

/// `reclaim_orphan_collect_runs` 寫進 `jobs.error` 的固定訊息。
///
/// 被 SIGKILL 時不知道寫到哪一步，所以用 Failed 不是 Cancelled，
/// 讓 `/ops/dlq` 看得到。步驟 3 的保留期限靠 `completed_at`。
pub const RECLAIM_ORPHAN_COLLECT_JOB_ERROR: &str = "collector 非正常結束（啟動回收）";

/// [`RelationalStore::reclaim_orphan_jobs`] 寫進 `jobs.error` 的訊息。
pub const RECLAIM_ORPHAN_JOB_ERROR: &str =
    "worker 非正常結束（SIGKILL／OOM），啟動時回收；可重新觸發這個 job";

/// `purge_jobs`／`count_purgeable_jobs` 的過濾條件。
///
/// 單次 `purge_jobs` 只刪一批（`<= limit`）。迴圈與批次間 sleep 由呼叫端
/// （`core_jobs::JobRetention`）負責，adapter 不做無界刪除。
///
/// 時間欄位是 `completed_at`（不是 `created_at`）：「結束後保留 N 天」以結束
/// 時間為準。`completed_at IS NULL` 的列不會被選中——那是沒走 JobService
/// 狀態機的資料異常，不該靜默清掉。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobPurgeFilter {
    pub job_type: String,
    pub statuses: Vec<JobStatus>,
    pub older_than: DateTime<Utc>,
    /// 單次最多刪幾列。`count_purgeable_jobs` 忽略這個欄位。
    pub limit: u32,
}

impl JobPurgeFilter {
    /// 驗證 type／status。`count_purgeable_jobs` 走這條（不受 limit 限制）。
    pub fn validate_scope(&self) -> Result<(), StorageError> {
        if self.job_type.trim().is_empty() {
            return Err(StorageError::ConstraintViolation {
                message: "purge 的 job_type 不可為空。請指定種類（例如 collect），\
                     或省略 body 改套用 [retention.jobs] 的規則"
                    .into(),
            });
        }
        if self.statuses.is_empty() {
            return Err(StorageError::ConstraintViolation {
                message: "purge 的 statuses 不可為空。只允許終態 completed／failed／cancelled；\
                     請指定至少一個，或省略 body 改套用 [retention.jobs] 的規則"
                    .into(),
            });
        }
        for status in &self.statuses {
            if !status.is_purge_eligible() {
                return Err(StorageError::ConstraintViolation {
                    message: format!(
                        "purge 不可刪 `{}` 狀態的 job（queued／running／retrying 仍在進行中）。\
                         只允許 completed／failed／cancelled",
                        status.as_str()
                    ),
                });
            }
        }
        Ok(())
    }

    /// 驗證 type／status／limit。`purge_jobs` 走這條。
    pub fn validate(&self) -> Result<(), StorageError> {
        self.validate_scope()?;
        if self.limit < 1 {
            return Err(StorageError::ConstraintViolation {
                message: format!(
                    "purge 的 limit 必須 ≥ 1（目前是 {}）。單次只刪一批，迴圈由呼叫端負責",
                    self.limit
                ),
            });
        }
        if self.limit > 100_000 {
            return Err(StorageError::ConstraintViolation {
                message: format!(
                    "purge 的 limit 不可超過 100000（目前是 {}）。請改小批次、多跑幾輪",
                    self.limit
                ),
            });
        }
        Ok(())
    }

    /// 把 status 編成資料庫用的 snake_case 字串。呼叫前應先 `validate_scope`。
    pub fn encoded_statuses(&self) -> Result<Vec<String>, StorageError> {
        self.statuses
            .iter()
            .map(crate::codec::encode_enum)
            .collect()
    }
}

fn json_value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// 關聯式 CRUD（PostgreSQL canonical 與 SQLite embedded 共用語意，效能不要求相同）。
///
/// `put_*` 是依主鍵 upsert。`insert_raw_evidence` 只插入；同一 `id` 再寫必須失敗。
#[async_trait]
pub trait RelationalStore: HealthProvider {
    async fn put_source(&self, source: &Source) -> Result<(), StorageError>;
    async fn get_source(&self, id: SourceId) -> Result<Option<Source>, StorageError>;
    async fn delete_source(&self, id: SourceId) -> Result<bool, StorageError>;
    /// 依 UUID v7 由新到舊列出。cursor 語意同 [`RelationalStore::list_jobs`]。
    async fn list_sources(
        &self,
        after: Option<SourceId>,
        limit: u32,
    ) -> Result<Vec<Source>, StorageError>;

    async fn put_network_rule(&self, rule: &NetworkRule) -> Result<(), StorageError>;
    async fn get_network_rule(
        &self,
        id: NetworkRuleId,
    ) -> Result<Option<NetworkRule>, StorageError>;
    async fn list_network_rules(
        &self,
        source_id: SourceId,
    ) -> Result<Vec<NetworkRule>, StorageError>;
    async fn delete_network_rule(&self, id: NetworkRuleId) -> Result<bool, StorageError>;

    async fn put_connector(&self, connector: &Connector) -> Result<(), StorageError>;
    async fn get_connector(&self, id: ConnectorId) -> Result<Option<Connector>, StorageError>;
    async fn delete_connector(&self, id: ConnectorId) -> Result<bool, StorageError>;
    /// `enabled = true` 的 connector，依 id 升序。collector 排程迴圈用。
    async fn list_enabled_connectors(&self) -> Result<Vec<Connector>, StorageError>;
    /// 全部 connector（含 `enabled = false`），依 `id` 遞減、cursor 分頁。
    /// 與 [`RelationalStore::list_enabled_connectors`] 的差別是不過濾 `enabled`，
    /// 排程迴圈不該用這個——它會把停用的 connector 也跑起來。
    ///
    /// ⚠️ 這裡**不能**說「最新的在前」。connector 的 id 不保證是 UUID v7：
    /// `POST /api/v1/import` 建立的 connector 用的是 UUID v5
    /// （`core-api::import` 以 source + format 推導，為了冪等），沒有時間序。
    /// 其他 list 方法（source／raw evidence／document／job）的 id 都是 v7，才有時間序。
    async fn list_connectors(
        &self,
        after: Option<ConnectorId>,
        limit: u32,
    ) -> Result<Vec<Connector>, StorageError>;
    /// 同 [`RelationalStore::list_connectors`]，但可依 `enabled` 過濾。
    /// `enabled = None` 等同不過濾。
    ///
    /// 過濾**必須在 SQL 裡做**，理由同 [`RelationalStore::list_jobs_by_status`]：
    /// 先取一頁再在程式端 filter，會讓「這個 source 沒有停用的 connector」與
    /// 「最新一頁裡沒有停用的 connector」變成同一個答案。
    async fn list_connectors_by_enabled(
        &self,
        enabled: Option<bool>,
        after: Option<ConnectorId>,
        limit: u32,
    ) -> Result<Vec<Connector>, StorageError>;

    /// 只更新 connector 的執行狀態欄位，不動 `enabled`／`schedule`／`configuration`
    /// 等 operator 可 PATCH 的欄位。
    ///
    /// 回 `true` 代表改到一列，`false` 代表 id 不存在——比照
    /// [`RelationalStore::update_candidate_status`]。
    ///
    /// # 預設實作
    ///
    /// 預設是 `get_connector` + 改欄位 + `put_connector`，**沒有部分更新的保證**：
    /// 兩個呼叫之間若有人 PATCH `enabled`，這次寫回會把 `enabled` 蓋回去。
    /// 只給測試替身用（resolver 的 MemoryStore）。生產 adapter 必須覆寫成
    /// 單一 `UPDATE ... SET`，只動有給值的欄位。
    async fn update_connector_run_state(
        &self,
        id: ConnectorId,
        update: &ConnectorRunStateUpdate,
    ) -> Result<bool, StorageError> {
        update.validate()?;
        let Some(mut connector) = self.get_connector(id).await? else {
            return Ok(false);
        };
        update.apply_to(&mut connector);
        self.put_connector(&connector).await?;
        Ok(true)
    }

    async fn put_collection(&self, collection: &Collection) -> Result<(), StorageError>;
    async fn get_collection(&self, id: CollectionId) -> Result<Option<Collection>, StorageError>;
    async fn delete_collection(&self, id: CollectionId) -> Result<bool, StorageError>;
    /// 依 UUID v7 由新到舊列出。cursor 語意同 [`RelationalStore::list_jobs`]。
    async fn list_collections(
        &self,
        after: Option<CollectionId>,
        limit: u32,
    ) -> Result<Vec<Collection>, StorageError>;
    async fn link_collection_source(
        &self,
        collection_id: CollectionId,
        source_id: SourceId,
    ) -> Result<(), StorageError>;
    async fn link_collection_connector(
        &self,
        collection_id: CollectionId,
        connector_id: ConnectorId,
    ) -> Result<(), StorageError>;
    async fn link_collection_object(
        &self,
        collection_id: CollectionId,
        object_id: ObjectId,
    ) -> Result<(), StorageError>;
    /// 這個 Collection 連到哪些 Source，依 `source_id` 升序，`limit` 夾在 1..=100。
    ///
    /// SPEC §7 的 Relations（sources／connectors／objects）在關聯表裡，
    /// 少了這三個反查就只能寫進去、讀不出來——`GET /api/v1/collections/{id}`
    /// 會永遠回空清單，而且不會有任何錯誤。
    async fn list_collection_sources(
        &self,
        collection_id: CollectionId,
        limit: u32,
    ) -> Result<Vec<SourceId>, StorageError>;
    /// 同 [`RelationalStore::list_collection_sources`]，回 Connector。
    async fn list_collection_connectors(
        &self,
        collection_id: CollectionId,
        limit: u32,
    ) -> Result<Vec<ConnectorId>, StorageError>;
    /// 同 [`RelationalStore::list_collection_sources`]，回 object（Document 等）。
    async fn list_collection_objects(
        &self,
        collection_id: CollectionId,
        limit: u32,
    ) -> Result<Vec<ObjectId>, StorageError>;
    /// 這個 Source 被哪些 Collection 掛上，依 `collection_id` 升序，`limit` 夾在 1..=100。
    ///
    /// collector／匯入用它算出「這筆原始證據屬於哪些調查」。
    /// 一個來源可屬於多個集合，所以是清單不是單一 id。
    async fn list_collections_by_source(
        &self,
        source_id: SourceId,
        limit: u32,
    ) -> Result<Vec<CollectionId>, StorageError>;
    /// 同 [`RelationalStore::list_collections_by_source`]，對象是 Connector。
    async fn list_collections_by_connector(
        &self,
        connector_id: ConnectorId,
        limit: u32,
    ) -> Result<Vec<CollectionId>, StorageError>;
    /// 這筆原始證據寫入時被歸到哪些集合。依 `collection_id` 升序，`limit` 夾在 1..=100。
    async fn list_collections_by_raw_evidence(
        &self,
        raw_evidence_id: RawEvidenceId,
        limit: u32,
    ) -> Result<Vec<CollectionId>, StorageError>;
    /// 從集合拿掉一個 Source。回 `true` 代表真的刪到一列，`false` 代表本來就沒掛上。
    ///
    /// 只影響之後收進來的資料，不回填已經落地的原始證據／文件——回填等於改寫
    /// 「這筆資料當時屬於哪個調查」，會讓歸屬紀錄不可信。
    async fn unlink_collection_source(
        &self,
        collection_id: CollectionId,
        source_id: SourceId,
    ) -> Result<bool, StorageError>;
    /// 同 [`RelationalStore::unlink_collection_source`]，對象是 Connector。
    async fn unlink_collection_connector(
        &self,
        collection_id: CollectionId,
        connector_id: ConnectorId,
    ) -> Result<bool, StorageError>;

    /// 一次把多個 Source／Connector 掛到集合上，**全部在同一個交易裡**。
    ///
    /// 任何一筆失敗（例如 id 不存在撞 FK → `ConstraintViolation`）整批回滾，
    /// 不會留下「掛了一半」的狀態。已經掛上的組合不算錯（`ON CONFLICT DO NOTHING`），
    /// 重複 id 也不算錯。兩個切片都空 = 什麼都不做。
    ///
    /// 為什麼不讓呼叫端逐筆呼叫 `link_collection_source`：core-api 拿到的是
    /// `dyn RelationalStore`（沒有 `TransactionalStore`），逐筆寫在中途出錯時
    /// 前面寫的關聯不會消失，回應卻是錯誤——呼叫端不知道有半成品存在。
    async fn link_collection_members(
        &self,
        collection_id: CollectionId,
        source_ids: &[SourceId],
        connector_ids: &[ConnectorId],
    ) -> Result<(), StorageError>;

    /// 寫入（upsert）一筆 Collection 並掛上 Source／Connector，**同一個交易**。
    ///
    /// 語意 = `put_collection` + [`RelationalStore::link_collection_members`]，
    /// 但任何一步失敗都不會留下「集合建了、關聯只掛一半」或「集合建了、關聯沒掛」。
    async fn create_collection_with_members(
        &self,
        collection: &Collection,
        source_ids: &[SourceId],
        connector_ids: &[ConnectorId],
    ) -> Result<(), StorageError>;

    /// Raw Evidence 寫入後不可變。重複主鍵回 `Conflict`，不可變成 update。
    ///
    /// `collection_ids` 是這筆證據當下屬於哪些調查集合，在**同一個交易**裡
    /// 寫進 `raw_evidence_collections`。空切片代表不屬於任何集合（合法）。
    /// 重複的 id 會被去重；不存在的 collection_id 會因 FK 讓整筆寫入失敗，
    /// 不會留下「證據寫了、關聯沒寫」的半套狀態。
    async fn insert_raw_evidence(
        &self,
        evidence: &RawEvidence,
        collection_ids: &[CollectionId],
    ) -> Result<(), StorageError>;
    async fn get_raw_evidence(
        &self,
        id: RawEvidenceId,
    ) -> Result<Option<RawEvidence>, StorageError>;
    /// 依 UUID v7 由新到舊列出。排序用 `id` 而不是 `retrieved_at`：cursor 是 id，
    /// 排序鍵與 cursor 必須是同一欄，否則同一 `retrieved_at` 的多筆會在翻頁時漏掉或重複。
    /// UUID v7 前 48 bit 是毫秒時間戳，實務上等同「最新的在前」。
    async fn list_raw_evidence(
        &self,
        after: Option<RawEvidenceId>,
        limit: u32,
    ) -> Result<Vec<RawEvidence>, StorageError>;
    /// 同 [`RelationalStore::list_raw_evidence`]，但只含指定 source。
    async fn list_raw_evidence_by_source(
        &self,
        source_id: SourceId,
        after: Option<RawEvidenceId>,
        limit: u32,
    ) -> Result<Vec<RawEvidence>, StorageError>;

    async fn put_document(&self, document: &Document) -> Result<(), StorageError>;
    async fn get_document(&self, id: DocumentId) -> Result<Option<Document>, StorageError>;
    async fn delete_document(&self, id: DocumentId) -> Result<bool, StorageError>;
    /// 依 UUID v7 由新到舊列出。排序鍵同樣是 `id` 而非 `observed_at`，理由見
    /// [`RelationalStore::list_raw_evidence`]。
    async fn list_documents(
        &self,
        after: Option<DocumentId>,
        limit: u32,
    ) -> Result<Vec<Document>, StorageError>;
    /// 同 [`RelationalStore::list_documents`]，但可依 `object_type` 過濾，
    /// 並可選擇是否含重複文件（`duplicate_of IS NOT NULL` 的那些）。
    ///
    /// `GET /api/v1/objects` 的預設是**排除**重複：一份文章被十個站轉載時，
    /// 預設列表應該看到一筆而不是十一筆。要看全部就傳 `include_duplicates=true`。
    ///
    /// 兩個條件都在 SQL 裡做，理由同 [`RelationalStore::list_jobs_by_status`]：
    /// 取回一頁再在程式端濾掉重複，會讓「最近 20 筆剛好全是轉載」變成一個空頁，
    /// 使用者只會以為系統沒有資料。
    async fn list_documents_filtered(
        &self,
        object_type: Option<DocumentType>,
        include_duplicates: bool,
        after: Option<DocumentId>,
        limit: u32,
    ) -> Result<Vec<Document>, StorageError>;

    async fn put_entity(&self, entity: &Entity) -> Result<(), StorageError>;
    async fn get_entity(&self, id: EntityId) -> Result<Option<Entity>, StorageError>;
    async fn delete_entity(&self, id: EntityId) -> Result<bool, StorageError>;
    /// 依 Entity 的**自然鍵** `(entity_type, normalized_name)` 查出既有 Entity。
    ///
    /// 這是 entity-worker 的去重依據：同一個 `CVE-2026-0001` 出現在一百篇文章裡，
    /// 應該對到**同一個** Entity（更新 `last_seen`），而不是建一百個。
    /// `0005_entity_natural_key.sql` 的 unique index 保證最多只會有一列。
    ///
    /// ⚠️ `normalized_name` 由呼叫端負責正規化（大小寫、IPv6 壓縮形式等），
    /// 這裡是**完全相等**比對，不做大小寫折疊——把折疊放進 SQL 會讓查詢走不到索引，
    /// 而且兩個 backend 的 collation 規則不同，等於在 PG 與 SQLite 上有兩種語意。
    async fn find_entity_by_normalized_name(
        &self,
        entity_type: EntityType,
        normalized_name: &str,
    ) -> Result<Option<Entity>, StorageError>;
    /// 依 `id` 遞減、cursor 分頁列出 Entity。`osint-cli entities list` 用。
    ///
    /// ⚠️ 這裡**不能**說「最新的在前」。Entity 的 id 是 UUID v5
    /// （entity-worker 由 `(entity_type, normalized_name)` 推導，為了冪等），沒有時間序。
    /// 要按時間看請自己比對 `last_seen`。理由同 [`RelationalStore::list_connectors`]。
    async fn list_entities(
        &self,
        after: Option<EntityId>,
        limit: u32,
    ) -> Result<Vec<Entity>, StorageError>;
    /// 同 [`RelationalStore::list_entities`]，但可依 `entity_type` 過濾
    /// （`None` 等同不過濾）。過濾在 SQL 裡做，理由同
    /// [`RelationalStore::list_documents_filtered`]。
    async fn list_entities_by_type(
        &self,
        entity_type: Option<EntityType>,
        after: Option<EntityId>,
        limit: u32,
    ) -> Result<Vec<Entity>, StorageError>;

    async fn put_relationship(&self, relationship: &Relationship) -> Result<(), StorageError>;
    async fn get_relationship(
        &self,
        id: RelationshipId,
    ) -> Result<Option<Relationship>, StorageError>;
    async fn delete_relationship(&self, id: RelationshipId) -> Result<bool, StorageError>;
    /// 列出「這個物件參與的」Relationship——`source_object_id` **或** `target_object_id`
    /// 命中都算，依 `id` 遞減，`limit` 夾在 1..=100。
    ///
    /// 刻意合成一個方法而不是分成 `by_source` / `by_target`：SPEC §26 Acceptance E 要從
    /// **Entity** 往回走（Entity 在 `mentions` 裡是 target），CLI 的 `documents show` 要從
    /// **Document** 往下走（Document 是 source）。拆成兩個方法只會讓每個呼叫端都得各查一次
    /// 再自己合併去重。`idx_relationships_source` 與 `idx_relationships_target` 兩個索引都在，
    /// PostgreSQL 會走 bitmap OR。
    async fn list_relationships_by_object(
        &self,
        object_id: ObjectId,
        limit: u32,
    ) -> Result<Vec<Relationship>, StorageError>;
    /// 全部 Relationship，依 `id` 遞減、cursor 分頁。cursor 語意同
    /// [`RelationalStore::list_jobs`]。
    ///
    /// 與 [`RelationalStore::list_relationships_by_object`] 的差別是**不綁任何一端**：
    /// 那個方法回答「這個物件牽涉到什麼」，這個回答「系統裡有哪些邊」
    /// （Operations Center 的瀏覽、圖投影重建的來源）。
    ///
    /// ⚠️ 這裡**不能**說「最新的在前」。entity-worker 寫的 Relationship id 是 UUID v5
    /// （由 `(source, type, target)` 推導，為了冪等），沒有時間序。理由同
    /// [`RelationalStore::list_connectors`]；要按時間看請比對 `last_seen`。
    async fn list_relationships(
        &self,
        after: Option<RelationshipId>,
        limit: u32,
    ) -> Result<Vec<Relationship>, StorageError>;
    /// 同 [`RelationalStore::list_relationships`]，但可依 `relationship_type` 過濾
    /// （`None` 等同不過濾）。過濾在 SQL 裡做，理由同
    /// [`RelationalStore::list_documents_filtered`]。
    async fn list_relationships_by_type(
        &self,
        relationship_type: Option<RelationshipType>,
        after: Option<RelationshipId>,
        limit: u32,
    ) -> Result<Vec<Relationship>, StorageError>;

    async fn put_relationship_evidence(
        &self,
        evidence: &RelationshipEvidence,
    ) -> Result<(), StorageError>;
    async fn get_relationship_evidence(
        &self,
        id: RelationshipEvidenceId,
    ) -> Result<Option<RelationshipEvidence>, StorageError>;
    /// 一條 Relationship 的證據列，依 `created_at` 升序，`limit` 夾在 1..=100。
    ///
    /// **SPEC §12「任何 relationship 必須能回查 evidence」就是靠這個方法落地的。**
    /// 沒有它，`relationship_evidence` 只能用主鍵單筆取回——等於知道答案才查得到，
    /// 那條可追溯性要求形同虛設。
    async fn list_relationship_evidence(
        &self,
        relationship_id: RelationshipId,
        limit: u32,
    ) -> Result<Vec<RelationshipEvidence>, StorageError>;

    async fn put_event(&self, event: &Event) -> Result<(), StorageError>;
    async fn get_event(&self, id: EventId) -> Result<Option<Event>, StorageError>;
    async fn delete_event(&self, id: EventId) -> Result<bool, StorageError>;
    /// 依 UUID v7 由新到舊列出。cursor 語意同 [`RelationalStore::list_jobs`]。
    ///
    /// ⚠️ 這裡的 `Event` 是 SPEC §13 的**領域事件物件**（存在 `events` 表裡的
    /// 情報事件），不是 Redpanda 上的 `EventEnvelope`。兩者只是名字撞在一起。
    async fn list_events(
        &self,
        after: Option<EventId>,
        limit: u32,
    ) -> Result<Vec<Event>, StorageError>;

    async fn put_provenance(&self, provenance: &Provenance) -> Result<(), StorageError>;
    async fn get_provenance(&self, id: ProvenanceId) -> Result<Option<Provenance>, StorageError>;
    /// 依 RawEvidence 查出溯源列。normalizer 用來判斷同一筆是否已正規化。
    async fn list_provenance_by_raw_evidence(
        &self,
        raw_evidence_id: RawEvidenceId,
    ) -> Result<Vec<Provenance>, StorageError>;
    /// 依 subject（Document／Entity 等衍生物件）查出溯源列，依時間升序。
    /// `osint-cli documents show` 用來把「Document ← 哪個 processor ← 哪筆 RawEvidence」串起來。
    async fn list_provenance_by_subject(
        &self,
        subject_id: ObjectId,
    ) -> Result<Vec<Provenance>, StorageError>;

    async fn put_job(&self, job: &Job) -> Result<(), StorageError>;
    async fn get_job(&self, id: JobId) -> Result<Option<Job>, StorageError>;
    async fn delete_job(&self, id: JobId) -> Result<bool, StorageError>;
    /// 依 UUID v7 由新到舊列出。`after` 為上一頁最後一筆 id（嚴格小於）。
    /// `limit` 由呼叫端夾在 1..=100。
    async fn list_jobs(&self, after: Option<JobId>, limit: u32) -> Result<Vec<Job>, StorageError>;
    /// 同 [`RelationalStore::list_jobs`]，但只含指定 `status`。
    ///
    /// 過濾**必須在 SQL 裡做**。先 `list_jobs` 再在程式端 filter 是錯的：
    /// 一頁只有 100 筆，佇列裡有一萬筆 queued 時，取回最新 100 筆再過濾出
    /// running 的，得到的可能是空頁——而「沒有 running 的 job」與
    /// 「最新 100 筆裡沒有 running 的 job」是完全不同的兩件事，
    /// 前者會讓運維以為佇列空了。
    async fn list_jobs_by_status(
        &self,
        status: JobStatus,
        after: Option<JobId>,
        limit: u32,
    ) -> Result<Vec<Job>, StorageError>;

    /// 同 [`RelationalStore::list_jobs_by_status`]，再依 `job_type` 過濾。
    /// 過濾必須在 SQL 裡做，理由同 `list_jobs_by_status`。
    ///
    /// # 預設實作
    ///
    /// 回 [`StorageError::UnsupportedCapability`]。測試替身（resolver 的
    /// MemoryStore）不必覆寫；生產 adapter 必須覆寫成 SQL 過濾。
    async fn list_jobs_by_status_and_type(
        &self,
        _status: JobStatus,
        _job_type: &str,
        _after: Option<JobId>,
        _limit: u32,
    ) -> Result<Vec<Job>, StorageError> {
        Err(StorageError::UnsupportedCapability {
            backend: "relational",
            capability: "list_jobs_by_status_and_type",
        })
    }

    /// 刪一批符合條件的 job。單次最多 `filter.limit` 列，由舊到新
    /// （`ORDER BY completed_at`）。回實際刪除列數。
    ///
    /// `filter.validate()` 在程式層執行：statuses 為空或含非終態時回
    /// [`StorageError::ConstraintViolation`]，不能只靠呼叫端自律。
    ///
    /// # 預設實作
    ///
    /// 先 validate，再回 [`StorageError::UnsupportedCapability`]。
    /// resolver 三個 MemoryStore 不必改。
    async fn purge_jobs(&self, filter: &JobPurgeFilter) -> Result<u64, StorageError> {
        filter.validate()?;
        Err(StorageError::UnsupportedCapability {
            backend: "relational",
            capability: "purge_jobs",
        })
    }

    /// 符合條件、可被 purge 的列數。**不受 `filter.limit` 限制**（dry-run 要看
    /// 全部，不是一批）。仍走 `validate_scope`：非終態回 ConstraintViolation。
    ///
    /// # 預設實作
    ///
    /// 同 [`RelationalStore::purge_jobs`]。
    async fn count_purgeable_jobs(&self, filter: &JobPurgeFilter) -> Result<u64, StorageError> {
        filter.validate_scope()?;
        Err(StorageError::UnsupportedCapability {
            backend: "relational",
            capability: "count_purgeable_jobs",
        })
    }

    /// 把上次非正常結束留下的 collect 工作收回來。
    ///
    /// **單一副本前提**：compose 目前 collector 只有一個副本。這支方法會把
    /// **所有** `jobs.type='collect' AND status='running'` 標成 failed、
    /// **所有** `connectors.status='running'` 標成 idle。多副本時會誤收
    /// 別的副本正在跑的工作，屆時要改成 lease。
    ///
    /// Job 用 Failed 不用 Cancelled：被 SIGKILL 時不知道寫到哪一步，
    /// Failed 才能出現在 `/ops/dlq`。必須設 `completed_at`，步驟 3 的
    /// 保留期限靠它。`error_count` 不加——被中斷不是來源的錯，不該觸發退避。
    ///
    /// 回 `(jobs_reclaimed, connectors_reclaimed)`。
    ///
    /// # 預設實作
    ///
    /// 回 [`StorageError::UnsupportedCapability`]。測試替身不必覆寫。
    async fn reclaim_orphan_collect_runs(
        &self,
        _now: DateTime<Utc>,
    ) -> Result<(u64, u64), StorageError> {
        Err(StorageError::UnsupportedCapability {
            backend: "relational",
            capability: "reclaim_orphan_collect_runs",
        })
    }

    /// 把上次非正常結束（SIGKILL／OOM）留下、卡在 `running` 的 job 收回成 Failed。
    /// 給 graph-worker／stix-worker／discovery-worker 啟動時呼叫，只收自己負責的 `job_types`。
    ///
    /// **為什麼需要**：被 SIGKILL 的 job 停在 `running`；worker 重啟後收到同一則
    /// `job.dispatched`，`can_transition(Running, Running)` 擋下、commit offset——
    /// 這個 job 從此沒有人處理，也沒有人標失敗（2026-11-18 實測重現）。
    ///
    /// **單一副本前提**同 [`Self::reclaim_orphan_collect_runs`]：每種 job_type 只有一個
    /// worker 副本在跑，所以它啟動時這些類型的 running 一定是孤兒。多副本時會誤收
    /// 別的副本正在跑的 job，屆時要改成 lease。
    ///
    /// Failed（不是 Cancelled）、設 `completed_at`、`error` 用
    /// [`RECLAIM_ORPHAN_JOB_ERROR`]——理由同 collect。`job_types` 為空時不動任何列、回 0。
    ///
    /// # 預設實作
    ///
    /// 回 [`StorageError::UnsupportedCapability`]。測試替身不必覆寫。
    async fn reclaim_orphan_jobs(
        &self,
        _job_types: &[&str],
        _now: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        Err(StorageError::UnsupportedCapability {
            backend: "relational",
            capability: "reclaim_orphan_jobs",
        })
    }

    /// Dedup Stage 1 候選：`documents.external_key` 完全相同、且 `id` **嚴格小於 `before`**
    /// 的 Document，依 `id` 升序（最舊在前）。`limit` 由 adapter 夾在 1..=100，不可無界。
    ///
    /// 兩個約束都是刻意的：
    /// * **升序**與其他 `list_*`（降序）相反——dedup 要的是「誰先存在」，
    ///   UUID v7 最小的那筆就是 canonical 候選。
    /// * **只看比自己早的**不只是「排除自己」。若允許比對到更新的 Document，
    ///   事件亂序時可能出現 A 指向 B、B 指向 A 的 `duplicate_of` 環，
    ///   之後任何一次 canonical 解析都會無限繞下去。限制成單向（永遠指向更小的 id）
    ///   讓環在結構上不可能存在。代價是亂序抵達時可能漏判一組重複——
    ///   漏判可以事後重跑補回來，環不行。
    async fn find_document_ids_by_external_key(
        &self,
        external_key: &str,
        before: DocumentId,
        limit: u32,
    ) -> Result<Vec<DocumentId>, StorageError>;
    /// Dedup Stage 2 候選：`documents.canonical_url` 完全相同者。語意同
    /// [`RelationalStore::find_document_ids_by_external_key`]。
    ///
    /// ⚠️ 比對的是**已正規化**的 URL。呼叫端要自己先正規化再查，
    /// 直接丟原始 `source_url` 進來只會比到剛好沒有追蹤參數的那些。
    async fn find_document_ids_by_canonical_url(
        &self,
        canonical_url: &str,
        before: DocumentId,
        limit: u32,
    ) -> Result<Vec<DocumentId>, StorageError>;
    /// Dedup Stage 3 候選：`documents.normalized_content_hash` 完全相同者。語意同
    /// [`RelationalStore::find_document_ids_by_external_key`]。
    async fn find_document_ids_by_content_hash(
        &self,
        content_hash: &str,
        before: DocumentId,
        limit: u32,
    ) -> Result<Vec<DocumentId>, StorageError>;
    /// Dedup Stage 4 候選：SimHash fingerprint 與 `fingerprint` 的 Hamming 距離
    /// `<= max_distance` 的 Document。
    ///
    /// **契約（兩個 backend 必須一致）**：只掃描「`id` 嚴格小於 `before`、最近
    /// `scan_limit` 筆有 fingerprint 的 Document」，在這個範圍內回傳全部命中者，
    /// 依 `id` 升序（最舊在前）。`before` 的單向約束理由同
    /// [`RelationalStore::find_document_ids_by_external_key`]。
    /// 這是刻意的有界查詢——SimHash 沒有可走索引的等值條件，不設上限就等於每來一份
    /// Document 就全表掃一次。代價是**比 `scan_limit` 更舊的近似文件會漏掉**，
    /// 已知限制寫在 `docs/developer/deduplicator.md`。
    ///
    /// PostgreSQL 在 DB 端用 `bit_count((simhash # $1)::bit(64))` 過濾；
    /// SQLite 沒有 popcount 也沒有整數 XOR 運算子，改成取回掃描範圍後在程式端算距離。
    /// 兩者對外行為相同。
    async fn find_simhash_candidates(
        &self,
        fingerprint: i64,
        max_distance: u32,
        before: DocumentId,
        scan_limit: u32,
    ) -> Result<Vec<SimhashCandidate>, StorageError>;

    async fn put_duplicate_group(&self, group: &DuplicateGroup) -> Result<(), StorageError>;
    async fn get_duplicate_group(
        &self,
        id: DuplicateGroupId,
    ) -> Result<Option<DuplicateGroup>, StorageError>;
    /// 查「這份 Document 屬於哪個 duplicate group」。member 最多屬於一個 group
    /// （由 `idx_duplicate_groups_member_object` 保證）。
    async fn get_duplicate_group_by_member(
        &self,
        member_object_id: ObjectId,
    ) -> Result<Option<DuplicateGroup>, StorageError>;
    /// 查「這份 canonical 底下有哪些 duplicate」，依 `first_seen` 升序。`limit` 夾在 1..=100。
    async fn list_duplicate_groups_by_canonical(
        &self,
        canonical_object_id: ObjectId,
        limit: u32,
    ) -> Result<Vec<DuplicateGroup>, StorageError>;

    async fn put_entity_extraction(
        &self,
        extraction: &EntityExtraction,
    ) -> Result<(), StorageError>;
    async fn get_entity_extraction(
        &self,
        id: EntityExtractionId,
    ) -> Result<Option<EntityExtraction>, StorageError>;
    /// 某一份 Document（或其他 object）身上的 extraction 列，依 `id` 遞增，
    /// `limit` 夾在 1..=100。entity-worker 的冪等檢查與 `osint-cli documents show` 都用它。
    async fn list_entity_extractions_by_object(
        &self,
        object_id: ObjectId,
        limit: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError>;
    /// 某一個 Entity 被哪些 object 抽出過，依 `id` 遞增，`limit` 夾在 1..=100。
    /// `osint-cli entities show` 用它回答「這個 CVE 在哪幾篇文章出現」。
    async fn list_entity_extractions_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError>;

    /// 這個 Entity 出現在哪些 Source 裡（透過 entity_extractions → provenance
    /// → raw_evidence.source_id 三跳關聯式查詢。Source 不在 Neo4j 圖投影裡，
    /// 這條路徑是唯一能回答「這個 entity 關聯哪些情報來源」的方法）。
    ///
    /// 依 `source_id` 去重（SQL `DISTINCT`，不在 Rust 層去重——一個
    /// organization 可能出現在幾百篇文章裡，去重要在 SQL 層做才不會被
    /// `limit` 不可預期地截斷）。`limit` 夾在 1..=100（比照
    /// [`RelationalStore::list_entity_extractions_by_entity`]）。
    ///
    /// 回傳 `Vec<SourceId>`，不是 `Vec<Source>`——呼叫端要看 Source 詳情
    /// 自己再呼叫既有的 [`RelationalStore::get_source`]。
    async fn list_sources_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<SourceId>, StorageError>;

    // =========================================================================
    // ===== V0.2 =====
    //
    // Entity Resolution（SPEC_V0.2 §3／§4／§5／§7）與 ADR-008 的 failed_events。
    // Schema 在 `migrations/*/0007_v0_2_resolution_and_failed_events.sql`。
    //
    // ⚠️ V0.2 Phase 0 只有這層介面與 schema，**沒有任何服務會呼叫它們**
    //    （resolver / graph-worker / DLQ 重放都還沒做）。五張表是空的是預期結果。
    // =========================================================================

    /// 依主鍵 upsert 一筆 alias。
    ///
    /// 沒有唯一鍵擋重複的 `(entity_id, alias)`：同一個別名由兩個來源、
    /// 兩種信心度分別觀察到是正常的，理由見 migration 0007 的註解。
    async fn put_entity_alias(&self, alias: &EntityAlias) -> Result<(), StorageError>;
    async fn get_entity_alias(
        &self,
        id: EntityAliasId,
    ) -> Result<Option<EntityAlias>, StorageError>;
    /// 這個 Entity 的別名列，依 `id` 升序，`limit` 夾在 1..=100。
    /// 語意同 [`RelationalStore::list_entity_extractions_by_entity`]。
    async fn list_entity_aliases_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityAlias>, StorageError>;
    /// 反向查詢：哪些 Entity 擁有這個 alias 文字（**精確比對**，不做大小寫／正規化折疊——
    /// 理由同 [`RelationalStore::find_entity_by_normalized_name`]：折疊放進 SQL 會走不到索引，
    /// 兩個 backend 的 collation 規則也不同）。用 `idx_entity_aliases_alias` 索引。
    /// 是 SPEC §6「alias」這條 resolution method 的資料來源。`limit` 夾在 1..=100。
    async fn find_entity_aliases_by_text(
        &self,
        alias: &str,
        limit: u32,
    ) -> Result<Vec<EntityAlias>, StorageError>;

    /// 依主鍵 upsert 一筆識別碼。
    ///
    /// ⚠️ `(namespace, normalized_value)` 是 UNIQUE。**兩個不同 Entity 宣稱同一個
    /// 識別碼時，第二次寫入會回 [`StorageError::Conflict`]，不是靜默覆蓋。**
    /// 那個衝突正是 SPEC §6「exact identifier」要偵測的訊號——呼叫端應該據此
    /// 建立 resolution candidate，把它當雜訊吞掉的話識別碼會少記一筆而且毫無跡象。
    async fn put_entity_identifier(
        &self,
        identifier: &EntityIdentifier,
    ) -> Result<(), StorageError>;
    async fn get_entity_identifier(
        &self,
        id: EntityIdentifierId,
    ) -> Result<Option<EntityIdentifier>, StorageError>;
    /// 這個 Entity 的識別碼列，依 `id` 升序，`limit` 夾在 1..=100。
    async fn list_entity_identifiers_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityIdentifier>, StorageError>;
    /// 反向查詢：`(namespace, normalized_value)` 這個識別碼目前屬於哪個 Entity。
    /// `entity_identifiers` 有這兩欄的 UNIQUE constraint（`idx_entity_identifiers_natural`），
    /// 所以最多一筆——回 `Option`，不是 `Vec`。是 SPEC §6「exact identifier」／
    /// 「domain」／「email」／「external ID」等方法反查既有 owner 的資料來源。
    async fn find_entity_identifier_owner(
        &self,
        namespace: &str,
        normalized_value: &str,
    ) -> Result<Option<EntityIdentifier>, StorageError>;
    /// 反向查詢：所有 namespace 底下 `normalized_value` 相同的識別碼。
    ///
    /// 與 [`RelationalStore::find_entity_identifier_owner`] 不同：那條是精確
    /// `(namespace, normalized_value)`，最多一筆。這條**不限 namespace**，
    /// 給 SPEC §6 `account_handle` 找「同一個 handle 出現在不同平台」
    /// （`github_handle` vs `twitter_handle`）。過濾同 namespace／同
    /// `entity_id` 是呼叫端的責任。`limit` 夾在 1..=100，依 `id` 升序。
    async fn find_entity_identifiers_by_normalized_value(
        &self,
        normalized_value: &str,
        limit: u32,
    ) -> Result<Vec<EntityIdentifier>, StorageError>;

    /// 依主鍵 upsert 一筆合併候選。
    ///
    /// ⚠️ 兩個前置條件由**資料庫**強制，兩者的錯誤型別不同：
    /// * `entity_a_id < entity_b_id`（CHECK constraint）→ 違反回
    ///   [`StorageError::ConstraintViolation`]。用
    ///   [`core_model::ResolutionCandidate::ordered_pair`] 排好再寫；候選對是無向的，
    ///   不排序就會讓同一對存成兩列。
    /// * `(entity_a_id, entity_b_id, method)` UNIQUE → 違反回
    ///   [`StorageError::Conflict`]。同一對用同一方法只有一筆；
    ///   **重跑 resolver 要沿用同一個 `id` 才是 upsert**，換 id 重寫會撞唯一鍵。
    ///
    /// **resolver 的生產寫入路徑不要用這支**，用
    /// [`RelationalStore::upsert_resolution_candidate`]（依自然鍵 upsert）。
    /// 這支保留給「呼叫端自己掌握 id」的情境（測試 fixture、搬資料）。
    async fn put_resolution_candidate(
        &self,
        candidate: &ResolutionCandidate,
    ) -> Result<(), StorageError>;
    /// 依自然鍵 `(entity_a_id, entity_b_id, method)` upsert 一筆候選，回傳**資料庫裡
    /// 實際存著的那一列**（ADR-018 M-a）。
    ///
    /// | 既有列 | 行為 |
    /// |---|---|
    /// | 沒有 | 以傳入值插入（`id`／`status`／`created_at` 都用傳入值） |
    /// | `status = pending` | **只更新 `score`、`evidence`**；`id`／`status`／`created_at`／`reviewed_at` 保留既有值 |
    /// | 已被處理（`confirmed`／`rejected`／`auto_confirmed`） | **完全不動**，回傳既有列 |
    ///
    /// 為什麼這樣設計：
    /// * `id` 保持第一次寫入的值——Review 畫面、稽核、`ai_runs.input_reference`
    ///   都可能持有這個 id，換 id 等於讓外部參照失效。
    /// * 已處理的不覆寫——重跑 resolver 不能把人審過的 `rejected` 打回 `pending`，
    ///   也不能偷偷改掉審核當下看到的分數與證據。
    /// * 表上**沒有 `updated_at` 欄位**（migration 0007），所以「最後一次刷新時間」
    ///   不記錄；要加需要 migration。
    ///
    /// 回傳列的 `id` 不等於傳入的 `id` 代表「既有列」（呼叫端每次都產生新的 v7 id）；
    /// 再看 `status` 分辨是刷新了 pending 還是已處理而沒動。
    ///
    /// `entity_a_id < entity_b_id` 仍由 CHECK 強制，反向傳入回
    /// [`StorageError::ConstraintViolation`]，不會自動排序——理由同
    /// [`RelationalStore::put_resolution_candidate`]：讓「呼叫端忘了排序」的 bug 浮出來。
    async fn upsert_resolution_candidate(
        &self,
        candidate: &ResolutionCandidate,
    ) -> Result<ResolutionCandidate, StorageError>;
    async fn get_resolution_candidate(
        &self,
        id: ResolutionCandidateId,
    ) -> Result<Option<ResolutionCandidate>, StorageError>;
    /// 依 `id` 遞減、cursor 分頁列出候選，可依 `status`、`method` 過濾
    /// （`None` = 不過濾；`method` 是精確比對）。全域待審佇列
    /// `GET /api/v1/resolution-candidates` 的資料來源。
    ///
    /// 過濾**在 SQL 裡做**，理由同 [`RelationalStore::list_jobs_by_status`]：
    /// Resolution Review 問的是「還有幾筆 pending」，取回最新一頁再在程式端 filter
    /// 會讓「沒有待審候選」與「最新 100 筆剛好都審完了」變成同一個答案。
    async fn list_resolution_candidates(
        &self,
        status: Option<ResolutionStatus>,
        method: Option<&str>,
        after: Option<ResolutionCandidateId>,
        limit: u32,
    ) -> Result<Vec<ResolutionCandidate>, StorageError>;
    /// 這個 Entity 參與過的 resolution candidate，`entity_a_id` **或** `entity_b_id`
    /// 命中都算，可依 `status` 過濾（`None` = 不過濾），依 `id` 遞減、cursor 分頁。
    ///
    /// 兩端合成一個方法的理由同 [`RelationalStore::list_relationships_by_object`]：
    /// Console 的 Entity 頁要問「這個 Entity 跟誰可能是同一個」，拆成兩個方法
    /// 只會讓每個呼叫端各查一次再自己合併。過濾放在 SQL 裡，理由同
    /// [`RelationalStore::list_resolution_candidates`]。
    async fn list_resolution_candidates_by_entity(
        &self,
        entity_id: EntityId,
        status: Option<ResolutionStatus>,
        after: Option<ResolutionCandidateId>,
        limit: u32,
    ) -> Result<Vec<ResolutionCandidate>, StorageError>;

    /// 更新一筆 resolution candidate 的審核狀態與 `reviewed_at`。
    ///
    /// 這個方法同時服務兩種呼叫端：ADR-012 的自動核准（`Pending` → `AutoConfirmed`）、
    /// 以及未來人工 Review API（`Pending` → `Confirmed`/`Rejected`，目前還沒有這支
    /// API，但方法先做成通用的）。
    ///
    /// 回傳 `true` 代表真的更新到一列；`false` 代表 `id` 不存在——比照
    /// [`RelationalStore::mark_replayed`] 的慣例回布林值而不是 `NotFound` 錯誤，
    /// 因為呼叫端（自動核准流程）在呼叫這個方法之前一定已經讀過這筆候選，
    /// `false` 只會發生在真正異常的競爭情況，讓呼叫端自己決定要不要當錯誤處理。
    async fn update_resolution_candidate_status(
        &self,
        id: ResolutionCandidateId,
        status: ResolutionStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Compare-and-set 版的狀態更新：只有目前 `status == expected` 才改。
    ///
    /// 人工 approve／reject 用這支（ADR-018 M-a）：兩個審核者同時按下去，
    /// 只有一個會拿到 `true`，另一個拿到 `false` 後回 409，不會互相覆寫。
    /// `false` 同時涵蓋「id 不存在」與「狀態已經不是 expected」，呼叫端要再讀一次分辨。
    async fn update_resolution_candidate_status_if(
        &self,
        id: ResolutionCandidateId,
        expected: ResolutionStatus,
        status: ResolutionStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// 把一對 Entity 之間**所有 `pending`** 的候選（不論 method）改成 `status`，
    /// 回傳改到的列數。`a`／`b` 順序不拘，adapter 自己排序。
    ///
    /// merge 成功時在同一筆交易裡呼叫（ADR-018 M-a）：人工 merge → `confirmed`、
    /// 自動核准 → `auto_confirmed`。已處理的列不動。
    async fn update_pending_resolution_candidates_for_pair(
        &self,
        a: EntityId,
        b: EntityId,
        status: ResolutionStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<u64, StorageError>;

    /// 依主鍵 upsert 一筆 merge 紀錄。
    ///
    /// `repointed_references` 空陣列代表「當時沒有任何列需要 repoint」。
    /// **不要用空陣列表示「沒記錄」**——那是資料遺失，會讓 undo 悄悄少還原一批參照。
    async fn put_merge_history(&self, history: &MergeHistory) -> Result<(), StorageError>;
    async fn get_merge_history(
        &self,
        id: MergeHistoryId,
    ) -> Result<Option<MergeHistory>, StorageError>;
    /// 這個 Entity 參與過的 merge，`survivor_id` **或** `merged_id` 命中都算，
    /// 依 `id` 遞減，`limit` 夾在 1..=100。
    ///
    /// 兩端合成一個方法的理由同 [`RelationalStore::list_relationships_by_object`]：
    /// Console 的 Entity Merge History 要問「這個 canonical 吃掉了誰」，
    /// API 收到舊 entity id 時要問「這個 id 被併去哪了」，拆成兩個方法只會讓
    /// 每個呼叫端各查一次再自己合併。
    ///
    /// 已撤銷的 merge（`undone_at` 非 NULL）**照樣回傳**。它是歷史的一部分，
    /// 過濾掉等於違反 Acceptance C；要不要顯示由呼叫端決定。
    async fn list_merge_history_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<MergeHistory>, StorageError>;

    /// 記錄一則永久失敗的事件（ADR-008）。回傳**資料庫裡實際存著的那一列**。
    ///
    /// 自然鍵是 `(topic, partition, offset)`，不是 `id`。同一則事件再次失敗時：
    ///
    /// | 欄位 | 行為 |
    /// |---|---|
    /// | `attempt_count` | **由資料庫 +1**，傳入值被忽略 |
    /// | `last_seen`／`failure_reason`／`consumer_group`／`envelope` | 以傳入值覆寫 |
    /// | `replayed_at` | 以傳入值覆寫。**傳 `None` 會清掉先前的重放時間**——
    ///   一則重放後又失敗的事件是「還沒修好」，不是「已重放」 |
    /// | `id`／`first_seen` | 保留**既有列**的值，傳入值被忽略 |
    ///
    /// 所以回傳的 `id` 可能不是你傳進去的那個。回傳整列而不是 `()` 就是為了這件事：
    /// 呼叫端要記 log 或之後重放時，拿著自己產生的 id 會查不到任何東西。
    async fn put_failed_event(&self, event: &FailedEvent) -> Result<FailedEvent, StorageError>;
    async fn get_failed_event(
        &self,
        id: FailedEventId,
    ) -> Result<Option<FailedEvent>, StorageError>;
    /// 依 UUID v7 由新到舊列出。cursor 語意同 [`RelationalStore::list_jobs`]。
    ///
    /// **含已重放的列。** `replayed_at` 非 NULL 的那些是「這則事件修好了」的紀錄，
    /// 刪掉或藏起來就沒有人能回答「上次那批到底補回去了沒」。
    async fn list_failed_events(
        &self,
        after: Option<FailedEventId>,
        limit: u32,
    ) -> Result<Vec<FailedEvent>, StorageError>;
    /// 依 topic 與是否已重放過濾的 failed_events 查詢。`topic: None` 代表不限
    /// topic；`unreplayed_only: true` 只回 `replayed_at IS NULL` 的列（走既有
    /// migration 建好的 partial index `idx_failed_events_unreplayed`）。
    /// cursor/limit 語意同 [`RelationalStore::list_failed_events`]（UUID v7 由新到舊）。
    async fn list_failed_events_filtered(
        &self,
        topic: Option<&str>,
        unreplayed_only: bool,
        after: Option<FailedEventId>,
        limit: u32,
    ) -> Result<Vec<FailedEvent>, StorageError>;
    /// 標記一則 failed event 已重放成功。回傳是否真的更新到列。
    ///
    /// `replayed_at` 由呼叫端傳入而不是 adapter 自己取 `Utc::now()`：
    /// 重放時間應該是「重放動作發生的時間」，由發起端決定，
    /// adapter 內部取當下時間會讓測試無法斷言，也讓批次重放的時間戳散開。
    ///
    /// 已經標記過的列**照樣覆寫**成新時間並回 `true`——重放兩次是操作事實，
    /// 不是錯誤。要避免重複重放是呼叫端的冪等責任。
    async fn mark_replayed(
        &self,
        id: FailedEventId,
        replayed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    // =========================================================================
    // ===== V0.2 Phase 3 Step 1：Embedding metadata =====
    //
    // Schema 在 `migrations/*/0010_v0_2_embeddings.sql`。**不含向量本體**。
    // =========================================================================

    /// 寫入一筆 Embedding metadata。**不是 upsert**。
    ///
    /// 撞到 `idx_embeddings_target_model_hash`（同一目標、同一模型、同一內容雜湊）
    /// 或主鍵時回 [`StorageError::Conflict`]。同一個 key 出現第二次代表呼叫端
    /// 邏輯有問題——應該先 [`RelationalStore::find_embedding`] 確認不存在才 `put`。
    async fn put_embedding(&self, embedding: &Embedding) -> Result<(), StorageError>;
    /// 查「這個目標、這個模型、這個內容雜湊」算過了沒——re-generate 判斷的
    /// 唯一入口，Step 3 的 embedding-worker 靠這個決定要不要重算。
    async fn find_embedding(
        &self,
        target_id: ObjectId,
        target_type: EmbeddingTarget,
        model: &str,
        content_hash: &str,
    ) -> Result<Option<Embedding>, StorageError>;
    /// 查一個目標的所有 embedding（不同模型／語言可能各留一筆）。
    /// `limit` 夾在 1..=100，依 `id` 升序。
    async fn list_embeddings_by_target(
        &self,
        target_id: ObjectId,
        target_type: EmbeddingTarget,
        limit: u32,
    ) -> Result<Vec<Embedding>, StorageError>;

    // =========================================================================
    // ===== V0.3 Phase 0：Discovery Foundation
    // ===== （Seed／Candidate／CandidateEvidence／AiRun）=====
    //
    // Schema 在 `migrations/*/0014_v0_3_discovery.sql`。core_model 型別定義見
    // `core-model/src/{seed,candidate,candidate_evidence,ai_run}.rs`。
    //
    // 沒有機械式套用 ResolutionCandidate 的五方法模板：CandidateEvidence 沒有
    // status 欄位（不需要 update_status），也沒有跨 candidate 瀏覽的產品需求
    // （只留 by_candidate 一種查法，仿 list_merge_history_by_entity：不接
    // cursor，只夾 limit）。AiRun 是一次呼叫結束後寫一次的終態紀錄，SPEC §4
    // 沒有狀態轉換也沒有可掛查詢的 FK（只留 put/get/list）。
    // =========================================================================

    /// 依主鍵 upsert 一筆 Seed（SPEC_V0.3 §2）。
    async fn put_seed(&self, seed: &Seed) -> Result<(), StorageError>;
    async fn get_seed(&self, id: SeedId) -> Result<Option<Seed>, StorageError>;
    /// 依 `id` 遞減、cursor 分頁列出 Seed，可依 `status` 過濾（`None` = 不過濾）。
    /// `status` 是自由字串（`Seed::status` 沒有封閉列舉），過濾**在 SQL 裡做**，
    /// 理由同 [`RelationalStore::list_resolution_candidates`]。
    async fn list_seeds(
        &self,
        status: Option<&str>,
        after: Option<SeedId>,
        limit: u32,
    ) -> Result<Vec<Seed>, StorageError>;
    /// 這個 Collection 底下的 Seed，可依 `status` 過濾，依 `id` 遞減、cursor 分頁。
    async fn list_seeds_by_collection(
        &self,
        collection_id: CollectionId,
        status: Option<&str>,
        after: Option<SeedId>,
        limit: u32,
    ) -> Result<Vec<Seed>, StorageError>;
    /// 更新一筆 Seed 的 `status`（自由字串）。回傳 `true` 代表真的改到一列，
    /// `false` 代表 `id` 不存在——比照 [`RelationalStore::update_resolution_candidate_status`]
    /// 的慣例。
    async fn update_seed_status(&self, id: SeedId, status: &str) -> Result<bool, StorageError>;

    /// 依主鍵 upsert 一筆 Candidate（SPEC_V0.3 §6）。
    async fn put_candidate(&self, candidate: &Candidate) -> Result<(), StorageError>;
    async fn get_candidate(&self, id: CandidateId) -> Result<Option<Candidate>, StorageError>;
    /// 依 `id` 遞減、cursor 分頁列出 Candidate，可依 `status` 過濾。
    async fn list_candidates(
        &self,
        status: Option<CandidateStatus>,
        after: Option<CandidateId>,
        limit: u32,
    ) -> Result<Vec<Candidate>, StorageError>;
    /// 這個 Collection 底下的 Candidate（`GET /collections/{id}/discovery`
    /// 之後會用到），可依 `status` 過濾，依 `id` 遞減、cursor 分頁。
    async fn list_candidates_by_collection(
        &self,
        collection_id: CollectionId,
        status: Option<CandidateStatus>,
        after: Option<CandidateId>,
        limit: u32,
    ) -> Result<Vec<Candidate>, StorageError>;
    /// 更新一筆 Candidate 的審核狀態與 `reviewed_at`
    /// （`POST /candidates/{id}/approve|reject` 之後會用到）。
    ///
    /// 回傳 `true` 代表真的改到一列。`false` 代表 `id` 不存在，**或** 目前
    /// 狀態已經是目標值（`UPDATE … WHERE status IS DISTINCT FROM $2`，
    /// `reviewed_at` 也不動）。呼叫端用這個回傳值決定要不要寫 outbox，
    /// 兩個連線同時核准才不會發兩次。
    async fn update_candidate_status(
        &self,
        id: CandidateId,
        status: CandidateStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Discovery 寫入候選的唯一正確入口：依**自然鍵**查重，同一個發現不會變成兩筆候選。
    ///
    /// 自然鍵 = `(collection_id, candidate_type, normalized_value)`，由 migration
    /// `0018_v0_3_candidate_natural_key.sql` 的 partial unique index 保證
    /// （只對 `collection_id IS NOT NULL` 的列；沒有集合的候選不查重，見下方）。
    ///
    /// 行為（**整段在同一個交易裡**）：
    ///
    /// - 自然鍵不存在 → 寫入 `candidate`（用它自己的 `id`），再寫 `evidence`。
    /// - 自然鍵已存在 → **不動既有候選的任何欄位**（status／score／depth／created_at
    ///   都保留），把 `evidence.candidate_id` 改指向既有候選後附加上去。
    ///   既有候選是 `rejected` 時也一樣：**不復活、不新增**，只附加證據——
    ///   人工已經判斷過的結論不該被機器重跑推翻，但「它又被發現了」這個事實仍值得留下。
    /// - 同一候選上已經有一模一樣的證據（`object_id`／`entity_id`／`relationship_id`／
    ///   `raw_evidence_id`／`reason` 全同）→ 不再附加。重跑同一個實體因此完全冪等，
    ///   不會每跑一次就多一列證據。
    /// - `candidate.collection_id` 是 `None` → 不查重，等同 `put_candidate` +
    ///   `put_candidate_evidence`（仍在同一交易）。Discovery worker 一定帶集合，
    ///   沒有集合的候選只出現在測試或手動 fixture。
    ///
    /// 傳進來的 `evidence.candidate_id` 會被忽略，以實際落地的候選 id 為準。
    async fn record_candidate_discovery(
        &self,
        candidate: &Candidate,
        evidence: &CandidateEvidence,
    ) -> Result<CandidateDiscoveryOutcome, StorageError>;

    /// 依主鍵 upsert 一筆 Candidate Evidence（SPEC_V0.3 §7）。
    async fn put_candidate_evidence(
        &self,
        evidence: &CandidateEvidence,
    ) -> Result<(), StorageError>;
    async fn get_candidate_evidence(
        &self,
        id: CandidateEvidenceId,
    ) -> Result<Option<CandidateEvidence>, StorageError>;
    /// 這個 Candidate 的全部證據，回答「Why was this discovered?」
    /// （Acceptance C）。不接 cursor，依 `id` 遞減，`limit` 夾在 1..=100——
    /// 仿 [`RelationalStore::list_merge_history_by_entity`]。
    async fn list_candidate_evidence_by_candidate(
        &self,
        candidate_id: CandidateId,
        limit: u32,
    ) -> Result<Vec<CandidateEvidence>, StorageError>;

    /// 依主鍵 upsert 一筆 AI Run（SPEC_V0.3 §4）。AI output 是 derived data
    /// （CLAUDE.md §5）——這張表只記錄，不覆寫 source/raw。
    async fn put_ai_run(&self, run: &AiRun) -> Result<(), StorageError>;
    async fn get_ai_run(&self, id: AiRunId) -> Result<Option<AiRun>, StorageError>;
    /// 依 `id` 遞減、cursor 分頁列出 AI Run，可依 `task_type` 過濾
    /// （對到 `idx_ai_runs_task_type`）。
    async fn list_ai_runs(
        &self,
        task_type: Option<&str>,
        after: Option<AiRunId>,
        limit: u32,
    ) -> Result<Vec<AiRun>, StorageError>;

    // =========================================================================
    // ===== V0.3 Phase 2：Discovery Budget（SPEC_V0.3 §10／§11）=====
    //
    // Schema 在 migrations/*/0015_v0_3_budget.sql。`collection_budgets` 是
    // 設定（1:1 對 collection，PK 就是 collection_id，不是可列表資源，
    // 沒有 list 方法）；`discovery_daily_usage` 是計數器，只透過
    // try_consume_* 原子操作寫入，沒有直接的 put——呼叫端不該自己決定
    // 用量是多少，只能「嘗試消耗」。
    // =========================================================================

    /// 依主鍵（`collection_id`）upsert 一筆配額設定。
    async fn put_collection_budget(&self, budget: &CollectionBudget) -> Result<(), StorageError>;
    /// 沒有設定過的 collection 回 `None`——呼叫端用
    /// [`core_model::CollectionBudget::conservative_default`] 退回，不是把
    /// `None` 當成「無限制」。
    async fn get_collection_budget(
        &self,
        collection_id: CollectionId,
    ) -> Result<Option<CollectionBudget>, StorageError>;

    /// 原子性地嘗試消耗 `by` 筆這個 collection 在 `date` 這天的 request 配額：
    /// 加上 `by` 之後仍 `<= budget` 才會真的累加，回傳允許/拒絕與累加後的值。
    /// **這是唯一寫入 `discovery_daily_usage.requests_used` 的入口**——呼叫端
    /// 不該自己讀出目前用量再自己加總後 `put`，那樣兩個並行呼叫會互相蓋掉
    /// 對方的增量（lost update）。`budget` 由呼叫端傳入（通常是
    /// `CollectionBudget::daily_request_budget`），這個方法本身不去查配額
    /// 設定，讓呼叫端一次決定「用哪組配額判斷」。
    async fn try_consume_daily_request_budget(
        &self,
        collection_id: CollectionId,
        date: NaiveDate,
        by: i64,
        budget: i64,
    ) -> Result<BudgetConsumption, StorageError>;
    /// 同 [`RelationalStore::try_consume_daily_request_budget`]，對象是
    /// `ai_calls_used`。
    async fn try_consume_daily_ai_budget(
        &self,
        collection_id: CollectionId,
        date: NaiveDate,
        by: i64,
        budget: i64,
    ) -> Result<BudgetConsumption, StorageError>;
    /// 讀某天的用量（不消耗、不新增列）。沒有用過的一天回全零，不是
    /// `NotFound`——「今天還沒用過」是正常狀態，不是錯誤。
    async fn get_daily_usage(
        &self,
        collection_id: CollectionId,
        date: NaiveDate,
    ) -> Result<DailyUsage, StorageError>;
    /// 列出某天**有用量**的 collection（`requests_used > 0 OR ai_calls_used > 0`）。
    /// 給 `GET /ops/discovery` 用，避免對每個 collection 做 N+1。
    /// `limit` 由 adapter 夾在 1..=100。
    /// 排序：`ai_calls_used DESC, requests_used DESC, collection_id`。
    async fn list_daily_usage(
        &self,
        date: NaiveDate,
        limit: u32,
    ) -> Result<Vec<CollectionDailyUsage>, StorageError>;
}

/// [`RelationalStore::record_candidate_discovery`] 的結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CandidateDiscoveryOutcome {
    /// 實際落地（或既有）的候選 id。
    pub candidate_id: CandidateId,
    /// `true`：這次新建了候選；`false`：沿用自然鍵相同的既有候選。
    pub created: bool,
    /// `true`：這次有附加證據；`false`：同一份證據早已存在，沒有再寫。
    pub evidence_added: bool,
}

/// [`RelationalStore::try_consume_daily_request_budget`]／
/// [`RelationalStore::try_consume_daily_ai_budget`] 的結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetConsumption {
    /// `true`：這次消耗成功，`used_after` 已經包含這次的量。
    /// `false`：加上這次的量會超過配額，沒有真的累加，`used_after` 是拒絕
    /// 當下的既有用量（給呼叫端組訊息用，例如「今天已經用了 480/500」）。
    pub allowed: bool,
    pub used_after: i64,
}

/// [`RelationalStore::get_daily_usage`] 的結果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DailyUsage {
    pub requests_used: i64,
    pub ai_calls_used: i64,
}

/// [`RelationalStore::list_daily_usage`] 的一列。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollectionDailyUsage {
    pub collection_id: CollectionId,
    pub date: NaiveDate,
    pub requests_used: i64,
    pub ai_calls_used: i64,
}

/// Dedup Stage 4 的候選列。
///
/// 刻意**不回傳整份 `Document`**：候選查詢一次可能掃幾百筆，把 `body` 一起拉回來
/// 是白花的 I/O。呼叫端挑中 canonical 之後再 `get_document` 一次就好。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimhashCandidate {
    pub id: DocumentId,
    pub simhash: i64,
}

/// 生產環境 Core canonical store。V0.1 由 PostgreSQL adapter 實作。
///
/// 語意上比 `RelationalStore` 多了「這是 Core 真實來源」的契約；CRUD 沿用關聯式介面。
#[async_trait]
pub trait CanonicalStore: RelationalStore {
    /// 例如 `"postgres"`。
    fn canonical_backend_id(&self) -> &'static str;
}

/// 嵌入式／本機關聯式 store。V0.1 由 SQLite adapter 實作。
///
/// 不是高併發 Core canonical。
#[async_trait]
pub trait EmbeddedStore: RelationalStore {
    fn database_path(&self) -> &Path;
}

/// 能開啟跨表交易的 relational store（`STORAGE_ARCHITECTURE.md` §11）。
///
/// 需要「多張表要嘛全成功要嘛全失敗」的操作（V0.2 Entity Merge：
/// `entities` + `entity_aliases` + `entity_identifiers` + `relationships` + `merge_history`）
/// 一律走這裡，不要用「先寫 A 再寫 B，中間 crash 就算了」那種寫法。
///
/// # 為什麼回 `Box<dyn Transaction>` 而不是 `type Tx`
///
/// 關聯型別會讓 trait 失去 object safety：服務端只能寫
/// `Arc<dyn TransactionalStore<Tx = PostgresTransaction>>`——一寫下去就綁死後端，
/// 等於把 §9「不要讓 domain 認得具體 adapter」那條規則從介面層繞過去了。
/// 動態分派的成本是每次 `begin()` 一次配置，跟一次 `BEGIN` 的 round-trip 相比可以忽略。
#[async_trait]
pub trait TransactionalStore: RelationalStore {
    /// 開一個交易。回傳值被 drop 而沒有 commit 時**必須 rollback**
    /// （PostgreSQL／SQLite adapter 都由 sqlx 的 `Transaction::drop` 保證，
    /// conformance 的 `assert_transactional_contract` 會驗）。
    async fn begin(&self) -> Result<Box<dyn Transaction>, StorageError>;
}

/// 進行中的交易。
///
/// # 為什麼是 `store()` 而不是 `Transaction: RelationalStore`
///
/// 讓 `Transaction` 繼承 `RelationalStore` 對呼叫端比較順手（`tx.put_entity(..)`），
/// 但那會強迫每個 adapter **再寫一份 80 個方法的實作**——兩份 SQL 遲早分岔，
/// 而且分岔的那一份只在交易路徑上跑，最難被測到。
///
/// 現在的做法是交易 handle 內部持有**同一個** store 型別（只是把執行對象從連線池
/// 換成這條交易的連線），所以交易內外用的是同一份 SQL，結構上不可能分岔。
/// 代價是呼叫端要多寫一個 `.store()`：
///
/// ```ignore
/// let tx = store.begin().await?;
/// let db = tx.store();
/// db.put_entity(&survivor).await?;
/// db.put_merge_history(&history).await?;
/// tx.commit().await?;
/// ```
#[async_trait]
pub trait Transaction: Send {
    /// 交易內的關聯式操作。這個 handle 上的每次寫入都在同一條交易連線上，
    /// **commit 之前交易外看不到**。
    fn store(&self) -> &dyn RelationalStore;

    /// 交易內的 outbox 寫入。與 [`Self::store`] 是**同一條連線**，所以
    /// `put_seed` 與 `enqueue_outbox` 要嘛一起成功、要嘛一起回滾。
    fn outbox(&self) -> &dyn EventOutboxStore;

    /// 交易內的段落↔實體對應與共現寫入（ADR-016 D9 M4-2）。與 [`Self::store`]、
    /// [`Self::outbox`] 是**同一條連線**：`replace_document_mapping` 與
    /// `cooccurrence.changed` 的 `enqueue_outbox` 要嘛一起成功、要嘛一起回滾。
    ///
    /// 走這個 handle 時 adapter **不可再自開交易**（SQLite 不再 `BEGIN IMMEDIATE`、
    /// PostgreSQL 不再 `pool.begin()`），寫入直接落在這條交易上。
    fn chunk_entities(&self) -> &dyn ChunkEntityStore;

    /// 提交。`self: Box<Self>` 是為了保留 object safety
    /// （by-value `self` 的方法不能出現在 trait object 上）。
    async fn commit(self: Box<Self>) -> Result<(), StorageError>;

    /// 明確回滾。**不呼叫也會回滾**（drop 時），這個方法是為了讓錯誤路徑
    /// 看得出意圖，以及讓回滾本身的失敗可以被回報。
    async fn rollback(self: Box<Self>) -> Result<(), StorageError>;
}

/// 能開交易且能寫 transactional outbox 的關聯式 store。
///
/// 生產路徑是 `PostgresCanonicalStore`；測試可用 `SqliteEmbeddedStore`。
/// 獨立 supertrait 組合，而不是把 outbox 方法塞進 [`RelationalStore`]。
pub trait CanonicalWriteStore: TransactionalStore + EventOutboxStore {}

impl<T> CanonicalWriteStore for T where T: TransactionalStore + EventOutboxStore {}

/// 要寫進 SearchStore 的一筆文件。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchDocument {
    pub index: String,
    pub id: String,
    pub body: Value,
}

/// k-NN 向量查詢請求。
///
/// 呼叫端依語言／模型自己選 [`Self::field`]（`embedding_en`／`embedding_multi`）。
/// trait 不做語言判斷——那是 [`EmbeddingProvider`] 的責任。兩個模型維度都是 384，
/// 但向量空間不相通，查錯欄位會得到無意義鄰居而且**不會報錯**。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearch {
    pub index: String,
    /// 要查哪個向量欄位。
    pub field: String,
    pub vector: Vec<f32>,
    /// 要回幾個最近鄰居。
    pub k: u32,
    /// 與 knn 一起送的結構化過濾條件。adapter 必須真的排除不符合的文件，
    /// 不能先取 k 再事後過濾——最近鄰全不符合時結果會變空。
    pub filters: Vec<SearchFilter>,
    /// 只回這些 `_source` 欄位。`None` 回整份 `_source`（含向量）。
    ///
    /// deduplicator Stage 5 要用 `_source` 裡的向量重算 cosine，所以預設不能改成精簡。
    /// 段落檢索一次取 200 段，整份回傳會多搬 200 個 384 維向量，所以明確指定欄位。
    #[serde(default)]
    pub source_includes: Option<Vec<String>>,
}

/// 簡易全文查詢。語法細節留給 adapter，只給 conformance 與臨時查詢用。
///
/// ⚠️ **不要拿這個型別接使用者輸入**。`query_string` 會被 adapter 原樣交給後端的
/// 查詢語言（OpenSearch 是 `query_string`），使用者可以用 `欄位名:值`、`*`、`~`
/// 存取任意欄位或做 wildcard DoS。面向使用者的搜尋一律走 [`StructuredSearch`]——
/// 那條路徑沒有任何字串會進到查詢語言裡。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchQuery {
    pub index: String,
    pub query_string: String,
    pub from: u32,
    pub size: u32,
}

impl SearchQuery {
    #[must_use]
    pub fn new(index: impl Into<String>, query_string: impl Into<String>) -> Self {
        Self {
            index: index.into(),
            query_string: query_string.into(),
            from: 0,
            size: 10,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchHit {
    pub id: String,
    pub score: Option<f64>,
    pub source: Value,
    /// 後端回傳的排序鍵。cursor pagination（OpenSearch 的 `search_after`）要原樣送回去。
    ///
    /// **不能用 hit 的順序或 `from` 偏移量代替。** `from/size` 深分頁在每個 shard 上都要
    /// 取回 `from + size` 筆再丟掉前面的，翻到第 1000 頁時等於每個 shard 排序 20000 筆；
    /// `search_after` 是「從這個排序鍵之後繼續」，成本與頁碼無關。
    #[serde(default)]
    pub sort: Vec<Value>,
    /// 命中片段（欄位名 → 片段列）。查詢沒要求 highlight 時是空的。
    #[serde(default)]
    pub highlights: std::collections::BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchHits {
    pub total: u64,
    pub hits: Vec<SearchHit>,
}

/// Bulk 寫入中單筆失敗的細節。
///
/// **存在的理由是「不要靜默丟資料」。** 只回一個 `errors: 3` 沒辦法重試，也沒辦法判斷
/// 是暫時性（429 佇列滿）還是永久性（mapping 衝突）——呼叫端只能整批重送或整批放棄。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BulkFailure {
    /// 失敗那筆的 document id。
    pub id: String,
    /// 後端回的 HTTP 狀態碼（OpenSearch bulk 每筆 item 都有）。
    pub status: u16,
    /// 後端回的原因字串（已經過 [`StorageError::sanitize`]）。
    pub reason: String,
}

impl BulkFailure {
    /// 這筆失敗值不值得重試。
    ///
    /// 429（佇列滿）／503（暫時不可用）／502／504 是暫時性的，退避後重送有意義。
    /// 400（mapping 衝突、欄位型別不符）重送一百次還是同樣的結果——那要進 DLQ 讓人看，
    /// 不是在迴圈裡一直重試。
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self.status, 429 | 502 | 503 | 504)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BulkIndexResult {
    pub indexed: u32,
    pub errors: u32,
    /// 每一筆失敗的細節。長度應等於 `errors`。
    #[serde(default)]
    pub failures: Vec<BulkFailure>,
}

impl BulkIndexResult {
    #[must_use]
    pub fn empty() -> Self {
        Self {
            indexed: 0,
            errors: 0,
            failures: Vec::new(),
        }
    }
}

/// 全文條件的後端中立語法樹。
///
/// # 為什麼是 AST 而不是字串
///
/// 使用者輸入的字串**永遠不會**被交給後端的查詢語言。呼叫端先把它 parse 成這棵樹，
/// adapter 再把樹翻成後端查詢。這讓 injection 在結構上不可能發生：
/// `title:*` 只會變成一個 [`QueryExpr::Term`]，被當作要比對的文字，
/// 而不是「欄位 title 的萬用字元查詢」。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "value")]
pub enum QueryExpr {
    /// 單一詞彙。由 analyzer 斷詞後比對。
    Term(String),
    /// 片語。詞序必須相符。
    Phrase(String),
    /// 全部都要命中。
    And(Vec<QueryExpr>),
    /// 至少命中一個。
    Or(Vec<QueryExpr>),
    /// 不可命中。
    Not(Box<QueryExpr>),
}

/// 要查的全文欄位與權重。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchField {
    pub name: String,
    pub boost: f32,
}

impl SearchField {
    #[must_use]
    pub fn new(name: impl Into<String>, boost: f32) -> Self {
        Self {
            name: name.into(),
            boost,
        }
    }
}

/// 結構化過濾條件。不計分，只縮小候選集合。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchFilter {
    /// `field` 精確等於 `value`（keyword 欄位）。
    Term { field: String, value: String },
    /// `field` 落在 `[from, to]`（含端點）。兩端都可省略。
    DateRange {
        field: String,
        from: Option<chrono::DateTime<chrono::Utc>>,
        to: Option<chrono::DateTime<chrono::Utc>>,
    },
    /// 巢狀物件過濾：`path` 底下**同一個元素**要同時滿足 `terms` 的全部條件。
    ///
    /// 「同一個元素」是重點。entities 若用扁平的 keyword 陣列存，
    /// 查「type=vulnerability 且 name=example.com」會命中「有漏洞、也有網域」的文件——
    /// 兩個條件落在不同元素上。nested 才能保證是同一個 entity。
    Nested {
        path: String,
        terms: Vec<(String, String)>,
    },
    /// `field` 必須不存在（或為 null）。搜尋結果排除 duplicate 用。
    Missing { field: String },
    /// `field` 等於 `values` 其中之一（keyword 欄位）。段落檢索依 document id 回查文件用。
    ///
    /// `values` 空的代表「沒有任何值符合」，adapter 必須回 0 筆，不能當成「不過濾」。
    Terms { field: String, values: Vec<String> },
}

/// 排序欄位。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortField {
    pub field: String,
    pub ascending: bool,
}

/// 後端中立的結構化搜尋請求。面向使用者的搜尋一律走這條路徑。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StructuredSearch {
    pub index: String,
    /// 全文條件。`None` 代表只靠 `filters`（例如「列出這個 source 的全部文件」）。
    pub expression: Option<QueryExpr>,
    /// 全文條件要查哪些欄位。`expression` 是 `None` 時忽略。
    pub fields: Vec<SearchField>,
    pub filters: Vec<SearchFilter>,
    /// 要回幾筆。呼叫端負責夾上限，adapter 會再夾一次。
    pub size: u32,
    /// 上一頁最後一筆的 [`SearchHit::sort`]。`None` 代表第一頁。
    pub search_after: Option<Vec<Value>>,
    /// 排序鍵。**必須以一個唯一欄位收尾**（例如 document id），
    /// 否則排序值相同的文件在翻頁時會漏掉或重複。
    pub sort: Vec<SortField>,
    /// 要產生命中片段的欄位。空的代表不做 highlight。
    pub highlight_fields: Vec<String>,
    /// 只給 highlight 用的查詢樹。`None` 時 highlight 沿用 [`Self::expression`]。
    ///
    /// 關鍵字搜尋的轉簡樹在 [`Self::normalized`]（打 `*_s`），但片段要框的是文件上的
    /// 原文，而且要兩種字形都框。這個樹通常是「原文查詢 OR 轉簡查詢」。`#[serde(default)]` 讓舊的
    /// 序列化請求（沒有這個欄位）仍是 `None`，而不是反序列化失敗。
    #[serde(default)]
    pub highlight_expression: Option<QueryExpr>,
    /// 字形正規化後的查詢（關鍵字搜尋的簡繁互通，ADR-017）。`None` 時只用 [`Self::expression`]。
    ///
    /// 有值時 adapter **逐葉子配對**：每個 Term／Phrase 變成「原文打 [`Self::fields`]」與
    /// 「正規化文字打 [`NormalizedSearch::fields`]」取高分（OpenSearch 是 `dis_max`）。
    /// 不能把正規化文字拿去打原文欄位：standard analyzer 一字一 token，繁體文件的「罰」
    /// 用「罚」查不到，整個 And 就落空（2026-11-16 v0 評估 3 題因此 0 筆）。
    #[serde(default)]
    pub normalized: Option<NormalizedSearch>,
}

/// [`StructuredSearch::normalized`] 的內容。
///
/// `expression` 必須與 [`StructuredSearch::expression`] **形狀相同**（只有葉子文字不同）；
/// 不同時 adapter 回 [`StorageError::Configuration`]，不會默默只用其中一棵。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NormalizedSearch {
    pub expression: QueryExpr,
    /// 存正規化副本的欄位（例如 `title_s`）。
    pub fields: Vec<SearchField>,
    /// 其他詞彙變體樹（兩岸用詞展開）。每棵都必須與 `expression` **形狀相同**、打同一組
    /// [`Self::fields`]；adapter 把同位置的葉子加進同一個「取高分」（OpenSearch `dis_max`），
    /// 所以是 OR 不是加總。文字與主變體相同的葉子由 adapter 略過。空 = 不展開（舊行為）。
    /// `#[serde(default)]`：舊的序列化請求沒有這個欄位。
    #[serde(default)]
    pub variants: Vec<QueryExpr>,
}

/// 搜尋投影的**寫入與查詢**。
///
/// 進度／lag／重建狀態不在這裡，在 [`ProjectionStore`]（V0.2 Phase 0f）。
/// 兩個 trait 由同一個 adapter 實作，但刻意分開：只讀搜尋的呼叫端
/// （core-api 的 `POST /search`）不需要也不該碰得到 `reset_projection`。
#[async_trait]
pub trait SearchStore: HealthProvider {
    async fn index(&self, document: SearchDocument) -> Result<(), StorageError>;
    async fn bulk_index(
        &self,
        documents: Vec<SearchDocument>,
    ) -> Result<BulkIndexResult, StorageError>;
    /// 批次部分更新／建立（`_update` bulk action，`doc_as_upsert=true`）。
    ///
    /// 跟 [`Self::update_fields`] 的關鍵差異：**這個方法允許 upsert**——文件不存在
    /// 就直接用整份 `body` 當新文件建立。`update_fields` 刻意不 upsert，是因為
    /// embedding-worker 的向量欄位邏輯上必須疊加在「已存在」的文件上；這個方法
    /// 是給 indexer 這類「本來就要負責建立文件」的寫入者用的：只覆寫呼叫端知道的
    /// 欄位，**不會動呼叫端不知道的欄位**（例如別的服務事後疊加上去的向量欄位）。
    /// 跟 [`Self::bulk_index`] 的差異：`bulk_index` 整份取代 `_source`，這個方法
    /// 只合併 `body` 裡列出的欄位，其餘既有欄位維持原樣。
    async fn bulk_upsert_fields(
        &self,
        documents: Vec<SearchDocument>,
    ) -> Result<BulkIndexResult, StorageError>;
    /// 原始查詢字串。**只給 conformance 與運維臨時查詢用**，不要接使用者輸入
    /// （理由見 [`SearchQuery`]）。
    async fn query(&self, query: SearchQuery) -> Result<SearchHits, StorageError>;
    /// 結構化搜尋。面向使用者的路徑走這個。
    async fn search(&self, query: StructuredSearch) -> Result<SearchHits, StorageError>;
    async fn delete(&self, index: &str, id: &str) -> Result<bool, StorageError>;

    /// 部分更新既有文件的欄位（`_update` API，`doc_as_upsert=false`）。
    ///
    /// **不會整份覆寫 `_source`**——[`Self::index`]／[`Self::bulk_index`] 才會那樣做。
    /// indexer 的寫入路徑是 [`Self::bulk_upsert_fields`]（部分合併 + upsert），
    /// 不是這兩個整份取代的方法。
    /// 用於 embedding-worker 事後補寫向量欄位：文件本體已由 indexer 寫入，
    /// 只需要疊加 `embedding_en`／`embedding_en_model_version` 等欄位；用
    /// `index()` 整份覆寫會把 title／body／entities 全部清空，因為 OpenSearch
    /// 的 index API 是取代整個 `_source`，不是合併。
    ///
    /// 文件不存在時回 [`StorageError::NotFound`]（不會憑空 upsert 出一份文件——
    /// 那份文件應該已經被 indexer 建過，不存在代表上游有問題，不該悄悄補一份殘缺的）。
    async fn update_fields(&self, index: &str, id: &str, fields: Value)
    -> Result<(), StorageError>;

    /// k-NN 向量查詢。
    async fn vector_search(&self, query: VectorSearch) -> Result<SearchHits, StorageError>;
}

// ---------------------------------------------------------------------------
// ProjectionStore（V0.2 Phase 0f）
// ---------------------------------------------------------------------------

/// 一個投影的進度標記。
///
/// `projection` 就是目標 index／graph 名（例 `"osint-documents"`），不是後端名——
/// 同一個後端可以同時承載多個投影，用後端名當鍵會讓它們互相覆寫。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionCheckpoint {
    pub projection: String,
    /// 最後一筆成功寫入的**來源物件**的時間戳。lag 由此算。
    ///
    /// 「來源物件的時間」不是「投影寫入的時間」。寫入時間永遠是「剛剛」，
    /// 用它算 lag 會永遠得到接近 0——一個看起來很健康但毫無資訊的數字。
    pub last_source_at: Option<DateTime<Utc>>,
    /// 與 `last_source_at` **成對**的那一筆物件 id（不是本批最後一筆）。
    pub last_object_id: Option<ObjectId>,
    /// 累積寫入計數。rebuild（`reset_projection`）會重置。
    pub objects_written: u64,
    /// 這一列最後被更新的時間。
    pub updated_at: DateTime<Utc>,
}

impl ProjectionCheckpoint {
    /// 一個還沒寫過任何東西的 checkpoint。
    #[must_use]
    pub fn empty(projection: impl Into<String>, now: DateTime<Utc>) -> Self {
        Self {
            projection: projection.into(),
            last_source_at: None,
            last_object_id: None,
            objects_written: 0,
            updated_at: now,
        }
    }

    /// 併入一批新進度：`objects_written` **累加**，`last_source_at` **只前進不後退**。
    ///
    /// # 為什麼時間戳只能前進
    ///
    /// 重建是依 `id DESC`（最新在前）掃過來的，所以第二頁的來源時間戳比第一頁**舊**。
    /// 若直接覆寫，一次成功的 rebuild 結束後 checkpoint 會停在**最舊**那一頁的時間，
    /// lag 看起來像是落後好幾個月——而實際上投影是完整的。這不會報錯，
    /// 只會讓運維在對著一個假的落後數字找不存在的問題。
    ///
    /// `last_object_id` 跟著 `last_source_at` 一起換，兩者必須是同一筆物件；
    /// 分開更新會產生「時間是 A 的、id 是 B 的」這種對不起來的紀錄。
    pub fn advance(
        &mut self,
        source_at: Option<DateTime<Utc>>,
        object_id: Option<ObjectId>,
        written: u64,
        now: DateTime<Utc>,
    ) {
        self.objects_written = self.objects_written.saturating_add(written);
        self.updated_at = now;
        // 刻意不用 let-chain：workspace 的 rust-version 是 1.85，let-chain 要 1.88。
        if let Some(source_at) = source_at
            && self
                .last_source_at
                .is_none_or(|current| source_at > current)
        {
            self.last_source_at = Some(source_at);
            self.last_object_id = object_id;
        }
    }
}

/// 投影落後多久。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionLag {
    pub checkpoint: Option<ProjectionCheckpoint>,
    /// `now - last_source_at` 的秒數。
    ///
    /// **沒有 checkpoint（或 checkpoint 沒有來源時間戳）時是 `None`，不是 `0`。**
    /// 0 會被讀成「完全沒落後」，而實際狀況是「這個投影從來沒寫過東西」——
    /// 那是需要有人去看的狀態，不是健康狀態。
    pub lag_seconds: Option<i64>,
}

impl ProjectionLag {
    /// 由 checkpoint 算 lag。**adapter 一律呼叫這個**，不要各自算一遍——
    /// 「沒有 checkpoint 時回 0 還是 None」這種決定重複實作幾次就會分岔一次。
    #[must_use]
    pub fn from_checkpoint(checkpoint: Option<ProjectionCheckpoint>, now: DateTime<Utc>) -> Self {
        let lag_seconds = checkpoint
            .as_ref()
            .and_then(|cp| cp.last_source_at)
            .map(|at| (now - at).num_seconds());
        Self {
            checkpoint,
            lag_seconds,
        }
    }
}

/// 重建進行到哪裡。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RebuildState {
    /// 沒有重建紀錄，或上一次重建的紀錄已被清掉。
    #[default]
    Idle,
    Running,
    Completed,
    Failed,
}

/// 最近一次（或正在進行的）重建狀態。
///
/// 存在的理由是 SPEC_V0.2 §27 的 Operations Center 要回答「上次 reindex 是什麼時候、
/// 寫了幾筆、失敗了嗎」。這個資訊**只存在於投影端**：canonical store 不知道有人跑過重建。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildStatus {
    pub projection: String,
    pub state: RebuildState,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub scanned: u64,
    pub written: u64,
    pub failed: u64,
    /// 失敗原因。**寫入前必須過 [`StorageError::sanitize`]**：重建的錯誤訊息常常
    /// 含後端 URL 或 DSN，而這一列會被 Operations Center 顯示出來。
    pub last_error: Option<String>,
    /// 圖投影 `--rebuild` 的共現階段（ADR-016 D9 M4-4）。`scanned`／`written`／`failed`
    /// 只算 relationship 階段，共現階段的計數在這裡。其他投影（搜尋 index）恆為 `None`，
    /// `None` 時不序列化，既有回應位元組不變。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooccurrence: Option<crate::graph_projection::CooccurrenceRebuildStatus>,
}

impl RebuildStatus {
    /// 「沒有任何重建紀錄」的狀態。[`ProjectionStore::rebuild_status`] 查不到記錄時回這個。
    #[must_use]
    pub fn idle(projection: impl Into<String>) -> Self {
        Self {
            projection: projection.into(),
            state: RebuildState::Idle,
            started_at: None,
            finished_at: None,
            scanned: 0,
            written: 0,
            failed: 0,
            last_error: None,
            cooccurrence: None,
        }
    }
}

/// 投影的進度與重建狀態（`STORAGE_ARCHITECTURE.md` §12、SPEC_V0.2「Projection Storage
/// Contracts」）。OpenSearch 與（V0.2 之後的）Neo4j adapter 都實作它。
///
/// # 為什麼這裡沒有 upsert／delete
///
/// `STORAGE_ARCHITECTURE.md` §7 的示意寫了 `upsert_projection` / `delete_projection`，
/// 那一段明說是 illustrative。實際上「把一個物件寫進投影」已經由各後端自己的能力介面
/// 涵蓋了（搜尋投影是 [`SearchStore::index`]／[`SearchStore::bulk_index`]／
/// [`SearchStore::delete`]，圖投影會是 `GraphStore`）。再疊一套後端中立的
/// `ProjectionObject` 寫入介面，代價是**兩條寫入路徑**：
///
/// * bulk 的逐筆失敗（[`BulkFailure`]）、mapping 衝突、nested 欄位這些東西在中立介面裡
///   無處可放，只能退化成「成功／失敗」——那正是 [`BulkIndexResult`] 的註解在講的
///   靜默丟資料。
/// * 兩條路徑遲早分岔，而分岔的那一條只在其中一個呼叫端上跑，最難被測到。
///
/// 所以這個 trait 只管**狀態**：checkpoint、lag、rebuild 狀態、重置。
/// 「寫入」由 capability 專屬介面負責。差異已記在
/// `docs/architecture/STORAGE_ARCHITECTURE.md` §7 與 `docs/developer/storage-adapters.md`。
#[async_trait]
pub trait ProjectionStore: HealthProvider {
    /// 這個投影的 checkpoint。從來沒寫過的投影回 `None`（不是零值 checkpoint——
    /// 「沒寫過」與「寫過但來源時間戳是 epoch」必須分得出來）。
    async fn checkpoint(
        &self,
        projection: &str,
    ) -> Result<Option<ProjectionCheckpoint>, StorageError>;

    /// 覆寫 checkpoint。
    ///
    /// **累加與「只前進」的合併邏輯不在這裡**，由呼叫端先用
    /// [`ProjectionCheckpoint::advance`] 算好再寫；adapter 只負責存。
    /// 把合併放進 adapter 會讓每個後端各實作一次同一套規則。
    ///
    /// 寫入必須是「寫完就讀得到」（OpenSearch adapter 用 `refresh=true`；
    /// `wait_for` 也正確但會等滿一個 refresh 週期，實測數字見該 adapter 的註解）：
    /// 投影 worker 的下一批會先讀 checkpoint 再累加，讀到舊值等於計數永遠停在原地。
    async fn save_checkpoint(&self, checkpoint: &ProjectionCheckpoint) -> Result<(), StorageError>;

    /// `now - last_source_at`。`now` 由呼叫端傳入而不是 adapter 取 `Utc::now()`，
    /// 否則測試無法斷言，批次查詢多個投影時每個的基準時間也會不同。
    async fn projection_lag(
        &self,
        projection: &str,
        now: DateTime<Utc>,
    ) -> Result<ProjectionLag, StorageError>;

    /// 最近一次重建狀態。**沒有記錄時回 [`RebuildStatus::idle`]，不是 `Err`**：
    /// 「還沒有人跑過重建」是正常狀態，讓它變成錯誤會逼每個呼叫端去分辨
    /// 「查不到」與「真的壞了」，而那兩者在錯誤型別上長得一樣。
    async fn rebuild_status(&self, projection: &str) -> Result<RebuildStatus, StorageError>;

    /// 覆寫重建狀態。`last_error` 必須已經過 [`StorageError::sanitize`]。
    async fn set_rebuild_status(&self, status: &RebuildStatus) -> Result<(), StorageError>;

    /// 清掉這個投影的 checkpoint 與重建狀態（`--drop` 重建時用）。
    ///
    /// 不存在時也回 `Ok`（冪等）。**這是唯一會讓狀態消失的操作**——
    /// 刪掉投影本身（drop index）不會動到狀態，理由見
    /// `docs/developer/storage-adapters.md` 的「為什麼狀態放獨立 index」。
    async fn reset_projection(&self, projection: &str) -> Result<(), StorageError>;
}

// ---------------------------------------------------------------------------
// GraphStore（V0.2 Phase 0g）
// ---------------------------------------------------------------------------

/// 圖投影上的一個節點。
///
/// `entity_type` 用 `String` 而不是 [`core_model::EntityType`]：圖投影的節點
/// 不保證都來自那份封閉列舉（之後 STIX 匯入、文件節點都可能進來），
/// Neo4j label 本身也是字串。過濾條件 [`GraphTraversalOptions::entity_types`]
/// 同樣是字串，呼叫端自己負責與寫入時一致。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphNode {
    pub entity_id: EntityId,
    pub entity_type: String,
    pub display_name: String,
    pub attributes: Value,
}

/// 段落共現邊的 `GraphEdge.relationship_type`（也是 API 上的字串）。ADR-016 D9。
///
/// 共現邊**不是** canonical 的 [`Relationship`]，來源是 `entity_cooccurrences`
/// 的彙總值，權重放在 [`GraphEdge::document_count`]。
///
/// # 讀取端排除（D9 M4-1）
///
/// 所有 `GraphStore` 的讀取方法（neighbors／relationships／shortest_path／query）
/// 一律**看不到**這種邊，行為等同它不存在；`relationship_types` 指名它則回
/// [`StorageError::ConstraintViolation`]，不靜默忽略。owner 裁決 D9-9：公開 API
/// 在 GraphRAG 讀取端完成前不開放共現邊。寫入（`upsert_edge`）照常允許，
/// 給 M4-3 的 graph-worker 用。
pub const CO_OCCURS_WITH: &str = "co_occurs_with";

/// [`CO_OCCURS_WITH`] 在圖後端的關聯型別名稱（Neo4j relationship type）。
pub const CO_OCCURS_WITH_GRAPH_TYPE: &str = "CO_OCCURS_WITH";

/// `relationship_types` 含共現邊時的錯誤訊息。core-api 回 400 與 adapter 的
/// [`StorageError::ConstraintViolation`] 共用同一段文字。
pub const COOCCURRENCE_QUERY_DISABLED_MESSAGE: &str = "relationship_types 含 co_occurs_with（段落共現邊）。\
     共現邊尚未開放查詢，要等 GraphRAG 讀取端（ADR-016 D9）完成才會開放；\
     請從 relationship_types 移除它";

/// 判斷一個關聯型別字串是不是共現邊。
///
/// 與 Neo4j adapter 的型別正規化一致（大小寫不分、`-` 等同 `_`），
/// 否則 `CO-OCCURS-WITH` 這類寫法會繞過排除。
#[must_use]
pub fn is_cooccurrence_relationship_type(raw: &str) -> bool {
    raw.replace('-', "_").eq_ignore_ascii_case(CO_OCCURS_WITH)
}

/// `relationship_types` 指名共現邊時回 [`StorageError::ConstraintViolation`]。
///
/// 每個 `GraphStore` 讀取方法開頭都要呼叫，**放在任何 early return 之前**
/// （例如 `max_hops == 0`、`from == to`），否則同一個非法參數有時錯、有時不錯。
pub fn reject_cooccurrence_filter(options: &GraphTraversalOptions) -> Result<(), StorageError> {
    if options
        .relationship_types
        .as_deref()
        .is_some_and(|types| types.iter().any(|t| is_cooccurrence_relationship_type(t)))
    {
        return Err(StorageError::ConstraintViolation {
            message: COOCCURRENCE_QUERY_DISABLED_MESSAGE.into(),
        });
    }
    Ok(())
}

/// 圖投影上的一條邊。對應 canonical 的 [`Relationship`]，但只帶投影查詢需要的欄位。
///
/// PostgreSQL 仍是 relationship truth（SPEC_V0.2 §8）；這裡是投影視圖，
/// 重建後必須能從 canonical 完整還原。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphEdge {
    pub relationship_id: RelationshipId,
    pub source: EntityId,
    pub target: EntityId,
    pub relationship_type: String,
    pub confidence: f64,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    /// 共現邊（[`CO_OCCURS_WITH`]）的權重：兩實體在幾份文件的同一段一起出現。
    /// 其他型別是 `None`。`None` 時序列化**不輸出這個鍵**，既有回應的位元組不變
    /// （API_COMPATIBILITY.md §2「new optional response fields」）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document_count: Option<u32>,
}

/// 圖遍歷的共用過濾條件。對齊 SPEC_V0.2 §9：one hop / multi hop、
/// relation type filter、entity type filter、confidence threshold、time range。
///
/// `max_hops` 沒有後端中立的上限，但**不可無界**——adapter 必須自己夾一個
/// 硬上限（mock 夾 32）。`u32::MAX` 丟進 Neo4j 會變成一次掃完整張圖。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphTraversalOptions {
    /// `1` = 一跳鄰居。`0` 表示不走邊（neighbors／relationships 回空）。
    pub max_hops: u32,
    pub relationship_types: Option<Vec<String>>,
    pub entity_types: Option<Vec<String>>,
    pub min_confidence: Option<f64>,
    /// 邊的觀測區間必須與這個閉區間**重疊**（`first_seen <= to && last_seen >= from`）。
    /// 用 `last_seen` 落在區間內會漏掉「很早就出現、一直活到現在」的邊。
    pub time_range: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

impl GraphTraversalOptions {
    /// 一跳、不過濾。Graph API 的預設。
    #[must_use]
    pub fn one_hop() -> Self {
        Self {
            max_hops: 1,
            relationship_types: None,
            entity_types: None,
            min_confidence: None,
            time_range: None,
        }
    }
}

impl Default for GraphTraversalOptions {
    fn default() -> Self {
        Self::one_hop()
    }
}

/// `POST /graph/query` 的結構化查詢形狀。
///
/// # 為什麼不是字串
///
/// 理由同 [`SearchQuery`]：使用者輸入的 Cypher／Gremlin **永遠不能**進到後端。
/// 那條路徑等於把整張圖的任意讀（以及部分寫，視授權）交給呼叫端，
/// 而且每個 adapter 的查詢語言不同，domain 一旦依賴字串就再也換不了後端。
/// 呼叫端把意圖編成這棵樹，adapter 再翻成 Cypher／Gremlin。
///
/// 沒有「原始查詢字串」的後門方法。運維臨時查詢走 Neo4j Browser，不走這個 trait。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphQuery {
    /// 遍歷起點。空的回 [`StorageError::ConstraintViolation`]——「從哪裡開始」
    /// 是查詢的一部分，缺了就不是查詢。
    pub starts: Vec<EntityId>,
    pub pattern: GraphPattern,
    pub options: GraphTraversalOptions,
}

/// 結構化圖查詢要走的形狀。對齊 SPEC_V0.2 §9 的四種讀 API。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum GraphPattern {
    /// 從 `starts` 出發、最多 `max_hops` 跳的鄰居節點。每個結果 path 是
    /// `[start, …, neighbor]`。
    Neighbors,
    /// 同上，但呼叫端要的是邊上的資料而不是節點。每個結果 path 至少含一條邊。
    Relationships,
    /// 從 `starts` 的每一點走到 `to` 的最短路徑。找不到回空 vec，不是 `Err`。
    ShortestPath { to: EntityId },
    /// 有界散步：從 `starts` 出發、最多 `max_hops` 跳。`end` 有值時只保留
    /// 停在那些節點的 path。
    BoundedWalk { end: Option<Vec<EntityId>> },
}

/// 一條遍歷結果。`nodes[i] --edges[i]--> nodes[i+1]`，所以
/// `edges.len() + 1 == nodes.len()`（單節點、沒有邊的 path 也合法，
/// 例如 `shortest_path(a, a)`）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphPath {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
}

/// 圖投影的寫入與查詢（SPEC_V0.2 §8／§9）。
///
/// PostgreSQL 仍是 relationship truth；Neo4j 只是投影。寫入面對應
/// graph-worker 同步進來的實體／關係，查詢面對應 Graph API 的五個端點
/// （rebuild 走 [`ProjectionStore`]，不在這裡）。
///
/// # 與 `ProjectionStore` 的關係
///
/// Neo4j adapter（V0.2 Phase 2 的 `storage-neo4j`）**通常也需要實作
/// [`ProjectionStore`]**（見 Phase 0f）：checkpoint／lag／rebuild 狀態
/// 是投影契約，跟圖遍歷是兩件事。同一個 adapter 實作兩個 trait，
/// 但呼叫端（core-api 的 `GET /graph/...`）不需要也不該碰得到
/// `reset_projection`。
///
/// # 邊的方向
///
/// `neighbors`／`relationships`／`shortest_path`／`query` 都把邊當**無向**
/// 來看——情報圖問「這個實體連到誰」時，incoming 與 outgoing 同等重要。
/// 過濾 `relationship_types` 看的是型別字串，不看方向。
#[async_trait]
pub trait GraphStore: HealthProvider {
    async fn upsert_node(&self, node: &GraphNode) -> Result<(), StorageError>;
    async fn upsert_edge(&self, edge: &GraphEdge) -> Result<(), StorageError>;
    /// 刪節點，並**連帶刪掉**所有以它為端點的邊。
    ///
    /// 不連帶刪的話，圖上會留下指向不存在節點的邊，shortest path 與
    /// rebuild 對帳都會 silently 算錯。不存在時也回 `Ok`（冪等）。
    async fn delete_node(&self, entity_id: &EntityId) -> Result<(), StorageError>;
    /// 刪單一邊。不存在時也回 `Ok`（冪等）。
    async fn delete_edge(&self, relationship_id: &RelationshipId) -> Result<(), StorageError>;
    async fn neighbors(
        &self,
        entity_id: &EntityId,
        options: &GraphTraversalOptions,
    ) -> Result<Vec<GraphNode>, StorageError>;
    async fn relationships(
        &self,
        entity_id: &EntityId,
        options: &GraphTraversalOptions,
    ) -> Result<Vec<GraphEdge>, StorageError>;
    /// 找不到路徑回 `Ok(None)`，不是 `Err`——「這兩點沒連上」是查詢結果，
    /// 不是儲存故障。起點或終點節點不存在也回 `None`（同一理由）。
    async fn shortest_path(
        &self,
        from: &EntityId,
        to: &EntityId,
        options: &GraphTraversalOptions,
    ) -> Result<Option<GraphPath>, StorageError>;
    /// `POST /graph/query` 對應的自由查詢面。吃 [`GraphQuery`]，
    /// **不吃**使用者原始 Cypher／Gremlin 字串。
    async fn query(&self, query: &GraphQuery) -> Result<Vec<GraphPath>, StorageError>;
    /// 刪掉所有 `:Entity` 節點與邊，**不碰** `:ProjectionState`（那是
    /// [`ProjectionStore::reset_projection`] 的事）。給 `--rebuild --drop` 用。
    ///
    /// Entity 在 Postgres 被刪之後，Neo4j 裡對應的節點不會自動消失；只有 upsert
    /// 沒有 diff-delete，所以 `--drop` 必須能真正從零開始。空圖也回 `Ok`（冪等）。
    async fn wipe(&self) -> Result<(), StorageError>;
}

// ---------------------------------------------------------------------------
// EmbeddingProvider（V0.2 Phase 0g）
// ---------------------------------------------------------------------------

/// 這段文字在非對稱 embedding 裡扮演哪一端。
///
/// e5 系列的模型卡要求查詢加 `query: `、被索引的文件加 `passage: `。
/// MiniLM **不加**前綴。要不要加、加哪個，是實作依選中的模型決定的——
/// 呼叫端只宣告意圖，不要自己拼前綴（拼錯或漏拼會靜默降低召回率，
/// 見 `docs/developer/embedding.md` §5.3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmbeddingKind {
    Query,
    Passage,
}

/// 一次 embedding 請求。
///
/// `language` 是 **BCP 47 主語言**（`en`／`zh`／`zh-Hant`），由**呼叫端**偵測後傳入。
/// 本 trait **不做語言偵測**——OpenSearch 沒有內建偵測 processor，偵測放在
/// Core（Rust）端；provider 只負責「這個語言用哪個模型」。
///
/// `None` 的語意是「語言未知」→ 走多語模型（目前是 e5），**不是**英文 MiniLM。
/// MiniLM 的中文檢索 top-1 只有 2/5（`embedding.md` §5.2），未知語言丟給它
/// 會靜默得到無意義的鄰居。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingRequest {
    pub text: String,
    pub kind: EmbeddingKind,
    pub language: Option<String>,
}

/// 目前會處理這個語言的模型識別。給呼叫端在**送出推論之前**決定
/// 向量要寫進哪個 k-NN 欄位／index。
///
/// # 向量空間不相通
///
/// MiniLM 與 e5 維度都是 384，mapping 可以共用，但**兩個模型的向量空間
/// 不相通**，混在同一個 k-NN 欄位會得到無意義的鄰居。呼叫端必須用
/// [`EmbeddingProvider::model_for`]（或回傳的 [`EmbeddingVector::model`]）
/// 決定目的地，不能假設「維度相同就能比」。k-NN 欄位要怎麼拆仍是
/// SPEC §14 的未決事項；本 trait 只保證「你一定問得到是哪個模型」。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingModelRef {
    /// 例如 `"huggingface/sentence-transformers/all-MiniLM-L6-v2"` 或
    /// `"intfloat/multilingual-e5-small-int8"`。
    pub model: String,
    /// 上游版本。ml-commons 的 `model_version` 欄位是它自己的遞增序號，
    /// **不是**上游版本（`embedding.md` §2：註冊 `1.0.2` 之後文件裡是 `"1"`）。
    /// 上游沒有可讀版本時，用內容雜湊（`model_content_hash_value`）頂替，
    /// 不要填 `"1"`——那會讓 re-generate 判斷永遠命中不了該換模型的紀錄。
    pub model_version: String,
    /// 這個模型產出的維度。不要假設等於 [`EmbeddingProvider::dimensions`]。
    pub dimensions: usize,
}

/// 一次推論的完整結果。欄位對齊 SPEC_V0.2 §11 Embedding record
/// （`model`／`model_version`／`dimensions`／`content_hash`）——必須夠寫進
/// 那筆 record，**不是**只回一個裸 `Vec<f32>`。
///
/// `content_hash` 是**原始文字**的 SHA-256（見 [`embedding_content_hash`]），
/// 不含前綴、不含模型名。re-generate 比的是「這段內容有沒有變」，
/// 把前綴或模型算進去會讓換前綴策略／換模型時所有 hash 一起失效，
/// 看起來像整庫內容都被改過。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EmbeddingVector {
    pub model: String,
    pub model_version: String,
    pub dimensions: usize,
    pub content_hash: String,
    pub vector: Vec<f32>,
}

/// SPEC §11 `content_hash` 的**唯一**定義：SHA-256（小寫十六進位）打在
/// 原始文字的 UTF-8 bytes 上，不做正規化。
///
/// 放在這裡而不是各呼叫端自己算，理由同 [`core_model::content_hash`]：
/// 兩份實作遲早分岔，分岔之後 re-generate 會靜默比不中。
///
/// **不做** `normalize_content` 那種空白折疊——embedding 對空白敏感
/// （前綴後面的那個空格就是語意的一部分），正規化會讓「加不加前綴」
/// 與「原文有沒有變」纏在一起。
#[must_use]
pub fn embedding_content_hash(text: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(text.as_bytes()))
}

/// Stage 5 與 embedding-worker 共用的 Redis key 前綴。帶版本號，改 JSON
/// 格式時換 `v2`，不要覆寫舊資料。
pub const EMBEDDING_CACHE_KEY_PREFIX: &str = "embedding-cache:v1:";

/// Stage 5 寫入、embedding-worker 讀取的 Redis key。
///
/// 兩邊各自用 [`embedding_content_hash`] 算出同一把 key，不互相傳遞。
/// key **不含模型名**：同一段文字在同一語言路由下兩個服務會用同一個模型；
/// 讀取端仍必須核對 `EmbeddingVector.model`，對不上就當 miss。
#[must_use]
pub fn embedding_cache_key(content_hash: &str) -> String {
    format!("{EMBEDDING_CACHE_KEY_PREFIX}{content_hash}")
}

/// 「文字 → 向量」的能力（SPEC_V0.2 §11–§14）。
///
/// 這不是資料庫 port。生產實作會包 OpenSearch ml-commons 的 `_predict`
/// （或之後換的 runtime）；Phase 1 的 semantic similarity 可先注入
/// [`crate::mock::MockEmbeddingProvider`]，或設成回
/// [`StorageError::UnsupportedCapability`] 測「還沒接語意」的路徑。
///
/// # 硬約束（不要在實作裡簡化掉）
///
/// 1. **per-language 路由**：英文走 MiniLM、中文／其他走 e5。呼叫
///    [`EmbeddingProvider::model_for`] 問，不要綁死一個 `model_id`。
/// 2. **維度可問、不可寫死**：兩個模型目前都是 384，但換模型就會變。
///    [`EmbeddingProvider::dimensions`] 回的是「這個 provider 目前的預設維度」，
///    [`EmbeddingProvider::dimensions_for`] 回指定語言那一個。
/// 3. **非對稱前綴**：[`EmbeddingKind`] 區分查詢與文件；實作依模型決定
///    加不加。MiniLM 不加，e5 加。
/// 4. **回傳必須能寫進 Embedding record**：見 [`EmbeddingVector`]。
/// 5. **向量空間不相通**：見 [`EmbeddingModelRef`]。
#[async_trait]
pub trait EmbeddingProvider: HealthProvider {
    /// 這個 provider 目前的預設維度（語言未知時會用的那個模型）。
    ///
    /// **不是**編譯期常數。呼叫端建 k-NN mapping 或配置向量欄位時問這裡，
    /// 不要寫 `384`。
    fn dimensions(&self) -> usize;

    /// 指定語言會用的模型的維度。`language` 語意同 [`EmbeddingRequest::language`]。
    fn dimensions_for(&self, language: Option<&str>) -> usize;

    /// 指定語言會用哪個模型。呼叫端在推論**之前**就要知道，才能決定
    /// 向量寫進哪個欄位／index。
    fn model_for(&self, language: Option<&str>) -> EmbeddingModelRef;

    async fn embed(&self, request: &EmbeddingRequest) -> Result<EmbeddingVector, StorageError>;
    async fn embed_batch(
        &self,
        requests: &[EmbeddingRequest],
    ) -> Result<Vec<EmbeddingVector>, StorageError>;
}

/// 快取／暫存鍵值。
#[async_trait]
pub trait KeyValueStore: HealthProvider {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError>;
    async fn set(&self, key: &str, value: &[u8]) -> Result<(), StorageError>;
    async fn set_ex(&self, key: &str, value: &[u8], ttl: Duration) -> Result<(), StorageError>;
    async fn del(&self, key: &str) -> Result<bool, StorageError>;
    async fn expire(&self, key: &str, ttl: Duration) -> Result<bool, StorageError>;
}

/// 物件儲存（Raw Evidence blob）。
#[async_trait]
pub trait ObjectStore: HealthProvider {
    async fn put(
        &self,
        key: &str,
        bytes: &[u8],
        content_type: Option<&str>,
    ) -> Result<(), StorageError>;
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError>;
    async fn delete(&self, key: &str) -> Result<bool, StorageError>;
    async fn exists(&self, key: &str) -> Result<bool, StorageError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn ts(secs: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_757_000_000 + secs, 0).unwrap()
    }

    fn sample_edge(document_count: Option<u32>) -> GraphEdge {
        GraphEdge {
            relationship_id: uuid::Uuid::from_u128(1),
            source: uuid::Uuid::from_u128(2),
            target: uuid::Uuid::from_u128(3),
            relationship_type: "mentions".into(),
            confidence: 0.5,
            first_seen: ts(0),
            last_seen: ts(60),
            document_count,
        }
    }

    /// `document_count=None` 時與加欄位前的格式**位元組相同**（API_COMPATIBILITY.md §2：
    /// 新增可選回應欄位是相容變更，前提是舊回應不變）。
    #[test]
    fn graph_edge_without_document_count_serializes_like_before() {
        let json = serde_json::to_string(&sample_edge(None)).unwrap();
        let legacy = concat!(
            r#"{"relationship_id":"00000000-0000-0000-0000-000000000001","#,
            r#""source":"00000000-0000-0000-0000-000000000002","#,
            r#""target":"00000000-0000-0000-0000-000000000003","#,
            r#""relationship_type":"mentions","confidence":0.5,"#,
            r#""first_seen":"2025-09-04T15:33:20Z","last_seen":"2025-09-04T15:34:20Z"}"#
        );
        assert_eq!(json, legacy);
        assert!(!json.contains("document_count"));
        // 舊格式（沒有這個鍵）也要能反序列化。
        let back: GraphEdge = serde_json::from_str(legacy).unwrap();
        assert_eq!(back, sample_edge(None));
    }

    #[test]
    fn graph_edge_with_document_count_serializes_the_key() {
        let edge = sample_edge(Some(42));
        let value = serde_json::to_value(&edge).unwrap();
        assert_eq!(value["document_count"], 42);
        let back: GraphEdge = serde_json::from_value(value).unwrap();
        assert_eq!(back, edge);
    }

    #[test]
    fn cooccurrence_type_detection_matches_adapter_normalization() {
        for raw in [
            "co_occurs_with",
            "CO_OCCURS_WITH",
            "co-occurs-with",
            "Co_Occurs-With",
        ] {
            assert!(is_cooccurrence_relationship_type(raw), "{raw}");
        }
        for raw in ["mentions", "co_occurs", "co_occurs_with_x", ""] {
            assert!(!is_cooccurrence_relationship_type(raw), "{raw}");
        }
        let mut o = GraphTraversalOptions::one_hop();
        reject_cooccurrence_filter(&o).unwrap();
        o.relationship_types = Some(vec!["mentions".into()]);
        reject_cooccurrence_filter(&o).unwrap();
        o.relationship_types = Some(vec!["mentions".into(), "CO-OCCURS-WITH".into()]);
        assert!(matches!(
            reject_cooccurrence_filter(&o),
            Err(StorageError::ConstraintViolation { .. })
        ));
    }

    #[test]
    fn merge_json_objects_overwrites_top_level_keys_and_keeps_the_rest() {
        let base = serde_json::json!({"etag": "abc", "last_error": "舊的"});
        let patch = serde_json::json!({"last_error": "新的", "etag": null});
        let merged = merge_json_objects(&base, &patch);
        assert_eq!(merged["etag"], serde_json::Value::Null);
        assert_eq!(merged["last_error"], "新的");
    }

    #[test]
    fn merge_json_objects_starts_from_empty_when_base_is_not_object() {
        let merged = merge_json_objects(&serde_json::json!([]), &serde_json::json!({"a": 1}));
        assert_eq!(merged, serde_json::json!({"a": 1}));
    }

    #[test]
    fn run_state_update_validate_rejects_non_object_checkpoint() {
        let update = ConnectorRunStateUpdate {
            checkpoint: CheckpointUpdate::Merge(serde_json::json!(["not", "object"])),
            ..ConnectorRunStateUpdate::default()
        };
        let err = update.validate().expect_err("非物件應拒絕");
        assert!(
            matches!(err, StorageError::ConstraintViolation { .. }),
            "{err}"
        );
        assert!(
            err.to_string().contains("JSON 物件"),
            "錯誤要指出下一步：{err}"
        );
    }

    #[test]
    fn lag_without_checkpoint_is_none_not_zero() {
        // 0 會被讀成「完全沒落後」。「從沒寫過」必須長得跟「剛寫過」不一樣，
        // 否則一個從來沒啟動過的投影在儀表板上看起來是健康的。
        let lag = ProjectionLag::from_checkpoint(None, ts(0));
        assert_eq!(lag.lag_seconds, None);
        assert!(lag.checkpoint.is_none());
    }

    #[test]
    fn lag_with_checkpoint_but_no_source_timestamp_is_also_none() {
        // 投影寫過東西、但來源物件沒有可用的時間戳。仍然算不出 lag。
        let lag = ProjectionLag::from_checkpoint(
            Some(ProjectionCheckpoint::empty("osint-documents", ts(0))),
            ts(600),
        );
        assert_eq!(lag.lag_seconds, None);
        assert!(lag.checkpoint.is_some(), "checkpoint 本身要照樣回傳");
    }

    #[test]
    fn lag_is_now_minus_last_source_at() {
        let mut cp = ProjectionCheckpoint::empty("osint-documents", ts(0));
        cp.advance(Some(ts(100)), Some(ObjectId::nil()), 1, ts(100));
        let lag = ProjectionLag::from_checkpoint(Some(cp), ts(460));
        assert_eq!(lag.lag_seconds, Some(360));
    }

    #[test]
    fn advance_accumulates_written_count() {
        let mut cp = ProjectionCheckpoint::empty("osint-documents", ts(0));
        cp.advance(Some(ts(10)), Some(ObjectId::nil()), 200, ts(10));
        cp.advance(Some(ts(20)), Some(ObjectId::nil()), 150, ts(20));
        assert_eq!(
            cp.objects_written, 350,
            "計數要累加，不是覆寫成最後一批的量"
        );
        assert_eq!(cp.updated_at, ts(20));
    }

    #[test]
    fn advance_never_moves_the_source_timestamp_backwards() {
        // rebuild 是 id DESC 掃過來的，第二頁比第一頁舊。覆寫的話 checkpoint 會停在
        // 最舊那一頁，lag 看起來像落後好幾個月，而投影其實是完整的。
        let newer = ObjectId::from_u128(2);
        let older = ObjectId::from_u128(1);
        let mut cp = ProjectionCheckpoint::empty("osint-documents", ts(0));
        cp.advance(Some(ts(1_000)), Some(newer), 100, ts(1_000));
        cp.advance(Some(ts(10)), Some(older), 100, ts(1_010));

        assert_eq!(cp.last_source_at, Some(ts(1_000)));
        assert_eq!(
            cp.last_object_id,
            Some(newer),
            "id 必須跟著 last_source_at 一起留在同一筆物件上"
        );
        assert_eq!(cp.objects_written, 200, "時間戳不前進，但計數照樣累加");
    }

    #[test]
    fn advance_without_a_source_timestamp_only_counts() {
        let mut cp = ProjectionCheckpoint::empty("osint-documents", ts(0));
        cp.advance(Some(ts(500)), Some(ObjectId::from_u128(7)), 1, ts(500));
        cp.advance(None, None, 3, ts(600));
        assert_eq!(cp.last_source_at, Some(ts(500)));
        assert_eq!(cp.last_object_id, Some(ObjectId::from_u128(7)));
        assert_eq!(cp.objects_written, 4);
    }

    #[test]
    fn rebuild_status_default_is_idle_with_no_history() {
        let status = RebuildStatus::idle("osint-documents");
        assert_eq!(status.state, RebuildState::Idle);
        assert_eq!(status.started_at, None);
        assert_eq!(status.finished_at, None);
        assert_eq!((status.scanned, status.written, status.failed), (0, 0, 0));
        assert_eq!(status.last_error, None);
        assert_eq!(RebuildState::default(), RebuildState::Idle);
    }

    #[test]
    fn rebuild_state_serialises_as_snake_case() {
        // 存進投影後端的是這個字串。改掉它等於讓既有的狀態列讀不回來。
        assert_eq!(
            serde_json::to_value(RebuildState::Completed).unwrap(),
            Value::String("completed".into())
        );
        assert_eq!(
            serde_json::from_value::<RebuildState>(Value::String("running".into())).unwrap(),
            RebuildState::Running
        );
    }

    #[test]
    fn embedding_cache_key_is_versioned_prefix_plus_hash() {
        let hash = embedding_content_hash("hello");
        assert_eq!(
            embedding_cache_key(&hash),
            format!("{EMBEDDING_CACHE_KEY_PREFIX}{hash}")
        );
        assert!(embedding_cache_key(&hash).starts_with("embedding-cache:v1:"));
    }
}
