use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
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
use serde_json::Value;
use sqlx::Row;
use sqlx::SqlitePool;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow, SqliteSynchronous,
};
use storage_core::codec::encode_enum;
use storage_core::conformance::assert_sqlite_path_safe;
use storage_core::{
    BudgetConsumption, COOCCURRENCE_LIST_LIMIT_MAX, CandidateDiscoveryOutcome,
    CapabilityDescriptor, ChunkEntity, ChunkEntitySource, ChunkEntityStore, ChunkStats, ChunkStore,
    CollectionDailyUsage, ConnectorRunStateUpdate, CooccurrenceStats, DailyUsage, DocumentChunk,
    DocumentMapping, DocumentMention, EmbeddedStore, EntityCooccurrence, EntityPair,
    EventOutboxStore, HealthProvider, JobPurgeFilter, MappingDelta, MappingState, OutboxEvent,
    RECLAIM_ORPHAN_COLLECT_JOB_ERROR, RECLAIM_ORPHAN_JOB_ERROR, RelationalStore, SimhashCandidate,
    StorageAdapter, StorageError, StorageHealth, Transaction, TransactionalStore,
    clamp_chunk_list_limit, clamp_outbox_limit, pair_set_diff, validate_chunks, validate_mapping,
};
use uuid::Uuid;

use crate::error::map_sqlx;
use crate::mapping;

/// 一次查詢要用的連線。語意與取捨同 `storage-postgres` 的 `PgConn`：
/// `RelationalStore` 只實作一次，執行對象在連線池與交易之間切換。
pub(crate) enum SqliteConn<'a> {
    Pooled(sqlx::pool::PoolConnection<sqlx::Sqlite>),
    Tx(tokio::sync::MutexGuard<'a, sqlx::Transaction<'static, sqlx::Sqlite>>),
}

impl SqliteConn<'_> {
    pub(crate) fn as_mut(&mut self) -> &mut sqlx::SqliteConnection {
        match self {
            SqliteConn::Pooled(conn) => conn,
            SqliteConn::Tx(tx) => tx,
        }
    }
}

/// SQLite embedded + relational store。
#[derive(Debug, Clone)]
pub struct SqliteEmbeddedStore {
    pub(crate) pool: SqlitePool,
    path: PathBuf,
    /// `Some` 代表這個 handle 綁在一條進行中的交易上。說明同
    /// `PostgresCanonicalStore::tx`。
    pub(crate) tx:
        Option<std::sync::Arc<tokio::sync::Mutex<sqlx::Transaction<'static, sqlx::Sqlite>>>>,
}

fn rfc3339(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn opt_rfc3339(ts: Option<DateTime<Utc>>) -> Option<String> {
    ts.map(rfc3339)
}

fn json_text(value: &Value) -> String {
    value.to_string()
}

fn opt_json_text(value: &Option<Value>) -> Option<String> {
    value.as_ref().map(json_text)
}

fn uuid_text(id: Uuid) -> String {
    id.to_string()
}

/// `NaiveDate` → `YYYY-MM-DD`。`NaiveDate` 的 `Display` 本來就是這個格式，
/// 這裡包一層是為了跟 `uuid_text`／`rfc3339` 統一風格，且方便之後要改格式
/// 時只改一個地方。
fn date_text(date: NaiveDate) -> String {
    date.to_string()
}

fn opt_uuid_text(id: Option<Uuid>) -> Option<String> {
    id.map(|v| v.to_string())
}

fn bool_int(value: bool) -> i64 {
    i64::from(value)
}

/// list cursor 分頁的每頁上限。呼叫端傳 0 或超大值都夾回 1..=100，避免無界查詢。
fn clamp_limit(limit: u32) -> i64 {
    i64::from(limit.clamp(1, 100))
}

/// Dedup Stage 4 的掃描上限。語意同 storage-postgres 的同名函式。
fn clamp_scan_limit(limit: u32) -> i64 {
    i64::from(limit.clamp(1, 5_000))
}

/// 兩個 64-bit fingerprint 的 Hamming 距離。
///
/// SQLite 端獨立實作一份（不依賴 deduplicator crate）：storage adapter 不該反向依賴
/// 服務層。演算法就是 XOR 後數 1 的個數，兩份不會分岔。
fn hamming_distance(a: i64, b: i64) -> u32 {
    ((a as u64) ^ (b as u64)).count_ones()
}

fn ports_text(ports: Option<&[u16]>) -> Result<Option<String>, StorageError> {
    match ports {
        None => Ok(None),
        Some(ports) => {
            serde_json::to_string(ports)
                .map(Some)
                .map_err(|err| StorageError::Unknown {
                    backend: "sqlite",
                    message: format!("序列化 source_network_rules.ports 失敗：{err}"),
                })
        }
    }
}

impl SqliteEmbeddedStore {
    /// 開啟（或建立）SQLite 檔。會設 WAL / foreign_keys / busy_timeout。
    pub async fn connect(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref();
        assert_sqlite_path_safe(path)?;
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|err| StorageError::Unavailable {
                backend: "sqlite",
                message: format!(
                    "無法建立 SQLite 目錄 `{}`：{err}。請確認路徑可寫",
                    parent.display()
                ),
            })?;
        }

        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_millis(5_000));

        // SQLite 寫入串行；維持小池子給讀取。不要假設 Postgres 等級的寫入吞吐。
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options)
            .await
            .map_err(map_sqlx)?;

        Ok(Self {
            pool,
            path: path.to_path_buf(),
            tx: None,
        })
    }

    /// 這次查詢要用哪條連線：綁了交易就用交易那條，否則向池子借。
    pub(crate) async fn conn(&self) -> Result<SqliteConn<'_>, StorageError> {
        match &self.tx {
            Some(tx) => Ok(SqliteConn::Tx(tx.lock().await)),
            None => Ok(SqliteConn::Pooled(
                self.pool.acquire().await.map_err(map_sqlx)?,
            )),
        }
    }

    pub async fn migrate(&self) -> Result<(), StorageError> {
        sqlx::migrate!("../../migrations/sqlite")
            .run(&self.pool)
            .await
            .map_err(|err| StorageError::MigrationRequired {
                message: format!("SQLite migration 失敗：{err}。請確認檔案可寫且 schema 目錄存在"),
            })
    }

    async fn fetch_optional_mapped<T, F>(
        &self,
        sql: &'static str,
        id: Uuid,
        map: F,
    ) -> Result<Option<T>, StorageError>
    where
        F: Fn(&SqliteRow) -> Result<T, StorageError>,
    {
        let row = sqlx::query(sql)
            .bind(uuid_text(id))
            .fetch_optional(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        row.map(|r| map(&r)).transpose()
    }

    async fn delete_id(&self, sql: &'static str, id: Uuid) -> Result<bool, StorageError> {
        let result = sqlx::query(sql)
            .bind(uuid_text(id))
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    /// `entity_extractions` 的兩個反查共用：一個 UUID 鍵 + 上限。
    async fn entity_extractions(
        &self,
        sql: &'static str,
        key: Uuid,
        limit: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError> {
        let rows = sqlx::query(sql)
            .bind(uuid_text(key))
            .bind(clamp_limit(limit))
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        rows.iter().map(mapping::entity_extraction).collect()
    }

    /// Stage 1／2／3 的候選查詢共用：一個字串鍵 + 「只看 id 比 before 小的」+ 上限。
    async fn dedup_candidate_ids(
        &self,
        sql: &'static str,
        key: &str,
        before: Uuid,
        limit: u32,
    ) -> Result<Vec<Uuid>, StorageError> {
        let rows = sqlx::query(sql)
            .bind(key)
            .bind(uuid_text(before))
            .bind(clamp_limit(limit))
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| mapping::uuid_column(row, "id"))
            .collect()
    }

    /// collection 三個關聯表的反查共用：一個 collection_id + 上限，回一欄 UUID。
    async fn linked_ids(
        &self,
        sql: &'static str,
        collection_id: Uuid,
        limit: u32,
    ) -> Result<Vec<Uuid>, StorageError> {
        let rows = sqlx::query(sql)
            .bind(uuid_text(collection_id))
            .bind(clamp_limit(limit))
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| mapping::uuid_column(row, "id"))
            .collect()
    }

    async fn link(&self, sql: &'static str, left: Uuid, right: Uuid) -> Result<(), StorageError> {
        sqlx::query(sql)
            .bind(uuid_text(left))
            .bind(uuid_text(right))
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(())
    }

    async fn try_consume_daily_usage(
        &self,
        collection_id: CollectionId,
        date: NaiveDate,
        by: i64,
        budget: i64,
        column: &str,
    ) -> Result<BudgetConsumption, StorageError> {
        sqlx::query(
            "INSERT INTO discovery_daily_usage (collection_id, usage_date, requests_used, ai_calls_used) \
             VALUES (?, ?, 0, 0) \
             ON CONFLICT (collection_id, usage_date) DO NOTHING",
        )
        .bind(uuid_text(collection_id))
        .bind(date_text(date))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;

        // `column` 只會是兩個寫死的字面量，`AssertSqlSafe` 是 sqlx 0.9 對
        // runtime 組 SQL 要求的顯式稽核閘——與 POSIX 版同理由，不是把使用者
        // 輸入直接拼進去。
        let update_sql = format!(
            "UPDATE discovery_daily_usage \
             SET {column} = {column} + ?3 \
             WHERE collection_id = ?1 AND usage_date = ?2 AND {column} + ?3 <= ?4 \
             RETURNING {column}"
        );
        let updated: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(update_sql))
            .bind(uuid_text(collection_id))
            .bind(date_text(date))
            .bind(by)
            .bind(budget)
            .fetch_optional(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;

        match updated {
            Some((used_after,)) => Ok(BudgetConsumption {
                allowed: true,
                used_after,
            }),
            None => {
                let select_sql = format!(
                    "SELECT {column} FROM discovery_daily_usage \
                     WHERE collection_id = ? AND usage_date = ?"
                );
                let (used_after,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(select_sql))
                    .bind(uuid_text(collection_id))
                    .bind(date_text(date))
                    .fetch_one(self.conn().await?.as_mut())
                    .await
                    .map_err(map_sqlx)?;
                Ok(BudgetConsumption {
                    allowed: false,
                    used_after,
                })
            }
        }
    }

    /// 寫入 raw_evidence 列與 `raw_evidence_collections` 關聯。呼叫端必須保證
    /// 已經在交易裡（或 `collection_ids` 為空，沒有半套狀態可寫）。
    async fn insert_raw_evidence_and_links(
        &self,
        evidence: &RawEvidence,
        collection_ids: &[CollectionId],
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO raw_evidence (
                id, source_id, connector_id, external_id, source_url, retrieved_at,
                content_type, mime_type, content_length, sha256, storage_path, http_status,
                http_headers, metadata, collector_version
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            "#,
        )
        .bind(uuid_text(evidence.id))
        .bind(uuid_text(evidence.source_id))
        .bind(uuid_text(evidence.connector_id))
        .bind(&evidence.external_id)
        .bind(&evidence.source_url)
        .bind(rfc3339(evidence.retrieved_at))
        .bind(&evidence.content_type)
        .bind(&evidence.mime_type)
        .bind(evidence.content_length)
        .bind(&evidence.sha256)
        .bind(&evidence.storage_path)
        .bind(evidence.http_status.map(i64::from))
        .bind(json_text(&evidence.http_headers))
        .bind(json_text(&evidence.metadata))
        .bind(&evidence.collector_version)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        for collection_id in collection_ids {
            self.link(
                "INSERT INTO raw_evidence_collections (raw_evidence_id, collection_id) \
                 VALUES (?, ?) ON CONFLICT DO NOTHING",
                evidence.id,
                *collection_id,
            )
            .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl HealthProvider for SqliteEmbeddedStore {
    async fn health(&self) -> Result<StorageHealth, StorageError> {
        let (one,): (i64,) = sqlx::query_as("SELECT 1")
            .fetch_one(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        if one != 1 {
            return Ok(StorageHealth::down("sqlite", "SELECT 1 沒有回 1"));
        }
        Ok(
            StorageHealth::ok("sqlite", "SELECT 1 成功").with_details(serde_json::json!({
                "path": self.path.display().to_string(),
            })),
        )
    }
}

impl StorageAdapter for SqliteEmbeddedStore {
    fn descriptor(&self) -> CapabilityDescriptor {
        CapabilityDescriptor::new(
            "sqlite",
            env!("CARGO_PKG_VERSION"),
            &["embedded", "relational", "transactional", "event_outbox"],
        )
        .with_feature("json", Value::Bool(true))
        .with_feature("high_concurrent_write", Value::Bool(false))
        .with_feature("bulk_write", Value::Bool(true))
        .with_feature("transactions", Value::Bool(true))
    }
}

#[async_trait]
impl EmbeddedStore for SqliteEmbeddedStore {
    fn database_path(&self) -> &Path {
        &self.path
    }
}

#[async_trait]
impl TransactionalStore for SqliteEmbeddedStore {
    /// ⚠️ **SQLite 只有一個寫入者。** 交易一旦寫入就握著整個資料庫的寫鎖，
    /// 其他連線的寫入會等到 `busy_timeout`（5 秒）後失敗。
    /// WAL 模式下讀取不受影響（讀到的是交易開始前的快照）。
    /// 所以交易要短——不要在交易裡做網路 I/O 或呼叫模型。
    ///
    /// 用 `BEGIN IMMEDIATE`（開頭就拿寫鎖）而不是預設的 deferred：deferred 交易「先讀後寫」在
    /// WAL 多連線下，升級寫鎖時若別的連線已經 commit 過，會**立刻**回 SQLITE_BUSY（code 5），
    /// busy_timeout 不涵蓋這種 snapshot 升級失敗。2026-12-08 實測（ADR-016 D9 M4-2）：
    /// `assert_chunk_entity_concurrent_in_tx`（3 個 writer 走 `tx.chunk_entities()`）在 deferred 下
    /// 3/3 次約 0.4 秒就回 `database is locked`；改 IMMEDIATE 後 3/3 通過。
    /// 這個 trait 的交易都是為了「多筆寫入一起成功」，開頭拿寫鎖不會讓唯讀路徑變慢（唯讀不開交易）。
    async fn begin(&self) -> Result<Box<dyn Transaction>, StorageError> {
        if self.tx.is_some() {
            // 理由同 storage-postgres：巢狀交易的語意沒定義，先擋掉。
            return Err(StorageError::UnsupportedCapability {
                backend: "sqlite",
                capability: "nested_transaction",
            });
        }
        let tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(map_sqlx)?;
        Ok(Box::new(SqliteTransaction {
            store: SqliteEmbeddedStore {
                pool: self.pool.clone(),
                path: self.path.clone(),
                tx: Some(std::sync::Arc::new(tokio::sync::Mutex::new(tx))),
            },
        }))
    }
}

/// 一條進行中的 SQLite 交易。沒有 commit 就 drop 會回滾（sqlx `Transaction::drop`）。
pub struct SqliteTransaction {
    store: SqliteEmbeddedStore,
}

impl std::fmt::Debug for SqliteTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteTransaction").finish_non_exhaustive()
    }
}

impl SqliteTransaction {
    fn into_inner(self) -> Result<sqlx::Transaction<'static, sqlx::Sqlite>, StorageError> {
        let arc = self.store.tx.ok_or_else(|| StorageError::Unknown {
            backend: "sqlite",
            message: "交易 handle 沒有帶交易連線。這是 adapter 內部錯誤，請回報".into(),
        })?;
        std::sync::Arc::try_unwrap(arc)
            .map(tokio::sync::Mutex::into_inner)
            .map_err(|_| StorageError::Unknown {
                backend: "sqlite",
                message: "交易仍被其他 handle 持有，無法結束。請確認沒有把交易 handle 複製出去"
                    .into(),
            })
    }
}

#[async_trait]
impl Transaction for SqliteTransaction {
    fn store(&self) -> &dyn RelationalStore {
        &self.store
    }

    fn outbox(&self) -> &dyn EventOutboxStore {
        &self.store
    }

    fn chunk_entities(&self) -> &dyn ChunkEntityStore {
        &self.store
    }

    async fn commit(self: Box<Self>) -> Result<(), StorageError> {
        (*self).into_inner()?.commit().await.map_err(map_sqlx)
    }

    async fn rollback(self: Box<Self>) -> Result<(), StorageError> {
        (*self).into_inner()?.rollback().await.map_err(map_sqlx)
    }
}

#[async_trait]
impl RelationalStore for SqliteEmbeddedStore {
    async fn put_source(&self, source: &Source) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO sources (
                id, name, source_type, platform, base_url, description, language, country,
                enabled, collection_policy, created_at, updated_at, last_seen
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                name = excluded.name,
                source_type = excluded.source_type,
                platform = excluded.platform,
                base_url = excluded.base_url,
                description = excluded.description,
                language = excluded.language,
                country = excluded.country,
                enabled = excluded.enabled,
                collection_policy = excluded.collection_policy,
                created_at = excluded.created_at,
                updated_at = excluded.updated_at,
                last_seen = excluded.last_seen
            "#,
        )
        .bind(uuid_text(source.id))
        .bind(&source.name)
        .bind(encode_enum(&source.source_type)?)
        .bind(&source.platform)
        .bind(&source.base_url)
        .bind(&source.description)
        .bind(&source.language)
        .bind(&source.country)
        .bind(bool_int(source.enabled))
        .bind(json_text(&source.collection_policy))
        .bind(rfc3339(source.created_at))
        .bind(rfc3339(source.updated_at))
        .bind(opt_rfc3339(source.last_seen))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_source(&self, id: SourceId) -> Result<Option<Source>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM sources WHERE id = ?", id, mapping::source)
            .await
    }

    async fn delete_source(&self, id: SourceId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM sources WHERE id = ?", id).await
    }

    async fn list_sources(
        &self,
        after: Option<SourceId>,
        limit: u32,
    ) -> Result<Vec<Source>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM sources
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::source).collect()
    }

    async fn put_network_rule(&self, rule: &NetworkRule) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO source_network_rules (
                id, source_id, cidr_or_host, ports, reason, approved_by,
                expires_at, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                source_id = excluded.source_id,
                cidr_or_host = excluded.cidr_or_host,
                ports = excluded.ports,
                reason = excluded.reason,
                approved_by = excluded.approved_by,
                expires_at = excluded.expires_at,
                created_at = excluded.created_at,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(uuid_text(rule.id))
        .bind(uuid_text(rule.source_id))
        .bind(&rule.cidr_or_host)
        .bind(ports_text(rule.ports.as_deref())?)
        .bind(&rule.reason)
        .bind(&rule.approved_by)
        .bind(opt_rfc3339(rule.expires_at))
        .bind(rfc3339(rule.created_at))
        .bind(rfc3339(rule.updated_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_network_rule(
        &self,
        id: NetworkRuleId,
    ) -> Result<Option<NetworkRule>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM source_network_rules WHERE id = ?",
            id,
            mapping::network_rule,
        )
        .await
    }

    async fn list_network_rules(
        &self,
        source_id: SourceId,
    ) -> Result<Vec<NetworkRule>, StorageError> {
        let rows = sqlx::query(
            "SELECT * FROM source_network_rules WHERE source_id = ? ORDER BY created_at, id",
        )
        .bind(uuid_text(source_id))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::network_rule).collect()
    }

    async fn delete_network_rule(&self, id: NetworkRuleId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM source_network_rules WHERE id = ?", id)
            .await
    }

    async fn put_connector(&self, connector: &Connector) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO connectors (
                id, source_id, name, "type", version, enabled, configuration, credential_reference,
                schedule, rate_limit, timeout, proxy_reference, checkpoint, last_run, last_success,
                status, error_count
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                source_id = excluded.source_id,
                name = excluded.name,
                "type" = excluded."type",
                version = excluded.version,
                enabled = excluded.enabled,
                configuration = excluded.configuration,
                credential_reference = excluded.credential_reference,
                schedule = excluded.schedule,
                rate_limit = excluded.rate_limit,
                timeout = excluded.timeout,
                proxy_reference = excluded.proxy_reference,
                checkpoint = excluded.checkpoint,
                last_run = excluded.last_run,
                last_success = excluded.last_success,
                status = excluded.status,
                error_count = excluded.error_count
            "#,
        )
        .bind(uuid_text(connector.id))
        .bind(uuid_text(connector.source_id))
        .bind(&connector.name)
        .bind(&connector.connector_type)
        .bind(&connector.version)
        .bind(bool_int(connector.enabled))
        .bind(json_text(&connector.configuration))
        .bind(&connector.credential_reference)
        .bind(&connector.schedule)
        .bind(json_text(&connector.rate_limit))
        .bind(json_text(&connector.timeout))
        .bind(&connector.proxy_reference)
        .bind(json_text(&connector.checkpoint))
        .bind(opt_rfc3339(connector.last_run))
        .bind(opt_rfc3339(connector.last_success))
        .bind(&connector.status)
        .bind(i64::from(connector.error_count))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_connector(&self, id: ConnectorId) -> Result<Option<Connector>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM connectors WHERE id = ?",
            id,
            mapping::connector,
        )
        .await
    }

    async fn delete_connector(&self, id: ConnectorId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM connectors WHERE id = ?", id)
            .await
    }

    async fn list_enabled_connectors(&self) -> Result<Vec<Connector>, StorageError> {
        let rows = sqlx::query("SELECT * FROM connectors WHERE enabled = 1 ORDER BY id")
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        rows.iter().map(mapping::connector).collect()
    }

    async fn list_connectors(
        &self,
        after: Option<ConnectorId>,
        limit: u32,
    ) -> Result<Vec<Connector>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM connectors
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::connector).collect()
    }

    async fn list_connectors_by_enabled(
        &self,
        enabled: Option<bool>,
        after: Option<ConnectorId>,
        limit: u32,
    ) -> Result<Vec<Connector>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM connectors
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR enabled = ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(enabled.map(bool_int))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::connector).collect()
    }

    async fn update_connector_run_state(
        &self,
        id: ConnectorId,
        update: &ConnectorRunStateUpdate,
    ) -> Result<bool, StorageError> {
        update.validate()?;
        let (mode, checkpoint) = update.checkpoint_sql_parts();
        let checkpoint_text = checkpoint.map(json_text);
        let result = sqlx::query(
            r#"
            UPDATE connectors SET
                status = COALESCE(?2, status),
                last_run = COALESCE(?3, last_run),
                last_success = COALESCE(?4, last_success),
                error_count = COALESCE(?5, error_count),
                checkpoint = CASE ?6
                    WHEN 'replace' THEN ?7
                    WHEN 'merge' THEN json_patch(
                        CASE
                            WHEN json_valid(checkpoint)
                                 AND json_type(checkpoint) = 'object'
                                THEN checkpoint
                            ELSE '{}'
                        END,
                        COALESCE(?7, '{}')
                    )
                    ELSE checkpoint
                END
            WHERE id = ?1
            "#,
        )
        .bind(uuid_text(id))
        .bind(update.status.as_deref())
        .bind(opt_rfc3339(update.last_run))
        .bind(opt_rfc3339(update.last_success))
        .bind(update.error_count.map(i64::from))
        .bind(mode)
        .bind(checkpoint_text)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn put_collection(&self, collection: &Collection) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO collections (
                id, workspace_id, name, description, status, priority, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                workspace_id = excluded.workspace_id,
                name = excluded.name,
                description = excluded.description,
                status = excluded.status,
                priority = excluded.priority,
                created_at = excluded.created_at,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(uuid_text(collection.id))
        .bind(opt_uuid_text(collection.workspace_id))
        .bind(&collection.name)
        .bind(&collection.description)
        .bind(&collection.status)
        .bind(i64::from(collection.priority))
        .bind(rfc3339(collection.created_at))
        .bind(rfc3339(collection.updated_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_collection(&self, id: CollectionId) -> Result<Option<Collection>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM collections WHERE id = ?",
            id,
            mapping::collection,
        )
        .await
    }

    async fn delete_collection(&self, id: CollectionId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM collections WHERE id = ?", id)
            .await
    }

    async fn list_collections(
        &self,
        after: Option<CollectionId>,
        limit: u32,
    ) -> Result<Vec<Collection>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM collections
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::collection).collect()
    }

    async fn link_collection_source(
        &self,
        collection_id: CollectionId,
        source_id: SourceId,
    ) -> Result<(), StorageError> {
        self.link(
            "INSERT INTO collection_sources (collection_id, source_id) VALUES (?, ?) ON CONFLICT DO NOTHING",
            collection_id,
            source_id,
        )
        .await
    }

    async fn link_collection_connector(
        &self,
        collection_id: CollectionId,
        connector_id: ConnectorId,
    ) -> Result<(), StorageError> {
        self.link(
            "INSERT INTO collection_connectors (collection_id, connector_id) VALUES (?, ?) ON CONFLICT DO NOTHING",
            collection_id,
            connector_id,
        )
        .await
    }

    async fn link_collection_object(
        &self,
        collection_id: CollectionId,
        object_id: ObjectId,
    ) -> Result<(), StorageError> {
        self.link(
            "INSERT INTO collection_objects (collection_id, object_id) VALUES (?, ?) ON CONFLICT DO NOTHING",
            collection_id,
            object_id,
        )
        .await
    }

    async fn list_collection_sources(
        &self,
        collection_id: CollectionId,
        limit: u32,
    ) -> Result<Vec<SourceId>, StorageError> {
        self.linked_ids(
            "SELECT source_id AS id FROM collection_sources \
             WHERE collection_id = ?1 ORDER BY source_id ASC LIMIT ?2",
            collection_id,
            limit,
        )
        .await
    }

    async fn list_collection_connectors(
        &self,
        collection_id: CollectionId,
        limit: u32,
    ) -> Result<Vec<ConnectorId>, StorageError> {
        self.linked_ids(
            "SELECT connector_id AS id FROM collection_connectors \
             WHERE collection_id = ?1 ORDER BY connector_id ASC LIMIT ?2",
            collection_id,
            limit,
        )
        .await
    }

    async fn list_collection_objects(
        &self,
        collection_id: CollectionId,
        limit: u32,
    ) -> Result<Vec<ObjectId>, StorageError> {
        self.linked_ids(
            "SELECT object_id AS id FROM collection_objects \
             WHERE collection_id = ?1 ORDER BY object_id ASC LIMIT ?2",
            collection_id,
            limit,
        )
        .await
    }

    async fn list_collections_by_source(
        &self,
        source_id: SourceId,
        limit: u32,
    ) -> Result<Vec<CollectionId>, StorageError> {
        self.linked_ids(
            "SELECT collection_id AS id FROM collection_sources \
             WHERE source_id = ?1 ORDER BY collection_id ASC LIMIT ?2",
            source_id,
            limit,
        )
        .await
    }

    async fn list_collections_by_connector(
        &self,
        connector_id: ConnectorId,
        limit: u32,
    ) -> Result<Vec<CollectionId>, StorageError> {
        self.linked_ids(
            "SELECT collection_id AS id FROM collection_connectors \
             WHERE connector_id = ?1 ORDER BY collection_id ASC LIMIT ?2",
            connector_id,
            limit,
        )
        .await
    }

    async fn list_collections_by_raw_evidence(
        &self,
        raw_evidence_id: RawEvidenceId,
        limit: u32,
    ) -> Result<Vec<CollectionId>, StorageError> {
        self.linked_ids(
            "SELECT collection_id AS id FROM raw_evidence_collections \
             WHERE raw_evidence_id = ?1 ORDER BY collection_id ASC LIMIT ?2",
            raw_evidence_id,
            limit,
        )
        .await
    }

    async fn unlink_collection_source(
        &self,
        collection_id: CollectionId,
        source_id: SourceId,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "DELETE FROM collection_sources WHERE collection_id = ?1 AND source_id = ?2",
        )
        .bind(uuid_text(collection_id))
        .bind(uuid_text(source_id))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn unlink_collection_connector(
        &self,
        collection_id: CollectionId,
        connector_id: ConnectorId,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "DELETE FROM collection_connectors WHERE collection_id = ?1 AND connector_id = ?2",
        )
        .bind(uuid_text(collection_id))
        .bind(uuid_text(connector_id))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn link_collection_members(
        &self,
        collection_id: CollectionId,
        source_ids: &[SourceId],
        connector_ids: &[ConnectorId],
    ) -> Result<(), StorageError> {
        if self.tx.is_some() || source_ids.len() + connector_ids.len() <= 1 {
            // 已在交易裡，或只有一筆（單一 INSERT 本身就是原子的）。
            for source_id in source_ids {
                self.link_collection_source(collection_id, *source_id)
                    .await?;
            }
            for connector_id in connector_ids {
                self.link_collection_connector(collection_id, *connector_id)
                    .await?;
            }
            return Ok(());
        }
        // 理由同 storage-postgres：逐筆寫在中途撞 FK 會留下「掛了一半」。
        let tx = TransactionalStore::begin(self).await?;
        match tx
            .store()
            .link_collection_members(collection_id, source_ids, connector_ids)
            .await
        {
            Ok(()) => tx.commit().await,
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn create_collection_with_members(
        &self,
        collection: &Collection,
        source_ids: &[SourceId],
        connector_ids: &[ConnectorId],
    ) -> Result<(), StorageError> {
        if self.tx.is_some() {
            self.put_collection(collection).await?;
            return self
                .link_collection_members(collection.id, source_ids, connector_ids)
                .await;
        }
        let tx = TransactionalStore::begin(self).await?;
        match tx
            .store()
            .create_collection_with_members(collection, source_ids, connector_ids)
            .await
        {
            Ok(()) => tx.commit().await,
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn insert_raw_evidence(
        &self,
        evidence: &RawEvidence,
        collection_ids: &[CollectionId],
    ) -> Result<(), StorageError> {
        if self.tx.is_some() || collection_ids.is_empty() {
            return self
                .insert_raw_evidence_and_links(evidence, collection_ids)
                .await;
        }
        // 證據與關聯必須同一個交易：分開寫會出現「證據落地、集合歸屬沒寫」的半套狀態。
        // 已經在交易裡（`self.tx`）就直接寫；否則自己開一條。
        let tx = TransactionalStore::begin(self).await?;
        match tx
            .store()
            .insert_raw_evidence(evidence, collection_ids)
            .await
        {
            Ok(()) => tx.commit().await,
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn get_raw_evidence(
        &self,
        id: RawEvidenceId,
    ) -> Result<Option<RawEvidence>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM raw_evidence WHERE id = ?",
            id,
            mapping::raw_evidence,
        )
        .await
    }

    async fn list_raw_evidence(
        &self,
        after: Option<RawEvidenceId>,
        limit: u32,
    ) -> Result<Vec<RawEvidence>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM raw_evidence
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::raw_evidence).collect()
    }

    async fn list_raw_evidence_by_source(
        &self,
        source_id: SourceId,
        after: Option<RawEvidenceId>,
        limit: u32,
    ) -> Result<Vec<RawEvidence>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM raw_evidence
            WHERE source_id = ?1 AND (?2 IS NULL OR id < ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(uuid_text(source_id))
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::raw_evidence).collect()
    }

    async fn put_document(&self, document: &Document) -> Result<(), StorageError> {
        let labels =
            serde_json::to_string(&document.labels).map_err(|err| StorageError::Unknown {
                backend: "sqlite",
                message: format!("序列化 documents.labels 失敗：{err}"),
            })?;
        sqlx::query(
            r#"
            INSERT INTO documents (
                id, object_type, schema_version, title, body, summary, language, author,
                published_at, modified_at, observed_at, collected_at, source_url, canonical_url,
                normalized_content_hash, confidence, labels, attributes,
                external_key, simhash, duplicate_of
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                object_type = excluded.object_type,
                schema_version = excluded.schema_version,
                title = excluded.title,
                body = excluded.body,
                summary = excluded.summary,
                language = excluded.language,
                author = excluded.author,
                published_at = excluded.published_at,
                modified_at = excluded.modified_at,
                observed_at = excluded.observed_at,
                collected_at = excluded.collected_at,
                source_url = excluded.source_url,
                canonical_url = excluded.canonical_url,
                normalized_content_hash = excluded.normalized_content_hash,
                confidence = excluded.confidence,
                labels = excluded.labels,
                attributes = excluded.attributes,
                external_key = excluded.external_key,
                simhash = excluded.simhash,
                duplicate_of = excluded.duplicate_of
            "#,
        )
        .bind(uuid_text(document.id))
        .bind(encode_enum(&document.object_type)?)
        .bind(&document.schema_version)
        .bind(&document.title)
        .bind(&document.body)
        .bind(&document.summary)
        .bind(&document.language)
        .bind(&document.author)
        .bind(opt_rfc3339(document.published_at))
        .bind(opt_rfc3339(document.modified_at))
        .bind(rfc3339(document.observed_at))
        .bind(rfc3339(document.collected_at))
        .bind(&document.source_url)
        .bind(&document.canonical_url)
        .bind(&document.normalized_content_hash)
        .bind(document.confidence)
        .bind(labels)
        .bind(json_text(&document.attributes))
        .bind(&document.external_key)
        .bind(document.simhash)
        .bind(opt_uuid_text(document.duplicate_of))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_document(&self, id: DocumentId) -> Result<Option<Document>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM documents WHERE id = ?",
            id,
            mapping::document,
        )
        .await
    }

    async fn delete_document(&self, id: DocumentId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM documents WHERE id = ?", id)
            .await
    }

    async fn list_documents(
        &self,
        after: Option<DocumentId>,
        limit: u32,
    ) -> Result<Vec<Document>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM documents
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::document).collect()
    }

    async fn list_documents_filtered(
        &self,
        object_type: Option<DocumentType>,
        include_duplicates: bool,
        after: Option<DocumentId>,
        limit: u32,
    ) -> Result<Vec<Document>, StorageError> {
        let object_type = object_type.as_ref().map(encode_enum).transpose()?;
        let rows = sqlx::query(
            r#"
            SELECT * FROM documents
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR object_type = ?2)
              AND (?3 = 1 OR duplicate_of IS NULL)
            ORDER BY id DESC
            LIMIT ?4
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(object_type)
        .bind(bool_int(include_duplicates))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::document).collect()
    }

    async fn put_entity(&self, entity: &Entity) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO entities (
                id, entity_type, name, normalized_name, description, confidence,
                first_seen, last_seen, merged_into, attributes
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                entity_type = excluded.entity_type,
                name = excluded.name,
                normalized_name = excluded.normalized_name,
                description = excluded.description,
                confidence = excluded.confidence,
                first_seen = excluded.first_seen,
                last_seen = excluded.last_seen,
                merged_into = excluded.merged_into,
                attributes = excluded.attributes
            "#,
        )
        .bind(uuid_text(entity.id))
        .bind(encode_enum(&entity.entity_type)?)
        .bind(&entity.name)
        .bind(&entity.normalized_name)
        .bind(&entity.description)
        .bind(entity.confidence)
        .bind(rfc3339(entity.first_seen))
        .bind(rfc3339(entity.last_seen))
        .bind(opt_uuid_text(entity.merged_into))
        .bind(json_text(&entity.attributes))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_entity(&self, id: EntityId) -> Result<Option<Entity>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM entities WHERE id = ?", id, mapping::entity)
            .await
    }

    async fn delete_entity(&self, id: EntityId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM entities WHERE id = ?", id)
            .await
    }

    async fn find_entity_by_normalized_name(
        &self,
        entity_type: EntityType,
        normalized_name: &str,
    ) -> Result<Option<Entity>, StorageError> {
        // 用 `=` 而不是 SQLite 的 NOCASE collation：折疊大小寫是呼叫端的責任
        // （見 trait 說明），在這裡多做一次會讓 SQLite 與 PostgreSQL 的語意分岔。
        let row =
            sqlx::query("SELECT * FROM entities WHERE entity_type = ?1 AND normalized_name = ?2")
                .bind(encode_enum(&entity_type)?)
                .bind(normalized_name)
                .fetch_optional(self.conn().await?.as_mut())
                .await
                .map_err(map_sqlx)?;
        row.as_ref().map(mapping::entity).transpose()
    }

    async fn list_entities(
        &self,
        after: Option<EntityId>,
        limit: u32,
    ) -> Result<Vec<Entity>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM entities
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::entity).collect()
    }

    async fn list_entities_by_type(
        &self,
        entity_type: Option<EntityType>,
        after: Option<EntityId>,
        limit: u32,
    ) -> Result<Vec<Entity>, StorageError> {
        let entity_type = entity_type.as_ref().map(encode_enum).transpose()?;
        let rows = sqlx::query(
            r#"
            SELECT * FROM entities
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR entity_type = ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(entity_type)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::entity).collect()
    }

    async fn put_relationship(&self, relationship: &Relationship) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO relationships (
                id, source_object_id, relationship_type, target_object_id, confidence,
                first_seen, last_seen, evidence_count, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                source_object_id = excluded.source_object_id,
                relationship_type = excluded.relationship_type,
                target_object_id = excluded.target_object_id,
                confidence = excluded.confidence,
                first_seen = excluded.first_seen,
                last_seen = excluded.last_seen,
                evidence_count = excluded.evidence_count,
                created_at = excluded.created_at,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(uuid_text(relationship.id))
        .bind(uuid_text(relationship.source_object_id))
        .bind(encode_enum(&relationship.relationship_type)?)
        .bind(uuid_text(relationship.target_object_id))
        .bind(relationship.confidence)
        .bind(rfc3339(relationship.first_seen))
        .bind(rfc3339(relationship.last_seen))
        .bind(i64::from(relationship.evidence_count))
        .bind(rfc3339(relationship.created_at))
        .bind(rfc3339(relationship.updated_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_relationship(
        &self,
        id: RelationshipId,
    ) -> Result<Option<Relationship>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM relationships WHERE id = ?",
            id,
            mapping::relationship,
        )
        .await
    }

    async fn delete_relationship(&self, id: RelationshipId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM relationships WHERE id = ?", id)
            .await
    }

    async fn list_relationships_by_object(
        &self,
        object_id: ObjectId,
        limit: u32,
    ) -> Result<Vec<Relationship>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM relationships
            WHERE source_object_id = ?1 OR target_object_id = ?1
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(uuid_text(object_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::relationship).collect()
    }

    async fn list_relationships(
        &self,
        after: Option<RelationshipId>,
        limit: u32,
    ) -> Result<Vec<Relationship>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM relationships
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::relationship).collect()
    }

    async fn list_relationships_by_type(
        &self,
        relationship_type: Option<RelationshipType>,
        after: Option<RelationshipId>,
        limit: u32,
    ) -> Result<Vec<Relationship>, StorageError> {
        let relationship_type = relationship_type.as_ref().map(encode_enum).transpose()?;
        let rows = sqlx::query(
            r#"
            SELECT * FROM relationships
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR relationship_type = ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(relationship_type)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::relationship).collect()
    }

    async fn put_relationship_evidence(
        &self,
        evidence: &RelationshipEvidence,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO relationship_evidence (
                id, relationship_id, object_id, raw_evidence_id, excerpt, confidence, created_at
            ) VALUES (?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                relationship_id = excluded.relationship_id,
                object_id = excluded.object_id,
                raw_evidence_id = excluded.raw_evidence_id,
                excerpt = excluded.excerpt,
                confidence = excluded.confidence,
                created_at = excluded.created_at
            "#,
        )
        .bind(uuid_text(evidence.id))
        .bind(uuid_text(evidence.relationship_id))
        .bind(uuid_text(evidence.object_id))
        .bind(opt_uuid_text(evidence.raw_evidence_id))
        .bind(&evidence.excerpt)
        .bind(evidence.confidence)
        .bind(rfc3339(evidence.created_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_relationship_evidence(
        &self,
        id: RelationshipEvidenceId,
    ) -> Result<Option<RelationshipEvidence>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM relationship_evidence WHERE id = ?",
            id,
            mapping::relationship_evidence,
        )
        .await
    }

    async fn list_relationship_evidence(
        &self,
        relationship_id: RelationshipId,
        limit: u32,
    ) -> Result<Vec<RelationshipEvidence>, StorageError> {
        // created_at 是 RFC 3339 TEXT，在 SQLite 上按字串排序。同一個 UTC 位移下
        // RFC 3339 的字典序等同時間序，而本 schema 寫入時一律是 `Z`（見 rfc3339()），
        // 所以排序結果與 PostgreSQL 的 TIMESTAMPTZ 一致。
        let rows = sqlx::query(
            r#"
            SELECT * FROM relationship_evidence
            WHERE relationship_id = ?1
            ORDER BY created_at ASC, id ASC
            LIMIT ?2
            "#,
        )
        .bind(uuid_text(relationship_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::relationship_evidence).collect()
    }

    async fn put_event(&self, event: &Event) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO events (
                id, event_type, title, description, start_time, end_time, confidence,
                status, attributes, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                event_type = excluded.event_type,
                title = excluded.title,
                description = excluded.description,
                start_time = excluded.start_time,
                end_time = excluded.end_time,
                confidence = excluded.confidence,
                status = excluded.status,
                attributes = excluded.attributes,
                created_at = excluded.created_at,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(uuid_text(event.id))
        .bind(&event.event_type)
        .bind(&event.title)
        .bind(&event.description)
        .bind(opt_rfc3339(event.start_time))
        .bind(opt_rfc3339(event.end_time))
        .bind(event.confidence)
        .bind(&event.status)
        .bind(json_text(&event.attributes))
        .bind(rfc3339(event.created_at))
        .bind(rfc3339(event.updated_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_event(&self, id: EventId) -> Result<Option<Event>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM events WHERE id = ?", id, mapping::event)
            .await
    }

    async fn delete_event(&self, id: EventId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM events WHERE id = ?", id).await
    }

    async fn list_events(
        &self,
        after: Option<EventId>,
        limit: u32,
    ) -> Result<Vec<Event>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM events
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::event).collect()
    }

    async fn put_provenance(&self, provenance: &Provenance) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO provenance (
                id, subject_id, action, parent_id, raw_evidence_id, processor,
                processor_version, timestamp, metadata
            ) VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                subject_id = excluded.subject_id,
                action = excluded.action,
                parent_id = excluded.parent_id,
                raw_evidence_id = excluded.raw_evidence_id,
                processor = excluded.processor,
                processor_version = excluded.processor_version,
                timestamp = excluded.timestamp,
                metadata = excluded.metadata
            "#,
        )
        .bind(uuid_text(provenance.id))
        .bind(uuid_text(provenance.subject_id))
        .bind(&provenance.action)
        .bind(opt_uuid_text(provenance.parent_id))
        .bind(opt_uuid_text(provenance.raw_evidence_id))
        .bind(&provenance.processor)
        .bind(&provenance.processor_version)
        .bind(rfc3339(provenance.timestamp))
        .bind(json_text(&provenance.metadata))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_provenance(&self, id: ProvenanceId) -> Result<Option<Provenance>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM provenance WHERE id = ?",
            id,
            mapping::provenance,
        )
        .await
    }

    async fn list_provenance_by_raw_evidence(
        &self,
        raw_evidence_id: RawEvidenceId,
    ) -> Result<Vec<Provenance>, StorageError> {
        let rows = sqlx::query(
            "SELECT * FROM provenance WHERE raw_evidence_id = ? ORDER BY timestamp, id",
        )
        .bind(uuid_text(raw_evidence_id))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::provenance).collect()
    }

    async fn list_provenance_by_subject(
        &self,
        subject_id: ObjectId,
    ) -> Result<Vec<Provenance>, StorageError> {
        let rows =
            sqlx::query("SELECT * FROM provenance WHERE subject_id = ? ORDER BY timestamp, id")
                .bind(uuid_text(subject_id))
                .fetch_all(self.conn().await?.as_mut())
                .await
                .map_err(map_sqlx)?;
        rows.iter().map(mapping::provenance).collect()
    }

    async fn put_job(&self, job: &Job) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO jobs (
                id, "type", status, correlation_id, created_at, started_at, completed_at,
                retry_count, error, parameters
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                "type" = excluded."type",
                status = excluded.status,
                correlation_id = excluded.correlation_id,
                created_at = excluded.created_at,
                started_at = excluded.started_at,
                completed_at = excluded.completed_at,
                retry_count = excluded.retry_count,
                error = excluded.error,
                parameters = excluded.parameters
            "#,
        )
        .bind(uuid_text(job.id))
        .bind(&job.job_type)
        .bind(encode_enum(&job.status)?)
        .bind(opt_uuid_text(job.correlation_id))
        .bind(rfc3339(job.created_at))
        .bind(opt_rfc3339(job.started_at))
        .bind(opt_rfc3339(job.completed_at))
        .bind(i64::from(job.retry_count))
        .bind(&job.error)
        .bind(opt_json_text(&job.parameters))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_job(&self, id: JobId) -> Result<Option<Job>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM jobs WHERE id = ?", id, mapping::job)
            .await
    }

    async fn delete_job(&self, id: JobId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM jobs WHERE id = ?", id).await
    }

    async fn list_jobs(&self, after: Option<JobId>, limit: u32) -> Result<Vec<Job>, StorageError> {
        let limit = i64::from(limit.clamp(1, 100));
        let after_text = after.map(|id| id.to_string());
        let rows = sqlx::query(
            r#"
            SELECT * FROM jobs
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(after_text)
        .bind(limit)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::job).collect()
    }

    async fn list_jobs_by_status(
        &self,
        status: JobStatus,
        after: Option<JobId>,
        limit: u32,
    ) -> Result<Vec<Job>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM jobs
            WHERE status = ?1 AND (?2 IS NULL OR id < ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(encode_enum(&status)?)
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::job).collect()
    }

    async fn list_jobs_by_status_and_type(
        &self,
        status: JobStatus,
        job_type: &str,
        after: Option<JobId>,
        limit: u32,
    ) -> Result<Vec<Job>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM jobs
            WHERE status = ?1 AND type = ?2 AND (?3 IS NULL OR id < ?3)
            ORDER BY id DESC
            LIMIT ?4
            "#,
        )
        .bind(encode_enum(&status)?)
        .bind(job_type)
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::job).collect()
    }

    async fn purge_jobs(&self, filter: &JobPurgeFilter) -> Result<u64, StorageError> {
        filter.validate()?;
        let statuses = filter.encoded_statuses()?;
        let statuses_json =
            serde_json::to_string(&statuses).map_err(|err| StorageError::Unknown {
                backend: "sqlite",
                message: format!("序列化 purge statuses 失敗：{err}"),
            })?;
        let result = sqlx::query(
            r#"
            DELETE FROM jobs
            WHERE id IN (
                SELECT id FROM jobs
                WHERE type = ?1
                  AND status IN (SELECT value FROM json_each(?2))
                  AND completed_at IS NOT NULL
                  AND completed_at < ?3
                ORDER BY completed_at
                LIMIT ?4
            )
            "#,
        )
        .bind(&filter.job_type)
        .bind(statuses_json)
        .bind(rfc3339(filter.older_than))
        .bind(i64::from(filter.limit))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected())
    }

    async fn count_purgeable_jobs(&self, filter: &JobPurgeFilter) -> Result<u64, StorageError> {
        filter.validate_scope()?;
        let statuses = filter.encoded_statuses()?;
        let statuses_json =
            serde_json::to_string(&statuses).map_err(|err| StorageError::Unknown {
                backend: "sqlite",
                message: format!("序列化 purge statuses 失敗：{err}"),
            })?;
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*) FROM jobs
            WHERE type = ?1
              AND status IN (SELECT value FROM json_each(?2))
              AND completed_at IS NOT NULL
              AND completed_at < ?3
            "#,
        )
        .bind(&filter.job_type)
        .bind(statuses_json)
        .bind(rfc3339(filter.older_than))
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    async fn reclaim_orphan_collect_runs(
        &self,
        now: DateTime<Utc>,
    ) -> Result<(u64, u64), StorageError> {
        let failed = encode_enum(&JobStatus::Failed)?;
        let running = encode_enum(&JobStatus::Running)?;
        let jobs = sqlx::query(
            r#"
            UPDATE jobs
            SET status = ?1, completed_at = ?2, error = ?3
            WHERE type = 'collect' AND status = ?4
            "#,
        )
        .bind(&failed)
        .bind(rfc3339(now))
        .bind(RECLAIM_ORPHAN_COLLECT_JOB_ERROR)
        .bind(&running)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;

        let connectors = sqlx::query(
            r#"
            UPDATE connectors
            SET status = 'idle'
            WHERE status = 'running'
            "#,
        )
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;

        Ok((jobs.rows_affected(), connectors.rows_affected()))
    }

    async fn reclaim_orphan_jobs(
        &self,
        job_types: &[&str],
        now: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        if job_types.is_empty() {
            return Ok(0);
        }
        let failed = encode_enum(&JobStatus::Failed)?;
        let running = encode_enum(&JobStatus::Running)?;
        let types =
            serde_json::to_string(job_types).map_err(|err| StorageError::Configuration {
                message: format!("job_types 無法序列化：{err}"),
            })?;
        let result = sqlx::query(
            r#"
            UPDATE jobs
            SET status = ?1, completed_at = ?2, error = ?3
            WHERE type IN (SELECT value FROM json_each(?4)) AND status = ?5
            "#,
        )
        .bind(&failed)
        .bind(rfc3339(now))
        .bind(RECLAIM_ORPHAN_JOB_ERROR)
        .bind(&types)
        .bind(&running)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected())
    }

    async fn find_document_ids_by_external_key(
        &self,
        external_key: &str,
        before: DocumentId,
        limit: u32,
    ) -> Result<Vec<DocumentId>, StorageError> {
        self.dedup_candidate_ids(
            r#"
            SELECT id FROM documents
            WHERE external_key = ?1 AND id < ?2
            ORDER BY id ASC
            LIMIT ?3
            "#,
            external_key,
            before,
            limit,
        )
        .await
    }

    async fn find_document_ids_by_canonical_url(
        &self,
        canonical_url: &str,
        before: DocumentId,
        limit: u32,
    ) -> Result<Vec<DocumentId>, StorageError> {
        self.dedup_candidate_ids(
            r#"
            SELECT id FROM documents
            WHERE canonical_url = ?1 AND id < ?2
            ORDER BY id ASC
            LIMIT ?3
            "#,
            canonical_url,
            before,
            limit,
        )
        .await
    }

    async fn find_document_ids_by_content_hash(
        &self,
        content_hash: &str,
        before: DocumentId,
        limit: u32,
    ) -> Result<Vec<DocumentId>, StorageError> {
        self.dedup_candidate_ids(
            r#"
            SELECT id FROM documents
            WHERE normalized_content_hash = ?1 AND id < ?2
            ORDER BY id ASC
            LIMIT ?3
            "#,
            content_hash,
            before,
            limit,
        )
        .await
    }

    async fn find_simhash_candidates(
        &self,
        fingerprint: i64,
        max_distance: u32,
        before: DocumentId,
        scan_limit: u32,
    ) -> Result<Vec<SimhashCandidate>, StorageError> {
        // SQLite 沒有 popcount，也沒有整數 XOR 運算子（`#` 是 Postgres 專有，SQLite 連
        // `^` 都沒有），所以距離無法在 SQL 裡算。改成：用跟 Postgres 完全相同的
        // 「最近 scan_limit 筆」界線把掃描範圍夾住，取回 (id, simhash) 兩欄後在程式端
        // 算 Hamming 距離。對外行為與 Postgres 一致，代價是多搬 scan_limit 筆
        // 16 bytes 的資料——SQLite 是 embedded 角色，不是高併發 canonical，可以接受。
        let rows = sqlx::query(
            r#"
            SELECT id, simhash FROM documents
            WHERE simhash IS NOT NULL AND id < ?1
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(uuid_text(before))
        .bind(clamp_scan_limit(scan_limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;

        let mut hits = Vec::new();
        for row in &rows {
            let candidate = mapping::simhash_candidate(row)?;
            if hamming_distance(candidate.simhash, fingerprint) <= max_distance {
                hits.push(candidate);
            }
        }
        // 契約是依 id 升序（最舊在前）；上面為了夾住掃描範圍必須用 DESC。
        hits.sort_by_key(|c| c.id);
        Ok(hits)
    }

    async fn put_duplicate_group(&self, group: &DuplicateGroup) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO duplicate_groups (
                id, canonical_object_id, member_object_id, member_raw_evidence_id,
                method, similarity, first_seen, model
            ) VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                canonical_object_id = excluded.canonical_object_id,
                member_object_id = excluded.member_object_id,
                member_raw_evidence_id = excluded.member_raw_evidence_id,
                method = excluded.method,
                similarity = excluded.similarity,
                first_seen = excluded.first_seen,
                model = excluded.model
            "#,
        )
        .bind(uuid_text(group.id))
        .bind(uuid_text(group.canonical_object_id))
        .bind(opt_uuid_text(group.member_object_id))
        .bind(opt_uuid_text(group.member_raw_evidence_id))
        .bind(&group.method)
        .bind(group.similarity)
        .bind(rfc3339(group.first_seen))
        .bind(&group.model)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_duplicate_group(
        &self,
        id: DuplicateGroupId,
    ) -> Result<Option<DuplicateGroup>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM duplicate_groups WHERE id = ?",
            id,
            mapping::duplicate_group,
        )
        .await
    }

    async fn get_duplicate_group_by_member(
        &self,
        member_object_id: ObjectId,
    ) -> Result<Option<DuplicateGroup>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM duplicate_groups WHERE member_object_id = ?",
            member_object_id,
            mapping::duplicate_group,
        )
        .await
    }

    async fn list_duplicate_groups_by_canonical(
        &self,
        canonical_object_id: ObjectId,
        limit: u32,
    ) -> Result<Vec<DuplicateGroup>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM duplicate_groups
            WHERE canonical_object_id = ?1
            ORDER BY first_seen ASC, id ASC
            LIMIT ?2
            "#,
        )
        .bind(uuid_text(canonical_object_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::duplicate_group).collect()
    }

    async fn put_entity_extraction(
        &self,
        extraction: &EntityExtraction,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO entity_extractions (
                id, object_id, entity_id, extractor, extractor_version, confidence,
                text_offset, excerpt
            ) VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                object_id = excluded.object_id,
                entity_id = excluded.entity_id,
                extractor = excluded.extractor,
                extractor_version = excluded.extractor_version,
                confidence = excluded.confidence,
                text_offset = excluded.text_offset,
                excerpt = excluded.excerpt
            "#,
        )
        .bind(uuid_text(extraction.id))
        .bind(uuid_text(extraction.object_id))
        .bind(uuid_text(extraction.entity_id))
        .bind(&extraction.extractor)
        .bind(&extraction.extractor_version)
        .bind(extraction.confidence)
        .bind(extraction.text_offset.map(i64::from))
        .bind(&extraction.excerpt)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_entity_extraction(
        &self,
        id: EntityExtractionId,
    ) -> Result<Option<EntityExtraction>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM entity_extractions WHERE id = ?",
            id,
            mapping::entity_extraction,
        )
        .await
    }

    async fn list_entity_extractions_by_object(
        &self,
        object_id: ObjectId,
        limit: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError> {
        self.entity_extractions(
            "SELECT * FROM entity_extractions WHERE object_id = ?1 ORDER BY id ASC LIMIT ?2",
            object_id,
            limit,
        )
        .await
    }

    async fn list_entity_extractions_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError> {
        self.entity_extractions(
            "SELECT * FROM entity_extractions WHERE entity_id = ?1 ORDER BY id ASC LIMIT ?2",
            entity_id,
            limit,
        )
        .await
    }

    async fn list_sources_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<SourceId>, StorageError> {
        // 語意與 PostgreSQL 實作相同；SQLite UUID 以 TEXT 存，JOIN／DISTINCT
        // 走字串相等。欄位名對齊 schema：provenance.subject_id／action／
        // raw_evidence_id，action 值是 normalizer 寫入的 'derived_from'。
        let rows = sqlx::query(
            r#"
            SELECT DISTINCT re.source_id
            FROM entity_extractions ee
            JOIN provenance p ON p.subject_id = ee.object_id AND p.action = 'derived_from'
            JOIN raw_evidence re ON re.id = p.raw_evidence_id
            WHERE ee.entity_id = ?1
            ORDER BY re.source_id
            LIMIT ?2
            "#,
        )
        .bind(uuid_text(entity_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| mapping::uuid_column(row, "source_id"))
            .collect()
    }

    // ===== V0.2 =====

    async fn put_entity_alias(&self, alias: &EntityAlias) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO entity_aliases (
                id, entity_id, alias, alias_type, source_id, confidence, first_seen, last_seen
            ) VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                entity_id = excluded.entity_id,
                alias = excluded.alias,
                alias_type = excluded.alias_type,
                source_id = excluded.source_id,
                confidence = excluded.confidence,
                first_seen = excluded.first_seen,
                last_seen = excluded.last_seen
            "#,
        )
        .bind(uuid_text(alias.id))
        .bind(uuid_text(alias.entity_id))
        .bind(&alias.alias)
        .bind(&alias.alias_type)
        .bind(opt_uuid_text(alias.source_id))
        .bind(alias.confidence)
        .bind(rfc3339(alias.first_seen))
        .bind(rfc3339(alias.last_seen))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_entity_alias(
        &self,
        id: EntityAliasId,
    ) -> Result<Option<EntityAlias>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM entity_aliases WHERE id = ?",
            id,
            mapping::entity_alias,
        )
        .await
    }

    async fn list_entity_aliases_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityAlias>, StorageError> {
        let rows = sqlx::query(
            "SELECT * FROM entity_aliases WHERE entity_id = ?1 ORDER BY id ASC LIMIT ?2",
        )
        .bind(uuid_text(entity_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::entity_alias).collect()
    }

    async fn find_entity_aliases_by_text(
        &self,
        alias: &str,
        limit: u32,
    ) -> Result<Vec<EntityAlias>, StorageError> {
        let rows =
            sqlx::query("SELECT * FROM entity_aliases WHERE alias = ?1 ORDER BY id ASC LIMIT ?2")
                .bind(alias)
                .bind(clamp_limit(limit))
                .fetch_all(self.conn().await?.as_mut())
                .await
                .map_err(map_sqlx)?;
        rows.iter().map(mapping::entity_alias).collect()
    }

    async fn put_entity_identifier(
        &self,
        identifier: &EntityIdentifier,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO entity_identifiers (
                id, entity_id, namespace, value, normalized_value, confidence,
                source_id, first_seen, last_seen
            ) VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                entity_id = excluded.entity_id,
                namespace = excluded.namespace,
                value = excluded.value,
                normalized_value = excluded.normalized_value,
                confidence = excluded.confidence,
                source_id = excluded.source_id,
                first_seen = excluded.first_seen,
                last_seen = excluded.last_seen
            "#,
        )
        .bind(uuid_text(identifier.id))
        .bind(uuid_text(identifier.entity_id))
        .bind(&identifier.namespace)
        .bind(&identifier.value)
        .bind(&identifier.normalized_value)
        .bind(identifier.confidence)
        .bind(opt_uuid_text(identifier.source_id))
        .bind(rfc3339(identifier.first_seen))
        .bind(rfc3339(identifier.last_seen))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_entity_identifier(
        &self,
        id: EntityIdentifierId,
    ) -> Result<Option<EntityIdentifier>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM entity_identifiers WHERE id = ?",
            id,
            mapping::entity_identifier,
        )
        .await
    }

    async fn list_entity_identifiers_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<EntityIdentifier>, StorageError> {
        let rows = sqlx::query(
            "SELECT * FROM entity_identifiers WHERE entity_id = ?1 ORDER BY id ASC LIMIT ?2",
        )
        .bind(uuid_text(entity_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::entity_identifier).collect()
    }

    async fn find_entity_identifier_owner(
        &self,
        namespace: &str,
        normalized_value: &str,
    ) -> Result<Option<EntityIdentifier>, StorageError> {
        // `fetch_optional_mapped` 只綁一個 UUID 主鍵；這條走自然鍵兩欄字串，
        // 寫法同 `find_entity_by_normalized_name`。
        let row = sqlx::query(
            "SELECT * FROM entity_identifiers WHERE namespace = ?1 AND normalized_value = ?2",
        )
        .bind(namespace)
        .bind(normalized_value)
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.as_ref().map(mapping::entity_identifier).transpose()
    }

    async fn find_entity_identifiers_by_normalized_value(
        &self,
        normalized_value: &str,
        limit: u32,
    ) -> Result<Vec<EntityIdentifier>, StorageError> {
        let rows = sqlx::query(
            "SELECT * FROM entity_identifiers WHERE normalized_value = ?1 ORDER BY id ASC LIMIT ?2",
        )
        .bind(normalized_value)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::entity_identifier).collect()
    }

    async fn put_resolution_candidate(
        &self,
        candidate: &ResolutionCandidate,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO resolution_candidates (
                id, entity_a_id, entity_b_id, score, method, evidence, status,
                created_at, reviewed_at
            ) VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                entity_a_id = excluded.entity_a_id,
                entity_b_id = excluded.entity_b_id,
                score = excluded.score,
                method = excluded.method,
                evidence = excluded.evidence,
                status = excluded.status,
                created_at = excluded.created_at,
                reviewed_at = excluded.reviewed_at
            "#,
        )
        .bind(uuid_text(candidate.id))
        .bind(uuid_text(candidate.entity_a_id))
        .bind(uuid_text(candidate.entity_b_id))
        .bind(candidate.score)
        .bind(&candidate.method)
        .bind(json_text(&candidate.evidence))
        .bind(encode_enum(&candidate.status)?)
        .bind(rfc3339(candidate.created_at))
        .bind(opt_rfc3339(candidate.reviewed_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn upsert_resolution_candidate(
        &self,
        candidate: &ResolutionCandidate,
    ) -> Result<ResolutionCandidate, StorageError> {
        // 語意同 PostgreSQL adapter：只有既有列仍是 pending 才刷新 score／evidence，
        // 已處理的列 WHERE 不成立、RETURNING 回零列，再讀一次既有列。
        let pending = encode_enum(&ResolutionStatus::Pending)?;
        let row = sqlx::query(
            r#"
            INSERT INTO resolution_candidates (
                id, entity_a_id, entity_b_id, score, method, evidence, status,
                created_at, reviewed_at
            ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
            ON CONFLICT (entity_a_id, entity_b_id, method) DO UPDATE SET
                score = excluded.score,
                evidence = excluded.evidence
            WHERE resolution_candidates.status = ?10
            RETURNING *
            "#,
        )
        .bind(uuid_text(candidate.id))
        .bind(uuid_text(candidate.entity_a_id))
        .bind(uuid_text(candidate.entity_b_id))
        .bind(candidate.score)
        .bind(&candidate.method)
        .bind(json_text(&candidate.evidence))
        .bind(encode_enum(&candidate.status)?)
        .bind(rfc3339(candidate.created_at))
        .bind(opt_rfc3339(candidate.reviewed_at))
        .bind(pending)
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        if let Some(row) = row {
            return mapping::resolution_candidate(&row);
        }
        let row = sqlx::query(
            r#"
            SELECT * FROM resolution_candidates
            WHERE entity_a_id = ?1 AND entity_b_id = ?2 AND method = ?3
            "#,
        )
        .bind(uuid_text(candidate.entity_a_id))
        .bind(uuid_text(candidate.entity_b_id))
        .bind(&candidate.method)
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?
        .ok_or_else(|| StorageError::Unknown {
            backend: "sqlite",
            message: format!(
                "upsert resolution_candidate 時 (a,b,method) 衝突但讀不到既有列 \
                 （{}, {}, {}）。可能被並行刪除，請重試",
                candidate.entity_a_id, candidate.entity_b_id, candidate.method
            ),
        })?;
        mapping::resolution_candidate(&row)
    }

    async fn get_resolution_candidate(
        &self,
        id: ResolutionCandidateId,
    ) -> Result<Option<ResolutionCandidate>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM resolution_candidates WHERE id = ?",
            id,
            mapping::resolution_candidate,
        )
        .await
    }

    async fn list_resolution_candidates(
        &self,
        status: Option<ResolutionStatus>,
        method: Option<&str>,
        after: Option<ResolutionCandidateId>,
        limit: u32,
    ) -> Result<Vec<ResolutionCandidate>, StorageError> {
        let status = status.as_ref().map(encode_enum).transpose()?;
        let rows = sqlx::query(
            r#"
            SELECT * FROM resolution_candidates
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR status = ?2)
              AND (?4 IS NULL OR method = ?4)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(status)
        .bind(clamp_limit(limit))
        .bind(method)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::resolution_candidate).collect()
    }

    async fn list_resolution_candidates_by_entity(
        &self,
        entity_id: EntityId,
        status: Option<ResolutionStatus>,
        after: Option<ResolutionCandidateId>,
        limit: u32,
    ) -> Result<Vec<ResolutionCandidate>, StorageError> {
        let status = status.as_ref().map(encode_enum).transpose()?;
        let rows = sqlx::query(
            r#"
            SELECT * FROM resolution_candidates
            WHERE (entity_a_id = ?1 OR entity_b_id = ?1)
              AND (?2 IS NULL OR status = ?2)
              AND (?3 IS NULL OR id < ?3)
            ORDER BY id DESC
            LIMIT ?4
            "#,
        )
        .bind(uuid_text(entity_id))
        .bind(status)
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::resolution_candidate).collect()
    }

    async fn update_resolution_candidate_status(
        &self,
        id: ResolutionCandidateId,
        status: ResolutionStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE resolution_candidates SET status = ?2, reviewed_at = ?3 WHERE id = ?1",
        )
        .bind(uuid_text(id))
        .bind(encode_enum(&status)?)
        .bind(rfc3339(reviewed_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn update_resolution_candidate_status_if(
        &self,
        id: ResolutionCandidateId,
        expected: ResolutionStatus,
        status: ResolutionStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            r#"
            UPDATE resolution_candidates SET status = ?3, reviewed_at = ?4
            WHERE id = ?1 AND status = ?2
            "#,
        )
        .bind(uuid_text(id))
        .bind(encode_enum(&expected)?)
        .bind(encode_enum(&status)?)
        .bind(rfc3339(reviewed_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn update_pending_resolution_candidates_for_pair(
        &self,
        a: EntityId,
        b: EntityId,
        status: ResolutionStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        let (a, b) = ResolutionCandidate::ordered_pair(a, b);
        let result = sqlx::query(
            r#"
            UPDATE resolution_candidates SET status = ?3, reviewed_at = ?4
            WHERE entity_a_id = ?1 AND entity_b_id = ?2 AND status = ?5
            "#,
        )
        .bind(uuid_text(a))
        .bind(uuid_text(b))
        .bind(encode_enum(&status)?)
        .bind(rfc3339(reviewed_at))
        .bind(encode_enum(&ResolutionStatus::Pending)?)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected())
    }

    async fn put_merge_history(&self, history: &MergeHistory) -> Result<(), StorageError> {
        let repointed = serde_json::to_string(&history.repointed_references).map_err(|err| {
            StorageError::Unknown {
                backend: "sqlite",
                message: format!("序列化 merge_history.repointed_references 失敗：{err}"),
            }
        })?;
        let merged_relationships =
            serde_json::to_string(&history.merged_relationships).map_err(|err| {
                StorageError::Unknown {
                    backend: "sqlite",
                    message: format!("序列化 merge_history.merged_relationships 失敗：{err}"),
                }
            })?;
        sqlx::query(
            r#"
            INSERT INTO merge_history (
                id, survivor_id, merged_id, reason, operator, timestamp,
                repointed_references, merged_relationships, undone_at,
                auto_approval_audit
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                survivor_id = excluded.survivor_id,
                merged_id = excluded.merged_id,
                reason = excluded.reason,
                operator = excluded.operator,
                timestamp = excluded.timestamp,
                repointed_references = excluded.repointed_references,
                merged_relationships = excluded.merged_relationships,
                undone_at = excluded.undone_at,
                auto_approval_audit = excluded.auto_approval_audit
            "#,
        )
        .bind(uuid_text(history.id))
        .bind(uuid_text(history.survivor_id))
        .bind(uuid_text(history.merged_id))
        .bind(&history.reason)
        .bind(&history.operator)
        .bind(rfc3339(history.timestamp))
        .bind(repointed)
        .bind(merged_relationships)
        .bind(opt_rfc3339(history.undone_at))
        .bind(opt_json_text(&history.auto_approval_audit))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_merge_history(
        &self,
        id: MergeHistoryId,
    ) -> Result<Option<MergeHistory>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM merge_history WHERE id = ?",
            id,
            mapping::merge_history,
        )
        .await
    }

    async fn list_merge_history_by_entity(
        &self,
        entity_id: EntityId,
        limit: u32,
    ) -> Result<Vec<MergeHistory>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM merge_history
            WHERE survivor_id = ?1 OR merged_id = ?1
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(uuid_text(entity_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::merge_history).collect()
    }

    async fn put_failed_event(&self, event: &FailedEvent) -> Result<FailedEvent, StorageError> {
        // 契約與 PG 相同：自然鍵是 (topic, partition, offset)，衝突時 attempt_count 累加，
        // id / first_seen 保留既有列，回傳實際存下來的那一列。
        // SQLite 從 3.35 起支援 RETURNING，sqlx 內建的版本高於這個門檻。
        let row = sqlx::query(
            r#"
            INSERT INTO failed_events (
                id, topic, partition, "offset", consumer_group, failure_reason,
                attempt_count, envelope, first_seen, last_seen, replayed_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (topic, partition, "offset") DO UPDATE SET
                consumer_group = excluded.consumer_group,
                failure_reason = excluded.failure_reason,
                attempt_count = failed_events.attempt_count + 1,
                envelope = excluded.envelope,
                last_seen = excluded.last_seen,
                replayed_at = excluded.replayed_at
            RETURNING *
            "#,
        )
        .bind(uuid_text(event.id))
        .bind(&event.topic)
        .bind(i64::from(event.partition))
        .bind(event.offset)
        .bind(&event.consumer_group)
        .bind(&event.failure_reason)
        .bind(i64::from(event.attempt_count))
        .bind(json_text(&event.envelope))
        .bind(rfc3339(event.first_seen))
        .bind(rfc3339(event.last_seen))
        .bind(opt_rfc3339(event.replayed_at))
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        mapping::failed_event(&row)
    }

    async fn get_failed_event(
        &self,
        id: FailedEventId,
    ) -> Result<Option<FailedEvent>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM failed_events WHERE id = ?",
            id,
            mapping::failed_event,
        )
        .await
    }

    async fn list_failed_events(
        &self,
        after: Option<FailedEventId>,
        limit: u32,
    ) -> Result<Vec<FailedEvent>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM failed_events
            WHERE (?1 IS NULL OR id < ?1)
            ORDER BY id DESC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::failed_event).collect()
    }

    async fn list_failed_events_filtered(
        &self,
        topic: Option<&str>,
        unreplayed_only: bool,
        after: Option<FailedEventId>,
        limit: u32,
    ) -> Result<Vec<FailedEvent>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM failed_events
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR topic = ?2)
              AND (?3 = 0 OR replayed_at IS NULL)
            ORDER BY id DESC
            LIMIT ?4
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(topic)
        .bind(unreplayed_only)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::failed_event).collect()
    }

    async fn mark_replayed(
        &self,
        id: FailedEventId,
        replayed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query("UPDATE failed_events SET replayed_at = ?2 WHERE id = ?1")
            .bind(uuid_text(id))
            .bind(rfc3339(replayed_at))
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    // ===== V0.2 Phase 3 Step 1：Embedding metadata =====

    async fn put_embedding(&self, embedding: &Embedding) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO embeddings (
                id, target_id, target_type, model, model_version, dimensions,
                content_hash, created_at
            ) VALUES (?,?,?,?,?,?,?,?)
            "#,
        )
        .bind(uuid_text(embedding.id))
        .bind(uuid_text(embedding.target_id))
        .bind(encode_enum(&embedding.target_type)?)
        .bind(&embedding.model)
        .bind(&embedding.model_version)
        .bind(i64::from(embedding.dimensions))
        .bind(&embedding.content_hash)
        .bind(rfc3339(embedding.created_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn find_embedding(
        &self,
        target_id: ObjectId,
        target_type: EmbeddingTarget,
        model: &str,
        content_hash: &str,
    ) -> Result<Option<Embedding>, StorageError> {
        let row = sqlx::query(
            r#"
            SELECT * FROM embeddings
            WHERE target_id = ?1 AND target_type = ?2 AND model = ?3 AND content_hash = ?4
            "#,
        )
        .bind(uuid_text(target_id))
        .bind(encode_enum(&target_type)?)
        .bind(model)
        .bind(content_hash)
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.as_ref().map(mapping::embedding).transpose()
    }

    async fn list_embeddings_by_target(
        &self,
        target_id: ObjectId,
        target_type: EmbeddingTarget,
        limit: u32,
    ) -> Result<Vec<Embedding>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM embeddings
            WHERE target_id = ?1 AND target_type = ?2
            ORDER BY id ASC
            LIMIT ?3
            "#,
        )
        .bind(uuid_text(target_id))
        .bind(encode_enum(&target_type)?)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::embedding).collect()
    }

    async fn put_seed(&self, seed: &Seed) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO seeds (
                id, collection_id, seed_type, value, entity_id, priority, confidence,
                origin, status, depth, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                collection_id = excluded.collection_id,
                seed_type = excluded.seed_type,
                value = excluded.value,
                entity_id = excluded.entity_id,
                priority = excluded.priority,
                confidence = excluded.confidence,
                origin = excluded.origin,
                status = excluded.status,
                depth = excluded.depth,
                created_at = excluded.created_at
            "#,
        )
        .bind(uuid_text(seed.id))
        .bind(opt_uuid_text(seed.collection_id))
        .bind(encode_enum(&seed.seed_type)?)
        .bind(&seed.value)
        .bind(opt_uuid_text(seed.entity_id))
        .bind(seed.priority)
        .bind(seed.confidence)
        .bind(encode_enum(&seed.origin)?)
        .bind(&seed.status)
        .bind(seed.depth)
        .bind(rfc3339(seed.created_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_seed(&self, id: SeedId) -> Result<Option<Seed>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM seeds WHERE id = ?", id, mapping::seed)
            .await
    }

    async fn list_seeds(
        &self,
        status: Option<&str>,
        after: Option<SeedId>,
        limit: u32,
    ) -> Result<Vec<Seed>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM seeds
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR status = ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(status)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::seed).collect()
    }

    async fn list_seeds_by_collection(
        &self,
        collection_id: CollectionId,
        status: Option<&str>,
        after: Option<SeedId>,
        limit: u32,
    ) -> Result<Vec<Seed>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM seeds
            WHERE collection_id = ?1
              AND (?2 IS NULL OR status = ?2)
              AND (?3 IS NULL OR id < ?3)
            ORDER BY id DESC
            LIMIT ?4
            "#,
        )
        .bind(uuid_text(collection_id))
        .bind(status)
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::seed).collect()
    }

    async fn update_seed_status(&self, id: SeedId, status: &str) -> Result<bool, StorageError> {
        let result = sqlx::query("UPDATE seeds SET status = ?2 WHERE id = ?1")
            .bind(uuid_text(id))
            .bind(status)
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn put_candidate(&self, candidate: &Candidate) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO candidates (
                id, candidate_type, value, normalized_value, collection_id, discovered_by,
                discovery_method, confidence, score, status, depth, created_at, reviewed_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                candidate_type = excluded.candidate_type,
                value = excluded.value,
                normalized_value = excluded.normalized_value,
                collection_id = excluded.collection_id,
                discovered_by = excluded.discovered_by,
                discovery_method = excluded.discovery_method,
                confidence = excluded.confidence,
                score = excluded.score,
                status = excluded.status,
                depth = excluded.depth,
                created_at = excluded.created_at,
                reviewed_at = excluded.reviewed_at
            "#,
        )
        .bind(uuid_text(candidate.id))
        .bind(encode_enum(&candidate.candidate_type)?)
        .bind(&candidate.value)
        .bind(&candidate.normalized_value)
        .bind(opt_uuid_text(candidate.collection_id))
        .bind(&candidate.discovered_by)
        .bind(&candidate.discovery_method)
        .bind(candidate.confidence)
        .bind(candidate.score)
        .bind(encode_enum(&candidate.status)?)
        .bind(candidate.depth)
        .bind(rfc3339(candidate.created_at))
        .bind(opt_rfc3339(candidate.reviewed_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_candidate(&self, id: CandidateId) -> Result<Option<Candidate>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM candidates WHERE id = ?",
            id,
            mapping::candidate,
        )
        .await
    }

    async fn list_candidates(
        &self,
        status: Option<CandidateStatus>,
        after: Option<CandidateId>,
        limit: u32,
    ) -> Result<Vec<Candidate>, StorageError> {
        let status = status.as_ref().map(encode_enum).transpose()?;
        let rows = sqlx::query(
            r#"
            SELECT * FROM candidates
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR status = ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(status)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::candidate).collect()
    }

    async fn list_candidates_by_collection(
        &self,
        collection_id: CollectionId,
        status: Option<CandidateStatus>,
        after: Option<CandidateId>,
        limit: u32,
    ) -> Result<Vec<Candidate>, StorageError> {
        let status = status.as_ref().map(encode_enum).transpose()?;
        let rows = sqlx::query(
            r#"
            SELECT * FROM candidates
            WHERE collection_id = ?1
              AND (?2 IS NULL OR status = ?2)
              AND (?3 IS NULL OR id < ?3)
            ORDER BY id DESC
            LIMIT ?4
            "#,
        )
        .bind(uuid_text(collection_id))
        .bind(status)
        .bind(opt_uuid_text(after))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::candidate).collect()
    }

    async fn update_candidate_status(
        &self,
        id: CandidateId,
        status: CandidateStatus,
        reviewed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            r#"
            UPDATE candidates
            SET status = ?2, reviewed_at = ?3
            WHERE id = ?1 AND status IS DISTINCT FROM ?2
            "#,
        )
        .bind(uuid_text(id))
        .bind(encode_enum(&status)?)
        .bind(rfc3339(reviewed_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn record_candidate_discovery(
        &self,
        candidate: &Candidate,
        evidence: &CandidateEvidence,
    ) -> Result<CandidateDiscoveryOutcome, StorageError> {
        if self.tx.is_none() {
            // 理由同 storage-postgres：四步要同一個交易。SQLite 只有一個寫入者，
            // 交易內的「查自然鍵 → 寫」不會被另一個寫入插隊。
            let tx = TransactionalStore::begin(self).await?;
            return match tx
                .store()
                .record_candidate_discovery(candidate, evidence)
                .await
            {
                Ok(outcome) => {
                    tx.commit().await?;
                    Ok(outcome)
                }
                Err(err) => {
                    let _ = tx.rollback().await;
                    Err(err)
                }
            };
        }

        let (candidate_id, created) = match candidate.collection_id {
            None => {
                self.put_candidate(candidate).await?;
                (candidate.id, true)
            }
            Some(collection_id) => {
                let candidate_type = encode_enum(&candidate.candidate_type)?;
                let inserted = sqlx::query(
                    r#"
                    INSERT INTO candidates (
                        id, candidate_type, value, normalized_value, collection_id, discovered_by,
                        discovery_method, confidence, score, status, depth, created_at, reviewed_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT DO NOTHING
                    "#,
                )
                .bind(uuid_text(candidate.id))
                .bind(&candidate_type)
                .bind(&candidate.value)
                .bind(&candidate.normalized_value)
                .bind(uuid_text(collection_id))
                .bind(&candidate.discovered_by)
                .bind(&candidate.discovery_method)
                .bind(candidate.confidence)
                .bind(candidate.score)
                .bind(encode_enum(&candidate.status)?)
                .bind(candidate.depth)
                .bind(rfc3339(candidate.created_at))
                .bind(opt_rfc3339(candidate.reviewed_at))
                .execute(self.conn().await?.as_mut())
                .await
                .map_err(map_sqlx)?;
                if inserted.rows_affected() > 0 {
                    (candidate.id, true)
                } else {
                    let row = sqlx::query(
                        r#"
                        SELECT id FROM candidates
                        WHERE collection_id = ? AND candidate_type = ? AND normalized_value = ?
                        "#,
                    )
                    .bind(uuid_text(collection_id))
                    .bind(&candidate_type)
                    .bind(&candidate.normalized_value)
                    .fetch_optional(self.conn().await?.as_mut())
                    .await
                    .map_err(map_sqlx)?;
                    let row = row.ok_or_else(|| StorageError::Conflict {
                        message: format!(
                            "candidate `{}` 寫入被略過，但用自然鍵讀不到既有列——\
                             代表撞到的是主鍵（同一個 id、不同自然鍵）。請確認呼叫端每次用新的 id",
                            candidate.id
                        ),
                    })?;
                    (mapping::uuid_column(&row, "id")?, false)
                }
            }
        };

        // `IS` 是 SQLite 的 NULL-safe 等號（等同 Postgres 的 IS NOT DISTINCT FROM）。
        let (exists,): (i64,) = sqlx::query_as(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM candidate_evidence
                WHERE candidate_id = ?
                  AND object_id IS ?
                  AND entity_id IS ?
                  AND relationship_id IS ?
                  AND raw_evidence_id IS ?
                  AND reason = ?
            )
            "#,
        )
        .bind(uuid_text(candidate_id))
        .bind(opt_uuid_text(evidence.object_id))
        .bind(opt_uuid_text(evidence.entity_id))
        .bind(opt_uuid_text(evidence.relationship_id))
        .bind(opt_uuid_text(evidence.raw_evidence_id))
        .bind(&evidence.reason)
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        let exists = exists != 0;
        if !exists {
            let attached = CandidateEvidence {
                candidate_id,
                ..evidence.clone()
            };
            self.put_candidate_evidence(&attached).await?;
        }
        Ok(CandidateDiscoveryOutcome {
            candidate_id,
            created,
            evidence_added: !exists,
        })
    }

    async fn put_candidate_evidence(
        &self,
        evidence: &CandidateEvidence,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO candidate_evidence (
                id, candidate_id, object_id, entity_id, relationship_id, raw_evidence_id,
                reason, weight, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                candidate_id = excluded.candidate_id,
                object_id = excluded.object_id,
                entity_id = excluded.entity_id,
                relationship_id = excluded.relationship_id,
                raw_evidence_id = excluded.raw_evidence_id,
                reason = excluded.reason,
                weight = excluded.weight,
                created_at = excluded.created_at
            "#,
        )
        .bind(uuid_text(evidence.id))
        .bind(uuid_text(evidence.candidate_id))
        .bind(opt_uuid_text(evidence.object_id))
        .bind(opt_uuid_text(evidence.entity_id))
        .bind(opt_uuid_text(evidence.relationship_id))
        .bind(opt_uuid_text(evidence.raw_evidence_id))
        .bind(&evidence.reason)
        .bind(evidence.weight)
        .bind(rfc3339(evidence.created_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_candidate_evidence(
        &self,
        id: CandidateEvidenceId,
    ) -> Result<Option<CandidateEvidence>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM candidate_evidence WHERE id = ?",
            id,
            mapping::candidate_evidence,
        )
        .await
    }

    async fn list_candidate_evidence_by_candidate(
        &self,
        candidate_id: CandidateId,
        limit: u32,
    ) -> Result<Vec<CandidateEvidence>, StorageError> {
        let rows = sqlx::query(
            "SELECT * FROM candidate_evidence WHERE candidate_id = ? ORDER BY id DESC LIMIT ?",
        )
        .bind(uuid_text(candidate_id))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::candidate_evidence).collect()
    }

    async fn put_ai_run(&self, run: &AiRun) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO ai_runs (
                id, task_type, provider, model, model_version, prompt_version,
                input_reference, output, confidence, tokens, estimated_cost, duration_ms,
                created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (id) DO UPDATE SET
                task_type = excluded.task_type,
                provider = excluded.provider,
                model = excluded.model,
                model_version = excluded.model_version,
                prompt_version = excluded.prompt_version,
                input_reference = excluded.input_reference,
                output = excluded.output,
                confidence = excluded.confidence,
                tokens = excluded.tokens,
                estimated_cost = excluded.estimated_cost,
                duration_ms = excluded.duration_ms,
                created_at = excluded.created_at
            "#,
        )
        .bind(uuid_text(run.id))
        .bind(&run.task_type)
        .bind(&run.provider)
        .bind(&run.model)
        .bind(&run.model_version)
        .bind(&run.prompt_version)
        .bind(json_text(&run.input_reference))
        .bind(json_text(&run.output))
        .bind(run.confidence)
        .bind(run.tokens)
        .bind(run.estimated_cost)
        .bind(run.duration_ms)
        .bind(rfc3339(run.created_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_ai_run(&self, id: AiRunId) -> Result<Option<AiRun>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM ai_runs WHERE id = ?", id, mapping::ai_run)
            .await
    }

    async fn list_ai_runs(
        &self,
        task_type: Option<&str>,
        after: Option<AiRunId>,
        limit: u32,
    ) -> Result<Vec<AiRun>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM ai_runs
            WHERE (?1 IS NULL OR id < ?1)
              AND (?2 IS NULL OR task_type = ?2)
            ORDER BY id DESC
            LIMIT ?3
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(task_type)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::ai_run).collect()
    }

    async fn put_collection_budget(&self, budget: &CollectionBudget) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO collection_budgets (
                collection_id, max_candidates_per_run, max_requests_per_run,
                max_ai_calls_per_run, max_depth, daily_request_budget, daily_ai_budget,
                created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT (collection_id) DO UPDATE SET
                max_candidates_per_run = excluded.max_candidates_per_run,
                max_requests_per_run = excluded.max_requests_per_run,
                max_ai_calls_per_run = excluded.max_ai_calls_per_run,
                max_depth = excluded.max_depth,
                daily_request_budget = excluded.daily_request_budget,
                daily_ai_budget = excluded.daily_ai_budget,
                created_at = excluded.created_at,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(uuid_text(budget.collection_id))
        .bind(budget.max_candidates_per_run)
        .bind(budget.max_requests_per_run)
        .bind(budget.max_ai_calls_per_run)
        .bind(budget.max_depth)
        .bind(budget.daily_request_budget)
        .bind(budget.daily_ai_budget)
        .bind(rfc3339(budget.created_at))
        .bind(rfc3339(budget.updated_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_collection_budget(
        &self,
        collection_id: CollectionId,
    ) -> Result<Option<CollectionBudget>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM collection_budgets WHERE collection_id = ?",
            collection_id,
            mapping::collection_budget,
        )
        .await
    }

    async fn try_consume_daily_request_budget(
        &self,
        collection_id: CollectionId,
        date: NaiveDate,
        by: i64,
        budget: i64,
    ) -> Result<BudgetConsumption, StorageError> {
        self.try_consume_daily_usage(collection_id, date, by, budget, "requests_used")
            .await
    }

    async fn try_consume_daily_ai_budget(
        &self,
        collection_id: CollectionId,
        date: NaiveDate,
        by: i64,
        budget: i64,
    ) -> Result<BudgetConsumption, StorageError> {
        self.try_consume_daily_usage(collection_id, date, by, budget, "ai_calls_used")
            .await
    }

    async fn get_daily_usage(
        &self,
        collection_id: CollectionId,
        date: NaiveDate,
    ) -> Result<DailyUsage, StorageError> {
        let row = sqlx::query(
            "SELECT requests_used, ai_calls_used FROM discovery_daily_usage \
             WHERE collection_id = ? AND usage_date = ?",
        )
        .bind(uuid_text(collection_id))
        .bind(date_text(date))
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(match row {
            Some(row) => DailyUsage {
                requests_used: row.try_get("requests_used").map_err(map_sqlx)?,
                ai_calls_used: row.try_get("ai_calls_used").map_err(map_sqlx)?,
            },
            None => DailyUsage {
                requests_used: 0,
                ai_calls_used: 0,
            },
        })
    }

    async fn list_daily_usage(
        &self,
        date: NaiveDate,
        limit: u32,
    ) -> Result<Vec<CollectionDailyUsage>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT collection_id, usage_date, requests_used, ai_calls_used
            FROM discovery_daily_usage
            WHERE usage_date = ?
              AND (requests_used > 0 OR ai_calls_used > 0)
            ORDER BY ai_calls_used DESC, requests_used DESC, collection_id
            LIMIT ?
            "#,
        )
        .bind(date_text(date))
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::collection_daily_usage).collect()
    }
}

/// last_error 上限。broker 錯誤訊息可能很長，寫進列之前截斷。
fn truncate_outbox_error(error: &str) -> &str {
    const MAX_CHARS: usize = 2_000;
    match error.char_indices().nth(MAX_CHARS) {
        None => error,
        Some((idx, _)) => &error[..idx],
    }
}

#[async_trait]
impl EventOutboxStore for SqliteEmbeddedStore {
    async fn enqueue_outbox(&self, event: &OutboxEvent) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO event_outbox (
                id, topic, partition_key, correlation_id, payload, source_service,
                created_at, attempts, last_error, next_attempt_at, published_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
            "#,
        )
        .bind(uuid_text(event.id))
        .bind(&event.topic)
        .bind(&event.partition_key)
        .bind(opt_uuid_text(event.correlation_id))
        .bind(json_text(&event.payload))
        .bind(&event.source_service)
        .bind(rfc3339(event.created_at))
        .bind(i64::from(event.attempts))
        .bind(&event.last_error)
        .bind(rfc3339(event.next_attempt_at))
        .bind(opt_rfc3339(event.published_at))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn claim_pending_outbox(
        &self,
        limit: u32,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
    ) -> Result<Vec<OutboxEvent>, StorageError> {
        let limit = i64::from(clamp_outbox_limit(limit));
        let rows = sqlx::query(
            r#"
            UPDATE event_outbox
            SET attempts = attempts + 1,
                next_attempt_at = ?1
            WHERE id IN (
                SELECT id FROM event_outbox
                WHERE published_at IS NULL AND next_attempt_at <= ?2
                ORDER BY created_at ASC
                LIMIT ?3
            )
            RETURNING *
            "#,
        )
        .bind(rfc3339(lease_until))
        .bind(rfc3339(now))
        .bind(limit)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::outbox_event).collect()
    }

    async fn mark_outbox_published(
        &self,
        id: Uuid,
        published_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            UPDATE event_outbox
            SET published_at = ?1
            WHERE id = ?2 AND published_at IS NULL
            "#,
        )
        .bind(rfc3339(published_at))
        .bind(uuid_text(id))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn mark_outbox_failed(
        &self,
        id: Uuid,
        error: &str,
        next_attempt_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            UPDATE event_outbox
            SET last_error = ?1,
                next_attempt_at = ?2
            WHERE id = ?3 AND published_at IS NULL
            "#,
        )
        .bind(truncate_outbox_error(error))
        .bind(rfc3339(next_attempt_at))
        .bind(uuid_text(id))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn count_pending_outbox(&self) -> Result<u64, StorageError> {
        let count: i64 =
            sqlx::query_scalar(r#"SELECT COUNT(*) FROM event_outbox WHERE published_at IS NULL"#)
                .fetch_one(self.conn().await?.as_mut())
                .await
                .map_err(map_sqlx)?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    async fn oldest_pending_outbox_age_secs(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<i64>, StorageError> {
        let oldest: Option<String> = sqlx::query_scalar(
            r#"SELECT MIN(created_at) FROM event_outbox WHERE published_at IS NULL"#,
        )
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        match oldest {
            None => Ok(None),
            Some(raw) => {
                let ts = DateTime::parse_from_rfc3339(&raw)
                    .map(|dt| dt.with_timezone(&Utc))
                    .map_err(|err| StorageError::CorruptionSuspected {
                        message: format!("event_outbox.created_at 不是 RFC3339 時間：{err}"),
                    })?;
                Ok(Some((now - ts).num_seconds().max(0)))
            }
        }
    }

    async fn purge_published_outbox(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        let limit = i64::from(clamp_outbox_limit(limit));
        let result = sqlx::query(
            r#"
            DELETE FROM event_outbox
            WHERE id IN (
                SELECT id FROM event_outbox
                WHERE published_at IS NOT NULL AND published_at < ?1
                ORDER BY published_at ASC
                LIMIT ?2
            )
            "#,
        )
        .bind(rfc3339(older_than))
        .bind(limit)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected())
    }
}

#[cfg(feature = "test-support")]
#[async_trait]
impl storage_core::EventOutboxTestSupport for SqliteEmbeddedStore {
    async fn get_outbox(&self, id: Uuid) -> Result<Option<OutboxEvent>, StorageError> {
        let row = sqlx::query("SELECT * FROM event_outbox WHERE id = ?1")
            .bind(uuid_text(id))
            .fetch_optional(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        row.map(|r| mapping::outbox_event(&r)).transpose()
    }

    async fn claim_outbox_by_id(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
    ) -> Result<Option<OutboxEvent>, StorageError> {
        let row = sqlx::query(
            r#"
            UPDATE event_outbox
            SET attempts = attempts + 1,
                next_attempt_at = ?1
            WHERE id = ?2
              AND published_at IS NULL
              AND next_attempt_at <= ?3
            RETURNING *
            "#,
        )
        .bind(rfc3339(lease_until))
        .bind(uuid_text(id))
        .bind(rfc3339(now))
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.map(|r| mapping::outbox_event(&r)).transpose()
    }

    async fn delete_outbox(&self, id: Uuid) -> Result<bool, StorageError> {
        let result = sqlx::query("DELETE FROM event_outbox WHERE id = ?1")
            .bind(uuid_text(id))
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    async fn list_outbox_by_correlation_id(
        &self,
        correlation_id: Uuid,
    ) -> Result<Vec<OutboxEvent>, StorageError> {
        let rows = sqlx::query("SELECT * FROM event_outbox WHERE correlation_id = ?1")
            .bind(uuid_text(correlation_id))
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        rows.iter().map(mapping::outbox_event).collect()
    }
}

/// 段落 capability（ADR-016 D5，階段 5 M1）。語意同 postgres 版。
#[async_trait]
impl ChunkStore for SqliteEmbeddedStore {
    async fn replace_document_chunks(
        &self,
        document_id: Uuid,
        chunks: &[DocumentChunk],
    ) -> Result<(), StorageError> {
        validate_chunks(document_id, chunks)?;
        let mut own_tx = match &self.tx {
            Some(_) => None,
            None => Some(self.pool.begin().await.map_err(map_sqlx)?),
        };
        let mut bound = match &self.tx {
            Some(tx) => Some(tx.lock().await),
            None => None,
        };
        let conn: &mut sqlx::SqliteConnection = match (&mut own_tx, &mut bound) {
            (Some(tx), _) => tx,
            (None, Some(guard)) => guard,
            (None, None) => unreachable!("tx 與 own_tx 恰有一個"),
        };
        sqlx::query("DELETE FROM document_chunks WHERE document_id = ?1")
            .bind(uuid_text(document_id))
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        for chunk in chunks {
            sqlx::query(
                r#"
                INSERT INTO document_chunks (
                    id, document_id, seq, start_char, end_char, text, header, token_count,
                    strategy, strategy_version, simhash, group_id, created_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                "#,
            )
            .bind(uuid_text(chunk.id))
            .bind(uuid_text(chunk.document_id))
            .bind(i64::from(chunk.seq))
            .bind(i64::from(chunk.start_char))
            .bind(i64::from(chunk.end_char))
            .bind(&chunk.text)
            .bind(&chunk.header)
            .bind(i64::from(chunk.token_count))
            .bind(&chunk.strategy)
            .bind(i64::from(chunk.strategy_version))
            .bind(chunk.simhash)
            .bind(opt_uuid_text(chunk.group_id))
            .bind(rfc3339(chunk.created_at))
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
        drop(bound);
        if let Some(tx) = own_tx {
            tx.commit().await.map_err(map_sqlx)?;
        }
        Ok(())
    }

    async fn list_document_chunks(
        &self,
        document_id: Uuid,
    ) -> Result<Vec<DocumentChunk>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT id, document_id, seq, start_char, end_char, text, header, token_count,
                   strategy, strategy_version, simhash, group_id, created_at
            FROM document_chunks
            WHERE document_id = ?1
            ORDER BY seq ASC
            "#,
        )
        .bind(uuid_text(document_id))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::document_chunk).collect()
    }

    async fn list_chunked_document_ids(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Uuid>, StorageError> {
        let rows: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT document_id
            FROM document_chunks
            WHERE (?1 IS NULL OR document_id > ?1)
            ORDER BY document_id ASC
            LIMIT ?2
            "#,
        )
        .bind(opt_uuid_text(after))
        .bind(i64::from(clamp_chunk_list_limit(limit)))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.into_iter()
            .map(|(raw,)| {
                Uuid::parse_str(&raw).map_err(|err| StorageError::Unknown {
                    backend: "sqlite",
                    message: format!("document_chunks.document_id `{raw}` 不是 UUID：{err}"),
                })
            })
            .collect()
    }

    async fn chunk_stats(&self) -> Result<ChunkStats, StorageError> {
        let (documents, chunks, max_tokens): (i64, i64, Option<i64>) = sqlx::query_as(
            "SELECT count(DISTINCT document_id), count(*), max(token_count) FROM document_chunks",
        )
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(ChunkStats {
            documents: u64::try_from(documents).unwrap_or(0),
            chunks: u64::try_from(chunks).unwrap_or(0),
            max_token_count: max_tokens.and_then(|v| u32::try_from(v).ok()).unwrap_or(0),
        })
    }

    async fn document_collection_ids(&self, document_id: Uuid) -> Result<Vec<Uuid>, StorageError> {
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT collection_id FROM collection_objects WHERE object_id = ?1 ORDER BY collection_id LIMIT 1000",
        )
        .bind(uuid_text(document_id))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.into_iter()
            .map(|(raw,)| {
                Uuid::parse_str(&raw).map_err(|err| StorageError::Unknown {
                    backend: "sqlite",
                    message: format!("collection_objects.collection_id `{raw}` 不是 UUID：{err}"),
                })
            })
            .collect()
    }
}

fn cooc_u32(value: i64, field: &str) -> Result<u32, StorageError> {
    u32::try_from(value).map_err(|_| StorageError::CorruptionSuspected {
        message: format!("{field}={value} 超出 u32，違反 CHECK"),
    })
}

fn cooc_uuid(raw: &str, field: &str) -> Result<Uuid, StorageError> {
    Uuid::parse_str(raw).map_err(|err| StorageError::CorruptionSuspected {
        message: format!("{field} `{raw}` 不是 UUID：{err}"),
    })
}

/// `replace_document_mapping`／`clear_document_mapping` 共用的本體。語意與 postgres 版
/// `pg_apply_document_mapping` 相同；SQLite 單寫者，整段在一個寫交易裡就不會有並發計數問題
/// （自開交易時用 `BEGIN IMMEDIATE`，見呼叫端）。
async fn sqlite_apply_document_mapping(
    conn: &mut sqlx::SqliteConnection,
    document_id: Uuid,
    mapping: Option<&DocumentMapping>,
) -> Result<MappingDelta, StorageError> {
    let doc = uuid_text(document_id);
    let exists: Option<String> = sqlx::query_scalar("SELECT id FROM documents WHERE id = ?1")
        .bind(&doc)
        .fetch_optional(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    if exists.is_none() {
        return match mapping {
            Some(_) => Err(StorageError::NotFound {
                message: format!("文件 {document_id} 不存在，無法寫入段落實體對應"),
            }),
            None => Ok(MappingDelta::default()),
        };
    }

    let old_rows: Vec<(String, String)> =
        sqlx::query_as("SELECT entity_a, entity_b FROM chunk_entity_pairs WHERE document_id = ?1")
            .bind(&doc)
            .fetch_all(&mut *conn)
            .await
            .map_err(map_sqlx)?;
    let mut old = BTreeSet::new();
    for (a, b) in old_rows {
        let (a, b) = (
            cooc_uuid(&a, "chunk_entity_pairs.entity_a")?,
            cooc_uuid(&b, "chunk_entity_pairs.entity_b")?,
        );
        old.insert(
            EntityPair::new(a, b).ok_or_else(|| StorageError::CorruptionSuspected {
                message: format!("chunk_entity_pairs 有自環 ({a}, {b})，違反 CHECK"),
            })?,
        );
    }
    let empty = BTreeSet::new();
    let new = mapping.map_or(&empty, |m| &m.pairs);
    let (added, removed) = pair_set_diff(&old, new);

    sqlx::query("DELETE FROM chunk_entities WHERE document_id = ?1")
        .bind(&doc)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    sqlx::query("DELETE FROM chunk_entity_pairs WHERE document_id = ?1")
        .bind(&doc)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;

    let now = rfc3339(match mapping {
        Some(m) => m.state.mapped_at,
        None => Utc::now(),
    });
    if let Some(m) = mapping {
        for e in &m.entities {
            sqlx::query(
                r#"
                INSERT INTO chunk_entities
                    (chunk_id, document_id, entity_id, source, mention_count, first_char)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                "#,
            )
            .bind(uuid_text(e.chunk_id))
            .bind(&doc)
            .bind(uuid_text(e.entity_id))
            .bind(e.source.as_str())
            .bind(i64::from(e.mention_count))
            .bind(i64::from(e.first_char))
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
        for p in &m.pairs {
            sqlx::query(
                "INSERT INTO chunk_entity_pairs (document_id, entity_a, entity_b) VALUES (?1, ?2, ?3)",
            )
            .bind(&doc)
            .bind(uuid_text(p.a()))
            .bind(uuid_text(p.b()))
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
    }

    let added_set: BTreeSet<EntityPair> = added.iter().copied().collect();
    let removed_set: BTreeSet<EntityPair> = removed.iter().copied().collect();
    let mut delta = MappingDelta {
        pairs_added: added,
        pairs_removed: removed,
        pairs_deleted: Vec::new(),
    };
    let touched: BTreeSet<EntityPair> = old.union(new).copied().collect();
    for pair in touched {
        let (a, b) = (uuid_text(pair.a()), uuid_text(pair.b()));
        if added_set.contains(&pair) {
            // RFC3339（固定毫秒、Z 結尾）字串的字典序＝時間序，min／max 可直接比字串。
            sqlx::query(
                r#"
                INSERT INTO entity_cooccurrences
                    (entity_a, entity_b, document_count, first_seen, last_seen)
                VALUES (?1, ?2, 1, ?3, ?3)
                ON CONFLICT (entity_a, entity_b) DO UPDATE SET
                    document_count = document_count + 1,
                    first_seen = min(first_seen, excluded.first_seen),
                    last_seen = max(last_seen, excluded.last_seen)
                "#,
            )
            .bind(&a)
            .bind(&b)
            .bind(&now)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        } else if removed_set.contains(&pair) {
            let count: Option<i64> = sqlx::query_scalar(
                "SELECT document_count FROM entity_cooccurrences WHERE entity_a = ?1 AND entity_b = ?2",
            )
            .bind(&a)
            .bind(&b)
            .fetch_optional(&mut *conn)
            .await
            .map_err(map_sqlx)?;
            match count {
                Some(n) if n > 1 => {
                    sqlx::query(
                        "UPDATE entity_cooccurrences SET document_count = document_count - 1 \
                         WHERE entity_a = ?1 AND entity_b = ?2",
                    )
                    .bind(&a)
                    .bind(&b)
                    .execute(&mut *conn)
                    .await
                    .map_err(map_sqlx)?;
                }
                _ => {
                    sqlx::query(
                        "DELETE FROM entity_cooccurrences WHERE entity_a = ?1 AND entity_b = ?2",
                    )
                    .bind(&a)
                    .bind(&b)
                    .execute(&mut *conn)
                    .await
                    .map_err(map_sqlx)?;
                    delta.pairs_deleted.push(pair);
                }
            }
        } else {
            sqlx::query(
                "UPDATE entity_cooccurrences SET last_seen = max(last_seen, ?3) \
                 WHERE entity_a = ?1 AND entity_b = ?2",
            )
            .bind(&a)
            .bind(&b)
            .bind(&now)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
    }

    match mapping {
        Some(m) => {
            let s = &m.state;
            sqlx::query(
                r#"
                INSERT INTO chunk_entity_state (
                    document_id, chunk_strategy, chunk_strategy_version, chunk_ids_hash,
                    extractor_version, mapper_version, skipped_chunks, mapped_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT (document_id) DO UPDATE SET
                    chunk_strategy = excluded.chunk_strategy,
                    chunk_strategy_version = excluded.chunk_strategy_version,
                    chunk_ids_hash = excluded.chunk_ids_hash,
                    extractor_version = excluded.extractor_version,
                    mapper_version = excluded.mapper_version,
                    skipped_chunks = excluded.skipped_chunks,
                    mapped_at = excluded.mapped_at
                "#,
            )
            .bind(&doc)
            .bind(&s.chunk_strategy)
            .bind(i64::from(s.chunk_strategy_version))
            .bind(&s.chunk_ids_hash)
            .bind(&s.extractor_version)
            .bind(i64::from(s.mapper_version))
            .bind(i64::from(s.skipped_chunks))
            .bind(rfc3339(s.mapped_at))
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
        None => {
            sqlx::query("DELETE FROM chunk_entity_state WHERE document_id = ?1")
                .bind(&doc)
                .execute(&mut *conn)
                .await
                .map_err(map_sqlx)?;
        }
    }
    Ok(delta)
}

fn sqlite_cooccurrence_row(row: &SqliteRow) -> Result<EntityCooccurrence, StorageError> {
    let a = cooc_uuid(
        &row.try_get::<String, _>("entity_a").map_err(map_sqlx)?,
        "entity_cooccurrences.entity_a",
    )?;
    let b = cooc_uuid(
        &row.try_get::<String, _>("entity_b").map_err(map_sqlx)?,
        "entity_cooccurrences.entity_b",
    )?;
    let pair = EntityPair::new(a, b)
        .filter(|p| p.a() == a)
        .ok_or_else(|| StorageError::CorruptionSuspected {
            message: format!("entity_cooccurrences ({a}, {b}) 不滿足 a < b，違反 CHECK"),
        })?;
    let ts = |col: &str| -> Result<DateTime<Utc>, StorageError> {
        let raw: String = row.try_get(col).map_err(map_sqlx)?;
        DateTime::parse_from_rfc3339(&raw)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|err| StorageError::CorruptionSuspected {
                message: format!("entity_cooccurrences.{col} 不是 RFC3339 時間：{err}"),
            })
    };
    Ok(EntityCooccurrence {
        pair,
        document_count: cooc_u32(
            row.try_get("document_count").map_err(map_sqlx)?,
            "entity_cooccurrences.document_count",
        )?,
        first_seen: ts("first_seen")?,
        last_seen: ts("last_seen")?,
    })
}

impl SqliteEmbeddedStore {
    /// 共現寫入用的交易：已綁交易就沿用（外部交易由 `begin()` 以 `BEGIN IMMEDIATE` 開，
    /// 這裡不再 BEGIN），否則自開 `BEGIN IMMEDIATE`。
    /// deferred 交易「先讀舊配對、後寫」在 WAL 多連線下，升級寫鎖時若別的連線已寫過，
    /// 會直接回 SQLITE_BUSY（busy_timeout 不涵蓋這種 snapshot 升級失敗）；IMMEDIATE 一開始就拿寫鎖，
    /// 搶不到時才會走 busy_timeout 排隊。
    async fn with_cooccurrence_tx(
        &self,
        document_id: Uuid,
        mapping: Option<&DocumentMapping>,
    ) -> Result<MappingDelta, StorageError> {
        let mut own_tx = match &self.tx {
            Some(_) => None,
            None => Some(
                self.pool
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(map_sqlx)?,
            ),
        };
        let mut bound = match &self.tx {
            Some(tx) => Some(tx.lock().await),
            None => None,
        };
        let conn: &mut sqlx::SqliteConnection = match (&mut own_tx, &mut bound) {
            (Some(tx), _) => tx,
            (None, Some(guard)) => guard,
            (None, None) => unreachable!("tx 與 own_tx 恰有一個"),
        };
        let delta = sqlite_apply_document_mapping(conn, document_id, mapping).await?;
        drop(bound);
        if let Some(tx) = own_tx {
            tx.commit().await.map_err(map_sqlx)?;
        }
        Ok(delta)
    }
}

/// 段落 ↔ 實體對應與共現（ADR-016 D9）。語意同 postgres 版。
/// `GraphSourceCounts` 的 SQL（postgres／sqlite 共用）。投影條件與 graph-worker 一致，見
/// `storage_core::GraphSourceCountsSnapshot`。
pub(crate) const GRAPH_SOURCE_COUNTS_SQL: &str = r#"
WITH rel AS (
    SELECT r.source_object_id AS s, r.target_object_id AS t,
           CASE WHEN es.merged_into IS NOT NULL OR et.merged_into IS NOT NULL THEN 1 ELSE 0 END AS touches_merged
    FROM relationships r
    JOIN entities es ON es.id = r.source_object_id
    JOIN entities et ON et.id = r.target_object_id
    WHERE r.source_object_id <> r.target_object_id
),
cooc AS (
    SELECT c.entity_a AS a, c.entity_b AS b,
           CASE WHEN ea.merged_into IS NOT NULL OR eb.merged_into IS NOT NULL THEN 1 ELSE 0 END AS merged
    FROM entity_cooccurrences c
    JOIN entities ea ON ea.id = c.entity_a
    JOIN entities eb ON eb.id = c.entity_b
)
SELECT
    (SELECT count(*) FROM rel),
    (SELECT count(*) FROM rel WHERE touches_merged = 1),
    (SELECT count(*) FROM entity_cooccurrences),
    (SELECT count(*) FROM cooc WHERE merged = 0),
    (SELECT count(*) FROM cooc WHERE merged = 1),
    (SELECT count(*) FROM (
        SELECT s AS id FROM rel
        UNION SELECT t FROM rel
        UNION SELECT a FROM cooc WHERE merged = 0
        UNION SELECT b FROM cooc WHERE merged = 0
    ) u)
"#;

#[async_trait]
impl storage_core::GraphSourceCounts for SqliteEmbeddedStore {
    async fn graph_source_counts(
        &self,
    ) -> Result<storage_core::GraphSourceCountsSnapshot, StorageError> {
        let (rel, rel_merged, pairs, projectable, merged, nodes): (i64, i64, i64, i64, i64, i64) =
            sqlx::query_as(GRAPH_SOURCE_COUNTS_SQL)
                .fetch_one(self.conn().await?.as_mut())
                .await
                .map_err(map_sqlx)?;
        let u = |v: i64| u64::try_from(v).unwrap_or(0);
        let pairs = u(pairs);
        let projectable = u(projectable);
        let merged = u(merged);
        Ok(storage_core::GraphSourceCountsSnapshot {
            relationship_edges: u(rel),
            relationship_edges_touching_merged: u(rel_merged),
            cooccurrence_pairs: pairs,
            cooccurrence_pairs_projectable: projectable,
            cooccurrence_pairs_merged_endpoint: merged,
            // 兩端 JOIN 不到的（PG 有 FK，正常 0）。
            cooccurrence_pairs_missing_endpoint: pairs.saturating_sub(projectable + merged),
            entity_nodes: u(nodes),
        })
    }
}

#[async_trait]
impl ChunkEntityStore for SqliteEmbeddedStore {
    async fn replace_document_mapping(
        &self,
        mapping: &DocumentMapping,
    ) -> Result<MappingDelta, StorageError> {
        validate_mapping(mapping)?;
        self.with_cooccurrence_tx(mapping.document_id, Some(mapping))
            .await
    }

    async fn clear_document_mapping(
        &self,
        document_id: Uuid,
    ) -> Result<MappingDelta, StorageError> {
        self.with_cooccurrence_tx(document_id, None).await
    }

    async fn list_document_chunk_entities(
        &self,
        document_id: Uuid,
    ) -> Result<Vec<ChunkEntity>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT chunk_id, document_id, entity_id, source, mention_count, first_char
            FROM chunk_entities
            WHERE document_id = ?1
            ORDER BY chunk_id ASC, entity_id ASC, source ASC
            "#,
        )
        .bind(uuid_text(document_id))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| {
                let s = |col: &str| row.try_get::<String, _>(col).map_err(map_sqlx);
                let n = |col: &str| row.try_get::<i64, _>(col).map_err(map_sqlx);
                Ok(ChunkEntity {
                    chunk_id: cooc_uuid(&s("chunk_id")?, "chunk_entities.chunk_id")?,
                    document_id: cooc_uuid(&s("document_id")?, "chunk_entities.document_id")?,
                    entity_id: cooc_uuid(&s("entity_id")?, "chunk_entities.entity_id")?,
                    source: ChunkEntitySource::parse(&s("source")?)?,
                    mention_count: cooc_u32(n("mention_count")?, "chunk_entities.mention_count")?,
                    first_char: cooc_u32(n("first_char")?, "chunk_entities.first_char")?,
                })
            })
            .collect()
    }

    async fn get_mapping_state(
        &self,
        document_id: Uuid,
    ) -> Result<Option<MappingState>, StorageError> {
        let row = sqlx::query(
            r#"
            SELECT chunk_strategy, chunk_strategy_version, chunk_ids_hash, extractor_version,
                   mapper_version, skipped_chunks, mapped_at
            FROM chunk_entity_state
            WHERE document_id = ?1
            "#,
        )
        .bind(uuid_text(document_id))
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.map(|row| {
            let s = |col: &str| row.try_get::<String, _>(col).map_err(map_sqlx);
            let n = |col: &str| row.try_get::<i64, _>(col).map_err(map_sqlx);
            let mapped_at = s("mapped_at")?;
            Ok(MappingState {
                chunk_strategy: s("chunk_strategy")?,
                chunk_strategy_version: cooc_u32(
                    n("chunk_strategy_version")?,
                    "chunk_entity_state.chunk_strategy_version",
                )?,
                chunk_ids_hash: s("chunk_ids_hash")?,
                extractor_version: s("extractor_version")?,
                mapper_version: cooc_u32(
                    n("mapper_version")?,
                    "chunk_entity_state.mapper_version",
                )?,
                skipped_chunks: cooc_u32(
                    n("skipped_chunks")?,
                    "chunk_entity_state.skipped_chunks",
                )?,
                mapped_at: DateTime::parse_from_rfc3339(&mapped_at)
                    .map(|dt| dt.with_timezone(&Utc))
                    .map_err(|err| StorageError::CorruptionSuspected {
                        message: format!("chunk_entity_state.mapped_at 不是 RFC3339 時間：{err}"),
                    })?,
            })
        })
        .transpose()
    }

    async fn get_cooccurrence(
        &self,
        pair: EntityPair,
    ) -> Result<Option<EntityCooccurrence>, StorageError> {
        let row = sqlx::query(
            r#"
            SELECT entity_a, entity_b, document_count, first_seen, last_seen
            FROM entity_cooccurrences
            WHERE entity_a = ?1 AND entity_b = ?2
            "#,
        )
        .bind(uuid_text(pair.a()))
        .bind(uuid_text(pair.b()))
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.as_ref().map(sqlite_cooccurrence_row).transpose()
    }

    async fn list_cooccurrences(
        &self,
        after: Option<EntityPair>,
        limit: u32,
    ) -> Result<Vec<EntityCooccurrence>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT entity_a, entity_b, document_count, first_seen, last_seen
            FROM entity_cooccurrences
            WHERE (?1 IS NULL OR entity_a > ?1 OR (entity_a = ?1 AND entity_b > ?2))
            ORDER BY entity_a ASC, entity_b ASC
            LIMIT ?3
            "#,
        )
        .bind(after.map(|p| uuid_text(p.a())))
        .bind(after.map(|p| uuid_text(p.b())))
        .bind(i64::from(limit.clamp(1, COOCCURRENCE_LIST_LIMIT_MAX)))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(sqlite_cooccurrence_row).collect()
    }

    async fn cooccurrence_stats(&self) -> Result<CooccurrenceStats, StorageError> {
        // unmapped_ready_documents 的 claim 判準同 entity-worker `already_claimed`（見 postgres 版）。
        let (mapped, skipped, chunk_entities, orphans, pairs, merged_refs, unmapped_ready): (
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
        ) = sqlx::query_as(
                r#"
                SELECT
                    (SELECT count(*) FROM chunk_entity_state),
                    (SELECT COALESCE(sum(skipped_chunks), 0) FROM chunk_entity_state),
                    (SELECT count(*) FROM chunk_entities),
                    (SELECT count(*) FROM chunk_entities ce
                       WHERE NOT EXISTS (SELECT 1 FROM document_chunks dc WHERE dc.id = ce.chunk_id)),
                    (SELECT count(*) FROM entity_cooccurrences),
                    (SELECT count(*) FROM chunk_entities ce
                       JOIN entities e ON e.id = ce.entity_id
                       WHERE e.merged_into IS NOT NULL),
                    (SELECT count(*) FROM (SELECT DISTINCT dc.document_id FROM document_chunks dc) d
                       WHERE EXISTS (SELECT 1 FROM provenance p
                                     WHERE p.subject_id = d.document_id
                                       AND p.action = 'entity_extracted')
                         AND NOT EXISTS (SELECT 1 FROM chunk_entity_state s
                                         WHERE s.document_id = d.document_id))
                "#,
            )
            .fetch_one(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        let u = |v: i64| u64::try_from(v).unwrap_or(0);
        Ok(CooccurrenceStats {
            mapped_documents: u(mapped),
            chunk_entities: u(chunk_entities),
            pairs: u(pairs),
            orphan_chunk_entities: u(orphans),
            skipped_chunks: u(skipped),
            merged_entity_refs: u(merged_refs),
            unmapped_ready_documents: u(unmapped_ready),
        })
    }

    async fn list_document_mentions(
        &self,
        document_id: Uuid,
    ) -> Result<Vec<DocumentMention>, StorageError> {
        // 刻意沒有 LIMIT（理由見 postgres 版）。
        let rows: Vec<(String, i64, String)> = sqlx::query_as(
            r#"
            SELECT entity_id, text_offset, extractor_version
            FROM entity_extractions
            WHERE object_id = ?1 AND text_offset IS NOT NULL
            ORDER BY text_offset ASC, entity_id ASC
            "#,
        )
        .bind(uuid_text(document_id))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.into_iter()
            .map(|(entity_id, offset, extractor_version)| {
                Ok(DocumentMention {
                    entity_id: cooc_uuid(&entity_id, "entity_extractions.entity_id")?,
                    offset: cooc_u32(offset, "entity_extractions.text_offset")?,
                    extractor_version,
                })
            })
            .collect()
    }
}
