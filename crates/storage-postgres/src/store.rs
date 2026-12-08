use std::collections::BTreeSet;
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
use serde_json::Value;
use sqlx::PgPool;
use sqlx::Row;
use sqlx::postgres::{PgPoolOptions, PgRow};
use storage_core::codec::encode_enum;
use storage_core::{
    BudgetConsumption, COOCCURRENCE_LIST_LIMIT_MAX, CandidateDiscoveryOutcome, CanonicalStore,
    CapabilityDescriptor, ChunkEntity, ChunkEntitySource, ChunkEntityStore, ChunkStats, ChunkStore,
    CollectionDailyUsage, ConnectorRunStateUpdate, CooccurrenceStats, DailyUsage, DocumentChunk,
    DocumentMapping, DocumentMention, EntityCooccurrence, EntityPair, EventOutboxStore,
    HealthProvider, JobPurgeFilter, MappingDelta, MappingState, OutboxEvent,
    RECLAIM_ORPHAN_COLLECT_JOB_ERROR, RECLAIM_ORPHAN_JOB_ERROR, RelationalStore, SimhashCandidate,
    StorageAdapter, StorageError, StorageHealth, Transaction, TransactionalStore,
    clamp_chunk_list_limit, clamp_outbox_limit, pair_set_diff, validate_chunks, validate_mapping,
};
use uuid::Uuid;

use crate::error::map_sqlx;
use crate::mapping;

/// `migrations/postgres`。[`PostgresCanonicalStore::migrate`] 與測試模板（`test_db.rs`）共用同一份，
/// 模板名稱由它的 version／checksum 算出——兩邊各自 `migrate!` 會在改 migration 時漏掉一邊。
pub(crate) static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../migrations/postgres");

/// list cursor 分頁的每頁上限。呼叫端傳 0 或超大值都夾回 1..=100，避免無界查詢。
fn clamp_limit(limit: u32) -> i64 {
    i64::from(limit.clamp(1, 100))
}

/// Dedup Stage 4 的掃描上限。比 `clamp_limit` 寬（SimHash 沒有等值索引可走，
/// 掃描範圍太小會漏掉候選），但仍然是硬上限，不接受「不限」。
fn clamp_scan_limit(limit: u32) -> i64 {
    i64::from(limit.clamp(1, 5_000))
}

fn ports_json(ports: Option<&[u16]>) -> Result<Option<Value>, StorageError> {
    match ports {
        None => Ok(None),
        Some(ports) => serde_json::to_value(ports)
            .map(Some)
            .map_err(|err| StorageError::Unknown {
                backend: "postgres",
                message: format!("序列化 source_network_rules.ports 失敗：{err}"),
            }),
    }
}

/// `acquire_collect_state_test_lock` 用的 advisory lock key（任意固定值，只要全 repo 唯一）。
#[cfg(feature = "test-support")]
const COLLECT_STATE_TEST_LOCK_KEY: i64 = 0x05C0_11EC_7000_0001;

/// 測試用跨行程鎖的 guard。drop 即釋放（連線關閉 → session 結束 → Postgres 釋放鎖）。
#[cfg(feature = "test-support")]
pub struct CollectStateTestLock {
    _conn: sqlx::PgConnection,
}

/// 一次查詢要用的連線。
///
/// 兩個變體是 adapter 能同時服務「連線池」與「進行中的交易」的關鍵：
/// `RelationalStore` 的整份實作只寫一次，執行對象在這裡切換。
/// 沒有這層的話，交易路徑就得複製一份 80 個方法的 SQL，兩份遲早分岔。
pub(crate) enum PgConn<'a> {
    /// 從池子臨時借一條。語意與先前直接把 `&PgPool` 當 executor 相同
    /// （sqlx 對 `&Pool` 的 `Executor` 實作本來就是「借一條、用完還」）。
    Pooled(sqlx::pool::PoolConnection<sqlx::Postgres>),
    /// 這條交易自己的連線。整個交易期間都是同一條。
    Tx(tokio::sync::MutexGuard<'a, sqlx::Transaction<'static, sqlx::Postgres>>),
}

impl PgConn<'_> {
    pub(crate) fn as_mut(&mut self) -> &mut sqlx::PgConnection {
        match self {
            PgConn::Pooled(conn) => conn,
            PgConn::Tx(tx) => tx,
        }
    }
}

/// PostgreSQL canonical + relational store。
#[derive(Debug, Clone)]
pub struct PostgresCanonicalStore {
    pub(crate) pool: PgPool,
    /// `Some` 代表這個 handle 綁在一條進行中的交易上（由
    /// [`PostgresCanonicalStore::begin`] 產生，外部拿不到這種 handle）。
    /// 交易是**序列**的，`Mutex` 只是為了在 `&self` 介面下取得 `&mut Transaction`，
    /// 不是為了讓多個工作同時用同一條交易——那本來就是錯的用法。
    pub(crate) tx:
        Option<std::sync::Arc<tokio::sync::Mutex<sqlx::Transaction<'static, sqlx::Postgres>>>>,
}

impl PostgresCanonicalStore {
    /// 建立有界連線池。不會自動跑 migration。
    pub async fn connect(dsn: &str, pool_max: u32) -> Result<Self, StorageError> {
        if pool_max == 0 {
            return Err(StorageError::Configuration {
                message: "storage.canonical.pool_max 不可為 0".into(),
            });
        }
        let pool = PgPoolOptions::new()
            .max_connections(pool_max)
            .acquire_timeout(Duration::from_secs(5))
            .idle_timeout(Some(Duration::from_secs(60)))
            .connect(dsn)
            .await
            .map_err(map_sqlx)?;
        Ok(Self { pool, tx: None })
    }

    /// 這次查詢要用哪條連線：綁了交易就用交易那條，否則向池子借。
    pub(crate) async fn conn(&self) -> Result<PgConn<'_>, StorageError> {
        match &self.tx {
            Some(tx) => Ok(PgConn::Tx(tx.lock().await)),
            None => Ok(PgConn::Pooled(self.pool.acquire().await.map_err(map_sqlx)?)),
        }
    }

    /// 跑 `migrations/postgres`。已套用過的版本會被 sqlx 跳過。
    pub async fn migrate(&self) -> Result<(), StorageError> {
        MIGRATOR
            .run(&self.pool)
            .await
            .map_err(|err| StorageError::MigrationRequired {
                message: format!("Postgres migration 失敗：{err}。請確認 migrations/postgres 存在且帳號有 DDL 權限"),
            })
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// **只給測試用**：取得跨行程的 `collect` 執行狀態測試鎖（Postgres session advisory lock）。
    ///
    /// 為什麼需要：`reclaim_orphan_collect_runs` 依設計會收回**全表**的 running collect job
    /// 與 running connector（正式環境單一 collector、只在啟動時跑一次）。測試共用同一個開發
    /// Postgres，`cargo test --workspace` 又會平行跑不同 crate 的測試執行檔——storage-postgres
    /// conformance 的 reclaim 若剛好落在 collector shutdown 測試「job 正在 running」的那幾秒，
    /// 會把對方的 job 改成 Failed，造成偶發失敗。行程內的 Mutex 管不到別的行程，所以用
    /// advisory lock：凡是「建立 running collect job／connector」或「呼叫 reclaim」的測試都先拿這把鎖。
    ///
    /// 回傳的 guard 握著一條**從連線池拆出來**的專用連線。advisory lock 綁 session；
    /// guard drop 時連線被丟棄、session 結束，Postgres 自動釋放該 session 的所有
    /// advisory lock——不需要在同步的 Drop 裡做 async unlock，測試 panic 時也一樣會釋放。
    ///
    /// 只在 `test-support` feature 下編譯，正式 binary 不含這個方法。
    #[cfg(feature = "test-support")]
    pub async fn acquire_collect_state_test_lock(
        &self,
    ) -> Result<CollectStateTestLock, StorageError> {
        let conn = self.pool.acquire().await.map_err(map_sqlx)?;
        let mut conn = conn.detach();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(COLLECT_STATE_TEST_LOCK_KEY)
            .execute(&mut conn)
            .await
            .map_err(map_sqlx)?;
        Ok(CollectStateTestLock { _conn: conn })
    }

    async fn fetch_optional_mapped<T, F>(
        &self,
        sql: &'static str,
        id: uuid::Uuid,
        map: F,
    ) -> Result<Option<T>, StorageError>
    where
        F: Fn(&PgRow) -> Result<T, StorageError>,
    {
        let row = sqlx::query(sql)
            .bind(id)
            .fetch_optional(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        row.map(|r| map(&r)).transpose()
    }

    async fn delete_id(&self, sql: &'static str, id: uuid::Uuid) -> Result<bool, StorageError> {
        let result = sqlx::query(sql)
            .bind(id)
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(result.rows_affected() > 0)
    }

    /// `entity_extractions` 的兩個反查共用：一個 UUID 鍵 + 上限。
    async fn entity_extractions(
        &self,
        sql: &'static str,
        key: uuid::Uuid,
        limit: u32,
    ) -> Result<Vec<EntityExtraction>, StorageError> {
        let rows = sqlx::query(sql)
            .bind(key)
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
        before: uuid::Uuid,
        limit: u32,
    ) -> Result<Vec<uuid::Uuid>, StorageError> {
        let rows: Vec<(uuid::Uuid,)> = sqlx::query_as(sql)
            .bind(key)
            .bind(before)
            .bind(clamp_limit(limit))
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    async fn link(
        &self,
        sql: &'static str,
        left: uuid::Uuid,
        right: uuid::Uuid,
    ) -> Result<(), StorageError> {
        sqlx::query(sql)
            .bind(left)
            .bind(right)
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(())
    }

    /// collection 三個關聯表的反查共用：一個 collection_id + 上限，回一欄 UUID。
    async fn linked_ids(
        &self,
        sql: &'static str,
        collection_id: uuid::Uuid,
        limit: u32,
    ) -> Result<Vec<uuid::Uuid>, StorageError> {
        let rows: Vec<(uuid::Uuid,)> = sqlx::query_as(sql)
            .bind(collection_id)
            .bind(clamp_limit(limit))
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    /// `column` 只會是 `"requests_used"` 或 `"ai_calls_used"`（呼叫端寫死的
    /// 字面量，不是外部輸入），用 `format!` 組欄位名是安全的——沒有使用者
    /// 能控制這個值，這不是 SQL injection 風險，只是避免兩份幾乎一樣的
    /// SQL 各寫一次。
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
             VALUES ($1, $2, 0, 0) \
             ON CONFLICT (collection_id, usage_date) DO NOTHING",
        )
        .bind(collection_id)
        .bind(date)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;

        // `column` 只會是兩個寫死的字面量，`AssertSqlSafe` 是 sqlx 0.9 對
        // runtime 組 SQL 要求的顯式稽核閘——組法與上面 doc comment 一致，
        // 不是把使用者輸入直接拼進去。
        let update_sql = format!(
            "UPDATE discovery_daily_usage \
             SET {column} = {column} + $3 \
             WHERE collection_id = $1 AND usage_date = $2 AND {column} + $3 <= $4 \
             RETURNING {column}"
        );
        let updated: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(update_sql))
            .bind(collection_id)
            .bind(date)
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
                     WHERE collection_id = $1 AND usage_date = $2"
                );
                let (used_after,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(select_sql))
                    .bind(collection_id)
                    .bind(date)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
            "#,
        )
        .bind(evidence.id)
        .bind(evidence.source_id)
        .bind(evidence.connector_id)
        .bind(&evidence.external_id)
        .bind(&evidence.source_url)
        .bind(evidence.retrieved_at)
        .bind(&evidence.content_type)
        .bind(&evidence.mime_type)
        .bind(evidence.content_length)
        .bind(&evidence.sha256)
        .bind(&evidence.storage_path)
        .bind(evidence.http_status)
        .bind(&evidence.http_headers)
        .bind(&evidence.metadata)
        .bind(&evidence.collector_version)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        for collection_id in collection_ids {
            self.link(
                r#"
                INSERT INTO raw_evidence_collections (raw_evidence_id, collection_id)
                VALUES ($1, $2)
                ON CONFLICT DO NOTHING
                "#,
                evidence.id,
                *collection_id,
            )
            .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl HealthProvider for PostgresCanonicalStore {
    async fn health(&self) -> Result<StorageHealth, StorageError> {
        let (one,): (i32,) = sqlx::query_as("SELECT 1")
            .fetch_one(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        if one != 1 {
            return Ok(StorageHealth::down("postgres", "SELECT 1 沒有回 1"));
        }
        Ok(
            StorageHealth::ok("postgres", "SELECT 1 成功").with_details(serde_json::json!({
                "pool_size": self.pool.size(),
                "pool_idle": self.pool.num_idle(),
            })),
        )
    }
}

impl StorageAdapter for PostgresCanonicalStore {
    fn descriptor(&self) -> CapabilityDescriptor {
        CapabilityDescriptor::new(
            "postgres",
            env!("CARGO_PKG_VERSION"),
            &["canonical", "relational", "transactional", "event_outbox"],
        )
        .with_feature("json", Value::Bool(true))
        .with_feature("high_concurrent_write", Value::Bool(true))
        .with_feature("bulk_write", Value::Bool(true))
        .with_feature("transactions", Value::Bool(true))
    }
}

#[async_trait]
impl CanonicalStore for PostgresCanonicalStore {
    fn canonical_backend_id(&self) -> &'static str {
        "postgres"
    }
}

#[async_trait]
impl TransactionalStore for PostgresCanonicalStore {
    async fn begin(&self) -> Result<Box<dyn Transaction>, StorageError> {
        if self.tx.is_some() {
            // sqlx 其實能用 SAVEPOINT 疊，但巢狀交易的語意（內層 rollback 之後外層
            // 還能不能繼續）需要呼叫端明確決定。V0.2 沒有這種需求，先擋掉——
            // 讓它「看起來能用」但語意沒定義，比直接不支援危險。
            return Err(StorageError::UnsupportedCapability {
                backend: "postgres",
                capability: "nested_transaction",
            });
        }
        let tx = self.pool.begin().await.map_err(map_sqlx)?;
        Ok(Box::new(PostgresTransaction {
            store: PostgresCanonicalStore {
                pool: self.pool.clone(),
                tx: Some(std::sync::Arc::new(tokio::sync::Mutex::new(tx))),
            },
        }))
    }
}

/// 一條進行中的 PostgreSQL 交易。
///
/// 內含的 `store` 是一個**綁在這條交易上**的 `PostgresCanonicalStore`：
/// 交易內的 CRUD 走的是同一份 `RelationalStore` 實作，只是執行對象換成交易的連線。
///
/// **沒有 commit 就 drop 會回滾**：drop 時 sqlx 的 `Transaction::drop` 會排一個
/// ROLLBACK，連線歸還池子前執行。所以「處理到一半 return 了」不會留下半套資料。
pub struct PostgresTransaction {
    store: PostgresCanonicalStore,
}

impl std::fmt::Debug for PostgresTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresTransaction")
            .finish_non_exhaustive()
    }
}

impl PostgresTransaction {
    /// 取回底層 sqlx 交易。呼叫後這個 handle 就沒了（commit／rollback 各用一次）。
    fn into_inner(self) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, StorageError> {
        let arc = self.store.tx.ok_or_else(|| StorageError::Unknown {
            backend: "postgres",
            message: "交易 handle 沒有帶交易連線。這是 adapter 內部錯誤，請回報".into(),
        })?;
        std::sync::Arc::try_unwrap(arc)
            .map(tokio::sync::Mutex::into_inner)
            .map_err(|_| StorageError::Unknown {
                backend: "postgres",
                message: "交易仍被其他 handle 持有，無法結束。請確認沒有把交易 handle 複製出去"
                    .into(),
            })
    }
}

#[async_trait]
impl Transaction for PostgresTransaction {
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
impl RelationalStore for PostgresCanonicalStore {
    async fn put_source(&self, source: &Source) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO sources (
                id, name, source_type, platform, base_url, description, language, country,
                enabled, collection_policy, created_at, updated_at, last_seen
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
            ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                source_type = EXCLUDED.source_type,
                platform = EXCLUDED.platform,
                base_url = EXCLUDED.base_url,
                description = EXCLUDED.description,
                language = EXCLUDED.language,
                country = EXCLUDED.country,
                enabled = EXCLUDED.enabled,
                collection_policy = EXCLUDED.collection_policy,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at,
                last_seen = EXCLUDED.last_seen
            "#,
        )
        .bind(source.id)
        .bind(&source.name)
        .bind(encode_enum(&source.source_type)?)
        .bind(&source.platform)
        .bind(&source.base_url)
        .bind(&source.description)
        .bind(&source.language)
        .bind(&source.country)
        .bind(source.enabled)
        .bind(&source.collection_policy)
        .bind(source.created_at)
        .bind(source.updated_at)
        .bind(source.last_seen)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_source(&self, id: SourceId) -> Result<Option<Source>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM sources WHERE id = $1", id, mapping::source)
            .await
    }

    async fn delete_source(&self, id: SourceId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM sources WHERE id = $1", id)
            .await
    }

    async fn list_sources(
        &self,
        after: Option<SourceId>,
        limit: u32,
    ) -> Result<Vec<Source>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM sources
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::source).collect()
    }

    async fn put_network_rule(&self, rule: &NetworkRule) -> Result<(), StorageError> {
        let ports = ports_json(rule.ports.as_deref())?;
        sqlx::query(
            r#"
            INSERT INTO source_network_rules (
                id, source_id, cidr_or_host, ports, reason, approved_by,
                expires_at, created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (id) DO UPDATE SET
                source_id = EXCLUDED.source_id,
                cidr_or_host = EXCLUDED.cidr_or_host,
                ports = EXCLUDED.ports,
                reason = EXCLUDED.reason,
                approved_by = EXCLUDED.approved_by,
                expires_at = EXCLUDED.expires_at,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(rule.id)
        .bind(rule.source_id)
        .bind(&rule.cidr_or_host)
        .bind(&ports)
        .bind(&rule.reason)
        .bind(&rule.approved_by)
        .bind(rule.expires_at)
        .bind(rule.created_at)
        .bind(rule.updated_at)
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
            "SELECT * FROM source_network_rules WHERE id = $1",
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
            "SELECT * FROM source_network_rules WHERE source_id = $1 ORDER BY created_at, id",
        )
        .bind(source_id)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::network_rule).collect()
    }

    async fn delete_network_rule(&self, id: NetworkRuleId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM source_network_rules WHERE id = $1", id)
            .await
    }

    async fn put_connector(&self, connector: &Connector) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO connectors (
                id, source_id, name, "type", version, enabled, configuration, credential_reference,
                schedule, rate_limit, timeout, proxy_reference, checkpoint, last_run, last_success,
                status, error_count
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
            ON CONFLICT (id) DO UPDATE SET
                source_id = EXCLUDED.source_id,
                name = EXCLUDED.name,
                "type" = EXCLUDED."type",
                version = EXCLUDED.version,
                enabled = EXCLUDED.enabled,
                configuration = EXCLUDED.configuration,
                credential_reference = EXCLUDED.credential_reference,
                schedule = EXCLUDED.schedule,
                rate_limit = EXCLUDED.rate_limit,
                timeout = EXCLUDED.timeout,
                proxy_reference = EXCLUDED.proxy_reference,
                checkpoint = EXCLUDED.checkpoint,
                last_run = EXCLUDED.last_run,
                last_success = EXCLUDED.last_success,
                status = EXCLUDED.status,
                error_count = EXCLUDED.error_count
            "#,
        )
        .bind(connector.id)
        .bind(connector.source_id)
        .bind(&connector.name)
        .bind(&connector.connector_type)
        .bind(&connector.version)
        .bind(connector.enabled)
        .bind(&connector.configuration)
        .bind(&connector.credential_reference)
        .bind(&connector.schedule)
        .bind(&connector.rate_limit)
        .bind(&connector.timeout)
        .bind(&connector.proxy_reference)
        .bind(&connector.checkpoint)
        .bind(connector.last_run)
        .bind(connector.last_success)
        .bind(&connector.status)
        .bind(connector.error_count)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_connector(&self, id: ConnectorId) -> Result<Option<Connector>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM connectors WHERE id = $1",
            id,
            mapping::connector,
        )
        .await
    }

    async fn delete_connector(&self, id: ConnectorId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM connectors WHERE id = $1", id)
            .await
    }

    async fn list_enabled_connectors(&self) -> Result<Vec<Connector>, StorageError> {
        let rows = sqlx::query("SELECT * FROM connectors WHERE enabled = TRUE ORDER BY id")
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
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::boolean IS NULL OR enabled = $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(after)
        .bind(enabled)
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
        let result = sqlx::query(
            r#"
            UPDATE connectors SET
                status = COALESCE($2, status),
                last_run = COALESCE($3, last_run),
                last_success = COALESCE($4, last_success),
                error_count = COALESCE($5, error_count),
                checkpoint = CASE $6::text
                    WHEN 'replace' THEN $7::jsonb
                    WHEN 'merge' THEN
                        CASE
                            WHEN jsonb_typeof(COALESCE(checkpoint, '{}'::jsonb)) = 'object'
                                THEN COALESCE(checkpoint, '{}'::jsonb)
                                     || COALESCE($7, '{}'::jsonb)
                            ELSE COALESCE($7, '{}'::jsonb)
                        END
                    ELSE checkpoint
                END
            WHERE id = $1
            "#,
        )
        .bind(id)
        .bind(update.status.as_deref())
        .bind(update.last_run)
        .bind(update.last_success)
        .bind(update.error_count)
        .bind(mode)
        .bind(checkpoint)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
            ON CONFLICT (id) DO UPDATE SET
                workspace_id = EXCLUDED.workspace_id,
                name = EXCLUDED.name,
                description = EXCLUDED.description,
                status = EXCLUDED.status,
                priority = EXCLUDED.priority,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(collection.id)
        .bind(collection.workspace_id)
        .bind(&collection.name)
        .bind(&collection.description)
        .bind(&collection.status)
        .bind(collection.priority)
        .bind(collection.created_at)
        .bind(collection.updated_at)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_collection(&self, id: CollectionId) -> Result<Option<Collection>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM collections WHERE id = $1",
            id,
            mapping::collection,
        )
        .await
    }

    async fn delete_collection(&self, id: CollectionId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM collections WHERE id = $1", id)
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
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            r#"
            INSERT INTO collection_sources (collection_id, source_id)
            VALUES ($1, $2)
            ON CONFLICT DO NOTHING
            "#,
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
            r#"
            INSERT INTO collection_connectors (collection_id, connector_id)
            VALUES ($1, $2)
            ON CONFLICT DO NOTHING
            "#,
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
            r#"
            INSERT INTO collection_objects (collection_id, object_id)
            VALUES ($1, $2)
            ON CONFLICT DO NOTHING
            "#,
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
            r#"
            SELECT source_id AS id FROM collection_sources
            WHERE collection_id = $1
            ORDER BY source_id ASC
            LIMIT $2
            "#,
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
            r#"
            SELECT connector_id AS id FROM collection_connectors
            WHERE collection_id = $1
            ORDER BY connector_id ASC
            LIMIT $2
            "#,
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
            r#"
            SELECT object_id AS id FROM collection_objects
            WHERE collection_id = $1
            ORDER BY object_id ASC
            LIMIT $2
            "#,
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
            r#"
            SELECT collection_id AS id FROM collection_sources
            WHERE source_id = $1
            ORDER BY collection_id ASC
            LIMIT $2
            "#,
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
            r#"
            SELECT collection_id AS id FROM collection_connectors
            WHERE connector_id = $1
            ORDER BY collection_id ASC
            LIMIT $2
            "#,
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
            r#"
            SELECT collection_id AS id FROM raw_evidence_collections
            WHERE raw_evidence_id = $1
            ORDER BY collection_id ASC
            LIMIT $2
            "#,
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
            "DELETE FROM collection_sources WHERE collection_id = $1 AND source_id = $2",
        )
        .bind(collection_id)
        .bind(source_id)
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
            "DELETE FROM collection_connectors WHERE collection_id = $1 AND connector_id = $2",
        )
        .bind(collection_id)
        .bind(connector_id)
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
        // 多筆關聯必須同一個交易：逐筆寫在中途撞 FK 會留下「掛了一半」。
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
        // 集合本身與它的關聯同一個交易：關聯寫失敗時集合也不留下。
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
            "SELECT * FROM raw_evidence WHERE id = $1",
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
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            WHERE source_id = $1 AND ($2::uuid IS NULL OR id < $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(source_id)
        .bind(after)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::raw_evidence).collect()
    }

    async fn put_document(&self, document: &Document) -> Result<(), StorageError> {
        let labels =
            serde_json::to_value(&document.labels).map_err(|err| StorageError::Unknown {
                backend: "postgres",
                message: format!("序列化 documents.labels 失敗：{err}"),
            })?;
        sqlx::query(
            r#"
            INSERT INTO documents (
                id, object_type, schema_version, title, body, summary, language, author,
                published_at, modified_at, observed_at, collected_at, source_url, canonical_url,
                normalized_content_hash, confidence, labels, attributes,
                external_key, simhash, duplicate_of
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)
            ON CONFLICT (id) DO UPDATE SET
                object_type = EXCLUDED.object_type,
                schema_version = EXCLUDED.schema_version,
                title = EXCLUDED.title,
                body = EXCLUDED.body,
                summary = EXCLUDED.summary,
                language = EXCLUDED.language,
                author = EXCLUDED.author,
                published_at = EXCLUDED.published_at,
                modified_at = EXCLUDED.modified_at,
                observed_at = EXCLUDED.observed_at,
                collected_at = EXCLUDED.collected_at,
                source_url = EXCLUDED.source_url,
                canonical_url = EXCLUDED.canonical_url,
                normalized_content_hash = EXCLUDED.normalized_content_hash,
                confidence = EXCLUDED.confidence,
                labels = EXCLUDED.labels,
                attributes = EXCLUDED.attributes,
                external_key = EXCLUDED.external_key,
                simhash = EXCLUDED.simhash,
                duplicate_of = EXCLUDED.duplicate_of
            "#,
        )
        .bind(document.id)
        .bind(encode_enum(&document.object_type)?)
        .bind(&document.schema_version)
        .bind(&document.title)
        .bind(&document.body)
        .bind(&document.summary)
        .bind(&document.language)
        .bind(&document.author)
        .bind(document.published_at)
        .bind(document.modified_at)
        .bind(document.observed_at)
        .bind(document.collected_at)
        .bind(&document.source_url)
        .bind(&document.canonical_url)
        .bind(&document.normalized_content_hash)
        .bind(document.confidence)
        .bind(labels)
        .bind(&document.attributes)
        .bind(&document.external_key)
        .bind(document.simhash)
        .bind(document.duplicate_of)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_document(&self, id: DocumentId) -> Result<Option<Document>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM documents WHERE id = $1",
            id,
            mapping::document,
        )
        .await
    }

    async fn delete_document(&self, id: DocumentId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM documents WHERE id = $1", id)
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
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR object_type = $2)
              AND ($3::boolean OR duplicate_of IS NULL)
            ORDER BY id DESC
            LIMIT $4
            "#,
        )
        .bind(after)
        .bind(object_type)
        .bind(include_duplicates)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            ON CONFLICT (id) DO UPDATE SET
                entity_type = EXCLUDED.entity_type,
                name = EXCLUDED.name,
                normalized_name = EXCLUDED.normalized_name,
                description = EXCLUDED.description,
                confidence = EXCLUDED.confidence,
                first_seen = EXCLUDED.first_seen,
                last_seen = EXCLUDED.last_seen,
                merged_into = EXCLUDED.merged_into,
                attributes = EXCLUDED.attributes
            "#,
        )
        .bind(entity.id)
        .bind(encode_enum(&entity.entity_type)?)
        .bind(&entity.name)
        .bind(&entity.normalized_name)
        .bind(&entity.description)
        .bind(entity.confidence)
        .bind(entity.first_seen)
        .bind(entity.last_seen)
        .bind(entity.merged_into)
        .bind(&entity.attributes)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_entity(&self, id: EntityId) -> Result<Option<Entity>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM entities WHERE id = $1", id, mapping::entity)
            .await
    }

    async fn delete_entity(&self, id: EntityId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM entities WHERE id = $1", id)
            .await
    }

    async fn find_entity_by_normalized_name(
        &self,
        entity_type: EntityType,
        normalized_name: &str,
    ) -> Result<Option<Entity>, StorageError> {
        let row =
            sqlx::query("SELECT * FROM entities WHERE entity_type = $1 AND normalized_name = $2")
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
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR entity_type = $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(after)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            ON CONFLICT (id) DO UPDATE SET
                source_object_id = EXCLUDED.source_object_id,
                relationship_type = EXCLUDED.relationship_type,
                target_object_id = EXCLUDED.target_object_id,
                confidence = EXCLUDED.confidence,
                first_seen = EXCLUDED.first_seen,
                last_seen = EXCLUDED.last_seen,
                evidence_count = EXCLUDED.evidence_count,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(relationship.id)
        .bind(relationship.source_object_id)
        .bind(encode_enum(&relationship.relationship_type)?)
        .bind(relationship.target_object_id)
        .bind(relationship.confidence)
        .bind(relationship.first_seen)
        .bind(relationship.last_seen)
        .bind(relationship.evidence_count)
        .bind(relationship.created_at)
        .bind(relationship.updated_at)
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
            "SELECT * FROM relationships WHERE id = $1",
            id,
            mapping::relationship,
        )
        .await
    }

    async fn delete_relationship(&self, id: RelationshipId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM relationships WHERE id = $1", id)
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
            WHERE source_object_id = $1 OR target_object_id = $1
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(object_id)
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
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR relationship_type = $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(after)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7)
            ON CONFLICT (id) DO UPDATE SET
                relationship_id = EXCLUDED.relationship_id,
                object_id = EXCLUDED.object_id,
                raw_evidence_id = EXCLUDED.raw_evidence_id,
                excerpt = EXCLUDED.excerpt,
                confidence = EXCLUDED.confidence,
                created_at = EXCLUDED.created_at
            "#,
        )
        .bind(evidence.id)
        .bind(evidence.relationship_id)
        .bind(evidence.object_id)
        .bind(evidence.raw_evidence_id)
        .bind(&evidence.excerpt)
        .bind(evidence.confidence)
        .bind(evidence.created_at)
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
            "SELECT * FROM relationship_evidence WHERE id = $1",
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
        let rows = sqlx::query(
            r#"
            SELECT * FROM relationship_evidence
            WHERE relationship_id = $1
            ORDER BY created_at ASC, id ASC
            LIMIT $2
            "#,
        )
        .bind(relationship_id)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
            ON CONFLICT (id) DO UPDATE SET
                event_type = EXCLUDED.event_type,
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time,
                confidence = EXCLUDED.confidence,
                status = EXCLUDED.status,
                attributes = EXCLUDED.attributes,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(event.id)
        .bind(&event.event_type)
        .bind(&event.title)
        .bind(&event.description)
        .bind(event.start_time)
        .bind(event.end_time)
        .bind(event.confidence)
        .bind(&event.status)
        .bind(&event.attributes)
        .bind(event.created_at)
        .bind(event.updated_at)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_event(&self, id: EventId) -> Result<Option<Event>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM events WHERE id = $1", id, mapping::event)
            .await
    }

    async fn delete_event(&self, id: EventId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM events WHERE id = $1", id).await
    }

    async fn list_events(
        &self,
        after: Option<EventId>,
        limit: u32,
    ) -> Result<Vec<Event>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM events
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (id) DO UPDATE SET
                subject_id = EXCLUDED.subject_id,
                action = EXCLUDED.action,
                parent_id = EXCLUDED.parent_id,
                raw_evidence_id = EXCLUDED.raw_evidence_id,
                processor = EXCLUDED.processor,
                processor_version = EXCLUDED.processor_version,
                timestamp = EXCLUDED.timestamp,
                metadata = EXCLUDED.metadata
            "#,
        )
        .bind(provenance.id)
        .bind(provenance.subject_id)
        .bind(&provenance.action)
        .bind(provenance.parent_id)
        .bind(provenance.raw_evidence_id)
        .bind(&provenance.processor)
        .bind(&provenance.processor_version)
        .bind(provenance.timestamp)
        .bind(&provenance.metadata)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_provenance(&self, id: ProvenanceId) -> Result<Option<Provenance>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM provenance WHERE id = $1",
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
            "SELECT * FROM provenance WHERE raw_evidence_id = $1 ORDER BY timestamp, id",
        )
        .bind(raw_evidence_id)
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
            sqlx::query("SELECT * FROM provenance WHERE subject_id = $1 ORDER BY timestamp, id")
                .bind(subject_id)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            ON CONFLICT (id) DO UPDATE SET
                "type" = EXCLUDED."type",
                status = EXCLUDED.status,
                correlation_id = EXCLUDED.correlation_id,
                created_at = EXCLUDED.created_at,
                started_at = EXCLUDED.started_at,
                completed_at = EXCLUDED.completed_at,
                retry_count = EXCLUDED.retry_count,
                error = EXCLUDED.error,
                parameters = EXCLUDED.parameters
            "#,
        )
        .bind(job.id)
        .bind(&job.job_type)
        .bind(encode_enum(&job.status)?)
        .bind(job.correlation_id)
        .bind(job.created_at)
        .bind(job.started_at)
        .bind(job.completed_at)
        .bind(job.retry_count)
        .bind(&job.error)
        .bind(job.parameters.clone())
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_job(&self, id: JobId) -> Result<Option<Job>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM jobs WHERE id = $1", id, mapping::job)
            .await
    }

    async fn delete_job(&self, id: JobId) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM jobs WHERE id = $1", id).await
    }

    async fn list_jobs(&self, after: Option<JobId>, limit: u32) -> Result<Vec<Job>, StorageError> {
        let limit = i64::from(limit.clamp(1, 100));
        let rows = sqlx::query(
            r#"
            SELECT * FROM jobs
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            WHERE status = $1 AND ($2::uuid IS NULL OR id < $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(encode_enum(&status)?)
        .bind(after)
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
            WHERE status = $1 AND "type" = $2 AND ($3::uuid IS NULL OR id < $3)
            ORDER BY id DESC
            LIMIT $4
            "#,
        )
        .bind(encode_enum(&status)?)
        .bind(job_type)
        .bind(after)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::job).collect()
    }

    async fn purge_jobs(&self, filter: &JobPurgeFilter) -> Result<u64, StorageError> {
        filter.validate()?;
        let statuses = filter.encoded_statuses()?;
        let result = sqlx::query(
            r#"
            DELETE FROM jobs
            WHERE id IN (
                SELECT id FROM jobs
                WHERE "type" = $1
                  AND status = ANY($2::text[])
                  AND completed_at IS NOT NULL
                  AND completed_at < $3
                ORDER BY completed_at
                LIMIT $4
            )
            "#,
        )
        .bind(&filter.job_type)
        .bind(&statuses)
        .bind(filter.older_than)
        .bind(i64::from(filter.limit))
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected())
    }

    async fn count_purgeable_jobs(&self, filter: &JobPurgeFilter) -> Result<u64, StorageError> {
        filter.validate_scope()?;
        let statuses = filter.encoded_statuses()?;
        let count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::bigint FROM jobs
            WHERE "type" = $1
              AND status = ANY($2::text[])
              AND completed_at IS NOT NULL
              AND completed_at < $3
            "#,
        )
        .bind(&filter.job_type)
        .bind(&statuses)
        .bind(filter.older_than)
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
            SET status = $1, completed_at = $2, error = $3
            WHERE "type" = 'collect' AND status = $4
            "#,
        )
        .bind(&failed)
        .bind(now)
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
        let types: Vec<String> = job_types.iter().map(|t| (*t).to_string()).collect();
        let result = sqlx::query(
            r#"
            UPDATE jobs
            SET status = $1, completed_at = $2, error = $3
            WHERE "type" = ANY($4::text[]) AND status = $5
            "#,
        )
        .bind(&failed)
        .bind(now)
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
            WHERE external_key = $1 AND id < $2
            ORDER BY id ASC
            LIMIT $3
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
            WHERE canonical_url = $1 AND id < $2
            ORDER BY id ASC
            LIMIT $3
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
            WHERE normalized_content_hash = $1 AND id < $2
            ORDER BY id ASC
            LIMIT $3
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
        // 內層子查詢先把掃描範圍夾成「最近 scan_limit 筆有 fingerprint 的 Document」
        // （走 idx_documents_simhash_recent），外層才算 Hamming 距離。
        // `#` 是 PostgreSQL 的位元 XOR；bit_count 只吃 bit／bytea，所以要先 ::bit(64)。
        // 距離計算留在 DB 端，不把整個掃描範圍搬回程式。
        let rows = sqlx::query(
            r#"
            SELECT c.id, c.simhash
            FROM (
                SELECT id, simhash FROM documents
                WHERE simhash IS NOT NULL AND id < $1
                ORDER BY id DESC
                LIMIT $4
            ) AS c
            WHERE bit_count((c.simhash # $2)::bit(64)) <= $3
            ORDER BY c.id ASC
            "#,
        )
        .bind(before)
        .bind(fingerprint)
        .bind(i64::from(max_distance))
        .bind(clamp_scan_limit(scan_limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::simhash_candidate).collect()
    }

    async fn put_duplicate_group(&self, group: &DuplicateGroup) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO duplicate_groups (
                id, canonical_object_id, member_object_id, member_raw_evidence_id,
                method, similarity, first_seen, model
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
            ON CONFLICT (id) DO UPDATE SET
                canonical_object_id = EXCLUDED.canonical_object_id,
                member_object_id = EXCLUDED.member_object_id,
                member_raw_evidence_id = EXCLUDED.member_raw_evidence_id,
                method = EXCLUDED.method,
                similarity = EXCLUDED.similarity,
                first_seen = EXCLUDED.first_seen,
                model = EXCLUDED.model
            "#,
        )
        .bind(group.id)
        .bind(group.canonical_object_id)
        .bind(group.member_object_id)
        .bind(group.member_raw_evidence_id)
        .bind(&group.method)
        .bind(group.similarity)
        .bind(group.first_seen)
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
            "SELECT * FROM duplicate_groups WHERE id = $1",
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
            "SELECT * FROM duplicate_groups WHERE member_object_id = $1",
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
            WHERE canonical_object_id = $1
            ORDER BY first_seen ASC, id ASC
            LIMIT $2
            "#,
        )
        .bind(canonical_object_id)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
            ON CONFLICT (id) DO UPDATE SET
                object_id = EXCLUDED.object_id,
                entity_id = EXCLUDED.entity_id,
                extractor = EXCLUDED.extractor,
                extractor_version = EXCLUDED.extractor_version,
                confidence = EXCLUDED.confidence,
                text_offset = EXCLUDED.text_offset,
                excerpt = EXCLUDED.excerpt
            "#,
        )
        .bind(extraction.id)
        .bind(extraction.object_id)
        .bind(extraction.entity_id)
        .bind(&extraction.extractor)
        .bind(&extraction.extractor_version)
        .bind(extraction.confidence)
        .bind(extraction.text_offset)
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
            "SELECT * FROM entity_extractions WHERE id = $1",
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
            "SELECT * FROM entity_extractions WHERE object_id = $1 ORDER BY id ASC LIMIT $2",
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
            "SELECT * FROM entity_extractions WHERE entity_id = $1 ORDER BY id ASC LIMIT $2",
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
        // provenance.action = 'derived_from' 對齊 normalizer::ACTION_DERIVED。
        // JOIN 欄位：p.subject_id = ee.object_id（Document id）、
        // re.id = p.raw_evidence_id。DISTINCT 在 SQL 層做，避免 limit
        // 截在去重之前。
        let rows: Vec<(uuid::Uuid,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT re.source_id
            FROM entity_extractions ee
            JOIN provenance p ON p.subject_id = ee.object_id AND p.action = 'derived_from'
            JOIN raw_evidence re ON re.id = p.raw_evidence_id
            WHERE ee.entity_id = $1
            ORDER BY re.source_id
            LIMIT $2
            "#,
        )
        .bind(entity_id)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    // ===== V0.2 =====

    async fn put_entity_alias(&self, alias: &EntityAlias) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO entity_aliases (
                id, entity_id, alias, alias_type, source_id, confidence, first_seen, last_seen
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
            ON CONFLICT (id) DO UPDATE SET
                entity_id = EXCLUDED.entity_id,
                alias = EXCLUDED.alias,
                alias_type = EXCLUDED.alias_type,
                source_id = EXCLUDED.source_id,
                confidence = EXCLUDED.confidence,
                first_seen = EXCLUDED.first_seen,
                last_seen = EXCLUDED.last_seen
            "#,
        )
        .bind(alias.id)
        .bind(alias.entity_id)
        .bind(&alias.alias)
        .bind(&alias.alias_type)
        .bind(alias.source_id)
        .bind(alias.confidence)
        .bind(alias.first_seen)
        .bind(alias.last_seen)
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
            "SELECT * FROM entity_aliases WHERE id = $1",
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
            "SELECT * FROM entity_aliases WHERE entity_id = $1 ORDER BY id ASC LIMIT $2",
        )
        .bind(entity_id)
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
            sqlx::query("SELECT * FROM entity_aliases WHERE alias = $1 ORDER BY id ASC LIMIT $2")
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (id) DO UPDATE SET
                entity_id = EXCLUDED.entity_id,
                namespace = EXCLUDED.namespace,
                value = EXCLUDED.value,
                normalized_value = EXCLUDED.normalized_value,
                confidence = EXCLUDED.confidence,
                source_id = EXCLUDED.source_id,
                first_seen = EXCLUDED.first_seen,
                last_seen = EXCLUDED.last_seen
            "#,
        )
        .bind(identifier.id)
        .bind(identifier.entity_id)
        .bind(&identifier.namespace)
        .bind(&identifier.value)
        .bind(&identifier.normalized_value)
        .bind(identifier.confidence)
        .bind(identifier.source_id)
        .bind(identifier.first_seen)
        .bind(identifier.last_seen)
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
            "SELECT * FROM entity_identifiers WHERE id = $1",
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
            "SELECT * FROM entity_identifiers WHERE entity_id = $1 ORDER BY id ASC LIMIT $2",
        )
        .bind(entity_id)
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
            "SELECT * FROM entity_identifiers WHERE namespace = $1 AND normalized_value = $2",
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
            "SELECT * FROM entity_identifiers WHERE normalized_value = $1 ORDER BY id ASC LIMIT $2",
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (id) DO UPDATE SET
                entity_a_id = EXCLUDED.entity_a_id,
                entity_b_id = EXCLUDED.entity_b_id,
                score = EXCLUDED.score,
                method = EXCLUDED.method,
                evidence = EXCLUDED.evidence,
                status = EXCLUDED.status,
                created_at = EXCLUDED.created_at,
                reviewed_at = EXCLUDED.reviewed_at
            "#,
        )
        .bind(candidate.id)
        .bind(candidate.entity_a_id)
        .bind(candidate.entity_b_id)
        .bind(candidate.score)
        .bind(&candidate.method)
        .bind(&candidate.evidence)
        .bind(encode_enum(&candidate.status)?)
        .bind(candidate.created_at)
        .bind(candidate.reviewed_at)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn upsert_resolution_candidate(
        &self,
        candidate: &ResolutionCandidate,
    ) -> Result<ResolutionCandidate, StorageError> {
        // 只有既有列仍是 pending 才刷新 score／evidence；已處理的列 DO UPDATE 的
        // WHERE 不成立，RETURNING 回零列，再讀一次既有列回傳。
        // id／status／created_at／reviewed_at 一律保留既有值（不在 SET 裡）。
        let pending = encode_enum(&ResolutionStatus::Pending)?;
        let row = sqlx::query(
            r#"
            INSERT INTO resolution_candidates (
                id, entity_a_id, entity_b_id, score, method, evidence, status,
                created_at, reviewed_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (entity_a_id, entity_b_id, method) DO UPDATE SET
                score = EXCLUDED.score,
                evidence = EXCLUDED.evidence
            WHERE resolution_candidates.status = $10
            RETURNING *
            "#,
        )
        .bind(candidate.id)
        .bind(candidate.entity_a_id)
        .bind(candidate.entity_b_id)
        .bind(candidate.score)
        .bind(&candidate.method)
        .bind(&candidate.evidence)
        .bind(encode_enum(&candidate.status)?)
        .bind(candidate.created_at)
        .bind(candidate.reviewed_at)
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
            WHERE entity_a_id = $1 AND entity_b_id = $2 AND method = $3
            "#,
        )
        .bind(candidate.entity_a_id)
        .bind(candidate.entity_b_id)
        .bind(&candidate.method)
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?
        .ok_or_else(|| StorageError::Unknown {
            backend: "postgres",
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
            "SELECT * FROM resolution_candidates WHERE id = $1",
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR status = $2)
              AND ($4::text IS NULL OR method = $4)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(after)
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
            WHERE (entity_a_id = $1 OR entity_b_id = $1)
              AND ($2::text IS NULL OR status = $2)
              AND ($3::uuid IS NULL OR id < $3)
            ORDER BY id DESC
            LIMIT $4
            "#,
        )
        .bind(entity_id)
        .bind(status)
        .bind(after)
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
            "UPDATE resolution_candidates SET status = $2, reviewed_at = $3 WHERE id = $1",
        )
        .bind(id)
        .bind(encode_enum(&status)?)
        .bind(reviewed_at)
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
            UPDATE resolution_candidates SET status = $3, reviewed_at = $4
            WHERE id = $1 AND status = $2
            "#,
        )
        .bind(id)
        .bind(encode_enum(&expected)?)
        .bind(encode_enum(&status)?)
        .bind(reviewed_at)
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
            UPDATE resolution_candidates SET status = $3, reviewed_at = $4
            WHERE entity_a_id = $1 AND entity_b_id = $2 AND status = $5
            "#,
        )
        .bind(a)
        .bind(b)
        .bind(encode_enum(&status)?)
        .bind(reviewed_at)
        .bind(encode_enum(&ResolutionStatus::Pending)?)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected())
    }

    async fn put_merge_history(&self, history: &MergeHistory) -> Result<(), StorageError> {
        let repointed = serde_json::to_value(&history.repointed_references).map_err(|err| {
            StorageError::Unknown {
                backend: "postgres",
                message: format!("序列化 merge_history.repointed_references 失敗：{err}"),
            }
        })?;
        let merged_relationships =
            serde_json::to_value(&history.merged_relationships).map_err(|err| {
                StorageError::Unknown {
                    backend: "postgres",
                    message: format!("序列化 merge_history.merged_relationships 失敗：{err}"),
                }
            })?;
        sqlx::query(
            r#"
            INSERT INTO merge_history (
                id, survivor_id, merged_id, reason, operator, timestamp,
                repointed_references, merged_relationships, undone_at,
                auto_approval_audit
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            ON CONFLICT (id) DO UPDATE SET
                survivor_id = EXCLUDED.survivor_id,
                merged_id = EXCLUDED.merged_id,
                reason = EXCLUDED.reason,
                operator = EXCLUDED.operator,
                timestamp = EXCLUDED.timestamp,
                repointed_references = EXCLUDED.repointed_references,
                merged_relationships = EXCLUDED.merged_relationships,
                undone_at = EXCLUDED.undone_at,
                auto_approval_audit = EXCLUDED.auto_approval_audit
            "#,
        )
        .bind(history.id)
        .bind(history.survivor_id)
        .bind(history.merged_id)
        .bind(&history.reason)
        .bind(&history.operator)
        .bind(history.timestamp)
        .bind(repointed)
        .bind(merged_relationships)
        .bind(history.undone_at)
        .bind(history.auto_approval_audit.clone())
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
            "SELECT * FROM merge_history WHERE id = $1",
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
        // 兩端都算。idx_merge_history_survivor 與 idx_merge_history_merged 都在，
        // PostgreSQL 會走 bitmap OR（理由同 list_relationships_by_object）。
        let rows = sqlx::query(
            r#"
            SELECT * FROM merge_history
            WHERE survivor_id = $1 OR merged_id = $1
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(entity_id)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::merge_history).collect()
    }

    async fn put_failed_event(&self, event: &FailedEvent) -> Result<FailedEvent, StorageError> {
        // 自然鍵是 (topic, partition, offset)，不是 id。衝突時 attempt_count 由 DB 累加，
        // id / first_seen 保留既有列的值——所以必須 RETURNING 把實際存下來的列帶回去，
        // 呼叫端拿自己產生的 id 是查不到東西的。
        let row = sqlx::query(
            r#"
            INSERT INTO failed_events (
                id, topic, partition, "offset", consumer_group, failure_reason,
                attempt_count, envelope, first_seen, last_seen, replayed_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
            ON CONFLICT (topic, partition, "offset") DO UPDATE SET
                consumer_group = EXCLUDED.consumer_group,
                failure_reason = EXCLUDED.failure_reason,
                attempt_count = failed_events.attempt_count + 1,
                envelope = EXCLUDED.envelope,
                last_seen = EXCLUDED.last_seen,
                replayed_at = EXCLUDED.replayed_at
            RETURNING *
            "#,
        )
        .bind(event.id)
        .bind(&event.topic)
        .bind(event.partition)
        .bind(event.offset)
        .bind(&event.consumer_group)
        .bind(&event.failure_reason)
        .bind(event.attempt_count)
        .bind(&event.envelope)
        .bind(event.first_seen)
        .bind(event.last_seen)
        .bind(event.replayed_at)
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
            "SELECT * FROM failed_events WHERE id = $1",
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
            WHERE ($1::uuid IS NULL OR id < $1)
            ORDER BY id DESC
            LIMIT $2
            "#,
        )
        .bind(after)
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR topic = $2)
              AND ($3::bool = FALSE OR replayed_at IS NULL)
            ORDER BY id DESC
            LIMIT $4
            "#,
        )
        .bind(after)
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
        let result = sqlx::query("UPDATE failed_events SET replayed_at = $2 WHERE id = $1")
            .bind(id)
            .bind(replayed_at)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
            "#,
        )
        .bind(embedding.id)
        .bind(embedding.target_id)
        .bind(encode_enum(&embedding.target_type)?)
        .bind(&embedding.model)
        .bind(&embedding.model_version)
        .bind(embedding.dimensions)
        .bind(&embedding.content_hash)
        .bind(embedding.created_at)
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
            WHERE target_id = $1 AND target_type = $2 AND model = $3 AND content_hash = $4
            "#,
        )
        .bind(target_id)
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
            WHERE target_id = $1 AND target_type = $2
            ORDER BY id ASC
            LIMIT $3
            "#,
        )
        .bind(target_id)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
            ON CONFLICT (id) DO UPDATE SET
                collection_id = EXCLUDED.collection_id,
                seed_type = EXCLUDED.seed_type,
                value = EXCLUDED.value,
                entity_id = EXCLUDED.entity_id,
                priority = EXCLUDED.priority,
                confidence = EXCLUDED.confidence,
                origin = EXCLUDED.origin,
                status = EXCLUDED.status,
                depth = EXCLUDED.depth,
                created_at = EXCLUDED.created_at
            "#,
        )
        .bind(seed.id)
        .bind(seed.collection_id)
        .bind(encode_enum(&seed.seed_type)?)
        .bind(&seed.value)
        .bind(seed.entity_id)
        .bind(seed.priority)
        .bind(seed.confidence)
        .bind(encode_enum(&seed.origin)?)
        .bind(&seed.status)
        .bind(seed.depth)
        .bind(seed.created_at)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_seed(&self, id: SeedId) -> Result<Option<Seed>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM seeds WHERE id = $1", id, mapping::seed)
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR status = $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(after)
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
            WHERE collection_id = $1
              AND ($2::text IS NULL OR status = $2)
              AND ($3::uuid IS NULL OR id < $3)
            ORDER BY id DESC
            LIMIT $4
            "#,
        )
        .bind(collection_id)
        .bind(status)
        .bind(after)
        .bind(clamp_limit(limit))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::seed).collect()
    }

    async fn update_seed_status(&self, id: SeedId, status: &str) -> Result<bool, StorageError> {
        let result = sqlx::query("UPDATE seeds SET status = $2 WHERE id = $1")
            .bind(id)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
            ON CONFLICT (id) DO UPDATE SET
                candidate_type = EXCLUDED.candidate_type,
                value = EXCLUDED.value,
                normalized_value = EXCLUDED.normalized_value,
                collection_id = EXCLUDED.collection_id,
                discovered_by = EXCLUDED.discovered_by,
                discovery_method = EXCLUDED.discovery_method,
                confidence = EXCLUDED.confidence,
                score = EXCLUDED.score,
                status = EXCLUDED.status,
                depth = EXCLUDED.depth,
                created_at = EXCLUDED.created_at,
                reviewed_at = EXCLUDED.reviewed_at
            "#,
        )
        .bind(candidate.id)
        .bind(encode_enum(&candidate.candidate_type)?)
        .bind(&candidate.value)
        .bind(&candidate.normalized_value)
        .bind(candidate.collection_id)
        .bind(&candidate.discovered_by)
        .bind(&candidate.discovery_method)
        .bind(candidate.confidence)
        .bind(candidate.score)
        .bind(encode_enum(&candidate.status)?)
        .bind(candidate.depth)
        .bind(candidate.created_at)
        .bind(candidate.reviewed_at)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_candidate(&self, id: CandidateId) -> Result<Option<Candidate>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM candidates WHERE id = $1",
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR status = $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(after)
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
            WHERE collection_id = $1
              AND ($2::text IS NULL OR status = $2)
              AND ($3::uuid IS NULL OR id < $3)
            ORDER BY id DESC
            LIMIT $4
            "#,
        )
        .bind(collection_id)
        .bind(status)
        .bind(after)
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
            SET status = $2, reviewed_at = $3
            WHERE id = $1 AND status IS DISTINCT FROM $2
            "#,
        )
        .bind(id)
        .bind(encode_enum(&status)?)
        .bind(reviewed_at)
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
            // 查自然鍵 → 寫候選 → 查證據 → 寫證據，四步要同一個交易：
            // 中途失敗不能留下「候選建了、證據沒寫」（Acceptance C 會答不出為什麼）。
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
                // 不帶衝突目標的 DO NOTHING 同時涵蓋 PK 與自然鍵唯一索引。
                // 併發的另一個交易先插入同鍵時，這裡會等它 commit 後回 0 列，
                // 接著的 SELECT（READ COMMITTED，新快照）讀得到那一筆。
                let inserted = sqlx::query(
                    r#"
                    INSERT INTO candidates (
                        id, candidate_type, value, normalized_value, collection_id, discovered_by,
                        discovery_method, confidence, score, status, depth, created_at, reviewed_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
                    ON CONFLICT DO NOTHING
                    "#,
                )
                .bind(candidate.id)
                .bind(&candidate_type)
                .bind(&candidate.value)
                .bind(&candidate.normalized_value)
                .bind(collection_id)
                .bind(&candidate.discovered_by)
                .bind(&candidate.discovery_method)
                .bind(candidate.confidence)
                .bind(candidate.score)
                .bind(encode_enum(&candidate.status)?)
                .bind(candidate.depth)
                .bind(candidate.created_at)
                .bind(candidate.reviewed_at)
                .execute(self.conn().await?.as_mut())
                .await
                .map_err(map_sqlx)?;
                if inserted.rows_affected() > 0 {
                    (candidate.id, true)
                } else {
                    let existing: Option<(uuid::Uuid,)> = sqlx::query_as(
                        r#"
                        SELECT id FROM candidates
                        WHERE collection_id = $1 AND candidate_type = $2 AND normalized_value = $3
                        "#,
                    )
                    .bind(collection_id)
                    .bind(&candidate_type)
                    .bind(&candidate.normalized_value)
                    .fetch_optional(self.conn().await?.as_mut())
                    .await
                    .map_err(map_sqlx)?;
                    let (id,) = existing.ok_or_else(|| StorageError::Conflict {
                        message: format!(
                            "candidate `{}` 寫入被略過，但用自然鍵讀不到既有列——\
                             代表撞到的是主鍵（同一個 id、不同自然鍵）。請確認呼叫端每次用新的 id",
                            candidate.id
                        ),
                    })?;
                    (id, false)
                }
            }
        };

        // 鎖住候選列再查證據：candidate_evidence 沒有內容唯一約束（欄位可為 NULL），
        // 不鎖的話兩個 worker 同時對同一實體重跑，兩邊 EXISTS 都看不到對方未 commit
        // 的證據，各寫一列，「完全冪等」的契約就破了。鎖到交易結束，同一候選的證據
        // 寫入因此排隊；不同候選互不影響。（SQLite 不需要：上面的 INSERT 已取得
        // 整個資料庫的寫鎖。）
        sqlx::query("SELECT 1 FROM candidates WHERE id = $1 FOR UPDATE")
            .bind(candidate_id)
            .execute(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;

        let (exists,): (bool,) = sqlx::query_as(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM candidate_evidence
                WHERE candidate_id = $1
                  AND object_id IS NOT DISTINCT FROM $2
                  AND entity_id IS NOT DISTINCT FROM $3
                  AND relationship_id IS NOT DISTINCT FROM $4
                  AND raw_evidence_id IS NOT DISTINCT FROM $5
                  AND reason = $6
            )
            "#,
        )
        .bind(candidate_id)
        .bind(evidence.object_id)
        .bind(evidence.entity_id)
        .bind(evidence.relationship_id)
        .bind(evidence.raw_evidence_id)
        .bind(&evidence.reason)
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (id) DO UPDATE SET
                candidate_id = EXCLUDED.candidate_id,
                object_id = EXCLUDED.object_id,
                entity_id = EXCLUDED.entity_id,
                relationship_id = EXCLUDED.relationship_id,
                raw_evidence_id = EXCLUDED.raw_evidence_id,
                reason = EXCLUDED.reason,
                weight = EXCLUDED.weight,
                created_at = EXCLUDED.created_at
            "#,
        )
        .bind(evidence.id)
        .bind(evidence.candidate_id)
        .bind(evidence.object_id)
        .bind(evidence.entity_id)
        .bind(evidence.relationship_id)
        .bind(evidence.raw_evidence_id)
        .bind(&evidence.reason)
        .bind(evidence.weight)
        .bind(evidence.created_at)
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
            "SELECT * FROM candidate_evidence WHERE id = $1",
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
            "SELECT * FROM candidate_evidence WHERE candidate_id = $1 ORDER BY id DESC LIMIT $2",
        )
        .bind(candidate_id)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
            ON CONFLICT (id) DO UPDATE SET
                task_type = EXCLUDED.task_type,
                provider = EXCLUDED.provider,
                model = EXCLUDED.model,
                model_version = EXCLUDED.model_version,
                prompt_version = EXCLUDED.prompt_version,
                input_reference = EXCLUDED.input_reference,
                output = EXCLUDED.output,
                confidence = EXCLUDED.confidence,
                tokens = EXCLUDED.tokens,
                estimated_cost = EXCLUDED.estimated_cost,
                duration_ms = EXCLUDED.duration_ms,
                created_at = EXCLUDED.created_at
            "#,
        )
        .bind(run.id)
        .bind(&run.task_type)
        .bind(&run.provider)
        .bind(&run.model)
        .bind(&run.model_version)
        .bind(&run.prompt_version)
        .bind(&run.input_reference)
        .bind(&run.output)
        .bind(run.confidence)
        .bind(run.tokens)
        .bind(run.estimated_cost)
        .bind(run.duration_ms)
        .bind(run.created_at)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn get_ai_run(&self, id: AiRunId) -> Result<Option<AiRun>, StorageError> {
        self.fetch_optional_mapped("SELECT * FROM ai_runs WHERE id = $1", id, mapping::ai_run)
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
            WHERE ($1::uuid IS NULL OR id < $1)
              AND ($2::text IS NULL OR task_type = $2)
            ORDER BY id DESC
            LIMIT $3
            "#,
        )
        .bind(after)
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
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (collection_id) DO UPDATE SET
                max_candidates_per_run = EXCLUDED.max_candidates_per_run,
                max_requests_per_run = EXCLUDED.max_requests_per_run,
                max_ai_calls_per_run = EXCLUDED.max_ai_calls_per_run,
                max_depth = EXCLUDED.max_depth,
                daily_request_budget = EXCLUDED.daily_request_budget,
                daily_ai_budget = EXCLUDED.daily_ai_budget,
                created_at = EXCLUDED.created_at,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(budget.collection_id)
        .bind(budget.max_candidates_per_run)
        .bind(budget.max_requests_per_run)
        .bind(budget.max_ai_calls_per_run)
        .bind(budget.max_depth)
        .bind(budget.daily_request_budget)
        .bind(budget.daily_ai_budget)
        .bind(budget.created_at)
        .bind(budget.updated_at)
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
            "SELECT * FROM collection_budgets WHERE collection_id = $1",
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
             WHERE collection_id = $1 AND usage_date = $2",
        )
        .bind(collection_id)
        .bind(date)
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
            WHERE usage_date = $1
              AND (requests_used > 0 OR ai_calls_used > 0)
            ORDER BY ai_calls_used DESC, requests_used DESC, collection_id
            LIMIT $2
            "#,
        )
        .bind(date)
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
impl EventOutboxStore for PostgresCanonicalStore {
    async fn enqueue_outbox(&self, event: &OutboxEvent) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO event_outbox (
                id, topic, partition_key, correlation_id, payload, source_service,
                created_at, attempts, last_error, next_attempt_at, published_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
        )
        .bind(event.id)
        .bind(&event.topic)
        .bind(&event.partition_key)
        .bind(event.correlation_id)
        .bind(&event.payload)
        .bind(&event.source_service)
        .bind(event.created_at)
        .bind(event.attempts)
        .bind(&event.last_error)
        .bind(event.next_attempt_at)
        .bind(event.published_at)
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
            UPDATE event_outbox AS e
            SET attempts = e.attempts + 1,
                next_attempt_at = $1
            FROM (
                SELECT id
                FROM event_outbox
                WHERE published_at IS NULL
                  AND next_attempt_at <= $2
                ORDER BY created_at ASC
                LIMIT $3
                FOR UPDATE SKIP LOCKED
            ) AS picked
            WHERE e.id = picked.id
            RETURNING e.id, e.topic, e.partition_key, e.correlation_id, e.payload,
                      e.source_service, e.created_at, e.attempts, e.last_error,
                      e.next_attempt_at, e.published_at
            "#,
        )
        .bind(lease_until)
        .bind(now)
        .bind(limit)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(mapping::outbox_event).collect()
    }

    async fn mark_outbox_published(
        &self,
        id: uuid::Uuid,
        published_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            UPDATE event_outbox
            SET published_at = $1
            WHERE id = $2 AND published_at IS NULL
            "#,
        )
        .bind(published_at)
        .bind(id)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn mark_outbox_failed(
        &self,
        id: uuid::Uuid,
        error: &str,
        next_attempt_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            UPDATE event_outbox
            SET last_error = $1,
                next_attempt_at = $2
            WHERE id = $3 AND published_at IS NULL
            "#,
        )
        .bind(truncate_outbox_error(error))
        .bind(next_attempt_at)
        .bind(id)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(())
    }

    async fn count_pending_outbox(&self) -> Result<u64, StorageError> {
        let count: i64 = sqlx::query_scalar(
            r#"SELECT COUNT(*)::bigint FROM event_outbox WHERE published_at IS NULL"#,
        )
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    async fn oldest_pending_outbox_age_secs(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<i64>, StorageError> {
        let oldest: Option<DateTime<Utc>> = sqlx::query_scalar(
            r#"SELECT MIN(created_at) FROM event_outbox WHERE published_at IS NULL"#,
        )
        .fetch_one(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(oldest.map(|ts| (now - ts).num_seconds().max(0)))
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
                WHERE published_at IS NOT NULL AND published_at < $1
                ORDER BY published_at ASC
                LIMIT $2
            )
            "#,
        )
        .bind(older_than)
        .bind(limit)
        .execute(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(result.rows_affected())
    }
}

#[cfg(feature = "test-support")]
#[async_trait]
impl storage_core::EventOutboxTestSupport for PostgresCanonicalStore {
    async fn get_outbox(&self, id: uuid::Uuid) -> Result<Option<OutboxEvent>, StorageError> {
        self.fetch_optional_mapped(
            "SELECT * FROM event_outbox WHERE id = $1",
            id,
            mapping::outbox_event,
        )
        .await
    }

    async fn claim_outbox_by_id(
        &self,
        id: uuid::Uuid,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
    ) -> Result<Option<OutboxEvent>, StorageError> {
        let row = sqlx::query(
            r#"
            UPDATE event_outbox
            SET attempts = attempts + 1,
                next_attempt_at = $1
            WHERE id = $2
              AND published_at IS NULL
              AND next_attempt_at <= $3
            RETURNING id, topic, partition_key, correlation_id, payload,
                      source_service, created_at, attempts, last_error,
                      next_attempt_at, published_at
            "#,
        )
        .bind(lease_until)
        .bind(id)
        .bind(now)
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.map(|r| mapping::outbox_event(&r)).transpose()
    }

    async fn delete_outbox(&self, id: uuid::Uuid) -> Result<bool, StorageError> {
        self.delete_id("DELETE FROM event_outbox WHERE id = $1", id)
            .await
    }

    async fn list_outbox_by_correlation_id(
        &self,
        correlation_id: uuid::Uuid,
    ) -> Result<Vec<OutboxEvent>, StorageError> {
        let rows = sqlx::query("SELECT * FROM event_outbox WHERE correlation_id = $1")
            .bind(correlation_id)
            .fetch_all(self.conn().await?.as_mut())
            .await
            .map_err(map_sqlx)?;
        rows.iter().map(mapping::outbox_event).collect()
    }
}

/// 段落 capability（ADR-016 D5，階段 5 M1）。SQL 只在這個 adapter 裡。
#[async_trait]
impl ChunkStore for PostgresCanonicalStore {
    async fn replace_document_chunks(
        &self,
        document_id: Uuid,
        chunks: &[DocumentChunk],
    ) -> Result<(), StorageError> {
        validate_chunks(document_id, chunks)?;
        // 已綁交易就沿用（原子性由呼叫端負責）；否則自己開一條，刪＋寫要嘛全成、要嘛全不成——
        // 只寫一半會留下「新段落接著舊段落尾巴」的混合狀態。
        let mut own_tx = match &self.tx {
            Some(_) => None,
            None => Some(self.pool.begin().await.map_err(map_sqlx)?),
        };
        let mut bound = match &self.tx {
            Some(tx) => Some(tx.lock().await),
            None => None,
        };
        let conn: &mut sqlx::PgConnection = match (&mut own_tx, &mut bound) {
            (Some(tx), _) => tx,
            (None, Some(guard)) => guard,
            (None, None) => unreachable!("tx 與 own_tx 恰有一個"),
        };
        sqlx::query("DELETE FROM document_chunks WHERE document_id = $1")
            .bind(document_id)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        for chunk in chunks {
            sqlx::query(
                r#"
                INSERT INTO document_chunks (
                    id, document_id, seq, start_char, end_char, text, header, token_count,
                    strategy, strategy_version, simhash, group_id, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                "#,
            )
            .bind(chunk.id)
            .bind(chunk.document_id)
            .bind(i32_of(chunk.seq, "seq")?)
            .bind(i32_of(chunk.start_char, "start_char")?)
            .bind(i32_of(chunk.end_char, "end_char")?)
            .bind(&chunk.text)
            .bind(&chunk.header)
            .bind(i32_of(chunk.token_count, "token_count")?)
            .bind(&chunk.strategy)
            .bind(i32_of(chunk.strategy_version, "strategy_version")?)
            .bind(chunk.simhash)
            .bind(chunk.group_id)
            .bind(chunk.created_at)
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
            WHERE document_id = $1
            ORDER BY seq ASC
            "#,
        )
        .bind(document_id)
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
        let rows: Vec<(Uuid,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT document_id
            FROM document_chunks
            WHERE ($1::uuid IS NULL OR document_id > $1)
            ORDER BY document_id ASC
            LIMIT $2
            "#,
        )
        .bind(after)
        .bind(i64::from(clamp_chunk_list_limit(limit)))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    async fn chunk_stats(&self) -> Result<ChunkStats, StorageError> {
        let (documents, chunks, max_tokens): (i64, i64, Option<i32>) = sqlx::query_as(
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
        sqlx::query_scalar(
            "SELECT collection_id FROM collection_objects WHERE object_id = $1 ORDER BY collection_id LIMIT 1000",
        )
        .bind(document_id)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)
    }
}

/// u32 → INTEGER。超過 i32 上限回 Configuration（段落 offset 超過 21 億字元＝輸入異常）。
fn i32_of(value: u32, field: &str) -> Result<i32, StorageError> {
    i32::try_from(value).map_err(|_| StorageError::Configuration {
        message: format!("段落欄位 {field}={value} 超過 INTEGER 上限"),
    })
}

/// u32 → INTEGER（共現表用）。超過 i32 上限回 Configuration。
fn cooc_i32(value: u32, field: &str) -> Result<i32, StorageError> {
    i32::try_from(value).map_err(|_| StorageError::Configuration {
        message: format!("共現欄位 {field}={value} 超過 INTEGER 上限"),
    })
}

fn cooc_u32(value: i32, field: &str) -> Result<u32, StorageError> {
    u32::try_from(value).map_err(|_| StorageError::CorruptionSuspected {
        message: format!("{field}={value} 是負數，違反 CHECK"),
    })
}

/// `replace_document_mapping`／`clear_document_mapping` 共用的本體，跑在呼叫端給的交易連線上。
/// `mapping = None` 代表清除（新集合為空，且刪掉 `chunk_entity_state`）。
///
/// **同一份文件的並發**：先對 `documents` 那一列取 `FOR NO KEY UPDATE`，同一份文件的兩個 worker
/// 在這裡排隊，後到的那個讀到的「舊配對集合」已經是先到者 commit 後的結果，所以重送是 no-op、
/// 不會兩邊都 +1。選列鎖而不選 advisory lock：鎖的對象就是文件本身、不必另外約定 key 空間，
/// 也不會有雜湊碰撞讓不相干的文件互等；文件不存在時查詢直接回空，不用另外判斷。
/// 用 `NO KEY UPDATE` 而不是 `UPDATE`：前者不擋其他表 FK 檢查取的 `KEY SHARE`
/// （例如同時有人對這份文件寫 `document_chunks`），只擋同等級的鎖與對 documents 的 UPDATE。
///
/// **不同文件改同一對**：計數更新一律先 `SELECT … FOR UPDATE` 鎖住該對再決定 −1／刪列，
/// +1 走 `ON CONFLICT DO UPDATE`（原子）。所有碰到的配對依 (a, b) 升序處理，
/// 兩個交易取列鎖的順序一致，不會互相死結。
async fn pg_apply_document_mapping(
    conn: &mut sqlx::PgConnection,
    document_id: Uuid,
    mapping: Option<&DocumentMapping>,
) -> Result<MappingDelta, StorageError> {
    let locked: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM documents WHERE id = $1 FOR NO KEY UPDATE")
            .bind(document_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(map_sqlx)?;
    if locked.is_none() {
        return match mapping {
            Some(_) => Err(StorageError::NotFound {
                message: format!("文件 {document_id} 不存在，無法寫入段落實體對應"),
            }),
            // 文件已刪：它的 chunk_entity_pairs 已被 CASCADE 帶走，沒有東西可以清。
            None => Ok(MappingDelta::default()),
        };
    }

    let old_rows: Vec<(Uuid, Uuid)> =
        sqlx::query_as("SELECT entity_a, entity_b FROM chunk_entity_pairs WHERE document_id = $1")
            .bind(document_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(map_sqlx)?;
    let mut old = BTreeSet::new();
    for (a, b) in old_rows {
        old.insert(
            EntityPair::new(a, b).ok_or_else(|| StorageError::CorruptionSuspected {
                message: format!("chunk_entity_pairs 有自環 ({a}, {b})，違反 CHECK"),
            })?,
        );
    }
    let empty = BTreeSet::new();
    let new = mapping.map_or(&empty, |m| &m.pairs);
    let (added, removed) = pair_set_diff(&old, new);

    sqlx::query("DELETE FROM chunk_entities WHERE document_id = $1")
        .bind(document_id)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    sqlx::query("DELETE FROM chunk_entity_pairs WHERE document_id = $1")
        .bind(document_id)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;

    let now = match mapping {
        Some(m) => m.state.mapped_at,
        None => Utc::now(),
    };
    if let Some(m) = mapping {
        if !m.entities.is_empty() {
            let mut chunk_ids = Vec::with_capacity(m.entities.len());
            let mut entity_ids = Vec::with_capacity(m.entities.len());
            let mut sources = Vec::with_capacity(m.entities.len());
            let mut mentions = Vec::with_capacity(m.entities.len());
            let mut firsts = Vec::with_capacity(m.entities.len());
            for e in &m.entities {
                chunk_ids.push(e.chunk_id);
                entity_ids.push(e.entity_id);
                sources.push(e.source.as_str().to_string());
                mentions.push(cooc_i32(e.mention_count, "mention_count")?);
                firsts.push(cooc_i32(e.first_char, "first_char")?);
            }
            sqlx::query(
                r#"
                INSERT INTO chunk_entities
                    (chunk_id, document_id, entity_id, source, mention_count, first_char)
                SELECT c, $1, e, s, m, f
                FROM UNNEST($2::uuid[], $3::uuid[], $4::text[], $5::int4[], $6::int4[])
                     AS t(c, e, s, m, f)
                "#,
            )
            .bind(document_id)
            .bind(&chunk_ids)
            .bind(&entity_ids)
            .bind(&sources)
            .bind(&mentions)
            .bind(&firsts)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
        if !m.pairs.is_empty() {
            let a: Vec<Uuid> = m.pairs.iter().map(EntityPair::a).collect();
            let b: Vec<Uuid> = m.pairs.iter().map(EntityPair::b).collect();
            sqlx::query(
                r#"
                INSERT INTO chunk_entity_pairs (document_id, entity_a, entity_b)
                SELECT $1, a, b FROM UNNEST($2::uuid[], $3::uuid[]) AS t(a, b)
                "#,
            )
            .bind(document_id)
            .bind(&a)
            .bind(&b)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
    }

    // 依 (a, b) 升序處理所有碰到的配對（取列鎖順序一致 → 不死結）。
    let added_set: BTreeSet<EntityPair> = added.iter().copied().collect();
    let removed_set: BTreeSet<EntityPair> = removed.iter().copied().collect();
    let mut delta = MappingDelta {
        pairs_added: added,
        pairs_removed: removed,
        pairs_deleted: Vec::new(),
    };
    let touched: BTreeSet<EntityPair> = old.union(new).copied().collect();
    for pair in touched {
        if added_set.contains(&pair) {
            sqlx::query(
                r#"
                INSERT INTO entity_cooccurrences
                    (entity_a, entity_b, document_count, first_seen, last_seen)
                VALUES ($1, $2, 1, $3, $3)
                ON CONFLICT (entity_a, entity_b) DO UPDATE SET
                    document_count = entity_cooccurrences.document_count + 1,
                    first_seen = LEAST(entity_cooccurrences.first_seen, EXCLUDED.first_seen),
                    last_seen = GREATEST(entity_cooccurrences.last_seen, EXCLUDED.last_seen)
                "#,
            )
            .bind(pair.a())
            .bind(pair.b())
            .bind(now)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        } else if removed_set.contains(&pair) {
            // 先鎖列再決定：只用「UPDATE … WHERE count > 1」＋「DELETE … WHERE count = 1」兩句的話，
            // 兩句之間別的交易可能改了計數，會撞 CHECK (document_count >= 1) 或漏刪。
            let count: Option<i32> = sqlx::query_scalar(
                "SELECT document_count FROM entity_cooccurrences \
                 WHERE entity_a = $1 AND entity_b = $2 FOR UPDATE",
            )
            .bind(pair.a())
            .bind(pair.b())
            .fetch_optional(&mut *conn)
            .await
            .map_err(map_sqlx)?;
            match count {
                Some(n) if n > 1 => {
                    sqlx::query(
                        "UPDATE entity_cooccurrences SET document_count = document_count - 1 \
                         WHERE entity_a = $1 AND entity_b = $2",
                    )
                    .bind(pair.a())
                    .bind(pair.b())
                    .execute(&mut *conn)
                    .await
                    .map_err(map_sqlx)?;
                }
                // 歸零刪列。列本來就不在（計數漂移，例如文件曾被直接刪除後重建）也當成已刪，
                // 讓投影把邊拿掉；投影本來就會回 PG 重讀。
                _ => {
                    sqlx::query(
                        "DELETE FROM entity_cooccurrences WHERE entity_a = $1 AND entity_b = $2",
                    )
                    .bind(pair.a())
                    .bind(pair.b())
                    .execute(&mut *conn)
                    .await
                    .map_err(map_sqlx)?;
                    delta.pairs_deleted.push(pair);
                }
            }
        } else {
            // 兩邊都有：只推進 last_seen（不往回）。重送同一份 mapped_at 不變 → 值不變。
            sqlx::query(
                "UPDATE entity_cooccurrences SET last_seen = GREATEST(last_seen, $3) \
                 WHERE entity_a = $1 AND entity_b = $2",
            )
            .bind(pair.a())
            .bind(pair.b())
            .bind(now)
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
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (document_id) DO UPDATE SET
                    chunk_strategy = EXCLUDED.chunk_strategy,
                    chunk_strategy_version = EXCLUDED.chunk_strategy_version,
                    chunk_ids_hash = EXCLUDED.chunk_ids_hash,
                    extractor_version = EXCLUDED.extractor_version,
                    mapper_version = EXCLUDED.mapper_version,
                    skipped_chunks = EXCLUDED.skipped_chunks,
                    mapped_at = EXCLUDED.mapped_at
                "#,
            )
            .bind(document_id)
            .bind(&s.chunk_strategy)
            .bind(cooc_i32(
                s.chunk_strategy_version,
                "chunk_strategy_version",
            )?)
            .bind(&s.chunk_ids_hash)
            .bind(&s.extractor_version)
            .bind(cooc_i32(s.mapper_version, "mapper_version")?)
            .bind(cooc_i32(s.skipped_chunks, "skipped_chunks")?)
            .bind(s.mapped_at)
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
        None => {
            sqlx::query("DELETE FROM chunk_entity_state WHERE document_id = $1")
                .bind(document_id)
                .execute(&mut *conn)
                .await
                .map_err(map_sqlx)?;
        }
    }
    Ok(delta)
}

fn pg_cooccurrence_row(row: &PgRow) -> Result<EntityCooccurrence, StorageError> {
    let a: Uuid = row.try_get("entity_a").map_err(map_sqlx)?;
    let b: Uuid = row.try_get("entity_b").map_err(map_sqlx)?;
    let pair = EntityPair::new(a, b)
        .filter(|p| p.a() == a)
        .ok_or_else(|| StorageError::CorruptionSuspected {
            message: format!("entity_cooccurrences ({a}, {b}) 不滿足 a < b，違反 CHECK"),
        })?;
    Ok(EntityCooccurrence {
        pair,
        document_count: cooc_u32(
            row.try_get("document_count").map_err(map_sqlx)?,
            "document_count",
        )?,
        first_seen: row.try_get("first_seen").map_err(map_sqlx)?,
        last_seen: row.try_get("last_seen").map_err(map_sqlx)?,
    })
}

/// 段落 ↔ 實體對應與共現（ADR-016 D9）。SQL 只在這個 adapter 裡。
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
impl storage_core::GraphSourceCounts for PostgresCanonicalStore {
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
impl ChunkEntityStore for PostgresCanonicalStore {
    async fn replace_document_mapping(
        &self,
        mapping: &DocumentMapping,
    ) -> Result<MappingDelta, StorageError> {
        validate_mapping(mapping)?;
        // 交易寫法同 replace_document_chunks：已綁交易就沿用，否則自開。
        let mut own_tx = match &self.tx {
            Some(_) => None,
            None => Some(self.pool.begin().await.map_err(map_sqlx)?),
        };
        let mut bound = match &self.tx {
            Some(tx) => Some(tx.lock().await),
            None => None,
        };
        let conn: &mut sqlx::PgConnection = match (&mut own_tx, &mut bound) {
            (Some(tx), _) => tx,
            (None, Some(guard)) => guard,
            (None, None) => unreachable!("tx 與 own_tx 恰有一個"),
        };
        let delta = pg_apply_document_mapping(conn, mapping.document_id, Some(mapping)).await?;
        drop(bound);
        if let Some(tx) = own_tx {
            tx.commit().await.map_err(map_sqlx)?;
        }
        Ok(delta)
    }

    async fn clear_document_mapping(
        &self,
        document_id: Uuid,
    ) -> Result<MappingDelta, StorageError> {
        let mut own_tx = match &self.tx {
            Some(_) => None,
            None => Some(self.pool.begin().await.map_err(map_sqlx)?),
        };
        let mut bound = match &self.tx {
            Some(tx) => Some(tx.lock().await),
            None => None,
        };
        let conn: &mut sqlx::PgConnection = match (&mut own_tx, &mut bound) {
            (Some(tx), _) => tx,
            (None, Some(guard)) => guard,
            (None, None) => unreachable!("tx 與 own_tx 恰有一個"),
        };
        let delta = pg_apply_document_mapping(conn, document_id, None).await?;
        drop(bound);
        if let Some(tx) = own_tx {
            tx.commit().await.map_err(map_sqlx)?;
        }
        Ok(delta)
    }

    async fn list_document_chunk_entities(
        &self,
        document_id: Uuid,
    ) -> Result<Vec<ChunkEntity>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT chunk_id, document_id, entity_id, source, mention_count, first_char
            FROM chunk_entities
            WHERE document_id = $1
            ORDER BY chunk_id ASC, entity_id ASC, source ASC
            "#,
        )
        .bind(document_id)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| {
                Ok(ChunkEntity {
                    chunk_id: row.try_get("chunk_id").map_err(map_sqlx)?,
                    document_id: row.try_get("document_id").map_err(map_sqlx)?,
                    entity_id: row.try_get("entity_id").map_err(map_sqlx)?,
                    source: ChunkEntitySource::parse(
                        &row.try_get::<String, _>("source").map_err(map_sqlx)?,
                    )?,
                    mention_count: cooc_u32(
                        row.try_get("mention_count").map_err(map_sqlx)?,
                        "chunk_entities.mention_count",
                    )?,
                    first_char: cooc_u32(
                        row.try_get("first_char").map_err(map_sqlx)?,
                        "chunk_entities.first_char",
                    )?,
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
            WHERE document_id = $1
            "#,
        )
        .bind(document_id)
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.map(|row| {
            Ok(MappingState {
                chunk_strategy: row.try_get("chunk_strategy").map_err(map_sqlx)?,
                chunk_strategy_version: cooc_u32(
                    row.try_get("chunk_strategy_version").map_err(map_sqlx)?,
                    "chunk_entity_state.chunk_strategy_version",
                )?,
                chunk_ids_hash: row.try_get("chunk_ids_hash").map_err(map_sqlx)?,
                extractor_version: row.try_get("extractor_version").map_err(map_sqlx)?,
                mapper_version: cooc_u32(
                    row.try_get("mapper_version").map_err(map_sqlx)?,
                    "chunk_entity_state.mapper_version",
                )?,
                skipped_chunks: cooc_u32(
                    row.try_get("skipped_chunks").map_err(map_sqlx)?,
                    "chunk_entity_state.skipped_chunks",
                )?,
                mapped_at: row.try_get("mapped_at").map_err(map_sqlx)?,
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
            WHERE entity_a = $1 AND entity_b = $2
            "#,
        )
        .bind(pair.a())
        .bind(pair.b())
        .fetch_optional(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        row.as_ref().map(pg_cooccurrence_row).transpose()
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
            WHERE ($1::uuid IS NULL OR (entity_a, entity_b) > ($1, $2::uuid))
            ORDER BY entity_a ASC, entity_b ASC
            LIMIT $3
            "#,
        )
        .bind(after.map(|p| p.a()))
        .bind(after.map(|p| p.b()))
        .bind(i64::from(limit.clamp(1, COOCCURRENCE_LIST_LIMIT_MAX)))
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(pg_cooccurrence_row).collect()
    }

    async fn cooccurrence_stats(&self) -> Result<CooccurrenceStats, StorageError> {
        // unmapped_ready_documents 的 claim 判準同 entity-worker `already_claimed`：
        // provenance.subject_id = 文件 id 且 action = 'entity_extracted'。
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
                    (SELECT COALESCE(sum(skipped_chunks), 0)::int8 FROM chunk_entity_state),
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
        // 刻意沒有 LIMIT：單份文件抽取上限 500（entity-worker max_extractions），
        // 截斷會讓對應靜默缺實體。
        let rows: Vec<(Uuid, i32, String)> = sqlx::query_as(
            r#"
            SELECT entity_id, text_offset, extractor_version
            FROM entity_extractions
            WHERE object_id = $1 AND text_offset IS NOT NULL
            ORDER BY text_offset ASC, entity_id ASC
            "#,
        )
        .bind(document_id)
        .fetch_all(self.conn().await?.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.into_iter()
            .map(|(entity_id, offset, extractor_version)| {
                Ok(DocumentMention {
                    entity_id,
                    offset: cooc_u32(offset, "entity_extractions.text_offset")?,
                    extractor_version,
                })
            })
            .collect()
    }
}
