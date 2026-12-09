//! 應用設定載入。
//!
//! 來源優先序（後蓋前）：
//! 1. `config/default.toml`
//! 2. `OSINT_CONFIG_FILE` 指向的 TOML（若有）
//! 3. 環境變數 `OSINT__...`（`__` 分隔巢狀鍵）

mod secret;

pub use secret::{SecretRef, SecretRefError};

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// 載入後的完整設定。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppConfig {
    pub app: AppSection,
    pub storage: StorageSection,
    pub broker: BrokerSection,
    #[serde(default)]
    pub http: HttpSection,
    #[serde(default)]
    pub auth: AuthSection,
    #[serde(default)]
    pub collector: CollectorSection,
    #[serde(default)]
    pub normalizer: NormalizerSection,
    #[serde(default)]
    pub deduplicator: DeduplicatorSection,
    #[serde(default)]
    pub entity_worker: EntityWorkerSection,
    #[serde(default)]
    pub indexer: IndexerSection,
    #[serde(default)]
    pub graph_worker: GraphWorkerSection,
    #[serde(default)]
    pub embedding_worker: EmbeddingWorkerSection,
    #[serde(default)]
    pub stix_worker: StixWorkerSection,
    #[serde(default)]
    pub discovery_worker: DiscoveryWorkerSection,
    #[serde(default)]
    pub chunk_worker: ChunkWorkerSection,
    #[serde(default)]
    pub chunk_embedder: ChunkEmbedderSection,
    #[serde(default)]
    pub cooccurrence_worker: CooccurrenceWorkerSection,
    #[serde(default)]
    pub import: ImportSection,
    #[serde(default)]
    pub embedding: EmbeddingSection,
    #[serde(default)]
    pub search_hybrid: HybridSearchSection,
    #[serde(default)]
    pub search_chunks: ChunkSearchSection,
    #[serde(default)]
    pub auto_approval: AutoApprovalSection,
    #[serde(default)]
    pub ai_gateway: AiGatewaySection,
    #[serde(default)]
    pub stix: StixSection,
    /// 參考名單匯入（ADR-018 M-b）。
    #[serde(default)]
    pub reference_lists: ReferenceListsSection,
    /// resolver 的方法設定（ADR-018 M-c）。core-api 與 stix-worker 讀同一段。
    #[serde(default)]
    pub resolver: ResolverSection,
    /// 資料保留期限。形狀預留給其他表（failed_events／audit_log），目前只實作 jobs。
    #[serde(default)]
    pub retention: RetentionSection,
    /// V0.3 transactional outbox 郵差。`#[serde(default)]` 讓舊設定檔不加這一段
    /// 也能載入，採用下方預設。
    #[serde(default)]
    pub event_outbox: EventOutboxSection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppSection {
    pub environment: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StorageSection {
    pub canonical: CanonicalStorage,
    pub sqlite_local: SqliteStorage,
    pub search: SearchStorage,
    pub object: ObjectStorage,
    pub cache: CacheStorage,
    /// 圖投影（Neo4j）。`#[serde(default)]` 是為了讓既有的設定檔／測試
    /// 不加這一段也能載入——V0.1 時期的設定檔沒有 `[storage.graph]`。
    #[serde(default)]
    pub graph: GraphStorage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalStorage {
    pub adapter: String,
    pub dsn_secret_ref: SecretRef,
    pub pool_max: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqliteStorage {
    pub adapter: String,
    pub path: PathBuf,
    #[serde(default)]
    pub roles: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchStorage {
    pub adapter: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectStorage {
    pub adapter: String,
    pub endpoint: String,
    pub bucket: String,
    pub access_key_ref: SecretRef,
    pub secret_key_ref: SecretRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheStorage {
    pub adapter: String,
    pub url_secret_ref: SecretRef,
}

/// 圖投影（Neo4j）。
///
/// `http_url`（7474）給 `/ops/health` 的 HTTP 探活用；真正的圖寫入走
/// `bolt_uri`（7687），由 `storage-neo4j` 的 `Neo4jStore` 讀取。
/// 密碼只存 [`SecretRef`]，與 PostgreSQL／Redis 同一套，不要寫明文。
///
/// Bolt／帳密／`pool_max` 都有 `#[serde(default)]`：V0.1／Phase 0b 的設定檔只有
/// `adapter` + `http_url`，缺欄位時必須仍能載入，不能整份解析失敗。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphStorage {
    pub adapter: String,
    /// Neo4j 的 HTTP 埠（7474）。空字串 = 未設定，`/ops/health` 會列進
    /// `not_configured` 而不是 `unhealthy`。
    pub http_url: String,
    /// Bolt 連線字串。`storage-neo4j` 的 `Neo4jStore` 用這個，不是 `http_url`。
    #[serde(default = "default_bolt_uri")]
    pub bolt_uri: String,
    #[serde(default = "default_neo4j_username")]
    pub username: String,
    /// 密碼走 SecretRef（例如 `env:NEO4J_PASSWORD`），與
    /// `[storage.canonical].dsn_secret_ref` 同一套格式。
    #[serde(default = "default_neo4j_password_secret_ref")]
    pub password_secret_ref: SecretRef,
    /// Bolt 連線池上限。傳給 `storage-neo4j` 的 `Neo4jStore::connect`。
    /// 0 會被 adapter 拒絕。
    #[serde(default = "default_graph_pool_max")]
    pub pool_max: usize,
}

fn default_bolt_uri() -> String {
    "bolt://127.0.0.1:7687".into()
}

fn default_neo4j_username() -> String {
    "neo4j".into()
}

fn default_neo4j_password_secret_ref() -> SecretRef {
    SecretRef::parse("env:NEO4J_PASSWORD").expect("literal SecretRef")
}

fn default_graph_pool_max() -> usize {
    5
}

impl Default for GraphStorage {
    fn default() -> Self {
        Self {
            adapter: "neo4j".into(),
            http_url: "http://127.0.0.1:7474".into(),
            bolt_uri: default_bolt_uri(),
            username: default_neo4j_username(),
            password_secret_ref: default_neo4j_password_secret_ref(),
            pool_max: default_graph_pool_max(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerSection {
    pub brokers: String,
}

/// HTTP 綁定位址與全域 rate limit。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpSection {
    pub bind: String,
    pub rate_limit_per_second: u32,
    pub request_body_limit_bytes: u32,
}

impl Default for HttpSection {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:18080".into(),
            rate_limit_per_second: 20,
            request_body_limit_bytes: 1_048_576,
        }
    }
}

/// JWT／API token 設定。secret 只存 SecretRef。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthSection {
    pub jwt_secret_ref: SecretRef,
    pub jwt_issuer: String,
    pub jwt_ttl_secs: u64,
}

impl Default for AuthSection {
    fn default() -> Self {
        Self {
            jwt_secret_ref: SecretRef::parse("env:JWT_SECRET").expect("literal SecretRef"),
            jwt_issuer: "osint-core".into(),
            jwt_ttl_secs: 3600,
        }
    }
}

/// collector 排程、併發上限與失敗退避。
///
/// `backoff_base_secs`／`backoff_max_secs` 的數字與
/// `connector_sdk::{DEFAULT_BASE_SECS, DEFAULT_MAX_SECS}` 對齊。
/// 這個 crate 不依賴 connector-sdk，兩邊各寫一份，改預設時請一起改。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectorSection {
    pub bind: String,
    pub tick_secs: u64,
    pub global_inflight: u32,
    pub per_domain_inflight: u32,
    /// 指數退避基準（秒）。`0` = 關閉退避（公平性上限 `max_retry_per_tick` 仍生效）。
    /// 與 `connector_sdk::DEFAULT_BASE_SECS` 對齊。
    #[serde(default = "default_backoff_base_secs")]
    pub backoff_base_secs: u64,
    /// 指數退避上限（秒）。必須 ≥ `backoff_base_secs`。
    /// 與 `connector_sdk::DEFAULT_MAX_SECS` 對齊。
    #[serde(default = "default_backoff_max_secs")]
    pub backoff_max_secs: u64,
    /// 每一輪 tick 最多派幾個 `error_count > 0` 的連接器。必須 ≥ 1。
    #[serde(default = "default_max_retry_per_tick")]
    pub max_retry_per_tick: u32,
    /// 收到停止訊號後，等待進行中收集自然結束的最長秒數。必須 ≥ 1。
    /// 逾時就 abort，把剩餘 job 標成 cancelled。compose `stop_grace_period`
    /// 必須比這個值再多 5 秒以上，否則 Docker 會先 SIGKILL。
    #[serde(default = "default_shutdown_drain_secs")]
    pub shutdown_drain_secs: u64,
    /// 下游 lag 背壓閘門。舊設定檔沒有這一段時用預設（開啟、推測門檻）。
    #[serde(default)]
    pub backpressure: CollectorBackpressureConfig,
}

fn default_backoff_base_secs() -> u64 {
    300
}

fn default_backoff_max_secs() -> u64 {
    43_200
}

fn default_max_retry_per_tick() -> u32 {
    8
}

fn default_shutdown_drain_secs() -> u64 {
    20
}

/// collector 看 **normalizer** 在 `raw.collected` 上的 consumer lag，決定本輪要不要派工。
///
/// `throttle_lag`／`pause_lag` 預設 5000／50000 是**推測值，未做容量測試**。
/// 調整前請先看 `osint_collector_downstream_lag` 的實際分佈。
///
/// 這條路徑只做「下游 lag → collector」。主機 CPU／RAM／disk 壓力歸 V0.4
/// Resource Guard，本設定不會讀那些訊號。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectorBackpressureConfig {
    /// `false` 時完全不查 broker。
    #[serde(default = "default_backpressure_enabled")]
    pub enabled: bool,
    /// lag ≥ 此值且 < `pause_lag` 時，本輪併發降為 1。
    #[serde(default = "default_throttle_lag")]
    pub throttle_lag: u64,
    /// lag ≥ 此值時，本輪不派新工作。必須 > `throttle_lag`。
    #[serde(default = "default_pause_lag")]
    pub pause_lag: u64,
    /// 兩次真的查 broker 的最短間隔（秒）。必須 > 0。
    #[serde(default = "default_lag_check_interval_secs")]
    pub lag_check_interval_secs: u64,
    /// 單次 lag 查詢的外層逾時（毫秒）。必須 > 0。逾時走 fail-open。
    #[serde(default = "default_probe_timeout_ms")]
    pub probe_timeout_ms: u64,
}

fn default_backpressure_enabled() -> bool {
    true
}

fn default_throttle_lag() -> u64 {
    5_000
}

fn default_pause_lag() -> u64 {
    50_000
}

fn default_lag_check_interval_secs() -> u64 {
    30
}

fn default_probe_timeout_ms() -> u64 {
    3_000
}

impl Default for CollectorBackpressureConfig {
    fn default() -> Self {
        Self {
            enabled: default_backpressure_enabled(),
            throttle_lag: default_throttle_lag(),
            pause_lag: default_pause_lag(),
            lag_check_interval_secs: default_lag_check_interval_secs(),
            probe_timeout_ms: default_probe_timeout_ms(),
        }
    }
}

impl CollectorBackpressureConfig {
    /// 檢查門檻／間隔是否自洽。失敗訊息會說明怎麼改。
    pub fn validate(&self) -> Result<(), String> {
        if self.throttle_lag >= self.pause_lag {
            return Err(format!(
                "[collector.backpressure].throttle_lag（{}）必須 < pause_lag（{}）。\
                 請把 throttle_lag 調低或把 pause_lag 調高",
                self.throttle_lag, self.pause_lag
            ));
        }
        if self.lag_check_interval_secs < 1 {
            return Err(format!(
                "[collector.backpressure].lag_check_interval_secs 必須 > 0（目前是 {}）。\
                 設 30 表示每 30 秒才查一次 broker；設 0 會讓每 tick 都打 Redpanda",
                self.lag_check_interval_secs
            ));
        }
        if self.probe_timeout_ms < 1 {
            return Err(format!(
                "[collector.backpressure].probe_timeout_ms 必須 > 0（目前是 {}）。\
                 設 3000 表示查詢超過 3 秒就放棄並照常收集（fail-open）",
                self.probe_timeout_ms
            ));
        }
        Ok(())
    }
}

impl Default for CollectorSection {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:18081".into(),
            tick_secs: 5,
            global_inflight: 4,
            per_domain_inflight: 1,
            backoff_base_secs: default_backoff_base_secs(),
            backoff_max_secs: default_backoff_max_secs(),
            max_retry_per_tick: default_max_retry_per_tick(),
            shutdown_drain_secs: default_shutdown_drain_secs(),
            backpressure: CollectorBackpressureConfig::default(),
        }
    }
}

impl CollectorSection {
    /// 檢查退避／公平性欄位是否自洽。失敗訊息會說明怎麼改。
    pub fn validate(&self) -> Result<(), String> {
        if self.backoff_max_secs < self.backoff_base_secs {
            return Err(format!(
                "[collector].backoff_max_secs（{}）必須 ≥ backoff_base_secs（{}）。\
                 請把 max 調高或把 base 調低；設 backoff_base_secs = 0 可關閉退避",
                self.backoff_max_secs, self.backoff_base_secs
            ));
        }
        if self.max_retry_per_tick < 1 {
            return Err(format!(
                "[collector].max_retry_per_tick 必須 ≥ 1（目前是 {}）。\
                 設 1 表示每輪最多派一個失敗重試；這個上限不能關掉",
                self.max_retry_per_tick
            ));
        }
        if self.shutdown_drain_secs < 1 {
            return Err(format!(
                "[collector].shutdown_drain_secs 必須 ≥ 1（目前是 {}）。\
                 設 1 表示收到停止訊號後最多等 1 秒就中斷進行中的收集；\
                 compose stop_grace_period 必須比這個值再多 5 秒以上",
                self.shutdown_drain_secs
            ));
        }
        self.backpressure.validate()
    }
}

/// normalizer consumer 設定。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizerSection {
    pub bind: String,
    pub consumer_group: String,
}

impl Default for NormalizerSection {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:18082".into(),
            consumer_group: "osint-normalizer".into(),
        }
    }
}

/// deduplicator consumer 與 SPEC §15 五階段的上限設定。
///
/// 三個上限都必須有值，沒有「不限」這個選項：Stage 4 沒有可走索引的等值條件，
/// 少了上限就是「每來一份 Document 全表掃一次」。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeduplicatorSection {
    pub bind: String,
    pub consumer_group: String,
    /// Stage 1～3 每個鍵最多取回幾筆候選。
    pub candidate_limit: u32,
    /// Stage 4 每次最多掃描幾筆有 fingerprint 的 Document。
    pub simhash_scan_limit: u32,
    /// Stage 4 的 Hamming 距離門檻（0..=64）。門檻選擇的理由見
    /// `crates/deduplicator/src/simhash.rs`。
    pub simhash_max_distance: u32,
    /// Stage 5（語意去重）總開關，**預設關閉**（2026-11-16 owner 裁決）。
    ///
    /// 關閉的理由是實測，不是保守：e5 的 cosine 擠在 0.7～1.0（模型卡 FAQ 明講只保證排序），
    /// TWCERT 100 篇不同文章兩兩 4,950 對有 92% ≥ 0.90，打開就會把不同文章判成重複
    /// （docs/KNOWN_GAPS.md §22）。找到在真實 OSINT 語料上分得開的模型／判準之前不要打開。
    /// 舊設定檔沒有這個欄位時取 `false`。
    #[serde(default)]
    pub semantic_enabled: bool,
}

impl Default for DeduplicatorSection {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:18083".into(),
            consumer_group: "osint-deduplicator".into(),
            candidate_limit: 20,
            simhash_scan_limit: 500,
            simhash_max_distance: 3,
            semantic_enabled: false,
        }
    }
}

/// entity-worker consumer 與 SPEC §17 抽取的上限設定。
///
/// 兩個上限都必須有值，沒有「不限」這個選項：一篇塞滿 IOC 的傾印檔若不設上限，
/// 會讓單份 Document 產生上萬列 entity_extractions 並拖垮整個 consumer group。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityWorkerSection {
    pub bind: String,
    pub consumer_group: String,
    /// 單份 Document 最多留幾筆抽取命中。超過就截斷並記 warn。
    /// 預設值的取捨見 `crates/entity-worker/src/extract.rs` 的 `ExtractionBounds`。
    pub max_extractions: usize,
    /// 只掃描 `title + summary + body` 的前 N 個 byte。
    pub max_scan_bytes: usize,
}

impl Default for EntityWorkerSection {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:18084".into(),
            consumer_group: "osint-entity-worker".into(),
            max_extractions: 500,
            max_scan_bytes: 256 * 1024,
        }
    }
}

/// indexer consumer 與 SPEC §18 搜尋投影的上限設定。
///
/// 每一項都必須有值，沒有「不限」這個選項：indexer 是高吞吐消費者
/// （CLAUDE.md §6），少了批次上限就是把整個 partition 的內容塞進一次 bulk 請求。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexerSection {
    pub bind: String,
    pub consumer_group: String,
    /// OpenSearch index 名稱。改名等於換一個空 index，要跑 `osint-indexer --rebuild`。
    pub index: String,
    /// 一次 bulk 最多送幾筆。預設值的取捨見 `crates/indexer/src/service.rs`。
    pub batch_size: u32,
    /// 累積不到 `batch_size` 時，最久等多久就強制送出（毫秒）。
    /// 設成 0 會讓低流量時最後幾筆永遠不進 index。
    pub batch_timeout_ms: u64,
    /// 單一文字欄位（title／summary／body）寫進 index 的 byte 上限。
    pub max_field_bytes: usize,
    /// 暫時性 bulk 失敗最多重試幾次。
    pub bulk_max_retries: u32,
    /// consumer lag 超過這個值就在批次之間插入延遲，並把 lag 寫進
    /// `osint_queue_depth` gauge。
    ///
    /// 這個門檻**只影響 indexer 自己的節奏**。collector 的跨服務背壓看的是
    /// **normalizer** 在 `raw.collected` 上的 lag（`[collector.backpressure]`），
    /// 不會讀這個 gauge，也不會因為 indexer lag 降速。
    pub lag_threshold: u64,
    /// 降速時的基礎延遲（毫秒）。實際延遲會依超出門檻的倍數放大，最多 8 倍。
    pub backpressure_sleep_ms: u64,
    /// 關鍵字搜尋的查詢端兩岸用詞展開（「軟體」也查「软件」、「软件」也查「軟體」）。
    /// 只改查詢、不動索引，關掉立即回到只做字形轉換的行為，不用重建。
    /// `POST /search`、hybrid 的 BM25 半邊與 `osint-cli search` 都讀這一項。
    #[serde(default = "default_true")]
    pub query_lexical_variants: bool,
    /// 整批 bulk 暫時性失敗（OpenSearch 連不上、重試耗盡）時，原地重試**同一批**的
    /// 退避初始值（毫秒）。必須 > 0。見 KNOWN_GAPS §32。
    #[serde(default = "default_retry_backoff_initial_ms")]
    pub backoff_initial_ms: u64,
    /// 原地重試退避上限（毫秒）。必須 ≥ `backoff_initial_ms`。
    #[serde(default = "default_retry_backoff_max_ms")]
    pub backoff_max_ms: u64,
}

fn default_true() -> bool {
    true
}

/// 事件 consumer 原地重試（KNOWN_GAPS §32）的預設退避：1 s 起、×2、封頂 30 s。
fn default_retry_backoff_initial_ms() -> u64 {
    1_000
}
fn default_retry_backoff_max_ms() -> u64 {
    30_000
}

/// 驗證 `backoff_initial_ms`／`backoff_max_ms`：0 拒絕、上限 ≥ 初始值。
///
/// 0 會讓原地重試變成無間隔的忙迴圈，後端掛掉時把它打得更死。
fn validate_retry_backoff(section: &str, initial_ms: u64, max_ms: u64) -> Result<(), String> {
    if initial_ms == 0 {
        return Err(format!(
            "[{section}].backoff_initial_ms 必須 > 0（目前是 0）。\
             0 會讓暫時性錯誤的原地重試變成無間隔忙迴圈；預設 1000"
        ));
    }
    if max_ms == 0 {
        return Err(format!(
            "[{section}].backoff_max_ms 必須 > 0（目前是 0）；預設 30000"
        ));
    }
    if max_ms < initial_ms {
        return Err(format!(
            "[{section}].backoff_max_ms 必須 ≥ backoff_initial_ms（目前是 {max_ms} < {initial_ms}）"
        ));
    }
    Ok(())
}

impl Default for IndexerSection {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:18085".into(),
            consumer_group: "osint-indexer".into(),
            index: "osint-documents".into(),
            batch_size: 200,
            batch_timeout_ms: 1_000,
            max_field_bytes: 256 * 1024,
            bulk_max_retries: 3,
            lag_threshold: 5_000,
            backpressure_sleep_ms: 200,
            query_lexical_variants: true,
            backoff_initial_ms: default_retry_backoff_initial_ms(),
            backoff_max_ms: default_retry_backoff_max_ms(),
        }
    }
}

impl IndexerSection {
    /// 檢查原地重試的退避設定。
    pub fn validate(&self) -> Result<(), String> {
        validate_retry_backoff("indexer", self.backoff_initial_ms, self.backoff_max_ms)
    }
}

/// graph-worker consumer 與圖投影重建的上限設定。
///
/// `projection` 對 graph-worker 的角色等同 indexer 的 `index`：改名等於換一個
/// 空投影，要跑 rebuild。`page_size` 必須有值，沒有「不限」這個選項——
/// rebuild 掃 canonical store 時少了分頁就是一次把全部實體／關係載進記憶體。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphWorkerSection {
    pub bind: String,
    pub consumer_group: String,
    /// ProjectionStore 用的投影名稱，等同 indexer 的 `index` 欄位角色。
    pub projection: String,
    /// rebuild 時每頁掃描筆數。
    pub page_size: u32,
    /// 暫時性錯誤（Neo4j／PostgreSQL 連不上、逾時）原地重試同一則的退避初始值（毫秒）。
    /// 必須 > 0。見 KNOWN_GAPS §32。
    #[serde(default = "default_retry_backoff_initial_ms")]
    pub backoff_initial_ms: u64,
    /// 原地重試退避上限（毫秒）。必須 ≥ `backoff_initial_ms`。
    #[serde(default = "default_retry_backoff_max_ms")]
    pub backoff_max_ms: u64,
}

impl Default for GraphWorkerSection {
    fn default() -> Self {
        Self {
            // 18080–18085 已分別是 api／collector／normalizer／deduplicator／
            // entity-worker／indexer 的 health 埠。
            bind: "127.0.0.1:18086".into(),
            consumer_group: "osint-graph-worker".into(),
            projection: "osint-graph".into(),
            page_size: 100,
            backoff_initial_ms: default_retry_backoff_initial_ms(),
            backoff_max_ms: default_retry_backoff_max_ms(),
        }
    }
}

impl GraphWorkerSection {
    /// 檢查原地重試的退避設定。
    pub fn validate(&self) -> Result<(), String> {
        validate_retry_backoff("graph_worker", self.backoff_initial_ms, self.backoff_max_ms)
    }
}

/// embedding-worker（`osint-embedding-worker`）的 health 與投影設定。
///
/// `batch_size`／`concurrent_inferences` **不**在這裡——沿用 [`EmbeddingSection`]。
/// 兩個各自維護一份只會製造「兩者不一致」的坑。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingWorkerSection {
    pub bind: String,
    pub consumer_group: String,
    /// Entity 向量投影的 index 名。Document 向量仍寫進 `[indexer].index`。
    pub entities_index: String,
    /// rebuild 時每頁掃描筆數。
    pub page_size: u32,
    /// 暫時性錯誤（PostgreSQL／OpenSearch／ml-commons 連不上、逾時、斷路器）原地重試同一則的
    /// 退避初始值（毫秒）。必須 > 0。見 KNOWN_GAPS §32。
    #[serde(default = "default_retry_backoff_initial_ms")]
    pub backoff_initial_ms: u64,
    /// 原地重試退避上限（毫秒）。必須 ≥ `backoff_initial_ms`。
    #[serde(default = "default_retry_backoff_max_ms")]
    pub backoff_max_ms: u64,
}

impl Default for EmbeddingWorkerSection {
    fn default() -> Self {
        Self {
            // 18080–18086 已分別是 api／collector／normalizer／deduplicator／
            // entity-worker／indexer／graph-worker 的 health 埠。
            bind: "127.0.0.1:18087".into(),
            consumer_group: "osint-embedding-worker".into(),
            entities_index: "osint-entities".into(),
            page_size: 100,
            backoff_initial_ms: default_retry_backoff_initial_ms(),
            backoff_max_ms: default_retry_backoff_max_ms(),
        }
    }
}

impl EmbeddingWorkerSection {
    /// 檢查原地重試的退避設定。
    pub fn validate(&self) -> Result<(), String> {
        validate_retry_backoff(
            "embedding_worker",
            self.backoff_initial_ms,
            self.backoff_max_ms,
        )
    }
}

/// stix-worker（`osint-stix-worker`）的 health 與匯入交易上限。
///
/// 真正的 STIX 物件數量上限仍是 [`StixSection::max_objects`]（API 入口先擋）；
/// `max_objects_per_tx` 是 worker 端的第二道硬上限，超過就整批失敗、不拆交易。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StixWorkerSection {
    pub bind: String,
    pub consumer_group: String,
    /// 單次 `stix_import` 交易最多寫入幾筆已對應的 Entity。超過整批 Failed。
    pub max_objects_per_tx: usize,
}

impl Default for StixWorkerSection {
    fn default() -> Self {
        Self {
            // 18080–18087 已分別是 api／collector／normalizer／deduplicator／
            // entity-worker／indexer／graph-worker／embedding-worker 的 health 埠。
            bind: "127.0.0.1:18088".into(),
            consumer_group: "osint-stix-worker".into(),
            max_objects_per_tx: 10_000,
        }
    }
}

/// discovery-worker（`osint-discovery-worker`）的 health 與 consumer 設定。
///
/// Phase 3 Step A 骨架階段只用得到 `bind`／`consumer_group`——沒有
/// Discovery method 執行邏輯，自然也還沒有任何「per-run 上限」之類的設定
/// 需要放在這裡（那些是 `CollectionBudget` 的職責，per-collection，不是
/// per-worker 的全域設定）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveryWorkerSection {
    pub bind: String,
    pub consumer_group: String,
}

impl Default for DiscoveryWorkerSection {
    fn default() -> Self {
        Self {
            // 18080-18088 已分別是既有服務的 health 埠，18089 是下一個。
            bind: "127.0.0.1:18089".into(),
            consumer_group: "osint-discovery-worker".into(),
        }
    }
}

/// chunk-worker（`osint-chunk-worker`，ADR-016 階段 5 M1）的 health、consumer 與切段設定。
///
/// 切段參數的意義與檢查見 `chunker::ChunkerConfig`；改任何一個切段參數都等於換策略，
/// 要升 `chunker::Strategy::version` 並 `--rebuild`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkWorkerSection {
    pub bind: String,
    pub consumer_group: String,
    /// e5 `tokenizer.json` 路徑。容器內由 image 帶（建置時驗 sha256），本機用
    /// `scripts/fetch-e5-tokenizer.sh` 下載。
    pub tokenizer_path: String,
    pub target_tokens: u32,
    pub overlap_tokens: u32,
    pub max_model_tokens: u32,
    pub max_header_tokens: u32,
    /// 串接文字的 byte 上限，超過截斷（外部輸入不可信）。
    pub max_source_bytes: usize,
    /// `--rebuild` 每頁讀幾份文件。
    pub rebuild_page_size: u32,
}

impl Default for ChunkWorkerSection {
    fn default() -> Self {
        Self {
            // 18080-18089 已分別是既有服務的 health 埠，18090 是下一個。
            bind: "127.0.0.1:18090".into(),
            consumer_group: "osint-chunk-worker".into(),
            tokenizer_path: "models/e5-small/tokenizer.json".into(),
            target_tokens: 300,
            overlap_tokens: 100,
            max_model_tokens: 512,
            max_header_tokens: 64,
            max_source_bytes: 2 * 1024 * 1024,
            rebuild_page_size: 200,
        }
    }
}

/// cooccurrence-worker（`osint-cooccurrence-worker`，ADR-016 D9 M3）的 health、consumer 與對應設定。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CooccurrenceWorkerSection {
    pub bind: String,
    pub consumer_group: String,
    /// 單段相異實體數上限 K（D9-5）。超過整段不產生配對。改它等於換規則：要 `--rebuild`。
    pub max_entities_per_chunk: usize,
    /// `--rebuild` 每頁讀幾份有段落的文件（adapter 夾在 1..=1000）。
    pub rebuild_page_size: u32,
}

impl Default for CooccurrenceWorkerSection {
    fn default() -> Self {
        Self {
            // 18090 chunk-worker、18091 osint-inference、18092 chunk-embedder，18093 是下一個。
            bind: "127.0.0.1:18093".into(),
            consumer_group: "osint-cooccurrence-worker".into(),
            max_entities_per_chunk: 50,
            rebuild_page_size: 200,
        }
    }
}

/// chunk-embedder（`osint-chunk-embedder`，ADR-016 階段 5 M2）的 health、consumer 與推論設定。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkEmbedderSection {
    pub bind: String,
    pub consumer_group: String,
    /// osint-inference 的 base URL（不含 `/v1/embeddings`）。
    pub inference_url: String,
    pub inference_timeout_secs: u64,
    pub index: String,
    /// 每次送推論的段落數（服務內部逐筆跑；這只省 HTTP 來回）。
    pub batch_size: usize,
    pub backoff_initial_ms: u64,
    pub backoff_max_ms: u64,
    /// 單批「每 token 耗時」超過移動基準 × 這個倍數就暫停 `slow_pause_ms`。待 M2-4 實測後調整。
    pub slow_factor: f64,
    pub slow_pause_ms: u64,
    pub rebuild_page_size: u32,
}

impl Default for ChunkEmbedderSection {
    fn default() -> Self {
        Self {
            // 18090 是 chunk-worker，18091 是 osint-inference。
            bind: "127.0.0.1:18092".into(),
            consumer_group: "osint-chunk-embedder".into(),
            inference_url: "http://127.0.0.1:18091".into(),
            inference_timeout_secs: 60,
            index: "osint-chunks".into(),
            batch_size: 8,
            backoff_initial_ms: 1000,
            backoff_max_ms: 30_000,
            slow_factor: 3.0,
            slow_pause_ms: 2000,
            rebuild_page_size: 100,
        }
    }
}

impl ChunkEmbedderSection {
    /// 檢查原地重試的退避設定（推論暫時性失敗與 PG／OpenSearch 暫時性失敗共用）。
    pub fn validate(&self) -> Result<(), String> {
        validate_retry_backoff(
            "chunk_embedder",
            self.backoff_initial_ms,
            self.backoff_max_ms,
        )
    }
}

/// `POST /api/v1/import` 的上傳與解析上限。每一項都必須有值，沒有「不限」這個選項。
///
/// `max_upload_bytes` 與 `[http].request_body_limit_bytes` 是兩條獨立的界線：
/// 一般 API 的 JSON body 維持 1 MiB 即可，檔案上傳需要大得多，
/// 所以 import 路由自己掛一層較寬的上限，不去放寬其他路由。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportSection {
    /// 單次上傳的檔案 bytes 上限。超過回 413。
    pub max_upload_bytes: u64,
    /// 單次匯入最多幾筆紀錄。
    pub max_records: u32,
    /// 單筆紀錄（NDJSON 一行／JSON 陣列一元素／CSV 一列）bytes 上限。
    pub max_record_bytes: u32,
    /// 單一對映欄位 bytes 上限。
    pub max_field_bytes: u32,
    /// JSON 巢狀深度上限。
    pub max_depth: u32,
    /// CSV 欄位數上限。
    pub max_columns: u32,
}

impl Default for ImportSection {
    fn default() -> Self {
        Self {
            max_upload_bytes: 10 * 1024 * 1024,
            max_records: 10_000,
            max_record_bytes: 262_144,
            max_field_bytes: 65_536,
            max_depth: 32,
            max_columns: 512,
        }
    }
}

/// 參考名單匯入（`POST /api/v1/admin/reference-lists/{name}/versions`，ADR-018 M-b）。
///
/// 跟 `[http].request_body_limit_bytes` 是兩條獨立界線（同 `[stix]` 的做法）：一般 API body 維持 1 MiB，
/// 名單匯入另給上限。entry 數上限是 `storage_core::REFERENCE_ENTRIES_PER_IMPORT_MAX`（程式常數，不開放設定）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceListsSection {
    /// 匯入請求 body 上限（bytes，已解析的 JSON）。超過回 413。
    pub max_import_bytes: u64,
}

impl Default for ReferenceListsSection {
    fn default() -> Self {
        Self {
            // ATT&CK enterprise 解析後約幾百 KB；Wikidata 子集數萬筆約數十 MB。推測值，未實測。
            max_import_bytes: 64 * 1024 * 1024,
        }
    }
}

/// `[resolver]`：resolution method 的設定。目前只有名單方法一段。
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ResolverSection {
    #[serde(default)]
    pub reference_list: ResolverReferenceListSection,
}

/// `[resolver.reference_list]`：本機參考名單 resolution method（ADR-018 M-c）。
///
/// 跟 `[reference_lists]`（名單**匯入**的上限）是兩回事：這一段管「resolve 時要不要查名單、
/// 每次最多查多少」。core-api 與 stix-worker 讀同一段。
///
/// 預設**啟用**：只查本機、只產生 Pending 候選、預設不在自動核准白名單內。
/// 每個欄位都有 `#[serde(default)]`，舊設定檔沒有這一段（或只寫一部分）也能載入。
///
/// 檢查在組裝端（`resolver::assemble_reference_list_config`）：這個 crate 不依賴
/// `core-model`，所以 `entity_types` 存字串、不在 `load_from` 驗名稱。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolverReferenceListSection {
    /// 主開關。`false` = resolve 不查名單、不產生 `reference_list` 候選。
    #[serde(default = "default_reference_list_enabled")]
    pub enabled: bool,
    /// 只有這些型別的 Entity 會查名單（`EntityType` 的 snake_case 名稱）。
    /// 含不認識的名稱 → 組裝端記 error 並**強制停用**這個方法（服務照常啟動）。
    #[serde(default = "default_reference_list_entity_types")]
    pub entity_types: Vec<String>,
    /// 每個 Entity 最多用幾個 key（名稱 1 個＋別名）。
    #[serde(default = "default_reference_list_max_keys_per_entity")]
    pub max_keys_per_entity: usize,
    /// 每個 key 最多取幾筆名單 entry。執行時夾在 1..=100。
    #[serde(default = "default_reference_list_max_entries_per_key")]
    pub max_entries_per_key: u32,
    /// 每個 Entity 最多保留幾筆不同的 entry。
    #[serde(default = "default_reference_list_max_entries_total")]
    pub max_entries_total: usize,
    /// 每次 resolve 最多做幾次「用名單別名找 Entity」的查詢。
    #[serde(default = "default_reference_list_max_name_lookups")]
    pub max_name_lookups: usize,
    /// 每次 resolve 最多考慮幾個對象 Entity。
    #[serde(default = "default_reference_list_max_candidates")]
    pub max_candidates: usize,
}

fn default_reference_list_enabled() -> bool {
    true
}

fn default_reference_list_entity_types() -> Vec<String> {
    ["organization", "threat_actor", "person"]
        .iter()
        .map(ToString::to_string)
        .collect()
}

fn default_reference_list_max_keys_per_entity() -> usize {
    8
}

fn default_reference_list_max_entries_per_key() -> u32 {
    10
}

fn default_reference_list_max_entries_total() -> usize {
    16
}

fn default_reference_list_max_name_lookups() -> usize {
    64
}

fn default_reference_list_max_candidates() -> usize {
    32
}

impl Default for ResolverReferenceListSection {
    fn default() -> Self {
        Self {
            enabled: default_reference_list_enabled(),
            entity_types: default_reference_list_entity_types(),
            max_keys_per_entity: default_reference_list_max_keys_per_entity(),
            max_entries_per_key: default_reference_list_max_entries_per_key(),
            max_entries_total: default_reference_list_max_entries_total(),
            max_name_lookups: default_reference_list_max_name_lookups(),
            max_candidates: default_reference_list_max_candidates(),
        }
    }
}

/// STIX 2.1 Adapter（SPEC_V0.2 §18-19）的匯入／匯出限制。
///
/// 跟 `[http].request_body_limit_bytes` 是兩條獨立界線：一般 API 的 JSON
/// body 維持 1 MiB，STIX bundle 另外給 50 MiB，不放寬其他路由。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StixSection {
    /// STIX bundle 上傳大小上限（bytes）。超過回 413。
    pub max_bundle_bytes: u64,
    /// bundle 裡 `objects` 陣列的數量上限。超過回 413。
    pub max_objects: usize,
}

impl Default for StixSection {
    fn default() -> Self {
        Self {
            max_bundle_bytes: 50 * 1024 * 1024,
            max_objects: 10_000,
        }
    }
}

/// Embedding 產生的參數（V0.2 Phase 3）。OpenSearch 連線位址**不**在這裡——
/// 直接沿用 `[storage.search].url`，ml-commons 跑在同一個 OpenSearch 叢集上，
/// 兩個各自維護一份 URL 只會製造「兩者不一致」的坑。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EmbeddingSection {
    /// `embed_batch` 一次送幾筆給 ml-commons `_predict`。
    pub batch_size: usize,
    /// 同時進行中的推論請求數上限（bounded semaphore，CLAUDE.md §6）。
    pub concurrent_inferences: usize,
    /// Semantic dedup（deduplicator Stage 5）的 cosine 門檻。
    ///
    /// ⚠️ **這個值目前只有 deduplicator 在用**。resolver 的
    /// `semantic_similarity` 方法目前是獨立硬編碼的
    /// `SEMANTIC_SIMILARITY_THRESHOLD`（見 `crates/resolver/src/service.rs`），
    /// 沒有讀這個 config 欄位——兩者是兩個不同的數字，不要假設改這裡
    /// resolver 的行為會跟著變。這是已知的技術債，不在這次改動範圍內。
    ///
    /// # ⚠️ 這不是校準過的數字，現在會真的把文件標成 duplicate
    ///
    /// `0.90` 是 Phase 0 用一小組句子**推論**出來的暫定值，**從來沒有用真實
    /// OSINT 語料驗證過**。e5-small 的向量各向異性很強：完全不相關的文字
    /// baseline cosine 就有 ~0.83（見 `docs/developer/embedding.md` §5.1），
    /// 跟 0.90 只差 0.07。Stage 5 會用這個數字自動寫 `DuplicateGroup`、
    /// 把 `documents.duplicate_of` 指過去——誤判的代價不再是「紙上談兵」，
    /// 是下游 entity／search 直接跳過那份文件。
    ///
    /// 不要因為「設定檔裡寫了 0.90」就當成已驗證。要改這個值，先用真實
    /// 語料量 false-positive／false-negative，不要靠感覺微調。
    /// `osint-deduplicator` 啟用 Stage 5 時會再打一行 `tracing::warn!`。
    pub similarity_threshold: f64,
    /// Stage 5 把當場算出的向量寫進 Redis 的 TTL（秒）。
    ///
    /// 給 `object.normalized` → Stage 5 → `entity.extracted` →
    /// embedding-worker 這段路徑用：embedding-worker 先查這把 key，
    /// 命中就不必再打 ml-commons。預設 15 分鐘——短於 5 分鐘時正常
    /// consumer lag 就會讓快取過期，長於 1 小時會讓 Redis 堆不會再被
    /// 讀到的向量。實際使用時會夾在 300..=3600。
    ///
    /// `#[serde(default)]`：舊設定檔沒有這個鍵時仍能載入。
    #[serde(default = "default_dedup_cache_ttl_secs")]
    pub dedup_cache_ttl_secs: u64,
}

fn default_dedup_cache_ttl_secs() -> u64 {
    900
}

impl EmbeddingSection {
    /// Stage 5 Redis 快取 TTL。設定值會夾在 300..=3600 秒：
    /// 短於 5 分鐘，正常 consumer lag 就會讓快取過期；長於 1 小時會讓
    /// Redis 堆不會再被讀到的向量。
    #[must_use]
    pub fn dedup_cache_ttl(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.dedup_cache_ttl_secs.clamp(300, 3600))
    }
}

impl Default for EmbeddingSection {
    fn default() -> Self {
        Self {
            batch_size: 32,
            concurrent_inferences: 4,
            similarity_threshold: 0.90,
            dedup_cache_ttl_secs: default_dedup_cache_ttl_secs(),
        }
    }
}

/// Hybrid search（`POST /search/hybrid`，SPEC §15）的排序權重。
///
/// SPEC 明講「權重放 config，不可 hardcode route handler」。V0.2 用 RRF
/// （Reciprocal Rank Fusion）合成各訊號的排名，不是加權和——RRF 不需要
/// 把 BM25 分數與 cosine 分數強行對齊到同一個範圍。權重是「這個訊號在
/// RRF 公式裡的比重」，不是原始分數的乘數。
///
/// `entity_match`／`recency`／`source_score`／`confidence` 預設 0.0。
/// V0.2 **沒有實作這四個訊號**（沒有對應的排名清單），不是「權重設 0
/// 但其實有算」。設非零時 `osint-api` 啟動會打 warning，排序不會變。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HybridSearchSection {
    pub bm25_weight: f64,
    pub vector_weight: f64,
    pub entity_match_weight: f64,
    pub recency_weight: f64,
    pub source_score_weight: f64,
    pub confidence_weight: f64,
}

impl Default for HybridSearchSection {
    fn default() -> Self {
        Self {
            bm25_weight: 1.0,
            vector_weight: 1.0,
            entity_match_weight: 0.0,
            recency_weight: 0.0,
            source_score_weight: 0.0,
            confidence_weight: 0.0,
        }
    }
}

/// 段落向量檢索（ADR-016 階段 5 M3-1）：`/search/semantic`、`/search/hybrid` 的向量路
/// 改查 `osint-chunks`，依文件去重取最好的一段。
///
/// 查詢向量由 osint-inference 算（`query: ` 前綴、e5，與段落向量同一個模型），
/// 不是 ml-commons。推論或段落 kNN 失敗、或段落 index 沒有結果時退回文件向量，
/// 回應帶 `degraded_reason`，不回 5xx。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChunkSearchSection {
    /// 請求沒帶 `retrieval` 時 `/search/semantic` 是否走段落。預設 true：
    /// 2026-11-30 評估 v0 R@5 0.77→0.83、MRR 0.715→0.797；OSINT R@10 0.50→0.61、R@5／MRR 持平。
    pub semantic_default: bool,
    /// 請求沒帶 `retrieval` 時 `/search/hybrid` 的向量訊號是否走段落。預設 **false**：
    /// 同日評估 OSINT 變差（問句 R@5 0.47→0.39；關鍵字 R@5 0.61→0.53、MRR 0.460→0.428），
    /// v0 關鍵字 MRR 也降（0.835→0.815）。請求仍可帶 `"retrieval": "chunk"`。
    pub hybrid_default: bool,
    /// 必須與 `[chunk_embedder].index` 相同，否則查的是空 index（一律降級）。
    pub index: String,
    /// osint-inference 的 base URL（不含 `/v1/embeddings`）。
    pub inference_url: String,
    /// 查詢向量推論逾時。逾時就降級，不要讓使用者等完 chunk-embedder 那種 60 秒。
    pub inference_timeout_ms: u64,
    /// 段落 kNN 取幾段再依文件去重。M2-4 評估用 200；上限是 OpenSearch adapter 的 200。
    pub k: u32,
}

impl Default for ChunkSearchSection {
    fn default() -> Self {
        Self {
            semantic_default: true,
            hybrid_default: false,
            index: "osint-chunks".into(),
            inference_url: "http://127.0.0.1:18091".into(),
            inference_timeout_ms: 3000,
            k: 200,
        }
    }
}

impl ChunkSearchSection {
    pub fn validate(&self) -> Result<(), String> {
        if self.k == 0 || self.k > 200 {
            return Err(format!(
                "[search_chunks].k 必須在 1..=200（目前是 {}）。OpenSearch adapter 會把 k 夾在 200，\
                 設更大只會讓去重後的文件數比預期少而不報錯",
                self.k
            ));
        }
        if self.inference_timeout_ms == 0 {
            return Err(
                "[search_chunks].inference_timeout_ms 必須 > 0。要關掉段落路請設 semantic_default／hybrid_default = false"
                    .into(),
            );
        }
        Ok(())
    }
}

/// AI 輔助自動核准（ADR-012）。**預設完全關閉**——`enabled = false` 時，
/// 這個 section 的其他欄位都不會被讀取，resolver 行為跟 ADR-012 之前完全一樣。
///
/// 這是對 `.claude/CLAUDE.md` §5「AI output ... cannot directly override
/// policy/identity decisions」的刻意例外，細節見 ADR-012。門檻數字**沒有用真實
/// OSINT 語料驗證過**，比照 [`EmbeddingSection::similarity_threshold`] 的警告寫法。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AutoApprovalSection {
    /// 主開關。`false` = 所有 resolution candidate 維持 `Pending`，
    /// 與 ADR-012 之前的行為完全相同。
    #[serde(default)]
    pub enabled: bool,
    /// score >= 這個值的候選直接自動核准並執行 merge，不經 LLM。
    /// 設超過 1.0 等同「純分數路徑永不觸發」。
    ///
    /// ⚠️ 未經真實語料驗證。目前只有 `exact_identifier`（固定 0.95 分）能達到。
    #[serde(default = "default_auto_confirm_score")]
    pub auto_confirm_score: f64,
    /// `[llm_review_score, auto_confirm_score)` 區間的候選送 LLM 審查
    /// （前提是 `llm.enabled = true`；未啟用時這個區間的候選維持 Pending）。
    ///
    /// ⚠️ 未經真實語料驗證。
    #[serde(default = "default_llm_review_score")]
    pub llm_review_score: f64,
    /// 單次 `resolve_entity` 呼叫最多觸發幾筆自動 merge，防止連環效應。
    #[serde(default = "default_max_auto_merges_per_resolve")]
    pub max_auto_merges_per_resolve: u32,
    /// 自動核准後 merge 的 survivor 選擇策略。V0.2 只有 `"source"`
    /// （呼叫 `resolve_entity` 的目標 Entity 存活）。
    #[serde(default = "default_survivor_strategy")]
    pub survivor_strategy: String,
    /// 可以參與自動核准的 resolution method 白名單（ADR-018 Q7）。
    ///
    /// 白名單外的候選**完全不影響**自動核准：不參與取最高分、不能觸發 merge。
    /// 預設 = SPEC §6 的十種既有方法；ADR-018 的 `reference_list`／
    /// `external_decision`／`local_llm_review` 預設**不在**內。
    ///
    /// 名稱檢查在組裝端（`resolver::vet_eligible_methods`）：未知名稱 → 強制停用
    /// 自動核准並記 error；含 ADR-018 方法 → 記 warn（與 CLAUDE.md §5 衝突）。
    /// 這個 crate 不依賴 `core-model`，所以不在 `load_from` 驗名稱。
    #[serde(default = "default_eligible_methods")]
    pub eligible_methods: Vec<String>,
    #[serde(default)]
    pub llm: AutoApprovalLlmSection,
}

/// 本地 Qwen LLM（或任何 OpenAI 相容 endpoint）的連線設定。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AutoApprovalLlmSection {
    /// LLM 中間帶審查開關。`false` 時中間帶候選一律維持 Pending
    /// （即使 `auto_approval.enabled = true`）。
    #[serde(default)]
    pub enabled: bool,
    /// OpenAI 相容 endpoint base URL，例如 vLLM 的 `http://ai-inference:8000/v1`。
    #[serde(default = "default_llm_base_url")]
    pub base_url: String,
    /// 模型名稱（對應 `docs/architecture/LOCAL_AI.md` 的 alias `qwen-primary`）。
    #[serde(default = "default_llm_model")]
    pub model: String,
    /// 模型版本／revision（SPEC_V0.3 §4 `AiRun.model_version`）。目前沒有真的
    /// 在跑的推論服務可以查版本，預設 `"unknown"` 誠實反映這件事——不要編一個
    /// 假版本號。等真實 runtime（V0.3 Phase 5）接上才會有真實值可填。
    #[serde(default = "default_llm_model_version")]
    pub model_version: String,
    /// 單次推論逾時（秒）。
    #[serde(default = "default_llm_timeout_secs")]
    pub timeout_secs: u64,
    /// 逾時後重試次數。`0` = 不重試，直接退回 Pending
    /// （LLM 推論是非必要路徑，重試只是讓使用者多等，比照
    /// CLAUDE.md「暫時性錯誤可退避重試；永久性錯誤立刻拋出」的分類，
    /// 但這裡連暫時性錯誤預設都不重試，因為降級路徑本來就安全）。
    #[serde(default)]
    pub max_retries: u32,
    /// 同時進行的 LLM 推論上限（bounded semaphore，CLAUDE.md §6）。
    #[serde(default = "default_llm_max_concurrent")]
    pub max_concurrent: usize,
    #[serde(default = "default_llm_max_tokens")]
    pub max_tokens: u32,
    /// 0.0 = 確定性輸出，適合判斷任務而非生成任務。
    #[serde(default)]
    pub temperature: f64,
    /// 是否允許模型在中間帶判斷時展開推理過程（部分本地模型走
    /// chain-of-thought，回應會多一個 `reasoning` 欄位）。預設 `false`：
    /// entity resolution 是二元判斷、輸入已經結構化，不需要推理過程，
    /// 關閉可以更快、更省 token。設 `true` 可以讓模型展開推理，代價是
    /// 較慢較貴，但對輸入複雜、需要模型先拆解問題的情境可能更準確。
    #[serde(default = "default_llm_enable_reasoning")]
    pub enable_reasoning: bool,
}

fn default_auto_confirm_score() -> f64 {
    0.95
}

fn default_llm_review_score() -> f64 {
    0.70
}

fn default_max_auto_merges_per_resolve() -> u32 {
    3
}

fn default_survivor_strategy() -> String {
    "source".to_string()
}

/// SPEC §6 的十種既有方法（與 `core_model::RESOLUTION_METHODS[..10]` 同序）。
///
/// 現況（2026-12-08）真正會產生候選的是 `exact_identifier`（entity-worker）、
/// `normalized_name`／`alias`／`domain`／`account_handle`（resolve_entity）、
/// `semantic_similarity`（embedder 仍是 mock，實際回空）、`graph_context`
/// （獨立 endpoint，不進自動核准評估）。`url`／`email`／`external_id` 沒有產生者，
/// 列進來只是維持 ADR-012 之前「所有既有方法都可參與」的行為不變。
fn default_eligible_methods() -> Vec<String> {
    [
        "exact_identifier",
        "normalized_name",
        "alias",
        "domain",
        "url",
        "account_handle",
        "email",
        "external_id",
        "semantic_similarity",
        "graph_context",
    ]
    .iter()
    .map(|m| (*m).to_string())
    .collect()
}

fn default_llm_base_url() -> String {
    "http://ai-inference:8000/v1".to_string()
}

fn default_llm_model() -> String {
    "qwen-primary".to_string()
}

fn default_llm_model_version() -> String {
    "unknown".to_string()
}

fn default_llm_timeout_secs() -> u64 {
    30
}

fn default_llm_max_concurrent() -> usize {
    2
}

fn default_llm_max_tokens() -> u32 {
    512
}

fn default_llm_enable_reasoning() -> bool {
    false
}

impl AutoApprovalSection {
    /// 門檻設定是否自洽（`auto_confirm_score >= llm_review_score`）。
    /// 不自洽時呼叫端應該視為設定錯誤、記警告並停用自動核准——但記警告
    /// 需要 `tracing`，這個 crate 不依賴 `tracing`，所以只回傳布林值，
    /// 由組裝端（`core-api` 或未來的 resolver 組裝點）決定怎麼處理。
    #[must_use]
    pub fn thresholds_are_sane(&self) -> bool {
        self.auto_confirm_score >= self.llm_review_score
    }
}

impl Default for AutoApprovalSection {
    fn default() -> Self {
        Self {
            enabled: false,
            auto_confirm_score: default_auto_confirm_score(),
            llm_review_score: default_llm_review_score(),
            max_auto_merges_per_resolve: default_max_auto_merges_per_resolve(),
            survivor_strategy: default_survivor_strategy(),
            eligible_methods: default_eligible_methods(),
            llm: AutoApprovalLlmSection::default(),
        }
    }
}

impl Default for AutoApprovalLlmSection {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: default_llm_base_url(),
            model: default_llm_model(),
            model_version: default_llm_model_version(),
            timeout_secs: default_llm_timeout_secs(),
            max_retries: 0,
            max_concurrent: default_llm_max_concurrent(),
            max_tokens: default_llm_max_tokens(),
            temperature: 0.0,
            enable_reasoning: default_llm_enable_reasoning(),
        }
    }
}

/// `[ai_gateway]`：AI 閘道的觀測與額度相關設定。
///
/// 目前只有 `[ai_gateway.pressure]`。額度上限本身在 collection budget
/// （`daily_ai_budget`／`max_ai_calls_per_run`），不走這一段。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct AiGatewaySection {
    #[serde(default)]
    pub pressure: AiGatewayPressureSection,
}

/// `[ai_gateway.pressure]`：[`ObservedPressure`] 的門檻。
///
/// **全部都是推測值，未做容量測試。** 換部署或真實流量來了之後應重測再改。
/// `enabled = false` 時壓力訊號永遠回 Normal（仍可記錄樣本與 metric）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AiGatewayPressureSection {
    #[serde(default = "default_pressure_enabled")]
    pub enabled: bool,
    #[serde(default = "default_pressure_window_secs")]
    pub window_secs: u64,
    #[serde(default = "default_pressure_min_samples")]
    pub min_samples: usize,
    #[serde(default = "default_pressure_cooldown_secs")]
    pub cooldown_secs: u64,
    #[serde(default = "default_pressure_elevated_p95_ms")]
    pub elevated_p95_ms: u64,
    #[serde(default = "default_pressure_high_p95_ms")]
    pub high_p95_ms: u64,
    #[serde(default = "default_pressure_critical_p95_ms")]
    pub critical_p95_ms: u64,
    #[serde(default = "default_pressure_elevated_429_ratio")]
    pub elevated_429_ratio: f64,
    #[serde(default = "default_pressure_high_429_ratio")]
    pub high_429_ratio: f64,
    #[serde(default = "default_pressure_critical_429_ratio")]
    pub critical_429_ratio: f64,
    #[serde(default = "default_pressure_elevated_timeout_ratio")]
    pub elevated_timeout_ratio: f64,
    #[serde(default = "default_pressure_high_timeout_ratio")]
    pub high_timeout_ratio: f64,
    #[serde(default = "default_pressure_critical_timeout_ratio")]
    pub critical_timeout_ratio: f64,
    #[serde(default = "default_pressure_elevated_5xx_ratio")]
    pub elevated_5xx_ratio: f64,
    #[serde(default = "default_pressure_high_5xx_ratio")]
    pub high_5xx_ratio: f64,
    #[serde(default = "default_pressure_critical_5xx_ratio")]
    pub critical_5xx_ratio: f64,
    #[serde(default = "default_pressure_elevated_queue")]
    pub elevated_queue: usize,
    #[serde(default = "default_pressure_high_queue")]
    pub high_queue: usize,
    #[serde(default = "default_pressure_critical_queue")]
    pub critical_queue: usize,
}

fn default_pressure_enabled() -> bool {
    true
}
fn default_pressure_window_secs() -> u64 {
    30
}
fn default_pressure_min_samples() -> usize {
    5
}
fn default_pressure_cooldown_secs() -> u64 {
    15
}
fn default_pressure_elevated_p95_ms() -> u64 {
    5_000
}
fn default_pressure_high_p95_ms() -> u64 {
    15_000
}
fn default_pressure_critical_p95_ms() -> u64 {
    30_000
}
fn default_pressure_elevated_429_ratio() -> f64 {
    0.10
}
fn default_pressure_high_429_ratio() -> f64 {
    0.25
}
fn default_pressure_critical_429_ratio() -> f64 {
    0.50
}
fn default_pressure_elevated_timeout_ratio() -> f64 {
    0.05
}
fn default_pressure_high_timeout_ratio() -> f64 {
    0.15
}
fn default_pressure_critical_timeout_ratio() -> f64 {
    0.30
}
fn default_pressure_elevated_5xx_ratio() -> f64 {
    0.05
}
fn default_pressure_high_5xx_ratio() -> f64 {
    0.15
}
fn default_pressure_critical_5xx_ratio() -> f64 {
    0.30
}
fn default_pressure_elevated_queue() -> usize {
    2
}
fn default_pressure_high_queue() -> usize {
    8
}
fn default_pressure_critical_queue() -> usize {
    16
}

impl Default for AiGatewayPressureSection {
    fn default() -> Self {
        Self {
            enabled: default_pressure_enabled(),
            window_secs: default_pressure_window_secs(),
            min_samples: default_pressure_min_samples(),
            cooldown_secs: default_pressure_cooldown_secs(),
            elevated_p95_ms: default_pressure_elevated_p95_ms(),
            high_p95_ms: default_pressure_high_p95_ms(),
            critical_p95_ms: default_pressure_critical_p95_ms(),
            elevated_429_ratio: default_pressure_elevated_429_ratio(),
            high_429_ratio: default_pressure_high_429_ratio(),
            critical_429_ratio: default_pressure_critical_429_ratio(),
            elevated_timeout_ratio: default_pressure_elevated_timeout_ratio(),
            high_timeout_ratio: default_pressure_high_timeout_ratio(),
            critical_timeout_ratio: default_pressure_critical_timeout_ratio(),
            elevated_5xx_ratio: default_pressure_elevated_5xx_ratio(),
            high_5xx_ratio: default_pressure_high_5xx_ratio(),
            critical_5xx_ratio: default_pressure_critical_5xx_ratio(),
            elevated_queue: default_pressure_elevated_queue(),
            high_queue: default_pressure_high_queue(),
            critical_queue: default_pressure_critical_queue(),
        }
    }
}

impl AiGatewayPressureSection {
    /// 門檻是否自洽。不自洽時 `load_from` 會拒絕整份設定。
    pub fn validate(&self) -> Result<(), String> {
        if self.window_secs < 1 {
            return Err("[ai_gateway.pressure].window_secs 必須 ≥ 1".into());
        }
        if self.min_samples < 1 {
            return Err("[ai_gateway.pressure].min_samples 必須 ≥ 1".into());
        }
        fn ordered_ms(name: &str, elevated: u64, high: u64, critical: u64) -> Result<(), String> {
            if elevated < high && high < critical {
                Ok(())
            } else {
                Err(format!(
                    "[ai_gateway.pressure] 的 {name} 必須 elevated < high < critical \
                     （目前 {elevated} / {high} / {critical}）。請調整後重載設定"
                ))
            }
        }
        fn ordered_ratio(
            name: &str,
            elevated: f64,
            high: f64,
            critical: f64,
        ) -> Result<(), String> {
            for (label, value) in [
                ("elevated", elevated),
                ("high", high),
                ("critical", critical),
            ] {
                if !(0.0..=1.0).contains(&value) {
                    return Err(format!(
                        "[ai_gateway.pressure] 的 {name} {label} 必須在 0..=1（目前 {value}）"
                    ));
                }
            }
            if elevated < high && high < critical {
                Ok(())
            } else {
                Err(format!(
                    "[ai_gateway.pressure] 的 {name} 必須 elevated < high < critical \
                     （目前 {elevated} / {high} / {critical}）。請調整後重載設定"
                ))
            }
        }
        fn ordered_queue(
            name: &str,
            elevated: usize,
            high: usize,
            critical: usize,
        ) -> Result<(), String> {
            if elevated < high && high < critical {
                Ok(())
            } else {
                Err(format!(
                    "[ai_gateway.pressure] 的 {name} 必須 elevated < high < critical \
                     （目前 {elevated} / {high} / {critical}）。請調整後重載設定"
                ))
            }
        }
        ordered_ms(
            "p95_ms",
            self.elevated_p95_ms,
            self.high_p95_ms,
            self.critical_p95_ms,
        )?;
        ordered_ratio(
            "429_ratio",
            self.elevated_429_ratio,
            self.high_429_ratio,
            self.critical_429_ratio,
        )?;
        ordered_ratio(
            "timeout_ratio",
            self.elevated_timeout_ratio,
            self.high_timeout_ratio,
            self.critical_timeout_ratio,
        )?;
        ordered_ratio(
            "5xx_ratio",
            self.elevated_5xx_ratio,
            self.high_5xx_ratio,
            self.critical_5xx_ratio,
        )?;
        ordered_queue(
            "queue",
            self.elevated_queue,
            self.high_queue,
            self.critical_queue,
        )?;
        Ok(())
    }
}

/// `[event_outbox]`：transactional outbox 郵差。業務寫入與事件列同一個交易；
/// 郵差另外 claim／publish／標記。broker 掛掉時列留在表裡，不會丟。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventOutboxSection {
    #[serde(default = "default_event_outbox_enabled")]
    pub enabled: bool,
    /// 輪詢間隔（毫秒）。必須 ≥ 100。預設 500：接近即時，又不至於每毫秒打 DB。
    #[serde(default = "default_event_outbox_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// 每次 claim 最多幾列。必須 1..=500。
    #[serde(default = "default_event_outbox_batch_size")]
    pub batch_size: u32,
    /// 第一次失敗後的退避基數（毫秒）。必須 ≥ 1。
    #[serde(default = "default_event_outbox_backoff_base_ms")]
    pub backoff_base_ms: u64,
    /// 退避上限（毫秒）。必須 ≥ `backoff_base_ms`。
    #[serde(default = "default_event_outbox_backoff_max_ms")]
    pub backoff_max_ms: u64,
    /// claim 後的租約（毫秒）。必須 ≥ 1000。Kafka send timeout 是 10s，預設 30s。
    #[serde(default = "default_event_outbox_lease_ms")]
    pub lease_ms: u64,
    /// 已送列保留幾小時後由郵差 purge。`0` = 不刪。必須 ≤ 168（7 天）。
    #[serde(default = "default_event_outbox_published_retention_hours")]
    pub published_retention_hours: u32,
}

fn default_event_outbox_enabled() -> bool {
    true
}
fn default_event_outbox_poll_interval_ms() -> u64 {
    500
}
fn default_event_outbox_batch_size() -> u32 {
    50
}
fn default_event_outbox_backoff_base_ms() -> u64 {
    1_000
}
fn default_event_outbox_backoff_max_ms() -> u64 {
    60_000
}
fn default_event_outbox_lease_ms() -> u64 {
    30_000
}
fn default_event_outbox_published_retention_hours() -> u32 {
    24
}

impl Default for EventOutboxSection {
    fn default() -> Self {
        Self {
            enabled: default_event_outbox_enabled(),
            poll_interval_ms: default_event_outbox_poll_interval_ms(),
            batch_size: default_event_outbox_batch_size(),
            backoff_base_ms: default_event_outbox_backoff_base_ms(),
            backoff_max_ms: default_event_outbox_backoff_max_ms(),
            lease_ms: default_event_outbox_lease_ms(),
            published_retention_hours: default_event_outbox_published_retention_hours(),
        }
    }
}

impl EventOutboxSection {
    /// 檢查間隔／批次／退避是否自洽。失敗訊息會說明怎麼改。
    pub fn validate(&self) -> Result<(), String> {
        if self.poll_interval_ms < 100 {
            return Err(format!(
                "[event_outbox].poll_interval_ms 必須 ≥ 100（目前是 {}）。\
                 郵差不該比 100ms 更勤地掃表；要關掉請設 enabled = false",
                self.poll_interval_ms
            ));
        }
        if !(1..=500).contains(&self.batch_size) {
            return Err(format!(
                "[event_outbox].batch_size 必須在 1..=500（目前是 {}）。\
                 單次 claim 至少一列、最多 500（與 storage 層硬上限相同）",
                self.batch_size
            ));
        }
        if self.backoff_base_ms < 1 {
            return Err(format!(
                "[event_outbox].backoff_base_ms 必須 ≥ 1（目前是 {}）",
                self.backoff_base_ms
            ));
        }
        if self.backoff_max_ms < self.backoff_base_ms {
            return Err(format!(
                "[event_outbox].backoff_max_ms 必須 ≥ backoff_base_ms（目前是 {} < {}）",
                self.backoff_max_ms, self.backoff_base_ms
            ));
        }
        if self.lease_ms < 1_000 {
            return Err(format!(
                "[event_outbox].lease_ms 必須 ≥ 1000（目前是 {}）。\
                 租約要比 Kafka send timeout（10s）短也沒意義，太短會讓兩個郵差搶同一列",
                self.lease_ms
            ));
        }
        if self.published_retention_hours > 168 {
            return Err(format!(
                "[event_outbox].published_retention_hours 必須 ≤ 168（7 天；目前是 {}）。\
                 outbox 不是稽核日誌；要留更久請改 audit_log。0 = 不刪",
                self.published_retention_hours
            ));
        }
        Ok(())
    }
}

/// 資料保留期限。目前只實作 `[retention.jobs]`；之後加表時在這裡加欄位，
/// 不要另開頂層區段。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RetentionSection {
    #[serde(default)]
    pub jobs: RetentionJobsConfig,
}

/// `[retention.jobs]`：定期清除終態 collect job。
///
/// 天數 `0` = 該規則不刪。其他 job type 不在這份設定裡，不會被排程清掉。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionJobsConfig {
    #[serde(default = "default_retention_jobs_enabled")]
    pub enabled: bool,
    /// 背景任務間隔（秒）。必須 ≥ 60。
    #[serde(default = "default_retention_interval_secs")]
    pub interval_secs: u64,
    /// 單次 DELETE 最多幾列。必須 ≥ 1。
    #[serde(default = "default_retention_batch")]
    pub batch: u32,
    /// 批次之間暫停（毫秒）。`0` = 不暫停。
    #[serde(default = "default_retention_batch_pause_ms")]
    pub batch_pause_ms: u64,
    /// 每次 `run_once` 最多跑幾批。必須 ≥ 1。預設 200 × batch 5000 = 單次最多 100 萬列。
    #[serde(default = "default_retention_max_batches_per_run")]
    pub max_batches_per_run: u32,
    #[serde(default = "default_collect_completed_days")]
    pub collect_completed_days: u32,
    #[serde(default = "default_collect_failed_days")]
    pub collect_failed_days: u32,
    #[serde(default = "default_collect_cancelled_days")]
    pub collect_cancelled_days: u32,
}

fn default_retention_jobs_enabled() -> bool {
    true
}
fn default_retention_interval_secs() -> u64 {
    3600
}
fn default_retention_batch() -> u32 {
    5000
}
fn default_retention_batch_pause_ms() -> u64 {
    200
}
fn default_retention_max_batches_per_run() -> u32 {
    200
}
fn default_collect_completed_days() -> u32 {
    7
}
fn default_collect_failed_days() -> u32 {
    30
}
fn default_collect_cancelled_days() -> u32 {
    7
}

impl Default for RetentionJobsConfig {
    fn default() -> Self {
        Self {
            enabled: default_retention_jobs_enabled(),
            interval_secs: default_retention_interval_secs(),
            batch: default_retention_batch(),
            batch_pause_ms: default_retention_batch_pause_ms(),
            max_batches_per_run: default_retention_max_batches_per_run(),
            collect_completed_days: default_collect_completed_days(),
            collect_failed_days: default_collect_failed_days(),
            collect_cancelled_days: default_collect_cancelled_days(),
        }
    }
}

impl RetentionJobsConfig {
    /// 檢查批次／間隔是否自洽。失敗訊息會說明怎麼改。
    pub fn validate(&self) -> Result<(), String> {
        if self.interval_secs < 60 {
            return Err(format!(
                "[retention.jobs].interval_secs 必須 ≥ 60（目前是 {}）。\
                 請調高間隔；背景任務不該每分鐘對 jobs 表做 DELETE",
                self.interval_secs
            ));
        }
        if self.batch < 1 {
            return Err(format!(
                "[retention.jobs].batch 必須 ≥ 1（目前是 {}）。\
                 單次 DELETE 至少一列；要關掉請設 enabled = false",
                self.batch
            ));
        }
        if self.max_batches_per_run < 1 {
            return Err(format!(
                "[retention.jobs].max_batches_per_run 必須 ≥ 1（目前是 {}）。\
                 這是單次執行的批次上限，避免一次跑太久",
                self.max_batches_per_run
            ));
        }
        Ok(())
    }
}

/// 設定載入失敗。訊息會指出缺哪個檔／哪個鍵，以及建議怎麼修。
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("讀取設定失敗：{0}。請確認 config/default.toml 存在，或用 OSINT_CONFIG_FILE 指定檔案")]
    Load(#[from] config::ConfigError),
    #[error(
        "工作區根目錄找不到 config/default.toml（從 {cwd} 往上找也沒有）。請在 repo 根目錄執行，或設定 OSINT_CONFIG_FILE"
    )]
    DefaultConfigMissing { cwd: String },
    #[error("{0}")]
    InvalidCollector(String),
    #[error("{0}")]
    InvalidRetention(String),
    #[error("{0}")]
    InvalidAiGateway(String),
    #[error("{0}")]
    InvalidEventOutbox(String),
    #[error("{0}")]
    InvalidChunkSearch(String),
    /// 事件 consumer 的原地重試退避設定不合法（KNOWN_GAPS §32）。
    #[error("{0}")]
    InvalidRetryBackoff(String),
}

impl AppConfig {
    /// 依預設搜尋路徑載入。
    pub fn load() -> Result<Self, ConfigError> {
        let extra = std::env::var_os("OSINT_CONFIG_FILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        Self::load_from(None, extra.as_deref())
    }

    /// 測試或明確指定路徑時使用。
    pub fn load_from(
        default_file: Option<&Path>,
        extra_file: Option<&Path>,
    ) -> Result<Self, ConfigError> {
        let mut builder = config::Config::builder();

        let default_path = match default_file {
            Some(path) => path.to_path_buf(),
            None => find_default_config()?,
        };
        builder = builder.add_source(config::File::from(default_path).required(true));

        if let Some(path) = extra_file.filter(|p| !p.as_os_str().is_empty()) {
            builder = builder.add_source(config::File::from(path.to_path_buf()).required(true));
        }

        builder = builder.add_source(
            config::Environment::with_prefix("OSINT")
                .separator("__")
                .try_parsing(true),
        );

        let cfg = builder.build()?;
        let parsed: AppConfig = cfg.try_deserialize()?;
        parsed
            .collector
            .validate()
            .map_err(ConfigError::InvalidCollector)?;
        parsed
            .retention
            .jobs
            .validate()
            .map_err(ConfigError::InvalidRetention)?;
        parsed
            .ai_gateway
            .pressure
            .validate()
            .map_err(ConfigError::InvalidAiGateway)?;
        parsed
            .event_outbox
            .validate()
            .map_err(ConfigError::InvalidEventOutbox)?;
        parsed
            .search_chunks
            .validate()
            .map_err(ConfigError::InvalidChunkSearch)?;
        parsed
            .indexer
            .validate()
            .and_then(|()| parsed.graph_worker.validate())
            .and_then(|()| parsed.embedding_worker.validate())
            .and_then(|()| parsed.chunk_embedder.validate())
            .map_err(ConfigError::InvalidRetryBackoff)?;
        Ok(parsed)
    }
}

fn find_default_config() -> Result<PathBuf, ConfigError> {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut dir = cwd.clone();
    loop {
        let candidate = dir.join("config/default.toml");
        if candidate.is_file() {
            return Ok(candidate);
        }
        if !dir.pop() {
            return Err(ConfigError::DefaultConfigMissing {
                cwd: cwd.display().to_string(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::Mutex;

    /// `config` crate 會讀行程環境變數；測試必須序列化，否則會互相覆蓋。
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn workspace_default() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/default.toml")
    }

    fn clear_osint_overrides() {
        unsafe {
            std::env::remove_var("OSINT__APP__ENVIRONMENT");
            std::env::remove_var("OSINT__STORAGE__CANONICAL__POOL_MAX");
            // GraphStorage 欄位都有 CI/docker-compose 會設的 OSINT__ 覆寫。
            // 2026-09-13 CI run 34724946970 實測：clear 清單漏了 HTTP_URL，
            // ci.yml 的 job env 設 OSINT__STORAGE__GRAPH__HTTP_URL=http://localhost:7474，
            // 滲進 load_default_toml，斷言 "127.0.0.1" 對不上而 panic。
            // 之後每加一個 GraphStorage 欄位都要在這裡同步 remove_var，不要重演。
            std::env::remove_var("OSINT__STORAGE__GRAPH__HTTP_URL");
            std::env::remove_var("OSINT__STORAGE__GRAPH__BOLT_URI");
            std::env::remove_var("OSINT__STORAGE__GRAPH__USERNAME");
            std::env::remove_var("OSINT__STORAGE__GRAPH__PASSWORD_SECRET_REF");
            std::env::remove_var("OSINT__STORAGE__GRAPH__POOL_MAX");
            // 2026-11-16 同一類漏清：semantic_enabled 的覆寫測試設了這個，沒清會滲進
            // load_default_toml（並行測試）而斷言失敗，再把 ENV_LOCK 毒化拖垮另外 11 個測試。
            std::env::remove_var("OSINT__DEDUPLICATOR__SEMANTIC_ENABLED");
            // retry_backoff_zero_via_env_fails_load 設的；漏清會讓其他載入測試全部失敗。
            std::env::remove_var("OSINT__GRAPH_WORKER__BACKOFF_INITIAL_MS");
        }
    }

    #[test]
    fn load_default_toml() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        assert_eq!(cfg.app.environment, "dev");
        assert_eq!(cfg.storage.canonical.adapter, "postgres");
        assert_eq!(
            cfg.storage.canonical.dsn_secret_ref.as_str(),
            "env:DATABASE_URL"
        );
        assert_eq!(cfg.storage.canonical.pool_max, 10);
        assert_eq!(cfg.storage.object.bucket, "raw-evidence");
        assert_eq!(cfg.broker.brokers, "127.0.0.1:9092");
        assert_eq!(cfg.http.bind, "127.0.0.1:18080");
        assert_eq!(cfg.auth.jwt_secret_ref.as_str(), "env:JWT_SECRET");
        assert_eq!(cfg.auth.jwt_issuer, "osint-core");
        assert_eq!(cfg.collector.bind, "127.0.0.1:18081");
        assert_eq!(cfg.collector.global_inflight, 4);
        assert_eq!(cfg.collector.per_domain_inflight, 1);
        assert_eq!(cfg.collector.backoff_base_secs, 300);
        assert_eq!(cfg.collector.backoff_max_secs, 43_200);
        assert_eq!(cfg.collector.max_retry_per_tick, 8);
        assert_eq!(cfg.collector.shutdown_drain_secs, 20);
        assert!(cfg.collector.backpressure.enabled);
        assert_eq!(cfg.collector.backpressure.throttle_lag, 5_000);
        assert_eq!(cfg.collector.backpressure.pause_lag, 50_000);
        assert_eq!(cfg.collector.backpressure.lag_check_interval_secs, 30);
        assert_eq!(cfg.collector.backpressure.probe_timeout_ms, 3_000);
        assert_eq!(cfg.normalizer.bind, "127.0.0.1:18082");
        assert_eq!(cfg.normalizer.consumer_group, "osint-normalizer");
        assert_eq!(cfg.deduplicator.bind, "127.0.0.1:18083");
        assert_eq!(cfg.deduplicator.consumer_group, "osint-deduplicator");
        assert_eq!(cfg.deduplicator.candidate_limit, 20);
        assert_eq!(cfg.deduplicator.simhash_scan_limit, 500);
        assert_eq!(cfg.deduplicator.simhash_max_distance, 3);
        assert_eq!(cfg.entity_worker.bind, "127.0.0.1:18084");
        assert_eq!(cfg.entity_worker.consumer_group, "osint-entity-worker");
        assert_eq!(cfg.entity_worker.max_extractions, 500);
        assert_eq!(cfg.entity_worker.max_scan_bytes, 262_144);
        assert_eq!(cfg.indexer.bind, "127.0.0.1:18085");
        assert_eq!(cfg.indexer.consumer_group, "osint-indexer");
        assert_eq!(cfg.indexer.index, "osint-documents");
        assert_eq!(cfg.indexer.batch_size, 200);
        assert_eq!(cfg.indexer.batch_timeout_ms, 1_000);
        assert_eq!(cfg.indexer.max_field_bytes, 262_144);
        assert_eq!(cfg.indexer.bulk_max_retries, 3);
        assert_eq!(cfg.indexer.lag_threshold, 5_000);
        assert_eq!(cfg.indexer.backpressure_sleep_ms, 200);
        assert_eq!(cfg.storage.graph.adapter, "neo4j");
        assert_eq!(cfg.storage.graph.http_url, "http://127.0.0.1:7474");
        assert_eq!(cfg.storage.graph.bolt_uri, "bolt://127.0.0.1:7687");
        assert_eq!(cfg.storage.graph.username, "neo4j");
        assert_eq!(
            cfg.storage.graph.password_secret_ref.as_str(),
            "env:NEO4J_PASSWORD"
        );
        assert_eq!(cfg.storage.graph.pool_max, 5);
        assert_eq!(cfg.graph_worker.bind, "127.0.0.1:18086");
        assert_eq!(cfg.graph_worker.consumer_group, "osint-graph-worker");
        assert_eq!(cfg.graph_worker.projection, "osint-graph");
        assert_eq!(cfg.graph_worker.page_size, 100);
        assert_eq!(cfg.embedding_worker.bind, "127.0.0.1:18087");
        assert_eq!(
            cfg.embedding_worker.consumer_group,
            "osint-embedding-worker"
        );
        assert_eq!(cfg.embedding_worker.entities_index, "osint-entities");
        assert_eq!(cfg.embedding_worker.page_size, 100);
        assert_eq!(cfg.stix_worker.bind, "127.0.0.1:18088");
        assert_eq!(cfg.chunk_worker.bind, "127.0.0.1:18090");
        assert_eq!(cfg.chunk_embedder.bind, "127.0.0.1:18092");
        assert_eq!(cfg.cooccurrence_worker.bind, "127.0.0.1:18093");
        assert_eq!(
            cfg.cooccurrence_worker.consumer_group,
            "osint-cooccurrence-worker"
        );
        assert_eq!(cfg.cooccurrence_worker.max_entities_per_chunk, 50);
        assert_eq!(cfg.cooccurrence_worker.rebuild_page_size, 200);
        // default.toml 與程式預設必須一致（只讀 default.toml 的部署與沒有 [cooccurrence_worker] 的部署行為相同）。
        assert_eq!(
            cfg.cooccurrence_worker,
            CooccurrenceWorkerSection::default()
        );
        assert_eq!(cfg.chunk_embedder.index, "osint-chunks");
        assert_eq!(cfg.chunk_embedder.batch_size, 8);
        assert_eq!(cfg.chunk_worker.consumer_group, "osint-chunk-worker");
        assert_eq!(cfg.chunk_worker.target_tokens, 300);
        assert_eq!(cfg.chunk_worker.overlap_tokens, 100);
        assert_eq!(cfg.stix_worker.consumer_group, "osint-stix-worker");
        assert_eq!(cfg.stix_worker.max_objects_per_tx, 10_000);
        assert_eq!(cfg.import.max_upload_bytes, 10 * 1024 * 1024);
        assert_eq!(cfg.import.max_records, 10_000);
        assert_eq!(cfg.import.max_record_bytes, 262_144);
        assert_eq!(cfg.import.max_field_bytes, 65_536);
        assert_eq!(cfg.import.max_depth, 32);
        assert_eq!(cfg.import.max_columns, 512);
        assert_eq!(cfg.embedding.batch_size, 32);
        assert_eq!(cfg.embedding.concurrent_inferences, 4);
        assert_eq!(cfg.embedding.similarity_threshold, 0.90);
        assert_eq!(cfg.embedding.dedup_cache_ttl_secs, 900);
        // Stage 5 預設關閉（KNOWN_GAPS §22）：default.toml 與程式預設兩邊都要是 false。
        assert!(!cfg.deduplicator.semantic_enabled);
        assert_eq!(cfg.search_hybrid.bm25_weight, 1.0);
        assert_eq!(cfg.search_hybrid.vector_weight, 1.0);
        assert_eq!(cfg.search_hybrid.entity_match_weight, 0.0);
        assert_eq!(cfg.search_hybrid.recency_weight, 0.0);
        assert_eq!(cfg.search_hybrid.source_score_weight, 0.0);
        assert_eq!(cfg.search_hybrid.confidence_weight, 0.0);
        assert_eq!(cfg.search_chunks, ChunkSearchSection::default());
        assert_eq!(
            cfg.search_chunks.index, cfg.chunk_embedder.index,
            "段落檢索與 chunk-embedder 必須是同一個 index"
        );
        assert!(!cfg.auto_approval.enabled);
        assert_eq!(cfg.auto_approval.auto_confirm_score, 0.95);
        assert_eq!(cfg.auto_approval.llm_review_score, 0.70);
        assert_eq!(cfg.auto_approval.max_auto_merges_per_resolve, 3);
        assert_eq!(cfg.auto_approval.survivor_strategy, "source");
        // ADR-018 Q7：default.toml 與程式預設一致，且不含三種多段方法。
        assert_eq!(
            cfg.auto_approval.eligible_methods,
            default_eligible_methods()
        );
        for m in ["reference_list", "external_decision", "local_llm_review"] {
            assert!(
                !cfg.auto_approval.eligible_methods.iter().any(|e| e == m),
                "{m} 預設不該在白名單"
            );
        }
        // ADR-018 M-c：default.toml 的 [resolver.reference_list] 與程式預設一致。
        assert_eq!(
            cfg.resolver.reference_list,
            ResolverReferenceListSection::default()
        );
        assert!(cfg.resolver.reference_list.enabled);
        assert_eq!(
            cfg.resolver.reference_list.entity_types,
            ["organization", "threat_actor", "person"]
        );
        assert_eq!(cfg.resolver.reference_list.max_keys_per_entity, 8);
        assert_eq!(cfg.resolver.reference_list.max_entries_per_key, 10);
        assert_eq!(cfg.resolver.reference_list.max_entries_total, 16);
        assert_eq!(cfg.resolver.reference_list.max_name_lookups, 64);
        assert_eq!(cfg.resolver.reference_list.max_candidates, 32);
        assert!(!cfg.auto_approval.llm.enabled);
        assert_eq!(
            cfg.auto_approval.llm.base_url,
            "http://ai-inference:8000/v1"
        );
        assert_eq!(cfg.auto_approval.llm.model, "qwen-primary");
        assert_eq!(cfg.auto_approval.llm.model_version, "unknown");
        assert_eq!(cfg.auto_approval.llm.timeout_secs, 30);
        assert_eq!(cfg.auto_approval.llm.max_retries, 0);
        assert_eq!(cfg.auto_approval.llm.max_concurrent, 24);
        assert_eq!(cfg.auto_approval.llm.max_tokens, 512);
        assert_eq!(cfg.auto_approval.llm.temperature, 0.0);
        assert!(!cfg.auto_approval.llm.enable_reasoning);
        assert!(cfg.auto_approval.thresholds_are_sane());
        assert!(cfg.ai_gateway.pressure.enabled);
        assert_eq!(cfg.ai_gateway.pressure.window_secs, 30);
        assert_eq!(cfg.ai_gateway.pressure.min_samples, 5);
        assert_eq!(cfg.ai_gateway.pressure.cooldown_secs, 15);
        assert_eq!(cfg.ai_gateway.pressure.elevated_p95_ms, 5_000);
        assert_eq!(cfg.ai_gateway.pressure.high_p95_ms, 15_000);
        assert_eq!(cfg.ai_gateway.pressure.critical_p95_ms, 30_000);
        assert_eq!(cfg.ai_gateway.pressure.elevated_429_ratio, 0.10);
        assert_eq!(cfg.ai_gateway.pressure.high_429_ratio, 0.25);
        assert_eq!(cfg.ai_gateway.pressure.critical_429_ratio, 0.50);
        assert_eq!(cfg.ai_gateway.pressure.elevated_queue, 2);
        assert_eq!(cfg.ai_gateway.pressure.high_queue, 8);
        assert_eq!(cfg.ai_gateway.pressure.critical_queue, 16);
        cfg.ai_gateway
            .pressure
            .validate()
            .expect("default.toml 的 pressure 門檻必須自洽");
        assert_eq!(cfg.stix.max_bundle_bytes, 50 * 1024 * 1024);
        assert_eq!(cfg.stix.max_objects, 10_000);
        assert!(cfg.retention.jobs.enabled);
        assert_eq!(cfg.retention.jobs.interval_secs, 3600);
        assert_eq!(cfg.retention.jobs.batch, 5000);
        assert_eq!(cfg.retention.jobs.batch_pause_ms, 200);
        assert_eq!(cfg.retention.jobs.max_batches_per_run, 200);
        assert_eq!(cfg.retention.jobs.collect_completed_days, 7);
        assert_eq!(cfg.retention.jobs.collect_failed_days, 30);
        assert_eq!(cfg.retention.jobs.collect_cancelled_days, 7);
        assert!(cfg.event_outbox.enabled);
        assert_eq!(cfg.event_outbox.poll_interval_ms, 500);
        assert_eq!(cfg.event_outbox.batch_size, 50);
        assert_eq!(cfg.event_outbox.backoff_base_ms, 1_000);
        assert_eq!(cfg.event_outbox.backoff_max_ms, 60_000);
        assert_eq!(cfg.event_outbox.lease_ms, 30_000);
        assert_eq!(cfg.event_outbox.published_retention_hours, 24);
        cfg.event_outbox
            .validate()
            .expect("default.toml 的 event_outbox 必須自洽");
    }

    #[test]
    fn environment_overrides_nested_value() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        unsafe {
            std::env::set_var("OSINT__APP__ENVIRONMENT", "test-override");
            std::env::set_var("OSINT__STORAGE__CANONICAL__POOL_MAX", "3");
        }
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        assert_eq!(cfg.app.environment, "test-override");
        assert_eq!(cfg.storage.canonical.pool_max, 3);
        clear_osint_overrides();
    }

    #[test]
    fn deduplicator_semantic_enabled_missing_defaults_false_and_env_can_enable() {
        // 舊設定檔沒有 semantic_enabled → 關閉（不可因為缺欄位就整份 [deduplicator] 解析失敗）。
        let section: DeduplicatorSection = serde_json::from_str(
            r#"{"bind":"127.0.0.1:18083","consumer_group":"g","candidate_limit":20,"simhash_scan_limit":500,"simhash_max_distance":3}"#,
        )
        .unwrap();
        assert!(!section.semantic_enabled);

        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        unsafe {
            std::env::set_var("OSINT__DEDUPLICATOR__SEMANTIC_ENABLED", "true");
        }
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        assert!(cfg.deduplicator.semantic_enabled);
        clear_osint_overrides();
    }

    #[test]
    fn collector_backoff_fields_missing_use_serde_defaults() {
        // 舊設定檔只有 bind／tick／inflight 時仍能載入，不可讓整份 [collector] 解析失敗。
        let section: CollectorSection = serde_json::from_str(
            r#"{"bind":"127.0.0.1:18081","tick_secs":5,"global_inflight":4,"per_domain_inflight":1}"#,
        )
        .unwrap();
        assert_eq!(section.backoff_base_secs, 300);
        assert_eq!(section.backoff_max_secs, 43_200);
        assert_eq!(section.max_retry_per_tick, 8);
        assert_eq!(section.shutdown_drain_secs, 20);
        assert!(section.backpressure.enabled);
        assert_eq!(section.backpressure.throttle_lag, 5_000);
        assert_eq!(section.backpressure.pause_lag, 50_000);
        assert_eq!(section.backpressure.lag_check_interval_secs, 30);
        assert_eq!(section.backpressure.probe_timeout_ms, 3_000);
        assert!(section.validate().is_ok());
    }

    #[test]
    fn collector_validate_rejects_max_below_base() {
        let section = CollectorSection {
            backoff_base_secs: 300,
            backoff_max_secs: 10,
            ..Default::default()
        };
        let err = section.validate().expect_err("max < base 應失敗");
        assert!(
            err.contains("backoff_max_secs"),
            "訊息要指出是哪個鍵：{err}"
        );
        assert!(
            err.contains("調高") || err.contains("調低"),
            "訊息要告訴下一步怎麼改：{err}"
        );
    }

    #[test]
    fn collector_validate_rejects_zero_max_retry() {
        let section = CollectorSection {
            max_retry_per_tick: 0,
            ..Default::default()
        };
        let err = section
            .validate()
            .expect_err("max_retry_per_tick = 0 應失敗");
        assert!(err.contains("max_retry_per_tick"), "{err}");
        assert!(err.contains("≥ 1") || err.contains(">= 1"), "{err}");
    }

    #[test]
    fn collector_validate_rejects_zero_shutdown_drain() {
        let section = CollectorSection {
            shutdown_drain_secs: 0,
            ..Default::default()
        };
        let err = section
            .validate()
            .expect_err("shutdown_drain_secs = 0 應失敗");
        assert!(err.contains("shutdown_drain_secs"), "{err}");
        assert!(err.contains("≥ 1") || err.contains(">= 1"), "{err}");
        assert!(
            err.contains("stop_grace_period"),
            "訊息要提到 compose grace 必須比 drain 長：{err}"
        );
    }

    #[test]
    fn collector_backpressure_validate_rejects_throttle_not_below_pause() {
        let section = CollectorSection {
            backpressure: CollectorBackpressureConfig {
                throttle_lag: 50_000,
                pause_lag: 5_000,
                ..Default::default()
            },
            ..Default::default()
        };
        let err = section
            .validate()
            .expect_err("throttle_lag >= pause_lag 應失敗");
        assert!(err.contains("throttle_lag"), "{err}");
        assert!(err.contains("pause_lag"), "{err}");
        assert!(
            err.contains("調低") || err.contains("調高"),
            "訊息要告訴下一步怎麼改：{err}"
        );
    }

    #[test]
    fn collector_backpressure_validate_rejects_zero_interval() {
        let section = CollectorSection {
            backpressure: CollectorBackpressureConfig {
                lag_check_interval_secs: 0,
                ..Default::default()
            },
            ..Default::default()
        };
        let err = section
            .validate()
            .expect_err("lag_check_interval_secs = 0 應失敗");
        assert!(err.contains("lag_check_interval_secs"), "{err}");
        assert!(err.contains("> 0"), "{err}");
    }

    #[test]
    fn collector_backpressure_validate_rejects_zero_probe_timeout() {
        let section = CollectorSection {
            backpressure: CollectorBackpressureConfig {
                probe_timeout_ms: 0,
                ..Default::default()
            },
            ..Default::default()
        };
        let err = section.validate().expect_err("probe_timeout_ms = 0 應失敗");
        assert!(err.contains("probe_timeout_ms"), "{err}");
        assert!(err.contains("fail-open") || err.contains("> 0"), "{err}");
    }

    #[test]
    fn load_from_rejects_invalid_collector_backpressure() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let path = std::env::temp_dir().join("osint-core-config-bad-collector-bp.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(
            f,
            "[collector.backpressure]\nthrottle_lag = 90000\npause_lag = 1000"
        )
        .unwrap();
        drop(f);
        let err = AppConfig::load_from(Some(&workspace_default()), Some(&path)).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("throttle_lag") && msg.contains("pause_lag"),
            "載入失敗要指出哪個鍵：{msg}"
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn load_from_rejects_invalid_collector() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let path = std::env::temp_dir().join("osint-core-config-bad-collector.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(
            f,
            "[collector]\nbackoff_base_secs = 300\nbackoff_max_secs = 1"
        )
        .unwrap();
        drop(f);
        let err = AppConfig::load_from(Some(&workspace_default()), Some(&path)).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("backoff_max_secs"),
            "載入失敗要指出哪個鍵：{msg}"
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn retention_jobs_validate_rejects_short_interval() {
        let cfg = RetentionJobsConfig {
            interval_secs: 59,
            ..Default::default()
        };
        let err = cfg.validate().expect_err("interval < 60 應失敗");
        assert!(err.contains("interval_secs"), "{err}");
        assert!(err.contains("≥ 60") || err.contains(">= 60"), "{err}");
    }

    #[test]
    fn retention_jobs_validate_rejects_zero_batch() {
        let cfg = RetentionJobsConfig {
            batch: 0,
            ..Default::default()
        };
        let err = cfg.validate().expect_err("batch = 0 應失敗");
        assert!(err.contains("batch"), "{err}");
        assert!(err.contains("≥ 1") || err.contains(">= 1"), "{err}");
    }

    #[test]
    fn retention_jobs_validate_rejects_zero_max_batches() {
        let cfg = RetentionJobsConfig {
            max_batches_per_run: 0,
            ..Default::default()
        };
        let err = cfg.validate().expect_err("max_batches_per_run = 0 應失敗");
        assert!(err.contains("max_batches_per_run"), "{err}");
    }

    #[test]
    fn load_from_rejects_invalid_retention() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let path = std::env::temp_dir().join("osint-core-config-bad-retention.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "[retention.jobs]\ninterval_secs = 1").unwrap();
        drop(f);
        let err = AppConfig::load_from(Some(&workspace_default()), Some(&path)).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("interval_secs"), "載入失敗要指出哪個鍵：{msg}");
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn missing_retention_section_uses_defaults() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let parsed: AppConfig = {
            let mut value = serde_json::to_value(&cfg).unwrap();
            value.as_object_mut().unwrap().remove("retention");
            serde_json::from_value(value).unwrap()
        };
        assert_eq!(parsed.retention, RetentionSection::default());
        assert!(parsed.retention.jobs.enabled);
        assert_eq!(parsed.retention.jobs.collect_failed_days, 30);
    }

    #[test]
    fn event_outbox_validate_rejects_short_poll() {
        let cfg = EventOutboxSection {
            poll_interval_ms: 99,
            ..Default::default()
        };
        let err = cfg.validate().expect_err("poll_interval_ms < 100 應失敗");
        assert!(err.contains("poll_interval_ms"), "{err}");
    }

    #[test]
    fn event_outbox_validate_rejects_zero_batch() {
        let cfg = EventOutboxSection {
            batch_size: 0,
            ..Default::default()
        };
        let err = cfg.validate().expect_err("batch_size = 0 應失敗");
        assert!(err.contains("batch_size"), "{err}");
    }

    #[test]
    fn event_outbox_validate_rejects_backoff_inverted() {
        let cfg = EventOutboxSection {
            backoff_base_ms: 10_000,
            backoff_max_ms: 1_000,
            ..Default::default()
        };
        let err = cfg.validate().expect_err("backoff_max < base 應失敗");
        assert!(err.contains("backoff_max_ms"), "{err}");
    }

    #[test]
    fn load_from_rejects_invalid_event_outbox() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let path = std::env::temp_dir().join("osint-core-config-bad-outbox.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "[event_outbox]\npoll_interval_ms = 1").unwrap();
        drop(f);
        let err = AppConfig::load_from(Some(&workspace_default()), Some(&path)).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("poll_interval_ms"),
            "載入失敗要指出哪個鍵：{msg}"
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn missing_event_outbox_section_uses_defaults() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let parsed: AppConfig = {
            let mut value = serde_json::to_value(&cfg).unwrap();
            value.as_object_mut().unwrap().remove("event_outbox");
            serde_json::from_value(value).unwrap()
        };
        assert_eq!(parsed.event_outbox, EventOutboxSection::default());
        assert!(parsed.event_outbox.enabled);
        assert_eq!(parsed.event_outbox.batch_size, 50);
    }

    #[test]
    fn extra_file_overrides_default() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let dir = std::env::temp_dir();
        let path = dir.join("osint-core-config-override.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "[app]\nenvironment = \"from-file\"").unwrap();
        drop(f);
        let cfg = AppConfig::load_from(Some(&workspace_default()), Some(&path)).unwrap();
        assert_eq!(cfg.app.environment, "from-file");
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn empty_extra_file_is_ignored() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), Some(Path::new(""))).unwrap();
        assert_eq!(cfg.app.environment, "dev");
    }

    #[test]
    fn graph_worker_section_default_values() {
        let section = GraphWorkerSection::default();
        assert_eq!(section.bind, "127.0.0.1:18086");
        assert_eq!(section.consumer_group, "osint-graph-worker");
        assert_eq!(section.projection, "osint-graph");
        assert_eq!(section.page_size, 100);
    }

    #[test]
    fn embedding_worker_section_default_values() {
        let section = EmbeddingWorkerSection::default();
        assert_eq!(section.bind, "127.0.0.1:18087");
        assert_eq!(section.consumer_group, "osint-embedding-worker");
        assert_eq!(section.entities_index, "osint-entities");
        assert_eq!(section.page_size, 100);
    }

    #[test]
    fn stix_worker_section_default_values() {
        let section = StixWorkerSection::default();
        assert_eq!(section.bind, "127.0.0.1:18088");
        assert_eq!(section.consumer_group, "osint-stix-worker");
        assert_eq!(section.max_objects_per_tx, 10_000);
    }

    #[test]
    fn missing_stix_worker_section_does_not_fail_load() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let parsed: AppConfig = {
            let mut value = serde_json::to_value(&cfg).unwrap();
            value.as_object_mut().unwrap().remove("stix_worker");
            serde_json::from_value(value).unwrap()
        };
        assert_eq!(parsed.stix_worker, StixWorkerSection::default());
    }

    #[test]
    fn graph_storage_missing_bolt_fields_use_serde_defaults() {
        // Phase 0b 設定檔只有 adapter + http_url；新欄位必須靠 serde default
        // 補上，不能讓整份設定解析失敗。
        let graph: GraphStorage =
            serde_json::from_str(r#"{"adapter":"neo4j","http_url":"http://127.0.0.1:7474"}"#)
                .unwrap();
        assert_eq!(graph.bolt_uri, "bolt://127.0.0.1:7687");
        assert_eq!(graph.username, "neo4j");
        assert_eq!(graph.password_secret_ref.as_str(), "env:NEO4J_PASSWORD");
        assert_eq!(graph.pool_max, 5);
        assert_eq!(graph, GraphStorage::default());
    }

    #[test]
    fn graph_storage_deserializes_explicit_bolt_fields() {
        let graph: GraphStorage = serde_json::from_str(
            r#"{
                "adapter": "neo4j",
                "http_url": "http://neo4j:7474",
                "bolt_uri": "bolt://neo4j:7687",
                "username": "neo4j",
                "password_secret_ref": "env:NEO4J_PASSWORD"
            }"#,
        )
        .unwrap();
        assert_eq!(graph.http_url, "http://neo4j:7474");
        assert_eq!(graph.bolt_uri, "bolt://neo4j:7687");
        assert_eq!(graph.username, "neo4j");
        assert_eq!(graph.password_secret_ref.as_str(), "env:NEO4J_PASSWORD");
    }

    #[test]
    fn missing_graph_worker_section_does_not_fail_load() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        // 既有設定檔沒有 [graph_worker] 時，#[serde(default)] 必須讓載入成功。
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let parsed: AppConfig = {
            // 用 JSON 模擬「整段 graph_worker 缺席」：先載入完整設定再拿掉該鍵。
            let mut value = serde_json::to_value(&cfg).unwrap();
            value.as_object_mut().unwrap().remove("graph_worker");
            serde_json::from_value(value).unwrap()
        };
        assert_eq!(parsed.graph_worker, GraphWorkerSection::default());
        // discovery_worker 同樣依賴 #[serde(default)]：既有設定檔沒有
        // [discovery_worker] 時載入仍要成功。
        assert_eq!(parsed.discovery_worker, DiscoveryWorkerSection::default());
    }

    #[test]
    fn missing_embedding_and_hybrid_sections_do_not_fail_load() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let parsed: AppConfig = {
            let mut value = serde_json::to_value(&cfg).unwrap();
            let obj = value.as_object_mut().unwrap();
            obj.remove("embedding");
            obj.remove("search_hybrid");
            obj.remove("embedding_worker");
            serde_json::from_value(value).unwrap()
        };
        assert_eq!(parsed.embedding, EmbeddingSection::default());
        assert_eq!(parsed.search_hybrid, HybridSearchSection::default());
        assert_eq!(parsed.embedding_worker, EmbeddingWorkerSection::default());
    }

    #[test]
    fn missing_dedup_cache_ttl_secs_uses_serde_default() {
        // 舊設定檔沒有這個鍵時仍能載入，不可讓整份 [embedding] 解析失敗。
        let section: EmbeddingSection = serde_json::from_str(
            r#"{"batch_size":32,"concurrent_inferences":4,"similarity_threshold":0.9}"#,
        )
        .unwrap();
        assert_eq!(section.dedup_cache_ttl_secs, 900);
        assert_eq!(
            section.dedup_cache_ttl(),
            std::time::Duration::from_secs(900)
        );
    }

    #[test]
    fn missing_or_partial_resolver_section_uses_defaults() {
        // 舊設定檔沒有 [resolver] 時必須照樣載入，而且拿到程式預設。
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let mut value = serde_json::to_value(&cfg).unwrap();
        assert!(
            value.as_object_mut().unwrap().remove("resolver").is_some(),
            "序列化結果應該有 resolver 這一段，否則下面等於沒測"
        );
        let parsed: AppConfig = serde_json::from_value(value).unwrap();
        assert_eq!(parsed.resolver, ResolverSection::default());

        // 只寫 [resolver]、不寫 reference_list。
        let empty: ResolverSection = serde_json::from_str("{}").unwrap();
        assert_eq!(empty, ResolverSection::default());

        // 只寫一部分欄位：其餘用預設。
        let partial: ResolverReferenceListSection =
            serde_json::from_str(r#"{"enabled":false,"max_candidates":5}"#).unwrap();
        assert!(!partial.enabled);
        assert_eq!(partial.max_candidates, 5);
        assert_eq!(partial.max_name_lookups, 64);
        assert_eq!(
            partial.entity_types,
            ["organization", "threat_actor", "person"]
        );
    }

    #[test]
    fn missing_auto_approval_section_does_not_fail_load() {
        // 舊設定檔沒有 [auto_approval] 時，#[serde(default)] 必須讓載入成功，
        // 而且主開關維持關閉——否則升級就會意外打開自動核准。
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let parsed: AppConfig = {
            let mut value = serde_json::to_value(&cfg).unwrap();
            value.as_object_mut().unwrap().remove("auto_approval");
            serde_json::from_value(value).unwrap()
        };
        assert_eq!(parsed.auto_approval, AutoApprovalSection::default());
        assert!(!parsed.auto_approval.enabled);
    }

    #[test]
    fn partial_auto_approval_section_uses_remaining_defaults() {
        let section: AutoApprovalSection = serde_json::from_str(r#"{"enabled":true}"#).unwrap();
        assert!(section.enabled);
        assert_eq!(section.auto_confirm_score, 0.95);
        assert_eq!(section.llm_review_score, 0.70);
        assert_eq!(section.max_auto_merges_per_resolve, 3);
        assert_eq!(section.survivor_strategy, "source");
        assert_eq!(section.llm, AutoApprovalLlmSection::default());
        assert!(!section.llm.enabled);
        assert!(!section.llm.enable_reasoning);
    }

    #[test]
    fn auto_approval_thresholds_are_sane_rejects_inverted_range() {
        assert!(AutoApprovalSection::default().thresholds_are_sane());
        let inverted = AutoApprovalSection {
            auto_confirm_score: 0.50,
            llm_review_score: 0.80,
            ..Default::default()
        };
        assert!(!inverted.thresholds_are_sane());
    }

    #[test]
    fn dedup_cache_ttl_clamps_to_five_minutes_and_one_hour() {
        let too_small = EmbeddingSection {
            dedup_cache_ttl_secs: 1,
            ..Default::default()
        };
        assert_eq!(
            too_small.dedup_cache_ttl(),
            std::time::Duration::from_secs(300)
        );
        let too_large = EmbeddingSection {
            dedup_cache_ttl_secs: 99_999,
            ..Default::default()
        };
        assert_eq!(
            too_large.dedup_cache_ttl(),
            std::time::Duration::from_secs(3600)
        );
    }

    #[test]
    fn pressure_validate_rejects_unordered_p95() {
        let section = AiGatewayPressureSection {
            elevated_p95_ms: 30_000,
            high_p95_ms: 15_000,
            ..AiGatewayPressureSection::default()
        };
        let err = section.validate().expect_err("p95 順序反了應失敗");
        assert!(err.contains("p95_ms"), "{err}");
        assert!(err.contains("elevated < high < critical"), "{err}");
    }

    #[test]
    fn pressure_validate_rejects_ratio_out_of_range() {
        let section = AiGatewayPressureSection {
            critical_429_ratio: 1.5,
            ..AiGatewayPressureSection::default()
        };
        let err = section.validate().expect_err("ratio > 1 應失敗");
        assert!(err.contains("429_ratio"), "{err}");
        assert!(err.contains("0..=1"), "{err}");
    }

    #[test]
    fn missing_ai_gateway_section_uses_defaults() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        let parsed: AppConfig = {
            let mut value = serde_json::to_value(&cfg).unwrap();
            value.as_object_mut().unwrap().remove("ai_gateway");
            serde_json::from_value(value).unwrap()
        };
        assert_eq!(parsed.ai_gateway, AiGatewaySection::default());
        parsed
            .ai_gateway
            .pressure
            .validate()
            .expect("預設 pressure 必須自洽");
    }
    #[test]
    fn retry_backoff_defaults_from_toml() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        let cfg = AppConfig::load_from(Some(&workspace_default()), None).unwrap();
        for (name, initial, max) in [
            (
                "indexer",
                cfg.indexer.backoff_initial_ms,
                cfg.indexer.backoff_max_ms,
            ),
            (
                "graph_worker",
                cfg.graph_worker.backoff_initial_ms,
                cfg.graph_worker.backoff_max_ms,
            ),
            (
                "embedding_worker",
                cfg.embedding_worker.backoff_initial_ms,
                cfg.embedding_worker.backoff_max_ms,
            ),
            (
                "chunk_embedder",
                cfg.chunk_embedder.backoff_initial_ms,
                cfg.chunk_embedder.backoff_max_ms,
            ),
        ] {
            assert_eq!((initial, max), (1_000, 30_000), "[{name}]");
        }
    }

    #[test]
    fn retry_backoff_missing_keys_use_serde_defaults() {
        // 舊設定檔沒有這兩個鍵時仍能載入。
        let section: GraphWorkerSection = serde_json::from_str(
            r#"{"bind":"127.0.0.1:18086","consumer_group":"g","projection":"p","page_size":100}"#,
        )
        .unwrap();
        assert_eq!(section.backoff_initial_ms, 1_000);
        assert_eq!(section.backoff_max_ms, 30_000);
        assert!(section.validate().is_ok());
    }

    #[test]
    fn retry_backoff_rejects_zero_and_inverted() {
        let err = GraphWorkerSection {
            backoff_initial_ms: 0,
            ..Default::default()
        }
        .validate()
        .expect_err("initial = 0 應失敗");
        assert!(err.contains("[graph_worker].backoff_initial_ms"), "{err}");

        let err = EmbeddingWorkerSection {
            backoff_max_ms: 0,
            ..Default::default()
        }
        .validate()
        .expect_err("max = 0 應失敗");
        assert!(err.contains("[embedding_worker].backoff_max_ms"), "{err}");

        let err = IndexerSection {
            backoff_initial_ms: 5_000,
            backoff_max_ms: 1_000,
            ..Default::default()
        }
        .validate()
        .expect_err("max < initial 應失敗");
        assert!(err.contains("[indexer].backoff_max_ms"), "{err}");

        let err = ChunkEmbedderSection {
            backoff_initial_ms: 0,
            ..Default::default()
        }
        .validate()
        .expect_err("chunk_embedder initial = 0 應失敗");
        assert!(err.contains("[chunk_embedder].backoff_initial_ms"), "{err}");
    }

    #[test]
    fn retry_backoff_zero_via_env_fails_load() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_osint_overrides();
        // SAFETY: 測試持有 ENV_LOCK，同一時間只有這支測試改環境變數。
        unsafe { std::env::set_var("OSINT__GRAPH_WORKER__BACKOFF_INITIAL_MS", "0") };
        let result = AppConfig::load_from(Some(&workspace_default()), None);
        unsafe { std::env::remove_var("OSINT__GRAPH_WORKER__BACKOFF_INITIAL_MS") };
        match result {
            Err(ConfigError::InvalidRetryBackoff(msg)) => {
                assert!(msg.contains("graph_worker"), "{msg}");
            }
            other => panic!("預期 InvalidRetryBackoff，得到 {other:?}"),
        }
    }
}
