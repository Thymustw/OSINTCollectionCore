//! 共享狀態。JobService 可選，沒有 Postgres 時 health 仍可活。

use std::sync::Arc;

use ai_gateway::OpenAiCompatibleLlmProvider;
use connector_sdk::EvidenceSink;
use core_config::{
    CollectorSection, HybridSearchSection, ImportSection, ReferenceListsSection,
    RetentionJobsConfig, StixSection,
};
use core_events::EventProducer;
use core_jobs::JobService;
use core_observability::MetricsRegistry;
use core_security::{ApiTokenStore, AuditLog, JwtService};
use merge::MergeService;
use resolver::{AutoApprovalEvaluator, GraphContextResolver, ResolverService};
use storage_core::mock::MockEmbeddingProvider;
use storage_core::{CanonicalWriteStore, ObjectStore};
use storage_opensearch::OpenSearchStore;
use storage_postgres::PostgresCanonicalStore;

use crate::ready::ReadyProbe;

pub type SharedTokenStore = Arc<dyn ApiTokenStore>;
pub type SharedAudit = Arc<dyn AuditLog>;
pub type SharedJobService = Arc<JobService<PostgresCanonicalStore>>;
/// 理由同 [`SharedJobService`]：`MergeService<S: TransactionalStore>` 的泛型參數
/// 不能吃 `Arc<dyn RelationalStore>`（沒有 blanket impl）。直接綁生產 adapter。
pub type SharedMergeService = Arc<MergeService<PostgresCanonicalStore>>;
/// 目前用 [`MockEmbeddingProvider::unsupported`]：`semantic_similarity` 誠實回空，
/// 不是假裝已接上。ml-commons adapter 接上後才換真的。
/// `graph_context` 不在這個 service 上，見 [`SharedGraphContextResolver`]。
pub type SharedResolverService =
    Arc<ResolverService<PostgresCanonicalStore, MockEmbeddingProvider>>;
pub type SharedGraphContextResolver =
    Arc<GraphContextResolver<PostgresCanonicalStore, storage_neo4j::Neo4jStore>>;

/// ADR-012 AI 輔助自動核准。`None`（見 [`AppState::auto_approval`]）代表沒接上
/// Postgres——跟 [`SharedResolverService`] 同一個可用性：沒有 canonical store
/// 就沒有候選可評估。
///
/// LLM 是否真的會被呼叫由 `evaluator` 內部的 [`OpenAiCompatibleLlmProvider`]
/// 決定（`enabled=false` 時該 provider 已經會直接短路回 `Unsupported`），這裡
/// 不重複一份判斷。`max_auto_merges_per_resolve` 是跨多對候選才有意義的上限，
/// [`AutoApprovalEvaluator::evaluate_pair`] 本身只管一對，所以放在這個包裝
/// struct，由呼叫端（`resources/merge.rs`）在迴圈裡自己數。
#[derive(Clone)]
pub struct AutoApprovalState {
    pub evaluator: Arc<AutoApprovalEvaluator<PostgresCanonicalStore, OpenAiCompatibleLlmProvider>>,
    pub max_auto_merges_per_resolve: u32,
}

pub type SharedAutoApprovalState = Arc<AutoApprovalState>;

/// 啟動後才可能接上的後端（KNOWN_GAPS §29）。
///
/// OpenSearch 冷開機要 2～3 分鐘（2026-12-02 實測：容器起來後 2 分 19 秒 HTTP 才通、
/// ml 模型 3 分鐘才 DEPLOYED），比 osint-api 起來慢得多。舊版只在啟動時連一次，
/// 失敗就把欄位設成 `None`、永不重試，搜尋 503 了五天而 `/ops/health` 看不出來。
///
/// 現在 `main.rs` 在背景重試，連上後 [`Late::set`] 一次；handler 每次請求用
/// [`Late::get`] 讀。只能從「沒有」變成「有」，不會反過來——連上之後的斷線由
/// 各自的請求錯誤與 `/ops/health` 探活處理，不是把 slot 清掉。
///
/// 測試直接用 `None.into()`／`Some(x).into()` 建，與舊的 `Option<Arc<T>>` 寫法對應。
pub struct Late<T>(Arc<std::sync::OnceLock<Arc<T>>>);

impl<T> Late<T> {
    /// 還沒接上的空 slot。
    #[must_use]
    pub fn empty() -> Self {
        Self(Arc::new(std::sync::OnceLock::new()))
    }

    /// 目前有沒有接上。
    #[must_use]
    pub fn get(&self) -> Option<&Arc<T>> {
        self.0.get()
    }

    /// 掛上。已經有值時回 `false` 且不覆寫（只會連上一次）。
    pub fn set(&self, value: Arc<T>) -> bool {
        self.0.set(value).is_ok()
    }

    #[must_use]
    pub fn is_some(&self) -> bool {
        self.0.get().is_some()
    }
}

impl<T> Clone for Late<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Default for Late<T> {
    fn default() -> Self {
        Self::empty()
    }
}

impl<T> From<Option<Arc<T>>> for Late<T> {
    fn from(value: Option<Arc<T>>) -> Self {
        let late = Self::empty();
        if let Some(v) = value {
            late.set(v);
        }
        late
    }
}
pub type SharedSearchState = Arc<SearchState>;
pub type SharedSemanticSearchState = Arc<SemanticSearchState>;

/// 泛用的 canonical store handle。
///
/// # 為什麼是 `dyn CanonicalWriteStore` 而不是 `PostgresCanonicalStore`
///
/// Handler 需要 `RelationalStore` 的 CRUD，以及 V0.3 起的
/// `begin()` + `enqueue_outbox()`（同一條交易）。用具體型別會讓每一個
/// handler 都硬編在 PostgreSQL 上，違反 CLAUDE.md §13。
///
/// `CanonicalWriteStore` = `TransactionalStore` + `EventOutboxStore`，
/// 不是把 outbox 方法塞進 `RelationalStore`。
///
/// 代價是拿不到 `pool()`（那是 PG 專屬的）。需要 pool 的兩個地方
/// （`PostgresAuditLog`、`PostgresApiTokenStore`）在 `main.rs` 連線時就從具體型別
/// 建好再放進 `AppState`，不經過這個 handle。
///
/// ⚠️ `+ Send + Sync` 不能省。這些 capability trait 沒有把它們寫成 supertrait，
/// 所以 `Arc<dyn CanonicalWriteStore>` 預設**不是** `Send + Sync`，
/// `AppState` 會因此無法當 axum 的 state——而編譯器報的是
/// 「`FromFn<…>: Service<…>` 不滿足」這種完全指不到真因的訊息。
/// Graph API 讀取端。理由同 [`SharedStore`]：handler 綁 [`storage_core::GraphStore`]
/// 這個 capability，不要綁死在 `Neo4jStore`。
pub type SharedGraphStore = Arc<dyn storage_core::GraphStore + Send + Sync>;

/// `GET /ops/graph` 用。跟 [`SearchState`] 同一個模式——把 store 跟
/// 它對應的投影名稱包在一起，不要讓 handler 自己去猜投影叫什麼。
///
/// **不要**跟 [`SharedGraphStore`] 合併：那個是圖讀取 API 已經在用的型別，
/// 這份只服務投影 lag／rebuild 狀態。
#[derive(Clone)]
pub struct GraphProjectionState {
    pub store: Arc<dyn storage_core::ProjectionStore + Send + Sync>,
    pub projection: String,
    /// Neo4j 側計數（ADR-016 D9 M4-4）。`None` → `/ops/graph` 的 `counts` 為 null 並附原因，不 503。
    pub counts: Option<Arc<dyn storage_core::GraphProjectionCounts + Send + Sync>>,
    /// PG 側「圖上應該有多少」。`None` 同上。
    pub source: Option<Arc<dyn storage_core::GraphSourceCounts + Send + Sync>>,
}

pub type SharedGraphProjection = Arc<GraphProjectionState>;

/// `GET /api/v1/ops/chunks` 的對帳來源：PostgreSQL 段落表（canonical）對
/// OpenSearch 段落向量 index（投影）。`index` 讀 `[chunk_embedder].index`，
/// 與 osint-chunk-embedder 同一個設定鍵——不一致會去數一個空 index 而回報「全缺」。
#[derive(Clone)]
pub struct ChunkOpsState {
    pub store: Arc<dyn storage_core::ChunkStore + Send + Sync>,
    pub search: OpenSearchStore,
    pub index: String,
}

/// `GET /api/v1/ops/cooccurrence` 的對帳來源：PostgreSQL 共現表（ADR-016 D9 M3）。
///
/// 只依賴 Postgres，而 Postgres 在 `osint-api` 啟動時已重試連上，所以在 [`AppState`] 用
/// `Option`（不是 [`Late`]）：`None` 只出現在沒接 Postgres 的測試組裝。
#[derive(Clone)]
pub struct CooccurrenceOpsState {
    pub store: Arc<dyn storage_core::ChunkEntityStore + Send + Sync>,
}

pub type SharedStore = Arc<dyn CanonicalWriteStore + Send + Sync>;

/// 參考名單（ADR-018 M-b）。綁 capability，不綁 PostgreSQL（CLAUDE.md §13）。
pub type SharedReferenceLists = Arc<dyn storage_core::ReferenceListStore + Send + Sync>;

/// 物件儲存（Raw Evidence blob）handle。理由同 [`SharedStore`]：
/// handler 只需要 `ObjectStore` 的四個方法，不需要知道後面是哪一套 S3 相容後端。
pub type SharedObjects = Arc<dyn ObjectStore + Send + Sync>;

/// `POST /api/v1/search` 要用到的下游。沒接上時只有這條路由回 503。
///
/// `index` 必須與 `osint-indexer` 用的是同一個名字（兩邊都讀 `[indexer].index`）。
/// 不一致的話搜尋會查一個空的（或別人的）index，而且完全不會報錯——
/// 使用者看到的是「都沒有資料」。
#[derive(Clone)]
pub struct SearchState {
    pub store: OpenSearchStore,
    pub index: String,
    /// `[indexer].query_lexical_variants`：關鍵字查詢的兩岸用詞展開。`POST /search` 與
    /// hybrid 的 BM25 半邊都用它（與 `osint-cli search` 同一個設定鍵）。
    pub lexical_variants: bool,
}

/// `POST /api/v1/search/semantic` 與 `GET /objects/{id}/similar` 要用到的下游。
/// 沒接上時這兩條與 `POST /search/hybrid` 回 503。
///
/// 跟 [`SearchState`] 刻意分開：這條路由多需要一個 `EmbeddingProvider`
/// （ml-commons），ml-commons 掛掉不該連帶讓 `POST /api/v1/search`
/// （純全文，不需要 embedding）也跟著回 503。
///
/// `index` 與 [`SearchState::index`] 讀同一個 `[indexer].index`（Document index），
/// **不是** `[embedding_worker].entities_index`。這條路由只查 `osint-documents`。
#[derive(Clone)]
pub struct SemanticSearchState {
    pub store: OpenSearchStore,
    pub embeddings: storage_opensearch::MlCommonsEmbeddingProvider,
    pub index: String,
}

/// 匯入路徑要用到的下游。沒接上時 `POST /api/v1/import` 回 503，其他路由不受影響。
///
/// `sink` 直接用 `connector-sdk` 的 `EvidenceSink`：push 與 pull 兩條路徑寫 RawEvidence
/// 的方式必須是同一套（同樣的 sha256、同樣的 storage_path、同樣的失敗回滾），
/// 不能各寫各的。
#[derive(Clone)]
pub struct ImportState {
    /// 與 [`AppState::store`] 是同一個 `Arc`（`main.rs` 只建一次）。
    /// 這裡只用到 `RelationalStore` 上的 `get_source`／`get_connector`／`put_connector`。
    pub store: SharedStore,
    pub sink: Arc<dyn EvidenceSink>,
    pub producer: Option<Arc<EventProducer>>,
}

/// 認證相關。
#[derive(Clone)]
pub struct AuthState {
    pub jwt: Arc<JwtService>,
    pub tokens: SharedTokenStore,
}

/// 整個 API 的狀態。
///
/// `store` 與 `objects` 是**通用** handle：Phase 6b 之後每個資源 handler 都從這裡拿，
/// 不要再各自持有一份連線。`import`／`jobs`／`search`／`semantic_search` 是有額外組裝需求的子狀態
/// （分別要 EvidenceSink、JobService、index 名稱、ml-commons EmbeddingProvider），才維持獨立欄位。
#[derive(Clone)]
pub struct AppState {
    pub metrics: MetricsRegistry,
    pub auth: AuthState,
    pub audit: SharedAudit,
    /// canonical store。`None` 代表沒接上 Postgres，資源類 handler 應回 503。
    pub store: Option<SharedStore>,
    /// 物件儲存。`None` 代表沒接上 S3 相容後端。
    pub objects: Option<SharedObjects>,
    pub jobs: Option<SharedJobService>,
    /// Entity merge。`None` 代表沒接上 Postgres，對應 handler 回 503。
    pub merge: Option<SharedMergeService>,
    /// Entity resolution。`None` 代表沒接上 Postgres。embedder 目前是 mock
    /// （見 [`SharedResolverService`]），不要假設 `POST /entities/{id}/resolve`
    /// 會產出 `semantic_similarity` 候選。`graph_context` 走獨立欄位
    /// [`AppState::graph_resolver`]。
    pub resolver: Option<SharedResolverService>,
    /// ADR-012 自動核准。`None` 代表沒接上 Postgres。見 [`AutoApprovalState`]。
    pub auto_approval: Option<SharedAutoApprovalState>,
    /// graph_context resolution。`None` 代表沒接上 Neo4j——**跟 [`AppState::resolver`]
    /// 完全獨立**，Neo4j 斷線只影響 `POST /entities/{id}/resolve/graph-context`
    /// 這一條路由，不影響 resolve_entity 的另外幾個方法。這正是拆成獨立 endpoint
    /// 的目的，見 docs/developer/resolver.md。
    pub graph_resolver: Option<SharedGraphContextResolver>,
    /// Graph API 讀取端。`None` 代表沒接上 Neo4j——這 4 條讀取路由
    /// （neighbors／relationships／path／query）回 503，`resolver`／`graph_resolver`
    /// 不受影響（三者是分開的可用性狀態，各自獨立組裝）。
    /// 與 [`AppState::graph_resolver`] 共用同一個 Neo4j 連線，不要連兩次。
    pub graph: Option<SharedGraphStore>,
    /// 圖投影 lag／rebuild 狀態。`None` 代表沒接上 Neo4j，
    /// **只有** `GET /api/v1/ops/graph` 回 503。
    /// 與 [`AppState::graph`] 分開：讀圖與讀投影狀態是兩件不同的事。
    pub graph_projection: Option<SharedGraphProjection>,
    /// 段落／段落向量對帳。空代表 Postgres 或 OpenSearch 還沒接上，
    /// **只有** `GET /api/v1/ops/chunks` 回 503。與 [`AppState::search`] 同時接上。
    pub chunks: Late<ChunkOpsState>,
    /// 段落共現對帳（ADR-016 D9 M3）。`None` 代表沒接上 Postgres，
    /// **只有** `GET /api/v1/ops/cooccurrence` 回 503。
    pub cooccurrence: Option<Arc<CooccurrenceOpsState>>,
    /// 參考名單（ADR-018 M-b）。`None` 代表沒接上 Postgres，`/reference-lists` 與
    /// `/admin/reference-lists/*` 回 503。
    pub reference_lists: Option<SharedReferenceLists>,
    /// `[reference_lists]`：匯入 body 上限。永遠有值（有 `Default`）。
    pub reference_lists_config: ReferenceListsSection,
    pub import: Option<Arc<ImportState>>,
    /// 全文搜尋。空代表 OpenSearch 還沒接上（背景重試中，見 [`Late`]）。
    pub search: Late<SearchState>,
    /// 語意搜尋。空代表還沒接上 OpenSearch 或 ml-commons 模型未部署，
    /// `POST /api/v1/search/semantic` 與 `GET /objects/{id}/similar` 回 503；
    /// 全文搜尋不受影響。hybrid 另外還要 [`AppState::search`]。
    pub semantic_search: Late<SemanticSearchState>,
    /// 段落向量檢索（M3-1）。`None` 代表沒有段落路：semantic／hybrid 照舊走文件向量；
    /// 請求明確要 `retrieval: "chunk"` 時降級並回 `chunk_search_not_configured`。
    pub chunk_search: Option<Arc<crate::chunk_search::ChunkSearchState>>,
    /// hybrid 的 RRF 權重。永遠有值（`HybridSearchSection` 有 `Default`），
    /// 不是 `Option`。V0.2 只有 `bm25_weight`／`vector_weight` 真的有算。
    pub hybrid_weights: HybridSearchSection,
    pub ready: ReadyProbe,
    /// `GET /api/v1/ops/health` 要敲的後端。與 [`AppState::ready`] **刻意分開**：
    /// `/ready` 只檢查 API 自己非有不可的依賴（給 orchestrator 判斷要不要送流量），
    /// 這裡是整套 pipeline 的後端（含 Redis／Redpanda，API 自己不需要它們）。
    /// 混在一起會讓「Redis 掛了」變成「API 不接受流量」。
    pub backends: ReadyProbe,
    /// `GET /api/v1/ops/queues` 的 consumer group lag 探針。
    ///
    /// `None` = 沒接上 Redpanda，**只有那條路由**回 503。刻意與 [`AppState::backends`]
    /// 分開：health 檢查用的是 producer（發得出去嗎），這裡用的是不加入 group 的
    /// 唯讀探針（見 `core_events::GroupLagProbe` 的模組說明）。
    pub queues: Option<Arc<crate::ops::QueueInspector>>,
    /// 沒接上（因此不在 [`AppState::backends`] 裡）的後端名稱。
    ///
    /// 少了這一欄，一個「只接了 Postgres」的部署會回 `healthy: true`，
    /// 看起來跟七個後端名稱全綠一模一樣——那是最危險的一種假綠燈。
    pub backends_missing: Vec<&'static str>,
    pub rate_limit_per_second: u32,
    pub request_body_limit_bytes: u32,
    pub import_config: ImportSection,
    /// STIX 匯入／匯出上限。永遠有值（`StixSection` 有 `Default`），不是 `Option`。
    pub stix_config: StixSection,
    /// 目前唯一真的會呼叫 AI 的路徑（ADR-012 自動核准）允許的最大並發推論數。
    /// 純設定值，永遠有值——跟 [`AppState::auto_approval`] 是否為 `None`
    /// 無關（那個 `None` 代表沒接上 Postgres，這裡只是讀 config）。
    /// `GET /ops/discovery` 用它回報「目前設定的並發上限」，**不是**即時
    /// in-flight 請求數（那個目前沒有任何地方在計數，見 handler 的
    /// doc comment）。
    pub auto_approval_max_concurrent: usize,
    /// 物件儲存的 bucket 名稱。`GET /raw/{id}?body=true` 用它把
    /// `s3://{bucket}/{key}` 形式的 `storage_path` 還原成物件 key。
    /// 沒接物件儲存時是空字串（那時 `?body=true` 本來就會回 503）。
    pub object_bucket: String,
    /// collector 退避／公平性設定。`GET /ops/connectors` 與
    /// `POST /ops/connectors/{id}/reset-backoff` 用同一套算法算 next_attempt_at。
    pub collector: CollectorSection,
    /// `[retention.jobs]`。背景任務與 `POST /ops/jobs/purge` 空 body 都讀這份。
    pub retention_jobs: RetentionJobsConfig,
    pub rate_limiter: crate::rate_limit::RateLimiter,
}
