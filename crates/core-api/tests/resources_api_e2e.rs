//! SPEC §19 資源 endpoint 的**需要真實資料**的那一半：200 的回應形狀、404、
//! PATCH 的 If-Match（412／428）、POST 的 409／422／400、`GET /raw/{id}?body=true`、
//! `POST /jobs/{id}/retry`、`/api/v1/ops/health` 對真實後端。
//!
//! 只連本機 Docker 服務（Postgres／SeaweedFS／Redpanda），不打外部網路；
//! 埠隔離沿用 storage-core conformance（本機 8080／9000 可能是別的系統）。
//!
//! 認證／RBAC／501 那一半在 `tests/resources_api.rs`，那支不需要資料庫。
//!
//! ⚠️ **list 類斷言一律用 cursor 錨定自己的 id**（見 `find_by_cursor`），不用筆數、
//! 也不翻頁找。這個資料庫是共用的（其他 e2e 也在寫），斷言「總共 2 筆」或
//! 「一定在前幾頁」都會隨著既有資料量隨機失敗。

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use core_api::{AppState, AuthState, RateLimiter, ReadyProbe, ready_always, router};
use core_config::ImportSection;
use core_events::{EventProducer, TestTopics};
use core_jobs::JobService;
use core_model::{
    Collection, Connector, Document, DocumentType, DuplicateGroup, Entity, EntityAlias,
    EntityExtraction, EntityIdentifier, EntityType, Provenance, RawEvidence, Relationship,
    RelationshipEvidence, RelationshipType, ResolutionCandidate, Source, SourceType,
};
use core_observability::MetricsRegistry;
use core_security::{JwtService, MemoryApiTokenStore, MemoryAuditLog, Role};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use storage_core::conformance::{load_workspace_dotenv, required_env, verify_not_opencti_s3};
use storage_core::{ObjectStore, RelationalStore};
use storage_postgres::{DisableConnectorsOnDrop, PostgresCanonicalStore, TestDatabase};
use storage_s3::S3ObjectStore;
use tower::ServiceExt;
use uuid::Uuid;

/// `?body=true` 的回傳上限。測試用小值：不需要為了驗 413 真的搬 10 MiB。
const MAX_BODY_BYTES: u64 = 4_096;

struct Stack {
    pg: PostgresCanonicalStore,
    s3: S3ObjectStore,
    bucket: String,
    /// 這個測試專屬的一次性 topic namespace：producer／consumer 一律從它拿，
    /// 執行中的開發服務才不會吃到測試事件；drop 時刪掉 topic 與 group。
    topics: TestTopics,
    dsn: String,
    /// 這個測試專屬的一次性 PostgreSQL DB（KNOWN_GAPS §26）。drop 時刪掉。
    _db: TestDatabase,
}

async fn connect_stack() -> Stack {
    load_workspace_dotenv();
    // 一次性 DB：TestDatabase 只對本機 Postgres 建立，並已跑完 migration。
    // dsn 給 DisableConnectorsOnDrop 用，指到同一個一次性 DB。
    let db = TestDatabase::create().await;
    let pg = db.store().clone();
    let dsn = db.dsn().to_string();
    let endpoint = required_env("S3_ENDPOINT").expect("S3_ENDPOINT");
    let _ = verify_not_opencti_s3(&endpoint).expect("S3 埠隔離");
    let bucket = required_env("S3_BUCKET").unwrap_or_else(|_| "raw-evidence".into());
    let access = required_env("S3_ACCESS_KEY").expect("S3_ACCESS_KEY");
    let secret = required_env("S3_SECRET_KEY").expect("S3_SECRET_KEY");
    let brokers = required_env("REDPANDA_BROKERS")
        .or_else(|_| required_env("OSINT__BROKER__BROKERS"))
        .unwrap_or_else(|_| "127.0.0.1:9092".into());
    assert!(
        brokers.contains("127.0.0.1") || brokers.contains("localhost"),
        "e2e 只連本機 Redpanda，實際 brokers={brokers}"
    );

    let s3 = S3ObjectStore::connect(&endpoint, &bucket, &access, &secret).expect("s3");
    s3.ensure_bucket().await.expect("bucket");
    let topics = TestTopics::create(&brokers);
    Stack {
        pg,
        s3,
        bucket,
        topics,
        dsn,
        _db: db,
    }
}

struct TestApi {
    app: Router,
    viewer: String,
    operator: String,
    /// 名單匯入（`POST /admin/reference-lists/...`）要 admin。
    admin: String,
    audit: MemoryAuditLog,
}

/// 既有案例用不到的組裝選項（ADR-018 M-c 的名單方法測試才給值）。
/// 預設值 = 與 M-c 之前完全相同的組裝：不注入名單、`[auto_approval]` 用預設段。
#[derive(Default)]
struct ApiExtras {
    /// `Some` = 整段 `[auto_approval]` 用這份（含 `enabled`），忽略 `auto_approval_enabled` 旗標。
    auto_approval: Option<core_config::AutoApprovalSection>,
    /// `Some` = `AppState.reference_lists` 接上測試 DB，resolver 走 `with_reference_lists`
    /// （`enabled=false` 時 builder 會自己不接）。`None` = 兩邊都不接。
    reference_list: Option<resolver::ReferenceListConfig>,
}

fn build_api(stack: &Stack, producer: Option<Arc<EventProducer>>) -> TestApi {
    build_api_with_backends(stack, producer, Vec::new(), Vec::new(), None, false, None)
}

fn build_api_with_auto_approval(stack: &Stack) -> TestApi {
    build_api_with_backends(stack, None, Vec::new(), Vec::new(), None, true, None)
}

fn assemble_test_auto_approval(
    store: storage_postgres::PostgresCanonicalStore,
    enabled: bool,
) -> core_api::AutoApprovalState {
    assemble_test_auto_approval_from(
        store,
        core_config::AutoApprovalSection {
            enabled,
            ..core_config::AutoApprovalSection::default()
        },
    )
}

fn assemble_test_auto_approval_from(
    store: storage_postgres::PostgresCanonicalStore,
    section: core_config::AutoApprovalSection,
) -> core_api::AutoApprovalState {
    let enabled = section.enabled;
    // LLM 維持預設關閉：高信心路徑（exact_identifier 0.95）不需要真的打模型。
    let llm_provider = ai_gateway::OpenAiCompatibleLlmProvider::new(
        &ai_gateway::OpenAiCompatibleLlmProviderConfig {
            enabled: false,
            base_url: section.llm.base_url.clone(),
            timeout: std::time::Duration::from_secs(section.llm.timeout_secs),
            max_concurrent: section.llm.max_concurrent,
            max_retries: 0,
            rate_limit_per_second: None,
            p0_reserved_capacity: 2,
            shared_capacity: section.llm.max_concurrent,
            metrics: None,
            quota: None,
            pressure: None,
        },
    );
    core_api::AutoApprovalState {
        evaluator: Arc::new(resolver::AutoApprovalEvaluator::new(
            store,
            None,
            llm_provider,
            resolver::AutoApprovalConfig {
                enabled,
                auto_confirm_score: section.auto_confirm_score,
                llm_review_score: section.llm_review_score,
                llm_model: section.llm.model.clone(),
                llm_model_version: section.llm.model_version.clone(),
                llm_temperature: section.llm.temperature,
                llm_max_tokens: section.llm.max_tokens,
                enable_reasoning: section.llm.enable_reasoning,
                priority: ai_gateway::Priority::P0,
                eligible_methods: section.eligible_methods.clone(),
            },
        )),
        max_auto_merges_per_resolve: section.max_auto_merges_per_resolve,
    }
}

fn build_api_with_backends(
    stack: &Stack,
    producer: Option<Arc<EventProducer>>,
    checks: Vec<Arc<dyn core_api::ReadyCheck>>,
    missing: Vec<&'static str>,
    graph_projection: Option<core_api::SharedGraphProjection>,
    auto_approval_enabled: bool,
    chunks: Option<Arc<core_api::ChunkOpsState>>,
) -> TestApi {
    build_api_full(
        stack,
        producer,
        checks,
        missing,
        graph_projection,
        auto_approval_enabled,
        chunks,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_api_full(
    stack: &Stack,
    producer: Option<Arc<EventProducer>>,
    checks: Vec<Arc<dyn core_api::ReadyCheck>>,
    missing: Vec<&'static str>,
    graph_projection: Option<core_api::SharedGraphProjection>,
    auto_approval_enabled: bool,
    chunks: Option<Arc<core_api::ChunkOpsState>>,
    cooccurrence: Option<Arc<core_api::CooccurrenceOpsState>>,
) -> TestApi {
    build_api_inner(
        stack,
        producer,
        checks,
        missing,
        graph_projection,
        auto_approval_enabled,
        chunks,
        cooccurrence,
        ApiExtras::default(),
    )
}

#[allow(clippy::too_many_arguments)]
fn build_api_inner(
    stack: &Stack,
    producer: Option<Arc<EventProducer>>,
    checks: Vec<Arc<dyn core_api::ReadyCheck>>,
    missing: Vec<&'static str>,
    graph_projection: Option<core_api::SharedGraphProjection>,
    auto_approval_enabled: bool,
    chunks: Option<Arc<core_api::ChunkOpsState>>,
    cooccurrence: Option<Arc<core_api::CooccurrenceOpsState>>,
    extras: ApiExtras,
) -> TestApi {
    let jwt = JwtService::new(&[b't'; 32], "osint-core", chrono::Duration::hours(1)).expect("jwt");
    let viewer = jwt.issue("e2e-viewer", Role::Viewer).expect("issue");
    let operator = jwt.issue("e2e-operator", Role::Operator).expect("issue");
    let admin = jwt.issue("e2e-admin", Role::Admin).expect("issue");
    let audit = MemoryAuditLog::new();
    let auto_approval = Some(Arc::new(match extras.auto_approval {
        Some(section) => assemble_test_auto_approval_from(stack.pg.clone(), section),
        None => assemble_test_auto_approval(stack.pg.clone(), auto_approval_enabled),
    }));
    // 與 core-api main.rs 相同的接法：API 與 resolver 共用同一份名單 handle，
    // resolver 的名單指標記在 `AppState.metrics` 那一份 registry（`GET /metrics` 輸出的就是它）。
    let metrics = MetricsRegistry::new();
    let mut resolver_service = resolver::ResolverService::new(
        stack.pg.clone(),
        storage_core::mock::MockEmbeddingProvider::unsupported(),
    );
    let mut reference_lists: Option<core_api::SharedReferenceLists> = None;
    if let Some(config) = extras.reference_list {
        let lists: core_api::SharedReferenceLists = Arc::new(stack.pg.clone());
        resolver_service = resolver_service.with_reference_lists(
            resolver::ReferenceListWiring {
                store: lists.clone(),
                config,
            },
            Some(metrics.clone()),
        );
        reference_lists = Some(lists);
    }
    let state = AppState {
        metrics,
        auth: AuthState {
            jwt: Arc::new(jwt),
            tokens: Arc::new(MemoryApiTokenStore::new()),
        },
        audit: Arc::new(audit.clone()),
        store: Some(Arc::new(stack.pg.clone())),
        objects: Some(Arc::new(stack.s3.clone())),
        jobs: producer
            .clone()
            .map(|p| Arc::new(JobService::new(stack.pg.clone(), Some(p)))),
        merge: Some(Arc::new(merge::MergeService::new(
            stack.pg.clone(),
            producer.clone(),
        ))),
        resolver: Some(Arc::new(resolver_service)),
        auto_approval,
        graph_resolver: None,
        graph: None,
        graph_projection,
        chunks: chunks.into(),
        cooccurrence,
        reference_lists,
        reference_lists_config: core_config::ReferenceListsSection::default(),
        import: None,
        search: None.into(),
        semantic_search: None.into(),
        hybrid_weights: core_config::HybridSearchSection::default(),
        chunk_search: None,
        ready: ready_always(),
        backends: ReadyProbe::new(checks),
        // 真的接本機 Redpanda：`/ops/queues` 要驗的正是「查得到 group lag」，
        // 給 None 只會驗到 503 那條路徑。
        // 探針走這個測試的 namespace：查的是 `<ns>.raw.collected`（不存在 → absent），
        // 不碰執行中服務的正式 topic。
        queues: stack
            .topics
            .lag_probe(std::time::Duration::from_secs(3))
            .ok()
            .map(|probe| {
                Arc::new(core_api::QueueInspector {
                    probe,
                    bindings: vec![core_api::QueueBinding {
                        service: "normalizer",
                        group: "osint-normalizer".into(),
                        topic: core_events::EventTopic::RawCollected.as_str(),
                    }],
                })
            }),
        backends_missing: missing,
        rate_limit_per_second: 1_000,
        request_body_limit_bytes: 1_048_576,
        import_config: ImportSection {
            max_upload_bytes: MAX_BODY_BYTES,
            ..ImportSection::default()
        },
        stix_config: core_config::StixSection::default(),
        auto_approval_max_concurrent: 2,
        object_bucket: stack.bucket.clone(),
        collector: core_config::CollectorSection::default(),
        retention_jobs: core_config::RetentionJobsConfig::default(),
        rate_limiter: RateLimiter::new(1_000),
    };
    TestApi {
        app: router(state),
        viewer,
        operator,
        admin,
        audit,
    }
}

// ---------------------------------------------------------------- HTTP helpers

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value, Option<String>) {
    let response = app.clone().oneshot(request).await.expect("call api");
    let status = response.status();
    let etag = response
        .headers()
        .get(axum::http::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, body, etag)
}

fn get(uri: &str, token: &str) -> Request<Body> {
    Request::builder()
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap()
}

fn json_request(method: &str, uri: &str, token: &str, body: &Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn patch_with_etag(uri: &str, token: &str, etag: &str, body: &Value) -> Request<Body> {
    Request::builder()
        .method("PATCH")
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .header("If-Match", etag)
        .body(Body::from(body.to_string()))
        .unwrap()
}

/// 帶上假的 TCP peer，讓稽核的 `ip` 有值（`ConnectInfo` 平常由 axum 的
/// `into_make_service_with_connect_info` 插入，`oneshot` 沒有）。
fn with_peer(mut request: Request<Body>) -> Request<Body> {
    request.extensions_mut().insert(ConnectInfo(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9)),
        4_242,
    )));
    request
}

/// 在 list 裡找一個 id：命中回那一筆，沒命中回 `None`。
///
/// # 為什麼用 cursor 錨定而不是翻前幾頁
///
/// list 一律依 `id` 遞減。**但 id 不全是 UUID v7**：entity-worker 寫的 Entity 與
/// Relationship 是 UUID v5（由自然鍵推導，為了冪等），沒有時間序，而且 v5 的高位
/// 基本上是亂數——絕大多數 v5 id 會排在 v7 之上。也就是說「剛建立的東西在第一頁」
/// 這個直覺在這兩張表上是錯的，翻幾頁找會隨著資料庫既有資料量隨機失敗
/// （第一次寫這支測試時就是這樣紅的）。
///
/// cursor 的語意是「嚴格小於」，所以把 cursor 設成 `id + 1` 再取 1 筆，
/// 回來的第一筆若通過過濾條件就一定是它自己，與資料庫裡有多少別的資料無關。
async fn find_by_cursor(app: &Router, token: &str, base: &str, id: Uuid) -> Option<Value> {
    let anchor = Uuid::from_u128(id.as_u128() + 1);
    let sep = if base.contains('?') { '&' } else { '?' };
    let uri = format!("{base}{sep}limit=1&cursor={anchor}");
    let (status, body, _) = send(app, get(&uri, token)).await;
    assert_eq!(status, StatusCode::OK, "GET {uri}：{body}");
    body["items"]
        .as_array()
        .and_then(|items| items.first())
        .filter(|item| item["id"] == id.to_string())
        .cloned()
}

// ---------------------------------------------------------------- seed helpers

fn new_collection() -> Collection {
    let now = Utc::now();
    Collection {
        id: Uuid::now_v7(),
        workspace_id: None,
        name: format!("e2e-cap-{}", Uuid::now_v7()),
        description: None,
        status: "active".into(),
        priority: 0,
        created_at: now,
        updated_at: now,
    }
}

fn new_source(source_type: SourceType) -> Source {
    let now = Utc::now();
    Source {
        id: Uuid::now_v7(),
        name: format!("e2e-resource-{}", Uuid::now_v7()),
        source_type,
        platform: None,
        base_url: None,
        description: None,
        language: Some("zh".into()),
        country: None,
        enabled: true,
        collection_policy: json!({}),
        created_at: now,
        updated_at: now,
        last_seen: None,
    }
}

fn new_connector(source_id: Uuid, enabled: bool) -> Connector {
    Connector {
        id: Uuid::now_v7(),
        source_id,
        name: format!("e2e-connector-{}", Uuid::now_v7()),
        connector_type: "rss".into(),
        version: "0.1.0".into(),
        enabled,
        configuration: json!({}),
        credential_reference: None,
        schedule: None,
        rate_limit: json!({}),
        timeout: json!({}),
        proxy_reference: None,
        checkpoint: json!({}),
        last_run: None,
        last_success: None,
        status: "idle".into(),
        error_count: 0,
    }
}

/// `GET/PUT /collections/{id}/budget` 必須同時回欄位生效狀態與今日用量。
fn assert_budget_visibility(body: &Value, expect_zero_usage: bool) {
    let fields = body["field_status"]
        .as_array()
        .unwrap_or_else(|| panic!("field_status 必須是陣列：{body}"));
    assert_eq!(fields.len(), 6, "六個 budget 欄位都要有狀態：{body}");
    let mut seen = std::collections::HashSet::new();
    for item in fields {
        let name = item["field"].as_str().expect("field");
        let in_effect = item["in_effect"].as_bool().expect("in_effect");
        let reason = item["reason"].as_str().unwrap_or("");
        seen.insert(name.to_string());
        match name {
            "max_requests_per_run" => {
                assert!(!in_effect, "max_requests_per_run 這輪還沒接上：{body}");
                assert!(
                    reason.contains("尚未接上"),
                    "未接上的欄位要講原因，避免被當成無限制：{body}"
                );
            }
            "max_candidates_per_run"
            | "max_ai_calls_per_run"
            | "max_depth"
            | "daily_request_budget"
            | "daily_ai_budget" => {
                assert!(in_effect, "{name} 應標 in_effect：{body}");
            }
            other => panic!("不認識的 budget 欄位 {other}：{body}"),
        }
    }
    for expected in [
        "max_candidates_per_run",
        "max_requests_per_run",
        "max_ai_calls_per_run",
        "max_depth",
        "daily_request_budget",
        "daily_ai_budget",
    ] {
        assert!(seen.contains(expected), "缺 {expected}：{body}");
    }
    assert!(body["today_usage"]["date"].as_str().is_some(), "{body}");
    if expect_zero_usage {
        assert_eq!(body["today_usage"]["requests_used"], json!(0), "{body}");
        assert_eq!(body["today_usage"]["ai_calls_used"], json!(0), "{body}");
    }
}

fn new_document(object_type: DocumentType, duplicate_of: Option<Uuid>) -> Document {
    let now = Utc::now();
    Document {
        id: Uuid::now_v7(),
        object_type,
        schema_version: "0.1".into(),
        title: Some("e2e 文件".into()),
        body: Some("內文".into()),
        summary: None,
        language: Some("zh".into()),
        author: None,
        published_at: None,
        modified_at: None,
        observed_at: now,
        collected_at: now,
        source_url: Some("https://example.invalid/a".into()),
        canonical_url: Some("https://example.invalid/a".into()),
        normalized_content_hash: None,
        confidence: 0.9,
        labels: vec![],
        attributes: json!({}),
        external_key: None,
        simhash: None,
        duplicate_of,
    }
}

fn new_raw_evidence(
    source_id: Uuid,
    connector_id: Uuid,
    storage_path: &str,
    len: i64,
) -> RawEvidence {
    RawEvidence {
        id: Uuid::now_v7(),
        source_id,
        connector_id,
        external_id: None,
        source_url: "https://example.invalid/raw".into(),
        retrieved_at: Utc::now(),
        content_type: Some("text/plain".into()),
        mime_type: Some("text/plain".into()),
        content_length: Some(len),
        sha256: "0".repeat(64),
        storage_path: storage_path.to_string(),
        http_status: Some(200),
        http_headers: json!({}),
        metadata: json!({}),
        collector_version: "e2e/0.1".into(),
    }
}

// ---------------------------------------------------------------- sources

/// Source 的完整生命週期：建立 → 讀 → merge patch → 清除欄位 → 併發保護 → 409／404。
#[tokio::test]
async fn source_lifecycle_including_optimistic_locking() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    // --- POST 201 ---
    let (status, created, etag) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/sources",
            &api.operator,
            &json!({
                "name": "e2e 來源",
                "source_type": "rss",
                "description": "會被清掉",
                "language": "zh",
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id: Uuid = created["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(created["enabled"], true, "預設 enabled");
    assert_eq!(created["collection_policy"], json!({}));
    let etag = etag.expect("POST 必須回 ETag，否則呼叫端沒有東西能放進 If-Match");

    // 建立要留稽核，而且要有 IP。
    let entry = api
        .audit
        .entries()
        .into_iter()
        .find(|e| {
            e.action == core_api::AUDIT_SOURCE_CREATE && e.resource_id == Some(id.to_string())
        })
        .expect("source.create 稽核");
    assert_eq!(entry.outcome, "success");
    assert_eq!(entry.ip.as_deref(), Some("203.0.113.9"));

    // --- GET 200 + ETag ---
    let (status, got, get_etag) =
        send(&api.app, get(&format!("/api/v1/sources/{id}"), &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(got["name"], "e2e 來源");
    assert_eq!(
        get_etag.as_deref(),
        Some(etag.as_str()),
        "POST 與 GET 的 ETag 必須一致，否則呼叫端要多做一次 GET 才敢 PATCH"
    );

    // --- list 找得到 ---
    assert!(
        find_by_cursor(&api.app, &api.viewer, "/api/v1/sources", id)
            .await
            .is_some(),
        "剛建立的 Source 必須出現在 GET /api/v1/sources"
    );

    // --- PATCH 沒帶 If-Match → 428 ---
    let (status, body, _) = send(
        &api.app,
        json_request(
            "PATCH",
            &format!("/api/v1/sources/{id}"),
            &api.operator,
            &json!({"name": "x"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED, "{body}");
    assert_eq!(body["error"], "precondition_required");

    // --- PATCH 帶錯的 If-Match → 412 ---
    let (status, body, _) = send(
        &api.app,
        patch_with_etag(
            &format!("/api/v1/sources/{id}"),
            &api.operator,
            "\"2000-01-01T00:00:00.000000Z\"",
            &json!({"name": "x"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");

    // --- merge patch：只改指定欄位，null 清除 ---
    let (status, patched, new_etag) = send(
        &api.app,
        with_peer(patch_with_etag(
            &format!("/api/v1/sources/{id}"),
            &api.operator,
            &etag,
            &json!({"platform": "example", "description": null}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["platform"], "example");
    assert_eq!(patched["description"], Value::Null, "null 必須真的清除");
    assert_eq!(patched["name"], "e2e 來源", "沒提到的欄位不可以被動到");
    assert_eq!(patched["language"], "zh");
    let new_etag = new_etag.expect("PATCH 要回新的 ETag");
    assert_ne!(new_etag, etag, "改完 updated_at 必須變，否則樂觀鎖等於沒有");

    // --- 舊 ETag 立刻失效（lost update 防護）---
    let (status, body, _) = send(
        &api.app,
        patch_with_etag(
            &format!("/api/v1/sources/{id}"),
            &api.operator,
            &etag,
            &json!({"name": "後來的寫入"}),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::PRECONDITION_FAILED,
        "舊版本的 If-Match 必須被擋下來：{body}"
    );

    // --- 不可為空的欄位傳 null → 400 ---
    let (status, body, _) = send(
        &api.app,
        patch_with_etag(
            &format!("/api/v1/sources/{id}"),
            &api.operator,
            &new_etag,
            &json!({"name": null}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // --- 重複 id → 409 ---
    let (status, body, _) = send(
        &api.app,
        json_request(
            "POST",
            "/api/v1/sources",
            &api.operator,
            &json!({"id": id, "name": "撞號", "source_type": "rss"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("PATCH"),
        "{body}"
    );

    // --- 不存在的 id → 404 ---
    let (status, body, _) = send(
        &api.app,
        get(&format!("/api/v1/sources/{}", Uuid::now_v7()), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

// ---------------------------------------------------------------- connectors

#[tokio::test]
async fn connector_create_validates_source_and_credentials() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed source");

    // source 不存在 → 422（不是 400：JSON 沒問題，是引用的資源不存在）
    let (status, body, _) = send(
        &api.app,
        json_request(
            "POST",
            "/api/v1/connectors",
            &api.operator,
            &json!({"source_id": Uuid::now_v7(), "name": "c", "type": "rss"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    // 明文密碼 → 400，而且訊息不可回顯那個值
    let (status, body, _) = send(
        &api.app,
        json_request(
            "POST",
            "/api/v1/connectors",
            &api.operator,
            &json!({
                "source_id": source.id,
                "name": "c",
                "type": "rss",
                "credential_reference": "hunter2",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        !body["message"].as_str().unwrap().contains("hunter2"),
        "錯誤訊息不可回顯疑似密鑰的值：{body}"
    );

    // 合法 SecretRef → 201
    let (status, created, etag) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/connectors",
            &api.operator,
            &json!({
                "source_id": source.id,
                "name": "e2e connector",
                "type": "rss",
                "credential_reference": "env:E2E_TOKEN",
                "enabled": false,
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id: Uuid = created["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(created["credential_reference"], "env:E2E_TOKEN");
    assert_eq!(created["version"], "0.1.0", "沒給 version 要有預設值");
    assert_eq!(created["status"], "idle");
    let etag = etag.expect("ETag");
    // 下面 PATCH 會把 enabled 打開。guard 在 panic 時也會停用。
    let _guard = DisableConnectorsOnDrop::from_dsn(&stack.dsn).tracking(id);

    // 重複 id → 409
    let (status, body, _) = send(
        &api.app,
        json_request(
            "POST",
            "/api/v1/connectors",
            &api.operator,
            &json!({"id": id, "source_id": source.id, "name": "c", "type": "rss"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    // GET 單筆
    let (status, got, _) = send(
        &api.app,
        get(&format!("/api/v1/connectors/{id}"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(
        got["type"], "rss",
        "回應的欄位名是 type，不是 connector_type"
    );

    // PATCH：改 enabled，舊 ETag 失效
    let (status, patched, new_etag) = send(
        &api.app,
        with_peer(patch_with_etag(
            &format!("/api/v1/connectors/{id}"),
            &api.operator,
            &etag,
            &json!({"enabled": true, "credential_reference": null}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["enabled"], true);
    assert_eq!(patched["credential_reference"], Value::Null);
    assert_eq!(patched["name"], "e2e connector", "沒提到的欄位不可被動到");
    assert_ne!(new_etag.unwrap(), etag, "指紋必須跟著內容改變");

    // PATCH 明文密碼 → 400
    let (status, body, current_etag) = send(
        &api.app,
        get(&format!("/api/v1/connectors/{id}"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body, _) = send(
        &api.app,
        patch_with_etag(
            &format!("/api/v1/connectors/{id}"),
            &api.operator,
            &current_etag.unwrap(),
            &json!({"credential_reference": "postgres://u:p@127.0.0.1/db"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // 404
    let (status, _, _) = send(
        &api.app,
        get(
            &format!("/api/v1/connectors/{}", Uuid::now_v7()),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 上面 PATCH 把 connector 打開了；測完停用，避免 collector 排程殘留。
    let mut leftover = stack
        .pg
        .get_connector(id)
        .await
        .expect("get leftover")
        .expect("connector 還在");
    leftover.enabled = false;
    stack
        .pg
        .put_connector(&leftover)
        .await
        .expect("disable leftover connector");
}

/// `?enabled=` 的過濾必須在 SQL 做：停用的 connector 不能因為「不在最新一頁」而消失。
#[tokio::test]
async fn connector_enabled_filter_is_applied_in_sql() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed source");
    let enabled = new_connector(source.id, true);
    let disabled = new_connector(source.id, false);
    // 這支必須建 enabled=true 才能驗過濾。schedule 預設是 None，tick 不會排程，
    // 但 panic 時仍不該留下 enabled 列；guard 在 Drop 時停用。
    let _guard = DisableConnectorsOnDrop::from_dsn(&stack.dsn).tracking(enabled.id);
    stack.pg.put_connector(&enabled).await.expect("seed");
    stack.pg.put_connector(&disabled).await.expect("seed");

    // 預設：兩個都看得到。
    assert!(
        find_by_cursor(&api.app, &api.viewer, "/api/v1/connectors", disabled.id)
            .await
            .is_some(),
        "預設不過濾——停用的 connector 藏起來只會讓「我的 connector 不見了」更難查"
    );

    let found = find_by_cursor(
        &api.app,
        &api.viewer,
        "/api/v1/connectors?enabled=false",
        disabled.id,
    )
    .await;
    assert!(found.is_some(), "enabled=false 要找得到停用的");
    assert_eq!(found.unwrap()["enabled"], false);

    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/connectors?enabled=true",
            disabled.id
        )
        .await
        .is_none(),
        "enabled=true 不該出現停用的"
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/connectors?enabled=true",
            enabled.id
        )
        .await
        .is_some()
    );

    // 這支必須建 enabled=true 才能驗過濾；測完立刻停用，避免 collector 排程殘留。
    let mut leftover = enabled;
    leftover.enabled = false;
    stack
        .pg
        .put_connector(&leftover)
        .await
        .expect("disable leftover connector");
}

// ---------------------------------------------------------------- collections

#[tokio::test]
async fn collection_create_links_and_detail() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed");
    let connector = new_connector(source.id, false);
    stack.pg.put_connector(&connector).await.expect("seed");

    // 關聯不存在 → 422，而且不可以留下半成品。
    let (status, body, _) = send(
        &api.app,
        json_request(
            "POST",
            "/api/v1/collections",
            &api.operator,
            &json!({"name": "壞的", "source_ids": [Uuid::now_v7()]}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("沒有建立任何東西"),
        "{body}"
    );

    let (status, created, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/collections",
            &api.operator,
            &json!({
                "name": "e2e collection",
                "source_ids": [source.id],
                "connector_ids": [connector.id],
                "priority": 3,
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id: Uuid = created["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(created["status"], "active", "沒給 status 要有預設值");
    assert_eq!(created["priority"], 3);
    assert_eq!(created["source_ids"], json!([source.id]));

    // 掛一份 object 上去，明細要看得到。
    let document = new_document(DocumentType::Article, None);
    stack.pg.put_document(&document).await.expect("seed doc");
    stack
        .pg
        .link_collection_object(id, document.id)
        .await
        .expect("link object");

    let (status, detail, _) = send(
        &api.app,
        get(&format!("/api/v1/collections/{id}"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(
        detail["name"], "e2e collection",
        "collection 欄位要 flatten 在頂層"
    );
    assert_eq!(detail["source_ids"], json!([source.id]));
    assert_eq!(detail["connector_ids"], json!([connector.id]));
    assert_eq!(detail["object_ids"], json!([document.id]));
    assert_eq!(detail["objects_truncated"], false);

    assert!(
        find_by_cursor(&api.app, &api.viewer, "/api/v1/collections", id)
            .await
            .is_some()
    );

    let (status, _, _) = send(
        &api.app,
        get(
            &format!("/api/v1/collections/{}", Uuid::now_v7()),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// 集合建立後再增減來源／連接器，以及 budget 的預設／覆寫。
///
/// 新增關聯**不回填**舊資料——這支只驗「掛上／拿掉當下的清單」，不驗歷史證據。
#[tokio::test]
async fn collection_link_unlink_and_budget() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed source");
    let connector = new_connector(source.id, false);
    stack
        .pg
        .put_connector(&connector)
        .await
        .expect("seed connector");

    let (status, created, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/collections",
            &api.operator,
            &json!({"name": "e2e link-unlink"}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id: Uuid = created["id"].as_str().unwrap().parse().unwrap();
    assert!(created["source_ids"].as_array().unwrap().is_empty());

    // --- 掛來源 ---
    let (status, linked, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/collections/{id}/sources"),
            &api.operator,
            &json!({"source_ids": [source.id]}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{linked}");
    assert_eq!(linked["source_ids"], json!([source.id]));
    assert!(
        api.audit.entries().iter().any(|e| {
            e.action == core_api::AUDIT_COLLECTION_LINK_SOURCE
                && e.resource_id == Some(id.to_string())
                && e.outcome == "success"
        }),
        "掛來源要留稽核"
    );

    // 同一個來源再掛一次：ON CONFLICT，清單不變。
    let (status, again, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/collections/{id}/sources"),
            &api.operator,
            &json!({"source_ids": [source.id]}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["source_ids"], json!([source.id]));

    let missing_source = Uuid::now_v7();
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/collections/{id}/sources"),
            &api.operator,
            &json!({"source_ids": [missing_source]}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|m| m.contains(&missing_source.to_string()) && m.contains("沒有寫入")),
        "422 要列出缺的 id 並講清楚這次沒寫：{body}"
    );

    // --- 拿掉來源：第一次 204，再打一次仍 204（冪等）---
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "DELETE",
            &format!("/api/v1/collections/{id}/sources/{}", source.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "DELETE",
            &format!("/api/v1/collections/{id}/sources/{}", source.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, detail, _) = send(
        &api.app,
        get(&format!("/api/v1/collections/{id}"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert!(detail["source_ids"].as_array().unwrap().is_empty());

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "DELETE",
            &format!(
                "/api/v1/collections/{}/sources/{}",
                Uuid::now_v7(),
                source.id
            ),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "DELETE",
            &format!("/api/v1/collections/{id}/sources/{}", Uuid::now_v7()),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // --- 連接器同上 ---
    let (status, linked, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/collections/{id}/connectors"),
            &api.operator,
            &json!({"connector_ids": [connector.id]}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{linked}");
    assert_eq!(linked["connector_ids"], json!([connector.id]));
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "DELETE",
            &format!("/api/v1/collections/{id}/connectors/{}", connector.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "DELETE",
            &format!("/api/v1/collections/{id}/connectors/{}", connector.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // --- budget：沒設過是保守預設 ---
    let (status, budget, _) = send(
        &api.app,
        get(&format!("/api/v1/collections/{id}/budget"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{budget}");
    assert_eq!(
        budget["is_default"], true,
        "沒寫過 budget 必須標 is_default"
    );
    assert_eq!(budget["max_candidates_per_run"], 200);
    assert_eq!(budget["max_depth"], 3);
    assert_budget_visibility(&budget, /*expect_zero_usage*/ true);

    let (status, written, _) = send(
        &api.app,
        with_peer(json_request(
            "PUT",
            &format!("/api/v1/collections/{id}/budget"),
            &api.operator,
            &json!({
                "max_candidates_per_run": 11,
                "max_requests_per_run": 22,
                "max_ai_calls_per_run": 33,
                "max_depth": 4,
                "daily_request_budget": 111,
                "daily_ai_budget": 55
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{written}");
    assert_eq!(written["is_default"], false);
    assert_eq!(written["max_candidates_per_run"], 11);
    assert_eq!(written["max_requests_per_run"], 22);
    assert_eq!(written["max_ai_calls_per_run"], 33);
    assert_eq!(written["max_depth"], 4);
    assert_eq!(written["daily_request_budget"], 111);
    assert_eq!(written["daily_ai_budget"], 55);
    assert_budget_visibility(&written, true);
    let audit_entry = api
        .audit
        .entries()
        .iter()
        .find(|e| {
            e.action == core_api::AUDIT_COLLECTION_BUDGET_UPDATE
                && e.resource_id == Some(id.to_string())
                && e.outcome == "success"
        })
        .cloned();
    assert!(audit_entry.is_some(), "改 budget 要留稽核");
    let metadata = &audit_entry.unwrap().metadata;
    assert_eq!(metadata["max_candidates_per_run"], json!(11));
    assert_eq!(metadata["max_requests_per_run"], json!(22));
    assert_eq!(metadata["max_ai_calls_per_run"], json!(33));
    assert_eq!(metadata["max_depth"], json!(4));
    assert_eq!(metadata["daily_request_budget"], json!(111));
    assert_eq!(metadata["daily_ai_budget"], json!(55));

    // created_at 以 round-trip 後的值為準：Postgres timestamptz 是微秒精度，
    // PUT 回應裡的 in-memory `Utc::now()` 可能還帶奈秒。
    let (status, stored, _) = send(
        &api.app,
        get(&format!("/api/v1/collections/{id}/budget"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stored}");
    let created_at = stored["created_at"].as_str().unwrap().to_string();

    // 再 PUT 一次：created_at 不可被覆寫。
    let (status, updated, _) = send(
        &api.app,
        with_peer(json_request(
            "PUT",
            &format!("/api/v1/collections/{id}/budget"),
            &api.operator,
            &json!({
                "max_candidates_per_run": 12,
                "max_requests_per_run": 22,
                "max_ai_calls_per_run": 33,
                "max_depth": 4,
                "daily_request_budget": 111,
                "daily_ai_budget": 55
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["max_candidates_per_run"], 12);
    assert_eq!(updated["created_at"], created_at);

    let (status, reread, _) = send(
        &api.app,
        get(&format!("/api/v1/collections/{id}/budget"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reread}");
    assert_eq!(reread["is_default"], false);
    assert_eq!(reread["max_candidates_per_run"], 12);
    assert_budget_visibility(&reread, true);

    let missing = Uuid::now_v7();
    let (status, body, _) = send(
        &api.app,
        get(
            &format!("/api/v1/collections/{missing}/budget"),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "PUT",
            &format!("/api/v1/collections/{missing}/budget"),
            &api.operator,
            &json!({
                "max_candidates_per_run": 1,
                "max_requests_per_run": 1,
                "max_ai_calls_per_run": 1,
                "max_depth": 1,
                "daily_request_budget": 1,
                "daily_ai_budget": 1
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

/// 一個來源／連接器最多屬於 50 個集合：第 51 個回 422 且不寫入；已掛上的重送仍成功。
#[tokio::test]
async fn collection_membership_cap_rejects_the_51st_and_is_idempotent() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed source");
    let connector = new_connector(source.id, false);
    stack
        .pg
        .put_connector(&connector)
        .await
        .expect("seed connector");

    // 寫入端上限 50；用 store 直接掛滿，測的是 API 檢查而不是建立 50 次的 HTTP。
    const CAP: usize = 50;
    let mut seeded = Vec::with_capacity(CAP);
    for _ in 0..CAP {
        let collection = new_collection();
        stack
            .pg
            .put_collection(&collection)
            .await
            .expect("seed collection");
        stack
            .pg
            .link_collection_source(collection.id, source.id)
            .await
            .expect("seed source link");
        stack
            .pg
            .link_collection_connector(collection.id, connector.id)
            .await
            .expect("seed connector link");
        seeded.push(collection.id);
    }

    let (status, extra, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/collections",
            &api.operator,
            &json!({"name": "e2e cap-51st"}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{extra}");
    let extra_id: Uuid = extra["id"].as_str().unwrap().parse().unwrap();

    // 1. 來源已掛滿 50：第 51 個 POST .../sources 回 422，關聯沒寫入。
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/collections/{extra_id}/sources"),
            &api.operator,
            &json!({"source_ids": [source.id]}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let message = body["message"].as_str().unwrap_or("");
    assert!(
        message.contains(&source.id.to_string()) && message.contains("50"),
        "422 要列出超限的來源 id 與上限：{body}"
    );
    let linked = stack
        .pg
        .list_collection_sources(extra_id, 100)
        .await
        .expect("list extra sources");
    assert!(
        linked.is_empty(),
        "超限拒絕後第 51 個集合不該掛上來源，實際 {linked:?}"
    );
    let by_source = stack
        .pg
        .list_collections_by_source(source.id, 100)
        .await
        .expect("list by source");
    assert_eq!(by_source.len(), CAP, "來源側仍應剛好 {CAP} 個集合");
    assert!(
        !by_source.contains(&extra_id),
        "第 51 個集合不該出現在來源反查"
    );
    assert!(
        api.audit.entries().iter().any(|e| {
            e.action == core_api::AUDIT_COLLECTION_LINK_SOURCE
                && e.resource_id == Some(extra_id.to_string())
                && e.outcome == "rejected"
        }),
        "超限拒絕要留 rejected 稽核"
    );

    // 2. 已掛上的集合重送同一個來源：冪等，不被上限擋。
    let already = seeded[0];
    let (status, again, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/collections/{already}/sources"),
            &api.operator,
            &json!({"source_ids": [source.id]}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{again}");
    let again_sources = again["source_ids"].as_array().expect("source_ids array");
    assert!(
        again_sources.iter().any(|v| v == &json!(source.id)),
        "冪等重送後來源仍應掛著：{again}"
    );

    // 3. 連接器同上：已掛滿 50，第 51 個回 422 且不寫入。
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/collections/{extra_id}/connectors"),
            &api.operator,
            &json!({"connector_ids": [connector.id]}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let message = body["message"].as_str().unwrap_or("");
    assert!(
        message.contains(&connector.id.to_string()) && message.contains("50"),
        "422 要列出超限的連接器 id 與上限：{body}"
    );
    let linked = stack
        .pg
        .list_collection_connectors(extra_id, 100)
        .await
        .expect("list extra connectors");
    assert!(
        linked.is_empty(),
        "超限拒絕後第 51 個集合不該掛上連接器，實際 {linked:?}"
    );

    // create_inner 同一條路：指定 id 帶已滿的來源，422 且那筆 collection 沒被建立。
    let attempted = Uuid::now_v7();
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/collections",
            &api.operator,
            &json!({
                "id": attempted,
                "name": "e2e cap-create",
                "source_ids": [source.id],
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        stack
            .pg
            .get_collection(attempted)
            .await
            .expect("get attempted")
            .is_none(),
        "create_inner 超限時不可以留下半成品 collection"
    );

    for id in seeded.iter().chain(std::iter::once(&extra_id)) {
        stack
            .pg
            .delete_collection(*id)
            .await
            .unwrap_or_else(|err| panic!("cleanup collection {id}: {err}"));
    }
    stack
        .pg
        .delete_connector(connector.id)
        .await
        .unwrap_or_else(|err| panic!("cleanup connector: {err}"));
    stack
        .pg
        .delete_source(source.id)
        .await
        .unwrap_or_else(|err| panic!("cleanup source: {err}"));
}

// ---------------------------------------------------------------- objects

/// 預設排除重複；`include_duplicates=true` 才含。
#[tokio::test]
async fn objects_exclude_duplicates_by_default() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let canonical = new_document(DocumentType::Article, None);
    stack.pg.put_document(&canonical).await.expect("seed");
    let duplicate = new_document(DocumentType::Article, Some(canonical.id));
    stack.pg.put_document(&duplicate).await.expect("seed");

    assert!(
        find_by_cursor(&api.app, &api.viewer, "/api/v1/objects", canonical.id)
            .await
            .is_some(),
        "canonical 一定要出現"
    );
    assert!(
        find_by_cursor(&api.app, &api.viewer, "/api/v1/objects", duplicate.id)
            .await
            .is_none(),
        "預設列表不該出現重複文件（SPEC §15／§16）"
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/objects?include_duplicates=true",
            duplicate.id
        )
        .await
        .is_some(),
        "include_duplicates=true 要看得到"
    );

    // object_type 過濾
    let advisory = new_document(DocumentType::Advisory, None);
    stack.pg.put_document(&advisory).await.expect("seed");
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/objects?object_type=advisory",
            advisory.id
        )
        .await
        .is_some()
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/objects?object_type=advisory",
            canonical.id
        )
        .await
        .is_none(),
        "object_type 過濾要真的濾掉別的型別"
    );
}

/// `GET /objects/{id}/similar`：id 不存在 404；duplicate 409（不是 404）。
///
/// 這支 e2e 不接 OpenSearch，所以 canonical 文件過了 409 檢查後會卡在
/// `semantic_search` 的 503——那是預期。404／409 必須在打到投影之前就回。
#[tokio::test]
async fn similar_objects_404_and_duplicate_409() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let missing = Uuid::now_v7();
    let (status, body, _) = send(
        &api.app,
        get(&format!("/api/v1/objects/{missing}/similar"), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|m| m.contains("找不到 object")),
        "404 訊息要講下一步：{body}"
    );

    let canonical = new_document(DocumentType::Article, None);
    stack.pg.put_document(&canonical).await.expect("seed");
    let duplicate = new_document(DocumentType::Article, Some(canonical.id));
    stack.pg.put_document(&duplicate).await.expect("seed");

    let (status, body, _) = send(
        &api.app,
        get(
            &format!("/api/v1/objects/{}/similar", duplicate.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "duplicate 必須 409 不是 404（GET /objects/{{id}} 對同一份是 200）：{body}"
    );
    let message = body["message"].as_str().unwrap();
    assert!(
        message.contains("duplicate_of") && message.contains(&canonical.id.to_string()),
        "409 要指出 canonical 是誰、下一步打哪：{body}"
    );

    // canonical 過了 store 檢查後，這支測試沒接 ml-commons，應 503 不是 404。
    let (status, body, _) = send(
        &api.app,
        get(
            &format!("/api/v1/objects/{}/similar", canonical.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "canonical 存在但沒接語意搜尋應 503：{body}"
    );
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|m| m.contains("ml-commons") || m.contains("opensearch-ml-setup")),
        "503 訊息要講怎麼接上：{body}"
    );
}

/// `GET /objects/{id}` 要串出 SPEC §14 的可追溯鏈與去重、抽取結果。
#[tokio::test]
async fn object_detail_carries_the_provenance_chain() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed");
    let connector = new_connector(source.id, false);
    stack.pg.put_connector(&connector).await.expect("seed");
    let key = format!("raw/e2e/{}", Uuid::now_v7());
    let evidence = new_raw_evidence(source.id, connector.id, &key, 5);
    stack
        .pg
        .insert_raw_evidence(&evidence, &[])
        .await
        .expect("seed raw");

    let canonical = new_document(DocumentType::Article, None);
    stack.pg.put_document(&canonical).await.expect("seed");
    let duplicate = new_document(DocumentType::Article, Some(canonical.id));
    stack.pg.put_document(&duplicate).await.expect("seed");

    stack
        .pg
        .put_provenance(&Provenance {
            id: Uuid::now_v7(),
            subject_id: canonical.id,
            action: "normalized".into(),
            parent_id: None,
            raw_evidence_id: Some(evidence.id),
            processor: "e2e".into(),
            processor_version: "0.1".into(),
            timestamp: Utc::now(),
            metadata: json!({}),
        })
        .await
        .expect("seed provenance");

    stack
        .pg
        .put_duplicate_group(&DuplicateGroup {
            id: Uuid::now_v7(),
            canonical_object_id: canonical.id,
            member_object_id: Some(duplicate.id),
            member_raw_evidence_id: None,
            method: "content_hash".into(),
            similarity: 1.0,
            first_seen: Utc::now(),
            model: None,
        })
        .await
        .expect("seed group");

    let entity = Entity {
        id: Uuid::now_v7(),
        entity_type: EntityType::Vulnerability,
        name: "CVE-2026-0001".into(),
        normalized_name: format!("cve-2026-{}", Uuid::now_v7().simple()),
        description: None,
        confidence: 0.9,
        first_seen: Utc::now(),
        last_seen: Utc::now(),
        merged_into: None,
        attributes: json!({}),
    };
    stack.pg.put_entity(&entity).await.expect("seed entity");
    stack
        .pg
        .put_entity_extraction(&EntityExtraction {
            id: Uuid::now_v7(),
            object_id: canonical.id,
            entity_id: entity.id,
            extractor: "regex".into(),
            extractor_version: "0.1".into(),
            confidence: 0.8,
            text_offset: Some(10),
            excerpt: Some("CVE-2026-0001".into()),
        })
        .await
        .expect("seed extraction");

    let (status, detail, _) = send(
        &api.app,
        get(&format!("/api/v1/objects/{}", canonical.id), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(
        detail["id"],
        canonical.id.to_string(),
        "document 要 flatten"
    );
    assert_eq!(detail["provenance"].as_array().unwrap().len(), 1);
    assert_eq!(
        detail["raw_evidence"][0]["id"],
        evidence.id.to_string(),
        "可追溯鏈的下一站是 RawEvidence：{detail}"
    );
    assert_eq!(
        detail["duplicate_group"],
        Value::Null,
        "canonical 不是誰的重複"
    );
    assert_eq!(detail["duplicates"].as_array().unwrap().len(), 1);
    assert_eq!(detail["duplicates"][0]["method"], "content_hash");
    assert_eq!(detail["entities"][0]["entity"]["id"], entity.id.to_string());
    assert_eq!(detail["entities"][0]["extraction"]["text_offset"], 10);

    // 反過來：重複的那一份要指得出 canonical。
    let (status, detail, _) = send(
        &api.app,
        get(&format!("/api/v1/objects/{}", duplicate.id), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(
        detail["duplicate_group"]["canonical_object_id"],
        canonical.id.to_string()
    );

    let (status, _, _) = send(
        &api.app,
        get(&format!("/api/v1/objects/{}", Uuid::now_v7()), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------- entities / relationships

#[tokio::test]
async fn entity_and_relationship_detail() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let document = new_document(DocumentType::Article, None);
    stack.pg.put_document(&document).await.expect("seed");
    let entity = Entity {
        id: Uuid::now_v7(),
        entity_type: EntityType::Ip,
        name: "203.0.113.5".into(),
        normalized_name: format!("203.0.113.5-{}", Uuid::now_v7().simple()),
        description: None,
        confidence: 0.7,
        first_seen: Utc::now(),
        last_seen: Utc::now(),
        merged_into: None,
        attributes: json!({}),
    };
    stack.pg.put_entity(&entity).await.expect("seed entity");
    stack
        .pg
        .put_entity_extraction(&EntityExtraction {
            id: Uuid::now_v7(),
            object_id: document.id,
            entity_id: entity.id,
            extractor: "regex".into(),
            extractor_version: "0.1".into(),
            confidence: 0.8,
            text_offset: None,
            excerpt: None,
        })
        .await
        .expect("seed extraction");

    let relationship = Relationship {
        id: Uuid::now_v7(),
        source_object_id: document.id,
        relationship_type: RelationshipType::Mentions,
        target_object_id: entity.id,
        confidence: 0.8,
        first_seen: Utc::now(),
        last_seen: Utc::now(),
        evidence_count: 1,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    stack
        .pg
        .put_relationship(&relationship)
        .await
        .expect("seed relationship");
    stack
        .pg
        .put_relationship_evidence(&RelationshipEvidence {
            id: Uuid::now_v7(),
            relationship_id: relationship.id,
            object_id: document.id,
            raw_evidence_id: None,
            excerpt: Some("提到 203.0.113.5".into()),
            confidence: 0.8,
            created_at: Utc::now(),
        })
        .await
        .expect("seed evidence");

    // --- entity 明細 ---
    let (status, detail, _) = send(
        &api.app,
        get(&format!("/api/v1/entities/{}", entity.id), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["entity_type"], "ip", "entity 欄位要 flatten");
    assert_eq!(detail["relationship_count"], 1);
    assert_eq!(detail["relationships_truncated"], false);
    assert_eq!(detail["recent_extractions"].as_array().unwrap().len(), 1);

    // entity_type 過濾
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/entities?entity_type=ip",
            entity.id
        )
        .await
        .is_some()
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/entities?entity_type=person",
            entity.id
        )
        .await
        .is_none(),
        "entity_type 過濾要真的濾掉別的型別"
    );

    // --- relationship 明細：SPEC §12 一定要回得出 evidence ---
    let (status, detail, _) = send(
        &api.app,
        get(
            &format!("/api/v1/relationships/{}", relationship.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["relationship_type"], "mentions");
    assert_eq!(detail["evidence"].as_array().unwrap().len(), 1);
    assert_eq!(detail["evidence"][0]["excerpt"], "提到 203.0.113.5");

    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/relationships?type=mentions",
            relationship.id
        )
        .await
        .is_some()
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/relationships?type=affects",
            relationship.id
        )
        .await
        .is_none()
    );

    for path in ["entities", "relationships"] {
        let (status, _, _) = send(
            &api.app,
            get(&format!("/api/v1/{path}/{}", Uuid::now_v7()), &api.viewer),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path} 的 404");
    }
}

// ---------------------------------------------------------------- events

/// events 表在 V0.1 沒有寫入者（SPEC §13）。空清單與 404 是**正確行為**。
#[tokio::test]
async fn events_endpoints_are_valid_even_with_no_writer() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let (status, body, _) = send(&api.app, get("/api/v1/events", &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["items"].is_array(), "要回合法的分頁結構：{body}");

    let (status, body, _) = send(
        &api.app,
        get(&format!("/api/v1/events/{}", Uuid::now_v7()), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        body["message"].as_str().unwrap().contains("SPEC §13"),
        "404 要說明「這是正常的」，否則會被當成故障查：{body}"
    );
}

// ---------------------------------------------------------------- raw

#[tokio::test]
async fn raw_metadata_and_body() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed");
    let connector = new_connector(source.id, false);
    stack.pg.put_connector(&connector).await.expect("seed");

    // --- UTF-8 ---
    let text = "漏洞公告：CVE-2026-0001";
    let key = format!("raw/e2e/{}", Uuid::now_v7());
    stack
        .s3
        .put(&key, text.as_bytes(), Some("text/plain"))
        .await
        .expect("put object");
    let evidence = new_raw_evidence(source.id, connector.id, &key, text.len() as i64);
    stack
        .pg
        .insert_raw_evidence(&evidence, &[])
        .await
        .expect("seed");

    // 預設只回 metadata。
    let (status, body, _) = send(
        &api.app,
        get(&format!("/api/v1/raw/{}", evidence.id), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["source_id"], source.id.to_string());
    assert_eq!(body["storage_path"], key);
    assert_eq!(
        body["collection_ids"],
        json!([]),
        "沒掛集合時 collection_ids 應是空陣列，不是缺欄：{body}"
    );
    assert_eq!(body["collection_ids_truncated"], false);
    assert!(
        body.get("body").is_none(),
        "沒要 body 就不該去物件儲存拉內容：{body}"
    );

    let (status, body, _) = send(
        &api.app,
        get(
            &format!("/api/v1/raw/{}?body=true", evidence.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["body"]["content_encoding"], "utf8");
    assert_eq!(body["body"]["content"], text);
    assert_eq!(body["body"]["bytes"], text.len());

    // --- 二進位 → base64 ---
    let binary: Vec<u8> = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0xff, 0xfe];
    let key = format!("raw/e2e/{}", Uuid::now_v7());
    stack
        .s3
        .put(&key, &binary, Some("image/png"))
        .await
        .expect("put object");
    let evidence = new_raw_evidence(source.id, connector.id, &key, binary.len() as i64);
    stack
        .pg
        .insert_raw_evidence(&evidence, &[])
        .await
        .expect("seed");

    let (status, body, _) = send(
        &api.app,
        get(
            &format!("/api/v1/raw/{}?body=true", evidence.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["body"]["content_encoding"], "base64");
    use base64::Engine;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(body["body"]["content"].as_str().unwrap())
        .expect("base64");
    assert_eq!(decoded, binary, "base64 解回來必須位元相同");

    // --- 超過上限 → 413（metadata 仍可取得）---
    let big = vec![b'x'; (MAX_BODY_BYTES as usize) + 1];
    let key = format!("raw/e2e/{}", Uuid::now_v7());
    stack.s3.put(&key, &big, None).await.expect("put object");
    let evidence = new_raw_evidence(source.id, connector.id, &key, big.len() as i64);
    stack
        .pg
        .insert_raw_evidence(&evidence, &[])
        .await
        .expect("seed");

    let (status, body, _) = send(
        &api.app,
        get(
            &format!("/api/v1/raw/{}?body=true", evidence.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("?body=true"),
        "413 要告訴使用者「metadata 還是拿得到」：{body}"
    );

    // content_length 是 NULL 的舊資料也要擋得住（改從實際長度判斷）。
    let key = format!("raw/e2e/{}", Uuid::now_v7());
    stack.s3.put(&key, &big, None).await.expect("put object");
    let mut evidence = new_raw_evidence(source.id, connector.id, &key, 0);
    evidence.content_length = None;
    stack
        .pg
        .insert_raw_evidence(&evidence, &[])
        .await
        .expect("seed");
    let (status, _, _) = send(
        &api.app,
        get(
            &format!("/api/v1/raw/{}?body=true", evidence.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "content_length 沒填也不能讓上限失效"
    );

    // --- 404 ---
    let (status, _, _) = send(
        &api.app,
        get(&format!("/api/v1/raw/{}", Uuid::now_v7()), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------- jobs retry

/// SPEC §31：operator 可以重試失敗的 job，動作要留稽核，viewer 不可以。
#[tokio::test]
async fn job_retry_only_from_failed_and_is_audited() {
    let stack = connect_stack().await;
    let producer = Arc::new(
        stack
            .topics
            .producer("core-api-e2e")
            .expect("Redpanda producer"),
    );
    let api = build_api(&stack, Some(producer));

    // 建一個 job（不 dispatch，避免依賴 broker 往返）。
    let (status, job, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/jobs",
            &api.operator,
            &json!({"type": "collect", "dispatch": false}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{job}");
    let id: Uuid = job["id"].as_str().unwrap().parse().unwrap();

    // queued 的 job 不能 retry → 409
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/jobs/{id}/retry"),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    // queued → running
    let (status, body, _) = send(
        &api.app,
        json_request(
            "POST",
            &format!("/api/v1/jobs/{id}/transition"),
            &api.operator,
            &json!({"status": "running"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // running 的 job 不能 retry → 409
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/jobs/{id}/retry"),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("failed"),
        "{body}"
    );

    // running → failed
    let (status, body, _) = send(
        &api.app,
        json_request(
            "POST",
            &format!("/api/v1/jobs/{id}/transition"),
            &api.operator,
            &json!({"status": "failed", "error": "e2e 故意失敗"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "failed");

    // viewer 不可以 retry → 403
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/jobs/{id}/retry"),
            &api.viewer,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    // operator retry → 200，狀態進 retrying、retry_count +1
    let (status, retried, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/jobs/{id}/retry"),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{retried}");
    assert_eq!(
        retried["status"], "retrying",
        "狀態機沒有 failed→queued；retry_count 是在進 retrying 時累加的：{retried}"
    );
    assert_eq!(retried["retry_count"], 1);

    // 稽核：SPEC §31「retry action is audited」。成功與被拒都要在，而且要有 IP。
    let retries: Vec<_> = api
        .audit
        .entries()
        .into_iter()
        .filter(|e| e.action == core_api::AUDIT_JOB_RETRY && e.resource_id == Some(id.to_string()))
        .collect();
    assert_eq!(retries.len(), 3, "兩次 409 + 一次成功都要留痕：{retries:?}");
    assert!(
        retries
            .iter()
            .all(|e| e.ip.as_deref() == Some("203.0.113.9"))
    );
    assert_eq!(retries.iter().filter(|e| e.outcome == "success").count(), 1);

    // 403 那次由 middleware 記 authz.denied（handler 根本沒被呼叫）。
    assert!(
        api.audit
            .entries()
            .iter()
            .any(|e| e.action == core_api::AUDIT_AUTHZ_DENIED),
        "viewer 被擋下來也要留痕（SPEC §31：read-only role cannot execute retry）"
    );

    // `?status=failed` 走 SQL 過濾。
    let (status, body, _) = send(
        &api.app,
        get("/api/v1/jobs?status=failed&limit=100", &api.operator),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|j| j["status"] == "failed"),
        "status 過濾回來的不可以有別的狀態：{body}"
    );
}

#[tokio::test]
async fn connector_reset_backoff_clears_error_count_and_is_audited() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let source = new_source(SourceType::Rss);
    stack.pg.put_source(&source).await.expect("seed source");
    // reset-backoff 不看 enabled；走 run_connector 也不看。打開且有排程會被 tick 撿走。
    let mut connector = new_connector(source.id, false);
    connector.schedule = Some("*/15 * * * *".into());
    connector.error_count = 4;
    connector.status = "error".into();
    connector.last_run = Some(Utc::now() - chrono::Duration::hours(1));
    connector.checkpoint = json!({"last_error": "e2e 故意失敗"});
    stack
        .pg
        .put_connector(&connector)
        .await
        .expect("seed connector");

    // viewer 不可以重設 → 403（middleware 擋，handler 不會寫 connector.backoff_reset）
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/ops/connectors/{}/reset-backoff", connector.id),
            &api.viewer,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    // 不存在 → 404
    let missing = Uuid::now_v7();
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/ops/connectors/{missing}/reset-backoff"),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("ops/connectors"),
        "404 要指出下一步：{body}"
    );

    // operator 重設 → 200，error_count=0、status=idle、backing_off=false
    let (status, health, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/ops/connectors/{}/reset-backoff", connector.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{health}");
    assert_eq!(health["id"], connector.id.to_string());
    assert_eq!(health["error_count"], 0);
    assert_eq!(health["status"], "idle");
    assert_eq!(health["backing_off"], false);
    assert_eq!(
        health["last_error"], "e2e 故意失敗",
        "不清 checkpoint.last_error"
    );

    let got = stack
        .pg
        .get_connector(connector.id)
        .await
        .expect("get")
        .expect("connector");
    assert_eq!(got.error_count, 0);
    assert_eq!(got.status, "idle");
    assert_eq!(
        got.checkpoint.get("last_error").and_then(|v| v.as_str()),
        Some("e2e 故意失敗")
    );

    let resets: Vec<_> = api
        .audit
        .entries()
        .into_iter()
        .filter(|e| {
            e.action == core_api::AUDIT_CONNECTOR_BACKOFF_RESET
                && e.resource_id == Some(connector.id.to_string())
        })
        .collect();
    assert_eq!(
        resets.len(),
        1,
        "成功那次要留痕；viewer 403 走 authz.denied：{resets:?}"
    );
    assert_eq!(resets[0].outcome, "success");
    assert_eq!(resets[0].ip.as_deref(), Some("203.0.113.9"));
    assert_eq!(resets[0].metadata["original_error_count"], 4);

    let rejected: Vec<_> = api
        .audit
        .entries()
        .into_iter()
        .filter(|e| e.action == core_api::AUDIT_CONNECTOR_BACKOFF_RESET && e.outcome == "rejected")
        .collect();
    assert_eq!(
        rejected.len(),
        1,
        "不存在的 id 也要留 rejected：{rejected:?}"
    );

    assert!(
        api.audit
            .entries()
            .iter()
            .any(|e| e.action == core_api::AUDIT_AUTHZ_DENIED),
        "viewer 被擋下來也要留痕"
    );
}

/// `POST /api/v1/graph/rebuild` 成功時要留稽核——`AUDIT_GRAPH_REBUILD` 在
/// `resources/graph.rs` 的成功與失敗分支都有發，但先前沒有任何測試斷言過
/// 成功那一分支真的寫進稽核表（`viewer_cannot_write_anything` 只驗到 403
/// 那條 rejected 分支）。
#[tokio::test]
async fn graph_rebuild_writes_success_audit() {
    let stack = connect_stack().await;
    let producer = Arc::new(
        stack
            .topics
            .producer("core-api-e2e-graph-rebuild")
            .expect("Redpanda producer"),
    );
    let api = build_api(&stack, Some(producer));

    let (status, job, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/graph/rebuild",
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{job}");
    assert_eq!(job["type"], "graph_rebuild");
    assert_eq!(job["status"], "queued");
    let job_id = job["id"].as_str().unwrap();

    let entry = api
        .audit
        .entries()
        .into_iter()
        .find(|e| {
            e.action == core_api::AUDIT_GRAPH_REBUILD && e.resource_id == Some(job_id.to_string())
        })
        .expect("graph.rebuild 稽核");
    assert_eq!(entry.outcome, "success");
    assert_eq!(entry.ip.as_deref(), Some("203.0.113.9"));
}

// ---------------------------------------------------------------- ops health

/// 把 Redis 指到一個沒有人在聽的埠：`/ops/health` 要回 503 並指出是 redis。
#[tokio::test]
async fn ops_health_reports_a_broken_redis() {
    let stack = connect_stack().await;

    let good = storage_redis::RedisKeyValueStore::connect(
        &required_env("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:16379".into()),
    )
    .expect("redis client");
    // 埠 1 沒有服務在聽。用真的 client 而不是假的檢查——這裡要驗的正是
    // 「連不上時我們回的是 down，而不是讓整個 endpoint 500 或卡住」。
    let broken = storage_redis::RedisKeyValueStore::connect("redis://127.0.0.1:1")
        .expect("redis client（連線是 lazy 的，建立本身不會失敗）");

    let api_ok = build_api_with_backends(
        &stack,
        None,
        vec![
            Arc::new(core_api::BackendCheck::new(
                "postgres",
                Arc::new(stack.pg.clone()),
            )),
            Arc::new(core_api::BackendCheck::new(
                "object_store",
                Arc::new(stack.s3.clone()),
            )),
            Arc::new(core_api::BackendCheck::new("redis", Arc::new(good))),
        ],
        Vec::new(),
        None,
        false,
        None,
    );
    let (status, body, _) = send(&api_ok.app, get("/api/v1/ops/health", &api_ok.viewer)).await;
    assert_eq!(status, StatusCode::OK, "全部活著時要 200：{body}");
    assert_eq!(body["healthy"], true, "{body}");

    let api_bad = build_api_with_backends(
        &stack,
        None,
        vec![
            Arc::new(core_api::BackendCheck::new(
                "postgres",
                Arc::new(stack.pg.clone()),
            )),
            Arc::new(core_api::BackendCheck::new("redis", Arc::new(broken))),
        ],
        Vec::new(),
        None,
        false,
        None,
    );
    let (status, body, _) = send(&api_bad.app, get("/api/v1/ops/health", &api_bad.viewer)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        body["unhealthy"],
        json!(["redis"]),
        "要指出是哪一個：{body}"
    );
    let postgres = body["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "postgres")
        .expect("postgres 檢查");
    assert_eq!(
        postgres["healthy"], true,
        "一個壞掉不該讓其他檢查也被標成壞的：{body}"
    );
}

/// 沒接 Neo4j 時 `/ops/graph` 回 503，訊息要指出是圖投影沒接上。
#[tokio::test]
async fn ops_graph_is_503_without_neo4j() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let (status, body, _) = send(&api.app, get("/api/v1/ops/graph", &api.viewer)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"], "unavailable");
    let message = body["message"].as_str().unwrap();
    assert!(
        message.contains("Neo4j") || message.contains("storage.graph"),
        "503 訊息要講下一步怎麼做：{body}"
    );
}

/// 真實 Neo4j：`/ops/graph` 回設定檔裡的投影名稱，rebuild.state 是合法值。
///
/// 不斷言成固定字串：這台機器可能已經跑過 Step 4／5 rebuild，
/// `state` 多半是 `completed`，那是環境現況不是這支測試該鎖死的東西。
#[tokio::test]
async fn ops_graph_reports_projection_status_from_neo4j() {
    load_workspace_dotenv();
    let uri = required_env("NEO4J_URI").expect("NEO4J_URI");
    let user = required_env("NEO4J_USER").expect("NEO4J_USER");
    let password = required_env("NEO4J_PASSWORD").expect("NEO4J_PASSWORD");
    assert!(
        uri.contains("127.0.0.1") || uri.contains("localhost"),
        "e2e 只連本機 Neo4j"
    );
    let neo4j = storage_neo4j::Neo4jStore::connect(&uri, &user, &password, 5)
        .await
        .expect("連 Neo4j");
    let projection = core_config::GraphWorkerSection::default().projection;
    let graph_projection = Arc::new(core_api::GraphProjectionState {
        store: Arc::new(neo4j) as Arc<dyn storage_core::ProjectionStore + Send + Sync>,
        projection: projection.clone(),
        counts: None,
        source: None,
    });

    let stack = connect_stack().await;
    let api = build_api_with_backends(
        &stack,
        None,
        Vec::new(),
        Vec::new(),
        Some(graph_projection),
        false,
        None,
    );
    let (status, body, _) = send(&api.app, get("/api/v1/ops/graph", &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["projection"], projection, "{body}");
    let state = body["rebuild"]["state"]
        .as_str()
        .expect("rebuild.state 是字串");
    assert!(
        matches!(state, "idle" | "running" | "completed" | "failed"),
        "rebuild.state 必須是 RebuildState 的合法值，實際是 {state}：{body}"
    );
    assert!(body["rebuild"]["written"].is_number(), "{body}");
    assert!(body["lag"].is_object(), "{body}");
    // counts 沒接（counts/source = None）：不 503，counts null 並附原因。
    assert!(body["counts"].is_null(), "{body}");
    assert!(
        body["counts_error"]
            .as_str()
            .is_some_and(|m| m.contains("未接上")),
        "{body}"
    );
}

/// 真實 Neo4j ＋ 一次性 PG：`counts` 欄位齊全。值不斷言——開發 Neo4j 與其他測試共用
/// （storage-neo4j conformance 會 wipe），同時跑時數字會變；值的正確性由下一支（mock 圖）驗。
#[tokio::test]
async fn ops_graph_counts_fields_present_with_real_neo4j() {
    load_workspace_dotenv();
    let uri = required_env("NEO4J_URI").expect("NEO4J_URI");
    let user = required_env("NEO4J_USER").expect("NEO4J_USER");
    let password = required_env("NEO4J_PASSWORD").expect("NEO4J_PASSWORD");
    assert!(uri.contains("127.0.0.1") || uri.contains("localhost"));
    let neo4j = storage_neo4j::Neo4jStore::connect(&uri, &user, &password, 2)
        .await
        .expect("連 Neo4j");
    let stack = connect_stack().await;
    let graph_projection = Arc::new(core_api::GraphProjectionState {
        store: Arc::new(neo4j.clone()) as Arc<dyn storage_core::ProjectionStore + Send + Sync>,
        projection: core_config::GraphWorkerSection::default().projection,
        counts: Some(Arc::new(neo4j)),
        source: Some(Arc::new(stack.pg.clone())),
    });
    let api = build_api_with_backends(
        &stack,
        None,
        Vec::new(),
        Vec::new(),
        Some(graph_projection),
        false,
        None,
    );
    let (status, body, _) = send(&api.app, get("/api/v1/ops/graph", &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["counts_error"].is_null(), "{body}");
    let counts = &body["counts"];
    for key in ["entity_nodes", "relationship_edges", "cooccurrence_edges"] {
        for f in ["pg", "neo4j", "diff"] {
            assert!(counts[key][f].is_number(), "缺 counts.{key}.{f}：{body}");
        }
    }
    assert!(
        counts["relationship_edges"]["pg_touching_merged"].is_u64(),
        "{body}"
    );
    for f in [
        "pg_pairs_total",
        "pg_merged_endpoint",
        "pg_missing_endpoint",
    ] {
        assert!(counts["cooccurrence_edges"][f].is_u64(), "缺 {f}：{body}");
    }
    assert!(counts["in_sync"].is_boolean(), "{body}");
}

/// 計數值的正確性：一次性 PG ＋ 記憶體圖（不碰共用的開發 Neo4j）。
///
/// PG：E→E relationship 1 條、Document→Entity 1 條（不算）、可上圖共現 1 對、一端已合併的共現 1 對。
/// 圖：故意漏掉共現邊、多一個節點 → diff 要指出「圖上少 1 條共現、多 1 個節點」。
#[tokio::test]
async fn ops_graph_counts_reconcile_pg_against_graph() {
    use storage_core::{ChunkEntityStore, GraphStore};
    let stack = connect_stack().await;
    let e = |n: &str| new_entity(EntityType::Organization, n, n);
    let (a, b, c) = (e("cnt-a"), e("cnt-b"), e("cnt-c"));
    let survivor = e("cnt-survivor");
    let mut merged = e("cnt-merged");
    for ent in [&a, &b, &c, &survivor, &merged] {
        stack.pg.put_entity(ent).await.unwrap();
    }
    let rel = |s: Uuid, t: Uuid, ty| Relationship {
        id: Uuid::now_v7(),
        source_object_id: s,
        relationship_type: ty,
        target_object_id: t,
        confidence: 0.8,
        first_seen: Utc::now(),
        last_seen: Utc::now(),
        evidence_count: 1,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    stack
        .pg
        .put_relationship(&rel(a.id, b.id, RelationshipType::AssociatedWith))
        .await
        .unwrap();
    let doc = new_document(DocumentType::Article, None);
    stack.pg.put_document(&doc).await.unwrap();
    stack
        .pg
        .put_relationship(&rel(doc.id, a.id, RelationshipType::Mentions))
        .await
        .unwrap();
    // 共現：b-c（可上圖）、a-merged（之後合併）。同一份文件同一段。
    let chunk = Uuid::now_v7();
    let ents = [a.id, b.id, c.id, merged.id];
    let mapping = storage_core::DocumentMapping {
        document_id: doc.id,
        entities: ents
            .iter()
            .enumerate()
            .map(|(i, id)| storage_core::ChunkEntity {
                chunk_id: chunk,
                document_id: doc.id,
                entity_id: *id,
                source: storage_core::ChunkEntitySource::Extraction,
                mention_count: 1,
                first_char: u32::try_from(i).unwrap(),
            })
            .collect(),
        pairs: [
            storage_core::EntityPair::new(b.id, c.id).unwrap(),
            storage_core::EntityPair::new(a.id, merged.id).unwrap(),
        ]
        .into_iter()
        .collect(),
        state: storage_core::MappingState {
            chunk_strategy: "fixed".into(),
            chunk_strategy_version: 1,
            chunk_ids_hash: "e2e".into(),
            extractor_version: "e2e".into(),
            mapper_version: 1,
            skipped_chunks: 0,
            mapped_at: Utc::now(),
        },
    };
    stack.pg.replace_document_mapping(&mapping).await.unwrap();
    merged.merged_into = Some(survivor.id);
    stack.pg.put_entity(&merged).await.unwrap();

    // 圖：a、b 與 a→b 邊（對的），外加一個 PG 不會投影的孤立節點；共現邊故意沒寫。
    let graph = Arc::new(storage_core::mock::MockGraphStore::new());
    for (ent, ty) in [
        (&a, "organization"),
        (&b, "organization"),
        (&survivor, "organization"),
    ] {
        graph
            .upsert_node(&storage_core::GraphNode {
                entity_id: ent.id,
                entity_type: ty.into(),
                display_name: ent.name.clone(),
                attributes: json!({}),
            })
            .await
            .unwrap();
    }
    graph
        .upsert_edge(&storage_core::GraphEdge {
            relationship_id: Uuid::now_v7(),
            source: a.id,
            target: b.id,
            relationship_type: "associated_with".into(),
            confidence: 0.8,
            first_seen: Utc::now(),
            last_seen: Utc::now(),
            document_count: None,
        })
        .await
        .unwrap();

    let graph_projection = Arc::new(core_api::GraphProjectionState {
        store: graph.clone() as Arc<dyn storage_core::ProjectionStore + Send + Sync>,
        projection: "osint-graph-e2e".into(),
        counts: Some(graph.clone()),
        source: Some(Arc::new(stack.pg.clone())),
    });
    let api = build_api_with_backends(
        &stack,
        None,
        Vec::new(),
        Vec::new(),
        Some(graph_projection),
        false,
        None,
    );
    let (status, body, _) = send(&api.app, get("/api/v1/ops/graph", &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let counts = &body["counts"];
    assert_eq!(
        counts["relationship_edges"],
        json!({"pg": 1, "neo4j": 1, "diff": 0, "pg_touching_merged": 0}),
        "Document→Entity 不算：{body}"
    );
    assert_eq!(
        counts["cooccurrence_edges"],
        json!({
            "pg": 1, "neo4j": 0, "diff": -1,
            "pg_pairs_total": 2, "pg_merged_endpoint": 1, "pg_missing_endpoint": 0
        }),
        "一端已合併那對不算應上圖；圖上少 b-c：{body}"
    );
    // PG 應有節點 = {a, b}（relationship）∪ {b, c}（可上圖共現）= 3；圖上 a、b、survivor = 3，
    // 數字相同但成員不同——計數只能看出量，看不出成員（文件有寫這個限制）。
    assert_eq!(
        counts["entity_nodes"],
        json!({"pg": 3, "neo4j": 3, "diff": 0}),
        "{body}"
    );
    assert_eq!(counts["in_sync"], false, "{body}");
    assert!(body["counts_error"].is_null(), "{body}");
}

/// `/ops/chunks`：PG 段落數對 OpenSearch 段落向量數。用一次性 index，只寫一筆向量，
/// 斷言差值算對；沒接上時回 503。
#[tokio::test]
async fn ops_chunks_reconciles_pg_chunks_against_vector_index() {
    use storage_core::{ChunkStore, SearchStore};
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let (status, body, _) = send(&api.app, get("/api/v1/ops/chunks", &api.viewer)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("OpenSearch"),
        "{body}"
    );

    let url = required_env("OPENSEARCH_URL").expect("OPENSEARCH_URL");
    storage_core::conformance::verify_not_opencti_search(&url).expect("埠隔離");
    let os = storage_opensearch::OpenSearchStore::connect(&url)
        .expect("os")
        .with_refresh_on_write(true);
    let index = format!("osint-chunks-e2e-ops-{}", Uuid::now_v7().simple());

    let doc = new_document(DocumentType::Article, None);
    stack.pg.put_document(&doc).await.unwrap();
    let chunks: Vec<storage_core::DocumentChunk> = (0..3)
        .map(|seq| storage_core::DocumentChunk {
            id: storage_core::chunk_id(doc.id, "fixed", 1, seq),
            document_id: doc.id,
            seq,
            start_char: seq * 2,
            end_char: seq * 2 + 2,
            text: "段落".into(),
            header: None,
            token_count: 2,
            strategy: "fixed".into(),
            strategy_version: 1,
            simhash: None,
            group_id: None,
            created_at: Utc::now(),
        })
        .collect();
    stack
        .pg
        .replace_document_chunks(doc.id, &chunks)
        .await
        .unwrap();
    os.bulk_index(vec![storage_core::SearchDocument {
        index: index.clone(),
        id: chunks[0].id.to_string(),
        body: json!({"document_id": doc.id}),
    }])
    .await
    .unwrap();

    let api = build_api_with_backends(
        &stack,
        None,
        Vec::new(),
        Vec::new(),
        None,
        false,
        Some(Arc::new(core_api::ChunkOpsState {
            store: Arc::new(stack.pg.clone()),
            search: os.clone(),
            index: index.clone(),
        })),
    );
    let (status, body, _) = send(&api.app, get("/api/v1/ops/chunks", &api.viewer)).await;
    let _ = os.delete_index(&index).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["index"], index);
    // 一次性 DB：只有這份文件的三段。
    assert_eq!(body["chunks"], 3, "{body}");
    assert_eq!(body["chunked_documents"], 1, "{body}");
    assert_eq!(body["vectors"], 1, "{body}");
    assert_eq!(body["missing_vectors"], 2, "{body}");
    assert_eq!(body["extra_vectors"], 0, "{body}");
    assert_eq!(body["in_sync"], false, "{body}");
}

/// `/ops/cooccurrence`：沒接 store 時 503；接上後 200 並含 `CooccurrenceStats` 全部欄位。
/// 一次性 DB：寫一份「有段落＋有 entity_extracted claim、未對應」的文件，`unmapped_ready_documents` 應為 1。
#[tokio::test]
async fn ops_cooccurrence_returns_all_stats_fields() {
    use storage_core::ChunkStore;
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let (status, body, _) = send(&api.app, get("/api/v1/ops/cooccurrence", &api.viewer)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("PostgreSQL"),
        "{body}"
    );

    let doc = new_document(DocumentType::Article, None);
    stack.pg.put_document(&doc).await.unwrap();
    stack
        .pg
        .replace_document_chunks(
            doc.id,
            &[storage_core::DocumentChunk {
                id: storage_core::chunk_id(doc.id, "fixed", 1, 0),
                document_id: doc.id,
                seq: 0,
                start_char: 0,
                end_char: 2,
                text: "段落".into(),
                header: None,
                token_count: 2,
                strategy: "fixed".into(),
                strategy_version: 1,
                simhash: None,
                group_id: None,
                created_at: Utc::now(),
            }],
        )
        .await
        .unwrap();
    stack
        .pg
        .put_provenance(&core_model::Provenance {
            id: Uuid::now_v7(),
            subject_id: doc.id,
            action: "entity_extracted".into(),
            parent_id: None,
            raw_evidence_id: None,
            processor: "entity-worker".into(),
            processor_version: "e2e".into(),
            timestamp: Utc::now(),
            metadata: json!({}),
        })
        .await
        .unwrap();

    let api = build_api_full(
        &stack,
        None,
        Vec::new(),
        Vec::new(),
        None,
        false,
        None,
        Some(Arc::new(core_api::CooccurrenceOpsState {
            store: Arc::new(stack.pg.clone()),
        })),
    );
    let (status, body, _) = send(&api.app, get("/api/v1/ops/cooccurrence", &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for field in [
        "mapped_documents",
        "chunk_entities",
        "pairs",
        "orphan_chunk_entities",
        "skipped_chunks",
        "merged_entity_refs",
        "unmapped_ready_documents",
    ] {
        assert!(body[field].is_u64(), "缺欄位 {field}：{body}");
    }
    assert_eq!(body["unmapped_ready_documents"], 1, "{body}");
    assert_eq!(body["mapped_documents"], 0, "{body}");
}

// ---------------------------------------------------------------- resolve / merge

fn new_entity(entity_type: EntityType, name: &str, normalized_name: &str) -> Entity {
    let now = Utc::now();
    Entity {
        id: Uuid::now_v7(),
        entity_type,
        name: name.into(),
        normalized_name: normalized_name.into(),
        description: None,
        confidence: 0.8,
        first_seen: now,
        last_seen: now,
        merged_into: None,
        attributes: json!({}),
    }
}

/// 跨 type 同名 → `POST /entities/{id}/resolve` 產出 `normalized_name` 候選，
/// `GET /entities/{id}/resolution-candidates` 查得到同一筆。
#[tokio::test]
async fn resolve_entity_hits_normalized_name() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let token = Uuid::now_v7().simple().to_string();
    let name = format!("acme-{token}");
    let person = new_entity(EntityType::Person, &name, &name);
    let org = new_entity(EntityType::Organization, &name, &name);
    stack.pg.put_entity(&person).await.expect("seed person");
    stack.pg.put_entity(&org).await.expect("seed org");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/entities/{}/resolve", person.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let candidates = body.as_array().expect("resolve 回陣列");
    let hit = candidates.iter().find(|c| {
        c["method"] == "normalized_name"
            && (c["entity_a_id"] == person.id.to_string()
                || c["entity_b_id"] == person.id.to_string())
            && (c["entity_a_id"] == org.id.to_string() || c["entity_b_id"] == org.id.to_string())
    });
    assert!(
        hit.is_some(),
        "應含跨 type 同名的 normalized_name 候選：{body}"
    );
    let candidate_id: Uuid = hit.unwrap()["id"].as_str().unwrap().parse().unwrap();

    let listed = find_by_cursor(
        &api.app,
        &api.viewer,
        &format!("/api/v1/entities/{}/resolution-candidates", person.id),
        candidate_id,
    )
    .await;
    assert!(
        listed.is_some(),
        "GET resolution-candidates 應查得到剛 resolve 寫入的候選"
    );
}

/// 同 type merge 成功：survivor 吃到 alias／identifier，merged 被標 `merged_into`。
#[tokio::test]
async fn merge_entities_absorbs_alias_and_identifier() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let run = Uuid::now_v7().simple().to_string();
    let survivor = new_entity(
        EntityType::Person,
        &format!("survivor-{run}"),
        &format!("survivor-{run}"),
    );
    let merged = new_entity(
        EntityType::Person,
        &format!("merged-{run}"),
        &format!("merged-{run}"),
    );
    stack.pg.put_entity(&survivor).await.expect("seed survivor");
    stack.pg.put_entity(&merged).await.expect("seed merged");

    let now = Utc::now();
    stack
        .pg
        .put_entity_alias(&EntityAlias {
            id: Uuid::now_v7(),
            entity_id: merged.id,
            alias: format!("aka-{run}"),
            alias_type: "aka".into(),
            source_id: None,
            confidence: 0.7,
            first_seen: now,
            last_seen: now,
        })
        .await
        .expect("seed alias");
    stack
        .pg
        .put_entity_identifier(&EntityIdentifier {
            id: Uuid::now_v7(),
            entity_id: merged.id,
            namespace: format!("e2e-{run}"),
            value: format!("id-{run}"),
            normalized_value: format!("id-{run}"),
            confidence: 0.9,
            source_id: None,
            first_seen: now,
            last_seen: now,
        })
        .await
        .expect("seed identifier");

    let (status, history, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/entities/merge",
            &api.operator,
            &json!({
                "survivor_id": survivor.id,
                "merged_id": merged.id,
                "reason": "e2e 確認是同一個人",
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{history}");
    assert_eq!(history["survivor_id"], survivor.id.to_string());
    assert_eq!(history["merged_id"], merged.id.to_string());
    let history_id: Uuid = history["id"].as_str().unwrap().parse().unwrap();

    let aliases = stack
        .pg
        .list_entity_aliases_by_entity(survivor.id, 100)
        .await
        .expect("list aliases");
    assert!(
        aliases.iter().any(|a| a.alias == format!("aka-{run}")),
        "survivor 應吃到 merged 的 alias：{aliases:?}"
    );
    let identifiers = stack
        .pg
        .list_entity_identifiers_by_entity(survivor.id, 100)
        .await
        .expect("list identifiers");
    assert!(
        identifiers
            .iter()
            .any(|i| i.normalized_value == format!("id-{run}")),
        "survivor 應吃到 merged 的 identifier：{identifiers:?}"
    );

    let (status, detail, _) = send(
        &api.app,
        get(&format!("/api/v1/entities/{}", merged.id), &api.viewer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["merged_into"], survivor.id.to_string());

    let (status, listed, _) = send(
        &api.app,
        get(
            &format!("/api/v1/entities/{}/merge-history", survivor.id),
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["id"] == history_id.to_string()),
        "GET merge-history 應含剛寫入的歷史：{listed}"
    );

    let entry = api
        .audit
        .entries()
        .into_iter()
        .find(|e| {
            e.action == core_api::AUDIT_ENTITY_MERGE
                && e.resource_id == Some(history_id.to_string())
        })
        .expect("entity.merge 稽核");
    assert_eq!(entry.outcome, "success");
    assert_eq!(entry.ip.as_deref(), Some("203.0.113.9"));
}

#[tokio::test]
async fn merge_rejects_type_mismatch_and_empty_reason() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let run = Uuid::now_v7().simple().to_string();
    let person = new_entity(EntityType::Person, &format!("p-{run}"), &format!("p-{run}"));
    let org = new_entity(
        EntityType::Organization,
        &format!("o-{run}"),
        &format!("o-{run}"),
    );
    stack.pg.put_entity(&person).await.expect("seed person");
    stack.pg.put_entity(&org).await.expect("seed org");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/entities/merge",
            &api.operator,
            &json!({
                "survivor_id": person.id,
                "merged_id": org.id,
                "reason": "型別不同不該過",
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/entities/merge",
            &api.operator,
            &json!({
                "survivor_id": person.id,
                "merged_id": org.id,
                "reason": "   ",
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["message"].as_str().unwrap_or("").contains("reason"),
        "空 reason 的訊息要指出是 reason：{body}"
    );
}

#[tokio::test]
async fn undo_merge_twice_is_409() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let run = Uuid::now_v7().simple().to_string();
    let survivor = new_entity(
        EntityType::Domain,
        &format!("surv-{run}"),
        &format!("surv-{run}"),
    );
    let merged = new_entity(
        EntityType::Domain,
        &format!("src-{run}"),
        &format!("src-{run}"),
    );
    stack.pg.put_entity(&survivor).await.expect("seed survivor");
    stack.pg.put_entity(&merged).await.expect("seed merged");

    let (status, history, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/entities/merge",
            &api.operator,
            &json!({
                "survivor_id": survivor.id,
                "merged_id": merged.id,
                "reason": "e2e undo",
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{history}");
    let history_id = history["id"].as_str().unwrap();

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/merge-history/{history_id}/undo"),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/merge-history/{history_id}/undo"),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
}

#[tokio::test]
async fn viewer_cannot_resolve_or_merge() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let id = Uuid::now_v7();

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/entities/{id}/resolve"),
            &api.viewer,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/entities/merge",
            &api.viewer,
            &json!({
                "survivor_id": id,
                "merged_id": Uuid::now_v7(),
                "reason": "viewer 不該過",
            }),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

fn seed_exact_identifier_candidate(
    owner: Uuid,
    conflicting: Uuid,
    run: &str,
) -> (EntityIdentifier, ResolutionCandidate) {
    let now = Utc::now();
    let identifier = EntityIdentifier {
        id: Uuid::now_v7(),
        entity_id: owner,
        namespace: format!("e2e-auto-{run}"),
        value: format!("id-{run}"),
        normalized_value: format!("id-{run}"),
        confidence: 0.9,
        source_id: None,
        first_seen: now,
        last_seen: now,
    };
    let candidate =
        resolver::resolution_candidate_from_identifier_conflict(&identifier, conflicting);
    (identifier, candidate)
}

/// ADR-012：預先寫入 `exact_identifier` Pending 候選後，`POST /resolve`
/// 在 `auto_approval.enabled=true` 時走高信心路徑自動 merge。
///
/// `resolve_entity` 自己的掃描方法分數上限 0.55，永遠碰不到預設
/// `auto_confirm_score=0.95`。這支測的是 handler 另外撈完整 Pending
/// 集合那一步——沒撈到的話自動核准永遠不會觸發。
#[tokio::test]
async fn resolve_auto_confirms_preseeded_exact_identifier() {
    let stack = connect_stack().await;
    let api = build_api_with_auto_approval(&stack);

    let run = Uuid::now_v7().simple().to_string();
    let survivor = new_entity(
        EntityType::Person,
        &format!("auto-surv-{run}"),
        &format!("auto-surv-{run}"),
    );
    let merged = new_entity(
        EntityType::Person,
        &format!("auto-merged-{run}"),
        &format!("auto-merged-{run}"),
    );
    stack.pg.put_entity(&survivor).await.expect("seed survivor");
    stack.pg.put_entity(&merged).await.expect("seed merged");

    let (identifier, candidate) = seed_exact_identifier_candidate(survivor.id, merged.id, &run);
    stack
        .pg
        .put_entity_identifier(&identifier)
        .await
        .expect("seed identifier");
    stack
        .pg
        .put_resolution_candidate(&candidate)
        .await
        .expect("seed exact_identifier candidate");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/entities/{}/resolve", survivor.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let got_merged = stack
        .pg
        .get_entity(merged.id)
        .await
        .expect("get merged")
        .expect("merged 仍存在");
    assert_eq!(
        got_merged.merged_into,
        Some(survivor.id),
        "高信心自動核准應把 merged 指回 survivor"
    );

    let history = stack
        .pg
        .list_merge_history_by_entity(survivor.id, 100)
        .await
        .expect("list merge history");
    let auto = history
        .iter()
        .find(|h| h.operator == "resolver:auto_confirm")
        .unwrap_or_else(|| {
            panic!("應有 resolver:auto_confirm 的 merge_history，實際：{history:?}")
        });
    assert_eq!(auto.survivor_id, survivor.id);
    assert_eq!(auto.merged_id, merged.id);

    let listed = find_by_cursor(
        &api.app,
        &api.viewer,
        &format!("/api/v1/entities/{}/resolution-candidates", survivor.id),
        candidate.id,
    )
    .await
    .expect("GET resolution-candidates 應查得到預先寫入的候選");
    assert_eq!(
        listed["status"], "auto_confirmed",
        "自動核准後候選應標 AutoConfirmed：{listed}"
    );

    let entry = api
        .audit
        .entries()
        .into_iter()
        .find(|e| {
            e.action == core_api::AUDIT_ENTITY_RESOLVE
                && e.resource_id == Some(survivor.id.to_string())
                && e.outcome == "success"
        })
        .expect("entity.resolve 成功稽核");
    let pairs = entry.metadata["auto_merged_pairs"]
        .as_u64()
        .expect("稽核 metadata 應含 auto_merged_pairs");
    assert!(
        pairs >= 1,
        "高信心路徑應至少自動 merge 一對，實際 metadata={}",
        entry.metadata
    );
    let history_ids = entry.metadata["auto_merged_history_ids"]
        .as_array()
        .expect("稽核 metadata 應含 auto_merged_history_ids");
    assert!(
        history_ids
            .iter()
            .any(|id| id.as_str() == Some(&auto.id.to_string())),
        "稽核應帶上剛寫入的 merge_history id：{}",
        entry.metadata
    );
}

/// ADR-012：功能關閉時行為與 Step 4 之前完全一致——預先寫入的高信心
/// 候選維持 Pending，沒有 merge。
#[tokio::test]
async fn resolve_leaves_preseeded_candidate_pending_when_auto_approval_disabled() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);

    let run = Uuid::now_v7().simple().to_string();
    let survivor = new_entity(
        EntityType::Person,
        &format!("off-surv-{run}"),
        &format!("off-surv-{run}"),
    );
    let merged = new_entity(
        EntityType::Person,
        &format!("off-merged-{run}"),
        &format!("off-merged-{run}"),
    );
    stack.pg.put_entity(&survivor).await.expect("seed survivor");
    stack.pg.put_entity(&merged).await.expect("seed merged");

    let (identifier, candidate) = seed_exact_identifier_candidate(survivor.id, merged.id, &run);
    stack
        .pg
        .put_entity_identifier(&identifier)
        .await
        .expect("seed identifier");
    stack
        .pg
        .put_resolution_candidate(&candidate)
        .await
        .expect("seed exact_identifier candidate");

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/entities/{}/resolve", survivor.id),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let still = stack
        .pg
        .get_entity(merged.id)
        .await
        .expect("get merged")
        .expect("merged 仍存在");
    assert!(still.merged_into.is_none(), "關閉自動核准時不該 merge");

    let history = stack
        .pg
        .list_merge_history_by_entity(survivor.id, 100)
        .await
        .expect("list merge history");
    assert!(
        history
            .iter()
            .all(|h| h.operator != "resolver:auto_confirm"),
        "關閉時不該出現自動核准的 merge_history：{history:?}"
    );

    let listed = find_by_cursor(
        &api.app,
        &api.viewer,
        &format!("/api/v1/entities/{}/resolution-candidates", survivor.id),
        candidate.id,
    )
    .await
    .expect("GET resolution-candidates 應查得到預先寫入的候選");
    assert_eq!(
        listed["status"], "pending",
        "關閉自動核准時候選應維持 Pending：{listed}"
    );

    let entry = api
        .audit
        .entries()
        .into_iter()
        .find(|e| {
            e.action == core_api::AUDIT_ENTITY_RESOLVE
                && e.resource_id == Some(survivor.id.to_string())
                && e.outcome == "success"
        })
        .expect("entity.resolve 成功稽核");
    assert_eq!(
        entry.metadata["auto_merged_pairs"].as_u64(),
        Some(0),
        "關閉路徑的稽核 auto_merged_pairs 應為 0：{}",
        entry.metadata
    );
}

// ---------------------------------------------------------------- ADR-018 M-a

/// 寫一對同 type 的 Entity 與一筆 pending 候選（`alias`），回 (a, b, candidate)。
async fn seed_review_pair(stack: &Stack, tag: &str) -> (Entity, Entity, ResolutionCandidate) {
    let run = Uuid::now_v7().simple().to_string();
    let a = new_entity(
        EntityType::Organization,
        &format!("{tag}-a-{run}"),
        &format!("{tag}-a-{run}"),
    );
    let b = new_entity(
        EntityType::Organization,
        &format!("{tag}-b-{run}"),
        &format!("{tag}-b-{run}"),
    );
    stack.pg.put_entity(&a).await.expect("seed a");
    stack.pg.put_entity(&b).await.expect("seed b");
    let (entity_a_id, entity_b_id) = ResolutionCandidate::ordered_pair(a.id, b.id);
    let candidate = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id,
        entity_b_id,
        score: 0.55,
        method: "alias".into(),
        evidence: json!({"e2e": tag}),
        status: core_model::ResolutionStatus::Pending,
        created_at: Utc::now(),
        reviewed_at: None,
    };
    stack
        .pg
        .upsert_resolution_candidate(&candidate)
        .await
        .expect("seed candidate");
    (a, b, candidate)
}

/// 全域待審佇列：status／method 過濾、viewer 可讀。
#[tokio::test]
async fn global_resolution_candidates_filters_by_status_and_method() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let (_, _, candidate) = seed_review_pair(&stack, "queue").await;

    let hit = find_by_cursor(
        &api.app,
        &api.viewer,
        "/api/v1/resolution-candidates?status=pending&method=alias",
        candidate.id,
    )
    .await
    .expect("pending＋alias 應查得到");
    assert_eq!(hit["method"], "alias");
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/resolution-candidates?method=domain",
            candidate.id,
        )
        .await
        .is_none(),
        "method=domain 不該回 alias 候選"
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/resolution-candidates?status=rejected",
            candidate.id,
        )
        .await
        .is_none(),
        "status=rejected 不該回 pending 候選"
    );
}

/// reject：Pending → Rejected、寫稽核；再 reject／approve → 409。
#[tokio::test]
async fn reject_resolution_candidate_then_conflict() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let (a, _, candidate) = seed_review_pair(&stack, "reject").await;
    let uri = format!("/api/v1/resolution-candidates/{}/reject", candidate.id);

    // viewer 不行。
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request("POST", &uri, &api.viewer, &json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &uri,
            &api.operator,
            &json!({"reason": "不同組織，只是同名"}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "rejected");
    assert!(body["reviewed_at"].is_string());

    let entry = api
        .audit
        .entries()
        .into_iter()
        .find(|e| {
            e.action == core_api::AUDIT_RESOLUTION_CANDIDATE_REJECT
                && e.resource_id == Some(candidate.id.to_string())
                && e.outcome == "success"
        })
        .expect("reject 成功稽核");
    assert_eq!(entry.metadata["reason"], "不同組織，只是同名");

    // 已 Rejected：再 reject → 409、approve → 409。
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request("POST", &uri, &api.operator, &json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/resolution-candidates/{}/approve", candidate.id),
            &api.operator,
            &json!({"survivor_id": a.id}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 重跑寫入（upsert）不能把 Rejected 打回 Pending。
    let rerun = ResolutionCandidate {
        id: Uuid::now_v7(),
        score: 0.99,
        ..candidate.clone()
    };
    let stored = stack
        .pg
        .upsert_resolution_candidate(&rerun)
        .await
        .expect("rerun");
    assert_eq!(stored.id, candidate.id);
    assert_eq!(stored.status, core_model::ResolutionStatus::Rejected);
    assert_eq!(stored.score, 0.55);

    // 不存在 → 404。
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/resolution-candidates/{}/reject", Uuid::now_v7()),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// approve：執行 merge＋候選 Confirmed＋同一對其他 method 的 pending 一起結案。
#[tokio::test]
async fn approve_resolution_candidate_merges_and_confirms() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let (a, b, candidate) = seed_review_pair(&stack, "approve").await;
    // 同一對另一個 method 的 pending。
    let sibling = ResolutionCandidate {
        id: Uuid::now_v7(),
        method: "domain".into(),
        ..candidate.clone()
    };
    stack
        .pg
        .upsert_resolution_candidate(&sibling)
        .await
        .expect("sibling");
    let uri = format!("/api/v1/resolution-candidates/{}/approve", candidate.id);

    // survivor 不是任一端 → 400，候選維持 Pending。
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &uri,
            &api.operator,
            &json!({"survivor_id": Uuid::now_v7()}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &uri,
            &api.operator,
            &json!({"survivor_id": b.id, "reason": "官方網域相同"}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["candidate"]["status"], "confirmed");
    assert_eq!(body["merge_history"]["survivor_id"], b.id.to_string());
    assert_eq!(body["merge_history"]["merged_id"], a.id.to_string());
    assert_eq!(body["merge_history"]["operator"], "e2e-operator");
    assert_eq!(body["merge_history"]["reason"], "官方網域相同");

    let loser = stack.pg.get_entity(a.id).await.unwrap().unwrap();
    assert_eq!(loser.merged_into, Some(b.id));
    let sib = stack
        .pg
        .get_resolution_candidate(sibling.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sib.status, core_model::ResolutionStatus::Confirmed);

    assert!(api.audit.entries().into_iter().any(|e| {
        e.action == core_api::AUDIT_RESOLUTION_CANDIDATE_APPROVE
            && e.resource_id == Some(candidate.id.to_string())
            && e.outcome == "success"
    }));

    // 再 approve → 409。
    let (status, _, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &uri,
            &api.operator,
            &json!({"survivor_id": b.id}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

/// approve 時 merge 失敗（跨 type）→ 400，候選維持 Pending、沒有 merge。
#[tokio::test]
async fn approve_resolution_candidate_merge_failure_keeps_pending() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let run = Uuid::now_v7().simple().to_string();
    let person = new_entity(
        EntityType::Person,
        &format!("xt-p-{run}"),
        &format!("xt-p-{run}"),
    );
    let org = new_entity(
        EntityType::Organization,
        &format!("xt-o-{run}"),
        &format!("xt-o-{run}"),
    );
    stack.pg.put_entity(&person).await.unwrap();
    stack.pg.put_entity(&org).await.unwrap();
    let (entity_a_id, entity_b_id) = ResolutionCandidate::ordered_pair(person.id, org.id);
    let candidate = ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id,
        entity_b_id,
        score: 0.4,
        method: "normalized_name".into(),
        evidence: json!({}),
        status: core_model::ResolutionStatus::Pending,
        created_at: Utc::now(),
        reviewed_at: None,
    };
    stack
        .pg
        .upsert_resolution_candidate(&candidate)
        .await
        .unwrap();
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/resolution-candidates/{}/approve", candidate.id),
            &api.operator,
            &json!({"survivor_id": person.id}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let still = stack
        .pg
        .get_resolution_candidate(candidate.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still.status, core_model::ResolutionStatus::Pending);
    assert!(
        stack
            .pg
            .get_entity(org.id)
            .await
            .unwrap()
            .unwrap()
            .merged_into
            .is_none()
    );
}

/// 手動 merge（POST /entities/merge）同步把這一對的 pending 候選設 Confirmed。
#[tokio::test]
async fn manual_merge_endpoint_confirms_pair_candidates() {
    let stack = connect_stack().await;
    let api = build_api(&stack, None);
    let (a, b, candidate) = seed_review_pair(&stack, "manual").await;
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            "/api/v1/entities/merge",
            &api.operator,
            &json!({"survivor_id": a.id, "merged_id": b.id, "reason": "e2e"}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let got = stack
        .pg
        .get_resolution_candidate(candidate.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.status, core_model::ResolutionStatus::Confirmed);
}

// ---------------------------------------------------------------- ADR-018 M-c：名單方法
//
// 每支測試一個一次性 DB（`connect_stack`），所以這裡可以直接用 ATT&CK 的真實名稱
// （`APT28`、`Thrip`…）而不必加 run 專屬字尾——名單方法比的正是名稱原文，加字尾就比不到了。

const RL_LIST: &str = "mitre-attack-enterprise";
const RL_VERSION: &str = "e2e-18.0";

/// 小型名單 fixture（`external_id`、顯名、別名）。形狀照 ATT&CK 實際資料：
/// `G0007` 是唯一條目；`Thrip` 同時是 `G0030` Lotus Blossom 的別名與 `G0076` 的名稱
/// （同一個 key 對到兩筆 entry = 歧義）。
const RL_FIXTURE: &[(&str, &str, &[&str])] = &[
    ("G0007", "APT28", &["APT28", "Fancy Bear", "Sofacy"]),
    (
        "G0030",
        "Lotus Blossom",
        &["Lotus Blossom", "Thrip", "Spring Dragon"],
    ),
    ("G0076", "Thrip", &["Thrip"]),
];

fn reference_list_import_body() -> Value {
    let entries: Vec<Value> = RL_FIXTURE
        .iter()
        .map(|(external_id, canonical_name, aliases)| {
            json!({
                "external_id": external_id,
                "entity_type": "threat_actor",
                "canonical_name": canonical_name,
                "aliases": aliases
                    .iter()
                    .map(|a| json!({"alias": a, "lang": "en"}))
                    .collect::<Vec<_>>(),
            })
        })
        .collect();
    json!({
        "source_url": "https://example.invalid/enterprise-attack.json",
        "license": "https://example.invalid/terms",
        "attribution": "© e2e fixture. Not real ATT&CK data.",
        "version": RL_VERSION,
        "fetched_at": "2026-12-09T00:00:00Z",
        "source_sha256": "e".repeat(64),
        "entries": entries,
    })
}

/// 走 admin API 匯入 fixture（`AppState.reference_lists` 有接上時才能用）。
async fn import_reference_list_via_api(api: &TestApi) {
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/admin/reference-lists/{RL_LIST}/versions"),
            &api.admin,
            &reference_list_import_body(),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "匯入名單應 201：{body}");
    assert_eq!(body["outcome"], "imported", "{body}");
    assert_eq!(body["entry_count"], 3, "{body}");
    assert_eq!(body["alias_count"], 7, "{body}");
    assert_eq!(body["active"], true, "{body}");
}

/// 直接用 store 匯入同一份 fixture（API 沒接名單的組裝用這條）。
async fn import_reference_list_via_store(stack: &Stack) {
    use storage_core::ReferenceListStore;
    let entries: Vec<storage_core::ReferenceEntryInput> = RL_FIXTURE
        .iter()
        .map(
            |(external_id, canonical_name, aliases)| storage_core::ReferenceEntryInput {
                external_id: (*external_id).into(),
                entity_type: EntityType::ThreatActor,
                canonical_name: (*canonical_name).into(),
                aliases: aliases
                    .iter()
                    .map(|a| storage_core::ReferenceAliasInput::new(a, Some("en")))
                    .collect(),
            },
        )
        .collect();
    let report = stack
        .pg
        .import_version(
            &storage_core::ReferenceListMeta {
                name: RL_LIST.into(),
                source_url: "https://example.invalid/enterprise-attack.json".into(),
                license: "https://example.invalid/terms".into(),
                attribution: "© e2e fixture. Not real ATT&CK data.".into(),
            },
            &storage_core::ReferenceVersionMeta {
                version: RL_VERSION.into(),
                fetched_at: Utc::now(),
                source_sha256: "e".repeat(64),
                imported_by: "e2e-store".into(),
            },
            &entries,
        )
        .await
        .expect("store 匯入名單");
    assert_eq!(report.entry_count, 3);
    assert!(report.active);
}

/// 寫一個 ThreatActor。`normalized_name` 用生產端同一支函式算，
/// 測試才量得到「名單別名原文查不查得到 Entity」。
async fn seed_threat_actor(stack: &Stack, name: &str) -> Entity {
    let entity = new_entity(
        EntityType::ThreatActor,
        name,
        &core_model::normalize_person_or_org(name),
    );
    stack.pg.put_entity(&entity).await.expect("seed 實體");
    entity
}

/// `POST /entities/{id}/resolve`，回這次**新寫入**、method 是 `reference_list` 的候選。
async fn resolve_reference_list(api: &TestApi, entity_id: Uuid) -> Vec<Value> {
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/entities/{entity_id}/resolve"),
            &api.operator,
            &json!({}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resolve 應 200：{body}");
    body.as_array()
        .expect("resolve 回陣列")
        .iter()
        .filter(|c| c["method"] == core_model::METHOD_REFERENCE_LIST)
        .cloned()
        .collect()
}

/// `GET /metrics` 的原文（Prometheus text，不是 JSON，所以不走 `send`）。
async fn metrics_text(app: &Router) -> String {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("GET /metrics");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).expect("/metrics 是 UTF-8")
}

/// 名單方法的指標名稱。從 `resolver::reference_list_metric_names()` 取，不手寫整串；
/// 名稱被改掉或拿掉時這裡會 panic，而不是讓斷言靜默比到 `None`。
fn rl_metric(stat: &str) -> &'static str {
    let suffix = format!("_reference_list_{stat}_total");
    let names = resolver::reference_list_metric_names();
    let mut found = names.iter().filter(|n| n.ends_with(&suffix));
    let name = found
        .next()
        .unwrap_or_else(|| panic!("reference_list_metric_names() 裡沒有 `{stat}`：{names:?}"));
    assert!(
        found.next().is_none(),
        "`{stat}` 對到不只一個名稱：{names:?}"
    );
    name
}

/// 讀 `/metrics` 的一個計數；沒有這一行回 `None`（= 沒登錄）。
fn metric_value(text: &str, name: &str) -> Option<u64> {
    let prefix = format!("{name} ");
    text.lines().find_map(|l| {
        l.strip_prefix(&prefix)
            .map(|v| v.trim().parse().expect("指標值是整數"))
    })
}

/// 測試 DB 裡 method=`reference_list` 的候選列數（不分狀態）。
async fn reference_list_row_count(stack: &Stack) -> i64 {
    let (n,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM resolution_candidates WHERE method = $1")
            .bind(core_model::METHOD_REFERENCE_LIST)
            .fetch_one(stack.pg.pool())
            .await
            .expect("數 resolution_candidates");
    n
}

fn build_api_with_reference_list(
    stack: &Stack,
    auto_approval: Option<core_config::AutoApprovalSection>,
    reference_list: Option<resolver::ReferenceListConfig>,
) -> TestApi {
    build_api_inner(
        stack,
        None,
        Vec::new(),
        Vec::new(),
        None,
        false,
        None,
        None,
        ApiExtras {
            auto_approval,
            reference_list,
        },
    )
}

/// 候選裡 `entity` 這一側的 evidence（evidence 用 a／b 排，不是呼叫方／對象）。
fn evidence_side<'a>(candidate: &'a Value, hit: &'a Value, entity: &Entity) -> &'a Value {
    if candidate["entity_a_id"] == entity.id.to_string() {
        &hit["entity_a"]
    } else {
        assert_eq!(
            candidate["entity_b_id"],
            entity.id.to_string(),
            "{candidate}"
        );
        &hit["entity_b"]
    }
}

/// 名單方法的主線（全部走 HTTP）：admin 匯入名單 → resolve 產生 Pending 候選（唯一條目 0.80、
/// 歧義 0.45）→ 兩邊各 resolve 一次只有一列 → 待審佇列列得到 → 指標 → approve 合併。
#[tokio::test]
async fn reference_list_resolve_candidates_queue_metrics_and_approve() {
    let stack = connect_stack().await;
    let api =
        build_api_with_reference_list(&stack, None, Some(resolver::ReferenceListConfig::default()));

    // 接上但還沒跑過：全部名稱預先登錄成 0（「沒接上」與「接上但 0 次」要分得開）。
    let text = metrics_text(&api.app).await;
    for name in resolver::reference_list_metric_names() {
        assert_eq!(metric_value(&text, name), Some(0), "{name} 應預先登錄成 0");
    }

    import_reference_list_via_api(&api).await;
    let apt28 = seed_threat_actor(&stack, "APT28").await;
    let bear = seed_threat_actor(&stack, "Fancy Bear").await;
    let lotus = seed_threat_actor(&stack, "Lotus Blossom").await;
    let thrip = seed_threat_actor(&stack, "Thrip").await;

    // ---- 唯一條目：APT28 ↔ Fancy Bear（都只對到 G0007）----
    let hits = resolve_reference_list(&api, apt28.id).await;
    assert_eq!(hits.len(), 1, "APT28 應只有一筆名單候選：{hits:?}");
    let strong = hits[0].clone();
    let (a, b) = ResolutionCandidate::ordered_pair(apt28.id, bear.id);
    assert_eq!(strong["entity_a_id"], a.to_string(), "{strong}");
    assert_eq!(strong["entity_b_id"], b.to_string(), "{strong}");
    assert_eq!(strong["status"], "pending", "{strong}");
    assert_eq!(strong["score"], resolver::REFERENCE_LIST_SCORE, "{strong}");
    assert_eq!(strong["score"], 0.80, "{strong}");
    let evidence = &strong["evidence"];
    assert_eq!(evidence["schema"], "resolution-evidence/v1", "{evidence}");
    assert_eq!(evidence["method"], "reference_list", "{evidence}");
    assert_eq!(evidence["stage"], "reference_list", "{evidence}");
    assert_eq!(evidence["egress"], "none", "{evidence}");
    assert_eq!(
        evidence["key_normalizer"],
        name_lexicon::KEY_NORMALIZER_VERSION,
        "{evidence}"
    );
    assert_eq!(evidence["ambiguous"], false, "{evidence}");
    assert_eq!(evidence["truncated"], false, "{evidence}");
    let ev_hits = evidence["hits"].as_array().expect("hits 是陣列");
    assert_eq!(ev_hits.len(), 1, "{evidence}");
    let hit = &ev_hits[0];
    assert_eq!(hit["list"], RL_LIST, "{hit}");
    assert_eq!(hit["list_version"], RL_VERSION, "{hit}");
    assert_eq!(hit["entry_external_id"], "G0007", "{hit}");
    assert_eq!(hit["entry_canonical_name"], "APT28", "{hit}");
    assert_eq!(hit["entry_entity_type"], "threat_actor", "{hit}");
    assert_eq!(hit["ambiguous"], false, "{hit}");
    let apt28_side = evidence_side(&strong, hit, &apt28);
    assert_eq!(apt28_side["matched_alias"], "APT28", "{hit}");
    assert_eq!(apt28_side["key"], "apt28", "{hit}");
    assert_eq!(apt28_side["entries_for_key"], json!(["G0007"]), "{hit}");
    let bear_side = evidence_side(&strong, hit, &bear);
    assert_eq!(bear_side["matched_alias"], "Fancy Bear", "{hit}");
    assert_eq!(bear_side["key"], "fancybear", "{hit}");
    assert_eq!(bear_side["entries_for_key"], json!(["G0007"]), "{hit}");
    let strong_id: Uuid = strong["id"].as_str().unwrap().parse().unwrap();

    // ---- 歧義：Lotus Blossom ↔ Thrip（`thrip` 對到 G0030 與 G0076）----
    let hits = resolve_reference_list(&api, lotus.id).await;
    assert_eq!(hits.len(), 1, "Lotus Blossom 應只有一筆名單候選：{hits:?}");
    let weak = hits[0].clone();
    let (a, b) = ResolutionCandidate::ordered_pair(lotus.id, thrip.id);
    assert_eq!(weak["entity_a_id"], a.to_string(), "{weak}");
    assert_eq!(weak["entity_b_id"], b.to_string(), "{weak}");
    assert_eq!(weak["status"], "pending", "{weak}");
    assert_eq!(
        weak["score"],
        resolver::REFERENCE_LIST_AMBIGUOUS_SCORE,
        "{weak}"
    );
    assert_eq!(weak["score"], 0.45, "{weak}");
    assert_eq!(weak["evidence"]["ambiguous"], true, "{weak}");
    let ev_hits = weak["evidence"]["hits"].as_array().expect("hits 是陣列");
    assert_eq!(ev_hits.len(), 1, "共同的 entry 只有 G0030：{weak}");
    assert_eq!(ev_hits[0]["entry_external_id"], "G0030", "{weak}");
    assert_eq!(ev_hits[0]["ambiguous"], true, "{weak}");
    assert_eq!(
        evidence_side(&weak, &ev_hits[0], &thrip)["entries_for_key"],
        json!(["G0030", "G0076"]),
        "歧義的那一側要列出這個 key 對到的全部 entry：{weak}"
    );
    assert_eq!(
        evidence_side(&weak, &ev_hits[0], &lotus)["entries_for_key"],
        json!(["G0030"]),
        "{weak}"
    );
    let weak_id: Uuid = weak["id"].as_str().unwrap().parse().unwrap();

    // ---- 從另一邊再 resolve：不新增列（回應只含新寫入的），id 與 evidence 都不變 ----
    assert_eq!(reference_list_row_count(&stack).await, 2);
    for (other, candidate_id, first) in [(&bear, strong_id, &strong), (&thrip, weak_id, &weak)] {
        let again = resolve_reference_list(&api, other.id).await;
        assert!(
            again.is_empty(),
            "同一對已有候選，回應不該再出現新的一筆：{again:?}"
        );
        let stored = find_by_cursor(
            &api.app,
            &api.viewer,
            &format!("/api/v1/entities/{}/resolution-candidates", other.id),
            candidate_id,
        )
        .await
        .expect("從另一端也查得到同一筆候選");
        assert_eq!(stored["status"], "pending", "{stored}");
        assert_eq!(stored["score"], first["score"], "{stored}");
        assert_eq!(
            stored["evidence"], first["evidence"],
            "evidence 用 a／b 排，從哪一邊 resolve 內容都相同"
        );
    }
    assert_eq!(
        reference_list_row_count(&stack).await,
        2,
        "兩對各從兩邊 resolve 一次：resolution_candidates 仍只有兩列"
    );

    // ---- 全域待審佇列 ----
    for id in [strong_id, weak_id] {
        let listed = find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/resolution-candidates?status=pending&method=reference_list",
            id,
        )
        .await
        .expect("pending＋reference_list 應列得到");
        assert_eq!(listed["method"], "reference_list");
    }
    let (status, body, _) = send(
        &api.app,
        get(
            "/api/v1/resolution-candidates?status=pending&method=reference_list",
            &api.viewer,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["items"].as_array().map(Vec::len),
        Some(2),
        "一次性 DB 裡名單候選就這兩筆：{body}"
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/resolution-candidates?status=pending&method=alias",
            strong_id,
        )
        .await
        .is_none(),
        "method=alias 不該回名單候選"
    );

    // ---- 指標：4 次 resolve 各查一次名單、各組出 1 筆候選（含刷新），其中 2 次是歧義那對 ----
    let text = metrics_text(&api.app).await;
    assert_eq!(metric_value(&text, rl_metric("runs")), Some(4), "{text}");
    assert_eq!(
        metric_value(&text, rl_metric("candidates")),
        Some(4),
        "candidates_total 數的是組出的候選（含刷新既有列），不是新寫入的列數"
    );
    assert_eq!(metric_value(&text, rl_metric("ambiguous")), Some(2));
    assert_eq!(metric_value(&text, rl_metric("stale_skipped")), Some(0));
    assert_eq!(metric_value(&text, rl_metric("truncated")), Some(0));
    assert_eq!(metric_value(&text, rl_metric("guard_rejected")), Some(0));
    assert_eq!(
        metric_value(&text, resolver::METRIC_REFERENCE_LIST_ERRORS),
        Some(0),
        "名單查詢不該有降級"
    );

    // ---- approve：名單候選走既有的人工核准路徑合併 ----
    let (status, body, _) = send(
        &api.app,
        with_peer(json_request(
            "POST",
            &format!("/api/v1/resolution-candidates/{strong_id}/approve"),
            &api.operator,
            &json!({"survivor_id": apt28.id, "reason": "ATT&CK G0007 同一組織"}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["candidate"]["status"], "confirmed", "{body}");
    assert_eq!(body["candidate"]["method"], "reference_list", "{body}");
    assert_eq!(body["merge_history"]["survivor_id"], apt28.id.to_string());
    assert_eq!(body["merge_history"]["merged_id"], bear.id.to_string());
    let merged = stack.pg.get_entity(bear.id).await.unwrap().unwrap();
    assert_eq!(
        merged.merged_into,
        Some(apt28.id),
        "Fancy Bear 應併入 APT28"
    );
    assert!(
        find_by_cursor(
            &api.app,
            &api.viewer,
            "/api/v1/resolution-candidates?status=pending&method=reference_list",
            strong_id,
        )
        .await
        .is_none(),
        "核准後不該還在待審佇列"
    );
    // 另一對沒被動到。
    let untouched = stack.pg.get_entity(thrip.id).await.unwrap().unwrap();
    assert!(untouched.merged_into.is_none());
    let still = stack
        .pg
        .get_resolution_candidate(weak_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still.status, core_model::ResolutionStatus::Pending);
}

/// 自動核准開著時，名單候選仍是 Pending、沒有合併——擋下它的是 `eligible_methods` 白名單。
///
/// 三種組裝各用一個一次性 DB：
/// 1. 預設段只把 `enabled` 打開（預設白名單、門檻 0.95／0.70）；
/// 2. 門檻降到 0.50（0.80 的名單候選分數上已夠格走高信心路徑），白名單仍是預設
///    → 還是 Pending：證明擋下它的是白名單，不是分數；
/// 3. 對照組：同樣的低門檻，但把 `reference_list` 加進白名單 → 會自動合併。
///    沒有這組的話，前兩組在「harness 的自動核准根本沒在跑」時也會通過。
#[tokio::test]
async fn reference_list_candidate_stays_pending_under_auto_approval() {
    let default_enabled = core_config::AutoApprovalSection {
        enabled: true,
        ..core_config::AutoApprovalSection::default()
    };
    assert!(
        !default_enabled
            .eligible_methods
            .iter()
            .any(|m| m == core_model::METHOD_REFERENCE_LIST),
        "預設白名單不該含 reference_list"
    );
    let low_threshold = core_config::AutoApprovalSection {
        auto_confirm_score: 0.50,
        llm_review_score: 0.50,
        ..default_enabled.clone()
    };
    let mut whitelisted = low_threshold.clone();
    whitelisted
        .eligible_methods
        .push(core_model::METHOD_REFERENCE_LIST.to_string());

    for (label, section, expect_merge) in [
        ("預設白名單、預設門檻", default_enabled, false),
        ("預設白名單、門檻 0.50", low_threshold, false),
        (
            "對照組：白名單含 reference_list、門檻 0.50",
            whitelisted,
            true,
        ),
    ] {
        let stack = connect_stack().await;
        let api = build_api_with_reference_list(
            &stack,
            Some(section),
            Some(resolver::ReferenceListConfig::default()),
        );
        import_reference_list_via_api(&api).await;
        let apt28 = seed_threat_actor(&stack, "APT28").await;
        let bear = seed_threat_actor(&stack, "Fancy Bear").await;

        let hits = resolve_reference_list(&api, apt28.id).await;
        assert_eq!(hits.len(), 1, "{label}：應有一筆名單候選：{hits:?}");
        let candidate_id: Uuid = hits[0]["id"].as_str().unwrap().parse().unwrap();
        let stored = stack
            .pg
            .get_resolution_candidate(candidate_id)
            .await
            .unwrap()
            .expect("候選已寫入");
        let apt28_after = stack.pg.get_entity(apt28.id).await.unwrap().unwrap();
        let bear_after = stack.pg.get_entity(bear.id).await.unwrap().unwrap();
        let entry = api
            .audit
            .entries()
            .into_iter()
            .find(|e| {
                e.action == core_api::AUDIT_ENTITY_RESOLVE
                    && e.resource_id == Some(apt28.id.to_string())
                    && e.outcome == "success"
            })
            .expect("entity.resolve 成功稽核");
        let auto_merged = entry.metadata["auto_merged_pairs"].as_u64();

        if expect_merge {
            assert_eq!(
                hits[0]["status"], "auto_confirmed",
                "{label}：對照組應自動核准（否則前兩組的 Pending 證明不了任何事）：{hits:?}"
            );
            assert_eq!(
                stored.status,
                core_model::ResolutionStatus::AutoConfirmed,
                "{label}"
            );
            assert_eq!(bear_after.merged_into, Some(apt28.id), "{label}");
            assert_eq!(auto_merged, Some(1), "{label}：{}", entry.metadata);
        } else {
            assert_eq!(hits[0]["status"], "pending", "{label}：{hits:?}");
            assert_eq!(hits[0]["score"], 0.80, "{label}");
            assert_eq!(
                stored.status,
                core_model::ResolutionStatus::Pending,
                "{label}：名單候選不該被自動核准"
            );
            assert!(apt28_after.merged_into.is_none(), "{label}：APT28 被合併了");
            assert!(
                bear_after.merged_into.is_none(),
                "{label}：Fancy Bear 被合併了"
            );
            assert_eq!(auto_merged, Some(0), "{label}：{}", entry.metadata);
            let history = stack
                .pg
                .list_merge_history_by_entity(apt28.id, 100)
                .await
                .expect("merge history");
            assert!(
                history.is_empty(),
                "{label}：不該有 merge_history：{history:?}"
            );
        }
    }
}

/// 名單方法關閉（`enabled=false`）或根本沒注入 → 同樣的名單與實體不產生任何名單候選，
/// `/metrics` 也沒有這組名稱。對照組是上面那支主線測試（同一份資料在啟用時有候選）。
#[tokio::test]
async fn reference_list_disabled_or_not_injected_yields_no_candidates() {
    let disabled = resolver::ReferenceListConfig {
        enabled: false,
        ..resolver::ReferenceListConfig::default()
    };
    for (label, config) in [("enabled=false", Some(disabled)), ("沒注入", None)] {
        let stack = connect_stack().await;
        let api = build_api_with_reference_list(&stack, None, config);
        // 名單照樣存在於 DB：證明「沒有候選」是因為方法關著，不是因為沒有名單。
        import_reference_list_via_store(&stack).await;
        let apt28 = seed_threat_actor(&stack, "APT28").await;
        let bear = seed_threat_actor(&stack, "Fancy Bear").await;

        for entity in [&apt28, &bear] {
            let hits = resolve_reference_list(&api, entity.id).await;
            assert!(hits.is_empty(), "{label}：不該有名單候選：{hits:?}");
        }
        assert_eq!(reference_list_row_count(&stack).await, 0, "{label}");
        let (status, body, _) = send(
            &api.app,
            get(
                "/api/v1/resolution-candidates?method=reference_list",
                &api.viewer,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{label}：{body}");
        assert_eq!(body["items"], json!([]), "{label}：{body}");
        let text = metrics_text(&api.app).await;
        assert!(
            !text.contains("osint_resolver_reference_list_"),
            "{label}：停用或沒接上時不登錄指標：{text}"
        );
    }
}

/// 名單 active 版本的 `key_normalizer` 過時：resolve 不產生名單候選（fail-closed）、
/// `stale_skipped_total` 增加、`GET /reference-lists` 回 `key_normalizer_current=false`、
/// 啟動時用的 `warn_stale_reference_lists` 對真實 PG 數得到這份名單。
#[tokio::test]
async fn reference_list_stale_key_normalizer_is_skipped_and_reported() {
    let stack = connect_stack().await;
    let api =
        build_api_with_reference_list(&stack, None, Some(resolver::ReferenceListConfig::default()));
    import_reference_list_via_api(&api).await;
    let apt28 = seed_threat_actor(&stack, "APT28").await;
    let bear = seed_threat_actor(&stack, "Fancy Bear").await;

    // 還沒過時：API 回 true、啟動檢查數到 0 份。
    let (status, body, _) = send(&api.app, get("/api/v1/reference-lists", &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["lists"][0]["list"]["name"], RL_LIST, "{body}");
    assert_eq!(body["lists"][0]["key_normalizer_current"], true, "{body}");
    assert_eq!(
        resolver::warn_stale_reference_lists(&stack.pg, "e2e").await,
        Some(0)
    );

    // 只改這個一次性 DB（`stack.pg` 是 TestDatabase 的連線），不是開發 DB。
    let updated = sqlx::query("UPDATE reference_list_versions SET key_normalizer = 'old'")
        .execute(stack.pg.pool())
        .await
        .expect("把測試 DB 的名單版本改成過時");
    assert_eq!(updated.rows_affected(), 1, "fixture 只有一個版本");

    for entity in [&apt28, &bear] {
        let hits = resolve_reference_list(&api, entity.id).await;
        assert!(hits.is_empty(), "過時的名單不該產生候選：{hits:?}");
    }
    assert_eq!(reference_list_row_count(&stack).await, 0);

    // 每次 resolve 用 1 個 key 命中 1 筆過時列。
    let text = metrics_text(&api.app).await;
    assert_eq!(metric_value(&text, rl_metric("runs")), Some(2), "{text}");
    assert_eq!(metric_value(&text, rl_metric("stale_skipped")), Some(2));
    assert_eq!(metric_value(&text, rl_metric("entry_hits")), Some(0));
    assert_eq!(metric_value(&text, rl_metric("candidates")), Some(0));
    assert_eq!(
        metric_value(&text, resolver::METRIC_REFERENCE_LIST_ERRORS),
        Some(0),
        "過時是跳過，不是錯誤"
    );

    let (status, body, _) = send(&api.app, get("/api/v1/reference-lists", &api.viewer)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let list = &body["lists"][0];
    assert_eq!(list["key_normalizer_current"], false, "{list}");
    assert_eq!(list["active_version"]["key_normalizer"], "old", "{list}");
    assert_eq!(list["active_version"]["version"], RL_VERSION, "{list}");
    assert_eq!(
        resolver::warn_stale_reference_lists(&stack.pg, "e2e").await,
        Some(1),
        "啟動檢查應數到這份過時的名單"
    );
}
