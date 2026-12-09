//! 參考名單 API（ADR-018 M-b）：`POST /api/v1/admin/reference-lists/{name}/versions`、
//! `POST /api/v1/admin/reference-lists/{name}/activate`、`GET /api/v1/reference-lists`。
//!
//! RBAC 不需要 Postgres（middleware 先擋）。匯入／Unchanged／切換／稽核用一次性 PostgreSQL DB。

mod common;

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{issue_test_jwt, test_app};
use core_api::{
    AUDIT_REFERENCE_LIST_ACTIVATE, AUDIT_REFERENCE_LIST_IMPORT, AppState, AuthState, RateLimiter,
    ReadyProbe, ready_always, router,
};
use core_observability::MetricsRegistry;
use core_security::{JwtService, MemoryApiTokenStore, MemoryAuditLog, Role};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use storage_core::conformance::load_workspace_dotenv;
use storage_postgres::TestDatabase;
use tower::ServiceExt;

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, body)
}

fn bearer(method: &str, uri: &str, token: &str, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"));
    if body.is_some() {
        builder = builder.header("Content-Type", "application/json");
    }
    builder
        .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
        .unwrap()
}

fn import_body(sha: char, version: &str, alias: &str) -> Value {
    json!({
        "source_url": "https://example.invalid/attack.json",
        "license": "https://example.invalid/terms",
        "attribution": "© Example. Reproduced with permission.",
        "version": version,
        "fetched_at": "2026-12-08T00:00:00Z",
        "source_sha256": sha.to_string().repeat(64),
        "entries": [{
            "external_id": "G0007",
            "entity_type": "threat_actor",
            "canonical_name": alias,
            "aliases": [{"alias": alias, "lang": "en"}, {"alias": "Fancy Bear", "lang": "en"}]
        }]
    })
}

const IMPORT: &str = "/api/v1/admin/reference-lists/mitre-attack-enterprise/versions";

#[tokio::test]
async fn operator_and_viewer_cannot_import() {
    for role in [Role::Operator, Role::Viewer] {
        let (jwt, token) = issue_test_jwt(role);
        let app = test_app(jwt);
        let (status, body) = send(
            &app,
            bearer("POST", IMPORT, &token, Some(import_body('a', "1", "APT28"))),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}: {body}");
        let (status, body) = send(
            &app,
            bearer(
                "POST",
                "/api/v1/admin/reference-lists/mitre-attack-enterprise/activate",
                &token,
                Some(json!({"version": "1"})),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{role:?}: {body}");
    }
}

#[tokio::test]
async fn unauthenticated_cannot_list() {
    let (jwt, _) = issue_test_jwt(Role::Viewer);
    let app = test_app(jwt);
    let request = Request::builder()
        .uri("/api/v1/reference-lists")
        .body(Body::empty())
        .unwrap();
    let (status, _) = send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

struct PgApi {
    app: Router,
    admin: String,
    viewer: String,
    audit: MemoryAuditLog,
    _db: TestDatabase,
}

async fn pg_api() -> PgApi {
    load_workspace_dotenv();
    let db = TestDatabase::create().await;
    let store = db.store().clone();
    let jwt = JwtService::new(&[b't'; 32], "osint-core", chrono::Duration::hours(1)).expect("jwt");
    let admin = jwt.issue("ref-admin", Role::Admin).expect("issue");
    let viewer = jwt.issue("ref-viewer", Role::Viewer).expect("issue");
    let audit = MemoryAuditLog::new();
    let state = AppState {
        metrics: MetricsRegistry::new(),
        auth: AuthState {
            jwt: Arc::new(jwt),
            tokens: Arc::new(MemoryApiTokenStore::new()),
        },
        audit: Arc::new(audit.clone()),
        store: Some(Arc::new(store.clone())),
        objects: None,
        jobs: None,
        merge: None,
        resolver: None,
        auto_approval: None,
        graph_resolver: None,
        graph: None,
        graph_projection: None,
        chunks: None.into(),
        cooccurrence: None,
        reference_lists: Some(Arc::new(store.clone()) as core_api::SharedReferenceLists),
        // 測試用小上限：驗 413 不需要真的送 64 MiB。
        reference_lists_config: core_config::ReferenceListsSection {
            max_import_bytes: 8_192,
        },
        import: None,
        search: None.into(),
        semantic_search: None.into(),
        hybrid_weights: core_config::HybridSearchSection::default(),
        chunk_search: None,
        ready: ready_always(),
        backends: ReadyProbe::new(Vec::new()),
        queues: None,
        backends_missing: Vec::new(),
        rate_limit_per_second: 1_000,
        request_body_limit_bytes: 1_048_576,
        import_config: core_config::ImportSection::default(),
        stix_config: core_config::StixSection::default(),
        auto_approval_max_concurrent: 2,
        object_bucket: String::new(),
        collector: core_config::CollectorSection::default(),
        retention_jobs: core_config::RetentionJobsConfig::default(),
        rate_limiter: RateLimiter::new(1_000),
    };
    PgApi {
        app: router(state),
        admin,
        viewer,
        audit,
        _db: db,
    }
}

#[tokio::test]
async fn admin_import_unchanged_list_activate_and_audit() {
    let api = pg_api().await;

    // 1. 匯入 → 201。
    let (status, body) = send(
        &api.app,
        bearer(
            "POST",
            IMPORT,
            &api.admin,
            Some(import_body('a', "20.0", "APT28")),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["outcome"], "imported");
    assert_eq!(body["entry_count"], 1);
    assert_eq!(body["alias_count"], 2);

    // 2. 同一份原始檔再送 → 200 Unchanged。
    let (status, body) = send(
        &api.app,
        bearer(
            "POST",
            IMPORT,
            &api.admin,
            Some(import_body('a', "20.0-again", "APT28")),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "unchanged");
    assert_eq!(body["version"], "20.0");

    // 3. 新版本。
    let (status, body) = send(
        &api.app,
        bearer(
            "POST",
            IMPORT,
            &api.admin,
            Some(import_body('b', "20.1", "Sofacy")),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["previous_active_version"], "20.0");

    // 4. viewer 列出：active 是 20.1、帶顯名全文。
    let (status, body) = send(
        &api.app,
        bearer("GET", "/api/v1/reference-lists", &api.viewer, None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let list = &body["lists"][0];
    assert_eq!(list["list"]["name"], "mitre-attack-enterprise");
    assert_eq!(
        list["list"]["attribution"],
        "© Example. Reproduced with permission."
    );
    assert_eq!(list["active_version"]["version"], "20.1");
    assert_eq!(list["version_count"], 2);
    // ADR-018 M-c：新增欄位；剛匯入的版本一定是目前的 key 規則。既有欄位維持原形狀。
    assert_eq!(list["key_normalizer_current"], true, "{list}");
    assert_eq!(
        list["active_version"]["key_normalizer"],
        name_lexicon::KEY_NORMALIZER_VERSION
    );
    let mut keys: Vec<&str> = list
        .as_object()
        .expect("物件")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "active_version",
            "key_normalizer_current",
            "list",
            "version_count"
        ],
        "只多一個欄位，其餘不變"
    );

    // 5. 回退到 20.0。
    let (status, body) = send(
        &api.app,
        bearer(
            "POST",
            "/api/v1/admin/reference-lists/mitre-attack-enterprise/activate",
            &api.admin,
            Some(json!({"version": "20.0"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["previous_active_version"], "20.1");

    // 6. 客戶端送 normalized_key → 400（不信任客戶端的 key）。
    let mut evil = import_body('c', "evil", "APT28");
    evil["entries"][0]["aliases"][0]["normalized_key"] = json!("cisa");
    let (status, body) = send(&api.app, bearer("POST", IMPORT, &api.admin, Some(evil))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // 7. 超過 body 上限 → 413。
    let mut big = import_body('d', "big", "APT28");
    big["attribution"] = json!("x".repeat(9_000));
    let (status, body) = send(&api.app, bearer("POST", IMPORT, &api.admin, Some(big))).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");

    // 8. 稽核：成功（含 Unchanged）與失敗都寫。
    let entries = api.audit.entries();
    let imports: Vec<_> = entries
        .iter()
        .filter(|e| e.action == AUDIT_REFERENCE_LIST_IMPORT)
        .collect();
    assert_eq!(imports.len(), 5, "3 次成功＋2 次拒絕：{imports:?}");
    assert_eq!(
        imports.iter().filter(|e| e.outcome == "rejected").count(),
        2
    );
    assert!(imports.iter().all(|e| e.actor == "ref-admin"));
    assert!(
        imports.iter().any(|e| e.metadata["result"] == "unchanged"),
        "Unchanged 也要記"
    );
    assert_eq!(
        entries
            .iter()
            .filter(|e| e.action == AUDIT_REFERENCE_LIST_ACTIVATE && e.outcome == "success")
            .count(),
        1
    );
}
