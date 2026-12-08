//! 段落檢索（M3-1）：`/search/semantic`、`/search/hybrid` 的段落路對真實 OpenSearch＋osint-inference 的端到端。
//!
//! ⚠️ **標了 `#[ignore]`，CI 預設不跑。** `SemanticSearchState` 持有具體的
//! `MlCommonsEmbeddingProvider`，建立時要求 ml-commons 兩個模型 DEPLOYED，CI 的 OpenSearch 沒有
//! （同 `semantic_search_api_e2e.rs`）。段落路的邏輯另有單元測試（`src/chunk_search.rs`）。本機驗證：
//!
//! ```bash
//! bash scripts/opensearch-ml-setup.sh && bash scripts/opensearch-ml-setup-e5.sh
//! docker compose -f docker/docker-compose.yml --profile app up -d --no-deps osint-inference
//! cargo nextest run -p core-api --test chunk_search_api_e2e --run-ignored all --no-capture
//! ```
//!
//! 每個測試用自己的兩個 index（`osint-documents-chunk-e2e-<uuid>`、`osint-chunks-e2e-<uuid>`），
//! 結尾一定刪掉（CLAUDE.md §15）。推論打真的 osint-inference（`INFERENCE_URL`，預設
//! `http://127.0.0.1:18091`）；服務不在時立刻失敗並說明，不會掛著等。

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chunk_embedder::schema as chunk_schema;
use core_api::{
    AppState, AuthState, ChunkSearchState, RateLimiter, SearchState, SemanticSearchState,
    ready_always, router,
};
use core_observability::MetricsRegistry;
use core_security::{JwtService, MemoryApiTokenStore, MemoryAuditLog, Role};
use http_body_util::BodyExt;
use indexer::schema as doc_schema;
use serde_json::{Value, json};
use storage_core::conformance::{
    assert_opensearch_identity, load_workspace_dotenv, required_env, verify_not_opencti_search,
};
use storage_core::{
    EmbeddingKind, EmbeddingProvider, EmbeddingRequest, SearchDocument, SearchStore,
};
use storage_opensearch::{MlCommonsEmbeddingProvider, OpenSearchStore};
use tower::ServiceExt;
use uuid::Uuid;

const SOURCE_ID: &str = "22222222-2222-7222-8222-222222222222";

fn inference_url() -> String {
    std::env::var("INFERENCE_URL").unwrap_or_else(|_| "http://127.0.0.1:18091".into())
}

struct Stack {
    os: OpenSearchStore,
    embeddings: MlCommonsEmbeddingProvider,
    url: String,
    http: reqwest::Client,
}

async fn connect_stack() -> Stack {
    load_workspace_dotenv();
    let url = required_env("OPENSEARCH_URL").expect("OPENSEARCH_URL");
    verify_not_opencti_search(&url).expect("OpenSearch 埠隔離");
    let os = OpenSearchStore::connect(&url)
        .expect("opensearch")
        .with_refresh_on_write(true);
    assert_opensearch_identity(&os.cluster_info().await.expect("GET /"))
        .expect("必須是 OpenSearch");
    let embeddings = MlCommonsEmbeddingProvider::connect(&url)
        .await
        .expect("兩個模型都必須 DEPLOYED；請先跑 scripts/opensearch-ml-setup.sh 與 -e5.sh");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let ready = http
        .get(format!("{}/ready", inference_url()))
        .send()
        .await
        .map(|r| r.status().as_u16());
    assert_eq!(
        ready.as_ref().ok(),
        Some(&200),
        "osint-inference 不可用（{} /ready → {ready:?}）。請先 \
         `docker compose -f docker/docker-compose.yml --profile app up -d --no-deps osint-inference`",
        inference_url()
    );
    Stack {
        os,
        embeddings,
        url,
        http,
    }
}

async fn passage_vector(stack: &Stack, text: &str) -> Vec<f32> {
    let body: Value = stack
        .http
        .post(format!("{}/v1/embeddings", inference_url()))
        .json(&json!({ "input": [format!("passage: {text}")] }))
        .send()
        .await
        .expect("推論")
        .json()
        .await
        .expect("推論回應");
    body["data"][0]["embedding"]
        .as_array()
        .expect("embedding")
        .iter()
        .map(|v| v.as_f64().unwrap() as f32)
        .collect()
}

struct Indices {
    docs: String,
    chunks: String,
}

/// 兩份文件：`ransom-doc` 的第 2 段才講勒索軟體攻擊醫院（第 1 段是無關前言），
/// `weather-doc` 只談天氣。文件向量（ml-commons e5）照寫，給降級路徑用。
async fn seed(stack: &Stack, idx: &Indices) {
    let docs = [
        (
            "ransom-doc",
            "年度資安回顧",
            "本報告整理全年度的公告。勒索軟體集團攻擊多家醫院，加密病歷系統並要求贖金。",
        ),
        (
            "weather-doc",
            "週末天氣",
            "週末晴朗，氣溫溫和，適合戶外活動。",
        ),
    ];
    for (id, title, body) in docs {
        let vector = stack
            .embeddings
            .embed(&EmbeddingRequest {
                text: body.to_string(),
                kind: EmbeddingKind::Passage,
                language: Some("zh".into()),
            })
            .await
            .expect("embed doc");
        stack
            .os
            .index(SearchDocument {
                index: idx.docs.clone(),
                id: id.into(),
                body: json!({
                    doc_schema::F_DOCUMENT_ID: id,
                    doc_schema::F_OBJECT_TYPE: "article",
                    doc_schema::F_TITLE: title,
                    doc_schema::F_BODY: body,
                    doc_schema::F_SOURCE_ID: SOURCE_ID,
                    doc_schema::F_LANGUAGE: "zh",
                    doc_schema::F_PUBLISHED_AT: "2026-09-10T12:00:00Z",
                    doc_schema::F_EMBEDDING_MULTI: vector.vector,
                    doc_schema::F_EMBEDDING_MULTI_MODEL_VERSION: vector.model_version,
                }),
            })
            .await
            .expect("index doc");
    }
    let chunks = [
        ("ransom-doc-c0", "ransom-doc", 0, "本報告整理全年度的公告。"),
        (
            "ransom-doc-c1",
            "ransom-doc",
            1,
            "勒索軟體集團攻擊多家醫院，加密病歷系統並要求贖金。",
        ),
        (
            "weather-doc-c0",
            "weather-doc",
            0,
            "週末晴朗，氣溫溫和，適合戶外活動。",
        ),
    ];
    for (chunk_id, document_id, seq, text) in chunks {
        let vector = passage_vector(stack, text).await;
        stack
            .os
            .index(SearchDocument {
                index: idx.chunks.clone(),
                id: chunk_id.into(),
                body: json!({
                    chunk_schema::F_CHUNK_ID: chunk_id,
                    chunk_schema::F_DOCUMENT_ID: document_id,
                    chunk_schema::F_SEQ: seq,
                    chunk_schema::F_TEXT: text,
                    chunk_schema::F_EMBEDDING: vector,
                    chunk_schema::F_MODEL: "multilingual-e5-small-int8",
                }),
            })
            .await
            .expect("index chunk");
    }
}

fn build_api(stack: &Stack, idx: &Indices, inference: &str, enabled: bool) -> (Router, String) {
    // `enabled` 同時設兩條路由的預設，測試兩條路由的段落路行為。
    let jwt = JwtService::new(&[b't'; 32], "osint-core", chrono::Duration::hours(1)).expect("jwt");
    let token = jwt.issue("chunk-e2e", Role::Viewer).expect("issue");
    let cfg = core_config::ChunkSearchSection {
        semantic_default: enabled,
        hybrid_default: enabled,
        index: idx.chunks.clone(),
        inference_url: inference.to_string(),
        inference_timeout_ms: 3000,
        k: 200,
    };
    let os = || {
        OpenSearchStore::connect(&stack.url)
            .expect("opensearch")
            .with_refresh_on_write(true)
    };
    let state = AppState {
        metrics: MetricsRegistry::new(),
        auth: AuthState {
            jwt: Arc::new(jwt),
            tokens: Arc::new(MemoryApiTokenStore::new()),
        },
        audit: Arc::new(MemoryAuditLog::new()),
        store: None,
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
        reference_lists: None,
        reference_lists_config: core_config::ReferenceListsSection::default(),
        import: None,
        search: Some(Arc::new(SearchState {
            store: os(),
            index: idx.docs.clone(),
            lexical_variants: true,
        }))
        .into(),
        hybrid_weights: core_config::HybridSearchSection::default(),
        chunk_search: Some(Arc::new(ChunkSearchState::new(&cfg).expect("chunk state"))),
        semantic_search: Some(Arc::new(SemanticSearchState {
            store: os(),
            embeddings: stack.embeddings.clone(),
            index: idx.docs.clone(),
        }))
        .into(),
        ready: ready_always(),
        backends: core_api::ReadyProbe::new(Vec::new()),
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
    (router(state), token)
}

async fn post(app: &Router, token: &str, uri: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header("Content-Type", "application/json")
        .header("Authorization", format!("Bearer {token}"))
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.expect("call api");
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
#[ignore = "需要本機 ml-commons 兩個模型與 osint-inference；CI 沒有 ml-commons，見檔頭說明"]
async fn chunk_retrieval_ranks_by_best_chunk_and_degrades_without_inference() {
    let stack = connect_stack().await;
    let run = Uuid::now_v7().simple().to_string();
    let idx = Indices {
        docs: format!("osint-documents-chunk-e2e-{run}"),
        chunks: format!("osint-chunks-e2e-{run}"),
    };
    stack
        .os
        .ensure_index_with(
            &idx.docs,
            &doc_schema::index_settings(),
            &doc_schema::index_mappings(),
        )
        .await
        .expect("建立文件測試 index");
    stack
        .os
        .ensure_index_with(
            &idx.chunks,
            &chunk_schema::index_settings(),
            &chunk_schema::index_mappings(),
        )
        .await
        .expect("建立段落測試 index");

    let result = run_case(&stack, &idx).await;
    // 先清再斷言（CLAUDE.md §15）。
    let _ = stack.os.delete_index(&idx.docs).await;
    let _ = stack.os.delete_index(&idx.chunks).await;
    result.expect("段落檢索 e2e");
}

async fn run_case(stack: &Stack, idx: &Indices) -> Result<(), String> {
    seed(stack, idx).await;
    let query = json!({ "query": "醫院遭勒索軟體攻擊", "language": "zh", "limit": 5 });

    // 1) 段落路：ransom-doc 第 1 名，命中的是第 2 段（seq 1），不是無關的前言。
    let (app, token) = build_api(stack, idx, &inference_url(), true);
    let (status, body) = post(&app, &token, "/api/v1/search/semantic", query.clone()).await;
    if status != StatusCode::OK {
        return Err(format!("semantic 應 200，實際 {status} {body}"));
    }
    if body["retrieval"] != "chunk" || !body["degraded_reason"].is_null() {
        return Err(format!("應走段落路且未降級：{body}"));
    }
    let top = &body["hits"][0];
    if top["document_id"] != "ransom-doc" {
        return Err(format!("第 1 名應是 ransom-doc：{body}"));
    }
    if top["chunk"]["chunk_id"] != "ransom-doc-c1" || top["chunk"]["seq"] != 1 {
        return Err(format!(
            "命中段落應是 ransom-doc-c1（seq 1）：{}",
            top["chunk"]
        ));
    }
    if top["title"] != "年度資安回顧" || top["source_id"] != SOURCE_ID {
        return Err(format!(
            "文件 metadata 沒有從 osint-documents 補回來：{top}"
        ));
    }
    let ids: Vec<&str> = body["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|h| h["document_id"].as_str())
        .collect();
    if ids.iter().filter(|id| **id == "ransom-doc").count() != 1 {
        return Err(format!("同一份文件只能出現一次（依文件去重）：{ids:?}"));
    }
    if body["model"] != "multilingual-e5-small-int8" {
        return Err(format!(
            "段落路的 model 應是推論服務回報的模型：{}",
            body["model"]
        ));
    }

    // 2) hybrid：向量訊號走段落路，ransom-doc 帶 chunk。
    let (status, body) = post(&app, &token, "/api/v1/search/hybrid", query.clone()).await;
    if status != StatusCode::OK || body["retrieval"] != "chunk" {
        return Err(format!("hybrid 應 200 且走段落路：{status} {body}"));
    }
    let ransom = body["hits"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["document_id"] == "ransom-doc")
        .ok_or_else(|| format!("hybrid 找不到 ransom-doc：{body}"))?;
    if ransom["chunk"]["chunk_id"] != "ransom-doc-c1" || ransom["vector_rank"] != 1 {
        return Err(format!(
            "hybrid 的 ransom-doc 應 vector_rank 1 並帶 c1：{ransom}"
        ));
    }

    // 3) 請求覆寫：retrieval=document 走文件向量，不帶 chunk、不算降級。
    let mut doc_query = query.clone();
    doc_query["retrieval"] = json!("document");
    let (status, body) = post(&app, &token, "/api/v1/search/semantic", doc_query).await;
    if status != StatusCode::OK
        || body["retrieval"] != "document"
        || !body["degraded_reason"].is_null()
        || !body["hits"][0]["chunk"].is_null()
    {
        return Err(format!(
            "retrieval=document 應走文件路、無 chunk、無降級：{status} {body}"
        ));
    }

    // 3b) hybrid retrieval=fused：三路融合，每筆都有 chunk_rank 欄位（沒命中是 null），ransom-doc 帶 c1。
    let mut fused_query = query.clone();
    fused_query["retrieval"] = json!("fused");
    let (status, body) = post(&app, &token, "/api/v1/search/hybrid", fused_query.clone()).await;
    if status != StatusCode::OK
        || body["retrieval"] != "fused"
        || !body["degraded_reason"].is_null()
    {
        return Err(format!(
            "fused 應 200、retrieval=fused、未降級：{status} {body}"
        ));
    }
    let hits = body["hits"].as_array().cloned().unwrap_or_default();
    if hits.is_empty() || hits.iter().any(|h| h.get("chunk_rank").is_none()) {
        return Err(format!("fused 每筆都要有 chunk_rank 欄位：{body}"));
    }
    let ransom = hits
        .iter()
        .find(|h| h["document_id"] == "ransom-doc")
        .ok_or_else(|| format!("fused 找不到 ransom-doc：{body}"))?;
    if ransom["chunk_rank"] != 1 || ransom["chunk"]["chunk_id"] != "ransom-doc-c1" {
        return Err(format!(
            "fused 的 ransom-doc 應 chunk_rank 1 並帶 c1：{ransom}"
        ));
    }

    // 3c) semantic 不接受 fused：400，不是靜默改走別條路。
    let (status, body) = post(&app, &token, "/api/v1/search/semantic", fused_query.clone()).await;
    if status != StatusCode::BAD_REQUEST {
        return Err(format!("semantic 收到 fused 應 400，實際 {status} {body}"));
    }

    // 4) 推論服務不在（連不上的埠）：200＋降級成文件路，不是 5xx。
    let (dead, token) = build_api(stack, idx, "http://127.0.0.1:9", true);
    // 4a) fused 也一樣降級成兩路（BM25＋文件向量），不帶 chunk_rank。
    let (status, body) = post(&dead, &token, "/api/v1/search/hybrid", fused_query).await;
    if status != StatusCode::OK
        || body["retrieval"] != "document"
        || body["degraded_reason"] != "inference_unavailable"
        || body["hits"].as_array().is_none_or(Vec::is_empty)
        || body["hits"][0].get("chunk_rank").is_some()
    {
        return Err(format!(
            "fused 推論不在時應降級成兩路、不帶 chunk_rank：{status} {body}"
        ));
    }
    for uri in ["/api/v1/search/semantic", "/api/v1/search/hybrid"] {
        let (status, body) = post(&dead, &token, uri, query.clone()).await;
        if status != StatusCode::OK {
            return Err(format!(
                "{uri} 推論不在時應 200（降級），實際 {status} {body}"
            ));
        }
        if body["retrieval"] != "document" || body["degraded_reason"] != "inference_unavailable" {
            return Err(format!(
                "{uri} 應降級為 document／inference_unavailable：{body}"
            ));
        }
        if body["hits"].as_array().is_none_or(Vec::is_empty) {
            return Err(format!("{uri} 降級後仍要有文件向量的結果：{body}"));
        }
    }

    // 5) 段落 index 是空的：降級 no_chunk_hits。
    let empty = Indices {
        docs: idx.docs.clone(),
        chunks: format!("{}-missing", idx.chunks),
    };
    let (app, token) = build_api(stack, &empty, &inference_url(), true);
    let (status, body) = post(&app, &token, "/api/v1/search/semantic", query.clone()).await;
    if status != StatusCode::OK || body["degraded_reason"] != "no_chunk_hits" {
        return Err(format!(
            "段落 index 不存在應降級 no_chunk_hits：{status} {body}"
        ));
    }

    // 6) enabled=false 且請求沒指定：直接文件路，不算降級（沒有 degraded_reason）。
    let (app, token) = build_api(stack, idx, &inference_url(), false);
    let (_, body) = post(&app, &token, "/api/v1/search/semantic", query).await;
    if body["retrieval"] != "document" || !body["degraded_reason"].is_null() {
        return Err(format!("enabled=false 應走文件路且不算降級：{body}"));
    }
    Ok(())
}
