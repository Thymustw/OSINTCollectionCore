//! 段落向量檢索（ADR-016 階段 5 M3-1）：`/search/semantic` 與 `/search/hybrid` 的向量路。
//!
//! # 流程
//!
//! 1. 查詢加 `query: ` 前綴送 osint-inference（e5，與 chunk-embedder 寫段落時同一個模型；
//!    段落那邊是 `passage: `）。**一律 e5**，`language` 不影響這條路。
//! 2. `osint-chunks` kNN 取 `[search_chunks].k` 段（只要 `chunk_id`／`document_id`／`seq`／`text`，
//!    不搬回 384 維向量）。
//! 3. 依文件去重，每份文件取分數最高的那一段，排名＝那一段的排名。
//! 4. 用 `document_id` 一次回查 `osint-documents` 補標題、來源等欄位。
//!
//! # 降級（不回 5xx）
//!
//! 下列情況改走原本的文件向量（ml-commons），回應帶 `degraded_reason`：
//!
//! | `degraded_reason` | 情況 |
//! |---|---|
//! | `chunk_search_not_configured` | 沒有段落檢索設定（`[search_chunks]` 缺、或啟動時建 client 失敗） |
//! | `inference_unavailable` | osint-inference 連不上、逾時、503／5xx |
//! | `inference_rejected` | osint-inference 拒絕這個查詢（例如超過 512 token） |
//! | `chunk_search_failed` | `osint-chunks` kNN 失敗 |
//! | `no_chunk_hits` | `osint-chunks` 沒有任何段落命中（例如還沒回填） |
//!
//! 文件向量路本身失敗時照舊回錯誤——那不是降級能處理的。
//!
//! # 與 M2-4 評估的差異
//!
//! `eval/run_chunk_eval.py` 在 kNN 裡用評估範圍的 document id 做伺服器端過濾；這裡不過濾，
//! 所以同一題的分數不會與 M2-4 逐位相同。排名邏輯（前綴、k、去重取最好一段）相同。

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chunk_embedder::schema as chunk_schema;
use chunk_embedder::{InferenceClient, InferenceError};
use indexer::schema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use storage_core::{
    EmbeddingKind, EmbeddingProvider, EmbeddingRequest, SearchFilter, SearchHit, SearchStore,
    SortField, StructuredSearch, VectorSearch,
};

use crate::error::ApiError;
use crate::semantic_search::vector_field_for;
use crate::state::{AppState, SemanticSearchState};

/// 段落檢索的查詢前綴（e5 的 query／passage 慣例）。
pub const QUERY_PREFIX: &str = "query: ";

/// 段落檢索回報的 `model_version`。osint-inference 的回應只有模型名稱沒有版本號；
/// 這裡標的是「由哪個推論後端算的」，模型檔本身由推論服務啟動時驗 sha256 釘住。
pub const INFERENCE_MODEL_VERSION: &str = "osint-inference";

/// 請求可指定的向量路。省略＝依 `[search_chunks].enabled`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Retrieval {
    /// 段落向量（`osint-chunks`）。
    Chunk,
    /// 文件向量（`osint-documents`，ml-commons）。
    Document,
    /// 只有 `/search/hybrid`：BM25、文件向量、段落向量三路 RRF（兩條向量路各分一半 `vector_weight`）。
    /// `/search/semantic` 收到會回 400。
    Fused,
}

/// 啟動時組好的段落檢索狀態。`None`（在 [`AppState::chunk_search`]）代表沒有段落路，
/// 要求走段落時降級為 `chunk_search_not_configured`。
#[derive(Clone)]
pub struct ChunkSearchState {
    pub inference: InferenceClient,
    pub index: String,
    pub k: u32,
    /// 請求沒帶 `retrieval` 時，`/search/semantic` 是否走段落。
    pub semantic_default: bool,
    /// 請求沒帶 `retrieval` 時，`/search/hybrid` 的向量訊號是否走段落。
    pub hybrid_default: bool,
}

impl ChunkSearchState {
    pub fn new(cfg: &core_config::ChunkSearchSection) -> Result<Self, String> {
        let inference = InferenceClient::new(
            &cfg.inference_url,
            Duration::from_millis(cfg.inference_timeout_ms),
        )?
        // 搜尋是互動請求：回填期間不跟 chunk-embedder 搶同一組名額（推論服務的優先序）。
        .interactive();
        Ok(Self {
            inference,
            index: cfg.index.clone(),
            k: cfg.k,
            semantic_default: cfg.semantic_default,
            hybrid_default: cfg.hybrid_default,
        })
    }
}

/// 命中的段落。給呼叫端看「這份文件是靠哪一段被找到的」。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MatchedChunk {
    pub chunk_id: String,
    pub seq: Option<u64>,
    /// 段落原文（不含 header）。最長約 512 token。
    pub text: Option<String>,
    /// 這一段的 kNN 分數（cosinesimil）。
    pub score: Option<f64>,
}

/// 降級原因。字串值見模組說明的表格。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DegradeReason {
    NotConfigured,
    InferenceUnavailable,
    InferenceRejected,
    ChunkSearchFailed,
    NoChunkHits,
}

impl DegradeReason {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotConfigured => "chunk_search_not_configured",
            Self::InferenceUnavailable => "inference_unavailable",
            Self::InferenceRejected => "inference_rejected",
            Self::ChunkSearchFailed => "chunk_search_failed",
            Self::NoChunkHits => "no_chunk_hits",
        }
    }
}

/// 向量路的結果：文件層級的 hit（`source` 是 `osint-documents` 的 `_source`），
/// 加上段落路時每份文件命中的段落。
pub(crate) struct VectorLeg {
    pub hits: Vec<SearchHit>,
    pub chunks: HashMap<String, MatchedChunk>,
    pub retrieval: Retrieval,
    pub degraded_reason: Option<DegradeReason>,
    pub model: String,
    pub model_version: String,
}

/// 依文件去重：`hits` 已按 kNN 分數降序，每份文件保留第一次（＝最高分）出現的段落。
/// 回傳順序就是文件排名。沒有 `document_id` 的段落略過（mapping 是 strict，正常不會發生）。
#[must_use]
pub(crate) fn best_chunk_per_document(hits: &[SearchHit]) -> Vec<(String, MatchedChunk)> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for hit in hits {
        let Some(document_id) = hit
            .source
            .get(chunk_schema::F_DOCUMENT_ID)
            .and_then(Value::as_str)
        else {
            continue;
        };
        if !seen.insert(document_id.to_string()) {
            continue;
        }
        out.push((
            document_id.to_string(),
            MatchedChunk {
                chunk_id: hit.id.clone(),
                seq: hit.source.get(chunk_schema::F_SEQ).and_then(Value::as_u64),
                text: hit
                    .source
                    .get(chunk_schema::F_TEXT)
                    .and_then(Value::as_str)
                    .map(str::to_string),
                score: hit.score,
            },
        ));
    }
    out
}

/// 哪一條路由在問（兩條路由的預設值分開設，見 `[search_chunks]`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    Semantic,
    Hybrid,
}

/// 決定這次要不要走段落路。請求的 `retrieval` 優先；沒帶就看該路由的預設。
#[must_use]
pub(crate) fn wants_chunk(
    requested: Option<Retrieval>,
    state: Option<&ChunkSearchState>,
    route: Route,
) -> bool {
    match requested {
        Some(r) => r == Retrieval::Chunk,
        None => state.is_some_and(|s| match route {
            Route::Semantic => s.semantic_default,
            Route::Hybrid => s.hybrid_default,
        }),
    }
}

/// 向量路。`want_docs` 是要幾份文件（semantic 是 limit，hybrid 是候選池大小）。
pub(crate) async fn vector_leg(
    state: &AppState,
    semantic: &SemanticSearchState,
    query: &str,
    language: Option<&str>,
    requested: Option<Retrieval>,
    route: Route,
    want_docs: u32,
) -> Result<VectorLeg, ApiError> {
    let chunk_state = state.chunk_search.as_deref();
    let mut degraded_reason = None;
    if wants_chunk(requested, chunk_state, route) {
        state.metrics.inc("osint_chunk_search_requests_total", 1);
        match chunk_state {
            None => degraded_reason = Some(DegradeReason::NotConfigured),
            Some(chunk_state) => {
                match chunk_leg(state, semantic, chunk_state, query, want_docs).await? {
                    Ok(leg) => return Ok(leg),
                    Err(reason) => degraded_reason = Some(reason),
                }
            }
        }
        if let Some(reason) = degraded_reason {
            state.metrics.inc("osint_chunk_search_degraded_total", 1);
            state.metrics.inc(
                &format!("osint_chunk_search_degraded_{}_total", reason.as_str()),
                1,
            );
        }
    }

    let mut leg = document_leg(semantic, query, language, want_docs).await?;
    leg.degraded_reason = degraded_reason;
    Ok(leg)
}

/// 三路融合用：只跑段落路、不退回文件路（文件路由呼叫端另外跑）。
/// 計數器與 [`vector_leg`] 共用，降級原因照樣記。
pub(crate) async fn chunk_leg_only(
    state: &AppState,
    semantic: &SemanticSearchState,
    query: &str,
    want_docs: u32,
) -> Result<Result<VectorLeg, DegradeReason>, ApiError> {
    state.metrics.inc("osint_chunk_search_requests_total", 1);
    let result = match state.chunk_search.as_deref() {
        None => Err(DegradeReason::NotConfigured),
        Some(chunk_state) => chunk_leg(state, semantic, chunk_state, query, want_docs).await?,
    };
    if let Err(reason) = result {
        state.metrics.inc("osint_chunk_search_degraded_total", 1);
        state.metrics.inc(
            &format!("osint_chunk_search_degraded_{}_total", reason.as_str()),
            1,
        );
    }
    Ok(result)
}

/// 文件向量路（給三路融合直接呼叫）。
pub(crate) async fn document_leg_only(
    semantic: &SemanticSearchState,
    query: &str,
    language: Option<&str>,
    want_docs: u32,
) -> Result<VectorLeg, ApiError> {
    document_leg(semantic, query, language, want_docs).await
}

/// 段落路。外層 `Result` 是「文件 metadata 回查失敗」這種該照實回錯的錯誤；
/// 內層 `Err` 是可以降級的原因。
async fn chunk_leg(
    state: &AppState,
    semantic: &SemanticSearchState,
    chunk_state: &ChunkSearchState,
    query: &str,
    want_docs: u32,
) -> Result<Result<VectorLeg, DegradeReason>, ApiError> {
    let started = Instant::now();
    let embedded = chunk_state
        .inference
        .embed(
            &[format!("{QUERY_PREFIX}{query}")],
            chunk_schema::DIMENSIONS as usize,
        )
        .await;
    let infer_ms = started.elapsed().as_millis() as u64;
    state
        .metrics
        .inc("osint_chunk_search_inference_ms_sum", infer_ms);
    state.metrics.inc("osint_chunk_search_inference_count", 1);
    let (model, vector) = match embedded {
        Ok((model, mut vectors)) => (model, vectors.pop().unwrap_or_default()),
        Err(err) => {
            let reason = match err {
                InferenceError::Retryable { .. } => DegradeReason::InferenceUnavailable,
                InferenceError::Permanent { .. } => DegradeReason::InferenceRejected,
            };
            tracing::warn!(
                error = %err,
                degraded_reason = reason.as_str(),
                "段落檢索的查詢推論失敗，這次改用文件向量。osint-inference 要回來才會恢復段落檢索"
            );
            return Ok(Err(reason));
        }
    };

    let knn = semantic
        .store
        .vector_search(VectorSearch {
            index: chunk_state.index.clone(),
            field: chunk_schema::F_EMBEDDING.to_string(),
            vector,
            k: chunk_state.k,
            filters: vec![],
            source_includes: Some(vec![
                chunk_schema::F_CHUNK_ID.to_string(),
                chunk_schema::F_DOCUMENT_ID.to_string(),
                chunk_schema::F_SEQ.to_string(),
                chunk_schema::F_TEXT.to_string(),
            ]),
        })
        .await;
    let knn = match knn {
        Ok(hits) => hits,
        Err(err) => {
            tracing::warn!(
                error = %err,
                index = %chunk_state.index,
                "段落 kNN 失敗，這次改用文件向量"
            );
            return Ok(Err(DegradeReason::ChunkSearchFailed));
        }
    };

    let mut ranked = best_chunk_per_document(&knn.hits);
    ranked.truncate(want_docs as usize);
    if ranked.is_empty() {
        tracing::warn!(
            index = %chunk_state.index,
            "段落 index 沒有任何命中（還沒回填？見 GET /api/v1/ops/chunks），這次改用文件向量"
        );
        return Ok(Err(DegradeReason::NoChunkHits));
    }

    let sources = fetch_document_sources(semantic, &ranked).await?;
    let mut chunks = HashMap::with_capacity(ranked.len());
    let mut hits = Vec::with_capacity(ranked.len());
    for (document_id, chunk) in ranked {
        hits.push(SearchHit {
            id: document_id.clone(),
            score: chunk.score,
            // 段落有、文件投影沒有（indexer 落後或已刪）時 metadata 是 null，不丟掉這筆。
            source: sources.get(&document_id).cloned().unwrap_or(Value::Null),
            sort: vec![],
            highlights: Default::default(),
        });
        chunks.insert(document_id, chunk);
    }
    Ok(Ok(VectorLeg {
        hits,
        chunks,
        retrieval: Retrieval::Chunk,
        degraded_reason: None,
        model,
        model_version: INFERENCE_MODEL_VERSION.to_string(),
    }))
}

/// 用 document id 一次回查 `osint-documents`。
async fn fetch_document_sources(
    semantic: &SemanticSearchState,
    ranked: &[(String, MatchedChunk)],
) -> Result<HashMap<String, Value>, ApiError> {
    let ids: Vec<String> = ranked.iter().map(|(id, _)| id.clone()).collect();
    let size = u32::try_from(ids.len()).unwrap_or(u32::MAX);
    let found = semantic
        .store
        .search(StructuredSearch {
            index: semantic.index.clone(),
            expression: None,
            fields: vec![],
            filters: vec![SearchFilter::Terms {
                field: schema::F_DOCUMENT_ID.to_string(),
                values: ids,
            }],
            size,
            search_after: None,
            sort: vec![SortField {
                field: schema::F_DOCUMENT_ID.to_string(),
                ascending: true,
            }],
            highlight_fields: vec![],
            highlight_expression: None,
            normalized: None,
        })
        .await?;
    Ok(found
        .hits
        .into_iter()
        .map(|hit| (hit.id, hit.source))
        .collect())
}

/// 原本的文件向量路（ml-commons）。
async fn document_leg(
    semantic: &SemanticSearchState,
    query: &str,
    language: Option<&str>,
    want_docs: u32,
) -> Result<VectorLeg, ApiError> {
    let model_ref = semantic.embeddings.model_for(language);
    let field = vector_field_for(&model_ref);
    let embedded = semantic
        .embeddings
        .embed(&EmbeddingRequest {
            text: query.to_string(),
            kind: EmbeddingKind::Query,
            language: language.map(str::to_string),
        })
        .await?;
    let hits = semantic
        .store
        .vector_search(VectorSearch {
            index: semantic.index.clone(),
            field: field.to_string(),
            vector: embedded.vector,
            k: want_docs,
            filters: vec![],
            source_includes: None,
        })
        .await?;
    Ok(VectorLeg {
        hits: hits.hits,
        chunks: HashMap::new(),
        retrieval: Retrieval::Document,
        degraded_reason: None,
        model: embedded.model,
        model_version: embedded.model_version,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn chunk_hit(chunk_id: &str, document_id: &str, seq: u64, score: f64) -> SearchHit {
        SearchHit {
            id: chunk_id.into(),
            score: Some(score),
            source: json!({ "document_id": document_id, "seq": seq, "text": format!("t{seq}") }),
            sort: vec![],
            highlights: Default::default(),
        }
    }

    #[test]
    fn dedup_keeps_the_best_chunk_and_first_seen_order() {
        let hits = vec![
            chunk_hit("c1", "d1", 3, 0.95),
            chunk_hit("c2", "d2", 0, 0.93),
            chunk_hit("c3", "d1", 0, 0.91),
            chunk_hit("c4", "d3", 1, 0.90),
            chunk_hit("c5", "d2", 2, 0.89),
        ];
        let ranked = best_chunk_per_document(&hits);
        let ids: Vec<&str> = ranked.iter().map(|(d, _)| d.as_str()).collect();
        assert_eq!(ids, ["d1", "d2", "d3"], "文件排名＝它最好那一段的排名");
        assert_eq!(
            ranked[0].1.chunk_id, "c1",
            "d1 要保留分數最高的 c1，不是後面的 c3"
        );
        assert_eq!(ranked[0].1.seq, Some(3));
        assert_eq!(ranked[0].1.text.as_deref(), Some("t3"));
        assert_eq!(ranked[0].1.score, Some(0.95));
        assert_eq!(ranked[1].1.chunk_id, "c2");
    }

    #[test]
    fn dedup_skips_chunks_without_document_id() {
        let mut broken = chunk_hit("c0", "x", 0, 0.99);
        broken.source = json!({ "seq": 0 });
        let ranked = best_chunk_per_document(&[broken, chunk_hit("c1", "d1", 0, 0.5)]);
        assert_eq!(ranked.len(), 1);
        assert_eq!(ranked[0].0, "d1");
    }

    #[test]
    fn request_overrides_the_per_route_default() {
        let state = ChunkSearchState {
            inference: InferenceClient::new("http://127.0.0.1:1", Duration::from_millis(10))
                .unwrap(),
            index: "osint-chunks".into(),
            k: 200,
            semantic_default: true,
            hybrid_default: false,
        };
        assert!(wants_chunk(None, Some(&state), Route::Semantic));
        assert!(
            !wants_chunk(None, Some(&state), Route::Hybrid),
            "兩條路由的預設各自獨立"
        );
        assert!(wants_chunk(
            Some(Retrieval::Chunk),
            Some(&state),
            Route::Hybrid
        ));
        assert!(!wants_chunk(
            Some(Retrieval::Document),
            Some(&state),
            Route::Semantic
        ));
        assert!(
            !wants_chunk(None, None, Route::Semantic),
            "沒設定段落路、請求也沒要求時走文件向量，不算降級"
        );
        assert!(
            wants_chunk(Some(Retrieval::Chunk), None, Route::Semantic),
            "明確要求段落但沒設定時仍要走進去，才會回報 chunk_search_not_configured"
        );
    }

    #[test]
    fn degrade_reason_strings_are_stable() {
        // 這些字串是 API 契約（degraded_reason）與 metric 名稱的一部分，改名就是破壞性變更。
        assert_eq!(
            DegradeReason::NotConfigured.as_str(),
            "chunk_search_not_configured"
        );
        assert_eq!(
            DegradeReason::InferenceUnavailable.as_str(),
            "inference_unavailable"
        );
        assert_eq!(
            DegradeReason::InferenceRejected.as_str(),
            "inference_rejected"
        );
        assert_eq!(
            DegradeReason::ChunkSearchFailed.as_str(),
            "chunk_search_failed"
        );
        assert_eq!(DegradeReason::NoChunkHits.as_str(), "no_chunk_hits");
    }

    #[test]
    fn retrieval_serializes_snake_case() {
        assert_eq!(
            serde_json::to_value(Retrieval::Chunk).unwrap(),
            json!("chunk")
        );
        assert_eq!(
            serde_json::from_value::<Retrieval>(json!("document")).unwrap(),
            Retrieval::Document
        );
        assert!(serde_json::from_value::<Retrieval>(json!("Chunk")).is_err());
    }
}
