//! 語意切段實驗（ADR-016 階段 5 M3-4）：把 article 文件用 `semantic` 策略切段、算向量，
//! 寫進**實驗索引**，供 `eval/run_chunk_eval.py --index` 跑分。不碰正式 `osint-chunks`、
//! 不寫 PostgreSQL、不發事件。
//!
//! ```text
//! cargo run --release -p chunk-embedder --example semantic_experiment -- \
//!     --percentile 10 --index osint-chunks-exp-semantic-p10 [--limit N] [--drop]
//! ```
//!
//! - 只處理 `object_type = article`、非重複的文件（評估語料的 1,903 篇）。
//! - 索引名稱必須以 `osint-chunks-exp-` 開頭，否則拒絕執行——避免打錯字覆蓋正式索引。
//! - 推論走背景通道（不帶 `X-Priority: interactive`），一次一批、依序送，受推論服務自己的併發上限管。
//! - 每處理 50 份印一次進度；結束印總計（句單位數、段數、推論呼叫數＝「推論倍數」的分子）。
//! - 跑完不會自動刪索引。評估完用 `--drop --limit 0` 或 `curl -XDELETE` 刪（CLAUDE.md §15）。

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use chunk_embedder::InferenceClient;
use chunk_embedder::schema;
use chunker::{
    Chunker, ChunkerConfig, E5_TOKENIZER_SHA256, E5Tokenizer, PASSAGE_PREFIX, embedding_text,
};
use core_config::AppConfig;
use core_model::DocumentType;
use storage_core::conformance::{
    assert_opensearch_identity, load_workspace_dotenv, verify_not_opencti_search,
};
use storage_core::{ChunkStore, RelationalStore, SearchDocument, SearchStore};
use storage_opensearch::OpenSearchStore;
use storage_postgres::PostgresCanonicalStore;

const INDEX_PREFIX: &str = "osint-chunks-exp-";
const BATCH: usize = 8;
const PAGE: u32 = 200;

struct Args {
    percentile: f32,
    index: String,
    limit: Option<usize>,
    drop: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut percentile = None;
    let mut index = None;
    let mut limit = None;
    let mut drop = false;
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--percentile" => {
                percentile = Some(
                    it.next()
                        .and_then(|v| v.parse::<f32>().ok())
                        .filter(|p| (0.0..=100.0).contains(p))
                        .ok_or("--percentile 要 0～100 的數字")?,
                );
            }
            "--index" => index = it.next(),
            "--limit" => {
                limit = Some(
                    it.next()
                        .and_then(|v| v.parse().ok())
                        .ok_or("--limit 要非負整數")?,
                );
            }
            "--drop" => drop = true,
            other => return Err(format!("不認得的參數 {other}")),
        }
    }
    let index = index.ok_or("缺 --index")?;
    if !index.starts_with(INDEX_PREFIX) || index.len() == INDEX_PREFIX.len() {
        return Err(format!(
            "--index 必須以 {INDEX_PREFIX} 開頭（實際 {index}）——這支只寫實驗索引"
        ));
    }
    Ok(Args {
        percentile: percentile.ok_or("缺 --percentile")?,
        index,
        limit,
        drop,
    })
}

async fn embed_all(
    inference: &InferenceClient,
    inputs: &[String],
    calls: &mut u64,
) -> Result<(String, Vec<Vec<f32>>), String> {
    let mut model = String::new();
    let mut out = Vec::with_capacity(inputs.len());
    for batch in inputs.chunks(BATCH) {
        let mut delay = Duration::from_millis(500);
        loop {
            match inference.embed(batch, schema::DIMENSIONS as usize).await {
                Ok((m, v)) => {
                    model = m;
                    out.extend(v);
                    *calls += batch.len() as u64;
                    break;
                }
                Err(chunk_embedder::InferenceError::Retryable { reason, .. }) => {
                    eprintln!(
                        "推論暫時不可用（{reason}），{} ms 後重試",
                        delay.as_millis()
                    );
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
                Err(err) => return Err(format!("推論永久錯誤：{err}")),
            }
        }
    }
    Ok((model, out))
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("{err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    load_workspace_dotenv();
    let args = parse_args()?;
    indexer::script::init().map_err(|e| format!("簡繁轉換器初始化失敗：{e}"))?;
    let cfg = AppConfig::load().map_err(|e| e.to_string())?;

    let dsn = cfg
        .storage
        .canonical
        .dsn_secret_ref
        .resolve()
        .map_err(|e| e.to_string())?;
    let store = PostgresCanonicalStore::connect(&dsn, 4)
        .await
        .map_err(|e| e.to_string())?;
    let url = &cfg.storage.search.url;
    verify_not_opencti_search(url).map_err(|e| e.to_string())?;
    let search = OpenSearchStore::connect(url).map_err(|e| e.to_string())?;
    let info = search.cluster_info().await.map_err(|e| e.to_string())?;
    assert_opensearch_identity(&info).map_err(|e| e.to_string())?;

    if args.drop {
        let existed = search
            .delete_index(&args.index)
            .await
            .map_err(|e| e.to_string())?;
        println!(
            "已刪除 {}（原本{}存在）",
            args.index,
            if existed { "" } else { "不" }
        );
    }
    if args.limit == Some(0) {
        return Ok(());
    }
    search
        .ensure_index_with(
            &args.index,
            &schema::index_settings(),
            &schema::index_mappings(),
        )
        .await
        .map_err(|e| format!("建立 {} 失敗：{e}", args.index))?;

    let wc = &cfg.chunk_worker;
    let tokenizer = Arc::new(
        E5Tokenizer::load(
            std::path::Path::new(&wc.tokenizer_path),
            E5_TOKENIZER_SHA256,
        )
        .map_err(|e| format!("載入 tokenizer（{}）失敗：{e}", wc.tokenizer_path))?,
    );
    let chunker = Chunker::new(
        tokenizer,
        ChunkerConfig {
            target_tokens: wc.target_tokens,
            overlap_tokens: wc.overlap_tokens,
            max_model_tokens: wc.max_model_tokens,
            max_header_tokens: wc.max_header_tokens,
            max_source_bytes: wc.max_source_bytes,
        },
    )
    .map_err(|e| e.to_string())?;
    let inference = InferenceClient::new(
        &cfg.chunk_embedder.inference_url,
        Duration::from_secs(cfg.chunk_embedder.inference_timeout_secs),
    )?;

    let started = Instant::now();
    let (mut docs, mut units_total, mut chunks_total, mut calls, mut skipped) =
        (0usize, 0u64, 0u64, 0u64, 0usize);
    let mut after = None;
    'pages: loop {
        let page = store
            .list_documents_filtered(Some(DocumentType::Article), false, after, PAGE)
            .await
            .map_err(|e| e.to_string())?;
        let Some(last) = page.last() else { break };
        after = Some(last.id);
        for document in page {
            if args.limit.is_some_and(|l| docs >= l) {
                break 'pages;
            }
            let units = chunker
                .semantic_units(&document)
                .map_err(|e| e.to_string())?;
            if units.is_empty() {
                skipped += 1;
                continue;
            }
            let inputs: Vec<String> = units
                .iter()
                .map(|u| format!("{PASSAGE_PREFIX}{}", u.text.trim()))
                .collect();
            let (_, vectors) = embed_all(&inference, &inputs, &mut calls).await?;
            let out = chunker
                .chunk_semantic(&document, &vectors, args.percentile, Utc::now())
                .map_err(|e| e.to_string())?;
            let chunk_inputs: Vec<String> = out
                .chunks
                .iter()
                .map(|c| {
                    format!(
                        "{PASSAGE_PREFIX}{}",
                        embedding_text(c.header.as_deref(), &c.text)
                    )
                })
                .collect();
            let (model, chunk_vectors) = embed_all(&inference, &chunk_inputs, &mut calls).await?;
            let collection_ids = store
                .document_collection_ids(document.id)
                .await
                .map_err(|e| e.to_string())?;
            let bulk: Vec<SearchDocument> = out
                .chunks
                .iter()
                .zip(chunk_vectors)
                .map(|(c, v)| SearchDocument {
                    index: args.index.clone(),
                    id: c.id.to_string(),
                    body: chunk_embedder::chunk_body(c, &document, &collection_ids, &model, v),
                })
                .collect();
            let result = search.bulk_index(bulk).await.map_err(|e| e.to_string())?;
            if result.errors > 0 {
                return Err(format!(
                    "文件 {} bulk 失敗 {} 筆：{:?}",
                    document.id,
                    result.errors,
                    result.failures.first()
                ));
            }
            docs += 1;
            units_total += units.len() as u64;
            chunks_total += out.chunks.len() as u64;
            if docs % 50 == 0 {
                println!(
                    "進度 {docs} 份，{chunks_total} 段，推論 {calls} 次，{:.0}s",
                    started.elapsed().as_secs_f64()
                );
            }
        }
    }
    let multiple = if chunks_total == 0 {
        0.0
    } else {
        calls as f64 / chunks_total as f64
    };
    println!(
        "完成 {}：P{} 文件 {docs} 份（無內容跳過 {skipped}），句單位 {units_total}，段 {chunks_total}（平均 {:.2} 段／份），\
         推論 {calls} 次（推論倍數 {multiple:.2}），耗時 {:.0}s",
        args.index,
        args.percentile,
        if docs == 0 {
            0.0
        } else {
            chunks_total as f64 / docs as f64
        },
        started.elapsed().as_secs_f64()
    );
    Ok(())
}
