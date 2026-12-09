//! `osint-api`：V0.1 API skeleton。

use std::net::SocketAddr;
use std::sync::Arc;

use std::time::Duration;

use chrono::Duration as ChronoDuration;
use connector_sdk::StoreEvidenceSink;
use core_api::{
    AUDIT_JOBS_PURGE, AppState, AuthState, AutoApprovalState, BackendCheck, BrokerCheck, ErrorBody,
    GraphProjectionState, ImportState, PostgresReady, QueueBinding, QueueInspector, ReadyCheck,
    ReadyProbe, SemanticSearchState, SharedGraphStore, SharedObjects, SharedStore,
    SharedTokenStore, event_outbox_loop, router, warn_unimplemented_hybrid_weights,
};
use core_config::AppConfig;
use core_events::EventProducer;
use core_jobs::{JobRetention, JobService};
use core_observability::{MetricsRegistry, init_tracing};
use core_security::{AuditEntry, AuditLog, JwtService};
use merge::MergeService;
use resolver::{GraphContextResolver, ReferenceListWiring, ResolverService};
use storage_core::conformance::{
    assert_opensearch_identity, load_workspace_dotenv, verify_not_opencti_search,
};
use storage_core::mock::MockEmbeddingProvider;
use storage_postgres::{PostgresApiTokenStore, PostgresAuditLog, PostgresCanonicalStore};
use tokio::net::TcpListener;

/// 查一個 consumer group lag 的逾時。
///
/// 短是刻意的：`/ops/queues` 要查 11 筆 (group, topic)（平行查，見 `ops::queues`），每筆都可能要打好幾次 broker。
/// 逾時設長的話 Redpanda 掛掉時運維看到的會是「這個頁面沒反應」
/// 而不是「Redpanda 連不上」，而且會撞到 router 的 30 秒請求逾時（回 408）。
const LAG_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

#[tokio::main]
async fn main() {
    load_workspace_dotenv();
    if let Err(err) = init_tracing("info,rdkafka=warn,librdkafka=warn") {
        eprintln!("tracing 已初始化：{err}");
    }

    if let Err(err) = run().await {
        tracing::error!(error = %err, "osint-api 結束");
        eprintln!("{err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    // 查詢端與 indexer 共用同一套簡繁轉換。載入失敗就不要起來：
    // 起來了卻用未轉換的查詢字串，繁體問句會靜默漏掉簡體文件。
    indexer::script::init()?;
    // 名單 key（ADR-018 M-b）也靠 t2s；載入失敗不能起來，理由同上。
    name_lexicon::init().map_err(|err| err.to_string())?;
    let cfg = AppConfig::load().map_err(|err| err.to_string())?;
    let jwt_secret = cfg
        .auth
        .jwt_secret_ref
        .resolve()
        .map_err(|err| err.to_string())?;
    let jwt = JwtService::new(
        jwt_secret.as_bytes(),
        cfg.auth.jwt_issuer.clone(),
        ChronoDuration::seconds(cfg.auth.jwt_ttl_secs as i64),
    )
    .map_err(|err| err.to_string())?;

    let producer = match EventProducer::connect(&cfg.broker.brokers, "core-api") {
        Ok(p) => Some(Arc::new(p)),
        Err(err) => {
            tracing::warn!(error = %err, "Redpanda 未連上；Job 派工不會發 event");
            None
        }
    };

    // 提前建，讓 assemble_auto_approval 能把同一份 registry 灌進 LLM
    // admission metrics；後面 AppState 也用這一份，不要 new 第二次。
    let metrics = MetricsRegistry::new();

    let mut shared_objects: Option<SharedObjects> = None;
    // `/api/v1/ops/health` 要敲的後端。**用具體型別建**：
    // `Arc<dyn RelationalStore>` 沒辦法直接當成 `Arc<dyn HealthProvider>`
    // （trait object 之間不能互轉），而這裡手上正好有具體的 store。
    let mut health_checks: Vec<Arc<dyn ReadyCheck>> = Vec::new();
    let mut missing: Vec<&'static str> = Vec::new();

    // 連不上就整個行程結束（見 connect_postgres_with_retry）。舊版在這裡失敗時會降級成
    // 記憶體版稽核與 token、`/ready` 回 always-ready——那個狀態已經不存在。
    let store = connect_postgres_with_retry(&cfg).await?;
    // 稽核與 token 落到 `audit_log` / `api_tokens`（migration 0006）。
    // 兩者共用 canonical store 的連線池，不另開池。
    let audit: Arc<dyn AuditLog> = Arc::new(PostgresAuditLog::new(&store));
    let audit_for_retention = cfg.retention.jobs.enabled.then(|| audit.clone());
    let tokens: SharedTokenStore = Arc::new(PostgresApiTokenStore::new(&store));
    // 一份 Arc 給所有 handler 用（AppState.store 與 ImportState.store 是同一個）。
    let shared: SharedStore = Arc::new(store.clone());
    let shared_store: Option<SharedStore> = Some(shared.clone());
    // 共現對帳只依賴 Postgres（上面已重試連上），所以是 Option 不是 Late。
    let cooccurrence = Some(Arc::new(core_api::CooccurrenceOpsState {
        store: Arc::new(store.clone()) as Arc<dyn storage_core::ChunkEntityStore + Send + Sync>,
    }));

    let ready = ReadyProbe::new(vec![Arc::new(PostgresReady {
        store: store.clone(),
    })]);
    health_checks.push(Arc::new(BackendCheck::new(
        "postgres",
        Arc::new(store.clone()),
    )));

    // 匯入另外需要物件儲存。物件儲存沒接上時只有 /api/v1/import 回 503，
    // 其他路由照常——沒有理由讓查詢功能陪著一起掛掉。
    let import = match connect_objects(&cfg).await {
        Ok(objects) => {
            shared_objects = Some(Arc::new(objects.clone()));
            health_checks.push(Arc::new(BackendCheck::new(
                "object_store",
                Arc::new(objects.clone()),
            )));
            Some(Arc::new(ImportState {
                store: shared,
                // sink 用**具體型別**組裝：`StoreEvidenceSink<R, O>` 要求
                // `R: RelationalStore`，而 `Arc<dyn RelationalStore>` 本身
                // 沒有實作那個 trait（沒有 blanket impl）。這裡手上正好有
                // 具體的 store，不需要為此加一層 wrapper。
                sink: Arc::new(StoreEvidenceSink::new(store.clone(), objects)),
                producer: producer.clone(),
            }))
        }
        Err(err) => {
            tracing::warn!(error = %err, "物件儲存未連上；POST /api/v1/import 會回 503");
            missing.push("object_store");
            None
        }
    };
    let jobs = Some(Arc::new(JobService::new(store.clone(), producer.clone())));
    let store_for_retention = cfg.retention.jobs.enabled.then(|| store.clone());
    let merge = Some(Arc::new(MergeService::new(store.clone(), producer.clone())));
    // MockEmbeddingProvider::unsupported() 讓 semantic_similarity 誠實回空，
    // 不是假裝已接上。graph_context 不在 ResolverService 上，見下方
    // 獨立的 graph_resolver。
    // 名單 store：API（/reference-lists）與 resolver 的 reference_list 方法共用同一份 handle。
    let reference_lists: core_api::SharedReferenceLists = Arc::new(store.clone());
    // ADR-018 M-c：設定有誤（不認識的型別）→ 函式內記 error 並強制停用，不擋啟動。
    let reference_list_config = resolver::assemble_reference_list_config(
        &reference_list_settings(&cfg.resolver.reference_list),
        "core-api",
    );
    // active 版本的 key 規則過時 → warn。查詢失敗也只記 warn（函式內處理），不擋啟動。
    resolver::warn_stale_reference_lists(&*reference_lists, "core-api").await;
    let resolver = Some(Arc::new(
        ResolverService::new(store.clone(), MockEmbeddingProvider::unsupported())
            .with_reference_lists(
                ReferenceListWiring {
                    store: reference_lists.clone(),
                    config: reference_list_config,
                },
                Some(metrics.clone()),
            ),
    ));
    let auto_approval = Some(Arc::new(assemble_auto_approval(
        store.clone(),
        producer.clone(),
        &cfg.auto_approval,
        &cfg.ai_gateway.pressure,
        metrics.clone(),
    )));

    // graph_resolver、graph、graph_projection 共用**同一次** `connect_graph`——不要連兩次。
    // `Neo4jStore` 是 Clone（連線池 handle），clone 很便宜。
    // 三者跟 resolver 都是獨立的可用性：Neo4j 沒接上只讓
    // POST /entities/{id}/resolve/graph-context、/graph/* 讀取路由與 /ops/graph 回 503，
    // resolve_entity 的另外幾個方法不受影響。
    let (graph_resolver, graph, graph_projection) = {
        match connect_graph(&cfg).await {
            Ok(neo4j) => {
                // Bolt 健康檢查用同一個 clone，不要再開第二次連線。
                // 名字刻意是 `neo4j_bolt`：現有 HTTP 檢查已經叫 `neo4j`，兩筆獨立。
                // `Arc::new(neo4j.clone())` 從具體型別建 `Arc<dyn HealthProvider>`，
                // 不要寫 trait upcasting（workspace 鎖 1.85，upcasting 1.86 才穩定）。
                health_checks.push(Arc::new(BackendCheck::new(
                    "neo4j_bolt",
                    Arc::new(neo4j.clone()),
                )));
                let graph: SharedGraphStore = Arc::new(neo4j.clone());
                let graph_projection = Some(Arc::new(GraphProjectionState {
                    store: Arc::new(neo4j.clone())
                        as Arc<dyn storage_core::ProjectionStore + Send + Sync>,
                    projection: cfg.graph_worker.projection.clone(),
                    counts: Some(Arc::new(neo4j.clone())
                        as Arc<dyn storage_core::GraphProjectionCounts + Send + Sync>),
                    source: Some(Arc::new(store.clone())
                        as Arc<dyn storage_core::GraphSourceCounts + Send + Sync>),
                }));
                let resolver = Arc::new(GraphContextResolver::new(store.clone(), neo4j));
                (Some(resolver), Some(graph), graph_projection)
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "Neo4j 未連上；POST /api/v1/entities/{{id}}/resolve/graph-context \
                     與 GET／POST /api/v1/graph/* 讀取路由、GET /api/v1/ops/graph 會回 503"
                );
                missing.push("neo4j");
                missing.push("neo4j_bolt");
                (None, None, None)
            }
        }
    };

    // 搜尋接不上時只有搜尋類路由回 503，其他路由照常——沒有理由讓 Job 查詢陪著
    // 搜尋投影一起掛掉。但也**不能只連一次**（KNOWN_GAPS §29）：OpenSearch 冷開機
    // 要 2～3 分鐘，主機重開機時 osint-api 一定比它早起來。所以這裡先試一次，
    // 沒接上就交給背景任務重試，接上後掛進 slot，handler 下一個請求就看得到。
    //
    // 語意搜尋跟全文搜尋分開：ml-commons 模型比 HTTP 晚約 40 秒就緒，各自重試、
    // 各自掛上；模型沒部署時只有 semantic／similar／hybrid 回 503，不連帶 BM25。
    // 段落對帳（`chunks`）重用全文搜尋那條 OpenSearch 連線（同一叢集，已驗過身分）。
    let search: core_api::Late<core_api::SearchState> = core_api::Late::empty();
    let chunks: core_api::Late<core_api::ChunkOpsState> = core_api::Late::empty();
    let semantic_search: core_api::Late<SemanticSearchState> = core_api::Late::empty();
    health_checks.push(Arc::new(core_api::LateCheck::new(
        "opensearch",
        search.clone(),
        |s: &core_api::SearchState| Arc::new(s.store.clone()),
    )));
    health_checks.push(Arc::new(core_api::LateCheck::new(
        "opensearch_ml",
        semantic_search.clone(),
        |s: &SemanticSearchState| Arc::new(s.store.clone()),
    )));
    let chunk_store = Arc::new(store.clone()) as Arc<dyn storage_core::ChunkStore + Send + Sync>;
    let attach_search = {
        let (search, chunks, index) = (
            search.clone(),
            chunks.clone(),
            cfg.chunk_embedder.index.clone(),
        );
        move |state: core_api::SearchState| {
            chunks.set(Arc::new(core_api::ChunkOpsState {
                store: chunk_store.clone(),
                search: state.store.clone(),
                index: index.clone(),
            }));
            search.set(Arc::new(state));
        }
    };
    let attach_semantic = {
        let semantic_search = semantic_search.clone();
        move |state: SemanticSearchState| {
            semantic_search.set(Arc::new(state));
        }
    };
    match connect_search(&cfg).await {
        Ok(state) => attach_search(state),
        Err(err) => {
            tracing::warn!(
                error = %err,
                "OpenSearch 未連上，背景重試中；接上前 POST /api/v1/search 與 /ops/chunks 回 503"
            );
            let cfg = cfg.clone();
            tokio::spawn(retry_until_connected(
                "opensearch",
                move || {
                    let cfg = cfg.clone();
                    async move { connect_search(&cfg).await }
                },
                attach_search,
            ));
        }
    }
    match connect_semantic_search(&cfg).await {
        Ok(state) => attach_semantic(state),
        Err(err) => {
            tracing::warn!(
                error = %err,
                "語意搜尋未接上（OpenSearch 或 ml-commons），背景重試中；接上前 \
                 POST /api/v1/search/semantic、GET /api/v1/objects/{{id}}/similar 與 \
                 POST /api/v1/search/hybrid 回 503"
            );
            let cfg = cfg.clone();
            tokio::spawn(retry_until_connected(
                "opensearch_ml",
                move || {
                    let cfg = cfg.clone();
                    async move { connect_semantic_search(&cfg).await }
                },
                attach_semantic,
            ));
        }
    }

    // Redis 在 V0.1 沒有 API 路由用到它（它是 collector／worker 的節流與去重快取），
    // 但運維要看得到它活著——pipeline 會因為它掛掉而變慢卻不報錯。
    match connect_cache(&cfg) {
        Ok(cache) => health_checks.push(Arc::new(BackendCheck::new("redis", Arc::new(cache)))),
        Err(err) => {
            tracing::warn!(error = %err, "Redis 未連上；GET /api/v1/ops/health 會標示為未設定");
            missing.push("redis");
        }
    }

    match &producer {
        Some(producer) => health_checks.push(Arc::new(BrokerCheck::new(producer.clone()))),
        None => missing.push("redpanda"),
    }

    // Neo4j HTTP 探活（7474）。Bolt 探活是上面 `connect_graph` 成功時推進去的
    // `neo4j_bolt`（`BackendCheck` 跑 `RETURN 1`），兩個檢查各自獨立。
    //
    // 空字串 = 刻意未設定（例如還沒起 Neo4j 的環境），列進 not_configured
    // 而不是每次 health 都去連一個不存在的位址然後報 down。
    //
    // `connect_graph` 失敗時已經把 "neo4j" 推進 missing——不要再推一次，
    // 否則 `/ops/health` 的 `not_configured` 會出現兩個 neo4j。
    let graph_url = cfg.storage.graph.http_url.trim();
    if !missing.contains(&"neo4j") {
        if graph_url.is_empty() {
            tracing::info!(
                "[storage.graph].http_url 未設定；GET /api/v1/ops/health 會標示為未設定"
            );
            missing.push("neo4j");
        } else {
            match core_api::GraphCheck::new(graph_url) {
                Some(check) => health_checks.push(Arc::new(check)),
                None => {
                    tracing::warn!(
                        url = graph_url,
                        "Neo4j 探針建立失敗（HTTP client 無法建立）；\
                         GET /api/v1/ops/health 會標示為未設定"
                    );
                    missing.push("neo4j");
                }
            }
        }
    }

    // `GET /api/v1/ops/queues`。與 producer 分開建：producer 連不上時 lag 探針
    // 仍然值得建起來（它自己會回報查不到），但 broker 位址設定錯誤要在這裡就講清楚。
    let queues = match core_events::GroupLagProbe::new(&cfg.broker.brokers, LAG_PROBE_TIMEOUT) {
        Ok(probe) => Some(Arc::new(QueueInspector {
            probe,
            bindings: queue_bindings(&cfg),
        })),
        Err(err) => {
            tracing::warn!(error = %err, "consumer group lag 探針未建立；GET /api/v1/ops/queues 會回 503");
            None
        }
    };

    warn_unimplemented_hybrid_weights(&cfg.search_hybrid);

    // 段落檢索（M3-1）。這裡只建 HTTP client，不連 osint-inference：推論服務不在時
    // 每次查詢降級回文件向量，不該讓 API 起不來。段落路需要語意搜尋那條 OpenSearch 連線，
    // 但不必在這裡看它：段落路只在 semantic／hybrid handler 裡用，那時語意搜尋一定已經接上
    // （沒接上 handler 先回 503）。所以無條件建，語意搜尋晚接上時段落路也跟著能用。
    let chunk_search = match core_api::ChunkSearchState::new(&cfg.search_chunks) {
        Ok(state) => Some(Arc::new(state)),
        Err(err) => {
            tracing::warn!(
                error = %err,
                "段落檢索的推論 client 建立失敗；semantic／hybrid 會一律走文件向量"
            );
            None
        }
    };

    let state = AppState {
        metrics: metrics.clone(),
        auth: AuthState {
            jwt: Arc::new(jwt),
            tokens,
        },
        audit,
        store: shared_store,
        objects: shared_objects,
        jobs,
        merge,
        resolver,
        auto_approval,
        graph_resolver,
        graph,
        graph_projection,
        chunks,
        cooccurrence,
        reference_lists: Some(reference_lists),
        reference_lists_config: cfg.reference_lists.clone(),
        import,
        search,
        semantic_search,
        hybrid_weights: cfg.search_hybrid.clone(),
        chunk_search,
        ready,
        // 沒接上的後端不會變成「壞掉」，而是列進 `backends_missing`——
        // 「沒設定」與「壞了」的下一步完全不同。
        backends: ReadyProbe::new(health_checks),
        queues,
        backends_missing: missing,
        rate_limit_per_second: cfg.http.rate_limit_per_second,
        request_body_limit_bytes: cfg.http.request_body_limit_bytes,
        import_config: cfg.import.clone(),
        stix_config: cfg.stix.clone(),
        auto_approval_max_concurrent: cfg.auto_approval.llm.max_concurrent,
        object_bucket: cfg.storage.object.bucket.clone(),
        collector: cfg.collector.clone(),
        retention_jobs: cfg.retention.jobs.clone(),
        rate_limiter: core_api::RateLimiter::new(cfg.http.rate_limit_per_second),
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let retention_shutdown = shutdown_rx.clone();
    let outbox_shutdown = shutdown_rx.clone();
    drop(shutdown_rx);
    if let (Some(store_for_retention), Some(audit_for_retention)) =
        (store_for_retention, audit_for_retention)
    {
        tokio::spawn(job_retention_loop(
            store_for_retention,
            cfg.retention.jobs.clone(),
            metrics.clone(),
            audit_for_retention,
            retention_shutdown,
        ));
    } else {
        drop(retention_shutdown);
        tracing::info!("[retention.jobs] enabled=false，不啟動背景清除");
    }

    if cfg.event_outbox.enabled {
        match producer.clone() {
            Some(producer) => {
                let outbox_store = store.clone();
                let outbox_metrics = metrics.clone();
                let outbox_cfg = cfg.event_outbox.clone();
                tokio::spawn(async move {
                    event_outbox_loop(
                        outbox_store,
                        producer,
                        outbox_cfg,
                        outbox_metrics,
                        outbox_shutdown,
                    )
                    .await;
                });
            }
            None => {
                drop(outbox_shutdown);
                tracing::warn!(
                    "Redpanda 未連上；event_outbox 列仍會寫入，但不啟動郵差。\
                     事件會一直待送。請確認 [broker].brokers 與容器 osint-core-redpanda-1 在跑後重啟 osint-api"
                );
            }
        }
    } else {
        drop(outbox_shutdown);
        tracing::info!("[event_outbox] enabled=false，不啟動郵差（業務路徑仍會寫 outbox 列）");
    }

    let app = router(state).fallback(fallback);
    let addr: SocketAddr = cfg
        .http
        .bind
        .parse()
        .map_err(|err| format!("http.bind `{}` 不是合法位址：{err}", cfg.http.bind))?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|err| format!("綁定 {addr} 失敗：{err}。請改 config [http].bind 或釋放該埠"))?;
    tracing::info!(%addr, "osint-api 開始聽");
    // `into_make_service_with_connect_info` 是為了讓 auth middleware 拿得到 TCP peer IP
    // 寫進稽核。少了它 `audit_log.ip` 會全部是 NULL，而且完全不會報錯——
    // 查「那些 401 是從哪裡來的」時才會發現沒有資料。
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    })
    .await
    .map_err(|err| format!("伺服器結束：{err}"))
}

/// 第一次先等一個 interval，避免 API 一啟動就對大表 DELETE。
/// 錯誤只 warn，不讓背景任務把行程拉下來。有刪才寫稽核（actor=`system`）。
async fn job_retention_loop(
    store: PostgresCanonicalStore,
    config: core_config::RetentionJobsConfig,
    metrics: MetricsRegistry,
    audit: Arc<dyn AuditLog>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let interval = Duration::from_secs(config.interval_secs);
    tracing::info!(
        interval_secs = config.interval_secs,
        batch = config.batch,
        "jobs 保留期限背景任務已啟動；第一次清除會等一個 interval"
    );
    tokio::select! {
        _ = tokio::time::sleep(interval) => {}
        _ = shutdown.changed() => return,
    }
    let retention = JobRetention::new(config);
    loop {
        if *shutdown.borrow() {
            return;
        }
        match retention.run_once(&store, false).await {
            Ok(report) => {
                if report.deleted > 0 {
                    metrics.inc("osint_jobs_purged_total", report.deleted);
                    let entry = AuditEntry::new("system", AUDIT_JOBS_PURGE, "job", None, "success")
                        .with_metadata(serde_json::json!({
                            "dry_run": false,
                            "deleted": report.deleted,
                            "counted": report.counted,
                            "truncated": report.truncated,
                            "batches": report.batches,
                            "source": "scheduler",
                        }));
                    if let Err(err) = audit.append(entry).await {
                        tracing::warn!(error = %err, "jobs 保留期限稽核寫入失敗");
                    }
                    tracing::info!(
                        deleted = report.deleted,
                        truncated = report.truncated,
                        batches = report.batches,
                        "jobs 保留期限已清除一批"
                    );
                }
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "jobs 保留期限清除失敗；下次 interval 再試。\
                     請確認 Postgres 可連、migration 0019 已套用"
                );
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown.changed() => return,
        }
    }
}

/// `GET /api/v1/ops/queues` 要查哪幾個 (service, group, topic)。
///
/// **group 名稱一律從設定讀**，不要在這裡寫死字串：運維改了
/// `[normalizer].consumer_group` 卻沒改這裡的話，面板會去查一個不存在的 group
/// 並永遠回 lag 0——看起來完全正常的假綠燈。
///
/// topic 則是寫死的：那是每個服務訂閱哪個 topic 的事實（見各服務的 main.rs），
/// 不是設定項。
fn queue_bindings(cfg: &AppConfig) -> Vec<QueueBinding> {
    vec![
        QueueBinding {
            service: "normalizer",
            group: cfg.normalizer.consumer_group.clone(),
            topic: core_events::EventTopic::RawCollected.as_str(),
        },
        QueueBinding {
            service: "deduplicator",
            group: cfg.deduplicator.consumer_group.clone(),
            topic: core_events::EventTopic::ObjectNormalized.as_str(),
        },
        QueueBinding {
            service: "entity-worker",
            group: cfg.entity_worker.consumer_group.clone(),
            topic: core_events::EventTopic::DedupCompleted.as_str(),
        },
        QueueBinding {
            service: "indexer",
            group: cfg.indexer.consumer_group.clone(),
            topic: core_events::EventTopic::EntityExtracted.as_str(),
        },
        QueueBinding {
            service: "chunk-worker",
            group: cfg.chunk_worker.consumer_group.clone(),
            topic: core_events::EventTopic::DedupCompleted.as_str(),
        },
        QueueBinding {
            service: "chunk-embedder",
            group: cfg.chunk_embedder.consumer_group.clone(),
            topic: core_events::EventTopic::DocumentChunked.as_str(),
        },
        // cooccurrence-worker 同一個 group 訂兩個 topic（`crates/cooccurrence-worker/src/main.rs`），
        // lag 按 (group, topic) 算，所以拆兩筆。
        QueueBinding {
            service: "cooccurrence-worker",
            group: cfg.cooccurrence_worker.consumer_group.clone(),
            topic: core_events::EventTopic::EntityExtracted.as_str(),
        },
        QueueBinding {
            service: "cooccurrence-worker",
            group: cfg.cooccurrence_worker.consumer_group.clone(),
            topic: core_events::EventTopic::DocumentChunked.as_str(),
        },
        QueueBinding {
            service: "embedding-worker",
            group: cfg.embedding_worker.consumer_group.clone(),
            topic: core_events::EventTopic::EntityExtracted.as_str(),
        },
        // graph-worker 同一個 group 訂三個 topic（`crates/graph-worker/src/main.rs`），
        // lag 是按 (group, topic) 算的，所以拆三筆。
        QueueBinding {
            service: "graph-worker",
            group: cfg.graph_worker.consumer_group.clone(),
            topic: core_events::EventTopic::RelationshipChanged.as_str(),
        },
        QueueBinding {
            service: "graph-worker",
            group: cfg.graph_worker.consumer_group.clone(),
            topic: core_events::EventTopic::CooccurrenceChanged.as_str(),
        },
        QueueBinding {
            service: "graph-worker",
            group: cfg.graph_worker.consumer_group.clone(),
            topic: core_events::EventTopic::JobDispatched.as_str(),
        },
        // job.dispatched 由三個 worker 各用自己的 group 訂（各自只認自己的 job type），
        // 所以三筆 lag 互不相干：graph-worker 的 lag 不代表 stix 的工作沒被處理。
        QueueBinding {
            service: "stix-worker",
            group: cfg.stix_worker.consumer_group.clone(),
            topic: core_events::EventTopic::JobDispatched.as_str(),
        },
        QueueBinding {
            service: "discovery-worker",
            group: cfg.discovery_worker.consumer_group.clone(),
            topic: core_events::EventTopic::JobDispatched.as_str(),
        },
    ]
}

/// 從 `[auto_approval]` 組 [`AutoApprovalState`]。
///
/// `[resolver.reference_list]` → resolver 的原始設定。只是抄欄位：resolver 不依賴 `core-config`，
/// 檢查與 log 都在 `resolver::assemble_reference_list_config`（stix-worker 走同一支）。
fn reference_list_settings(
    section: &core_config::ResolverReferenceListSection,
) -> resolver::ReferenceListSettings {
    resolver::ReferenceListSettings {
        enabled: section.enabled,
        entity_types: section.entity_types.clone(),
        max_keys_per_entity: section.max_keys_per_entity,
        max_entries_per_key: section.max_entries_per_key,
        max_entries_total: section.max_entries_total,
        max_name_lookups: section.max_name_lookups,
        max_candidates: section.max_candidates,
    }
}

/// 門檻不自洽時強制停用（`core-config` 沒有 `tracing`，警告只能在這裡發）。
/// 不論 `enabled` 是不是 true 都會組出 evaluator：關閉路徑是
/// [`resolver::AutoApprovalEvaluator::evaluate_pair`] 立刻回 `Disabled`，
/// 組裝成本幾乎為零，handler 也不用再分「沒組」與「組了但關著」兩種 `None`。
fn assemble_auto_approval(
    store: PostgresCanonicalStore,
    producer: Option<Arc<EventProducer>>,
    section: &core_config::AutoApprovalSection,
    pressure: &core_config::AiGatewayPressureSection,
    metrics: MetricsRegistry,
) -> AutoApprovalState {
    // ADR-018 Q7：白名單含未知名稱 → 強制停用；含多段方法 → warn（函式內記 log）。
    let methods_ok =
        !section.enabled || resolver::vet_eligible_methods(&section.eligible_methods, "core-api");
    let effectively_enabled = section.enabled && section.thresholds_are_sane() && methods_ok;
    if section.enabled && !section.thresholds_are_sane() {
        tracing::error!(
            auto_confirm_score = section.auto_confirm_score,
            llm_review_score = section.llm_review_score,
            "auto_approval.enabled=true 但門檻不自洽（auto_confirm_score 應該 \
             >= llm_review_score），已強制停用自動核准，所有候選維持 Pending"
        );
    }
    if effectively_enabled {
        tracing::warn!(
            auto_confirm_score = section.auto_confirm_score,
            llm_review_score = section.llm_review_score,
            llm_enabled = section.llm.enabled,
            "AI 輔助自動核准已啟用（ADR-012）。門檻未經真實 OSINT 語料驗證，\
             見 docs/adr/ADR-012-ai-assisted-auto-approval.md。建議上線初期定期 \
             抽查 merge_history WHERE auto_approval_audit IS NOT NULL"
        );
    }
    let llm_provider = ai_gateway::OpenAiCompatibleLlmProvider::new(
        &ai_gateway::OpenAiCompatibleLlmProviderConfig {
            enabled: effectively_enabled && section.llm.enabled,
            base_url: section.llm.base_url.clone(),
            timeout: std::time::Duration::from_secs(section.llm.timeout_secs),
            max_concurrent: section.llm.max_concurrent,
            max_retries: 0,
            rate_limit_per_second: None,
            // P0 是互動請求，不該完全沒有名額，但也不該獨佔太多。這輪沒有
            // 真實壓測數據，2 是保守起點。
            p0_reserved_capacity: 2,
            // 沿用既有 max_concurrent，避免既有配置的並發效果縮水。
            shared_capacity: section.llm.max_concurrent,
            metrics: Some(metrics),
            // AutoApproval 帳戶是 System，不會打到這個後端；注入是為了
            // 組裝契約完整——未來若有 Collection 帳戶從 core-api 出去，
            // 不會靜默變成無額度。
            quota: Some(std::sync::Arc::new(ai_gateway::StoreAiQuota::new(
                resolver::RelationalAiBudget::new(store.clone()),
            ))),
            pressure: Some(observed_pressure(pressure)),
        },
    );
    let evaluator_config = resolver::AutoApprovalConfig {
        enabled: effectively_enabled,
        auto_confirm_score: section.auto_confirm_score,
        llm_review_score: section.llm_review_score,
        llm_model: section.llm.model.clone(),
        llm_model_version: section.llm.model_version.clone(),
        llm_temperature: section.llm.temperature,
        llm_max_tokens: section.llm.max_tokens,
        enable_reasoning: section.llm.enable_reasoning,
        // HTTP resolve 路徑：使用者在等，走獨立保留名額、不排隊。
        priority: ai_gateway::Priority::P0,
        eligible_methods: section.eligible_methods.clone(),
    };
    AutoApprovalState {
        evaluator: Arc::new(resolver::AutoApprovalEvaluator::new(
            store,
            producer,
            llm_provider,
            evaluator_config,
        )),
        max_auto_merges_per_resolve: section.max_auto_merges_per_resolve,
    }
}

/// 把 `[ai_gateway.pressure]` 轉成閘道的觀測門檻。
///
/// 門檻是推測值，未做容量測試；見 `config/default.toml` 註解。
fn observed_pressure(
    section: &core_config::AiGatewayPressureSection,
) -> Arc<ai_gateway::ObservedPressure> {
    ai_gateway::ObservedPressure::new(ai_gateway::PressureThresholds {
        enabled: section.enabled,
        window: Duration::from_secs(section.window_secs),
        min_samples: section.min_samples,
        cooldown: Duration::from_secs(section.cooldown_secs),
        elevated_p95: Duration::from_millis(section.elevated_p95_ms),
        high_p95: Duration::from_millis(section.high_p95_ms),
        critical_p95: Duration::from_millis(section.critical_p95_ms),
        elevated_429_ratio: section.elevated_429_ratio,
        high_429_ratio: section.high_429_ratio,
        critical_429_ratio: section.critical_429_ratio,
        elevated_timeout_ratio: section.elevated_timeout_ratio,
        high_timeout_ratio: section.high_timeout_ratio,
        critical_timeout_ratio: section.critical_timeout_ratio,
        elevated_5xx_ratio: section.elevated_5xx_ratio,
        high_5xx_ratio: section.high_5xx_ratio,
        critical_5xx_ratio: section.critical_5xx_ratio,
        elevated_queue: section.elevated_queue,
        high_queue: section.high_queue,
        critical_queue: section.critical_queue,
    })
}

/// 啟動時連 Postgres，有上限的退避重試；全部失敗就回錯誤讓行程結束。
///
/// 2026-10-15 實測：主機重開機時 Docker 依 `restart: unless-stopped` 把所有容器
/// **同時**拉起——compose 的 `depends_on: service_healthy` 只在 `docker compose up`
/// 時生效，開機自動重啟不看它。osint-api 在 Postgres 還在初始化時連了一次、失敗，
/// 舊版就永久降級成記憶體版稽核與 token、`/ready` 回 always-ready，健康檢查一直是綠的，
/// 直到有人手動重啟。worker 沒這個問題，因為它們連不上就 crash、被 Docker 重啟後再試。
///
/// 所以這裡比照 worker：重試涵蓋「依賴還在開機」的窗口，真的連不上就退出交給 Docker，
/// 不再有「看起來活著、其實沒有資料庫」的狀態。
async fn connect_postgres_with_retry(cfg: &AppConfig) -> Result<PostgresCanonicalStore, String> {
    // 1+2+4+8+8+8+8+8+8 ≈ 55 秒。Postgres 冷開機實測數秒內 healthy，這個窗口是它的數倍。
    const DELAYS_SECS: [u64; 9] = [1, 2, 4, 8, 8, 8, 8, 8, 8];
    let mut last_err = String::new();
    for (attempt, delay) in std::iter::once(0).chain(DELAYS_SECS).enumerate() {
        if delay > 0 {
            tokio::time::sleep(Duration::from_secs(delay)).await;
        }
        match connect_postgres(cfg).await {
            Ok(store) => {
                if attempt > 0 {
                    tracing::info!(attempt, "Postgres 重試後連上");
                }
                return Ok(store);
            }
            Err(err) => {
                tracing::warn!(attempt, error = %err, "Postgres 尚未連上，稍後重試");
                last_err = err;
            }
        }
    }
    Err(format!(
        "Postgres 重試 {} 次仍連不上，osint-api 結束（交給 Docker 重啟）。\
         沒有資料庫就沒有稽核與 token 持久化，不以降級模式對外服務。最後錯誤：{last_err}",
        DELAYS_SECS.len() + 1
    ))
}

/// 可選後端的背景重試：連上就呼叫 `attach` 掛上並結束；一直連不上就一直試（間隔有上限）。
///
/// 跟 [`connect_postgres_with_retry`] 不同，這裡**不放棄也不讓行程結束**：
/// 搜尋是可選後端，沒接上時其他路由照常服務，所以放棄等於回到 §29 的「永遠 503」。
/// 間隔 2→4→…→60 秒封頂；只有一個任務、每次一條連線，不會放大對 OpenSearch 的壓力。
/// 每 10 次記一次 warn，避免 log 洗版又不至於安靜到沒人發現。
async fn retry_until_connected<T, F, Fut>(
    name: &'static str,
    mut connect: F,
    attach: impl FnOnce(T),
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let mut delay = Duration::from_secs(2);
    let started = std::time::Instant::now();
    for attempt in 1u32.. {
        tokio::time::sleep(delay).await;
        match connect().await {
            Ok(value) => {
                tracing::info!(
                    backend = name,
                    attempt,
                    waited_secs = started.elapsed().as_secs(),
                    "背景重試後接上"
                );
                attach(value);
                return;
            }
            Err(err) => {
                if attempt % 10 == 0 {
                    tracing::warn!(
                        backend = name,
                        attempt,
                        waited_secs = started.elapsed().as_secs(),
                        error = %err,
                        "背景重試仍連不上；相關路由持續回 503，GET /api/v1/ops/health 會標示 down"
                    );
                } else {
                    tracing::debug!(backend = name, attempt, error = %err, "背景重試未連上");
                }
                delay = (delay * 2).min(Duration::from_secs(60));
            }
        }
    }
}

async fn connect_postgres(cfg: &AppConfig) -> Result<PostgresCanonicalStore, String> {
    let dsn = cfg
        .storage
        .canonical
        .dsn_secret_ref
        .resolve()
        .map_err(|err| err.to_string())?;
    let store = PostgresCanonicalStore::connect(&dsn, cfg.storage.canonical.pool_max)
        .await
        .map_err(|err| err.to_string())?;
    store.migrate().await.map_err(|err| err.to_string())?;
    Ok(store)
}

async fn connect_graph(cfg: &AppConfig) -> Result<storage_neo4j::Neo4jStore, String> {
    let password = cfg
        .storage
        .graph
        .password_secret_ref
        .resolve()
        .map_err(|e| e.to_string())?;
    storage_neo4j::Neo4jStore::connect(
        &cfg.storage.graph.bolt_uri,
        &cfg.storage.graph.username,
        &password,
        cfg.storage.graph.pool_max,
    )
    .await
    .map_err(|e| e.to_string())
}

/// 連 OpenSearch 並驗證它真的是 OpenSearch。
///
/// **身分驗證不是形式。** 本工作站的 9200 是 OpenCTI 的 Elasticsearch；
/// 少了這一步，設定寫錯一個埠號就會去查別人的叢集，而且一路都不會報錯——
/// 使用者只會覺得「搜尋結果怪怪的」。
async fn connect_search(cfg: &AppConfig) -> Result<core_api::SearchState, String> {
    let url = &cfg.storage.search.url;
    verify_not_opencti_search(url).map_err(|err| err.to_string())?;
    let store = storage_opensearch::OpenSearchStore::connect(url).map_err(|err| err.to_string())?;
    let info = store
        .cluster_info()
        .await
        .map_err(|err| format!("連不上 OpenSearch（{url}）：{err}"))?;
    assert_opensearch_identity(&info).map_err(|err| err.to_string())?;
    Ok(core_api::SearchState {
        store,
        // 與 osint-indexer 讀同一個設定鍵。兩邊不一致的話搜尋會查到空 index，
        // 而且不會有任何錯誤訊息。
        index: cfg.indexer.index.clone(),
        lexical_variants: cfg.indexer.query_lexical_variants,
    })
}

/// 連 OpenSearch + ml-commons。任一失敗整份 state 是 `None`。
///
/// 與 [`connect_search`] 分開各自持有連線：比照 `graph`／`graph_resolver`／
/// `graph_projection` 各自獨立 wiring 的既有慣例。`index` 讀 `[indexer].index`
/// （Document index），不要看成 `[embedding_worker].entities_index`。
async fn connect_semantic_search(cfg: &AppConfig) -> Result<SemanticSearchState, String> {
    let url = &cfg.storage.search.url;
    verify_not_opencti_search(url).map_err(|err| err.to_string())?;
    let store = storage_opensearch::OpenSearchStore::connect(url).map_err(|err| err.to_string())?;
    let info = store
        .cluster_info()
        .await
        .map_err(|err| format!("連不上 OpenSearch（{url}）：{err}"))?;
    assert_opensearch_identity(&info).map_err(|err| err.to_string())?;
    let embeddings = storage_opensearch::MlCommonsEmbeddingProvider::connect(url)
        .await
        .map_err(|err| {
            format!(
                "連不上 OpenSearch ml-commons 或模型不是 DEPLOYED（{url}）：{err}。\
                 請跑 `bash scripts/opensearch-ml-setup.sh` 與 \
                 `bash scripts/opensearch-ml-setup-e5.sh` 後重啟 osint-api"
            )
        })?;
    Ok(SemanticSearchState {
        store,
        embeddings,
        index: cfg.indexer.index.clone(),
    })
}

/// 連 Redis。只給 `/api/v1/ops/health` 用，連不上不影響其他路由。
fn connect_cache(cfg: &AppConfig) -> Result<storage_redis::RedisKeyValueStore, String> {
    let url = cfg
        .storage
        .cache
        .url_secret_ref
        .resolve()
        .map_err(|err| err.to_string())?;
    storage_redis::RedisKeyValueStore::connect(&url).map_err(|err| err.to_string())
}

async fn connect_objects(cfg: &AppConfig) -> Result<storage_s3::S3ObjectStore, String> {
    let access = cfg
        .storage
        .object
        .access_key_ref
        .resolve()
        .map_err(|err| err.to_string())?;
    let secret = cfg
        .storage
        .object
        .secret_key_ref
        .resolve()
        .map_err(|err| err.to_string())?;
    let store = storage_s3::S3ObjectStore::connect(
        &cfg.storage.object.endpoint,
        &cfg.storage.object.bucket,
        &access,
        &secret,
    )
    .map_err(|err| err.to_string())?;
    store.ensure_bucket().await.map_err(|err| err.to_string())?;
    Ok(store)
}

async fn fallback() -> (axum::http::StatusCode, axum::Json<ErrorBody>) {
    (
        axum::http::StatusCode::NOT_FOUND,
        axum::Json(ErrorBody {
            error: "not_found".into(),
            message: "沒有這個路徑。V0.1 提供 GET /health /ready /metrics、/api/v1/jobs、\
                 /api/v1/tokens（admin）、/api/v1/ops/health、/api/v1/ops/metrics、\
                 /api/v1/ops/connectors、POST /api/v1/ops/connectors/{{id}}/reset-backoff、\
                 /api/v1/ops/queues、/api/v1/ops/dlq、POST /api/v1/ops/jobs/purge、\
                 /api/v1/ops/graph、/api/v1/ops/chunks、/api/v1/ops/cooccurrence 與 /api/v1/ops/discovery、\
                 sources／connectors／collections／objects／entities／relationships／events／raw、\
                 /api/v1/graph/*、POST /api/v1/import、POST /api/v1/search、POST /api/v1/search/semantic、\
                 POST /api/v1/search/hybrid 與 GET /api/v1/objects/{id}/similar"
                .into(),
        }),
    )
}

/// SIGTERM（`docker stop`）或 SIGINT。只等一次（不在迴圈裡），所以直接用 `shutdown_signal`。
async fn shutdown_signal() {
    let _cause = core_observability::shutdown_signal().await;
}
