//! `/api/v1/ops/*`：Operations Center 的基礎面板（SPEC §31）。
//!
//! * `GET /ops/health`：七個後端名稱（PostgreSQL／物件儲存／Redis／OpenSearch／
//!   Redpanda／`neo4j` HTTP／`neo4j_bolt`）的聚合健康。任一 down → 整體 **503**，
//!   回應裡指出是哪一個。`neo4j` 是 HTTP 7474 探活（見 [`GraphCheck`]）；
//!   `neo4j_bolt` 才真的跑一次 Cypher（`BackendCheck` 包 `Neo4jStore`）。
//! * `GET /ops/metrics`：本行程的資源用量（RSS、CPU 時間、執行緒數、
//!   以及工作目錄所在檔案系統的容量／剩餘空間）。
//! * `GET /ops/connectors`：每個 connector 的採集健康（SPEC §31「connector health」）。
//! * `POST /ops/connectors/{id}/reset-backoff`：把 `error_count` 歸零，讓退避立刻結束。operator 以上。
//! * `GET /ops/queues`：四個 consumer group 的 lag（SPEC §31「queue summary」）。
//! * `GET /ops/dlq`：失敗的 Job 清單（SPEC §31「basic DLQ view」）。
//!   **沒有獨立 DLQ topic**，回應裡的 `dlq_topic: null` 就是這件事的宣告。
//!   `?type=` 可依 job type 過濾。
//! * `POST /ops/jobs/purge`：admin。手動跑 jobs 保留期限（可 dry-run）。
//!   空 body `{}` 套用 `[retention.jobs]`；自訂需同時給 job_type／statuses／older_than_days。
//! * `GET /ops/graph`：圖投影 lag、rebuild 狀態與 PG↔Neo4j 計數對帳（`counts`）。沒接 Neo4j 回 503；
//!   只有計數查不到（逾時、查詢失敗）時 `counts: null` 並附 `counts_error`，不 503。
//! * `GET /ops/failed-events`：永久失敗的事件清單（ADR-008）。支援依 topic、
//!   是否已重放過濾，cursor 分頁（SPEC §31）。
//! * `POST /ops/failed-events/{id}/replay`：把一則失敗事件的原始 envelope 重發回它
//!   原本的 topic 並標記為已重放（ADR-008 的手動復原路徑）。operator 以上。
//! * `GET /ops/discovery`：SPEC_V0.3 §27 的讀側子集——AI 並發上限設定值、
//!   Candidate backlog 近似計數、最近 AI Run 歷史、今天有用量的 collection。
//!   沒接 Postgres 回 503。Admission Controller／ObservedPressure 在閘道內，
//!   這個端點還沒把佇列快照掛上來。
//!
//! # 為什麼與 `/ready`、`/metrics` 分開
//!
//! * `/ready` 回答的是「這個行程現在能不能收流量」，給 orchestrator 用，**公開無認證**，
//!   而且刻意只檢查 API 自己非有不可的依賴。
//! * `/ops/health` 回答的是「整套系統哪一塊壞了」，給運維的人用，**需要 viewer 以上**。
//!   它會去敲 Redis 與 Redpanda——那些是 API 自己不需要、但 pipeline 需要的後端。
//!   把它們塞進 `/ready` 會讓「Redis 掛了」變成「API 不接受流量」，
//!   而 API 其實還能好好地回答查詢。
//! * `/metrics` 是 Prometheus 的聚合計數器（公開，理由見 `routes::metrics`）。
//!   `/ops/metrics` 是**這個行程的資源用量**，來源是 `/proc/self/*`，不是計數器。
//!
//! # 為什麼不加 `sysinfo` crate
//!
//! 需要的東西只有 RSS、CPU 時間與一次 `statvfs`：前兩者 `/proc/self/status` 與
//! `/proc/self/stat` 兩個檔就有，後者走 `libc`（本來就在相依樹裡）。為了這幾個
//! 數字引進一個會掃描全系統行程的相依（以及它的相依樹與供應鏈稽核成本）不划算。
//! 代價是**只在 Linux 有效**，其他平台回 501。

use std::sync::Arc;

use async_trait::async_trait;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use chrono::{Duration as ChronoDuration, Utc};
use connector_sdk::{BackoffConfig, is_backing_off, next_attempt_at};
use core_jobs::JobRetention;
use core_model::JobStatus;
use core_observability::{CheckResult, ReadyStatus};
use serde::{Deserialize, Serialize};
use serde_json::json;
use storage_core::{ConnectorRunStateUpdate, HealthProvider, JobPurgeFilter, StorageError};
use uuid::Uuid;

use core_security::{Permission, Principal};

use crate::error::ApiError;
use crate::extractors::ClientIp;
use crate::pagination::{CursorPage, Pagination};
use crate::ready::ReadyCheck;
use crate::resources::{AuditEvent, audit, rejected_metadata, storage_error, store};
use crate::state::AppState;

/// 稽核 action。字串會進稽核表，改動等於改稽核查詢條件（比照 `jobs.rs` 的常數）。
pub const AUDIT_FAILED_EVENT_REPLAY: &str = "failed_event.replay";
pub const AUDIT_CONNECTOR_BACKOFF_RESET: &str = "connector.backoff_reset";
/// 背景任務 actor 是 `"system"`；手動端點 actor 是呼叫者。
pub const AUDIT_JOBS_PURGE: &str = "jobs.purge";

/// 把任何 `HealthProvider`（storage adapter）包成一個具名的 ops 檢查。
///
/// 這樣 `/ops/health` 不需要知道後面是 Postgres、物件儲存還是 Redis——
/// 加一個新後端只要在 `main.rs` 多包一個，不必改這個檔（CLAUDE.md §13）。
pub struct BackendCheck {
    name: &'static str,
    provider: Arc<dyn HealthProvider>,
}

impl BackendCheck {
    #[must_use]
    pub fn new(name: &'static str, provider: Arc<dyn HealthProvider>) -> Self {
        Self { name, provider }
    }
}

#[async_trait]
impl ReadyCheck for BackendCheck {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn check(&self) -> CheckResult {
        match self.provider.health().await {
            Ok(health) if health.healthy => CheckResult::ok(self.name, health.message),
            Ok(health) => CheckResult::down(self.name, health.message),
            // 連不上也是一種結果，不是 500：運維要的就是「哪一個連不上」。
            Err(err) => CheckResult::down(self.name, err.to_string()),
        }
    }
}

/// Redpanda 的 ops 檢查。
///
/// Broker 沒有 `HealthProvider`（它不是 storage adapter），所以單獨包一個：
/// 拿 cluster metadata 拿得到就算活著。逾時刻意設得短——health 端點自己被卡住
/// 一分鐘的話，運維看到的會是「這個頁面壞了」而不是「Redpanda 壞了」。
pub struct BrokerCheck {
    producer: Arc<core_events::EventProducer>,
    timeout: std::time::Duration,
}

impl BrokerCheck {
    #[must_use]
    pub fn new(producer: Arc<core_events::EventProducer>) -> Self {
        Self {
            producer,
            timeout: std::time::Duration::from_secs(3),
        }
    }
}

#[async_trait]
impl ReadyCheck for BrokerCheck {
    fn name(&self) -> &'static str {
        "redpanda"
    }

    async fn check(&self) -> CheckResult {
        match self.producer.cluster_metadata(self.timeout).await {
            Ok((brokers, topics)) => CheckResult::ok(
                "redpanda",
                format!("metadata 可取得：{brokers} 個 broker、{topics} 個 topic"),
            ),
            Err(err) => CheckResult::down(
                "redpanda",
                format!("{err}。請確認 Redpanda 在跑，以及 [broker].brokers 設定正確"),
            ),
        }
    }
}

/// Neo4j 的 HTTP 探活（7474）。
///
/// # 為什麼 HTTP 檢查還在
///
/// 探活只打 HTTP 埠（預設 7474）的 `GET /`：那個端點**不需要認證**就會回
/// 叢集的 discovery JSON，所以這個檢查不必持有任何憑證。
///
/// Bolt 能不能跑 Cypher，由 `/ops/health` 裡另一筆 `neo4j_bolt` 負責
/// （`BackendCheck` 包 `Neo4jStore`，執行 `RETURN 1`）。兩個檢查故意分開、
/// 名字也不一樣：`neo4j_bolt` 需要密碼；這個 `GraphCheck` 不需要，
/// 在還沒設 `NEO4J_PASSWORD` 的環境仍能告訴運維「HTTP 埠活著」。
///
/// ⚠️ **這只證明 HTTP 埠活著，不證明資料庫可寫。** Neo4j 在還原、
/// 資料庫處於 `offline`／`failed` 狀態時，7474 仍然會回 200。
/// 圖投影健不健康看 `neo4j_bolt` 與 `GET /api/v1/ops/graph`，不要只看這一筆。
pub struct GraphCheck {
    client: reqwest::Client,
    url: String,
}

impl GraphCheck {
    /// 建立探針。逾時與 [`BrokerCheck`] 同樣刻意設短：health 端點自己被卡住
    /// 的話，運維看到的會是「這個頁面壞了」而不是「Neo4j 壞了」。
    ///
    /// `url` 建不起 client 時回 `None`（呼叫端把它列進 `not_configured`）。
    #[must_use]
    pub fn new(url: impl Into<String>) -> Option<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .ok()?;
        Some(Self {
            client,
            url: url.into(),
        })
    }
}

#[async_trait]
impl ReadyCheck for GraphCheck {
    fn name(&self) -> &'static str {
        "neo4j"
    }

    async fn check(&self) -> CheckResult {
        match self.client.get(&self.url).send().await {
            Ok(resp) if resp.status().is_success() => {
                // discovery JSON 有 neo4j_version／neo4j_edition。拿得到就回報，
                // 拿不到也不算失敗——2xx 已經證明是 Neo4j 的 HTTP 端點。
                let status = resp.status();
                let detail = match resp.json::<serde_json::Value>().await {
                    Ok(body) => {
                        let version = body
                            .get("neo4j_version")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("unknown");
                        let edition = body
                            .get("neo4j_edition")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("unknown");
                        format!("HTTP {status}，Neo4j {version} {edition}")
                    }
                    Err(_) => format!("HTTP {status}"),
                };
                CheckResult::ok("neo4j", detail)
            }
            Ok(resp) => CheckResult::down(
                "neo4j",
                format!(
                    "{} 回 HTTP {}。這個端點不需要認證就該回 200，\
                     非 2xx 多半代表位址指到的不是 Neo4j 的 HTTP 埠（預設 7474）",
                    self.url,
                    resp.status()
                ),
            ),
            Err(err) => CheckResult::down(
                "neo4j",
                format!(
                    "連不上 {}：{err}。請確認 Neo4j 在跑（make compose-up），\
                     以及 [storage.graph].http_url 設定正確\
                     （本機 dev 是 http://127.0.0.1:7474，容器內是 http://neo4j:7474）",
                    self.url
                ),
            ),
        }
    }
}

/// 啟動後才可能接上的後端（見 [`crate::state::Late`]）的健康檢查。
///
/// 還沒接上 → **down**，訊息寫明「背景重試中」。刻意不列進 `not_configured`：
/// 那一欄的意思是「沒設定、去看設定檔」，這裡是設定了但還連不上——§29 那五天
/// 就是因為這個狀態沒有出現在健康檢查裡，才沒有人發現。
/// 接上之後委派給 `probe` 產生的實際探活。
pub struct LateCheck<T> {
    name: &'static str,
    slot: crate::state::Late<T>,
    probe: fn(&T) -> Arc<dyn HealthProvider>,
}

impl<T> LateCheck<T> {
    #[must_use]
    pub fn new(
        name: &'static str,
        slot: crate::state::Late<T>,
        probe: fn(&T) -> Arc<dyn HealthProvider>,
    ) -> Self {
        Self { name, slot, probe }
    }
}

#[async_trait]
impl<T: Send + Sync + 'static> ReadyCheck for LateCheck<T> {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn check(&self) -> CheckResult {
        match self.slot.get() {
            Some(value) => {
                BackendCheck::new(self.name, (self.probe)(value))
                    .check()
                    .await
            }
            None => CheckResult::down(
                self.name,
                "尚未接上（osint-api 背景重試中；OpenSearch 冷開機約需 3 分鐘）。\
                 持續這個狀態請看 osint-api log 的「仍連不上」",
            ),
        }
    }
}

/// `GET /ops/health` 的回應。
#[derive(Debug, Clone, Serialize)]
pub struct OpsHealth {
    pub healthy: bool,
    pub checks: Vec<CheckResult>,
    /// 不健康的後端名稱。**不要叫呼叫端自己去 filter `checks`**——
    /// 這一欄就是告警規則會盯的欄位。
    pub unhealthy: Vec<String>,
    /// 沒有設定（沒接上）的後端。與「接上了但壞掉」是兩回事：
    /// 前者要去看設定檔，後者要去看那個服務。
    pub not_configured: Vec<&'static str>,
}

/// `GET /api/v1/ops/health`。viewer 以上。任一後端 down → 503。
pub async fn health(
    State(state): State<AppState>,
    principal: Principal,
) -> Result<(StatusCode, Json<OpsHealth>), ApiError> {
    principal.role.require(Permission::Read)?;

    let ReadyStatus { ready, checks } = state.backends.status().await;
    let unhealthy: Vec<String> = checks
        .iter()
        .filter(|c| !c.healthy)
        .map(|c| c.name.clone())
        .collect();
    let not_configured = state.backends_missing.clone();

    let body = OpsHealth {
        healthy: ready,
        checks,
        unhealthy,
        not_configured,
    };
    // 503 而不是 200+healthy:false：監控系統預設看的是狀態碼，
    // 只在 body 裡說「壞了」等於沒有人會發現。
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    Ok((status, Json(body)))
}

/// `GET /ops/metrics` 的回應。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ProcessMetrics {
    /// 常駐記憶體（`VmRSS`）。
    pub rss_bytes: u64,
    /// 歷史最高常駐記憶體（`VmHWM`）。看 OOM 風險用歷史峰值，不是當下值。
    pub peak_rss_bytes: u64,
    /// 虛擬記憶體大小（`VmSize`）。
    pub virtual_bytes: u64,
    pub threads: u64,
    /// 使用者態／核心態 CPU 時間（秒）。
    pub cpu_user_seconds: f64,
    pub cpu_system_seconds: f64,
    /// 換算 CPU 時間用的每秒 tick 數。見 [`CLOCK_TICKS_PER_SEC`] 的說明。
    pub clock_ticks_per_sec: u64,
    /// 量磁碟的是哪一條路徑（[`DISK_PATH`]）。回在 API 裡是因為
    /// 「哪個檔案系統」決定了這兩個數字的意義——容器裡的 cwd 與主機 `/` 常常不同。
    pub disk_path: &'static str,
    /// `disk_path` 所在檔案系統的總容量。
    ///
    /// 量不到時是 `null`，**不是 0**：`0` 會讓「磁碟已滿」與「量不到」
    /// 在面板上長得一模一樣（同 [`QueueEntry::lag`] 的理由）。
    pub disk_bytes_total: Option<u64>,
    /// 非特權行程還能寫入的剩餘空間（`f_bavail`，不是 `f_bfree`）。
    ///
    /// 用 `f_bavail` 是因為 ext4 預設保留 5% 給 root，用 `f_bfree` 會在
    /// 一般行程早就寫不進去的時候還顯示「還有空間」。
    pub disk_bytes_available: Option<u64>,
}

/// `/proc/self/stat` 的 CPU 時間單位。
///
/// 正確做法是 `sysconf(_SC_CLK_TCK)`，但那需要 `libc`。Linux 上這個值
/// **在所有主流架構都是 100**（核心的 `USER_HZ` 常數），而且它是 ABI 的一部分，
/// 不會為了相容性而改變。把假設寫成常數並回在 API 裡，比悄悄除以一個魔術數字好：
/// 呼叫端若發現數字不對，至少看得到我們是用什麼換算的。
const CLOCK_TICKS_PER_SEC: u64 = 100;

/// 量磁碟容量的路徑。
///
/// 用 `/proc/self/cwd`（行程自己的工作目錄）而不是 `/`：會先把磁碟吃光的是
/// **這個行程實際寫東西的那個檔案系統**（`target/`、`var/`、匯入暫存），
/// 那不一定跟 `/` 是同一個掛載點——容器裡幾乎一定不是。
///
/// 量 host 整體磁碟不是這個端點的責任：`/ops/metrics` 的語意是
/// 「**這個行程**的資源用量」（見模組開頭的分工說明）。
const DISK_PATH: &str = "/proc/self/cwd";

/// `GET /api/v1/ops/metrics`。viewer 以上。非 Linux 回 501。
pub async fn metrics(
    State(_state): State<AppState>,
    principal: Principal,
) -> Result<Json<ProcessMetrics>, ApiError> {
    principal.role.require(Permission::Read)?;
    collect_process_metrics().map(Json)
}

// --------------------------------------------------------------- connector health

/// 沒有指定 `stale_after_secs` 時，超過這段時間沒有成功就算「停滯」。
///
/// 24 小時是刻意保守的值：V0.1 的 schedule 最長可以到「每天一次」
/// （`0 3 * * *` 之類），閾值比最長排程週期短就會讓正常的每日來源一直亮紅燈，
/// 而一個一直亮紅燈的面板等於沒有面板。要抓更短週期的 connector 請傳
/// `?stale_after_secs=`。
const DEFAULT_STALE_AFTER_SECS: i64 = 86_400;
/// `status == "running"` 且 `last_run` 早於這麼久，視為卡在 running。
///
/// 單次 collect 不該超過一小時；還停在 running 多半是 collector 被 SIGKILL
/// 中斷後沒把狀態改回。
const STUCK_RUNNING_AFTER_SECS: i64 = 3_600;

/// `GET /ops/connectors` 一次最多掃描幾筆 connector。
///
/// 這個視圖**不分頁**，因為 `unhealthy=true` 必須對整個 fleet 判斷：
/// 先取一頁再在程式端過濾，會讓「沒有不健康的 connector」與
/// 「最新一頁裡沒有不健康的 connector」變成同一個答案（同 `list_jobs_by_status`
/// 的註解）。connector 是運維手動建立的，數量級是幾十，不是幾百萬，
/// 所以整批掃是可行的——但仍然有硬上限，而且掃滿時會在回應裡說 `truncated: true`，
/// 不會假裝自己看完了全部。
const MAX_CONNECTOR_SCAN: usize = 1_000;
/// 內部分頁每頁大小（`list_connectors` 的 limit 上限是 100）。
const CONNECTOR_PAGE: u32 = 100;

#[derive(Debug, Clone, Deserialize)]
pub struct ConnectorsQuery {
    /// `true` 只列不健康的。省略或 `false` 都是列全部。
    pub unhealthy: Option<bool>,
    /// 判定「太久沒成功」的秒數。預設 [`DEFAULT_STALE_AFTER_SECS`]。
    pub stale_after_secs: Option<i64>,
    /// 回傳筆數上限（過濾之後）。預設 100。
    pub limit: Option<usize>,
}

/// 單一 connector 的採集健康。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ConnectorHealth {
    pub id: uuid::Uuid,
    pub source_id: uuid::Uuid,
    pub name: String,
    #[serde(rename = "type")]
    pub connector_type: String,
    pub enabled: bool,
    /// connector 自己記的狀態字串（`idle`／`running`／`error`…）。
    pub status: String,
    pub error_count: i32,
    pub last_run: Option<chrono::DateTime<chrono::Utc>>,
    pub last_success: Option<chrono::DateTime<chrono::Utc>>,
    /// 距離上次成功幾秒。從來沒成功過時是 `null`。
    pub since_last_success_secs: Option<i64>,
    pub healthy: bool,
    /// 不健康的原因。`healthy = true` 時是 `null`。
    ///
    /// **這一欄是這個視圖存在的理由**：只回一個 `healthy: false` 等於要運維
    /// 自己去猜是「錯誤累積」還是「根本沒在跑」，那兩件事的下一步完全不同。
    pub reason: Option<String>,
    /// 現在是否仍在失敗退避視窗內（與 cron 是否到期無關）。
    pub backing_off: bool,
    /// 下次 collector 會嘗試執行的時間。未排程時是 `null`。
    pub next_attempt_at: Option<chrono::DateTime<chrono::Utc>>,
    /// `checkpoint.last_error`。成功恢復後不一定會清掉，只是「上次失敗原因」。
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectorsView {
    pub items: Vec<ConnectorHealth>,
    /// 掃描到的 connector 總數（過濾前）。
    pub scanned: usize,
    /// 其中不健康的數量（過濾前）。
    pub unhealthy_count: usize,
    /// 掃描撞到 [`MAX_CONNECTOR_SCAN`]，後面還有沒看到的 connector。
    pub truncated: bool,
    pub stale_after_secs: i64,
}

/// `GET /api/v1/ops/connectors`。viewer 以上。
pub async fn connectors(
    State(state): State<AppState>,
    principal: Principal,
    axum::extract::Query(query): axum::extract::Query<ConnectorsQuery>,
) -> Result<Json<ConnectorsView>, ApiError> {
    principal.role.require(Permission::Read)?;
    let store = crate::resources::store(&state)?;

    let stale_after_secs = match query.stale_after_secs {
        Some(secs) if secs <= 0 => {
            return Err(ApiError::bad_request(
                "stale_after_secs 必須大於 0。要看全部 connector 請不要帶 unhealthy=true",
            ));
        }
        Some(secs) => secs,
        None => DEFAULT_STALE_AFTER_SECS,
    };
    let limit = query.limit.unwrap_or(100).clamp(1, MAX_CONNECTOR_SCAN);
    let only_unhealthy = query.unhealthy.unwrap_or(false);
    let now = chrono::Utc::now();
    let backoff = backoff_from_state(&state);

    let mut after: Option<uuid::Uuid> = None;
    let mut scanned = 0_usize;
    let mut unhealthy_count = 0_usize;
    let mut items: Vec<ConnectorHealth> = Vec::new();
    let mut truncated = false;
    loop {
        let page = store
            .list_connectors(after, CONNECTOR_PAGE)
            .await
            .map_err(ApiError::from)?;
        if page.is_empty() {
            break;
        }
        after = page.last().map(|c| c.id);
        let page_len = page.len();
        for connector in page {
            scanned += 1;
            let health = connector_health(&connector, now, stale_after_secs, &backoff);
            if !health.healthy {
                unhealthy_count += 1;
            }
            if (!only_unhealthy || !health.healthy) && items.len() < limit {
                items.push(health);
            }
        }
        if page_len < CONNECTOR_PAGE as usize {
            break;
        }
        if scanned >= MAX_CONNECTOR_SCAN {
            truncated = true;
            break;
        }
    }

    Ok(Json(ConnectorsView {
        items,
        scanned,
        unhealthy_count,
        truncated,
        stale_after_secs,
    }))
}

fn backoff_from_state(state: &AppState) -> BackoffConfig {
    BackoffConfig::from_secs(
        state.collector.backoff_base_secs,
        state.collector.backoff_max_secs,
    )
}

/// 判定一個 connector 健不健康。純函式，才測得到各種組合。
///
/// 判定順序刻意是「停用 → 卡在 running → 正在跑（未卡住，算健康）→ 錯誤 →
/// 從來沒成功 → 太久沒成功」，因為 `reason` 只回一條，要回最能指出下一步的那一條。
fn connector_health(
    connector: &core_model::Connector,
    now: chrono::DateTime<chrono::Utc>,
    stale_after_secs: i64,
    cfg: &BackoffConfig,
) -> ConnectorHealth {
    let since_last_success_secs = connector
        .last_success
        .map(|at| (now - at).num_seconds().max(0));
    let last_error = connector
        .checkpoint
        .get("last_error")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let backing_off = is_backing_off(connector, now, cfg);
    let next_attempt_at = next_attempt_at(connector, now, cfg);

    // 停用的 connector 不算不健康：那是人刻意關掉的，不是故障。
    // 但仍然列出來（而且 `enabled: false` 看得見）——「為什麼沒有資料」
    // 最常見的答案就是它被關掉了。
    let stuck_running_secs = (connector.status == "running")
        .then_some(connector.last_run)
        .flatten()
        .map(|at| (now - at).num_seconds());
    let reason = if !connector.enabled {
        None
    } else if stuck_running_secs.is_some_and(|secs| secs > STUCK_RUNNING_AFTER_SECS) {
        let secs = stuck_running_secs.unwrap_or(0);
        Some(format!(
            "status 仍是 running，且 last_run 已超過 {secs} 秒（門檻 {STUCK_RUNNING_AFTER_SECS} 秒）。\
             單次收集不該這麼久，多半是 collector 被強制終止後沒把狀態改回。\
             下一輪到期時仍會再派；若持續如此請重啟 osint-collector"
        ))
    } else if connector.status == "running" {
        // 正在跑、還沒超過卡住門檻：第一次收集時 last_success 本來就是 None，
        // 不能落到「跑過但從來沒成功」。
        None
    } else if connector.error_count > 0 {
        Some(format!(
            "連續錯誤 {} 次（connector.status = `{}`）。請看 osint-collector 的記錄檔，\
             或用 GET /api/v1/connectors/{} 查設定；確定來源已修好可用 \
             POST /api/v1/ops/connectors/{}/reset-backoff 立刻重試",
            connector.error_count, connector.status, connector.id, connector.id
        ))
    } else if connector.last_run.is_some() && connector.last_success.is_none() {
        Some("跑過但從來沒有成功過。多半是 URL、憑證或 SSRF allow-list 設定問題".into())
    } else {
        match since_last_success_secs {
            Some(secs) if secs > stale_after_secs => Some(format!(
                "已經 {secs} 秒沒有成功採集（門檻 {stale_after_secs} 秒）。\
                 請確認排程有在跑，以及來源站台是否改版"
            )),
            // 從來沒跑過（last_run 也是 None）不算故障：新建立的 connector
            // 在第一次排程到之前本來就是這個樣子。
            _ => None,
        }
    };

    ConnectorHealth {
        id: connector.id,
        source_id: connector.source_id,
        name: connector.name.clone(),
        connector_type: connector.connector_type.clone(),
        enabled: connector.enabled,
        status: connector.status.clone(),
        error_count: connector.error_count,
        last_run: connector.last_run,
        last_success: connector.last_success,
        since_last_success_secs,
        healthy: reason.is_none(),
        reason,
        backing_off,
        next_attempt_at,
        last_error,
    }
}

/// `POST /api/v1/ops/connectors/{id}/reset-backoff`。operator 以上。
///
/// 只把 `error_count` 設 0；`status` 若是 `error` 改 `idle`（`running` 不改）。
/// 不清 `checkpoint.last_error`。成功與失敗都寫稽核。
pub async fn reset_connector_backoff(
    State(state): State<AppState>,
    principal: Principal,
    ip: ClientIp,
    axum::extract::Path(id): axum::extract::Path<Uuid>,
) -> Result<Json<ConnectorHealth>, ApiError> {
    principal.role.require(Permission::Write)?;
    let result = async {
        let store = store(&state)?;
        let connector = store
            .get_connector(id)
            .await
            .map_err(storage_error)?
            .ok_or_else(|| {
                ApiError::new(
                    StatusCode::NOT_FOUND,
                    "not_found",
                    format!(
                        "connector {id} 不存在。請先查 GET /api/v1/ops/connectors 拿一個有效的 id"
                    ),
                )
            })?;
        let original_error_count = connector.error_count;
        let new_status = if connector.status == "error" {
            Some("idle".to_string())
        } else {
            None
        };
        let marked = store
            .update_connector_run_state(
                id,
                &ConnectorRunStateUpdate {
                    status: new_status,
                    error_count: Some(0),
                    ..ConnectorRunStateUpdate::default()
                },
            )
            .await
            .map_err(storage_error)?;
        if !marked {
            return Err(ApiError::internal(format!(
                "connector {id} 在讀取後消失，無法重設退避。請重查 GET /api/v1/ops/connectors"
            )));
        }
        let updated = store
            .get_connector(id)
            .await
            .map_err(storage_error)?
            .ok_or_else(|| {
                ApiError::internal(format!(
                    "重設退避成功但重讀 {id} 讀不到列。請確認 connectors 表沒有被外部刪除"
                ))
            })?;
        let health = connector_health(
            &updated,
            Utc::now(),
            DEFAULT_STALE_AFTER_SECS,
            &backoff_from_state(&state),
        );
        Ok((health, original_error_count))
    }
    .await;
    audit_backoff_reset(&state, &principal, &ip, id, &result).await;
    result.map(|(health, _)| Json(health))
}

async fn audit_backoff_reset(
    state: &AppState,
    principal: &Principal,
    ip: &ClientIp,
    id: Uuid,
    result: &Result<(ConnectorHealth, i32), ApiError>,
) {
    match result {
        Ok((_, original_error_count)) => {
            audit(
                state,
                principal,
                ip,
                AuditEvent {
                    action: AUDIT_CONNECTOR_BACKOFF_RESET,
                    resource_type: "connector",
                    resource_id: Some(id.to_string()),
                    outcome: "success",
                    metadata: json!({
                        "connector_id": id,
                        "original_error_count": original_error_count,
                    }),
                },
            )
            .await;
        }
        Err(err) => {
            audit(
                state,
                principal,
                ip,
                AuditEvent {
                    action: AUDIT_CONNECTOR_BACKOFF_RESET,
                    resource_type: "connector",
                    resource_id: Some(id.to_string()),
                    outcome: "rejected",
                    metadata: rejected_metadata(err, json!({"connector_id": id})),
                },
            )
            .await;
        }
    }
}

// --------------------------------------------------------------- queue summary

/// 一個 consumer group 綁到哪個 topic。`main.rs` 依設定建這份清單。
#[derive(Debug, Clone)]
pub struct QueueBinding {
    /// 服務名（給人看的），例如 `normalizer`。
    pub service: &'static str,
    pub group: String,
    pub topic: &'static str,
}

/// `GET /ops/queues` 用的探針 + 綁定清單。
///
/// 沒接上 Redpanda 時 `AppState.queues` 是 `None`，那條路由回 503，其他路由照常。
#[derive(Debug, Clone)]
pub struct QueueInspector {
    pub probe: core_events::GroupLagProbe,
    pub bindings: Vec<QueueBinding>,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueEntry {
    pub service: &'static str,
    pub group: String,
    pub topic: &'static str,
    /// 查不到時是 `null`，同時 `error` 會說明原因。**不要用 0 代替**：
    /// 「沒有落後」與「量不到」在面板上長得一樣的話，broker 掛掉會顯示成一切正常。
    pub lag: Option<u64>,
    pub topic_exists: Option<bool>,
    pub partitions: Vec<core_events::PartitionLag>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueSummary {
    pub brokers: String,
    /// 所有量得到的 group 的 lag 總和。有 group 量不到時 `complete` 會是 false。
    pub total_lag: u64,
    /// 是否每一個 group 都量到了。
    pub complete: bool,
    pub queues: Vec<QueueEntry>,
}

/// `GET /api/v1/ops/queues`。viewer 以上。
///
/// 單一 group 查詢失敗**不會**讓整個端點失敗：其他的仍然回得出來，
/// 失敗的那個帶 `error`。一個 group 的問題不該讓運維連別的 group 都看不到。
///
/// **平行查**（每筆一個 `spawn_blocking`，筆數是固定的綁定清單、不受外部輸入影響）。
/// 舊版逐筆查：broker 掛掉時每筆等滿 `LAG_PROBE_TIMEOUT`（3 秒），綁定 11 筆就是 33 秒，
/// 超過 router 的 30 秒請求逾時——運維看到 408 而不是「Redpanda 連不上」。
pub async fn queues(
    State(state): State<AppState>,
    principal: Principal,
) -> Result<Json<QueueSummary>, ApiError> {
    principal.role.require(Permission::Read)?;
    let inspector = state.queues.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "佇列檢視未接上 Redpanda。請設定 [broker].brokers（本機 dev 是 127.0.0.1:9092）\
             並重啟 osint-api",
        )
    })?;

    let lookups: Vec<_> = inspector
        .bindings
        .iter()
        .map(|binding| {
            let probe = inspector.probe.clone();
            let (group, topic) = (binding.group.clone(), binding.topic);
            tokio::task::spawn_blocking(move || probe.group_lag_blocking(&group, topic))
        })
        .collect();
    let mut queues = Vec::with_capacity(inspector.bindings.len());
    let mut total_lag = 0_u64;
    let mut complete = true;
    for (binding, lookup) in inspector.bindings.iter().zip(lookups) {
        let result = lookup.await.unwrap_or_else(|err| {
            Err(core_events::EventError::Configuration {
                message: format!("lag 查詢任務異常結束：{err}"),
            })
        });
        match result {
            Ok(lag) => {
                total_lag = total_lag.saturating_add(lag.total_lag);
                queues.push(QueueEntry {
                    service: binding.service,
                    group: binding.group.clone(),
                    topic: binding.topic,
                    lag: Some(lag.total_lag),
                    topic_exists: Some(lag.topic_exists),
                    partitions: lag.partitions,
                    error: None,
                });
            }
            Err(err) => {
                complete = false;
                tracing::warn!(
                    group = %binding.group,
                    topic = binding.topic,
                    error = %err,
                    "查 consumer group lag 失敗"
                );
                queues.push(QueueEntry {
                    service: binding.service,
                    group: binding.group.clone(),
                    topic: binding.topic,
                    lag: None,
                    topic_exists: None,
                    partitions: Vec::new(),
                    error: Some(err.to_string()),
                });
            }
        }
    }

    Ok(Json(QueueSummary {
        brokers: inspector.probe.brokers().to_string(),
        total_lag,
        complete,
        queues,
    }))
}

// --------------------------------------------------------------- DLQ view

/// `GET /ops/dlq` 一次最多回幾筆失敗 Job。
const MAX_DLQ_JOBS: u32 = 100;

#[derive(Debug, Clone, Deserialize)]
pub struct DlqQuery {
    pub limit: Option<u32>,
    /// 只列這個 job type。省略或空白則不分種類。
    #[serde(rename = "type")]
    pub job_type: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DlqView {
    /// V0.1 **沒有** DLQ topic，所以永遠是 `null`。
    ///
    /// 這不是遺漏而是明講的限制：消費失敗的事件目前會被記 error log 並照樣提交
    /// offset（見三個 consumer 的 main.rs），不會被搬到另一個 topic。
    /// 因此「永久失敗的事件」在 V0.1 沒有任何地方查得到——
    /// 這個欄位是 `null` 就是在說這件事，而不是在說「目前沒有壞掉的東西」。
    ///
    /// 決策理由與 V0.2 的落地方向見 `docs/adr/ADR-008-no-dlq-topic-in-v0.1.md`。
    pub dlq_topic: Option<String>,
    pub note: String,
    /// `failed` 狀態的 Job。這是 V0.1 唯一真的落地的失敗紀錄。
    pub failed_jobs: Vec<core_model::Job>,
    pub failed_job_count: usize,
    /// 回傳筆數是否被 `limit` 截斷。
    pub truncated: bool,
}

/// `GET /api/v1/ops/dlq`。viewer 以上。
pub async fn dlq(
    State(state): State<AppState>,
    principal: Principal,
    axum::extract::Query(query): axum::extract::Query<DlqQuery>,
) -> Result<Json<DlqView>, ApiError> {
    principal.role.require(Permission::Read)?;
    let jobs = state.jobs.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "DLQ 檢視未接上 Postgres（失敗 Job 存在 canonical store）。\
             請設定 DATABASE_URL 並重啟 osint-api",
        )
    })?;
    let limit = query.limit.unwrap_or(MAX_DLQ_JOBS).clamp(1, MAX_DLQ_JOBS);
    let job_type = query
        .job_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let failed_jobs = match job_type {
        Some(job_type) => jobs
            .list_by_status_and_type(JobStatus::Failed, job_type, None, limit)
            .await
            .map_err(ApiError::from)?,
        None => jobs
            .list_by_status(JobStatus::Failed, None, limit)
            .await
            .map_err(ApiError::from)?,
    };
    let truncated = failed_jobs.len() as u32 >= limit;

    Ok(Json(DlqView {
        dlq_topic: None,
        note: "沒有獨立 DLQ topic：消費失敗的事件只會留在記錄檔，不會被搬到另一個 topic。\
               這裡列的是 `failed` 狀態的 Job（可用 ?type=collect 過濾）。\
               collect 類 failed 預設保留 30 天、completed／cancelled 7 天，\
               之後由 [retention.jobs] 清除；其他 job type 不會被排程清掉。\
               可用 POST /api/v1/jobs/{id}/retry 重試（operator 以上），\
               或 POST /api/v1/ops/jobs/purge 手動清除（admin）。\
               事件層級的重送見 /api/v1/ops/failed-events"
            .into(),
        failed_job_count: failed_jobs.len(),
        failed_jobs,
        truncated,
    }))
}

// --------------------------------------------------------------- jobs purge

/// `POST /ops/jobs/purge` 的 body。全部省略（`{}`）時套用 `[retention.jobs]`。
/// 自訂範圍必須同時給 `job_type`、`statuses`、`older_than_days`。
#[derive(Debug, Clone, Deserialize)]
pub struct PurgeJobsBody {
    #[serde(default)]
    pub dry_run: bool,
    pub job_type: Option<String>,
    pub statuses: Option<Vec<JobStatus>>,
    pub older_than_days: Option<u32>,
    pub limit: Option<u32>,
}

/// `POST /api/v1/ops/jobs/purge`。admin。
///
/// 非終態 status 回 **422**（全域 `ConstraintViolation` 是 400，這裡自己轉，
/// 因為「還在跑的 job 不能刪」是語意錯誤，不是 JSON 格式錯）。
pub async fn purge_jobs(
    State(state): State<AppState>,
    principal: Principal,
    ip: ClientIp,
    Json(body): Json<PurgeJobsBody>,
) -> Result<Json<core_jobs::PurgeReport>, ApiError> {
    principal.role.require(Permission::Admin)?;
    let store = store(&state)?;
    let retention = JobRetention::new(state.retention_jobs.clone());
    let result = purge_jobs_inner(store.as_ref(), &retention, &body).await;
    match &result {
        Ok(report) => {
            if report.deleted > 0 {
                state.metrics.inc("osint_jobs_purged_total", report.deleted);
            }
            audit(
                &state,
                &principal,
                &ip,
                AuditEvent {
                    action: AUDIT_JOBS_PURGE,
                    resource_type: "job",
                    resource_id: None,
                    outcome: "success",
                    metadata: json!({
                        "dry_run": report.dry_run,
                        "deleted": report.deleted,
                        "counted": report.counted,
                        "truncated": report.truncated,
                        "custom": is_custom_purge(&body),
                    }),
                },
            )
            .await;
        }
        Err(err) => {
            audit(
                &state,
                &principal,
                &ip,
                AuditEvent {
                    action: AUDIT_JOBS_PURGE,
                    resource_type: "job",
                    resource_id: None,
                    outcome: "rejected",
                    metadata: rejected_metadata(err, json!({ "dry_run": body.dry_run })),
                },
            )
            .await;
        }
    }
    result.map(Json)
}

fn is_custom_purge(body: &PurgeJobsBody) -> bool {
    body.job_type.is_some() || body.statuses.is_some() || body.older_than_days.is_some()
}

async fn purge_jobs_inner(
    store: &(dyn storage_core::RelationalStore + Send + Sync),
    retention: &JobRetention,
    body: &PurgeJobsBody,
) -> Result<core_jobs::PurgeReport, ApiError> {
    if is_custom_purge(body) {
        let job_type = body.job_type.as_deref().map(str::trim).unwrap_or("");
        let statuses = body.statuses.clone().unwrap_or_default();
        let Some(days) = body.older_than_days else {
            return Err(ApiError::unprocessable(
                "自訂 purge 必須同時給 job_type、statuses、older_than_days。\
                 要套用 [retention.jobs] 請傳空物件 {}",
            ));
        };
        if job_type.is_empty() || statuses.is_empty() {
            return Err(ApiError::unprocessable(
                "自訂 purge 必須同時給 job_type、statuses、older_than_days。\
                 要套用 [retention.jobs] 請傳空物件 {}",
            ));
        }
        let filter = JobPurgeFilter {
            job_type: job_type.to_string(),
            statuses,
            older_than: Utc::now() - ChronoDuration::days(i64::from(days)),
            limit: body.limit.unwrap_or(retention.config().batch),
        };
        return retention
            .run_custom(store, &filter, body.dry_run, days)
            .await
            .map_err(purge_storage_error);
    }
    retention
        .run_once(store, body.dry_run)
        .await
        .map_err(purge_storage_error)
}

/// 終態檢查失敗是語意錯誤 → 422，不要走全域 ConstraintViolation → 400。
fn purge_storage_error(err: StorageError) -> ApiError {
    match err {
        StorageError::ConstraintViolation { .. } => ApiError::unprocessable(err.to_string()),
        other => other.into(),
    }
}

// --------------------------------------------------------------- failed events

/// `GET /ops/failed-events` 的 query。過濾條件進 SQL（跟 `/ops/dlq` 的 Job 視圖
/// 是兩個獨立的東西——一個是失敗 Job，一個是失敗事件，語意不同）。
#[derive(Debug, Clone, Deserialize)]
pub struct FailedEventsQuery {
    /// 不限 topic 時省略或空白。
    pub topic: Option<String>,
    /// `true` 只回還沒被重放過的（`replayed_at IS NULL`）。預設 `false`。
    pub unreplayed_only: Option<bool>,
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

/// `GET /api/v1/ops/failed-events`。viewer 以上。
///
/// 列出永久失敗的事件（ADR-008）。含已重放的列——「上次那批到底補回去了沒」
/// 只能靠它回答（同 trait 的註解）。
pub async fn list_failed_events(
    State(state): State<AppState>,
    principal: Principal,
    axum::extract::Query(query): axum::extract::Query<FailedEventsQuery>,
) -> Result<Json<CursorPage<core_model::FailedEvent>>, ApiError> {
    principal.role.require(Permission::Read)?;
    let store = store(&state)?;
    let (after, limit) = Pagination {
        cursor: query.cursor.clone(),
        limit: query.limit,
    }
    .decode()?;
    let unreplayed_only = query.unreplayed_only.unwrap_or(false);
    let items = store
        .list_failed_events_filtered(query.topic.as_deref(), unreplayed_only, after, limit)
        .await
        .map_err(storage_error)?;
    Ok(Json(CursorPage::from_items(items, limit, |e| e.id)))
}

/// `EventError` → `ApiError`。
///
/// 重放是對外部 broker 的呼叫：失敗多半是暫時性（broker 掛、位址設定錯），
/// 統一回 503 給可以重試的語意，但保留「這是 broker 相關問題」的訊息，
/// 不要讓呼叫端誤以為 failed event 本身壞了（那由 envelope 反序列化回 500 負責）。
fn event_error(err: core_events::EventError) -> ApiError {
    tracing::error!(error = %err, "重放事件到 broker 失敗");
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "Redpanda 暫時無法接受事件。請確認 broker 在跑、[broker].brokers 設定正確，稍後重試",
    )
}

/// Redpanda producer handle。沒接上（`AppState.import` 為 `None` 或沒有 producer）
/// 回 503。`failed_events` 重放需要發得出事件才有意義。
fn producer_or_unavailable(state: &AppState) -> Result<&Arc<core_events::EventProducer>, ApiError> {
    let Some(import) = &state.import else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "未接上 Redpanda producer，無法重放事件。請設定 [broker].brokers 並重啟 osint-api",
        ));
    };
    let Some(producer) = import.producer.as_ref() else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "未接上 Redpanda producer，無法重放事件。請設定 [broker].brokers 並重啟 osint-api",
        ));
    };
    Ok(producer)
}

/// `POST /api/v1/ops/failed-events/{id}/replay`。operator 以上。
///
/// 把 failed event 存的原始 envelope 重新發回它原本的 topic（ADR-008 的手動
/// 復原路徑），成功後標記 `replayed_at`。資料壞掉（envelope 解不回來）回 500，
/// 因為那是資料本身的問題，跟呼叫端無關。成功與失敗都寫稽核（比照
/// `jobs.rs::retry_job`）。
pub async fn replay_failed_event(
    State(state): State<AppState>,
    principal: Principal,
    ip: ClientIp,
    axum::extract::Path(id): axum::extract::Path<Uuid>,
) -> Result<Json<core_model::FailedEvent>, ApiError> {
    principal.role.require(Permission::Write)?;
    let result = async {
        let store = store(&state)?;
        let event = store
            .get_failed_event(id)
            .await
            .map_err(storage_error)?
            .ok_or_else(|| {
                ApiError::new(
                    StatusCode::NOT_FOUND,
                    "not_found",
                    format!(
                        "failed event {id} 不存在。請先查 GET /api/v1/ops/failed-events \
                         拿一個有效的 id"
                    ),
                )
            })?;
        let envelope: core_events::EventEnvelope = serde_json::from_value(event.envelope.clone())
            .map_err(|err| {
            ApiError::internal(format!(
                "這筆 failed event 的 envelope 無法還原成事件：{err}。\
                     資料本身壞了，無法重放；若持續發生請檢查寫入時用的序列化邏輯"
            ))
        })?;
        let producer = producer_or_unavailable(&state)?;
        producer
            .publish_to_topic(&event.topic, None, &envelope)
            .await
            .map_err(event_error)?;
        // 重放成功才標記；publish 失敗就不標記，讓它躺著可以再重試。
        let replayed_at = Utc::now();
        if !store
            .mark_replayed(id, replayed_at)
            .await
            .map_err(storage_error)?
        {
            tracing::warn!(
                failed_event_id = %id,
                "重放成功但 mark_replayed 回 false（列已消失？）"
            );
        }
        // 重讀一次回更新後的列（比照 discovery.rs::set_candidate_status）。
        // `mark_replayed` 剛回 true，理論上一定讀得到；讀不到是有人從外部刪了列。
        match store.get_failed_event(id).await.map_err(storage_error)? {
            Some(event) => Ok(event),
            None => Err(ApiError::internal(format!(
                "重放成功、mark_replayed 也回 true，但重讀 {id} 讀不到列。\
                 請確認 failed_events 表沒有被外部刪除"
            ))),
        }
    }
    .await;
    audit_failed_event_replay(&state, &principal, &ip, id, &result).await;
    result.map(Json)
}

/// 重放動作的稽核。成功與失敗都寫（比照 `jobs.rs::audit_outcome` 的立意：
/// 只記成功的話，「一直嘗試重放同一筆不存在的 id」這種訊號完全看不到）。
async fn audit_failed_event_replay(
    state: &AppState,
    principal: &Principal,
    ip: &ClientIp,
    id: Uuid,
    result: &Result<core_model::FailedEvent, ApiError>,
) {
    match result {
        Ok(_) => {
            audit(
                state,
                principal,
                ip,
                AuditEvent {
                    action: AUDIT_FAILED_EVENT_REPLAY,
                    resource_type: "failed_event",
                    resource_id: Some(id.to_string()),
                    outcome: "success",
                    metadata: json!({}),
                },
            )
            .await;
        }
        Err(err) => {
            audit(
                state,
                principal,
                ip,
                AuditEvent {
                    action: AUDIT_FAILED_EVENT_REPLAY,
                    resource_type: "failed_event",
                    resource_id: Some(id.to_string()),
                    outcome: "rejected",
                    metadata: rejected_metadata(err, json!({})),
                },
            )
            .await;
        }
    }
}

// --------------------------------------------------------------- graph projection

/// `GET /ops/graph` 的回應。
#[derive(Debug, Clone, Serialize)]
pub struct GraphProjectionView {
    pub projection: String,
    pub lag: storage_core::ProjectionLag,
    pub rebuild: storage_core::RebuildStatus,
    /// PG（canonical）對 Neo4j（投影）的計數對帳（ADR-016 D9 M4-4）。查不到時 `null`，
    /// 原因在 [`Self::counts_error`]。新增欄位，既有欄位不變（API_COMPATIBILITY.md §2）。
    pub counts: Option<GraphCountsView>,
    pub counts_error: Option<String>,
}

/// 一項計數：PG 應有多少、Neo4j 實際多少、`diff = neo4j − pg`（正＝圖上多、負＝圖上少）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct CountPair {
    pub pg: u64,
    pub neo4j: u64,
    pub diff: i64,
}

impl CountPair {
    #[must_use]
    pub fn new(pg: u64, neo4j: u64) -> Self {
        let diff = i64::try_from(neo4j)
            .unwrap_or(i64::MAX)
            .saturating_sub(i64::try_from(pg).unwrap_or(i64::MAX));
        Self { pg, neo4j, diff }
    }
}

/// relationship 邊。`pg` = 兩端都在 entities 表且非自環的 relationships 列（graph-worker 投影條件）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RelationshipCountPair {
    #[serde(flatten)]
    pub count: CountPair,
    /// 其中一端已合併的列（仍會投影；merge 會改寫端點，正常為 0）。
    pub pg_touching_merged: u64,
}

/// 共現邊。`pg` = 兩端存在且未合併、應上圖的配對數，**不是** `entity_cooccurrences` 總列數。
/// 總列數與差額（一端已合併／不存在而刻意不上圖）另外列，給「PG 有 N 對、圖上只有 M 條」的判讀用。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct CooccurrenceCountPair {
    #[serde(flatten)]
    pub count: CountPair,
    /// `entity_cooccurrences` 總列數（同 `GET /ops/cooccurrence` 的 `pairs`）。
    pub pg_pairs_total: u64,
    pub pg_merged_endpoint: u64,
    pub pg_missing_endpoint: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct GraphCountsView {
    /// `:Entity` 節點。`pg` = 應投影邊的端點聯集。`--rebuild`（不 drop）不刪節點，
    /// 所以 `diff > 0` 可能只是邊被刪後留下的孤立節點。
    pub entity_nodes: CountPair,
    pub relationship_edges: RelationshipCountPair,
    pub cooccurrence_edges: CooccurrenceCountPair,
    /// 三項 `diff` 都是 0。兩邊不是同一瞬間取的：寫入進行中會跳動，穩定後才有對帳意義。
    pub in_sync: bool,
}

impl GraphCountsView {
    #[must_use]
    pub fn new(
        pg: &storage_core::GraphSourceCountsSnapshot,
        neo4j: &storage_core::GraphProjectionCountsSnapshot,
    ) -> Self {
        let entity_nodes = CountPair::new(pg.entity_nodes, neo4j.entity_nodes);
        let relationship_edges = RelationshipCountPair {
            count: CountPair::new(pg.relationship_edges, neo4j.relationship_edges),
            pg_touching_merged: pg.relationship_edges_touching_merged,
        };
        let cooccurrence_edges = CooccurrenceCountPair {
            count: CountPair::new(pg.cooccurrence_pairs_projectable, neo4j.cooccurrence_edges),
            pg_pairs_total: pg.cooccurrence_pairs,
            pg_merged_endpoint: pg.cooccurrence_pairs_merged_endpoint,
            pg_missing_endpoint: pg.cooccurrence_pairs_missing_endpoint,
        };
        let in_sync = entity_nodes.diff == 0
            && relationship_edges.count.diff == 0
            && cooccurrence_edges.count.diff == 0;
        Self {
            entity_nodes,
            relationship_edges,
            cooccurrence_edges,
            in_sync,
        }
    }
}

/// 計數查詢的逾時。兩邊各自套。Neo4j 的三個 count 走 count store；PG 那支會 JOIN
/// relationships／entity_cooccurrences，開發 DB 量級遠低於這個值。
pub const GRAPH_COUNTS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// 取兩邊計數。任何一邊沒接上、失敗或逾時都回 `Err(原因)`，由呼叫端放進 `counts_error`。
async fn graph_counts(gp: &crate::state::GraphProjectionState) -> Result<GraphCountsView, String> {
    let neo4j = gp.counts.as_ref().ok_or_else(|| {
        "圖計數未接上 Neo4j（graph_projection.counts 未設定）。請確認 [storage.graph] 設定並重啟 osint-api"
            .to_string()
    })?;
    let pg = gp.source.as_ref().ok_or_else(|| {
        "PG 側計數未接上（graph_projection.source 未設定）。請確認 DATABASE_URL 並重啟 osint-api"
            .to_string()
    })?;
    let timeout_msg = |side: &str| {
        format!(
            "{side} 計數查詢超過 {} 秒逾時。lag／rebuild 仍有效；稍後重試，持續逾時請看 GET /api/v1/ops/health",
            GRAPH_COUNTS_TIMEOUT.as_secs()
        )
    };
    let (n, p) = tokio::join!(
        tokio::time::timeout(GRAPH_COUNTS_TIMEOUT, neo4j.graph_projection_counts()),
        tokio::time::timeout(GRAPH_COUNTS_TIMEOUT, pg.graph_source_counts()),
    );
    let n = n.map_err(|_| timeout_msg("Neo4j"))?.map_err(|err| {
        format!(
            "Neo4j 計數查詢失敗：{}",
            StorageError::sanitize(&err.to_string())
        )
    })?;
    let p = p.map_err(|_| timeout_msg("PostgreSQL"))?.map_err(|err| {
        format!(
            "PostgreSQL 計數查詢失敗：{}",
            StorageError::sanitize(&err.to_string())
        )
    })?;
    Ok(GraphCountsView::new(&p, &n))
}

/// `GET /api/v1/ops/graph`。viewer 以上。沒接上 Neo4j 回 503，
/// 不影響 `/ops/health`（那邊已經有 `neo4j`／`neo4j_bolt` 兩筆）。
///
/// 計數（`counts`）查不到只會讓 `counts` 為 `null`、`counts_error` 說明原因，**不 503**：
/// lag 與 rebuild 狀態仍然有用。判讀見 `docs/operations/OPERATIONS.md`「圖投影計數對帳」。
///
/// 唯讀、不寫稽核——跟 `/ops/queues`／`/ops/dlq` 同一級。
pub async fn graph_projection(
    State(state): State<AppState>,
    principal: Principal,
) -> Result<Json<GraphProjectionView>, ApiError> {
    principal.role.require(Permission::Read)?;
    let gp = state.graph_projection.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "圖投影狀態未接上 Neo4j。請確認 [storage.graph] 設定並重啟 osint-api",
        )
    })?;
    let lag = gp
        .store
        .projection_lag(&gp.projection, Utc::now())
        .await
        .map_err(storage_error)?;
    let rebuild = gp
        .store
        .rebuild_status(&gp.projection)
        .await
        .map_err(storage_error)?;
    let (counts, counts_error) = match graph_counts(gp).await {
        Ok(view) => (Some(view), None),
        Err(reason) => {
            tracing::warn!(reason = %reason, "GET /ops/graph 計數查不到，counts 回 null");
            (None, Some(reason))
        }
    };
    Ok(Json(GraphProjectionView {
        projection: gp.projection.clone(),
        lag,
        rebuild,
        counts,
        counts_error,
    }))
}

// --------------------------------------------------------------- chunk ops

/// `GET /ops/chunks` 的回應（ADR-016 階段 5）。
///
/// `missing_vectors` = PG 段落數 − index 向量數（下限 0）。回填中、或 embedder 落後時 > 0；
/// 穩定後應為 0。`extra_vectors` > 0 代表 index 有 PG 已不存在的段落（重切後沒清掉，
/// 或 index 指向別的資料），要 `--rebuild --drop`。
///
/// 消費落後（lag）不在這裡：看 `GET /ops/queues` 的 `chunk-embedder` 列。
#[derive(Debug, Clone, Serialize)]
pub struct ChunkOpsView {
    pub index: String,
    pub chunked_documents: u64,
    pub chunks: u64,
    pub max_token_count: u32,
    pub vectors: u64,
    pub missing_vectors: u64,
    pub extra_vectors: u64,
    /// `missing_vectors == 0 && extra_vectors == 0`。
    pub in_sync: bool,
}

impl ChunkOpsView {
    #[must_use]
    pub fn new(index: String, stats: &storage_core::ChunkStats, vectors: u64) -> Self {
        let missing = stats.chunks.saturating_sub(vectors);
        let extra = vectors.saturating_sub(stats.chunks);
        Self {
            index,
            chunked_documents: stats.documents,
            chunks: stats.chunks,
            max_token_count: stats.max_token_count,
            vectors,
            missing_vectors: missing,
            extra_vectors: extra,
            in_sync: missing == 0 && extra == 0,
        }
    }
}

/// `GET /api/v1/ops/chunks`。viewer 以上。唯讀、不寫稽核（同 `/ops/graph`）。
///
/// 兩個計數不是同一瞬間取的：寫入進行中時差值會跳動，穩定後才有對帳意義。
pub async fn chunks(
    State(state): State<AppState>,
    principal: Principal,
) -> Result<Json<ChunkOpsView>, ApiError> {
    principal.role.require(Permission::Read)?;
    let c = state.chunks.get().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "段落對帳未接上 PostgreSQL 或 OpenSearch（OpenSearch 由 osint-api 在背景重試）。\
             持續 503 請確認兩者設定並看 GET /api/v1/ops/health",
        )
    })?;
    let stats = c.store.chunk_stats().await.map_err(storage_error)?;
    let vectors = c.search.count(&c.index).await.map_err(storage_error)?;
    Ok(Json(ChunkOpsView::new(c.index.clone(), &stats, vectors)))
}

// --------------------------------------------------------------- cooccurrence ops

/// `GET /api/v1/ops/cooccurrence`（ADR-016 D9 M3）。viewer 以上。唯讀、不寫稽核（同 `/ops/chunks`）。
///
/// 回 [`storage_core::CooccurrenceStats`] 全部欄位。各欄位意義與「不為 0 時要做什麼」見
/// `docs/developer/cooccurrence.md` 的 M3 一節。消費落後看 `GET /ops/queues` 的
/// `cooccurrence-worker` 兩列。
pub async fn cooccurrence(
    State(state): State<AppState>,
    principal: Principal,
) -> Result<Json<storage_core::CooccurrenceStats>, ApiError> {
    principal.role.require(Permission::Read)?;
    let c = state.cooccurrence.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "共現對帳未接上 PostgreSQL。請確認 DATABASE_URL 與 [storage.canonical] 設定，\
             並看 GET /api/v1/ops/health",
        )
    })?;
    let stats = c.store.cooccurrence_stats().await.map_err(storage_error)?;
    Ok(Json(stats))
}

// --------------------------------------------------------------- discovery ops

/// `GET /ops/discovery` 一次最多數幾筆來近似 backlog 計數。
///
/// 這個數字對齊 storage adapter 的 `clamp_limit`（1..=100），不是任意挑的。
/// 計畫草稿曾寫 1000，但 `list_candidates` 會把任何大於 100 的 limit 夾回 100，
/// 用 1000 的話 `saturated` 永遠不會亮、計數卻會被低估——那是靜默失效。
/// 沒有 COUNT 查詢可用，這是妥協——見 [`CandidateBacklogSummary`]。
const BACKLOG_COUNT_LIMIT: u32 = 100;
/// AI Run history 只回最近幾筆，這是總覽視圖不是完整清單
/// （完整清單走既有的 `GET /ai/runs`，支援 cursor 分頁）。
const RECENT_AI_RUN_LIMIT: u32 = 20;
/// 今天有用量的 collection 清單上限。對齊 storage `clamp_limit` 的 1..=100，
/// 選 50 是因為這個視圖是總覽不是完整對帳。
const COLLECTION_USAGE_LIMIT: u32 = 50;

/// `GET /ops/discovery` 的回應。SPEC_V0.3 §27 AI/Discovery Operations
/// 的讀側子集——只回現有資料能組出來的部分，見下方各欄位的排除說明。
#[derive(Debug, Clone, Serialize)]
pub struct DiscoveryOpsView {
    /// 目前設定的 AI 呼叫並發上限（`auto_approval.llm.max_concurrent`）。
    /// **這是靜態設定值，不是即時 in-flight 請求數**——目前系統裡沒有
    /// 任何地方在計數「現在有幾個 AI 呼叫正在進行」，這個欄位只回答
    /// 「設定成多少」，不回答「現在用了多少」。
    pub ai_max_concurrent_requests: usize,
    pub candidate_backlog: CandidateBacklogSummary,
    /// 最近 N 筆 AI Run（依 id 遞減）。跟 `GET /ai/runs` 是同一份資料，
    /// 這裡只是聚合進同一個 Ops 視圖方便一次看完。
    pub ai_run_recent: Vec<core_model::AiRun>,
    /// 今天有用量的 collection（`requests_used > 0` 或 `ai_calls_used > 0`）。
    /// 有上限 [`COLLECTION_USAGE_LIMIT`]；撞上限時
    /// [`Self::collection_daily_usage_truncated`] 為 true。
    pub collection_daily_usage: Vec<CollectionDailyUsageView>,
    pub collection_daily_usage_truncated: bool,
    /// `event_outbox` 待送列數（含尚未到期的退避列）。郵差跟不上或
    /// broker 掛掉時這個數字會往上爬。
    pub event_outbox_pending: u64,
    pub note: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CollectionDailyUsageView {
    pub collection_id: uuid::Uuid,
    pub date: chrono::NaiveDate,
    pub requests_used: i64,
    pub ai_calls_used: i64,
}

/// 依 [`core_model::CandidateStatus`] 各分一組的近似計數。
///
/// **這是近似值，不是精確計數**——底層沒有 COUNT 查詢，是對每個 status
/// 各撈一次（上限見 `BACKLOG_COUNT_LIMIT`）取 `.len()`。如果某個 status
/// 底下的 Candidate 數量超過這個上限，回傳的數字會被低估；那種情況下
/// `saturated: true` 會標記出來，代表「至少有這麼多」而不是「剛好這麼多」。
#[derive(Debug, Clone, Serialize)]
pub struct CandidateBacklogSummary {
    pub pending: usize,
    pub approved: usize,
    pub auto_approved: usize,
    pub rejected: usize,
    pub expired: usize,
    /// 任一個 status 的計數是否被 `BACKLOG_COUNT_LIMIT` 截斷。
    pub saturated: bool,
}

async fn count_candidates_by_status(
    store: &crate::state::SharedStore,
    status: core_model::CandidateStatus,
) -> Result<(usize, bool), ApiError> {
    let items = store
        .list_candidates(Some(status), None, BACKLOG_COUNT_LIMIT)
        .await
        .map_err(storage_error)?;
    let count = items.len();
    Ok((count, count as u32 >= BACKLOG_COUNT_LIMIT))
}

/// `GET /api/v1/ops/discovery`。viewer 以上。
///
/// SPEC_V0.3 §27 AI/Discovery Operations 的讀側子集。Admission Controller
/// 與 [`ai_gateway::ObservedPressure`] 已在閘道落地；這個端點**仍然沒有**
/// 佇列快照、pause／drain 操作。P0 刻意不看壓力訊號（互動路徑不被背景
/// 負載連帶拒絕）。`note` 重述這件事，避免呼叫端把缺欄位當成系統沒問題。
pub async fn discovery(
    State(state): State<AppState>,
    principal: Principal,
) -> Result<Json<DiscoveryOpsView>, ApiError> {
    principal.role.require(Permission::Read)?;
    let store = store(&state)?;

    let (pending, sat_pending) =
        count_candidates_by_status(store, core_model::CandidateStatus::Pending).await?;
    let (approved, sat_approved) =
        count_candidates_by_status(store, core_model::CandidateStatus::Approved).await?;
    let (auto_approved, sat_auto_approved) =
        count_candidates_by_status(store, core_model::CandidateStatus::AutoApproved).await?;
    let (rejected, sat_rejected) =
        count_candidates_by_status(store, core_model::CandidateStatus::Rejected).await?;
    let (expired, sat_expired) =
        count_candidates_by_status(store, core_model::CandidateStatus::Expired).await?;

    let ai_run_recent = store
        .list_ai_runs(None, None, RECENT_AI_RUN_LIMIT)
        .await
        .map_err(storage_error)?;

    let today = chrono::Utc::now().date_naive();
    let usage_rows = store
        .list_daily_usage(today, COLLECTION_USAGE_LIMIT)
        .await
        .map_err(storage_error)?;
    let collection_daily_usage_truncated = usage_rows.len() as u32 >= COLLECTION_USAGE_LIMIT;
    let collection_daily_usage = usage_rows
        .into_iter()
        .map(|row| CollectionDailyUsageView {
            collection_id: row.collection_id,
            date: row.date,
            requests_used: row.requests_used,
            ai_calls_used: row.ai_calls_used,
        })
        .collect();

    let event_outbox_pending = store.count_pending_outbox().await.map_err(storage_error)?;

    Ok(Json(DiscoveryOpsView {
        ai_max_concurrent_requests: state.auto_approval_max_concurrent,
        candidate_backlog: CandidateBacklogSummary {
            pending,
            approved,
            auto_approved,
            rejected,
            expired,
            saturated: sat_pending
                || sat_approved
                || sat_auto_approved
                || sat_rejected
                || sat_expired,
        },
        ai_run_recent,
        collection_daily_usage,
        collection_daily_usage_truncated,
        event_outbox_pending,
        note: "Admission Controller 與 ObservedPressure 已在 AI 閘道落地\
               （P0 刻意不看壓力訊號）。本端點仍無 P0–P4 佇列快照、\
               pause/resume/drain 操作、即時 TPS/TTFT。\
               本端點目前回：AI 呼叫並發上限設定值、Candidate backlog \
               各狀態近似計數、最近 AI Run 歷史、今天有用量的 collection、\
               event_outbox 待送列數。"
            .into(),
    }))
}

#[cfg(target_os = "linux")]
fn collect_process_metrics() -> Result<ProcessMetrics, ApiError> {
    let status = std::fs::read_to_string("/proc/self/status").map_err(proc_error)?;
    let stat = std::fs::read_to_string("/proc/self/stat").map_err(proc_error)?;
    let mut metrics = parse_process_metrics(&status, &stat)?;
    if let Some((total, available)) = disk_usage() {
        metrics.disk_bytes_total = Some(total);
        metrics.disk_bytes_available = Some(available);
    }
    Ok(metrics)
}

/// [`DISK_PATH`] 所在檔案系統的 `(總容量, 非特權可用空間)`，單位 bytes。
///
/// 量不到回 `None` 而不是 `(0, 0)`，並且**會記 warn**：磁碟指標悄悄變成 0
/// 會被讀成「磁碟滿了」，那是完全相反的結論。
///
/// 不引進 `sysinfo`／`nix`：需要的只有一次 `statvfs`，而 `libc` 本來就在相依樹裡
/// （見 workspace `Cargo.toml` 的註解）。
// `statvfs` 的欄位型別隨架構而異：x86_64 Linux 上 `f_frsize` 是 `u64`（所以 clippy
// 說 `u64::try_from` 多餘），但在 32-bit target 上是 `u32`／`c_ulong`。寫成 `as u64`
// 會在有朝一日型別變窄時靜默截斷，所以保留 try_from 並只關掉這一條 lint。
#[allow(clippy::useless_conversion)]
#[cfg(target_os = "linux")]
fn disk_usage() -> Option<(u64, u64)> {
    let path = c"/proc/self/cwd";
    debug_assert_eq!(path.to_bytes(), DISK_PATH.as_bytes());

    let mut raw = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` 是以 NUL 結尾的 C 字串字面值（存活於整個程式），
    // `raw` 是大小正確且對齊的可寫緩衝區。statvfs 成功（回 0）時會把它完整初始化。
    let rc = unsafe { libc::statvfs(path.as_ptr(), raw.as_mut_ptr()) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        tracing::warn!(
            path = DISK_PATH,
            error = %err,
            "statvfs 失敗，這輪 /ops/metrics 不回報 Disk 指標（欄位會是 null，不是 0）"
        );
        return None;
    }
    // SAFETY: statvfs 回 0，緩衝區已被核心初始化。
    let stat = unsafe { raw.assume_init() };

    // `f_frsize` 是「區塊大小」（fragment size），f_blocks／f_bavail 都以它為單位。
    // 不要用 `f_bsize`：那是偏好的 I/O 大小，在某些檔案系統上與前者不同。
    // 這些欄位的型別隨架構而異（c_ulong／u64），用 try_from 而不是 `as` 轉。
    let frsize = u64::try_from(stat.f_frsize).ok()?;
    let blocks = u64::try_from(stat.f_blocks).ok()?;
    let available = u64::try_from(stat.f_bavail).ok()?;
    Some((
        frsize.saturating_mul(blocks),
        frsize.saturating_mul(available),
    ))
}

#[cfg(not(target_os = "linux"))]
fn collect_process_metrics() -> Result<ProcessMetrics, ApiError> {
    Err(ApiError::new(
        StatusCode::NOT_IMPLEMENTED,
        "not_implemented",
        "行程資源指標目前只在 Linux 提供（資料來源是 /proc/self/status 與 /proc/self/stat）。\
         其他平台請用作業系統自己的監控，或看 GET /metrics 的聚合計數器",
    ))
}

#[cfg(target_os = "linux")]
fn proc_error(err: std::io::Error) -> ApiError {
    ApiError::internal(format!(
        "讀取 /proc/self 失敗：{err}。容器裡 /proc 被遮蔽或掛載受限時會這樣，\
         請確認沒有用 hidepid 或唯讀的 /proc 掛載"
    ))
}

/// 解析 `/proc/self/status` 與 `/proc/self/stat`。
///
/// 獨立成純函式是為了能用固定的樣本測——直接讀 `/proc` 的測試只能斷言
/// 「大於 0」，解析錯一個欄位也看不出來。
fn parse_process_metrics(status: &str, stat: &str) -> Result<ProcessMetrics, ApiError> {
    let rss_bytes = status_kb(status, "VmRSS").unwrap_or(0);
    let peak_rss_bytes = status_kb(status, "VmHWM").unwrap_or(rss_bytes);
    let virtual_bytes = status_kb(status, "VmSize").unwrap_or(0);
    let threads = status_field(status, "Threads")
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(1);

    // `/proc/self/stat` 的第二欄是 comm，**可能含空白與括號**（行程名是可控的）。
    // 從最後一個 ')' 之後開始切，才不會把欄位位置算偏。
    let rest = stat
        .rsplit_once(')')
        .map(|(_, rest)| rest)
        .ok_or_else(|| ApiError::internal("/proc/self/stat 格式不如預期（找不到 comm 的結尾）"))?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    // rest[0] 是 state（第 3 欄），所以 utime（第 14 欄）在 index 11、stime 在 12。
    let utime: u64 = fields.get(11).and_then(|v| v.parse().ok()).unwrap_or(0);
    let stime: u64 = fields.get(12).and_then(|v| v.parse().ok()).unwrap_or(0);

    Ok(ProcessMetrics {
        rss_bytes,
        peak_rss_bytes,
        virtual_bytes,
        threads,
        cpu_user_seconds: utime as f64 / CLOCK_TICKS_PER_SEC as f64,
        cpu_system_seconds: stime as f64 / CLOCK_TICKS_PER_SEC as f64,
        clock_ticks_per_sec: CLOCK_TICKS_PER_SEC,
        disk_path: DISK_PATH,
        // Disk 由 collect_process_metrics 走 statvfs 補上（這裡是純解析函式，不碰系統）。
        disk_bytes_total: None,
        disk_bytes_available: None,
    })
}

fn status_field<'a>(status: &'a str, key: &str) -> Option<&'a str> {
    status
        .lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix(':'))
}

/// `VmRSS:\t   12345 kB` → bytes。
fn status_kb(status: &str, key: &str) -> Option<u64> {
    let value = status_field(status, key)?;
    let kb: u64 = value.split_whitespace().next()?.parse().ok()?;
    Some(kb * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    const STATUS: &str = "Name:\tosint-api\nThreads:\t9\nVmSize:\t 2097152 kB\nVmHWM:\t   65536 kB\nVmRSS:\t   32768 kB\n";
    // 欄位取自真實的 /proc/self/stat，utime=123、stime=45。
    const STAT: &str = "1234 (osint-api) S 1 1234 1234 0 -1 4194304 1000 0 0 0 123 45 0 0 20 0 9 0 100 2147483648 8192 18446744073709551615";

    /// §29：還沒接上時 `/ops/health` 必須看得到 down（舊版是根本不在名單裡）；
    /// 背景任務掛上後，同一個檢查物件改成實際探活。
    #[tokio::test]
    async fn late_check_is_down_until_attached_then_probes() {
        let slot: crate::state::Late<storage_core::mock::MockSearchStore> =
            crate::state::Late::empty();
        let check = LateCheck::new("opensearch", slot.clone(), |s| Arc::new(s.clone()));

        let before = check.check().await;
        assert!(!before.healthy);
        assert_eq!(before.name, "opensearch");
        assert!(before.message.contains("背景重試"), "{}", before.message);

        assert!(slot.set(Arc::new(storage_core::mock::MockSearchStore::default())));
        let after = check.check().await;
        assert!(after.healthy, "{}", after.message);
        assert_eq!(after.name, "opensearch");
    }

    #[test]
    fn late_sets_once_and_clones_share_the_slot() {
        let slot: crate::state::Late<u32> = None.into();
        let handler_view = slot.clone();
        assert!(handler_view.get().is_none());
        assert!(slot.set(Arc::new(1)));
        assert_eq!(
            handler_view.get().map(|v| **v),
            Some(1),
            "clone 要看得到背景掛上的值"
        );
        assert!(!slot.set(Arc::new(2)), "只會連上一次，不覆寫");
        assert_eq!(handler_view.get().map(|v| **v), Some(1));
        let preset: crate::state::Late<u32> = Some(Arc::new(7)).into();
        assert!(preset.is_some());
    }

    #[test]
    fn parses_memory_and_cpu() {
        let m = parse_process_metrics(STATUS, STAT).unwrap();
        assert_eq!(m.rss_bytes, 32768 * 1024);
        assert_eq!(m.peak_rss_bytes, 65536 * 1024);
        assert_eq!(m.virtual_bytes, 2097152 * 1024);
        assert_eq!(m.threads, 9);
        assert!((m.cpu_user_seconds - 1.23).abs() < 1e-9);
        assert!((m.cpu_system_seconds - 0.45).abs() < 1e-9);
    }

    #[test]
    fn comm_with_spaces_and_parens_does_not_shift_the_fields() {
        // 行程名是可控的：`(my (weird) name)` 會讓「用空白切第 14 欄」整個算錯，
        // 而且結果只是一個看起來很合理的錯誤數字。
        let stat =
            "1234 (my (weird) name) S 1 1234 1234 0 -1 4194304 1000 0 0 0 123 45 0 0 20 0 9 0 100";
        let m = parse_process_metrics(STATUS, stat).unwrap();
        assert!((m.cpu_user_seconds - 1.23).abs() < 1e-9);
    }

    #[test]
    fn missing_fields_degrade_instead_of_failing() {
        // /proc 在某些容器設定下欄位會少。少一個欄位不該讓整個 endpoint 回 500。
        let m = parse_process_metrics("Name:\tx\n", STAT).unwrap();
        assert_eq!(m.rss_bytes, 0);
        assert_eq!(m.threads, 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn real_proc_reports_a_non_zero_rss() {
        let m = collect_process_metrics().expect("讀 /proc/self");
        assert!(m.rss_bytes > 0, "實際 RSS 不可能是 0：{m:?}");
        assert!(m.threads >= 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn real_statvfs_reports_a_non_zero_disk_total() {
        let m = collect_process_metrics().expect("讀 /proc/self");
        let total = m
            .disk_bytes_total
            .expect("statvfs 量得到 /proc/self/cwd 所在的檔案系統");
        let available = m.disk_bytes_available.expect("同上");
        // 「量不到」在這個 API 是 null；跑得起來的測試環境一定有檔案系統，
        // 所以這裡出現 None 或 0 都代表 statvfs 的欄位解錯了，不是環境問題。
        assert!(total > 0, "檔案系統總容量不可能是 0：{m:?}");
        assert!(
            available <= total,
            "可用空間不可能大於總容量（多半是 f_frsize 用錯欄位）：{m:?}"
        );
        assert_eq!(m.disk_path, "/proc/self/cwd");
    }

    #[test]
    fn pure_parser_leaves_disk_unmeasured() {
        // parse_process_metrics 不碰系統，Disk 必須是 null 而不是 0——
        // 0 會被讀成「磁碟滿了」。
        let m = parse_process_metrics(STATUS, STAT).unwrap();
        assert_eq!(m.disk_bytes_total, None);
        assert_eq!(m.disk_bytes_available, None);
    }

    fn sample_connector() -> core_model::Connector {
        core_model::Connector {
            id: uuid::Uuid::from_u128(1000),
            source_id: uuid::Uuid::nil(),
            name: "test".into(),
            connector_type: "rss".into(),
            version: "0.1.0".into(),
            enabled: true,
            configuration: json!({}),
            credential_reference: None,
            schedule: Some("*/15 * * * *".into()),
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

    fn health_now(
        connector: &core_model::Connector,
        now: chrono::DateTime<chrono::Utc>,
    ) -> ConnectorHealth {
        connector_health(
            connector,
            now,
            DEFAULT_STALE_AFTER_SECS,
            &BackoffConfig::default(),
        )
    }

    #[test]
    fn disabled_connector_is_healthy_even_with_errors() {
        let mut c = sample_connector();
        c.enabled = false;
        c.error_count = 4;
        c.status = "error".into();
        let h = health_now(&c, Utc::now());
        assert!(h.healthy, "停用不算故障：{h:?}");
        assert!(h.reason.is_none());
        assert_eq!(h.error_count, 4);
    }

    #[test]
    fn stuck_running_beats_error_count() {
        let mut c = sample_connector();
        c.status = "running".into();
        c.error_count = 2;
        c.last_run = Some(Utc::now() - chrono::Duration::hours(2));
        let h = health_now(&c, Utc::now());
        assert!(!h.healthy);
        let reason = h.reason.expect("應有原因");
        assert!(
            reason.contains("running"),
            "卡在 running 應優先於 error_count：{reason}"
        );
        assert!(reason.contains("重啟 osint-collector"), "{reason}");
    }

    #[test]
    fn recent_running_is_not_stuck() {
        let mut c = sample_connector();
        c.status = "running".into();
        c.last_run = Some(Utc::now() - chrono::Duration::minutes(10));
        let h = health_now(&c, Utc::now());
        assert!(h.healthy, "跑了 10 分鐘不算卡住：{h:?}");
    }

    #[test]
    fn error_count_sets_backing_off_and_last_error() {
        let now = chrono::Utc.with_ymd_and_hms(2026, 1, 1, 12, 3, 0).unwrap();
        let mut c = sample_connector();
        c.error_count = 1;
        c.status = "error".into();
        c.last_run = Some(chrono::Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap());
        c.checkpoint = json!({"last_error": "連不上來源"});
        let h = health_now(&c, now);
        assert!(!h.healthy);
        assert!(h.backing_off, "n=1 退避 5 分鐘，12:03 應仍在窗內");
        assert_eq!(h.last_error.as_deref(), Some("連不上來源"));
        assert!(h.next_attempt_at.is_some());
        let reason = h.reason.expect("應有原因");
        assert!(reason.contains("reset-backoff"), "{reason}");
    }

    #[test]
    fn unscheduled_next_attempt_at_is_none() {
        let mut c = sample_connector();
        c.schedule = None;
        c.error_count = 3;
        c.last_run = Some(Utc::now());
        let h = health_now(&c, Utc::now());
        assert_eq!(h.next_attempt_at, None);
        assert!(!h.healthy);
    }

    /// `/ops/graph` 計數：diff 方向（neo4j − pg）、in_sync、扁平化後的 JSON 鍵。
    #[test]
    fn graph_counts_view_diff_sign_and_shape() {
        let pg = storage_core::GraphSourceCountsSnapshot {
            relationship_edges: 280,
            relationship_edges_touching_merged: 0,
            cooccurrence_pairs: 1806,
            cooccurrence_pairs_projectable: 1700,
            cooccurrence_pairs_merged_endpoint: 106,
            cooccurrence_pairs_missing_endpoint: 0,
            entity_nodes: 1276,
        };
        let neo = storage_core::GraphProjectionCountsSnapshot {
            entity_nodes: 0,
            relationship_edges: 281,
            cooccurrence_edges: 1700,
        };
        let v = GraphCountsView::new(&pg, &neo);
        assert_eq!(v.entity_nodes.diff, -1276, "空圖 → 負");
        assert_eq!(v.relationship_edges.count.diff, 1, "圖上多 → 正");
        assert_eq!(
            v.cooccurrence_edges.count.diff, 0,
            "比的是可上圖的 1700，不是 1806"
        );
        assert!(!v.in_sync);
        let json = serde_json::to_value(v).unwrap();
        assert_eq!(
            json["cooccurrence_edges"],
            json!({"pg": 1700, "neo4j": 1700, "diff": 0, "pg_pairs_total": 1806,
                   "pg_merged_endpoint": 106, "pg_missing_endpoint": 0})
        );
        assert_eq!(
            json["entity_nodes"],
            json!({"pg": 1276, "neo4j": 0, "diff": -1276})
        );
        let ok = GraphCountsView::new(
            &pg,
            &storage_core::GraphProjectionCountsSnapshot {
                entity_nodes: 1276,
                relationship_edges: 280,
                cooccurrence_edges: 1700,
            },
        );
        assert!(ok.in_sync);
    }

    struct SlowCounts;
    #[async_trait]
    impl HealthProvider for SlowCounts {
        async fn health(&self) -> Result<storage_core::StorageHealth, StorageError> {
            Ok(storage_core::StorageHealth::ok("slow", "ok"))
        }
    }
    #[async_trait]
    impl storage_core::GraphProjectionCounts for SlowCounts {
        async fn graph_projection_counts(
            &self,
        ) -> Result<storage_core::GraphProjectionCountsSnapshot, StorageError> {
            tokio::time::sleep(GRAPH_COUNTS_TIMEOUT * 3).await;
            Ok(Default::default())
        }
    }
    struct FailingSource;
    #[async_trait]
    impl storage_core::GraphSourceCounts for FailingSource {
        async fn graph_source_counts(
            &self,
        ) -> Result<storage_core::GraphSourceCountsSnapshot, StorageError> {
            Err(StorageError::Unavailable {
                backend: "postgres",
                message: "連不上 postgres://user:secret@db:5432/x".into(),
            })
        }
    }
    struct OkSource;
    #[async_trait]
    impl storage_core::GraphSourceCounts for OkSource {
        async fn graph_source_counts(
            &self,
        ) -> Result<storage_core::GraphSourceCountsSnapshot, StorageError> {
            Ok(Default::default())
        }
    }

    fn gp(
        counts: Option<Arc<dyn storage_core::GraphProjectionCounts + Send + Sync>>,
        source: Option<Arc<dyn storage_core::GraphSourceCounts + Send + Sync>>,
    ) -> crate::state::GraphProjectionState {
        crate::state::GraphProjectionState {
            store: Arc::new(storage_core::mock::MockGraphStore::new()),
            projection: "p".into(),
            counts,
            source,
        }
    }

    /// 計數逾時、查詢失敗、沒接上：都回 Err(原因)（handler 轉成 counts: null），不 panic、不 503。
    /// 失敗訊息要過 sanitize（不能把 DSN 密碼帶到 Operations Center）。
    /// 逾時那一段實際等 GRAPH_COUNTS_TIMEOUT（5 秒；workspace 的 tokio 沒開 test-util，不能暫停時鐘）。
    #[tokio::test]
    async fn graph_counts_errors_become_reasons() {
        let mock: Arc<dyn storage_core::GraphProjectionCounts + Send + Sync> =
            Arc::new(storage_core::mock::MockGraphStore::new());
        let err = graph_counts(&gp(None, Some(Arc::new(OkSource))))
            .await
            .unwrap_err();
        assert!(err.contains("未接上 Neo4j"), "{err}");
        let err = graph_counts(&gp(Some(mock.clone()), None))
            .await
            .unwrap_err();
        assert!(err.contains("PG 側"), "{err}");
        let err = graph_counts(&gp(Some(Arc::new(SlowCounts)), Some(Arc::new(OkSource))))
            .await
            .unwrap_err();
        assert!(err.contains("逾時"), "{err}");
        let err = graph_counts(&gp(Some(mock.clone()), Some(Arc::new(FailingSource))))
            .await
            .unwrap_err();
        assert!(err.contains("PostgreSQL 計數查詢失敗"), "{err}");
        assert!(!err.contains("secret"), "要 sanitize：{err}");
        let ok = graph_counts(&gp(Some(mock), Some(Arc::new(OkSource))))
            .await
            .unwrap();
        assert!(ok.in_sync, "兩邊都 0");
    }
}
