# Observability（V0.1 Phase 2）

- tracing：`tracing-subscriber` 0.3.23 JSON。`RUST_LOG` 可覆寫，預設 `info`。
- metrics：行程內原子計數，`GET /metrics` 輸出 Prometheus text。**沒有** OpenTelemetry exporter。
- 計數名稱對齊 SPEC §24：`collected_total`、`raw_bytes`、`duplicate`、`processing_latency`、`queue_depth`、`failed_jobs`、`connector_errors`、`search_latency`。
- health 埠：`osint-api` `127.0.0.1:18080`、`osint-collector` `18081`、`osint-normalizer` `18082`。本機常見情境：8080 可能被其他本機服務占用（例如另一套安全/情資平台），因此 health 埠改用 18080 以上。

## `/metrics` 的存取控制（Phase 6a 決定：維持公開）

`GET /metrics` **不需要認證**，這是刻意的決定，不是還沒做：

1. Prometheus 的預設 scrape 設定不帶憑證。要求 JWT 等於讓每個佈署都得先處理
   「誰來簽一把永不過期的 scraper token」——那會生出一把比 `/metrics` 本身更值得保護的
   長期憑證。
2. 輸出的是**聚合計數器**，沒有 source 名稱、URL、實體內容或任何識別碼
   （欄位見 `crates/core-observability/src/metrics.rs` 的 `render_prometheus`）。
3. 預設 `[http].bind` 是 `127.0.0.1:18080`，不對外。

### 部署時必須做的事

**量體本身仍是情報**——「今天收集量突然掉到零」「queue_depth 一直在漲」對觀察者有意義。
所以 `/metrics` 要靠網路層限制，不是靠「反正沒人知道路徑」：

- 綁 loopback 或內網介面（預設就是 loopback），或
- 放在只允許 Prometheus 來源 IP 的 reverse proxy 後面。

之後若要加認證，Prometheus 支援 `authorization.credentials_file`，
屆時應做成設定開關而不是硬性要求——不要讓本機開發也得先簽 token。

## 稽核（audit）

Phase 6a 起 `AuditLog` 落地到 Postgres 的 `audit_log` 表。哪些動作會寫、
`ip` 欄位為什麼不讀 `X-Forwarded-For`、以及「沒有保留策略」這個已知限制，
見 `docs/developer/security.md` 的 AuditLog 一節。

## `/api/v1/ops/*`（Phase 6b）

四個健康／指標端點的分工——**它們不可以互相取代**：

| 端點 | 認證 | 回答的問題 | 誰在看 |
|---|---|---|---|
| `GET /health` | 公開 | 行程活著嗎 | liveness probe |
| `GET /ready` | 公開 | 這個行程現在能收流量嗎 | readiness probe、LB |
| `GET /metrics` | 公開 | 聚合計數器（收了幾筆、重複率、佇列深度…） | Prometheus |
| `GET /api/v1/ops/health` | viewer+ | **整套系統**哪一塊壞了 | 運維的人 |
| `GET /api/v1/ops/metrics` | viewer+ | **這個行程**吃了多少記憶體／CPU | 運維的人 |
| `GET /api/v1/ops/graph` | viewer+ | 圖投影 lag／rebuild（含共現階段）／PG↔Neo4j 計數對帳 | 運維的人 |
| `GET /api/v1/ops/chunks` | viewer+ | 段落表對段落向量 index（`osint-chunks`）的計數對帳 | 運維的人 |
| `GET /api/v1/ops/discovery` | viewer+ | AI 並發上限設定值、Candidate backlog、最近 AI Run、今天有用量的 collection、`event_outbox_pending` | 運維的人 |

`/api/v1/ops/*` 另有七條（與上表不是「健康／指標」的分工關係，所以不列在表內）：
`GET /ops/connectors`（連接器狀態，含 `backing_off`／`next_attempt_at`／`last_error`）、
`POST /ops/connectors/{id}/reset-backoff`（結束失敗退避，operator 以上）、
`GET /ops/queues`（佇列／consumer lag）、`GET /ops/dlq`（dead letter，`?type=` 依 job type 過濾）、
`POST /ops/jobs/purge`（清除終態 job，admin；`dry_run` 只計數）、
`GET /ops/failed-events`（失敗事件列表）、`POST /ops/failed-events/{id}/replay`
（重送，operator 以上）。完整清單以 `crates/core-api/src/routes.rs` 為準。

### collector 退避 metrics

`osint-collector` 的 `/metrics`（health 埠）另輸出：

| 名稱 | 類型 | 意義 |
|---|---|---|
| `osint_collector_connectors_backing_off` | gauge | 本輪因 cron 到期但仍在退避窗內而略過的連接器數。**不是**「目前處於退避中的連接器總數」：剛失敗、cron 下個時點還沒到的算 NotDue，不計入，所以失敗後到下一個 cron 時點之前會顯示 0（2026-10-28 實測：04:09 開始大量失敗，04:15 時點過後才從 0 跳到 368）。要看哪些連接器在退避中，用 `GET /api/v1/ops/connectors` 的 `backing_off` 欄位 |
| `osint_collector_backoff_skipped_total` | counter | 同上，累計（只計 `BackingOff`，不含公平性延後的 `RetryDeferred`） |
| `osint_collector_tick_duration_ms` | gauge | 最近一次 tick 耗時（毫秒） |
| `osint_collector_shutdown_cancelled_total` | counter | 優雅停止時 drain 逾時、被 abort 收尾的 in-flight 筆數 |
| `osint_collector_orphans_reclaimed_total` | counter | 啟動時 `reclaim_orphan_collect_runs` 收回的 job＋connector 數 |
| `osint_collector_downstream_lag` | gauge | 最近一次**成功**查到的 normalizer `raw.collected` lag。fail-open 時保留上次成功值，不寫 0 |
| `osint_collector_backpressure_state` | gauge | 0=normal、1=throttle（本輪併發 1）、2=pause（本輪不派）。`enabled=false` 時固定 0 |
| `osint_collector_lag_probe_failures_total` | counter | lag 探針失敗或逾時次數（fail-open，不擋收集） |
| `osint_collector_backpressure_skipped_total` | counter | 因 pause 本輪略過、未改 `last_run`／`error_count`／`status` 的連接器數 |

設定見 `[collector] backoff_base_secs`／`backoff_max_secs`／`max_retry_per_tick`／`shutdown_drain_secs`，
以及 `[collector.backpressure]`（`throttle_lag`／`pause_lag`／`lag_check_interval_secs`／`probe_timeout_ms`）。
pause **不會**讓 `/ready` 變 503。

drain 期間 `/health` 維持 200（liveness）、`/ready` 回 503（readiness）。若 liveness 也 503，編排器會 SIGKILL。訊號 helper 是 `core_observability::shutdown_signal`（目前只有 collector 接上）。

### jobs 保留期限 metric

`osint-api` 的 `/metrics` 另輸出：

| 名稱 | 類型 | 意義 |
|---|---|---|
| `osint_jobs_purged_total` | counter | 實際刪除的 job 列數（dry-run 不計）。排程與手動端點共用；`MetricsRegistry` extra counter 不支援 label，所以不分來源 |

設定見 `[retention.jobs]`。

### event outbox metrics

`osint-api` 的 `/metrics` 另輸出（郵差每輪更新）：

| 名稱 | 類型 | 意義 |
|---|---|---|
| `osint_event_outbox_pending` | gauge | 待送列數（含尚未到期的退避列）。broker 掛掉或郵差沒跑時會往上爬 |
| `osint_event_outbox_published_total` | counter | 成功送到 Redpanda 的次數 |
| `osint_event_outbox_publish_failures_total` | counter | 本輪發送失敗（列留在表裡、依退避重試） |
| `osint_event_outbox_oldest_pending_age_secs` | gauge | 最舊待送列的年齡（秒）。沒有待送列時為 0 |

`GET /api/v1/ops/discovery` 的 `event_outbox_pending` 與 gauge 同源（當下 `count_pending_outbox()`）。
設定見 `[event_outbox]`。broker 連不上時郵差不啟動，gauge 不會更新，請看 API 啟動 log
「Redpanda 未連上；event_outbox 列仍會寫入，但不啟動郵差」。

### resolver 名單方法 metrics（ADR-018 M-c，2026-12-09）

`osint-api` 與 `osint-stix-worker` 的 `/metrics` 各自輸出（兩個行程各算各的；`MetricsRegistry` 沒有 label，
所以每個計數一個名稱）。共 **12 個**，都是 counter：

| 名稱 | 意義 |
|---|---|
| `osint_resolver_reference_list_runs_total` | 真的查了名單的 resolve 次數。停用、實體已被合併、型別不在 `entity_types` 內都**不算** |
| `osint_resolver_reference_list_entry_hits_total` | 被 resolve 的實體命中幾筆不同的名單 entry（過時版本不算） |
| `osint_resolver_reference_list_candidates_total` | **組出**幾筆候選。⚠️ 含刷新既有列，不是新寫入的列數：同一對從兩邊各 resolve 一次是 2，候選表只有 1 列。整合測試實測四次 resolve 得 4，表裡 2 列 |
| `osint_resolver_reference_list_ambiguous_total` | 其中幾筆是歧義候選（分數 0.45） |
| `osint_resolver_reference_list_stale_skipped_total` | 因名單版本的 `key_normalizer` 過時而丟掉的命中數（同一次 resolve 內同一個 key 只算一次）。不為 0 → 照 `OPERATIONS.md`「名單比對」處理 |
| `osint_resolver_reference_list_truncated_total` | 有任何一個上限生效的 resolve 次數（該次候選的 evidence 帶 `truncated=true`） |
| `osint_resolver_reference_list_skipped_type_total` | 因型別不在 `entity_types` 內而跳過的次數 |
| `osint_resolver_reference_list_skipped_merged_total` | 因實體已被合併而跳過的次數 |
| `osint_resolver_reference_list_guard_rejected_total` | 用名單別名查到了實體，但它的名稱算出的 key 與別名的 key 不同而丟掉的次數。**不為 0 代表名單 key 與實體名稱的兩套正規化在某些名稱上分岔了**（或實體的 `name`／`normalized_name` 不一致），見 `name-lexicon.md` |
| `osint_resolver_reference_list_name_lookups_total` | 成本：多打了幾次「用名稱找實體」的 canonical 查詢 |
| `osint_resolver_reference_list_list_lookups_total` | 成本：多打了幾次名單查詢（同一次 resolve 內同一個 key 有快取） |
| `osint_resolver_reference_list_errors_total` | 名單方法查詢出錯而被降級的 resolve 次數。該次 resolve 照樣回 200、其他方法的候選照常，**只有這個計數與 warn log 看得出來** |

**這組指標有沒有出現本身就是訊號**（與上面「第一次觸發前不會出現」的 counter 不同：名單方法接上時會先全部登錄成 0）：

| `/metrics` 上看到 | 意思 |
|---|---|
| 完全沒有 `osint_resolver_reference_list_` 開頭的名稱 | 名單方法**沒接上或被停用**（`[resolver.reference_list] enabled = false`，或 `entity_types` 寫錯被強制停用——看啟動 log 的 error） |
| 有，而且 `runs_total` 是 0 | 接上了，但還沒有任何符合型別的實體被 resolve 過 |
| `runs_total` > 0、`entry_hits_total` 是 0 | 查過了，實體名稱沒命中任何名單 entry（開發 DB 目前預期就是這樣，見 ADR-018「M-c 實際做法」的已知限制） |

兩種狀態（沒有這組名稱／接上未跑時 12 個都是 0）都已由整合測試經 HTTP 驗證。
設定見 `[resolver.reference_list]`；演算法與降級見 `docs/developer/resolver.md`「`reference_list`」。

### AI 閘道 metrics

`osint-api` 與 `osint-stix-worker` 的 `/metrics` 另輸出（`MetricsRegistry`
沒有 label，拒絕原因用獨立 counter 拆開）：

| 名稱 | 類型 | 意義 |
|---|---|---|
| `osint_ai_admission_p0_available` | gauge | P0 剩餘保留名額 |
| `osint_ai_admission_shared_available` | gauge | P1–P4 共用佇列剩餘名額 |
| `osint_ai_admission_rejected_total` | counter | admission 被拒合計 |
| `osint_ai_admission_rejected_p0_busy_total` | counter | P0 名額已滿 |
| `osint_ai_admission_rejected_pressure_total` | counter | 被壓力訊號擋下 |
| `osint_ai_quota_rejected_total` | counter | 額度拒絕（含 fail-closed） |
| `osint_ai_http_429_total` | counter | 後端回 429 |
| `osint_ai_http_timeout_total` | counter | 後端逾時 |
| `osint_ai_http_5xx_total` | counter | 後端 5xx |
| `osint_ai_inflight_requests` | gauge | 正在飛的請求數 |
| `osint_ai_pressure_state` | gauge | 0=Normal、1=Elevated、2=High、3=Critical |

壓力門檻見 `[ai_gateway.pressure]`（推測值、未做容量測試）。P0 刻意不看
壓力訊號。額度拒絕用 `debug!` 記，後端不可用才 `warn!`。

### 為什麼 Redis／Redpanda 不放進 `/ready`

`/ready` 決定的是「要不要把流量送進來」。API 自己不需要 Redis 與 Redpanda
（它們是 collector／worker 的節流快取與事件匯流排），把它們塞進 `/ready`
會讓「Redis 掛了」變成「API 不接受任何查詢」——而那時 API 其實還能好好地
回答 `GET /objects`。

反過來說，運維**必須**看得到它們，因為 pipeline 會因為它們掛掉而變慢卻不報錯。
所以它們出現在 `/api/v1/ops/health`。

### 為什麼 ops 端點需要認證，`/metrics` 卻公開

`/metrics` 輸出的是沒有識別碼的聚合計數器（理由見上方一節）。
`/api/v1/ops/health` 輸出的是**後端拓樸與故障點**：哪些後端存在、哪一個現在是壞的。
那對外部觀察者是有價值的情報（「他們的搜尋投影掛了」＝「現在推進去的東西不會被索引」），
所以它要 viewer 以上。

### 新增一個後端要改哪裡

`main.rs` 裡多包一個 `BackendCheck::new("<名字>", Arc::new(<adapter>))` 進
`health_checks`，連不上時 `missing.push("<名字>")`。
**`ops.rs` 不需要改**——它只認 `HealthProvider`，不知道後面是什麼
（CLAUDE.md §13：Domain Service → capability interface → concrete adapter）。

漏掉 `missing.push` 的後果是：那個後端在 `/ops/health` 上**完全不存在**，
既不是綠的也不是紅的，回應看起來一切正常。
