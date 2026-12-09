# 設定檔

這一頁說明 `config/default.toml` 的主要設定區段，以及怎麼覆寫它們。

---

## 覆寫方式

### 環境變數

所有設定都可以用環境變數覆寫，格式是 `OSINT__<區段>__<鍵>`（大寫、巢狀用雙底線）：

```bash
# 覆寫 [storage.search].url
OSINT__STORAGE__SEARCH__URL=http://opensearch:9200

# 覆寫 [http].bind
OSINT__HTTP__BIND=0.0.0.0:18080

# 覆寫 [broker].brokers
OSINT__BROKER__BROKERS=redpanda:29092
```

### 密鑰（SecretRef）

密鑰不能直接寫在設定檔，要用 `SecretRef` 格式：

| 格式 | 說明 | 例子 |
|---|---|---|
| `env:<變數名>` | 從環境變數讀取 | `"env:DATABASE_URL"` |
| `file:<路徑>` | 從檔案讀取 | `"file:/run/secrets/jwt_secret"` |
| `store:<名稱>` | 從外部密鑰管理系統讀取 | 視部署環境而定 |

---

## 主要設定區段

### `[app]`

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `environment` | `"dev"` | 執行環境，影響 log 格式與部分行為 |

---

### `[http]`（僅 osint-api）

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `bind` | `"127.0.0.1:18080"` | 監聽位址與埠。容器內需要覆寫成 `0.0.0.0:18080` |
| `rate_limit_per_second` | `20` | 每秒請求上限（按 IP） |
| `request_body_limit_bytes` | `1048576`（1 MiB） | 一般 API 請求的 body 上限（匯入端點另外有更寬的上限） |

---

### `[auth]`（僅 osint-api）

| 鍵 | 說明 |
|---|---|
| `jwt_secret_ref` | JWT 簽名密鑰，用 SecretRef 格式（例如 `"env:JWT_SECRET"`）。必須至少 32 個 ASCII byte |
| `jwt_issuer` | JWT 的 `iss` 欄位，預設 `"osint-core"` |
| `jwt_ttl_secs` | 簽發的 token 有效期秒數，預設 3600（1 小時） |

---

### `[storage.canonical]`

PostgreSQL 連線設定（這是唯一的真實資料來源）：

| 鍵 | 說明 |
|---|---|
| `adapter` | 固定 `"postgres"` |
| `dsn_secret_ref` | 連線字串，用 SecretRef 格式（例如 `"env:DATABASE_URL"`） |
| `pool_max` | 連線池上限，預設 10 |

---

### `[storage.search]`

OpenSearch 連線設定（搜尋投影，可重建）：

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `adapter` | `"opensearch"` | |
| `url` | `"http://127.0.0.1:9200"` | 容器內覆寫為 `http://opensearch:9200`；本機 dev 覆寫為 `http://127.0.0.1:19200` |

---

### `[storage.object]`

S3 相容物件儲存（SeaweedFS）連線設定：

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `adapter` | `"s3"` | |
| `endpoint` | `"http://127.0.0.1:8333"` | 容器內覆寫為 `http://seaweedfs:8333` |
| `bucket` | `"raw-evidence"` | |
| `access_key_ref` | | 用 SecretRef（例如 `"env:S3_ACCESS_KEY"`） |
| `secret_key_ref` | | 用 SecretRef（例如 `"env:S3_SECRET_KEY"`） |

---

### `[storage.cache]`

Redis 連線設定：

| 鍵 | 說明 |
|---|---|
| `adapter` | 固定 `"redis"` |
| `url_secret_ref` | Redis URL，用 SecretRef（例如 `"env:REDIS_URL"`）。容器內為 `redis://redis:6379/0` |

---

### `[storage.graph]`

Neo4j 連線設定（圖投影，可重建）：

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `adapter` | `"neo4j"` | |
| `http_url` | `"http://127.0.0.1:7474"` | 給健康探針用。容器內覆寫為 `http://neo4j:7474` |
| `bolt_uri` | `"bolt://127.0.0.1:7687"` | 給資料讀寫用。容器內覆寫為 `bolt://neo4j:7687` |
| `username` | `"neo4j"` | Neo4j 帳號（Community 版初始使用者只能是 `neo4j`） |
| `password_secret_ref` | | 用 SecretRef（例如 `"env:NEO4J_PASSWORD"`） |
| `pool_max` | `5` | Bolt 連線池上限 |

---

### `[broker]`

Redpanda（Kafka 相容）連線設定：

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `brokers` | `"127.0.0.1:9092"` | 容器內必須覆寫為 `redpanda:29092`（不能用 9092，原因見 [服務與埠號](../operations/services.md)） |

---

### `[collector]`

收集器排程與併發上限：

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `bind` | `"127.0.0.1:18081"` | 健康／指標埠。容器內覆寫成 `0.0.0.0:18081` |
| `tick_secs` | `5` | 排程掃描間隔（秒） |
| `global_inflight` | `4` | 同時進行中的收集上限 |
| `per_domain_inflight` | `1` | 同一網域同時進行中的收集上限 |
| `backoff_base_secs` | `300` | 連續失敗後的指數退避起點（秒）。`0` = 關閉退避 |
| `backoff_max_secs` | `43200` | 退避上限（秒）。必須 ≥ `backoff_base_secs` |
| `max_retry_per_tick` | `8` | 每一輪最多重試幾個失敗中的連接器。必須 ≥ 1 |
| `shutdown_drain_secs` | `20` | 收到停止訊號後等待進行中收集結束的最長秒數。必須 ≥ 1 |

### `[collector.backpressure]`

下游積壓背壓閘門。查的是正規化服務在 `raw.collected` 上的積壓，**不是**搜尋索引服務的積壓。查詢失敗或逾時照常收集。

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `enabled` | `true` | `false` 時完全不查訊息佇列 |
| `throttle_lag` | `5000` | 達到此積壓時本輪併發降為 1。必須 < `pause_lag` |
| `pause_lag` | `50000` | 達到此積壓時本輪不派新工作 |
| `lag_check_interval_secs` | `30` | 真正去查積壓的間隔（秒）。必須 > 0 |
| `probe_timeout_ms` | `3000` | 單次查詢逾時（毫秒）。必須 > 0 |

!!! warning "門檻是推測值"
    `throttle_lag=5000`、`pause_lag=50000` 沒有做過容量測試。調整前請先看收集器 `/metrics` 的 `osint_collector_downstream_lag` 實際分佈。

---

### `[import]`

`POST /api/v1/import` 的上限：

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `max_upload_bytes` | `10485760`（10 MiB） | 單次上傳檔案大小上限 |
| `max_records` | `10000` | 單次匯入最多幾筆記錄 |
| `max_record_bytes` | `262144`（256 KiB） | 單筆記錄大小上限 |

---

### `[auto_approval]`

AI 輔助自動合併設定（預設完全關閉）：

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `enabled` | `false` | 開啟後才會觸發 AI 評分 |
| `auto_confirm_score` | `0.95` | 高於此分數自動確認合併 |
| `llm_review_score` | `0.70` | 高於此分數才送給 LLM 審查 |
| `max_auto_merges_per_resolve` | `3` | 一次 resolve 最多自動合併幾筆 |
| `eligible_methods` | 十種基本比對方法 | 可以觸發自動合併的比對方法清單。不在清單裡的候選即使分數很高也不會自動合併，只能人工核准。名單比對、外部判定、本機模型複核這三種多段方法預設不在清單內；加進去會讓這些結果能直接觸發合併，啟動時會記警告。拼錯方法名稱會讓自動合併整個停用並記錯誤 |

!!! warning "門檻數字尚未校準"
    預設值是以少量資料推論出的暫定值，沒有用真實 OSINT 語料驗證。生產環境啟用前建議先校準。

### `[auto_approval.llm]`

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `enabled` | `false` | 是否啟用 LLM 輔助評分 |
| `base_url` | `"http://ai-inference:8000/v1"` | OpenAI 相容 API 端點 |
| `model` | 部署時設定（例：`"your-model-alias"`） | 模型別名（由推論服務解析）；請改成你的推論服務實際提供的別名 |
| `timeout_secs` | `30` | 單次 LLM 呼叫逾時秒數 |
| `max_concurrent` | `24` | 最大同時進行中的 LLM 請求數（bounded semaphore） |

### `[resolver.reference_list]`

比對實體時要不要查[外部參考名單](../usage/reference-lists.md)，以及每次最多查多少。osint-api 與 osint-stix-worker
讀同一段，改了之後兩個服務都要重啟。這一段跟名單**匯入**的上限（`[reference_lists]`）是兩回事。

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `enabled` | `true` | 是否用名單產生待審候選。`false` 時完全不查名單；已經產生的候選不會被刪除 |
| `entity_types` | `["organization", "threat_actor", "person"]` | 只有這些類型的實體會查名單。名稱見[實體類型](entity-types.md)，大小寫要完全一致 |
| `max_keys_per_entity` | `8` | 每個實體最多用幾個名稱去查（本名 1 個加上別名） |
| `max_entries_per_key` | `10` | 每個名稱最多取幾筆名單條目。實際生效範圍是 1 到 100 |
| `max_entries_total` | `16` | 每個實體最多保留幾筆不同的名單條目 |
| `max_name_lookups` | `64` | 每次比對最多做幾次「用名單上的別名找另一個實體」的查詢 |
| `max_candidates` | `32` | 每次比對最多考慮幾個對象實體 |

五個 `max_*` 都是「比對一個實體一次」的上限，用來限制單次比對的查詢量。任何一個生效時，該次產生的候選會標示
`truncated: true`，表示可能還有沒列出的配對。

預設啟用，因為名單比對只在系統內部查詢、只產生待審候選，而且預設不在 `[auto_approval]` 的 `eligible_methods` 內，
不會自動合併。

!!! warning "類型名稱打錯會停用整個名單比對"
    `entity_types` 裡只要有一個系統不認得的名稱，名單比對會**整個停用**（不是只略過那一個），並在啟動時記錄錯誤；
    服務本身照常啟動，其他比對方法不受影響。這樣設計是為了避免打錯字的類型靜靜地永遠不被比對。
    清單留空則等同永遠不查，啟動時會記警告。

---

### `[retention.jobs]`

定期清除 `collect` 類型、已結束的 Job。其他 Job 類型（STIX 匯出、圖重建等）不會被這份規則刪掉。稽核紀錄與失敗事件也不自動清。

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `enabled` | `true` | 是否啟用背景清除。關掉排程請設 `false` |
| `interval_secs` | `3600` | 背景任務間隔（秒）。必須 ≥ 60。啟動後會先等一個間隔才跑第一次 |
| `batch` | `5000` | 單次 DELETE 最多幾列 |
| `batch_pause_ms` | `200` | 批次之間暫停（毫秒）。`0` = 不暫停 |
| `max_batches_per_run` | `200` | 每次執行最多跑幾批（200 × 5000 = 單次最多 100 萬列） |
| `collect_completed_days` | `7` | collect／completed 保留天數。`0` = 這條規則不刪 |
| `collect_failed_days` | `30` | collect／failed 保留天數（`/ops/dlq` 只列 failed，所以留比較久） |
| `collect_cancelled_days` | `7` | collect／cancelled 保留天數 |

時間以 Job 的結束時間（`completed_at`）為準，不是建立時間。手動清除見 `POST /api/v1/ops/jobs/purge`（admin）。

### `[event_outbox]`

V0.3 發現引擎事件的 transactional outbox 郵差。業務寫入與事件列同一個資料庫交易；
`osint-api` 背景任務再送到 Redpanda。broker 暫時掛掉時列留在表裡，不會丟。

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `enabled` | `true` | 是否啟動郵差。關掉只停發送，業務路徑**仍會寫列** |
| `poll_interval_ms` | `500` | 輪詢間隔（毫秒）。必須 ≥ 100 |
| `batch_size` | `50` | 每次最多處理幾列。必須 1..=500 |
| `backoff_base_ms` | `1000` | 第一次失敗後的退避基數（毫秒） |
| `backoff_max_ms` | `60000` | 退避上限（毫秒）。必須 ≥ `backoff_base_ms`。公式 `min(base * 2^(attempts-1), max)` |
| `lease_ms` | `30000` | claim 後的租約（毫秒）。必須 ≥ 1000 |
| `published_retention_hours` | `24` | 已送列保留幾小時後 purge。`0` = 不刪。必須 ≤ 168（7 天） |

連不上 Redpanda 時仍寫列、不啟動郵差。待送列數見 `GET /api/v1/ops/discovery` 的 `event_outbox_pending`。

### 投影服務的重試間隔（`[indexer]`、`[graph_worker]`、`[embedding_worker]`、`[chunk_embedder]`）

這四個服務遇到暫時性錯誤時，會原地重試同一則事件，間隔從 `backoff_initial_ms` 起每次加倍，最多 `backoff_max_ms`，不會放棄。

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `backoff_initial_ms` | `1000` | 第一次重試前等多久（毫秒）。不可為 `0` |
| `backoff_max_ms` | `30000` | 重試間隔上限（毫秒）。不可為 `0`，且必須 ≥ `backoff_initial_ms` |

設成 `0` 或上限小於起點時，服務啟動會失敗並說明是哪個鍵。

### `[discovery_worker]`

| 鍵 | 預設值 | 說明 |
|---|---|---|
| `bind` | `"127.0.0.1:18089"` | 監聽位址。容器內覆寫為 `0.0.0.0:18089` |
| `consumer_group` | `"osint-discovery-worker"` | Kafka consumer group 名稱 |

---

## 容器與本機的設定差異

容器化部署（`make compose-up-full`）與本機 `cargo run` 的設定**完全不同**，不能混用：

| 設定項 | 本機 `cargo run` | 容器內 |
|---|---|---|
| OpenSearch URL | `http://127.0.0.1:19200` | `http://opensearch:9200` |
| Redpanda brokers | `127.0.0.1:9092` | `redpanda:29092` |
| Neo4j bolt | `bolt://127.0.0.1:7687` | `bolt://neo4j:7687` |
| `OSINT_STRICT_PORT_ISOLATION` | 設 `1` | **絕對不設** |
| bind 位址 | `127.0.0.1:1808x` | `0.0.0.0:1808x` |

!!! danger "容器服務絕對不要套用宿主的 .env"
    `docker-compose.yml` 裡的應用服務不設 `env_file: ../.env`——宿主的 `.env` 包含本機專屬的連線位址（如 `19200`）與 `OSINT_STRICT_PORT_ISOLATION=1`，套進容器會導致連線失敗並產生誤導性的錯誤訊息。
