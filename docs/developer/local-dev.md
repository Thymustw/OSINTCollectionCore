# Local development environment（V0.1 Phase 3 collector／normalizer／Static Web／REST）

## 啟動基礎建設

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.dev.yml up -d
```

服務與預設埠：

| 服務 | Image | 主機埠（canonical） | 本機 dev override |
|---|---|---|---|
| postgres | postgres:17-bookworm | 5432 | 5432 |
| opensearch | opensearchproject/opensearch:2.19.6 | 9200 | 19200 |
| redpanda | redpandadata/redpanda:v26.2.2 | 9092, 8081, 8082, 9644 | 同左 |
| redis | redis:7.4-bookworm | 6379 | 6379 |
| seaweedfs | chrislusf/seaweedfs:4.48 | 8333 | 8333（不 remap） |
| neo4j | neo4j:5.26.34-community | 7474, 7687 | 同左 |

`docker-compose.dev.yml` 的記憶體上限：postgres 1GB、**opensearch 8GB（heap 3g）**、
redpanda 512MB、redis 256MB、seaweedfs 512MB（延用自 MinIO，未重新量測）、**neo4j 2GB（heap 1g + pagecache 512m，2026-11-09 由 1GB 調高）**，
合計 12.25GB / 5.5 CPU。明細見內部架構文件 RESOURCE_BUDGET.md §5.1（未隨原始碼公開）。

⚠️ OpenSearch 在 V0.2 Phase 0a 從 1GB／heap 512m 升到 2GB／heap 1g，
Phase 0a-2 再升到 3GB／heap 1536m（中英雙 embedding 模型並存），
ADR-016 Phase 5 再升到 8GB／heap 3g（段落向量索引，owner 2026-11-05 核准）。
**這不是預留餘裕**：低於 2GB / heap 1g embedding 模型一定 deploy 不起來，
而且容器不會掛、healthcheck 全綠（`docs/developer/embedding.md` §4）。

OpenSearch 改掛 19200 是因為本機 9200 已被其他堆疊佔用。SeaweedFS 用 8333，本機無人佔用，不 remap。canonical 埠寫在 `docker-compose.yml` 與 `config/default.toml`。

## 本機 9200 可能被其他服務佔用

本機常見情境：9200 被另一套本機服務（例如安全/情資平台的 Elasticsearch）佔用。本機開發把 OpenSearch 改掛 19200 以避免衝突。SeaweedFS 的 8333 沒有這個問題（以前 MinIO 的 9000 有，已隨 ADR-015 換埠而消失）：

| 主機埠 | 本專案角色 |
|---|---|
| 9200 | **本機 dev 不用**（可能被其他本機服務佔用） |
| 9000 | **本專案不用**（宿主上可能是其他堆疊的 MinIO；本專案改用 8333） |
| **19200** | osint-core OpenSearch（`osint-core-opensearch-1`） |
| **8333** | osint-core SeaweedFS S3（`osint-core-seaweedfs-1`） |

用 `config/default.toml` 的 9200 去連 OpenSearch，可能會誤寫進宿主上的其他服務。物件儲存的 canonical 埠已是 8333，本機與容器內外同一個數字。

實務：

1. 從 `.env.example` 複製出 **真實** `.env`（已 gitignore）。
2. 設 `OPENSEARCH_URL=http://127.0.0.1:19200`、`S3_ENDPOINT=http://127.0.0.1:8333`。
3. 建議同時設 `OSINT__STORAGE__SEARCH__URL` 與 `OSINT__STORAGE__OBJECT__ENDPOINT`，覆蓋 default.toml。
4. 寫入前可用 `docker ps` 確認容器名。OpenSearch GET `/` 應出現 `version.distribution=opensearch`，**不可**出現 Elasticsearch tagline `You Know, for Search`。

storage conformance 在本機開了 `OSINT_STRICT_PORT_ISOLATION=1` 時會拒絕 OpenSearch 連到 9200。SeaweedFS 8333 目前無已知衝突，不擋任何 S3 埠。

## 全容器化：`make compose-up-full`

上面那套是「基礎建設在容器裡、十一個服務在本機 `cargo run`」。Phase 7a 之後也可以
把十一個服務一起放進容器：

```bash
make compose-up-full      # 含 --build --wait，全部 healthy 才返回
make compose-ps-full      # 看狀態
make compose-down-full    # 停掉
```

十四個應用服務在 compose 裡標了 `profiles: ["app"]`，**預設不啟動**。
`make compose-up`／`make compose-down`／CI 的 integration-test 行為完全不變
（它們不帶 `--profile app`，所以不會被迫先 build image）。

| 服務 | image | 主機埠 | health |
|---|---|---|---|
| osint-api | `osint-core/osint-api:0.1.0` | 18080 | `/health`、`/ready`、`/metrics` |
| osint-collector | `osint-core/osint-collector:0.1.0` | 18081 | 同上 |
| osint-normalizer | `osint-core/osint-normalizer:0.1.0` | 18082 | 同上 |
| osint-deduplicator | `osint-core/osint-deduplicator:0.1.0` | 18083 | 同上 |
| osint-entity-worker | `osint-core/osint-entity-worker:0.1.0` | 18084 | 同上 |
| osint-indexer | `osint-core/osint-indexer:0.1.0` | 18085 | 同上 |
| osint-graph-worker | `osint-core/osint-graph-worker:0.1.0` | 18086 | 同上 |
| osint-embedding-worker | `osint-core/osint-embedding-worker:0.1.0` | 18087 | 同上 |
| osint-stix-worker | `osint-core/osint-stix-worker:0.1.0` | 18088 | 同上 |
| osint-discovery-worker | `osint-core/osint-discovery-worker:0.1.0` | 18089 | 同上 |
| osint-chunk-worker | `osint-core/osint-chunk-worker:0.1.0` | 18090 | 同上 |
| osint-inference | `osint-core/osint-inference:0.1.0` | `127.0.0.1:18091` | 同上（Python 服務，見 `services/inference/README.md`） |
| osint-chunk-embedder | `osint-core/osint-chunk-embedder:0.1.0` | 18092 | 同上；`/ready` 含推論服務檢查 |
| osint-cooccurrence-worker | `osint-core/osint-cooccurrence-worker:0.1.0` | 18093 | 同上 |

⚠️ 容器版與 `cargo run` 版**不能同時跑**，兩者搶同一組 18080–18093。

### Docker log 輪替（2026-10-13 collector 75 GB 事故）

`docker/docker-compose.yml` 用 YAML anchor `x-osint-logging` 套到全部 20 個服務
（基礎設施 6 + 應用 14）：

```yaml
x-osint-logging: &osint-logging
  driver: json-file
  options:
    max-size: "50m"
    max-file: "3"
```

每個服務最多留 3 × 50 MB。docker 預設的 json-file **沒有上限**，任何一個服務
log 失控都會吃掉這台與 VM 共用的根磁碟（CLAUDE.md §15）。

2026-10-13 實測：`osint-core-osint-collector-1` 的 json-file log 長到 **75 GB**，
約 **13 GB／天**（166 KB/s）。根因三點疊在一起：

1. `tick_secs = 5`，每個 tick 掃全部 `enabled` connector。當時共用開發 DB 累積
   6,801 個測試殘留（都還 enabled）。
2. 對每個壞掉的 connector **每個 tick 都重寫一次 warn／error**。最近 20,000 行：
   15,060 筆 `跳過：schedule 無法解析`（schedule 為空，被當成解析失敗）、
   2,342 筆收集失敗、1,392 筆假 server 已關、780 筆未知 `connector_type`
   （`manual_upload`／`json_import`／`csv_import`／`manual` 這類匯入專用類型）。
3. 容器 log 沒有輪替。

程式側已改成：匯入專用類型與空 schedule 靜默略過；真正的錯誤只在狀態改變時
打 warn／error；每 tick 最多一行摘要（計數變化立刻印，穩定殘留每 5 分鐘一筆）。
見 `docs/developer/collector-normalizer.md`。

**測試建立的 connector 必須 `enabled=false` 或在測試結束時停用／刪掉。**
`run_connector` 不看 `enabled`，所以走手動觸發的 e2e 不需要把 connector 打開。
留下 `enabled=true` 且 `schedule` 非空的殘留，collector 一啟動就會把它們排進每個 tick。
`raw_evidence.connector_id` 沒有 `ON DELETE CASCADE`，有證據的 connector 刪不掉，
停用即可。

慣例（2026-10-29 起）：

1. **預設不啟用。** fixture 寫 `enabled: false`；不需要 cron 就不要填 `schedule`。
   需要 `enabled=true` 的只有：經由 `tick()`／`list_enabled_connectors` 觸發，或
   正在測 enabled 過濾／PATCH enabled 本身。
2. **真的要打開時用 `DisableConnectorsOnDrop`。** 把 id 交給
   `storage_postgres::DisableConnectorsOnDrop`（Drop 時 `UPDATE enabled=FALSE`）。
   函式結尾的 `put_connector` 停用在 panic 時不會跑；Drop 會。SQLite
   conformance 用一次性檔案，不需要 guard。
   這個型別與 `acquire_collect_state_test_lock` 都在 storage-postgres 的
   `test-support` feature 後面，正式 binary 不含。新 crate 的測試要用時，在
   `[dev-dependencies]` 加
   `storage-postgres = { path = "../storage-postgres", features = ["test-support"] }`
   （2026-11-17 起所有連 Postgres 的測試 crate 都開了，因為 `TestDatabase` 也在這個 feature 後面）。
3. **守門測試** `no_stale_enabled_scheduled_test_connectors`
   （`crates/storage-postgres/tests/no_stale_enabled_test_connectors.rs`）：
   開發 DB 裡不該有「enabled、有排程、名稱像測試、UUID v7 已超過 5 分鐘」的
   connector。失敗訊息會列出名稱，並說明用前綴 grep 哪支測試沒收尾。
   同檔的 `no_test_sources_in_dev_database`（2026-11-17）更嚴：開發 DB 不可有**任何**測試命名的
   source（不論 enabled），有就代表某支測試沒改用 `TestDatabase`。

### 本機跑 vs 容器內跑：設定完全不一樣

這是最容易踩的一格。同一個邏輯後端，兩邊的位址不同：

| 後端 | 本機 `cargo run`（讀 `.env`） | 容器內（compose `environment:`） |
|---|---|---|
| PostgreSQL | `127.0.0.1:5432` | `postgres:5432` |
| OpenSearch | `127.0.0.1:**19200**` | `opensearch:**9200**` |
| SeaweedFS | `127.0.0.1:**8333**` | `seaweedfs:**8333**` |
| Redis | `127.0.0.1:6379` | `redis:6379` |
| Redpanda | `127.0.0.1:**9092**` | `redpanda:**29092**` |
| Neo4j | `127.0.0.1:7474`／`7687` | `neo4j:7474`／`7687` |
| `OSINT_STRICT_PORT_ISOLATION` | `1` | **不設** |
| bind | `127.0.0.1:1808x` | `0.0.0.0:1808x` |

三個一定要理解的原因：

1. **19200 是宿主端的規避手段**。本機常見情境是 9200 被其他本機服務占用（例如另一套安全/情資平台的 Elasticsearch），所以本機開發把 OpenSearch 改用 19200。SeaweedFS 8333 宿主與容器同一個埠，不用雙軌。compose network 內沒有 OpenSearch 的衝突，`opensearch:9200` 就是本專案自己的服務。
2. **`OSINT_STRICT_PORT_ISOLATION` 在容器裡絕對不能設**。它會讓 `verify_not_opencti_search`（函式名稱裡的 `opencti` 反映了原始撰寫時的本機衝突對象，函式名稱本身沒有改）擋下任何指向 9200 的 URL，而且錯誤訊息會叫你「改成 http://127.0.0.1:19200」——那在容器內是完全錯誤的建議。同理，**不要對應用服務用 `env_file: ../.env`**。
3. **Redpanda 在容器內是 29092，不是 9092**。見下一節。

### Redpanda 為什麼容器內要用 29092

`redpanda` 服務開了兩個 Kafka listener：

```text
external → 0.0.0.0:9092，宣告 127.0.0.1:9092   → 宿主（cargo run、CI）
internal → 0.0.0.0:29092，宣告 redpanda:29092  → compose network 內的容器
```

2026-09-12 實測：原本只有單一 listener 時，broker 宣告的位址是
`127.0.0.1:9092`。容器內的服務拿到這份 metadata 後會去連**自己**的 127.0.0.1，
結果是 `AllBrokersDown` → `MessageTimedOut`。

**這個故障不會讓健康檢查變紅**，這是它真正危險的地方：bootstrap 位址
`redpanda:9092` 連得上，metadata 也查得到，`/api/v1/ops/health` 會回
「redpanda：metadata 可取得，1 個 broker、57 個 topic」一切正常。
只有實際 produce/consume 會逾時。對使用者的表現是
「`POST /import` 回 201，但文件永遠不會出現在搜尋結果裡」。

external 維持 9092 是刻意的：`.env`、`config/default.toml`、CI 的
`REDPANDA_BROKERS` 全指著 9092，換掉會波及整個測試套件。

### Neo4j（V0.2 圖投影）

```bash
make compose-up          # neo4j 沒有 profile，跟其他五個一起起
curl -s http://127.0.0.1:7474/     # 200 + discovery JSON
```

| 項目 | 值 |
|---|---|
| Image | `neo4j:5.26.34-community`（釘版；2026-11-30 由 5.26.32 升級修 CRITICAL CVE-2026-99083；2026-10-29 由 5.26.30 升級，修 trivy CRITICAL CVE-2026-90037，見 ADR-010） |
| HTTP | 7474（探活 + Browser `http://127.0.0.1:7474/browser/`） |
| Bolt | 7687 |
| Volume | `osint-core_neo4j-data`（`make disk` 會列出來） |
| 空資料庫的磁碟成本 | **516 MB**，見下方 |
| Plugins | **無**。`NEO4J_PLUGINS: "[]"`，V0.2 用不到 APOC/GDS |
| 授權 | GPLv3（Community）。決策（ADR-010）：Neo4j Community 作為獨立容器以網路協議連接，Rust 程式碼不連結也不修改 Neo4j，GPLv3 的 copyleft 不延伸到本專案的 Rust crate |

`.env` 需要：

```bash
NEO4J_URI=bolt://127.0.0.1:7687
NEO4J_USER=neo4j
NEO4J_PASSWORD=<至少 8 個字元>
OSINT__STORAGE__GRAPH__HTTP_URL=http://127.0.0.1:7474
```

⚠️ **`NEO4J_USER` 只能是 `neo4j`。** Community 版的 `NEO4J_AUTH` 只能初始化
內建的 `neo4j` 使用者；寫成別的名字**容器照樣啟動、照樣 healthy**，
只是那個帳號從來沒被建立，你會在登入時拿到「密碼錯誤」而不是任何
關於使用者名稱的提示。要別的帳號得先用 `neo4j` 登入再以 Cypher 建立。

⚠️ 密碼**至少 8 個字元**，太短容器會啟動失敗。

#### ⚠️ 一個**完全空的** Neo4j 就吃掉 516 MB 磁碟

2026-09-12 實測，`osint-core_neo4j-data` 在沒有任何資料時的拆解：

| 路徑 | 大小 |
|---|---|
| `transactions/neo4j/neostore.transaction.db.0` | 256 MB |
| `transactions/system/neostore.transaction.db.0` | 256 MB |
| `databases/` | 2.1 MB |
| 合計 | **516 MB** |

Neo4j 預設會**預先配置**交易記錄檔（rotation size 256 MB × 兩個資料庫：
`neo4j` 與內建的 `system`）。所以「volume 有 516 MB」**不代表裡面有資料**，
也不是洩漏——是預配置。第一次看 `make disk` 會覺得數字不合理，這就是原因。

CLAUDE.md §15 的磁碟紀律：這 516 MB 是常駐的，要算進共用工作站的預算。

驗證資料庫真的可用（不只是 HTTP 埠活著）：

```bash
docker exec osint-core-neo4j-1 cypher-shell -u neo4j -p "$NEO4J_PASSWORD" "RETURN 1 AS ok;"
```

#### `/ops/health` 同時有 HTTP 探活與 Bolt Cypher

`GET /api/v1/ops/health` 的 `neo4j` 那一項只打 HTTP `GET /`（7474），
**沒有建立 Bolt 連線**。7474 的 discovery 端點不需要認證。

回應長這樣（實測）：

```json
{"name":"neo4j","healthy":true,"message":"HTTP 200 OK，Neo4j 5.26.34 community"}
```

⚠️ **這只證明 HTTP 埠活著，不證明 Bolt 可連或資料庫可寫。**
Neo4j 在還原中、或某個 database 處於 `offline`／`failed` 時，7474 仍會回 200。

同一份 `checks` 裡另有 `neo4j_bolt`：用 `storage-neo4j` 的 `Neo4jStore`
跑一次 `RETURN 1`。需要 `[storage.graph]` 的帳密。兩個檢查各自獨立。

圖投影 lag／rebuild 看 `GET /api/v1/ops/graph`，不看這兩筆探活。

`OSINT__STORAGE__GRAPH__HTTP_URL` 留空字串 = 刻意未設定，
`/ops/health` 會把 `neo4j` 列進 `not_configured` 而不是 `unhealthy`
（沿用 V0.1 的慣例：「沒設定」與「壞了」下一步不同）。
Bolt 連不上時 `neo4j_bolt` 也會列進 `not_configured`。

### Embedding 模型（V0.2 semantic search 的前提）

```bash
bash scripts/opensearch-ml-setup.sh     # 冪等；已部署時 0.2 秒結束
```

在 OpenSearch ml-commons 上註冊並部署 `all-MiniLM-L6-v2`（ONNX，384 維）。

⚠️ 首次執行會讓 **OpenSearch 容器**往外抓約 600 MB（模型 92 MB +
DJL 的 PyTorch native libs 507 MB），OpenSearch volume 會從 2 MB 長到約 730 MB。
這是常駐的，不是磁碟洩漏。

⚠️ 只跑這一個英文模型時，OpenSearch 容器最少要 2 GB / heap 1 GB。
dev override 實際設的是 **8 GB / heap 3g**，因為還要與多語 e5 模型並存，
且 ADR-016 Phase 5 的段落向量索引需要額外的 page cache 空間
（理由見 `docker/docker-compose.dev.yml` 的 opensearch 註解）。
不足時 deploy 失敗在「Memory Circuit Breaker is open」，
**容器不會掛、healthcheck 全綠**，只有模型永遠起不來。

實測數據（記憶體、延遲、磁碟拆解、中文語意品質的已知不足）全部在
`docs/developer/embedding.md`。

### 最小驗證流程（實測通過）

```bash
make compose-up-full

# 十個 health 埠
for p in 18080 18081 18082 18083 18084 18085 18086 18087 18088 18089; do curl -s localhost:$p/health; echo; done

# 後端連通性（需要 JWT；role 至少 viewer）
curl -s -H "Authorization: Bearer $JWT" localhost:18080/api/v1/ops/health

# import → normalizer → deduplicator → entity-worker → indexer → search
curl -s -X POST localhost:18080/api/v1/sources -H "Authorization: Bearer $JWT" \
  -H 'Content-Type: application/json' \
  -d '{"name":"smoke","source_type":"json_import","enabled":true,"collection_policy":{}}'
curl -s -X POST localhost:18080/api/v1/import -H "Authorization: Bearer $JWT" \
  -F 'request={"source_id":"<id>","kind":"json"};type=application/json' \
  -F 'file=@smoke.json'
curl -s -X POST localhost:18080/api/v1/search -H "Authorization: Bearer $JWT" \
  -H 'Content-Type: application/json' -d '{"query":"smoke test"}'
```

⚠️ `POST /api/v1/search` 的欄位是 **`query`**，不是 `q`。給 `q` 會拿到
422「unknown field」（2026-09-30 實測；舊版文件寫 400 是錯的）。用 `{"total": 0}` 當成功判準時要先確認 HTTP 狀態碼，
否則會把一個打錯的欄位名誤判成「管線沒有把文件送進 index」。

## Migration

```bash
make migrate-postgres
make migrate-sqlite
```

SQLite URL 必須帶 `mode=rwc`（已寫在 Makefile），否則空路徑會回 `unable to open database file`。`sqlx` 裝在 `~/.cargo/bin`；Makefile 會把該目錄加進 `PATH`。

PostgreSQL DSN 預設：

```text
postgres://osint:osint_dev@127.0.0.1:5432/osint_core
```

SQLite 不是 Core canonical store（詳見內部架構文件 STORAGE_ARCHITECTURE.md，未隨原始碼公開）。

## Storage conformance

需要已啟動的 compose 服務與正確的 `.env`：

```bash
scripts/fetch-e5-tokenizer.sh     # 或 make fetch-tokenizer；crates/chunker、chunk-worker 測試與 make run-chunk-worker 需要（17 MB，驗 sha256，不進 repo）
# chunk-embedder 的 e2e 打真的 osint-inference（127.0.0.1:18091 或 INFERENCE_URL），要先起它：
#   docker compose -f docker/docker-compose.yml -f docker/docker-compose.dev.yml --profile app up -d osint-inference
cargo test --workspace --all-targets -- --nocapture
```

Postgres 測試**不寫開發 DB**（2026-11-17 起，KNOWN_GAPS §26）：每個測試用
`storage_postgres::TestDatabase::create()` 拿一個一次性 database（`osint_test_<uuidv7>`，從
`osint_test_tpl_<migration 雜湊>` 模板複製），drop 時刪掉。OpenSearch 用一次性 index 名；S3 用 `conformance/<uuid>/` prefix。

```rust
let db = TestDatabase::create().await;   // 綁進 Stack 或 `let _db`，活到測試結束
let pg = db.store().clone();             // 需要 DSN 的 guard 用 db.dsn()
```

- ⚠️ 解構 Stack 時別用 `..` 丟掉 `_db`：`let Stack { pg, .. } = …` 會讓 DB 立刻被刪，
  後續查詢確定性失敗 `database "osint_test_…" does not exist`（2026-11-17 connector e2e 實際踩過）。
- `DATABASE_URL` 只用來取得伺服器位址與帳號，主機必須是本機；`OSINT_TEST_KEEP_DB=1` 保留 DB 方便除錯。
- 行程被砍時 Drop 不會跑；下一次 `create()` 清掃逾時 30 分鐘且無連線的 `osint_test_*`。
- **跑完測試要自己數一次有沒有殘留——測試全過不代表有刪乾淨。** 2026-12-09 實測：伺服器連線數滿（`max_connections = 50`）時
  刪 DB 的管理連線被拒，`make test` 全過但留下 2 個 DB；`cargo test` 預設不顯示通過的測試的 stderr，要看
  `docker logs osint-core-postgres-1 | grep 'too many clients'`。管理連線現在會重試（KNOWN_GAPS §39）。手動檢查：
  `docker exec osint-core-postgres-1 psql -U osint -d postgres -c "SELECT datname FROM pg_database WHERE datname LIKE 'osint_test_%'"`
  （模板 `osint_test_tpl_*` 留著是正常的，migration 改了會自動建新的；舊模板可手動 `DROP DATABASE`）。
- ⚠️ **整套跑請用 `cargo nextest run --workspace`，它會讀 `.config/nextest.toml`**：所有整合測試
  （`kind(test)`）併成 `postgres-e2e` 組，最多 8 支同時跑。不限制時 nextest 依 CPU 數全開，幾十支 e2e
  同時建 DB、開連線池，會把 Postgres `max_connections=50` 用完（`sorry, too many clients already`），
  每次紅的是**不同**的測試（2026-12-07 實測連兩次各紅 7、9 支）。限制後連跑兩次 `1303 passed`，
  各約 87～90 秒。細節見 KNOWN_GAPS §27。
- 新 crate 要用：`[dev-dependencies]` 加 `storage-postgres = { path = "../storage-postgres", features = ["test-support"] }`。
- 唯二刻意連開發 DB 的測試：`no_stale_enabled_test_connectors.rs`（守門）與 `acceptance/tests/failure_recovery.rs`（`#[ignore]`）。
- **測試不可對開發 DB 呼叫 `migrate()`**（2026-12-08 起）。開發 DB 只由 osint-api 啟動時 migrate。
  歷史：守門測試原本對開發 DB 呼叫 `migrate()`，新 migration 一加進來、測試一跑就被套上去，跑在容器 image 前面：
  - 2026-11-18：0021 在 07:41 UTC 已套用，比 image 重建早好幾小時；那段時間舊 binary 重啟會因 sqlx `VersionMissing`
    起不來（`ignore_missing` 預設關）。當時只寫了「測完盡快 image-build」這個 workaround，根因沒修。
  - 2026-12-08：0023 在 M-b 實作期間、commit 前就被套用（`_sqlx_migrations.installed_on` 12:26 UTC，osint-api 自 11:01 未重啟）。
    若 migration 之後再改，checksum 對不上就要手動 DROP＋刪 `_sqlx_migrations` 列（2026-12-07 的 0022 就這樣清過一次）。
  - 修法：拿掉 `no_stale_enabled_test_connectors.rs` 的 `migrate()`（它只讀寫 connectors）。新寫連開發 DB 的測試不要加回來；
    要 schema 用一次性 DB（`storage_postgres::test_db`）。
- Redpanda 用 `core_events::TestTopics` 隔離（2026-11-17 起）：每個測試一個 `osinttest-<uuidv7>` topic namespace，
  執行中的服務訂不到測試事件；drop 時刪掉該 namespace 的 topic 與 group。

  ```rust
  let topics = TestTopics::create(&brokers);            // 綁進 Stack（`_topics`），活到測試結束
  let producer = topics.producer("normalizer-e2e")?;     // 送 `<ns>.raw.collected`
  let consumer = topics.consumer("raw", &[EventTopic::RawCollected.as_str()])?;  // 傳邏輯名稱
  ```

  producer 與 consumer **必須來自同一個 `TestTopics`**，否則 consumer 永遠收不到（表現是 consume 逾時）。
  `OSINT_TEST_KEEP_TOPICS=1` 保留 topic 方便用 `rpk` 除錯。手動檢查殘留：
  `docker exec osint-core-redpanda-1 rpk topic list | grep osinttest`（group 同理用 `rpk group list`）。

### ⚠️ 跑測試前先停掉應用服務容器

`make compose-up-full` 起來的 10 個應用服務（`--profile app`）跟 e2e 測試**訂閱同一批 Kafka topic、
用同一個 consumer group**。容器開著時，容器會搶先消費測試發出的事件並處理掉，測試自己
再處理時拿到 `AlreadyDone`，斷言「預期 Created」失敗。

2026-10-06 實測：容器開著跑 `cargo test --workspace` 有 **12 個失敗**（acceptance_f、
import_e2e、search_api_e2e、deduplicator／entity-worker／normalizer 的 e2e），症狀幾乎都是
「預期 Created，得到 AlreadyDone」。**只停掉 10 個應用容器、基礎設施保留**後重跑同一批，
**50 passed / 0 failed**。這不是程式壞了，是測試環境被佔用。

```bash
# 只停應用服務，基礎設施（postgres、opensearch…）照常
# osint-inference 不要停（chunk-embedder 的 e2e 打真的推論服務）
docker compose -f docker/docker-compose.yml -f docker/docker-compose.dev.yml --profile app stop \
  osint-api osint-collector osint-normalizer osint-deduplicator osint-entity-worker \
  osint-indexer osint-graph-worker osint-embedding-worker osint-stix-worker osint-discovery-worker \
  osint-chunk-worker osint-chunk-embedder osint-cooccurrence-worker

cargo test --workspace

# 測完再起回來。只起原本就在跑的容器、不重建 image 用 start；要重建才用 make compose-up-full
docker compose -f docker/docker-compose.yml -f docker/docker-compose.dev.yml --profile app start \
  osint-api osint-normalizer osint-deduplicator osint-entity-worker osint-indexer \
  osint-graph-worker osint-embedding-worker osint-stix-worker osint-discovery-worker \
  osint-chunk-worker osint-chunk-embedder osint-cooccurrence-worker
```

最初的清單是 2026-10-06 的十個服務；2026-12-07 補上 `osint-chunk-worker`／`osint-chunk-embedder`／
`osint-cooccurrence-worker`。這三個的 e2e 用一次性 topic namespace（`TestTopics`）與一次性 DB，
容器開著是否會干擾其他測試未重新驗證，保守起見一起停。**`osint-inference` 不要停**：
chunk-embedder 的 e2e 打的是真的推論服務。
`osint-cooccurrence-worker` 還沒建過 image 時 `stop`／`start` 會略過它，不影響。

`core-events::redpanda_roundtrip` 在本機會因 `MessageTimedOut` 失敗，與容器開關無關，是既有的
環境問題（見 `docs/KNOWN_GAPS.md` §14）。

Adapter 細節見 `docs/developer/storage-adapters.md`。Connector SDK／RSS 見 `docs/developer/connector-sdk.md`。`source_network_rules` 在 `migrations/*/0002_source_network_rules.sql`。

## API skeleton

```bash
export JWT_SECRET=change-me-to-a-random-32-byte-minimum-secret
cargo run -p core-api --bin osint-api
curl -s http://127.0.0.1:18080/health
curl -s http://127.0.0.1:18080/ready
curl -s http://127.0.0.1:18080/metrics
```

JWT secret 至少 32 bytes，來自 `env:JWT_SECRET`。`.env` 裡 `OSINT_CONFIG_FILE=` 空字串會被忽略，不會當成必填檔。細節：`docs/developer/api-skeleton.md`。

Redpanda round-trip：`cargo test -p core-events --test redpanda_roundtrip`。

## Collector／Normalizer

```bash
make run-collector
make run-normalizer
curl -s http://127.0.0.1:18081/health
curl -s http://127.0.0.1:18082/health
```

設定在 `config/default.toml` 的 `[collector]`／`[normalizer]`。health 埠 18081／18082，刻意避開可能被其他本機服務占用的 8080。垂直切片測試：

```bash
cargo test -p normalizer --test e2e -- --nocapture --test-threads=1
```

push 路徑（`POST /api/v1/import`：Manual／JSON／CSV）的上限設定在 `config/default.toml`
的 `[import]`，端到端測試：

```bash
cargo test -p core-api --test import_e2e
```

細節：`docs/developer/collector-normalizer.md`、`docs/developer/import-api.md`。

## Deduplicator／Entity Worker

```bash
make run-deduplicator     # 訂閱 object.normalized → dedup.completed
make run-entity-worker    # 訂閱 dedup.completed  → entity.extracted
curl -s http://127.0.0.1:18083/health
curl -s http://127.0.0.1:18084/health
```

設定在 `config/default.toml` 的 `[deduplicator]`／`[entity_worker]`，health 埠 18083／18084。
兩者的上限（`candidate_limit`／`simhash_scan_limit`／`max_extractions`／`max_scan_bytes`）
都是硬上限，沒有「不限」這個選項。

端到端測試（對本機 Docker 真跑，共用同一顆 Postgres，所以用單執行緒）：

```bash
cargo test -p deduplicator  --test e2e -- --test-threads=1
cargo test -p entity-worker --test e2e -- --test-threads=1
```

## Indexer／Search API

```bash
make run-indexer          # 訂閱 entity.extracted → OpenSearch osint-documents
curl -s http://127.0.0.1:18085/health
make rebuild-index        # 從 PostgreSQL 補齊投影（PostgreSQL 是 truth）
make rebuild-index-drop   # 先刪 index 再從零重建（mapping 有破壞性變更時）
make run-cli ARGS="search 'ransomware' --json"
```

設定在 `config/default.toml` 的 `[indexer]`，health 埠 18085。
`batch_size`／`batch_timeout_ms`／`max_field_bytes`／`lag_threshold` 都是硬上限。
**`batch_timeout_ms` 不可設 0**——低流量時最後幾筆會永遠不進 index。

`core-api` 與 `osint-indexer` 都讀 `[indexer].index`。兩邊不一致的話搜尋會查到空的
index，而且不會報錯。

端到端測試（對本機 Docker 真跑；每個測試用自己的一次性 index，跑完會刪掉）：

```bash
cargo test -p indexer  --test e2e            -- --test-threads=1
cargo test -p core-api --test search_api_e2e -- --test-threads=1
cargo test -p storage-opensearch --test conformance
cargo test -p storage-opensearch --test embedding_conformance
```

⚠️ **測試失敗（panic）時 index 不會被刪**——清理寫在測試結尾，panic 會跳過它。
一次一個、每個約 15 KB，累積起來就是磁碟洩漏（CLAUDE.md §15）。
測試失敗後順手清一下：

```bash
curl -s 'http://127.0.0.1:19200/_cat/indices?h=index' \
  | grep -E '^(osint-core-conformance-|osint-documents-e2e-|osint-documents-api-e2e-|osint-documents-failrec-|osint-entities-e2e-)' \
  | xargs -r -I{} curl -s -XDELETE 'http://127.0.0.1:19200/{}' > /dev/null
```

（前綴刻意與正式的 `osint-documents` 區隔，上面的 grep 不會命中它。）

### ⚠️ 磁碟滿時 OpenSearch 會擋掉建立 index

主機磁碟使用率超過 OpenSearch 的 **high watermark（預設 90%）** 時，叢集會自動設
`cluster.blocks.create_index=true`，於是建立 index 一律回
**403 `index_create_block_exception`**（訊息：`cluster create-index blocked (api)`）。

**這不是程式的問題**，但錯誤訊息完全不提磁碟，很容易被當成 mapping 或權限問題。
先確認：

```bash
curl -s 'http://127.0.0.1:19200/_cluster/settings?flat_settings=true&include_defaults=true' \
  | grep -o '"cluster.blocks.create_index":[^,]*'
curl -s 'http://127.0.0.1:19200/_cat/allocation?v'     # 看 disk.percent
```

**正解是清出磁碟空間**：`auto_release=true`，降到門檻以下後會自動解除
（約一個 `cluster.info.update.interval`，預設 30 秒）。

真的要先跑測試的話，可以暫時放寬 watermark（**transient，容器重啟即失效**；
這只影響我們自己的 `osint-core-opensearch-1`，與宿主上其他 Elasticsearch 服務無關）：

```bash
# 放寬
curl -s -XPUT 'http://127.0.0.1:19200/_cluster/settings' -H 'Content-Type: application/json' \
  -d '{"transient":{"cluster.routing.allocation.disk.watermark.low":"92%",
       "cluster.routing.allocation.disk.watermark.high":"95%",
       "cluster.routing.allocation.disk.watermark.flood_stage":"97%"}}'

# 還原成預設
curl -s -XPUT 'http://127.0.0.1:19200/_cluster/settings' -H 'Content-Type: application/json' \
  -d '{"transient":{"cluster.routing.allocation.disk.watermark.low":null,
       "cluster.routing.allocation.disk.watermark.high":null,
       "cluster.routing.allocation.disk.watermark.flood_stage":null}}'
```

放寬只是把「寫不進去」往後推，磁碟真的滿了還是會在 flood_stage 變成唯讀。

細節：`docs/developer/indexer.md`、`docs/developer/search-api.md`、`docs/user/search.md`。

## Graph worker

```bash
cargo run -p graph-worker --bin osint-graph-worker
cargo run -p graph-worker --bin osint-graph-worker -- --rebuild
cargo run -p graph-worker --bin osint-graph-worker -- --rebuild --drop
curl -s http://127.0.0.1:18086/health
```

設定在 `config/default.toml` 的 `[graph_worker]`，health 埠 18086。
**只有 Entity→Entity 的邊才進 Neo4j**；Document→Entity（例如 `mentions`）會被跳過。
尚未進 compose；Operations Center 整合（Step 6）之前用本機 `cargo run`。

```bash
cargo test -p graph-worker --all-targets
cargo test -p storage-neo4j --all-targets
```

細節：`docs/developer/graph-worker.md`。

## Embedding worker

```bash
make run-embedding-worker        # 訂閱 entity.extracted → 向量 overlay／osint-entities
make rebuild-embeddings          # 從 PostgreSQL 補齊向量後結束
make rebuild-embeddings-drop     # 先刪 osint-entities 再從零重建（永不刪 osint-documents）
curl -s http://127.0.0.1:18087/health
```

設定在 `config/default.toml` 的 `[embedding_worker]`，health 埠 18087。
推論在 OpenSearch ml-commons，本行程不載模型；需要先跑
`scripts/opensearch-ml-setup.sh` 與 `scripts/opensearch-ml-setup-e5.sh`。
`--drop` 只刪 `osint-entities`。Document 向量疊加進 indexer 的 `osint-documents`。

```bash
cargo test -p embedding-worker --all-targets
cargo test -p embedding-worker --test e2e -- --test-threads=1
```

schema／k-NN 路徑沒有 `#[ignore]`。打 `_predict` 的那條才 ignore。
細節：`docs/developer/embedding-worker.md`、`docs/developer/embedding.md`。

細節：`docs/developer/deduplicator.md`、`docs/developer/entity-worker.md`。

## STIX Worker

```bash
make run-stix-worker      # 訂閱 job.dispatched，執行 stix_import／stix_export
curl -s http://127.0.0.1:18088/health
```

設定在 `config/default.toml` 的 `[stix_worker]`，health 埠 18088。

```bash
cargo test -p stix-adapter
cargo test -p stix-worker --all-targets   # 含 tests/e2e.rs，需要本機 Postgres/SeaweedFS
cargo test -p acceptance --test acceptance_g   # HTTP 匯入→Core→匯出 全程驗收
```

細節：`docs/developer/stix-adapter.md`、`docs/user/stix.md`。

## Chunk worker／Chunk embedder（ADR-016 階段 5）

```bash
make run-chunk-worker       # 訂閱 dedup.completed → document_chunks、發 document.chunked（health 18090）
make run-chunk-embedder     # 訂閱 document.chunked → osint-chunks 段落向量（health 18092）
make rebuild-chunks         # 從 PostgreSQL 重切全部段落（不發事件）
make rebuild-chunk-vectors  # 從段落表重建全部段落向量（不發事件）
```

chunk-embedder 需要向量推論服務 `osint-inference`（只有容器版，宿主埠 `127.0.0.1:18091`）：

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.dev.yml --profile app up -d osint-inference
curl -s http://127.0.0.1:18091/ready
curl -s http://127.0.0.1:18092/ready   # postgres、opensearch、inference 三項
```

推論服務沒起來時 embedder 不會結束，而是退避重試（`osint_chunk_embed_retries_total` 上升）。
設定在 `config/default.toml` 的 `[chunk_worker]`／`[chunk_embedder]`。

**投影 worker 的原地重試退避**（KNOWN_GAPS §32，2026-12-08）：`[indexer]`、`[graph_worker]`、`[embedding_worker]`、
`[chunk_embedder]` 都有 `backoff_initial_ms`（預設 1000）／`backoff_max_ms`（預設 30000）。暫時性錯誤（後端連不上、逾時）
以這組間隔原地重試同一則、不放棄。本機開發要讓它快一點可以覆寫，例如
`OSINT__GRAPH_WORKER__BACKOFF_INITIAL_MS=200`；設 0 或上限小於初始值，服務啟動即失敗（`ConfigError::InvalidRetryBackoff`）。
卡住時怎麼看見 `docs/operations/OPERATIONS.md`「worker 卡在重試」。
細節：`docs/developer/chunk-worker.md`、`docs/developer/chunk-embedder.md`、`services/inference/README.md`。

## Cooccurrence worker（ADR-016 D9 M3）

```bash
make run-cooccurrence-worker  # 訂閱 entity.extracted＋document.chunked → chunk_entities／entity_cooccurrences（health 18093）
make rebuild-cooccurrence     # 重算全部有段落文件的對應（第一次部署、merge 後、規則或 K 改了之後）
cargo test -p cooccurrence-worker   # e2e 需要本機 Postgres、Redpanda（一次性 DB＋一次性 topic）
```

只需要 Postgres 與 Redpanda。設定在 `config/default.toml` 的 `[cooccurrence_worker]`。
對帳：`GET /api/v1/ops/cooccurrence`。細節：`docs/developer/cooccurrence.md` 的 M3 一節。

## Failure／recovery 測試（會真的停掉 Docker 服務）

`TEST_STRATEGY.md` §6 的四項：broker redelivery、DB 暫時失效、search unavailable、
object storage unavailable。檔案是 `crates/acceptance/tests/failure_recovery.rs`。

```bash
cargo test -p acceptance --test failure_recovery -- --ignored --test-threads=1
```

⚠️ **跑的當下不要同時跑其他測試。** 這四個測試會 `docker compose stop`
postgres／opensearch／seaweedfs，跑 workspace 測試的話會被連帶弄壞，
而失敗訊息完全指不到真正的原因。

* 全部標 `#[ignore]`，所以 `cargo test --workspace` **不會**跑到它們，要加 `--ignored`。
* 每個測試都用 `ServiceGuard`（`Drop` 會 `docker compose start` 並輪詢到 healthy），
  **panic 也會把服務起回來**——實測過：故意在停掉 postgres 之後 panic，
  測試失敗後 `docker compose ps` 顯示 postgres `Up 5 seconds (healthy)`。
* 用的是 `stop`／`start`，不是 `down`：`down` 會清掉其他測試累積的資料。
* 實測數據：PG 停掉時 `GET /api/v1/sources` 在 **5.00 秒**回 **503**
  （5 秒＝`PostgresCanonicalStore::connect` 的 `acquire_timeout`；
  資源類 handler 把非客戶端錯誤一律收斂成 503）。整組四個測試約 58 秒。

萬一測試被強制中斷（Ctrl-C）導致服務沒起回來：

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.dev.yml \
  start postgres opensearch seaweedfs
```

## 呼叫 API 的 dev token

```bash
export TOKEN=$(python3 scripts/dev-token.py --role viewer)   # admin（預設）／operator／viewer，--ttl 秒數
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:18080/api/v1/ops/graph
```

osint-api 容器對外是 **18080**（8080 是主機上的 OpenCTI）。token 不要印出或貼進對話。
