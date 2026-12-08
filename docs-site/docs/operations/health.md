# 健康檢查與監控

這一頁說明怎麼確認系統正常運作，以及出了問題時從哪裡看。

---

## 每個服務的三個端點

所有 10 個應用服務（埠 18080–18089）各自提供三個不需要認證的端點：

| 端點 | 用途 | 典型回應 |
|---|---|---|
| `GET /health` | **存活探針**：行程活著嗎 | `{"status":"ok"}` |
| `GET /ready` | **就緒探針**：這個行程能收流量嗎（依賴的後端就緒了嗎） | `{"ready":true,"checks":[...]}` |
| `GET /metrics` | **Prometheus 格式指標**：計數器、佇列深度、延遲等 | Prometheus text 格式 |

一次確認 14 個服務是否存活（18091 是 `osint-inference`，只綁 `127.0.0.1`）：

```bash
for p in 18080 18081 18082 18083 18084 18085 18086 18087 18088 18089 18090 18091 18092 18093; do
  printf ":%s  " $p; curl -s localhost:$p/health
  echo
done
```

每一行都應該是 `{"status":"ok"}`。

就緒探針的回應範例（以 osint-api 為例）：

```bash
curl -s http://127.0.0.1:18080/ready
```

```json
{"ready":true,"checks":[{"name":"postgres","healthy":true,"message":"SELECT 1 成功"}]}
```

!!! note "/metrics 不需要認證"
    這是刻意的設計：輸出的是聚合計數器（沒有實體內容或識別碼），且預設綁在 loopback，
    不對外暴露。若部署到多機器環境，需要靠網路層限制存取（reverse proxy 或來源 IP 限制），
    不要依賴「沒人知道路徑」。

---

## 整套系統健康狀態（維運 API）

公開的 `/health` 只告訴你這個行程活著，不告訴你後端出了什麼問題。
整套系統的狀態由 `osint-api` 的維運 API 提供，**需要 viewer 以上的 API 憑證**。

```bash
export TOKEN=$(python3 scripts/dev-token.py)
curl -s http://127.0.0.1:18080/api/v1/ops/health \
  -H "Authorization: Bearer $TOKEN"
```

回應範例：

```json
{
  "healthy": true,
  "checks": [
    {"name":"postgres","healthy":true,"message":"SELECT 1 成功"},
    {"name":"object_store","healthy":true,"message":"bucket 存在"},
    {"name":"neo4j_bolt","healthy":true,"message":"RETURN 1 成功"},
    {"name":"opensearch","healthy":true,"message":"cluster status=green"},
    {"name":"opensearch_ml","healthy":true,"message":"cluster status=green"},
    {"name":"redis","healthy":true,"message":"PING PONG"},
    {"name":"redpanda","healthy":true,"message":"metadata 可取得：1 個 broker、128 個 topic"},
    {"name":"neo4j","healthy":true,"message":"HTTP 200 OK"}
  ],
  "unhealthy": [],
  "not_configured": []
}
```

### 主機重開機後，搜尋暫時回 503

OpenSearch 冷開機約需 3 分鐘，比 `osint-api` 慢。這段期間：

- `opensearch`／`opensearch_ml` 兩項是 `healthy: false`，訊息為「尚未接上（osint-api 背景重試中…）」，整體回 503；
- 全文、語意、混合搜尋回 503，其他 API 照常。

`osint-api` 會在背景持續重試，OpenSearch 就緒後**自動接上，不需要重啟**。超過 10 分鐘仍是這個狀態，
請看 `osint-api` 的 log 有沒有「背景重試仍連不上」。

!!! note "`opensearch_ml` 只看叢集狀態"
    接上的那一刻會確認向量模型已部署；之後若模型被取消部署，這一項仍可能是綠的，只有語意搜尋本身回錯。

---

## 維運 API 總覽

以下端點都需要 viewer 以上的 API 憑證（`Authorization: Bearer <token>`）：

| 端點 | 說明 |
|---|---|
| `GET /api/v1/ops/health` | 各後端（PostgreSQL、OpenSearch、Neo4j、Redis、Redpanda、物件儲存）的連線狀態 |
| `GET /api/v1/ops/metrics` | 這個行程的資源用量（記憶體、CPU 等） |
| `GET /api/v1/ops/connectors` | 各 Connector 的採集狀態與最近一次執行結果 |
| `GET /api/v1/ops/queues` | 各消費者的 Kafka 消費進度（lag） |
| `GET /api/v1/ops/dlq` | 失敗 Job 列表（`?type=` 依種類過濾；目前不設獨立 DLQ topic，失敗 Job 可用 `POST /api/v1/jobs/{id}/retry` 重試） |
| `GET /api/v1/ops/failed-events` | 處理失敗的事件記錄 |
| `GET /api/v1/ops/graph` | 圖投影（Neo4j）的 lag、最近一次 rebuild 狀態，以及資料庫與關聯圖的數量對帳（`counts`：實體節點、關聯、共現關係各自「資料庫應有多少／圖上實際多少／差多少」）。對帳數字查不到時 `counts` 是 `null` 並附原因，端點本身仍回 200。判讀見[疑難排解](troubleshooting.md)「關聯圖查不到東西，或數量對不上」 |
| `GET /api/v1/ops/chunks` | 段落數與段落向量數的對帳（`missing_vectors`／`extra_vectors`／`in_sync`）。兩個數字不是同一瞬間取的，寫入進行中會跳動，穩定後才有意義；消費落後看 `/api/v1/ops/queues` 的 `chunk-embedder` 列 |
| `GET /api/v1/ops/cooccurrence` | 段落共現的對帳：已計算的文件數、段落與實體的對應數、實體配對數，以及三個「需要重算」的訊號——`unmapped_ready_documents`（抽取與段落都完成了卻還沒計算）、`merged_entity_refs`（指向已合併實體的舊對應）、`orphan_chunk_entities`（指向已不存在段落的對應）。後兩者與「消費進度已追上但第一項仍不為 0」時，執行 `osint-cooccurrence-worker --rebuild` |
| `GET /api/v1/ops/discovery` | Discovery 的 AI 並發上限、Candidate 各狀態數量、最近 AI Run 歷史、今天有用量的 collection |

重送失敗事件需要 operator 以上：

```
POST /api/v1/ops/failed-events/{id}/replay
```

清除已結束的 Job 需要 admin。空物件 `{}` 套用設定檔 `[retention.jobs]` 的規則
（只清 collect 類：completed／cancelled 預設 7 天、failed 30 天）。`dry_run: true` 只計數、不刪：

```
POST /api/v1/ops/jobs/purge
```

---

## 佇列健康（消費進度）

```bash
curl -s http://127.0.0.1:18080/api/v1/ops/queues \
  -H "Authorization: Bearer $TOKEN"
```

回應包含每個消費者的 `lag`（積壓未處理的訊息數）。
`lag` 持續上升代表消費者跟不上生產速度；持平在 0 代表正常。

這份 lag **只是給人看的**。收集器的自動背壓不讀這裡，而是自己查正規化服務在 `raw.collected` 上的積壓。

### 收集器背壓狀態

收集器自己的 `/metrics`（預設埠 18081）另輸出：

| 名稱 | 意義 |
|---|---|
| `osint_collector_downstream_lag` | 最近一次查到的正規化積壓 |
| `osint_collector_backpressure_state` | 0=正常、1=降速（本輪併發 1）、2=暫停派工 |
| `osint_collector_lag_probe_failures_total` | 查詢失敗或逾時次數（失敗時照常收集） |
| `osint_collector_backpressure_skipped_total` | 因暫停而本輪略過的連接器數 |

暫停派工時 `/health` 仍是存活、`/ready` **不會**變 503——暫停不是「不就緒」。設定在 `[collector.backpressure]`。主機壓力目前不會讓收集器降速。

---

## 重建投影

搜尋索引（OpenSearch）與關聯圖（Neo4j）都是從 PostgreSQL 推導出來的投影，可以完整重建。

!!! warning "重建指令需要 Rust 與本機 .env"
    以下指令使用 `make`，背後執行 `cargo run`，需要本機有 Rust toolchain 並設好 `.env`。
    純容器化環境目前不直接支援 rebuild 觸發；可以透過 API 的 `POST /api/v1/graph/rebuild`
    觸發圖的重建。

### 搜尋索引

```bash
make rebuild-index         # 增量重建（不刪舊資料）
make rebuild-index-drop    # 刪掉舊 index 後從零重建（mapping 有破壞性變更時使用）
```

### 關聯圖

```bash
make rebuild-graph         # 增量重建：補上缺的關聯與共現關係，並刪掉資料庫已沒有的共現關係
make rebuild-graph-drop    # 清空所有節點與邊後從零重建
```

增量重建**不會刪掉**資料庫已刪除的實體與一般關聯（只有共現關係會清掉多餘的）；要清這些用 `-drop`。
重建中途失敗或被停止時不會刪任何共現關係，重跑一次即可。

也可以用 API 觸發（operator 以上）：

```bash
curl -s -X POST http://127.0.0.1:18080/api/v1/graph/rebuild \
  -H "Authorization: Bearer $TOKEN"
```

### 語意向量

```bash
make rebuild-embeddings         # 增量重建
make rebuild-embeddings-drop    # 刪掉 osint-entities index 後從零重建
```

---

## 稽核紀錄

所有寫入操作（建立來源、匯入、合併實體…）都會寫進 PostgreSQL 的 `audit_log` 表，記錄動作、操作者與時間。目前沒有透過 API 查詢 audit log 的端點，需要直接查資料庫。
