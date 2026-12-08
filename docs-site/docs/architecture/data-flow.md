# 資料流

這一頁說明一筆資料從收集到可搜尋、上圖的完整路徑，以及各服務之間怎麼透過事件主題通訊。

---

## 主要流程：從原始資料到可搜尋的情報

```mermaid
sequenceDiagram
    participant SRC as 外部來源
    participant COL as osint-collector
    participant SWF as SeaweedFS
    participant PG as PostgreSQL
    participant RP as Redpanda
    participant NOR as osint-normalizer
    participant DED as osint-deduplicator
    participant ENT as osint-entity-worker
    participant IDX as osint-indexer
    participant GRA as osint-graph-worker
    participant EMB as osint-embedding-worker
    participant OS as OpenSearch
    participant N4J as Neo4j

    SRC->>COL: 抓取（RSS / HTTP / 手動上傳）
    COL->>SWF: 存原始內容（bytes）
    COL->>PG: 寫 RawEvidence 詮釋資料
    COL->>RP: 發布 raw.collected

    RP->>NOR: 訂閱 raw.collected
    NOR->>SWF: 讀原始內容
    NOR->>PG: 寫 Document（統一格式）＋溯源記錄
    NOR->>RP: 發布 object.normalized

    RP->>DED: 訂閱 object.normalized
    DED->>PG: 五階段去重比對，標記 duplicate_of
    DED->>RP: 發布 dedup.completed

    RP->>ENT: 訂閱 dedup.completed（只處理非重複文件）
    ENT->>PG: 抽出 Entity、Relationship、EntityExtraction
    ENT->>RP: 發布 entity.extracted
    ENT->>RP: 每條邊各發布 relationship.changed

    RP->>IDX: 訂閱 entity.extracted
    IDX->>PG: 讀 Document + Entity
    IDX->>OS: Bulk 寫入 osint-documents 索引
    IDX->>RP: 發布 search.index.completed

    RP->>GRA: 訂閱 relationship.changed
    GRA->>PG: 驗證關聯（事件內容不可信）
    GRA->>N4J: 寫入 Entity→Entity 邊

    RP->>EMB: 訂閱 entity.extracted（獨立 consumer group）
    EMB->>PG: 讀 Document + Entity
    EMB->>OS: 疊加向量欄位
```

---

## 背景任務流程

除了事件驅動的主流程，有些工作透過 Job 系統派發：

```mermaid
flowchart LR
    API[osint-api<br/>POST /api/v1/graph/rebuild] -->|發布 job.dispatched| RP[Redpanda]
    RP -->|graph_rebuild| GRA[osint-graph-worker<br/>從 PostgreSQL 全量重建]
    GRA --> N4J[(Neo4j)]

    API2[osint-api<br/>POST /api/v1/import/stix] -->|發布 job.dispatched| RP
    RP -->|stix_import| STX[osint-stix-worker<br/>匯入 STIX 2.1]
    STX --> PG2[(PostgreSQL)]
    STX -->|AI 評估| AIE[本地 AI 服務]
```

Job 狀態機：

```
queued → running → completed
           │
           ├→ failed → retrying → running
           └→ cancelled
```

Job 的執行狀態可透過 `GET /api/v1/jobs/{id}` 查詢。失敗的 Job 可用 `POST /api/v1/jobs/{id}/retry` 重試。

---

## 事件主題清單

Redpanda 上共有 29 個主題（topic）。以下按功能分類，並標明目前有無生產者與消費者。

### 收集階段（V0.1）

| 主題 | 生產者 | 消費者 |
|---|---|---|
| `raw.collected` | osint-collector | osint-normalizer |
| `raw.failed` | osint-collector | — |
| `object.normalized` | osint-normalizer | osint-deduplicator |
| `object.created` | — | — |
| `object.updated` | — | — |
| `dedup.completed` | osint-deduplicator | osint-entity-worker、osint-chunk-worker |
| `entity.extracted` | osint-entity-worker | osint-indexer、osint-embedding-worker、osint-cooccurrence-worker |
| `search.index.requested` | — | — |
| `search.index.completed` | osint-indexer | — |
| `job.dispatched` | osint-api（`JobService::dispatch`） | osint-graph-worker（`graph_rebuild`）、osint-stix-worker（`stix_import`/`stix_export`） |

### 情報分析階段（V0.2）

| 主題 | 生產者 | 消費者 |
|---|---|---|
| `entity.resolution.requested` | — | — |
| `entity.resolution.completed` | — | — |
| `entity.merged` | — | — |
| `relationship.changed` | osint-entity-worker、merge/undo 操作 | osint-graph-worker |
| `graph.sync.requested` | — | — |
| `graph.sync.completed` | — | — |
| `embedding.requested` | — | — |
| `embedding.completed` | — | — |
| `timeline.updated` | — | — |

!!! note "embedding-worker 不用 embedding.* 主題"
    `osint-embedding-worker` 直接訂閱 `entity.extracted`（獨立 consumer group），
    不透過 `embedding.requested`。`embedding.requested`／`embedding.completed` 主題名稱
    已定義但目前沒有生產者與消費者。

### 發現引擎階段（V0.3）

這八個主題走 **transactional outbox**：業務寫入與 `event_outbox` 列同一個資料庫交易，
`osint-api` 背景郵差再送到 Redpanda。broker 暫時掛掉時列留在表裡，不會丟。

| 主題 | 生產者 | 消費者 |
|---|---|---|
| `seed.created` | osint-api（建立種子） | — |
| `candidate.created` | osint-discovery-worker（新候選；沿用既有候選不發） | — |
| `candidate.approved` | osint-api（核准候選；重複核准不發） | — |
| `candidate.rejected` | osint-api（拒絕候選；重複拒絕不發） | — |
| `discovery.completed` | osint-discovery-worker（成功與失敗都走這個主題，用 payload `status` 區分） | — |
| `ai.requested` | resolver（打語言模型之前；高信心路徑不打模型、不發。若後續寫入 AI Run 失敗，可能留下沒有 completed／failed 的 requested） | — |
| `ai.completed` | resolver（寫入 AI Run 的同一交易） | — |
| `ai.failed` | resolver（語言模型呼叫失敗） | — |

**不發** `seed.updated`：沒有更新種子的 API。
**不發** `discovery.requested`：派工已經由 `job.dispatched` 覆蓋。

目前還沒有服務訂閱這八個主題。V0.4 的自動收集與回饋循環會接上來。

郵差設定見 `[event_outbox]`。`GET /api/v1/ops/discovery` 的 `event_outbox_pending`
是待送列數。

### 段落化（V0.4 前置）

| 主題 | 生產者 | 消費者 |
|---|---|---|
| `document.chunked` | osint-chunk-worker（段落有變更才發；重送同一份文件、段落沒變不發） | osint-chunk-embedder（只取文件 id，段落從 PostgreSQL 重讀，向量寫進 OpenSearch `osint-chunks`）、osint-cooccurrence-worker（與 `entity.extracted` 合流：兩邊都完成才計算段落共現） |
| `cooccurrence.changed` | osint-cooccurrence-worker（共現計數有變的實體配對；與計數寫入同一交易排入 outbox，由 osint-api 送出；結果沒變不發；每則最多 500 對） | osint-graph-worker（逐對回 PostgreSQL 讀當下計數，寫入或刪除圖上的共現關係；圖查詢 API 目前看不到這種關係） |

---

## 事件格式

每則事件都包在統一的 envelope 裡：

```json
{
  "id": "<uuid-v7>",
  "event_type": "entity.extracted",
  "schema_version": "1",
  "source_service": "osint-entity-worker",
  "timestamp": "2026-09-30T12:00:00Z",
  "correlation_id": "<uuid 或 null>",
  "payload": {}
}
```

---

## 冪等性：重跑不會產生重複資料

系統設計讓每個步驟重跑都是安全的：

**Entity 與 Relationship 使用 UUID v5（確定性 ID）。** Entity 的 ID 由 `(entity_type, normalized_name)` 推導，Relationship 的 ID 由 `(source_id, relationship_type, target_id)` 推導。同樣的輸入永遠產生同樣的 ID，插入時 `ON CONFLICT DO NOTHING`，重跑不會產生重複列。

**搜尋索引用 Document ID 當 `_id`。** OpenSearch 的 `_id` 就是 `Document.id`，重送事件是覆寫而不是新增。

**投影服務在處理完才提交 offset。** osint-graph-worker、osint-indexer、osint-embedding-worker、osint-chunk-embedder 遇到暫時性錯誤（資料庫、圖資料庫、搜尋引擎或推論服務暫時連不上、逾時）時，會等一下再重試**同一則**（間隔從 1 秒加倍到最多 30 秒），不放棄、也不先處理後面的事件，所以不會漏掉。資料本身壞掉、重試也不會好的事件，記進失敗事件紀錄（`GET /api/v1/ops/failed-events`）後繼續。

---

## 投影可重建

搜尋索引、關聯圖、向量投影都可以從 PostgreSQL 完整重建，不需要重新收集原始資料：

```bash
make rebuild-index          # 從 PostgreSQL 補齊搜尋投影
make rebuild-index-drop     # 先刪索引再從零重建（mapping 有破壞性變更時）
```

圖資料庫重建透過 API 觸發：

```bash
curl -X POST "$API/graph/rebuild" -H "Authorization: Bearer $TOKEN"
```

重建時 Job 狀態可在 `GET /api/v1/jobs/{id}` 查詢。
