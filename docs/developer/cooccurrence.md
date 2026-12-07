# 段落共現（ADR-016 D9）

段落層級共現邊：同一**段落**內一起出現的兩個實體，在圖上連一條 `CO_OCCURS_WITH` 邊，
權重是「幾份文件」（`document_count`）。這是 GraphRAG 的地基，也是組織上圖的路徑（名單比對，M5）。
設計與 owner 裁決見 `docs/adr/ADR-016-retrieval-foundation-chunking-graphrag.md` D9 與「D9 段落共現邊」一節。

| 里程碑 | 內容 | 狀態 |
|---|---|---|
| M1 | migration 0022、`ChunkEntityStore`（storage-core）＋ PG／SQLite adapter、conformance | 見 `storage-adapters.md` |
| M2 | `crates/cooccurrence`：對應與配對規則（純計算） | **完成**（本文） |
| M3 | `crates/cooccurrence-worker`（訂 `entity.extracted`／`document.chunked`）、`--rebuild`、`GET /api/v1/ops/cooccurrence` | **完成**（本文 M3 一節）；不訂 `entity.merged`，理由見下 |
| M4 | 投影到 Neo4j、Discovery 排除共現邊 | 未開始 |
| M5 | 組織名單比對（Wikidata 子集＋ATT&CK＋台灣機關名錄＋自建別名） | 未開始 |
| M6 | 解除抽取 256 KB 上限（分窗抽取） | 未開始 |

## M2：規則（`crates/cooccurrence`）

入口 `cooccurrence::map_document(&MappingInputs, MapperConfig) -> (DocumentMapping, MappingReport)`。
輸入一份文件的段落（`DocumentChunk`，依 `seq`）與實體出現位置（`Mention { entity_id, offset }`），
輸出整份文件的對應，交給 `ChunkEntityStore::replace_document_mapping` 原子取代。
**所有「算不算」的規則都在這裡**；storage 只做 diff-replace 與計數。

| # | 規則 | 理由 |
|---|---|---|
| 1 | 出現位置落在段落 `[start_char, end_char)` 就算；重疊區兩段都算 | 段落檢索要能從任一段找到 |
| 2 | **同一段內 offset 相同的實體彼此不配對** | URL 與從它抽出的網域、Email 與其網域等衍生關係；只看位置、不看類型 |
| 3 | 段內相異實體數 > K（`DEFAULT_MAX_ENTITIES_PER_CHUNK` = 50）**整段不產生配對**，計入 `skipped_chunks`；`chunk_entities` 照寫 | D9-5 裁決：IOC 清單段落的共現沒有語意 |
| 4 | 同一對在同一份文件多段出現，只算一次 | D9-4 裁決：權重是 `document_count`，重疊區不灌水 |
| 5 | 不自環 | `EntityPair::new` 回 `None` |

`MAPPER_VERSION`（目前 1）寫進 `chunk_entity_state.mapper_version`。**規則一改就要升**，
否則舊對應不會被判定為過時、`--rebuild` 不會重算。

呼叫端（M3）的責任：

- `Mention` 只放**有 `text_offset`** 的抽取（組織、人物目前沒有 offset）；entity_id 用 merge 後的值。
- ⚠️ **不要用 `RelationalStore::list_entity_extractions_by_object` 讀抽取**：它夾在 100 筆、沒有分頁，
  而單份文件的抽取上限是 500（entity-worker `extract.rs`）。超過 100 筆的部分會**靜默截斷**，
  配對少一截而不報錯。2026-12-07 實測現有資料單份最多 62 筆，所以還沒發生。
  M3 已補不截斷的讀法 `ChunkEntityStore::list_document_mentions`（conformance 寫 150 筆有 offset＋7 筆沒有，
  斷言恰好讀回 150 筆）。

## M3：cooccurrence-worker（`crates/cooccurrence-worker`，binary `osint-cooccurrence-worker`）

結構照 chunk-worker（main.rs／service.rs／health.rs／error.rs、`--rebuild`、SIGTERM、health 埠、Dockerfile target、compose `app` profile）。

### 訂閱與就緒合流

訂 **`entity.extracted`**（entity-worker）與 **`document.chunked`**（chunk-worker），同一個 consumer group
`osint-cooccurrence-worker`。兩者 payload 都有 `document_id`、partition key 也是 document_id。
兩個上游都訂 `dedup.completed`、互不等待，所以兩則事件先後不固定。收到任一則就檢查：

| 條件 | 判準 | 缺時 |
|---|---|---|
| (a) 已抽取 | `provenance` 有 `subject_id = 文件 id` 且 `action = 'entity_extracted'` 的列（同 entity-worker `already_claimed`） | `waiting`（`NotExtracted`） |
| (b) 已切段 | `list_document_chunks` 非空 | `waiting`（`NotChunked`） |

缺一 → ack、不寫任何東西，等另一則事件；兩者都齊 → 讀段落＋`list_document_mentions` → `cooccurrence::map_document`
（`extractor_version` = 出現過的版本排序去重後逗號串接）→ `replace_document_mapping`。

- 用 claim 而不是「有沒有抽取列」判斷 (a)：entity-worker 是 write-then-claim，claim 是最後一步；
  只看抽取列可能讀到寫一半的集合。
- **有 claim 但沒有段落是 waiting，不是寫空對應**：空對應會寫出 `chunk_entity_state`，對帳就以為它已完成。
  重複文件（chunk-worker 不切）因此永遠停在 waiting，這是預期的。
- 冪等不靠 provenance claim：`replace_document_mapping` 是 diff-replace，同一份輸入重送 delta 全空（e2e 有驗）。
- 循序處理、單一 consumer、不 spawn（同 chunk-worker，CLAUDE.md §6）。
  處理失敗寫 `failed_events` 後照常 commit（ADR-008），交易回滾、沒寫入；重送或 `--rebuild` 會再試。
- **不發事件**。`MapOutcome::Mapped` 帶 `MappingDelta` 回傳，M4 再接 `cooccurrence.changed`。

### 為什麼不訂 `entity.merged`

2026-12-07 查證：整個 codebase 只有 `crates/core-events/src/topics.rs` 定義了這個 topic，**沒有任何 producer**
（merge service 不發）。訂了不會報錯，只是永遠收不到——靜默失效。merge 後的過時對應改由：

1. `GET /api/v1/ops/cooccurrence` 的 `merged_entity_refs` 看得到；
2. `osint-cooccurrence-worker --rebuild`（`make rebuild-cooccurrence`）重算。merge service 會把抽取的 `entity_id`
   改寫成 survivor，重算時同一份文件裡 loser 與 survivor 合成一個實體，原本的 (loser, X) 配對會被扣掉
   （e2e `rebuild_maps_ready_documents_skips_waiting_and_refreshes_after_merge` 有驗：5 份文件的 (x,y) 歸零刪列，
   `merged_entity_refs` 從 5 回到 0）。

哪天 merge 開始發 `entity.merged`，再在這裡訂閱，並對受影響的文件逐份重算。

### `--rebuild`

`list_chunked_document_ids` keyset 分頁（`[cooccurrence_worker].rebuild_page_size`，預設 200），逐份做與事件相同的流程。
不就緒的跳過並計 `waiting`；單份失敗只計數、記 error，不中斷；每份之間檢查 SIGTERM。不發事件。
結束印摘要：掃過／處理／等待／失敗／新增配對／刪除配對；有失敗時 exit 1。

什麼時候跑：`merged_entity_refs` > 0；`unmapped_ready_documents` > 0 且 worker 已追上 lag；
`MAPPER_VERSION` 或 `max_entities_per_chunk` 改了之後；**段落重切之後**（段落 id 全換，舊對應全部過時）。

⚠️ 「新增配對」是**各文件貢獻的加總**（同一對出現在 N 份文件算 N 次），不是相異配對數。相異配對看
`/ops/cooccurrence` 的 `pairs`。

**首次回填實測（2026-12-07，開發 DB，§30 重切後的 `record@2` 段落）**：
`compose run --rm osint-cooccurrence-worker --rebuild` 6,098 份、處理 6,098、等待 0、失敗 0、新增配對 2,061、132 秒。
回填前 `/ops/cooccurrence` 的 `unmapped_ready_documents` 是 6,098，回填後歸零。對帳：

| 驗證 | 結果 |
|---|---|
| `sum(entity_cooccurrences.document_count)` ＝ `chunk_entity_pairs` 列數 ＝ 回報的「新增配對」 | 2,061 ＝ 2,061 ＝ 2,061 |
| 每一對的 `document_count` ≠ 實際貢獻文件數的列數 | **0** |
| 對同一批段落乾跑（純函式、不經資料庫）vs 正式回填 | chunk_entities 6,072＝6,072、相異配對 1,806＝1,806、`≥2` 份 107＝107 |
| orphan／merged_entity_refs／unmapped_ready | 0／0／0 |

### 設定 `[cooccurrence_worker]`

| 鍵 | 預設 | 說明 |
|---|---|---|
| `bind` | `127.0.0.1:18093` | health 埠（18090 chunk-worker、18091 osint-inference、18092 chunk-embedder）；容器內 `0.0.0.0:18093` |
| `consumer_group` | `osint-cooccurrence-worker` | |
| `max_entities_per_chunk` | 50 | 規則 3 的 K（D9-5）。0 會被拒絕。改這個值要 `--rebuild` |
| `rebuild_page_size` | 200 | |

### 指標（`/metrics`，埠 18093）

`MetricsRegistry` 沒有 label（名稱只收 `[a-z0-9_]`），所以 outcome 拆成獨立名稱，跟 chunk-worker
（`osint_chunk_documents_total`／`osint_chunk_unchanged_total`…）同一種寫法：

| 指標 | 意義 |
|---|---|
| `osint_cooccurrence_worker_documents_mapped_total` | 寫入對應的文件數（含重送 delta 為空的） |
| `osint_cooccurrence_worker_documents_waiting_total` | 輸入未齊、ack 不做的次數（每份文件通常 1 次：先到的那則事件） |
| `osint_cooccurrence_worker_documents_failed_total` | 處理失敗（payload 壞、DB 錯）；也會加 `osint_failed_jobs_total` |
| `osint_cooccurrence_worker_pairs_added_total` | `document_count` +1 的配對數 |
| `osint_cooccurrence_worker_pairs_removed_total` | `document_count` −1 的配對數 |
| `osint_cooccurrence_worker_skipped_chunks_total` | 因單段實體數 > K 整段不配對的段落數 |

### `GET /api/v1/ops/cooccurrence`

viewer 以上、唯讀。回 `CooccurrenceStats` 全部欄位；只依賴 Postgres（沒接上時 503）。
消費落後看 `GET /api/v1/ops/queues` 的 `cooccurrence-worker` 兩列（`entity.extracted`、`document.chunked`）。

| 欄位 | 意義 | 不為 0（或異常）時 |
|---|---|---|
| `mapped_documents` | 有 `chunk_entity_state` 的文件數 | — |
| `chunk_entities` | 段落↔實體對應列數 | — |
| `pairs` | `entity_cooccurrences` 列數（相異配對） | — |
| `orphan_chunk_entities` | 對應指向已不存在的段落（重切後、重新對應前） | 重切後一般會收到新的 `document.chunked` 自動修正；持續不降就 `--rebuild` |
| `skipped_chunks` | 因 > K 整段跳過的段落累計 | 不是錯誤；量大時看是不是 IOC 清單類語料，評估 K |
| `merged_entity_refs` | 對應指向已 merge 的實體（過時對應） | 沒有 `entity.merged` producer，不會自動修：跑 `--rebuild` |
| `unmapped_ready_documents` | 有段落＋有 `entity_extracted` claim，但沒有對應 | 先看 worker 是否在跑、`/ops/queues` lag；lag 為 0 仍 > 0（例如 worker 上線前就存在的文件、或失敗過）就 `--rebuild`，再看 `/ops/dlq` |

既有資料（worker 上線前）不會有事件重送：第一次部署後要跑一次 `--rebuild` 回填。

### 測試

- `crates/cooccurrence-worker/tests/e2e.rs`（一次性 DB＋一次性 topic namespace）：先到 `document.chunked` → waiting、
  不寫；補 claim、`entity.extracted` 到 → mapped、配對正確；重送 → delta 空、計數不變；有 claim 沒段落 → waiting；
  `--rebuild`（page_size 2、6 份文件含 1 份不就緒）、冪等、merge 後重算、停止訊號。
- conformance（PG／SQLite）：`list_document_mentions` 不截斷；`merged_entity_refs`、`unmapped_ready_documents` 差值。
- core-api：`ops_cooccurrence_returns_all_stats_fields`（503 → 200 含全部欄位）、未認證 401、沒 store 時 503。

## 乾跑（真實資料、不寫入）

```bash
# 唯讀匯出（BEGIN READ ONLY；merged_into 已換成合併後的 id）
docker exec -i osint-core-postgres-1 psql -U osint -d osint_core -At -q < crates/cooccurrence/examples/export.sql > docs.jsonl
cargo run --release -p cooccurrence --example dry_run -- --k 50 < docs.jsonl
```

`export.sql` 對每份有段落的文件輸出一行 JSON（`document_id`、`chunks`、`mentions`），格式見
`crates/cooccurrence/examples/dry_run.rs` 檔頭。

2026-12-07 開發 DB 結果（6,098 份文件、**全是 JSON 匯入的 `record@1` 段落**），與規劃時獨立 SQL 的數字對帳：

| 項目 | 乾跑 | 獨立 SQL |
|---|---|---|
| chunk_entities | 6,067 | 約 6,067 |
| 未落在段落的出現 | 0 | 全部對得到 |
| 相異配對 | 1,798 | 約 2,092（未排除衍生配對） |
| `document_count ≥ 2` 的配對 | 107（6%） | — |
| 最大 degree | 28 | 38（未排除） |
| 同 offset 排除（按段計次） | 457 | 衍生配對 467 筆 |
| 超過 K=50 跳過 | 0 | 單段最多 11 個實體 |

- 「排除 457 次」與「配對少 294 對」單位不同（前者按段計次，後者是相異配對），不是矛盾。
- 457 與 467 差 10：**推測**是乾跑把 `merged_into` 換成合併後的 id，少數配對變成自環被丟掉；未驗證。
- §30 重切成 `record@2` 後重跑乾跑：chunk_entities 6,072、相異配對 1,806、`≥2` 份 107、最大 degree 28、
  同 offset 排除 459、跳過 0——與 M3 正式回填完全一致（見上方 `--rebuild` 一節）。
- 這批全是匯入資料，**數字不能外推到網頁／報告**。K 的預設值要等那類語料進來後用實測分佈重定。
