# 段落共現（ADR-016 D9）

段落層級共現邊：同一**段落**內一起出現的兩個實體，在圖上連一條 `CO_OCCURS_WITH` 邊，
權重是「幾份文件」（`document_count`）。這是 GraphRAG 的地基，也是組織上圖的路徑（名單比對，M5）。
設計與 owner 裁決見 `docs/adr/ADR-016-retrieval-foundation-chunking-graphrag.md` D9 與「D9 段落共現邊」一節。

| 里程碑 | 內容 | 狀態 |
|---|---|---|
| M1 | migration 0022、`ChunkEntityStore`（storage-core）＋ PG／SQLite adapter、conformance | 見 `storage-adapters.md` |
| M2 | `crates/cooccurrence`：對應與配對規則（純計算） | **完成**（本文） |
| M3 | `crates/cooccurrence-worker`（訂 `entity.extracted`／`document.chunked`）、`--rebuild`、`GET /api/v1/ops/cooccurrence` | **完成**（本文 M3 一節）；不訂 `entity.merged`，理由見下 |
| M4 | 投影到 Neo4j、Discovery 排除共現邊 | **M4-1 完成**（讀取端排除＋`GraphEdge.document_count`，本文「讀取端排除」一節）；**M4-2 完成**（`cooccurrence.changed` 契約＋與對應同一交易寫 outbox，本文「`cooccurrence.changed`」一節）；**M4-3 完成**（graph-worker 消費 `cooccurrence.changed` 寫／刪邊，本文「圖投影」一節）；**M4-4 完成**（graph-worker `--rebuild` 共現階段＋過時共現邊 sweep、`/ops/graph` 計數對帳，見 `graph-worker.md`「共現階段與 sweep」）；**M4-5 完成**（開發 DB 回填與驗收，本文「M4 驗收」一節） |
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
- **寫對應與 `cooccurrence.changed` outbox 同一交易**（M4-2），見下方「`cooccurrence.changed`」一節。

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
不就緒的跳過並計 `waiting`；單份失敗只計數、記 error，不中斷；每份之間檢查 SIGTERM。
**會寫 `cooccurrence.changed` outbox**（與事件模式同一路徑）：rebuild 改了計數的配對，圖投影也要跟上；
結果沒變的文件 delta 為空、不寫。
結束印摘要：掃過／處理／等待／失敗／新增配對／刪除配對／寫入 `cooccurrence.changed` 則數；有失敗時 exit 1。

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

### `cooccurrence.changed`（M4-2，2026-12-08）

owner 裁決 D9-8：走 outbox、與對應寫入同一交易。`map_inner` 的寫入步驟：

```text
store.begin()
 → tx.chunk_entities().replace_document_mapping(mapping)   → MappingDelta
 → CooccurrenceChanged::split(document_id, delta.changed_pairs())  → 0..N 則（每則 ≤ 500 對）
 → 每則 tx.outbox().enqueue_outbox(..)                      topic cooccurrence.changed、key/correlation = document_id
 → tx.commit()
```

任一步失敗 → 明確 `rollback`、回錯，事件模式走既有 failed_events 流程（ADR-008）。所以不會有「計數改了但
沒通知投影」或「通知了但計數沒改」。delta 為空（重送、rebuild 結果相同）**不寫 outbox**。
`changed_pairs()` = `pairs_added ∪ pairs_removed`（歸零刪除的配對一定在 `pairs_removed` 裡），consumer
回 PG 讀當下的 `document_count`，讀不到就是已歸零。payload 與 partition key 理由見 `docs/developer/events.md`。

消費者是 `osint-graph-worker`（M4-3，見下方「圖投影」）。`/ops/queues` 有 graph-worker × `cooccurrence.changed` 一列。

首次部署後若要讓圖補上既有共現，跑 cooccurrence-worker `--rebuild` **不會**重發（結果沒變、delta 空）；要跑
`osint-graph-worker --rebuild`（M4-4 共現階段，從 `list_cooccurrences` 分頁讀），而不是靠這個事件。

## 圖投影（M4-3，2026-12-08）

`osint-graph-worker` 訂 `cooccurrence.changed`（`crates/graph-worker/src/cooccurrence.rs`），逐對回 PG 讀
`get_cooccurrence` 的當下值，不信 payload。完整規則（offset、failed_events）見 `docs/developer/graph-worker.md`「共現邊」。

| 項目 | 內容 |
|---|---|
| 邊形狀 | 型別 `CO_OCCURS_WITH`、方向固定 `a → b`（`a < b`）、`confidence = 0.0`（共現不是語意關係）、`document_count` = PG 當下值 |
| `relationship_id` | UUID v5，namespace `c8669c54-e4df-4959-a034-8385f226a5fa`（`graph_worker::COOCCURRENCE_EDGE_NAMESPACE`），key `"{a}\|{b}"`（小寫連字號）。同一對永遠同一個 id，刪邊不用查表。**namespace 不可改** |
| 時間 | `first_seen`／`last_seen` 取 `entity_cooccurrences`，是**對應計算時間**（`mapped_at`），不是文件發布時間 |
| PG 無列 | 刪邊（不存在也算成功）→ `deleted` |
| 一端不存在 | 不寫、刪殘留邊 → `skipped_missing` |
| 一端已合併（`merged_into` 有值） | 不寫、刪殘留邊 → `skipped_merged`。過時配對要 cooccurrence-worker `--rebuild` 重算 |
| payload 不合格 | 不寫圖、寫 failed_events、提交 → `invalid` |
| 有界 | 單則 ≤ 500 對，循序處理，不 spawn |

指標（graph-worker `/metrics`，埠 18086）：`osint_graph_worker_cooccurrence_applied_total`、
`osint_graph_worker_cooccurrence_deleted_total`、`osint_graph_worker_cooccurrence_skipped_merged_total`、
`osint_graph_worker_cooccurrence_skipped_missing_total`、`osint_graph_worker_cooccurrence_invalid_total`。

寫入後讀取端仍看不到（M4-1 排除）；公開 API 暫不開放（D9-9）。

**既有配對上圖**：跑 `osint-graph-worker --rebuild`。M4-3 只處理上線**之後**發出的事件，上線前已存在、之後計數沒變的配對
（2026-12-07 回填後 1,806 對）不會有事件；graph-worker `--rebuild` 的共現階段（M4-4）逐對寫入，並 sweep 掉圖上 PG 已沒有的共現邊。
對帳看 `GET /api/v1/ops/graph` 的 `counts.cooccurrence_edges`：`pg` 是「兩端存在且未合併、應上圖」的配對數，
**不是** `/ops/cooccurrence` 的 `pairs`（差額是一端已合併／不存在的，另列 `pg_merged_endpoint`／`pg_missing_endpoint`）。
（`EventConsumer` 設 `auto.offset.reset=earliest`（`crates/core-events/src/kafka.rs`），graph-worker 的 group
第一次訂這個 topic 時會從 broker 上仍保留的最早一則讀起；那些只涵蓋 M4-2 生產者上線後**有變動**的配對，
不是全部既有配對。重放結果一樣收斂到 PG 現值。）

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
| `osint_cooccurrence_worker_events_enqueued_total` | 與對應同一交易寫進 outbox 的 `cooccurrence.changed` 則數（一份文件可能多則） |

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
  M4-2：首次對應後 outbox 恰一則、pairs 正確；重送不新增列；waiting 不寫；rebuild 每份一則、第二次 0 則、
  merge 後歸零的配對再一則；780 對切成 500＋280 兩則（`events_split_when_changed_pairs_exceed_limit`）。
- conformance（PG／SQLite）：`assert_chunk_entity_transactional`、`assert_chunk_entity_concurrent_in_tx`（見 `storage-adapters.md`）。
- conformance（PG／SQLite）：`list_document_mentions` 不截斷；`merged_entity_refs`、`unmapped_ready_documents` 差值。
- core-api：`ops_cooccurrence_returns_all_stats_fields`（503 → 200 含全部欄位）、未認證 401、沒 store 時 503。

## 讀取端排除（M4-1，2026-12-08）

先讓所有讀取路徑「看不到」共現邊，再開始寫邊（M4-3）——順序反過來的話，邊一上圖
resolver 的 graph-context Jaccard、discovery 的 graph expansion、Graph API 的結果都會變，
而且不會報錯。

- 常數：`storage_core::CO_OCCURS_WITH`（`co_occurs_with`）、`CO_OCCURS_WITH_GRAPH_TYPE`（`CO_OCCURS_WITH`）。
- `GraphEdge.document_count: Option<u32>`：共現權重；`None` 時 JSON 不含這個鍵（相容變更）。
- adapter（Neo4j、Mock）的 neighbors／relationships／shortest_path／query 一律排除共現邊；
  `relationship_types` 含 `co_occurs_with` → `ConstraintViolation`。core-api 四個圖讀取端點
  （`GET .../neighbors`、`GET .../relationships`、`GET /graph/path`、`POST /graph/query`）先回 **400**，
  訊息說明尚未開放（owner 裁決 D9-9：公開 API 在 GraphRAG 讀取端完成前不開放共現邊）。
- `upsert_edge` 允許寫共現邊；Neo4j 為 `CO_OCCURS_WITH` 建 `relationship_id` unique constraint。
- 沒有任何公開路徑能讀出共現邊；測試靠 adapter 的 `stored_edge`（不在 trait 上）確認邊真的寫進去了。
- Cypher 細節與 conformance 設計見 `storage-adapters.md`「共現邊在讀取端看不到」。

測試：conformance `assert_graph_cooccurrence_excluded`（Mock、Neo4j）、resolver
`graph_context::tests::cooccurrence_edges_do_not_change_candidates`、discovery
`graph_expansion::tests::cooccurrence_edges_do_not_change_candidates`、core-api
`graph_endpoints_reject_cooccurrence_relationship_type_with_400`、`GraphEdge` serde（`traits::tests`）。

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

## M4 驗收（2026-12-08，開發 DB）

順序：舊 image `--rebuild`（只有關係邊）→ 拍非共現一跳鄰居快照 → `make image-build`、
`up -d --force-recreate osint-api osint-graph-worker osint-cooccurrence-worker` → 新 image `--rebuild` → 對帳。

| 驗證 | 預期 | 實測 |
|---|---|---|
| 432 個實體的非共現一跳鄰居（`type(r) <> "CO_OCCURS_WITH"`），上圖前後 | 逐筆相同 | 不同 **0**、多出 **0** |
| rebuild 共現階段 | — | 掃 1,806、寫入 1,806、跳過 0、失敗 0、sweep 0（圖上原本沒有共現邊） |
| `:Entity` 節點 | 1,276 | 1,276 |
| `CO_OCCURS_WITH` 邊數／`sum(document_count)` | 1,806／2,061（PG） | 1,806／2,061 |
| 方向（a < b）錯誤／epoch 種類 | 0／1 | 0／1 |
| `/ops/graph` `counts` | 三項 diff 0 | `entity_nodes` 1276/1276、`relationship_edges` 280/280、`cooccurrence_edges` 1806/1806，`in_sync: true` |

- 鄰居快照比的是 Discovery `graph_expansion` 與 resolver `graph_context` 共同依賴的 neighbors 讀法（M4-1 已證明兩者走同一條 adapter 路徑）。
  沒有直接觸發 Discovery：它會寫候選、消耗每日配額。
- **未驗證：事件路徑的真實串接**（cooccurrence-worker → outbox → 郵差 → Redpanda → graph-worker → Neo4j）。開發 DB 的對應都在 M4-2 之前寫入，
  沒有 `cooccurrence.changed` 事件；要觸發得在開發 DB 製造假變更，判斷不值得。各段分別驗過（M4-2 真 PG e2e、郵差既有機制、
  M4-3 SQLite＋Mock、Neo4j adapter conformance）。下次有新文件產生共現變化時，看 `/ops/graph` `cooccurrence_edges.diff` 確認。
- `/ops/graph` 用 `scripts/dev-token.py --role viewer` 取 token；osint-api 在 `18080`（不是 8080，8080 是 OpenCTI）。
