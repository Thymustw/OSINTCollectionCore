# graph-worker（`osint-graph-worker`）

`relationship.changed` → Neo4j 圖投影（SPEC_V0.2 §8），並消費 `job.dispatched` 執行 `graph_rebuild`。
V0.2 Phase 2 Step 5。程式在 `crates/graph-worker/`。
2026-12-08 起另訂 `cooccurrence.changed`，寫／刪段落共現邊 `CO_OCCURS_WITH`（ADR-016 D9 M4-3，見下方「共現邊」一節）。

```text
entity-worker／merge ──relationship.changed──▶ graph-worker ──逐筆──▶ Neo4j
                                                    │                   ▲
core-api POST /graph/rebuild ──job.dispatched──┘                   │
                                                    └── 讀 PostgreSQL ──┘
                                                        （Relationship + Entity）
```

目前**不發** `graph.sync.completed`：這條 topic 還沒有消費者，硬發一則沒人訂閱的事件不算完成。漏發靠 `--rebuild` 補齊。

## 常駐模式訂三個 topic

同一個 consumer、同一個 group，靠 `EventEnvelope.event_type`（就是 topic 字串）分流：

| topic | 行為 |
|---|---|
| `relationship.changed` | 既有：把 Entity→Entity 的邊投影進 Neo4j |
| `cooccurrence.changed` | 逐對回 PostgreSQL 讀 `entity_cooccurrences`，寫／刪 `CO_OCCURS_WITH` 邊（M4-3，見「共現邊」） |
| `job.dispatched` | 只處理 `job_type=graph_rebuild`。其他 type（例如之後的 `collect`）**忽略並 commit**，debug log，不是錯誤 |

不認識的 `event_type` 也 commit（防禦性；訂閱清單就這三個）。

### `graph_rebuild` job

1. `JobService::transition(job_id, Running)` 標記開始。graph-worker 自己不 `create`／`dispatch`，`JobService::new(store, None)` 不帶 `EventProducer`。
2. 跑 `rebuild(RebuildOptions { drop_graph: false, page_size, .. })`（含共現階段與 sweep，可被 SIGTERM 中斷，中斷不 sweep）。**`drop_graph` 永遠是 `false`**：Job model 沒有參數欄位，沒有安全的方式讓 API 傳「要不要 drop」。全清重建只留給 CLI `--rebuild --drop`。
3. 成功 → `Completed`；`rebuild()` 回 `Err` → `Failed`（錯誤訊息寫進 `job.error`）。
4. **執行完（不管成敗）就 commit offset**。這裡的「失敗」是 job 本身跑失敗，不是消費事件失敗。重送只會讓同一個 job_id 再走一次 `Running→Completed/Failed`，`can_transition` 擋下後變成處理失敗、offset 又不 commit……迴圈。already-failed 的 job 重送也跑不起來。
5. `transition` 本身失敗（例如 `job_id` 在 Postgres 查不到）也 commit：重送不會讓那個 id 出現。

對應 metric：`osint_graph_worker_job_completed_total`／`osint_graph_worker_job_failed_total`／`osint_graph_worker_job_ignored_total`。

觸發方式是 `POST /api/v1/graph/rebuild`（見 `docs/developer/api-skeleton.md` 的 Graph 小節），不是 collector 排程。

## 為什麼訂 `relationship.changed` 而不是 `object.updated`

`relationship.changed` 是「這條**邊**變了」。`object.updated` 是「某個 canonical object 改了」，會混進一堆與圖無關的文件更新。partition key 是 `relationship_id`（UUID v5），同一條邊的多次更新落在同一個 partition，才不會亂序。

## ⚠️ 最容易搞錯的一點：只有 Entity → Entity 才進圖

`relationship.changed` 混了兩種邊：

| 種類 | 例子 | `source_object_id` | 進圖？ |
|---|---|---|---|
| Document → Entity | `mentions`、`authored_by` | Document id，**不是** Entity | **否** |
| Entity → Entity | `belongs_to`、`associated_with`、`derived_from` | Entity id | **是** |

`storage-neo4j` 的 `Neo4jStore` 只認 `:Entity` 節點（`entity_id` 是主鍵）。Document 根本不是圖節點，把 Document→Entity 的邊投影進去會讓 `upsert_edge` 因為找不到端點而失敗，或更糟——之後有人把 Document id 當成 Entity 查，shortest path 會 silently 算錯。

判斷方式：對兩端各呼叫一次 `RelationalStore::get_entity`。**任一端回 `None` 就整條跳過**（debug log，講清楚這是預期行為，**不是錯誤**，不要用 warn/error）。兩端都 `Some` 才 `upsert_node`（兩端各一次）再 `upsert_edge`。

merge 發的 `relationship.changed` 全部是 Entity-to-Entity（merge 只處理 Entity 之間的 relationship），走同一套「兩端都查一次」自然正確，不需要特別分支。

rebuild 掃 `list_relationships` 時也走同一條路，所以 Document→Entity 的列會出現在 `skipped_non_entity`，不會進圖。

## 事件只說「哪條邊變了」，內容一律重讀 PostgreSQL

`process_change()` 從 payload 取 `relationship_id`／`change_kind`（以及兩端 id，只給 log 用）。`confidence`／`first_seen`／`last_seen`／`relationship_type`／真正的兩端 **一律重新從 PostgreSQL 讀**。

payload 裡的 `relationship_type` **刻意不用**。直接拿事件當內容會讓亂序或重放的事件覆蓋掉較新的狀態。

| `change_kind` | 行為 |
|---|---|
| `upserted` | `get_relationship(id)`。查到就投影；查不到（發出後又被刪，race）視同 `deleted`，log info 說明是 race 不是錯誤 |
| `deleted` | 直接 `graph.delete_edge(id)`，不查 Postgres。`delete_edge` 本來就是冪等的 |

`change_kind` 不是這兩個值、或缺欄位，都是**永久性**錯誤：寫 `failed_events` 後提交 offset（見下方「offset 提交規則」）。

## 冪等

`upsert_node`／`upsert_edge`／`delete_edge` 都是冪等的。同一則事件重送一萬次還是同一條邊。

刻意**沒有** provenance claim：投影是可重建的衍生資料，為它寫一列 canonical 的 claim 會讓「重建」變成需要先刪 claim 才能跑。

## 為什麼沒有批次、沒有 backpressure

`GraphStore` 沒有 bulk API。indexer 那套 `BatchController`／`FlushReason` 在這裡沒有意義——一則事件處理完就可以決定要不要 commit offset。

consumer lag 仍寫進 `osint_queue_depth` gauge（給人／Prometheus 看）。graph-worker **自己不降速**：逐筆寫 Neo4j，沒有「一次送太大」的問題。collector 的跨服務背壓看的是 **normalizer** 在 `raw.collected` 上的 lag，不讀這個 gauge。

## offset 提交規則：成功、永久性失敗才提交；暫時性失敗原地重試

（KNOWN_GAPS §32，owner 裁決 2026-12-08）以前文件寫「失敗不 commit、讓 broker 重送」。**實測推翻**：
`EventConsumer::next_envelope` 不會 seek 回失敗的位置，同一行程內下一則成功的 `commit_last` 會把 offset
推過失敗那則，事件靜默遺失。現在兩種投影事件都走 `core_events::retry_in_place`：

| 結果 | commit？ | 理由 |
|---|---|---|
| `relationship.changed`：`Applied`／`Deleted` | 是 | 已經寫進圖 |
| `relationship.changed`：`SkippedNonEntity`／`SkippedRace` | 是 | 預期行為，重送結果一樣，卡住 partition 沒意義 |
| `cooccurrence.changed`：處理完（含 `skipped_*`、刪不存在的邊） | 是 | 已寫進圖或確定不該上圖 |
| **暫時性**錯誤（兩種事件）：Neo4j／PostgreSQL 連不上、逾時、連線池逾時、`StorageError::Unknown` | **否**，原地重試同一則 | 指數退避 `backoff_initial_ms` 起 ×2、封頂 `backoff_max_ms`，**不放棄、不讀下一則**。每對／每條邊都是冪等 upsert／delete，重做無害 |
| **永久性**錯誤（兩種事件）：缺欄位、`change_kind` 不認得、共現 payload 不合格、`ConstraintViolation`／`CorruptionSuspected` | **是**，先寫 `failed_events` | 毒訊息，重送一樣壞（ADR-008）；`/ops/dlq` 可重放 |
| 重試的退避中收到 SIGTERM／SIGINT | **否**，行程結束 | offset 停在這則之前，下次啟動**真的**會重送 |
| `job.dispatched`：任何結果（含 rebuild 失敗、不認識的 job_type、transition 失敗） | **是** | job 已經跑完（或確定不該跑）；重送不會讓 already-failed 的 job 重跑 |

分類寫在 `GraphWorkerError::classify()`（`is_poison()`／`is_transient()` 都由它導出）。**不確定的錯誤歸暫時性**：
寧可卡住讓 lag 長出來被看見，也不要靜默丟。代價是永久性錯誤若被誤判會卡在同一則——看
`osint_graph_worker_retrying`（目前連續重試次數）與每 10 次一行的 warn log，處理方式見
`docs/operations/OPERATIONS.md`「worker 卡在重試」。

關機（SIGTERM／SIGINT）時**不再**多 commit 一次：每一則在成功或永久性失敗時已經 commit 過；
還在重試中的那一則刻意不 commit。

**job 路徑的 rebuild 可中斷**（2026-11-18）：`process_dispatched_job(…, stop)` 走 `rebuild_interruptible`，
每頁之間檢查 `core_observability::shutdown_watch` 的值，收到停止訊號回 `GraphWorkerError::Interrupted`，
job 標 `failed`（錯誤訊息含掃過幾筆、「重新 POST /api/v1/graph/rebuild 即可補完」），offset 照常 commit。
CLI `--rebuild` 用不可中斷的 `rebuild()`。啟動時 `JobService::reclaim_orphans(["graph_rebuild"])` 收回上次被
SIGKILL 留下的 running job。實測與理由見 `docs/operations/OPERATIONS.md`「其他 9 個服務」。

## Rebuild（`--rebuild`）

CLAUDE.md §5：Neo4j 是可重建的 projection。

```bash
cargo run -p graph-worker --bin osint-graph-worker -- --rebuild
cargo run -p graph-worker --bin osint-graph-worker -- --rebuild --drop
```

Operations Center 已可看投影狀態：`GET /api/v1/ops/graph`（viewer 以上）回
`[graph_worker].projection` 的 lag、rebuild（含共現階段）與 PG↔Neo4j 計數對帳 `counts`（M4-4，判讀見
`docs/operations/OPERATIONS.md`「圖投影計數對帳」）。這支服務目前仍**不**跑在 compose 裡，
本機驗證用上面的 `cargo run`。

### 兩個階段（2026-12-08 M4-4 起）

| 階段 | 來源 | 每筆走 | 多餘的會刪嗎 |
|---|---|---|---|
| 1. relationships | `RelationalStore::list_relationships` 分頁（夾 1..=100） | `apply_relationship`（與 `relationship.changed` 共用） | **不會** |
| 2. 共現 | `ChunkEntityStore::list_cooccurrences` 分頁（同一個 `page_size`，夾 1..=1000） | `cooccurrence::apply_pair`（與 `cooccurrence.changed` 共用，多帶本次 `rebuild_epoch`） | **會**：成功後分批 sweep 過時 `CO_OCCURS_WITH` |

階段 1 回 `Err`（或被停止訊號中斷）就不進階段 2。

**現況差異（刻意未做）**：relationship 邊沒有 sweep。PG 已刪的 relationship、已刪的 Entity 留下的節點仍會留在圖上，
`/ops/graph` 的 `counts.relationship_edges.diff > 0`／`entity_nodes.diff > 0` 就是這種情況，只能 `--drop`。
共現邊有 sweep，`--rebuild` 後 `counts.cooccurrence_edges.diff` 應為 0。

### 兩者的差別很容易被誤會

| 模式 | 行為 |
|---|---|
| `--rebuild` | relationship 邊被覆寫成最新內容，但**已經不該存在的節點／relationship 邊不會被刪掉**（例如 Entity 已從 PostgreSQL 刪除）。共現邊會對齊 PG（缺的補、計數改、多的 sweep） |
| `--rebuild --drop` | 真正的完整重建：先 `reset_projection`（清 checkpoint／rebuild 狀態），再 `GraphStore::wipe()`（`MATCH (n:Entity) DETACH DELETE n`，**不碰** `:ProjectionState`），然後跑上面兩個階段。行為與 M4-4 前相同，只是多了共現階段 |

`--drop` 不能單獨使用。argument parser 會擋。

`--drop` 的順序不能反：狀態要在 wipe **之前**清掉。先寫 `Running` 再 `reset_projection`，那個 `Running` 會被 reset 一起清掉，於是重建過程中 `rebuild_status` 回 `Idle`——看起來像沒有人在重建，於是有人再開一個。

分頁來源是 `RelationalStore::list_relationships(cursor, page_size)`（**不是** `list_relationships_by_object`——那個是「這個物件牽涉到什麼」，這個才是「系統裡有哪些邊」）。每一筆呼叫跟 `process_change` 共用的 `apply_relationship`，不要複製一份。

Neo4j 沒有 OpenSearch 那種 `refresh`；重建結束不需要額外一步。

### 重建狀態

寫進 `ProjectionStore`（Neo4j 的 `:ProjectionState` 節點，`projection` = `[graph_worker].projection`，預設 `osint-graph`）：

| 時機 | 寫入 |
|---|---|
| `--drop` 時，**wipe 之前** | `reset_projection` |
| 開始 | `state = Running`、`started_at` |
| 每頁結束 | `scanned`／`written`／`failed`（relationship 階段） |
| 共現階段每頁／每批 sweep 結束 | `cooccurrence`（見下） |
| 正常結束 | `state = Completed`、`finished_at`、最終計數 |
| 中途 `Err` | `state = Failed`、`finished_at`、`last_error`（已 `sanitize`）；共現階段已開始的話 `cooccurrence.sweep = skipped` |

`RebuildStatus.cooccurrence`（`CooccurrenceRebuildStatus`，Neo4j 上存成 `:ProjectionState.rebuild_cooccurrence_json` 字串，
沒有共現階段時不輸出這個鍵）：`epoch`、`scanned`、`applied`、`deleted`（掃到後 PG 已歸零）、`skipped_merged`、
`skipped_missing`、`failed`、`swept`、`sweep`（`pending`／`completed`／`skipped`）。CLI `--rebuild` 結束摘要印同一組數字。

單筆寫入失敗**仍然是 `Completed`**，失敗筆數在 `failed` 欄位。把它當 `Failed` 會讓「跑不完」與「跑完了但有 3 筆寫入失敗」變成同一個狀態。

checkpoint 與 rebuild 狀態寫失敗只 warn，不擋投影本身。理由同 indexer：那是可觀測性，不是資料路徑。warn 會明講後果——lag 會停在舊值。

來源時間戳用 Relationship 的 `last_seen`：lag 要回答「投影落後 canonical 多久」，`last_seen` 是邊最後一次被觀察到的時間。

## `/health` `/ready` `/metrics`

預設綁 `127.0.0.1:18086`（`[graph_worker].bind`）。18080–18085 已分別是 api／collector／normalizer／deduplicator／entity-worker／indexer。

`/ready` 檢查 **Postgres + Neo4j**。graph-worker 沒有圖後端就完全沒事可做，只檢查 Postgres 會讓它在「圖投影整個壞掉」的情況下回報 ready。

| metric | 意義 |
|---|---|
| `osint_queue_depth` | consumer lag。給人／Prometheus 看 |
| `osint_graph_worker_applied_total` | 成功 upsert 的 Entity→Entity 邊 |
| `osint_graph_worker_skipped_non_entity_total` | 因一端不是 Entity 而跳過 |
| `osint_graph_worker_deleted_total` | `change_kind=deleted` |
| `osint_graph_worker_race_total` | upserted 但 Postgres 已查不到（當刪除） |
| `osint_graph_worker_errors_total` | 永久性錯誤（寫 `failed_events` 後提交） |
| `osint_graph_worker_retries_total` | 暫時性錯誤的原地重試次數（KNOWN_GAPS §32） |
| `osint_graph_worker_retrying` | gauge：目前這一則已連續重試幾次；0 ＝ 沒有在重試。長時間不歸零就是卡住了 |
| `osint_graph_worker_job_completed_total` | `graph_rebuild` job 跑完且成功 |
| `osint_graph_worker_job_failed_total` | rebuild 回錯，或 job 狀態轉移失敗 |
| `osint_graph_worker_job_ignored_total` | `job.dispatched` 的 `job_type` 不是 `graph_rebuild` |
| `osint_graph_worker_cooccurrence_applied_total` | 已 upsert 的共現邊（以「對」計） |
| `osint_graph_worker_cooccurrence_deleted_total` | PG 已無該對（歸零）而刪邊的對數（邊原本不存在也算） |
| `osint_graph_worker_cooccurrence_skipped_merged_total` | 一端已被合併而跳過的對數 |
| `osint_graph_worker_cooccurrence_skipped_missing_total` | 一端 Entity 不存在而跳過的對數 |
| `osint_graph_worker_cooccurrence_invalid_total` | payload 不合格的則數（已寫 failed_events） |
| `osint_graph_worker_cooccurrence_swept_total` | `--rebuild` sweep 刪掉的過時共現邊（M4-4） |
| `osint_graph_worker_cooccurrence_rebuild_failed_total` | `--rebuild` 共現階段單對寫入失敗（> 0 時該次不 sweep） |

每個結果分支都有計數器。少一個的話那個分支悄悄一直失敗不會被發現。

設定在 `[graph_worker]`（`config/default.toml`）：

| 鍵 | 預設 | 說明 |
|---|---|---|
| `bind` | `127.0.0.1:18086` | health 埠 |
| `consumer_group` | `osint-graph-worker` | Kafka group |
| `projection` | `osint-graph` | ProjectionStore 用的投影名稱。改名等於換一個空投影，要跑 rebuild |
| `page_size` | 100 | rebuild 每頁筆數（relationship 階段夾 1..=100、共現階段夾 1..=1000）。硬上限，沒有「不限」 |
| `backoff_initial_ms` | 1000 | 暫時性錯誤原地重試的退避初始值（毫秒）。0 拒絕啟動 |
| `backoff_max_ms` | 30000 | 退避上限（毫秒）。0 或小於初始值拒絕啟動 |

## 共現邊（`cooccurrence.changed`，ADR-016 D9 M4-3，2026-12-08）

程式在 `crates/graph-worker/src/cooccurrence.rs`。事件只說「這幾對要重讀」（payload 不帶計數，見
`docs/developer/events.md`），每一對都回 PostgreSQL 讀 `ChunkEntityStore::get_cooccurrence` 的當下值，
所以重送、亂序都收斂到 PG 現值。

**驗證（不合格＝毒訊息，`invalid` +1、寫 failed_events、commit，不寫圖）**：JSON 形狀符合
`core_events::CooccurrenceChanged`、`parts ≥ 1`、`1 ≤ part ≤ parts`、`pairs` ≤ 500 對、每對 `a < b`
（`a == b` 也拒絕）。`pairs` 為空是 no-op。

**逐對處理**（循序、不 spawn；單則最多 500 對）：

| PG `entity_cooccurrences` | 兩端實體 | 動作 | 指標 |
|---|---|---|---|
| 沒有列（已歸零刪除） | — | `delete_edge`（不存在也 Ok） | `deleted` |
| 有列 | 任一端 `get_entity` 為 `None` | 不寫；`delete_edge` 清掉可能殘留的舊邊 | `skipped_missing` |
| 有列 | 任一端 `merged_into` 有值 | 不寫；`delete_edge` 清掉可能殘留的舊邊 | `skipped_merged` |
| 有列 | 兩端都存在且未合併 | `upsert_node` ×2 ＋ `upsert_edge` | `applied` |

跳過時**也刪邊**：一端被合併後，舊邊若留在圖上會指向被併實體；被併實體的過時配對要等
`osint-cooccurrence-worker --rebuild` 重算（沒有 `entity.merged` producer，見 `cooccurrence.md`）。

**邊的形狀**：

| 欄位 | 值 |
|---|---|
| 型別 | `co_occurs_with`（Neo4j 上 `CO_OCCURS_WITH`） |
| 方向 | 固定 `a → b`（`a < b`，同 `EntityPair`）。共現是無向的，方向只為了讓一對只有一條邊 |
| `relationship_id` | `Uuid::new_v5(COOCCURRENCE_EDGE_NAMESPACE, "{a}\|{b}")`，key 是小寫連字號 UUID 以 `\|` 串接。namespace **`c8669c54-e4df-4959-a034-8385f226a5fa`**，不可更改（改了舊邊刪不掉，只能 `--rebuild --drop`）。黃金值由 `relationship_id_is_stable_v5_golden_value` 釘住 |
| `confidence` | `0.0`：共現不是語意關係，不能跟抽取出的關係比信心 |
| `first_seen`／`last_seen` | `entity_cooccurrences` 的欄位，是**對應計算時間**（`chunk_entity_state.mapped_at`），**不是**文件發布時間 |
| `document_count` | PG 當下值（≥ 1） |

寫進去後讀取端仍看不到（M4-1 排除），只有 adapter 的 `stored_edge`（`doc(hidden)`、不在 trait 上）讀得到。

**既有配對上圖**：跑 `osint-graph-worker --rebuild`（M4-4 共現階段）。`--rebuild --drop` 的 `wipe()` 會把共現邊一起清掉，
同一次 rebuild 的共現階段再全部寫回。

### 共現階段與 sweep（M4-4，2026-12-08）

程式：`GraphWorker::rebuild_cooccurrence_stage`（`crates/graph-worker/src/cooccurrence.rs`）；儲存層 capability
`storage_core::CooccurrenceEdgeStore`（`crates/storage-core/src/graph_projection.rs`，Neo4j 與 Mock 實作），
**不在 `GraphStore` 上**，Graph API 讀取端拿不到。

1. 每次 rebuild 產生一個 `rebuild_epoch`（UUID v7）。
2. 讀圖後端時鐘 `T0 = projection_clock_ms()`（Neo4j `timestamp()`）。**在掃第一頁之前取。**
3. `list_cooccurrences` 分頁，每對走 `apply_pair(…, Some(epoch))`：寫入的共現邊帶
   `rebuild_epoch = epoch`、`projected_at_ms = timestamp()`。事件路徑走同一支 `apply_pair(…, None)`，寫
   `rebuild_epoch = null`、`projected_at_ms = timestamp()`。
4. 全部成功（`failed == 0`）且沒收到停止訊號 → 迴圈 `sweep_stale_cooccurrence_edges(epoch, T0, batch)`，每批最多
   `sweep_batch`（預設 1,000，硬上限 10,000），刪「`rebuild_epoch ≠ epoch`（含 null）**且** `projected_at_ms < T0`
   （缺屬性視為 0）」的 `CO_OCCURS_WITH`，直到某批 < batch。批與批之間也檢查停止訊號。

**正確性論證**（假設：PG 是 truth；事件路徑與 rebuild 都只寫 PG 當下值；一個投影一個圖後端時鐘）：

- *不會誤刪有效邊*。設 e 是 sweep 時圖上一條應存在的共現邊（PG 有該對、兩端未合併）。
  (a) e 在本次被 rebuild 寫過 → `rebuild_epoch = epoch`，不刪。
  (b) e 沒被本次 rebuild 寫過，但在 T0 之後被事件路徑寫過 → `projected_at_ms ≥ T0`，不刪。
  這正是「rebuild 期間事件寫入」的情境：例如掃描游標經過之後 PG 才新增的配對，rebuild 掃不到它，只有事件寫了它。
  (c) e 沒被本次 rebuild 寫、T0 之後也沒被寫 → 該對在 T0 之前就存在於 PG 且之後沒變（變了就會有事件寫入，見 b），
  所以它在本次掃描範圍內，會落入 (a)；唯一例外是那對的寫入**失敗**——這時 `failed > 0`，不 sweep。
  掃描是 keyset 分頁、不跳列，PG 端 T0 前就存在的列一定會被掃到。
- *會刪掉該刪的*。圖上有、PG 沒有（或一端已合併）的共現邊，若是 T0 之前寫的，epoch 不會是本次（rebuild 不會寫它：
  PG 沒有就不會被掃到；一端合併時 `apply_pair` 是刪邊），所以被 sweep。T0 之後才被事件路徑寫的不會被刪，但事件路徑
  只寫 PG 當下有的配對，那條邊在那一刻是有效的；之後若 PG 又歸零，會有另一則事件刪它，漏了就下一次 rebuild 收。
- **為什麼不只看 epoch**：只刪 `epoch ≠ 本次` 會在 (b) 誤刪。**為什麼不只刪 epoch 非 null**：事件路徑寫過、之後
  PG 歸零但刪除事件遺失（KNOWN_GAPS §32）的邊 epoch 是 null，永遠清不掉；那正是 rebuild 要收拾的漂移。
- **時鐘**：比的是圖後端自己的 `timestamp()`，CLI `--rebuild` 與常駐 consumer 是兩個行程，但寫入時間都由同一台 Neo4j 給，
  不受兩個行程主機時鐘差影響。Neo4j `timestamp()` 在同一個查詢內固定；T0 與事件寫入之間若落在同一毫秒，
  `projected_at_ms = T0` 不滿足 `< T0`，不刪（偏向保留）。

**失敗語意**：

| 狀況 | sweep？ | ProjectionState |
|---|---|---|
| 正常完成 | 是 | `completed`；`cooccurrence.sweep = completed` |
| relationship 或共現分頁讀取 `Err`、停止訊號（SIGTERM，job 路徑） | **否** | `failed`、`last_error`；`cooccurrence.sweep = skipped`（若已進共現階段） |
| 共現階段有配對寫入失敗（`failed > 0`） | **否**（會刪掉那對的舊有效邊） | `completed`；`cooccurrence.sweep = skipped`；CLI exit code 非 0 |
| sweep 某批 `Err` | 已刪的批保留（都是過時邊） | `failed` |

`--drop` 行為不變：先 reset、wipe，再跑兩個階段（共現階段 sweep 會是 0）。

**已知限制（推論，未實測）**：「讀 PG → 寫圖」不是原子的。rebuild 在 t1 讀到某對、t3 才寫圖，期間 t2 PG 歸零且事件路徑已刪邊，
rebuild 會把 t1 的值寫回去，而且帶本次 epoch，本次 sweep 不會刪它——要到下一次 rebuild 或下一則該對的事件才收斂。
事件路徑之間本來就有同樣的視窗（M4-3）；sweep 不會讓它變差，也不會修好它。`/ops/graph` 的 `cooccurrence_edges.diff > 0`
在穩定後持續存在時，再跑一次 `--rebuild`。

**指標**：`osint_graph_worker_cooccurrence_swept_total`（sweep 刪除數）、
`osint_graph_worker_cooccurrence_rebuild_failed_total`（rebuild 單對寫入失敗）。
applied／deleted／skipped_* 與事件路徑共用同一組計數器。

**測試**（`crates/graph-worker/src/cooccurrence.rs`，SQLite＋`MockGraphStore`）：
`rebuild_realigns_extra_missing_and_wrong_count_edges`（多一條、少一條、計數錯一條→對齊）、
`rebuild_sweep_keeps_edges_written_by_events_during_rebuild`（rebuild 期間事件寫入、rebuild 沒掃到的邊不被刪）、
`sweep_uses_write_time_not_only_epoch`（epoch = null、T0 前寫、PG 沒有的邊會被刪）、
`interrupted_rebuild_does_not_sweep`、`pair_write_failure_skips_sweep`、`sweep_runs_in_multiple_batches`（batch 2、過時 5 條）、
`rebuild_counts_merged_pairs_as_skipped`。突變驗證（2026-12-08）：把 mock sweep 的時間條件拿掉，
`rebuild_sweep_keeps_edges_written_by_events_during_rebuild` 失敗；把 `failed > 0` 不 sweep 的判斷拿掉，
`pair_write_failure_skips_sweep` 失敗。Neo4j 實作由 conformance `assert_cooccurrence_sweep_and_counts`
（真 Neo4j；批次 2 刪 5 條須為 [2, 2, 1]、本次 epoch 與門檻後事件寫入保留、非共現邊不動）與
`neo4j_rebuild_status_round_trips_cooccurrence_stage` 驗。

測試（`crates/graph-worker/src/cooccurrence.rs`，SQLite＋`MockGraphStore`）：
`applied_edge_has_count_direction_and_v5_id`、`replaying_same_event_is_idempotent`、
`zeroed_pair_deletes_edge_and_missing_edge_delete_is_ok`、`out_of_order_events_converge_to_pg_value`、
`merged_endpoint_is_skipped_and_counted`、`merged_endpoint_removes_previously_projected_edge`、
`missing_endpoint_is_skipped_and_counted`、`invalid_payloads_are_poison_and_do_not_touch_graph`、
`projected_edge_is_hidden_from_readers_but_stored`、`relationship_id_is_stable_v5_golden_value`。
Neo4j adapter 對共現邊的 `delete_edge`（含刪不存在的邊）由 conformance `assert_graph_cooccurrence_excluded`
在真 Neo4j 上驗。

## 設定與連線

Neo4j 連線用 `[storage.graph]` 的 `bolt_uri`／`username`／`password_secret_ref`／`pool_max`，呼叫方式與 `osint-api` 的 `connect_graph` 相同，但是**獨立的一份連線**——不要想辦法共用 core-api 那份。

## 已知限制

1. **Document→Entity 的邊不會進圖**（見上；這是設計，不是還沒做）。
2. **`--rebuild` 不刪多餘節點／relationship 邊**（見上；共現邊有 sweep）。要清幽靈節點必須 `--drop`。
3. **沒有 `graph.sync.completed` 生產者**（見上）。
4. **沒有 DLQ topic**。永久性錯誤寫 PostgreSQL `failed_events`（ADR-008）後提交，`/ops/dlq` 重放；暫時性錯誤原地重試、不放棄（KNOWN_GAPS §32）。錯誤分類若把永久性誤判成暫時性，該 partition 會卡在那一則，需要人工處理（見 OPERATIONS.md「worker 卡在重試」）。
5. **累加沒有樂觀鎖**。同一個投影跑兩個以上 writer 時 `objects_written` 會少算。V0.2 假設一個投影一個 writer。
6. **不在 compose 的 `app` profile 裡**。Operations Center 整合（Step 6）之前用本機 `cargo run`。

## 相關文件

- `docs/developer/events.md`：`relationship.changed`／`cooccurrence.changed` payload 與 partition key
- `docs/developer/cooccurrence.md`：共現計數的來源（cooccurrence-worker）與 M4 進度
- `docs/developer/entity-worker.md`：上游的抽取與 Document→Entity 邊
- `docs/developer/merge.md`：merge／undo 發的 Entity→Entity 事件
- `docs/developer/storage-adapters.md`：`GraphStore`／`wipe`／`:ProjectionState`
