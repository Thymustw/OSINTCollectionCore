# Storage Adapter Developer Guide

This live developer document is expected to evolve with implementation.

Primary specification: 內部架構文件 STORAGE_ARCHITECTURE.md（未隨原始碼公開）。

## Adapter Development Rule

A new adapter must:

1. identify the capability interface(s) it implements
2. implement health
3. define bounded connection/concurrency policy
4. map backend errors to stable storage errors
5. provide migrations/schema handling if applicable
6. pass capability conformance tests
7. expose metrics
8. document security and limitations
9. integrate with Operations Center where applicable

Do not add database-specific code to normal domain services.

## V0.1 crates（Phase 2 storage）

```text
crates/storage-core          capability traits、StorageError、health、conformance
crates/storage-postgres      CanonicalStore + RelationalStore（sqlx 0.9、rustls-ring）
crates/storage-sqlite        EmbeddedStore + RelationalStore（sqlx 0.9 sqlite）
crates/storage-opensearch    SearchStore + EmbeddingProvider（opensearch 2.4.0、rustls-tls；ml-commons `_predict`）
crates/storage-redis         KeyValueStore（redis 1.8.x）
crates/storage-s3            ObjectStore（object_store 0.14.1 aws + reqwest/rustls）
crates/storage-neo4j         GraphStore + ProjectionStore（neo4rs 0.8.0）
```

`GraphStore`／`EmbeddingProvider` trait 與記憶體 mock 在 `storage-core`
（V0.2 Phase 0g）。上層測試仍可注入
`storage_core::mock::{MockGraphStore, MockEmbeddingProvider, MockSearchStore}`；
真實圖投影走 `storage-neo4j`；真實 embedding 走
`storage_opensearch::MlCommonsEmbeddingProvider`。

Domain 只依賴 `storage-core`。具體 adapter 由 bootstrap／composition 注入。

## Capability 對應

| Trait | 實作 crate | 後端 |
|---|---|---|
| `CanonicalStore` | `storage-postgres` | PostgreSQL 17（Core 真實來源） |
| `EmbeddedStore` | `storage-sqlite` | SQLite（本機／App／投影，不是高併發 canonical） |
| `TransactionalStore` | postgres + sqlite | 跨表交易（V0.2 Phase 0e）。見下方「`TransactionalStore`」 |
| `EventOutboxStore` | postgres + sqlite | V0.3 transactional outbox（migration `0020`）。見下方「`EventOutboxStore`」 |
| `ChunkStore` | postgres + sqlite | 段落（ADR-016 D5，migration `0021`）。見下方「`ChunkStore`」 |
| `ChunkEntityStore` | postgres + sqlite | 段落 ↔ 實體對應與實體共現（ADR-016 D9，migration `0022`）。見下方「`ChunkEntityStore`」 |
| `ReferenceListStore` | postgres + sqlite；mock：`storage_core::mock::MockReferenceListStore` | 外部參考名單（ADR-018 M-b，migration `0023`）。見下方「`ReferenceListStore`」 |
| `CanonicalWriteStore` | postgres + sqlite | `TransactionalStore + EventOutboxStore` 的 blanket。給「業務寫入與事件列同一交易」的呼叫端 |
| `RelationalStore` | postgres + sqlite | V0.1 18 張表的 CRUD；`put_*` = upsert；含 `source_network_rules`。V0.2 Phase 0c 另加 migration `0007` 的五張表；Phase 1e 再加 `0008`（`entities.merged_into`、`merge_history.merged_relationships`）；Phase 3 Step 1 再加 `0010`（`embeddings` metadata，`put_embedding` **不是** upsert）與 `0011`（`duplicate_groups.model`）；ADR-012 Step 0 再加 `0012`（`merge_history.auto_approval_audit`）。見 `schema-v0.2.md` |
| `SearchStore` | `storage-opensearch`；mock：`storage_core::mock::MockSearchStore` | OpenSearch 文件索引／查詢（`index`／`bulk_index`／`bulk_upsert_fields`／`query`／`search`／`delete`／`update_fields`／`vector_search`） |
| `ProjectionStore` | `storage-opensearch`、`storage-neo4j` | 投影進度／lag／重建狀態（V0.2 Phase 0f）。見下方「`ProjectionStore`」 |
| `GraphStore` | `storage-neo4j`；mock：`storage_core::mock::MockGraphStore` | 圖寫入／遍歷（V0.2 Phase 0g／Phase 2）。見下方「`GraphStore`」與「`storage-neo4j`」 |
| `CooccurrenceEdgeStore` | `storage-neo4j`；mock：`MockGraphStore` | 共現邊寫入（帶 `rebuild_epoch`／`projected_at_ms`）與過時共現邊分批 sweep（ADR-016 D9 M4-4，`storage_core::graph_projection`）。graph-worker 專用，**不在 `GraphStore` 上** |
| `GraphProjectionCounts` | `storage-neo4j`；mock：`MockGraphStore` | `/ops/graph` 的 `:Entity`／非共現邊／共現邊計數（M4-4） |
| `GraphSourceCounts` | postgres + sqlite | 同一組計數在 canonical 端「應該是多少」（`GRAPH_SOURCE_COUNTS_SQL`，兩個 adapter 共用同一段 SQL；M4-4） |
| `EmbeddingProvider` | `storage-opensearch`（`MlCommonsEmbeddingProvider`）；mock：`storage_core::mock::MockEmbeddingProvider` | 文字→向量（V0.2 Phase 3）。見下方「`EmbeddingProvider`」 |
| `KeyValueStore` | `storage-redis`；mock：`storage_core::mock::MockKeyValueStore` | get/set/set_ex/del/expire。**第一個應用資料用途**是 Stage 5／embedding-worker 共用的向量暫存（`embedding-cache:v1:{content_hash}`，見下方） |
| `ObjectStore` | `storage-s3` | SeaweedFS/S3 put/get/delete/exists |
| `HealthProvider` | 全部 | `health()` |
| `StorageAdapter` | 全部 | `CapabilityDescriptor` |

`insert_raw_evidence` 只插入。同一主鍵再寫必須回 `StorageError::Conflict`，不可變成 update。

### `SearchStore` 的兩條查詢路徑

| 方法 | 型別 | 用途 |
|---|---|---|
| `query()` | `SearchQuery`（原始 `query_string`） | **只給 conformance 與運維臨時查詢**。字串會被原樣交給後端查詢語言，使用者可以用 `欄位名:值`／`*`／`~` 存取任意欄位或做 wildcard DoS |
| `search()` | `StructuredSearch`（後端中立的語法樹 + 過濾 + 排序 + `search_after` + highlight） | **面向使用者的路徑**。任何使用者字串都只可能落在 `QueryExpr::Term`／`Phrase` 的值裡，不可能變成查詢語言的結構 |
| `update_fields()` | index + id + 部分欄位 JSON | OpenSearch `_update`，**不** `doc_as_upsert`。疊加欄位、不覆寫整個 `_source`。給 embedding-worker 事後補寫 `embedding_en` 等向量欄位用——用 `index()` 會把 title／body／entities 清空。文件不存在回 `NotFound`，不憑空建立一份殘缺文件 |
| `bulk_upsert_fields()` | `Vec<SearchDocument>` → `BulkIndexResult` | OpenSearch bulk `"update"` + `doc_as_upsert=true`。跟 `bulk_index` 一樣回逐筆失敗，但**只合併 `body` 裡列出的欄位**，其餘既有欄位維持原樣。給 indexer 用：它本來就要負責建立文件（所以允許 upsert），但不能把 embedding-worker 疊加的向量欄位整份取代掉。跟 `update_fields` 的差異是文件不存在時會建立，而不是回 `NotFound` |
| `vector_search()` | `VectorSearch`（欄位 + 向量 + k + filters） | k-NN 最近鄰。filter 放 knn 子句**內**（lucene engine 的 native filtered knn）；外層 bool post-filter 在 k 很小且最近鄰不符合條件時會回空。呼叫端自己選 `embedding_en`／`embedding_multi`，trait 不做語言判斷。面向使用者的入口：`POST /api/v1/search/semantic`（查詢文字 → embed → k-NN）、`POST /api/v1/search/hybrid`（BM25 + 向量，RRF 融合）、`GET /api/v1/objects/{id}/similar`（文件自己的向量找鄰居） |

`MockSearchStore`（V0.2 Phase 3 Step 3）給 embedding-worker 單元測試用：
`index()`／`bulk_index()` 整份覆寫 `_source`；`bulk_upsert_fields()` 已存在就合併
`body` 的鍵、不存在就整份寫入；`update_fields()` 合併欄位，缺 id 回 `NotFound`。
`set_update_not_found_remaining(n)` 即使文件已在 store 也先回 n 次 NotFound，
用來測 indexer lag 的重試。`vector_search` 是記憶體 brute-force cosine，
不是 HNSW。實作是 `Arc<Mutex<...>>`，可 `Clone` 後從 worker 取出同一份記憶體斷言。

`bulk_index` 與 `bulk_upsert_fields` 都回 `BulkIndexResult { indexed, errors, failures }`。
`failures` 逐筆帶 `id`／`status`／`reason`，`BulkFailure::is_retryable()` 區分暫時性
（429/502/503/504）與永久性（400）。**只回一個 `errors: 3` 沒辦法重試也沒辦法分類**，
呼叫端只能整批重送或整批放棄——那是資料靜默消失的入口。

`bulk_index` 整份取代 `_source`（OpenSearch `"index"` action）。`osint-documents` 從
V0.2 Phase 3 Step 2 起有兩個寫入者，indexer 改走 `bulk_upsert_fields`；新的 SearchStore
adapter 必須通過 `storage_core::conformance::assert_bulk_upsert_preserves_unknown_fields`。

新增 SearchStore adapter 必須通過 `storage_core::conformance::assert_structured_search`
（驗過濾真的過濾、`Not` 真的排除、hit 帶得回 `sort`、`search_after` 真的接續、
`StructuredSearch.normalized` 逐詞配對——原文與正規化文字任一命中即可，不是兩棵樹各自整棵比對）。
呼叫端要先自己建好帶明確 mapping 的 index——建 index 的語法是後端專屬的，
放進 conformance 就等於把 OpenSearch 的 mapping DSL 塞進中立介面。

`source_network_rules`（migration `0002`）經 `put_network_rule`／`list_network_rules` 存取。Hard-deny 驗證在 `connector-sdk`，不在 SQL CHECK。

### Cursor 分頁的 list 方法

`RelationalStore` 上帶 cursor 的 list 方法（`osint-cli` 與 `GET /api/v1/jobs` 用）：

| 方法 | 排序 | 備註 |
|---|---|---|
| `list_sources(after, limit)` | `id DESC` | id 是 UUID v7 → 最新在前 |
| `list_connectors(after, limit)` | `id DESC` | **不等於時間序**，見下方警告 |
| `list_raw_evidence(after, limit)` | `id DESC` | UUID v7 |
| `list_raw_evidence_by_source(source_id, after, limit)` | `id DESC` | 先過濾 `source_id` |
| `list_documents(after, limit)` | `id DESC` | UUID v7 |
| `list_jobs(after, limit)` | `id DESC` | UUID v7 |
| `list_entities(after, limit)` | `id DESC` | **不等於時間序**，Entity 的 id 是 UUID v5 |
| `list_collections(after, limit)` | `id DESC` | UUID v7 |
| `list_events(after, limit)` | `id DESC` | UUID v7（V0.1 沒有寫入者） |
| `list_relationships(after, limit)` | `id DESC` | **不等於時間序**，id 是 UUID v5 |
| `list_jobs_by_status(status, after, limit)` | `id DESC` | 過濾在 SQL 裡做 |
| `list_jobs_by_status_and_type(status, job_type, after, limit)` | `id DESC` | 再依 `job_type` 過濾；`GET /ops/dlq?type=` |

Phase 6b（`GET /api/v1/*` 的過濾參數）新增的四個，語意與上表相同，
差別只在多一個**在 SQL 裡**求值的過濾條件：

| 方法 | 對應的 query | 過濾條件 |
|---|---|---|
| `list_connectors_by_enabled(enabled, after, limit)` | `?enabled=` | `enabled = $n`，`None` 代表不過濾 |
| `list_documents_filtered(object_type, include_duplicates, after, limit)` | `?object_type=`、`?include_duplicates=` | `object_type = $n`；`include_duplicates=false` 時加 `duplicate_of IS NULL` |
| `list_entities_by_type(entity_type, after, limit)` | `?entity_type=` | `entity_type = $n` |
| `list_relationships_by_type(relationship_type, after, limit)` | `?type=` | `relationship_type = $n` |

> ⚠️ **過濾一定要在 SQL 裡做，不可以取回一頁再 filter。** 一頁最多 100 筆，
> 「最近 100 筆剛好全是轉載」會讓 `GET /objects` 回一個空頁——
> 而「沒有文件」與「最近 100 筆都是重複」是完全不同的兩件事。

規則：

- `after` 是 **strictly less than**（`id < after`），所以「用上一頁最後一筆 id 當 cursor」不會重複。
- `limit` 由 adapter 夾在 `1..=100`。**傳更大的值不會報錯，只會靜默回 100 筆**；
  呼叫端要更多筆就得自己翻頁（`osint-cli` 的 `collect_paged!` 就是做這件事）。
- 排序鍵一律是 `id`，不是 `retrieved_at` / `observed_at`：排序鍵與 cursor 必須同一欄，
  否則同一時間戳的多筆在翻頁時會漏掉或重複。

> ⚠️ `list_connectors` 的 `id DESC` 不保證是時間序。
> `POST /api/v1/import` 建立的 connector 用 **UUID v5**（由 source + format 推導以保持冪等），
> 沒有時間戳。只有 source／raw evidence／document／job 的 id 是 UUID v7。

V0.3 migration `0016_v0_3_evidence_collections.sql` 把 `raw_evidence.collection_id`
單欄改成 `raw_evidence_collections` 多對多；`insert_raw_evidence` 現在同時收
`collection_ids`，在同一個交易裡寫證據與關聯。`collection_objects.object_id`
也補上對 `documents(id)` 的 `ON DELETE CASCADE`。`0017_v0_3_collection_objects_object_idx.sql`
再補 `collection_objects_object_id_idx`（`collection_objects (object_id)`）：
PK 前綴是 `collection_id`，刪文件時用 `object_id` 找關聯列走不到 PK。

`0018_v0_3_candidate_natural_key.sql`（2026-10-15）在
`candidates (collection_id, candidate_type, normalized_value) WHERE collection_id IS NOT NULL`
建唯一索引 `uq_candidates_natural_key`。建索引前先合併既有重複：每組保留一筆 survivor
（優先非 `pending`——人工審過的結論不能被合併丟掉——其次 `created_at`、`id` 最小），
其他列的 `candidate_evidence` 改指 survivor 後刪掉。
⚠️ 限制：同一組裡若同時有 `approved` 與 `rejected` 兩筆，只會留下較舊的那筆，另一個人工結論
會隨候選列一起刪掉（證據保留、改指 survivor）。migration 檔頭「人工判斷過的結論不能被合併丟掉」
只對「已審 vs pending」成立。實務上要先有重複候選且兩筆都被審過才會觸發；開發 DB 套用時沒有重複。
（migration 檔本身不改註解：已套用的 migration 改任何字元都會讓 sqlx checksum 對不上。）Postgres 版用 window function，
SQLite 版用相關子查詢（不綁 SQLite 最低版本）。

候選寫入要走 `record_candidate_discovery(candidate, evidence)`，不要直接 `put_candidate`：

| 情況 | 行為 |
|---|---|
| 自然鍵不存在 | 寫入候選（用它自己的 id）＋證據 |
| 自然鍵已存在 | 不改既有候選任何欄位（含 `rejected`／`approved` 狀態），證據改指既有候選後附加 |
| 同一候選上已有一模一樣的證據（object／entity／relationship／raw_evidence／reason 全同） | 不再附加（重跑冪等） |
| `collection_id = NULL` | 不查重，等同 `put_candidate` + `put_candidate_evidence` |

併發：候選本身靠 `INSERT … ON CONFLICT DO NOTHING` 不會撞唯一索引；證據表沒有內容唯一約束，所以 Postgres 實作在查證據前先 `SELECT … FOR UPDATE` 鎖住候選列，兩個 worker 同時重跑同一實體時證據寫入會排隊，不會各寫一列。競態只出現在「候選已存在」時（候選新建那條路已被唯一索引排隊）；2026-10-15 實測拿掉鎖後 `postgres_candidate_discovery_concurrent_writers_do_not_duplicate_evidence` 連 3 次都在第 1 輪失敗，加回後 3 次通過。SQLite 不需要（前面的 INSERT 已取得整庫寫鎖）。

整段在同一個交易裡；回 `CandidateDiscoveryOutcome { candidate_id, created, evidence_added }`。
直接用 `put_candidate` 寫同自然鍵、不同 id 會撞唯一索引回 `Conflict`。
conformance：`assert_candidate_natural_key`；併發（只有 Postgres 呼叫）：`assert_candidate_discovery_concurrent`。

Collection 的三個關聯反查（`GET /api/v1/collections/{id}` 用，只夾 `limit`、不帶 cursor）：

| 方法 | 排序 | 來源表 |
|---|---|---|
| `list_collection_sources(collection_id, limit)` | `source_id ASC` | `collection_sources` |
| `list_collection_connectors(collection_id, limit)` | `connector_id ASC` | `collection_connectors` |
| `list_collection_objects(collection_id, limit)` | `object_id ASC` | `collection_objects` |
| `list_collections_by_source(source_id, limit)` | `collection_id ASC` | `collection_sources` 反查 |
| `list_collections_by_connector(connector_id, limit)` | `collection_id ASC` | `collection_connectors` 反查 |
| `list_collections_by_raw_evidence(raw_evidence_id, limit)` | `collection_id ASC` | `raw_evidence_collections` |
| `unlink_collection_source` / `unlink_collection_connector` | — | 回 `bool`：有刪到列為 true |

批次寫入（2026-10-15 加入）：

| 方法 | 契約 |
|---|---|
| `link_collection_members(collection_id, source_ids, connector_ids)` | 整批**同一個交易**。任一筆撞 FK → `ConstraintViolation`、整批回滾（同批合法的也不掛）。已掛上／重複 id 不算錯 |
| `create_collection_with_members(collection, source_ids, connector_ids)` | `put_collection` + 上面那個，**同一個交易**。關聯失敗時集合本身也不留下 |

core-api 拿到的是 `dyn RelationalStore`（沒有 `TransactionalStore`），所以交易包在 adapter 裡，
做法同 `insert_raw_evidence`：handle 已綁交易就直接寫，否則自己 `begin` 一條。
`POST /collections`、`POST /collections/{id}/sources`、`POST /collections/{id}/connectors`
都走這兩個方法；逐筆 `link_collection_source` 只剩測試與單筆用途。
conformance：`assert_collection_member_links_atomic`。

`GET /api/v1/raw/{id}` 把 `list_collections_by_raw_evidence(..., LINK_PAGE)` 的結果掛上
`collection_ids`；滿 100 筆時 `collection_ids_truncated` 為 true。寫入端
`POST /collections` 的 `source_ids`／`connector_ids` 一次最多 100 筆
（`MAX_LINKS_PER_REQUEST`）；每個來源／連接器最多屬於 50 個集合
（`MAX_COLLECTIONS_PER_SOURCE`／`MAX_COLLECTIONS_PER_CONNECTOR`），超過 422。
這樣 collector／匯入／normalizer 用 `limit=100` 讀得到完整清單。

SPEC §7 的 Relations 在 Phase 6b 之前只寫得進去、讀不出來（只有 `link_*` 沒有
`list_*`），`GET /collections/{id}` 會永遠回空清單而且不會有任何錯誤。

非分頁的 `list_enabled_connectors()`（collector 排程用，只回 `enabled = true`）與
`list_provenance_by_raw_evidence(raw_evidence_id)`／`list_provenance_by_subject(subject_id)`
（依 `timestamp, id` 升序）維持一次取回全部。

### Entity／Relationship 的反查（Phase 4b）

只夾 `limit`（1..=100）、不帶 cursor，語意同 `list_duplicate_groups_by_canonical`：

| 方法 | 排序 | 用途 |
|---|---|---|
| `find_entity_by_normalized_name(entity_type, normalized_name)` | — | entity-worker 重用既有 Entity 的**唯一**依據 |
| `list_relationships_by_object(object_id, limit)` | `id DESC` | source 端**或** target 端命中都算 |
| `list_relationship_evidence(relationship_id, limit)` | `created_at, id` 升序 | SPEC §12「任何 relationship 必須能回查 evidence」的落地點 |
| `list_entity_extractions_by_object(object_id, limit)` | `id ASC` | 冪等檢查、`documents show` |
| `list_entity_extractions_by_entity(entity_id, limit)` | `id ASC` | `entities show` |

`find_entity_by_normalized_name` 是**完全相等**比對，不折疊大小寫——折疊放進 SQL 會讓查詢
走不到 `idx_entities_natural_key`，而且兩個 backend 的 collation 規則不同，
等於在 PG 與 SQLite 上有兩種語意。正規化是呼叫端的責任。

`list_relationships_by_object` 刻意合成一個方法而不是 `by_source` / `by_target`：
Acceptance E 要從 Entity 往回走（Entity 是 target），CLI 要從 Document 往下走（Document 是
source），拆兩個只會讓每個呼叫端各查一次再自己合併去重。

SQLite 的 `list_relationship_evidence` 依 `created_at` TEXT 排序。本 schema 寫入時一律是
RFC 3339 `Z`（見 `rfc3339()`），同一 UTC 位移下字典序等同時間序，與 PG 的 `TIMESTAMPTZ` 一致。

## Migrations

```text
migrations/postgres/   Core canonical（sqlx migrate；adapter 也可 `PostgresCanonicalStore::migrate`）
migrations/sqlite/     Embedded / App / projection（`SqliteEmbeddedStore::migrate`）
```

SQLite schema 語意對齊 PostgreSQL，但不共用同一份 SQL（無 JSONB / TIMESTAMPTZ）。見 `docs/developer/schema-v0.1.md`；V0.2 的 `0007`（Entity Resolution + `failed_events`）、`0008`（Entity Merge 欄位）與 `0009`（`entity_identifiers.normalized_value` 單欄索引）見 `docs/developer/schema-v0.2.md`。`0021`（`document_chunks`）見下方「`ChunkStore`」；`0022`（`chunk_entities` 等四張共現表）見下方「`ChunkEntityStore`」；`0023`（`reference_lists` 等四張名單表）見下方「`ReferenceListStore`」。

## `RelationalStore` 的 V0.2 方法（Phase 0c）

`traits.rs` 裡以 `// ===== V0.2 =====` 分隔。表在 migration `0007`；`entities.merged_into` 與 `merge_history.merged_relationships` 在 `0008`；
`idx_entity_identifiers_normalized_value` 在 `0009`。
`merge_history.auto_approval_audit` 在 `0012`（ADR-012 Step 0）。
`crates/resolver`（Phase 1c）掃描式聚合會呼叫 `get_entity`、
`find_entity_by_normalized_name`、`list_entity_aliases_by_entity`、
`find_entity_aliases_by_text`、`list_relationships_by_object`、
`list_entity_identifiers_by_entity`、`find_entity_identifiers_by_normalized_value`、
`upsert_resolution_candidate`，以及 `EmbeddingProvider`／`GraphStore`。
`entity_identifiers` 的寫入衝突路徑仍由 entity-worker 呼叫
`find_entity_identifier_owner`／`upsert_resolution_candidate`。
`crates/merge` 會在交易裡呼叫 `list_*`／`put_*`／`delete_relationship`／
`update_pending_resolution_candidates_for_pair`／`put_merge_history`（見 `docs/developer/merge.md`）。
DLQ 重放仍沒有生產呼叫端。graph-worker（`osint-graph-worker`）是 `GraphStore` 的生產寫入端：訂 `relationship.changed`，只投影 Entity→Entity 的邊；另訂 `cooccurrence.changed` 寫／刪共現邊（M4-3）。

| 方法 | 排序／契約 |
|---|---|
| `put_entity_alias` / `get_entity_alias` | 依主鍵 upsert |
| `list_entity_aliases_by_entity(entity_id, limit)` | `id ASC`，`limit` 1..=100 |
| `find_entity_aliases_by_text(alias, limit)` | 精確比對 alias 文字，`id ASC`，`limit` 1..=100。resolver 反查「這個名字目前掛在哪些 Entity」 |
| `put_entity_identifier` / `get_entity_identifier` | 依主鍵 upsert；`(namespace, normalized_value)` UNIQUE |
| `list_entity_identifiers_by_entity(entity_id, limit)` | `id ASC`，`limit` 1..=100 |
| `find_entity_identifier_owner(namespace, normalized_value)` | 自然鍵反查既有 owner，最多一筆。entity-worker 寫入衝突時用它找既有 owner |
| `find_entity_identifiers_by_normalized_value(normalized_value, limit)` | **不限 namespace**，`id ASC`，`limit` 1..=100。`check_account_handle` 找「同一個 handle 出現在不同平台」 |
| `put_resolution_candidate` / `get_resolution_candidate` | 依主鍵 upsert；CHECK `a < b` + UNIQUE `(a, b, method)`。**生產寫入不用這支**（換 id 重寫會撞 UNIQUE），只給 fixture |
| `upsert_resolution_candidate(c) -> ResolutionCandidate` | 依自然鍵 `(a, b, method)` upsert（ADR-018 M-a），**回傳實際存下來的那一列**。既有列 pending → 只更新 `score`／`evidence`，`id`／`status`／`created_at`／`reviewed_at` 保留；既有列已處理（confirmed／rejected／auto_confirmed）→ 完全不動。PG／SQLite 都是 `ON CONFLICT (a,b,method) DO UPDATE … WHERE status = 'pending' RETURNING *`，零列時再 SELECT 既有列。表上沒有 `updated_at`，不記刷新時間 |
| `list_resolution_candidates(status, method, after, limit)` | `id DESC`，cursor；`status`／`method`（精確比對）**在 SQL 裡**過濾，`None` = 不過濾。全域待審佇列 `GET /resolution-candidates` 用 |
| `list_resolution_candidates_by_entity(entity_id, status, after, limit)` | `id DESC`，cursor；`entity_a_id` **或** `entity_b_id` 命中都算；`status` 在 SQL 裡過濾 |
| `update_resolution_candidate_status(id, status, reviewed_at)` | 無條件更新 `status` 與 `reviewed_at`；回 `true`／`false`（比照 `mark_replayed`）。ADR-018 M-a 之後沒有生產呼叫端 |
| `update_resolution_candidate_status_if(id, expected, status, reviewed_at)` | compare-and-set：只有目前 `status == expected` 才改；`false` = 不存在或狀態不符。人工 approve／reject 用它，兩人同時審只有一個成功 |
| `update_pending_resolution_candidates_for_pair(a, b, status, reviewed_at) -> u64` | 一對 Entity 間所有 **pending** 候選（不論 method）改成 `status`，`a`／`b` 順序不拘（adapter 自己排序）。merge 在交易內呼叫：人工 → confirmed、自動 → auto_confirmed |
| `put_merge_history` / `get_merge_history` | 依主鍵 upsert；含 `auto_approval_audit`（`NULL` = 人工 merge） |
| `list_merge_history_by_entity(entity_id, limit)` | `id DESC`；`survivor_id` **或** `merged_id` 命中都算 |
| `put_failed_event(event) -> FailedEvent` | 自然鍵 `(topic, partition, offset)` upsert，**回傳實際存下來的那一列** |
| `get_failed_event` / `list_failed_events(after, limit)` | `id DESC`，cursor；**含已重放的列** |
| `mark_replayed(id, replayed_at)` | `replayed_at` 由呼叫端傳入，不由 adapter 取 `now()` |

三個「做錯了不會報錯」的地方，conformance 都有反向斷言：

- **`put_entity_identifier` 撞唯一鍵回 `Conflict` 是訊號，不是雜訊。**
  兩個 Entity 宣稱同一個識別碼時，寫入端應該去建 resolution candidate；
  吞掉的話識別碼會少記一筆而且毫無跡象。
- **`put_resolution_candidate` 的兩個約束錯誤型別不同**：CHECK（`a < b`）違反是
  `ConstraintViolation`，UNIQUE `(a, b, method)` 違反是 `Conflict`。
  呼叫端先用 `ResolutionCandidate::ordered_pair` 排序。
- **`upsert_resolution_candidate` 不能把已處理的候選打回 pending，也不能換 id。**
  conformance（`assert_resolution_candidate_upsert`）斷言：同一對同一 method 寫兩次 → 一列、
  score 更新、id／created_at 不變；Rejected 後再寫 → 完全不變；不同 method → 兩列；
  反向傳入 → `ConstraintViolation`（不自動排序）。2026-12-08 突變驗證：把 PG 改回
  `ON CONFLICT (id)` 後 conformance 在第二次 upsert 報 Conflict 失敗。
- **`put_failed_event` 回傳的 `id` 可能不是你傳進去那個。** 自然鍵是座標不是 `id`，
  衝突時 `attempt_count` 由資料庫 +1、`id`／`first_seen` 保留既有列。
  若只回 `()`，呼叫端會拿自己產生的 id 去查而永遠查不到——表面上看起來就只是
  「DLQ 裡沒有這筆」，正是 ADR-008 要避免的靜默損失。
  傳 `replayed_at: None` 會**清掉**先前的重放時間（重放後又失敗 = 還沒修好）。

`list_merge_history_by_entity` **照樣回傳已撤銷的 merge**（`undone_at` 非 NULL）。
它是歷史的一部分，過濾掉等於違反 SPEC_V0.2 Acceptance C；要不要顯示由呼叫端決定。

## Conformance

契約測試寫在 `storage-core::conformance`，由各 adapter 的 `tests/conformance.rs` 呼叫，打**真實本機 Docker**，不用 mock。

- 關聯式：插入 UUID v7 列，**不 TRUNCATE** 共用 Postgres。
- SQLite：`var/osint-conformance-<nanos>.sqlite`，測完刪檔。
- OpenSearch ProjectionStore：`assert_projection_store_contract`，狀態 index 用
  per-run 名稱 `osint-core-conformance-state-<uuid>`（**不可**用正式的
  `osint-projection-state`——這一支會 `reset_projection`，跑在正式那個上等於把真的
  indexer 進度清掉），測完整個刪除。
- OpenSearch：index 名 `osint-core-conformance-<uuid>`；`assert_opensearch_identity`（拒絕 Elasticsearch tagline `You Know, for Search`）是唯一的環境無關身分驗證。`verify_not_opencti_search`（函式名稱裡的 `opencti` 反映了原始撰寫時的本機衝突對象，函式名稱本身沒有改）只在本機 `.env` 設了 `OSINT_STRICT_PORT_ISOLATION=1` 時才額外擋埠 9200——這是本機專屬防線，不是通則，CI 等其他環境不會擋。ADR-005 的決策：該 port-isolation guard 原本被寫死為無條件規則，結果第一次 CI run 就失敗（CI 沒有那個本機衝突，`docker/docker-compose.yml` 正確地把 OpenSearch 綁在 9200，卻被 hard-coded 規則拒絕）；決策是把 hard rejection 改成由 `OSINT_STRICT_PORT_ISOLATION=1` opt-in，並改以 `assert_opensearch_identity` 驗實際遠端身分（環境無關），而非用 port 號推斷。
- S3：key prefix `conformance/<uuid>`；`verify_not_opencti_s3`（函式名稱同上，反映本機原始衝突對象）目前只驗 URL 格式。SeaweedFS 改用 8333 後沒有已知埠衝突可擋，舊的「嚴格模式擋 9000」已拿掉（見 ADR-015）。SeaweedFS 的 `GET /status` 同樣不驗證身分——「沒有等同 OpenSearch 的身分驗證 API」這句話延續成立。可 `ensure_bucket`（`object_store` 本身沒有 CreateBucket，adapter 用同一套 rustls HTTP client 簽 SigV4 打標準 S3 `PUT /{bucket}`），不清空既有物件。測試另外用 `delete_empty_bucket`（同樣是 SigV4 `DELETE /{bucket}`）清掉為驗證新建而建的空 bucket。**SeaweedFS 4.48 錯誤字串已對著真實容器驗證（2026-09-29）**：`cargo test -p storage-s3` 兩條 conformance 都過（含 `ensure_bucket` 對缺失 bucket 的路徑，以及 round-trip 的缺失 object）。另外用 SigV4 打同一組端點，回應原文是：
  - 缺失 bucket `GET /{bucket}` → HTTP 404，`<Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message>`
  - 缺失 object `GET /{bucket}/{key}` → HTTP 404，`<Code>NoSuchKey</Code><Message>The specified key does not exist.</Message>`
  - 未簽名請求 → HTTP 403 `<Code>AccessDenied</Code>`（沒有 anonymous identity）
  `object_store` 0.14.1 會把 HTTP 404 映成 `ObjectStoreError::NotFound`，`is_missing_bucket` / `is_missing_object` 的第一臂就會命中；字串比對（`NoSuchBucket` / `The specified bucket does not exist` / `NoSuchKey`）與 SeaweedFS 原文也一致。matcher **沒有改**。
- Redis：key prefix `osint-core-conformance:`；TTL 用毫秒（PSETEX / PEXPIRE）。
- Neo4j／Mock 共現邊排除：`assert_graph_cooccurrence_excluded`（見「共現邊在讀取端看不到」）。
- Neo4j GraphStore：`assert_graph_store_contract`，節點／邊用 per-run UUID，測完
  `delete_node`（`DETACH DELETE`）清掉。**不 DROP constraint**。
  `GRAPH_MAX_HOPS` 是 adapter 硬上限 10；`KNOWN_RELATIONSHIP_TYPES` 是建
  relationship uniqueness 的那 13 種。ProjectionStore 用 per-run 名稱
  `osint-conformance-graph-<uuid>`，測完 `reset_projection`（只刪
  `:ProjectionState` 那一點）。
  ⚠️ **例外：`wipe()` 那段斷言不是 per-run 隔離的。** `GraphStore::wipe`
  刪的是**整個資料庫**所有 `:Entity`（`MATCH (n:Entity) DETACH DELETE n`），
  跟上面「用 per-run UUID、只清自己建立的節點」的慣例不同——這是它本來的
  設計目的（給 `graph-worker --rebuild --drop` 用），沒辦法做成 per-run 隔離。
  **對本機共用 Neo4j 跑 `cargo test -p storage-neo4j` 會把
  `osint-graph-worker --rebuild` 投影出來的真實資料一起清空**（2026-09-13
  實測：1482 個 `:Entity` 節點變成 0）。不是資料遺失（PostgreSQL 才是
  canonical truth），但跑完如果需要圖投影，記得重新
  `cargo run -p graph-worker --bin osint-graph-worker -- --rebuild`。

跑測試前：

```bash
cp .env.example .env   # 若還沒有
# 本機常見情境：9200 可能被其他本機服務占用。OpenSearch 必須改成偏移埠：
# OPENSEARCH_URL=http://127.0.0.1:19200
# S3_ENDPOINT=http://127.0.0.1:8333
make compose-up
make migrate-postgres
cargo test --workspace --all-targets -- --nocapture
```

`config/default.toml` 的 OpenSearch canonical 埠仍是 9200、物件儲存已是 8333。conformance 讀 `.env`；OpenSearch 的埠號閘門只在本機開了 `OSINT_STRICT_PORT_ISOLATION=1` 時才會拒絕連到 9200 上的其他服務，其他環境（CI 等）不受影響。SeaweedFS 目前不擋任何埠。

## TLS / 依賴約束

- sqlx：`runtime-tokio` + `tls-rustls-ring`，不開 native-tls。
- OpenSearch client：`rustls-tls`。
- object_store：`default-features = false` + `aws`。`aws` 會開 `reqwest/rustls` 與 `aws-lc-rs`，不開 native-tls。crate 預設的 `fs` feature 關掉，因為我們只接 S3 相容後端。
- redis：`1.8.2`（caret，允許 1.x 小版更新，實際版本由 Cargo.lock 固定）。2026-11-16 從精確 `=1.2.2` 解除：當初釘版是因 `1.3+` 要 Rust 1.88、超過當時 MSRV 1.87；MSRV 升到 1.100 後理由不再成立。1.2.2 → 1.8.2 不需改程式（`clippy -D warnings` 通過、`redis_kv_conformance` 對本機 Redis 通過、`osint-cli health` 回 PING PONG）。**不再精確釘版**：Cargo.lock 已固定實際版本，精確釘版只會擋住小版的安全修正。2.0 目前只有 rc，主版號升級另外評估。
- rdkafka：`cmake-build` + `libz`，不開 `ssl-vendored`（見 `docs/developer/events.md`）。

## `storage-postgres` 也實作 core-security 的兩個能力介面（Phase 6a）

`crates/storage-postgres/src/security.rs` 提供 `PostgresAuditLog`（實作
`core_security::AuditLog`）與 `PostgresApiTokenStore`（實作 `ApiTokenStore`），
表是 migration 0006 的 `audit_log` 與 `api_tokens`。

這與「capability interface → concrete adapter」是同一個形狀，只是能力介面定義在
`core-security` 而不是 `storage-core`。相依方向是 `storage-postgres → core-security`，
**`core-security` 不相依任何 storage crate**，這條不能破壞——它被 `connector-sdk`、
`collector`、`osint-cli` 等不碰資料庫的 crate 相依。完整取捨見該檔的模組註解與
`docs/developer/security.md`。

兩個 adapter 共用 `PostgresCanonicalStore` 的連線池（`PostgresAuditLog::new(&store)`），
不另開池——共用工作站上多一個池只是多一份連線配額（`CLAUDE.md` §7）。

## `RelationalStore` 的 list 方法（Phase 6a 補齊四個）

`list_collections`、`list_events`、`list_relationships`、`list_jobs_by_status`
的語意、排序與 cursor 契約見 `docs/developer/schema-v0.1.md`。
三件事對兩個 backend 都成立：

- cursor 是**嚴格小於** `after`，排序鍵與 cursor 必須是同一欄。
- `limit` 由 adapter 夾在 1..=100，傳 0 會被夾成 1（**不可**變成無界查詢）。
- 有過濾條件的（`list_jobs_by_status`）**過濾在 SQL 裡做**，不是取回來再 filter。

conformance（`storage-core::conformance::assert_relational_round_trip`）對這三點都有斷言，
新增 backend 時照樣會被驗到。

## `update_connector_run_state`（collector 執行狀態，2026-10-28 步驟 1）

collector 標記 running／成功／失敗、以及 `RelationalCheckpointStore::save`，
**不能**走 `put_connector`。`put_connector` 是 17 欄 upsert：operator 在收集期間
`PATCH /api/v1/connectors/{id}` 改 `enabled`／`schedule`／`configuration`，
collector 稍後把記憶體裡的舊列寫回，會把 PATCH 蓋掉。

API PATCH、匯入、STIX 建立 connector 仍走 `put_connector`——那些本來就是整列編輯。

### 契約

```text
update_connector_run_state(id, &ConnectorRunStateUpdate) -> Result<bool>
```

只動執行狀態：`status`、`last_run`、`last_success`、`error_count`、`checkpoint`。
每個欄位都能表達「不改」：

| 欄位 | 不改 | 寫入 |
|---|---|---|
| `status`／`error_count` | `None` | `Some(...)` |
| `last_run`／`last_success` | `None` | `Some(ts)`。沒有「清成 SQL NULL」的路徑；collector 從來不會清這兩個欄位 |
| `checkpoint` | `CheckpointUpdate::Unchanged` | `Replace(object)` 整包替換；`Merge(object)` 合併頂層鍵 |

回傳比照 `update_candidate_status`：改到一列 → `Ok(true)`；id 不存在 → `Ok(false)`，
**不新建列**。`Replace`／`Merge` 的值不是 JSON 物件 → `ConstraintViolation`。

生產 adapter（postgres／sqlite）必須是**單一** `UPDATE ... WHERE id`，只 SET 有給值的欄位，
交易中走 `self.conn()`。trait 預設實作是 `get_connector` + 改欄位 + `put_connector`，
**沒有部分更新的保證**，只給 resolver 的 MemoryStore 這類測試替身用。

### checkpoint：為什麼同時提供 Replace 與 Merge

operator PATCH 不會被蓋掉，靠的是「執行狀態欄位的部分 UPDATE」，不是靠 Merge。
就算 `Replace` 整包 checkpoint，`enabled`／`schedule` 也不會動。

Merge 仍然要有：`mark_failure` 只寫 `last_error`、`save` 只寫 HTTP 快取四鍵
（etag／last_modified／last_retrieved_at／content_sha256）、成功時只寫
`last_raw_evidence_id`。若每次都先 SELECT 再整包寫回，兩個 collector 交錯時會丟掉
對方剛寫的頂層鍵。Merge 在單一 `UPDATE` 裡完成，不另外 SELECT。

| 後端 | Merge | JSON `null` |
|---|---|---|
| PostgreSQL | `jsonb \|\|` | 把該鍵設成 `null` |
| SQLite | `json_patch` | **刪掉**該鍵 |
| 記憶體預設／`merge_json_objects` | 對齊 PostgreSQL `\|\|` | 寫入 `null` |

對 `serde` 的 `Option` 欄位，鍵是 `null` 與鍵不存在都是 `None`。呼叫端不要依賴
「鍵還在、值是 null」。

### conformance

`storage_core::conformance::assert_connector_run_state_partial_update`：

1. 建 source + connector（`enabled=true`、既有 schedule／checkpoint／last_run）
2. `put_connector` 把 `enabled` 改 false、換 schedule（模擬 PATCH）
3. `update_connector_run_state` 只改 `status`／`error_count`
4. 讀回：`enabled` 仍 false、schedule 是新值、執行狀態是新值；沒給的欄位不變
5. `Merge { last_error }` 保留既有 `etag`
6. 不存在的 id 回 `false`，不新建列

adapter 測試：

- `postgres_connector_run_state_partial_update_does_not_clobber_patch`
- `sqlite_connector_run_state_partial_update_does_not_clobber_patch`

## `purge_jobs`／`count_purgeable_jobs`（jobs 保留期限，2026-10-28 步驟 3）

終態 collect job 的批次刪除。單次 `purge_jobs` 只刪一批（`<= filter.limit`），
迴圈與批次間 sleep 由 `core_jobs::JobRetention` 負責，adapter 不做無界 DELETE。

```text
purge_jobs(&JobPurgeFilter) -> Result<u64>
count_purgeable_jobs(&JobPurgeFilter) -> Result<u64>
```

`JobPurgeFilter`：`job_type`、`statuses`、`older_than`（對 `completed_at`）、`limit`。
時間欄位是 `completed_at` 不是 `created_at`；`completed_at IS NULL` 的列不會被選中。
`count_purgeable_jobs` **忽略 limit**（dry-run 要看全部）。

驗證在 storage-core：`validate()`（purge）／`validate_scope()`（count）。
非終態、空 statuses、空 job_type、limit 超出 1..=100000 → `ConstraintViolation`。
postgres／sqlite 都先呼叫，不能只靠呼叫端自律。trait 預設先 validate 再回
`UnsupportedCapability`（resolver MemoryStore 不必覆寫）。

SQL 形狀：`DELETE FROM jobs WHERE id IN (SELECT id FROM jobs WHERE type=$1 AND status=ANY(...) AND completed_at IS NOT NULL AND completed_at < $n ORDER BY completed_at LIMIT $n)`。
SQLite 用 `json_each` 模擬 `ANY`。索引 `idx_jobs_retention`（`type, status, completed_at`）
在 migration `0019_v0_3_jobs_retention_idx.sql`。postgres 檔第一行必須是 `-- no-transaction`，
語句是 `CREATE INDEX CONCURRENTLY IF NOT EXISTS`；失敗留下 INVALID index 時用
`DROP INDEX CONCURRENTLY IF EXISTS idx_jobs_retention` 後重跑。

conformance：`storage_core::conformance::assert_jobs_purge`。測試列的
`completed_at` 用 2020-01-01、cutoff 2020-06-01，避免誤刪共用開發 DB 的 leftover collect job。

adapter 測試：

- `postgres_jobs_purge`
- `sqlite_jobs_purge`

## `reclaim_orphan_jobs`（job worker 啟動回收，2026-11-18）

```text
reclaim_orphan_jobs(job_types: &[&str], now) -> Result<u64>
```

- `jobs.type IN job_types AND status='running'` → `failed`，設 `completed_at=now`、`error`＝`RECLAIM_ORPHAN_JOB_ERROR`。
  其他類型的 running、指定類型的 queued／completed 都不動；`job_types` 為空回 0、不動任何列。
- 給 graph-worker（`graph_rebuild`）／stix-worker（`stix_import`、`stix_export`）／discovery-worker（`discovery_run`）
  **開始消費前**呼叫（經 `JobService::reclaim_orphans`）。**單一副本前提**同下節。不需要 migration。
- postgres 用 `= ANY($4::text[])`，sqlite 用 `IN (SELECT value FROM json_each(?4))`，都不拼 SQL 字串。
- conformance：`storage_core::conformance::assert_reclaim_orphan_jobs`（postgres 跑在 `TestDatabase` 裡，全表 UPDATE 不會碰開發 DB）。

## `reclaim_orphan_collect_runs`（collector 啟動回收，2026-10-28 步驟 4）

把上次非正常結束留下的 collect 工作收回來。**不需要 migration**。

```text
reclaim_orphan_collect_runs(now) -> Result<(jobs_reclaimed, connectors_reclaimed)>
```

- 所有 `jobs.type='collect' AND status='running'` → `failed`，設 `completed_at=now`、
  `error`＝`RECLAIM_ORPHAN_COLLECT_JOB_ERROR`（「collector 非正常結束（啟動回收）」）。
  用 Failed 不是 Cancelled：被 SIGKILL 時不知道寫到哪一步，Failed 才能出現在 `/ops/dlq`。
  `completed_at` 必須設，步驟 3 的保留期限靠它。
- 所有 `connectors.status='running'` → `idle`。不碰 `error_count`、checkpoint、
  enabled——被中斷不是來源的錯，不該觸發退避。
- **單一副本前提**：會收回**所有** running collect job／running connector。
  多副本會誤收別的副本正在跑的工作，屆時要改成 lease。compose 目前 collector 就是單一副本。
- trait 預設回 `UnsupportedCapability`。postgres／sqlite 覆寫。兩次 UPDATE 不包交易（各自冪等）。

conformance：`storage_core::conformance::assert_reclaim_orphan_collect_runs`。
斷言只針對本次建立的 id；共用開發 Postgres 可能有上次 `docker stop` 留下的
running collect job／connector，回傳計數可以 > 1。

adapter 測試：

- `postgres_reclaim_orphan_collect_runs_marks_failed_and_idle`
- `sqlite_reclaim_orphan_collect_runs_marks_failed_and_idle`

## `TransactionalStore`（V0.2 Phase 0e）

```rust
let tx = store.begin().await?;          // Box<dyn Transaction>
let db = tx.store();                    // &dyn RelationalStore，綁在這條交易上
db.put_entity(&survivor).await?;
db.put_merge_history(&history).await?;
tx.commit().await?;                     // 不 commit 就 drop → 回滾
```

實作與匯出型別：

```text
storage_core::{TransactionalStore, Transaction}   ← 介面
storage_postgres::PostgresTransaction             ← begin() 的具體型別
storage_sqlite::SqliteTransaction
```

PostgreSQL 與 SQLite 都實作。**存在的理由是 V0.2 Entity Merge**（SPEC §7）：
merge 橫跨 `entities`／`entity_aliases`／`entity_identifiers`／`relationships`／
`merge_history` 五張表，沒有交易就沒辦法保證 repoint 是原子的——
「合併到一半」不會有任何錯誤訊息提到它。

### 兩個介面設計取捨（都刻意）

| 決定 | 為什麼不選另一邊 |
|---|---|
| `begin()` 回 `Box<dyn Transaction>`，不是 `type Tx` | 關聯型別會讓 `TransactionalStore` 失去 object safety：服務只能寫 `Arc<dyn TransactionalStore<Tx = PostgresTransaction>>`，一寫就綁死後端 |
| `Transaction::store() -> &dyn RelationalStore`，不是 `Transaction: RelationalStore` | 繼承的話每個 adapter 要**再寫一份 80 個方法**的 SQL。交易 handle 內部持有同一個 store 型別（只把執行對象從連線池換成交易連線），交易內外用的是**同一份 SQL**，結構上不可能分岔 |

實作方式：adapter 內部有一個 `PgConn` / `SqliteConn` enum（`Pooled` 或 `Tx`），
`conn()` 決定這次查詢跑在哪條連線上。`RelationalStore` 的實作完全不知道自己在不在交易裡。

### 行為契約（`assert_transactional_contract` 會驗）

- `commit` 之後三張表的寫入都在
- `rollback` 之後全部不在
- **沒 commit 就 drop 也會回滾**（sqlx `Transaction::drop` 排一個 ROLLBACK）
- 交易內某一步失敗（例如撞 unique）→ 回 `Conflict`，回滾後**先前的寫入也不留**
- commit 之前，交易外讀不到交易內的寫入

### 交易 handle 上的 capability

| 方法 | 回傳 | 加入時間 |
|---|---|---|
| `Transaction::store()` | `&dyn RelationalStore` | V0.2 Phase 0e |
| `Transaction::outbox()` | `&dyn EventOutboxStore` | V0.3（見下方 `EventOutboxStore`） |
| `Transaction::chunk_entities()` | `&dyn ChunkEntityStore` | ADR-016 D9 M4-2（2026-12-08） |

三者是**同一條交易連線**。`chunk_entities()` 的用途是讓 `replace_document_mapping` 與
`cooccurrence.changed` 的 `enqueue_outbox` 一起成功或一起回滾（cooccurrence-worker，見
`docs/developer/cooccurrence.md`）。走這個 handle 時 adapter 不再自開交易：PostgreSQL 不再
`pool.begin()`，SQLite 不再自己 `BEGIN IMMEDIATE`，寫入直接落在外部交易上。

**SQLite `begin()` 用 `BEGIN IMMEDIATE`（2026-12-08 起）。** 原本是 sqlx 預設的 deferred 交易。
deferred 交易「先讀後寫」（`replace_document_mapping` 先讀舊配對再寫）在 WAL 多連線下，升級寫鎖時
若別的連線已經 commit 過會**立刻**回 SQLITE_BUSY（code 5）——`busy_timeout` 不涵蓋這種 snapshot
升級失敗。實測：`assert_chunk_entity_concurrent_in_tx`（3 個 writer）在 deferred 下 3/3 次約 0.4 秒就回
`database is locked`；改 IMMEDIATE 後 3/3 通過，`storage-sqlite`＋`merge` 全部測試也通過。
代價：交易一開就握寫鎖（不是第一次寫才拿），其他寫入者排隊時間從「第一次寫入」提前到 `begin()`；
這個 trait 的交易本來就是為了多筆寫入，唯讀路徑不開交易，所以不影響讀取。

conformance：`assert_chunk_entity_transactional`（drop 不 commit → 對應與 outbox 都不存在；commit →
都存在、payload 帶 delta 的配對；交易內 clear 後 rollback → 計數不變）與
`assert_chunk_entity_concurrent_in_tx`（同 `assert_chunk_entity_concurrent`，但每次寫入走
`begin → tx.chunk_entities() → tx.outbox() → commit`）。兩個都需要 `test-support` feature。

### 已知限制

- **不支援巢狀交易**：在交易 handle 上再 `begin()` 回
  `StorageError::UnsupportedCapability { capability: "nested_transaction" }`。
  sqlx 能用 SAVEPOINT 疊，但「內層 rollback 之後外層還能不能繼續」的語意要呼叫端決定，
  讓它看起來能用而語意未定義比不支援危險。
- **SQLite 只有一個寫入者**：交易一旦寫入就握著整個 DB 的寫鎖，其他連線的寫入會等到
  `busy_timeout`（5 秒）後失敗。WAL 之下讀取不受影響。**交易要短——不要在交易裡做網路 I/O
  或呼叫模型。**
- PostgreSQL 在交易內發生錯誤後整個交易進入 aborted 狀態，只能 `rollback`；
  不要在收到錯誤後還想在同一條交易上補寫。
- 交易 handle 借用連線池的一條連線。同時開的交易數不能超過 `pool_max`，
  否則後續 `begin()` 會在 acquire 逾時。

## `EventOutboxStore`（V0.3 transactional outbox，migration `0020`）

獨立 capability，**不**塞進 `RelationalStore`。`Transaction::outbox()` 回
`&dyn EventOutboxStore`，與 `store()` 是**同一條連線**，所以 `put_seed` 與
`enqueue_outbox` 要嘛一起成功、要嘛一起回滾。

```rust
let tx = store.begin().await?;
tx.store().put_seed(&seed).await?;
tx.outbox().enqueue_outbox(&event).await?;
tx.commit().await?;
```

`CanonicalWriteStore = TransactionalStore + EventOutboxStore`（blanket impl）。
core-api 的 `SharedStore` 是 `Arc<dyn CanonicalWriteStore>`，handler 才能 `begin()`。

方法：

| 方法 | 行為 |
|---|---|
| `enqueue_outbox` | 插入一列。可在既有交易內呼叫 |
| `claim_pending_outbox(limit, now, lease_until)` | 把到期未送列的 `attempts+1`、`next_attempt_at=lease`。Postgres：`FOR UPDATE SKIP LOCKED`。SQLite：單一寫入者，沒有 SKIP LOCKED。`limit` 夾在 1..=500 |
| `mark_outbox_published` | 設 `published_at` |
| `mark_outbox_failed` | 寫 `last_error`（截到 2000 字）與下次 `next_attempt_at` |
| `count_pending_outbox` | `published_at IS NULL` 的列數（含尚未到期的退避列） |
| `oldest_pending_outbox_age_secs` | 最舊待送列的年齡 |
| `purge_published_outbox(cutoff, limit)` | 刪 `published_at < cutoff` 的已送列 |

claim 之後 envelope `id` = 列 `id`，重試同一列必須送出同一個 id。租約到期後可能再送（at-least-once），下游用 envelope id 去重。

conformance：`storage_core::conformance::assert_event_outbox_contract`（`test-support` feature）。
**不**用 `claim_pending_outbox(500)` 掃共用開發表——改走 `EventOutboxTestSupport::claim_outbox_by_id`。
結尾刪自己的 outbox 列與 commit 的 entity；Postgres 另掛 `CleanupOutboxConformanceOnDrop`（panic 也刪）。
共用開發 Postgres **不**對 `count_pending_outbox` 做精確值斷言；SQLite 用全新檔可以。
平行 claim 測試：兩個連線同時 `claim_outbox_by_id` 同一列，恰好一人拿到。
併發核准：`update_candidate_status` 條件 UPDATE，兩個連線同時核准只能寫一列 outbox。

adapter 測試：

- `postgres_outbox_parallel_claim_does_not_double_send`
- `postgres_concurrent_candidate_approve_writes_single_outbox_row`
- sqlite／postgres conformance 都呼叫 `assert_event_outbox_contract`

郵差本體在 `crates/core-api/src/outbox.rs`，設定 `[event_outbox]`，見
`docs/developer/events.md` 的 V0.3 一節。

## `ChunkStore`（ADR-016 D5 段落，migration `0021`，2026-11-18）

段落是 PostgreSQL 裡的**衍生資料**：從 `storage_core::chunk_source_text` 的串接文字切出來，可整批刪掉重切；
向量是 OpenSearch 投影（M2），不在這張表。獨立 capability，沒有塞進 `RelationalStore`。

| 方法 | 契約 |
|---|---|
| `replace_document_chunks(document_id, chunks)` | **同一交易**先刪該文件全部段落再寫入。重切段落數變少時舊段落不會殘留。`chunks` 要全屬於 `document_id`、`seq` 從 0 連續、`end_char ≥ start_char`，否則回 `Configuration` 且不動既有資料。空陣列＝刪光。有綁定交易（`TransactionalStore`）就用那條，否則自開一條 |
| `list_document_chunks(document_id)` | 依 `seq` 升序 |
| `list_chunked_document_ids(after, limit)` | 有段落的文件 id，升序分頁，`limit` 夾在 1..=1000 |
| `chunk_stats()` | 文件數、段落數、最大 token 數 |

固定的幾件事（改了要升策略版本或換 namespace，會讓 M2 以後的向量／群組／共現邊出處對不上）：

- 段落 id ＝ UUID v5(`CHUNK_NAMESPACE`, `"{document_id}|{strategy}@{strategy_version}|{seq}"`)，`chunk_id()`。namespace 凍結，有單元測試釘住。
- `start_char`／`end_char` 是**字元**（Unicode scalar）偏移，對的是 `chunk_source_text(doc, None)` 的輸出，不是 byte。
- `chunk_source_text`：`title`、`summary`、`body` 依序、只取有值的、每個後面接 `\n`。entity-worker 抽取改用同一支函式（ADR-016 決定 #11），抽取路徑帶 `max_scan_bytes` 上限、切段不截斷。
- 表沒有時間欄位：段落時間繼承文件（M2 投影時冗餘一份）。`simhash`／`group_id` 給 M4，M1 一律 NULL。刪文件時 FK `ON DELETE CASCADE` 帶走段落。

conformance：`storage_core::conformance::assert_chunk_store`（寫入讀回、冪等重寫、重切縮短、兩種錯誤輸入被拒且不動資料、空批次、FK CASCADE、分頁升序與游標）。
postgres 在 `TestDatabase` 裡跑（`postgres_chunk_store_contract`），sqlite 用一次性檔（`sqlite_chunk_store_contract`）。

## `ChunkEntityStore`（ADR-016 D9 段落實體共現，migration `0022`，2026-12-07）

介面與型別在 `crates/storage-core/src/cooccurrence.rs`（trait 的 doc comment 就是規格）。
**配對規則不在 storage**：哪些段落算、哪些配對要排除，由呼叫端的純函式庫算好整份交進來；
storage 只負責用新結果取代整份文件的舊結果，並對 `document_count` 加減 1。獨立 capability，沒有塞進 `RelationalStore`。

### 四張表

| 表 | 用途 |
|---|---|
| `chunk_entities` | 哪個段落提到哪個實體、幾次（`mention_count ≥ 1`）、第一次出現的串接文字字元 offset。PK `(chunk_id, entity_id, source)`，`source ∈ {extraction, gazetteer}` |
| `chunk_entity_pairs` | 每份文件**貢獻了哪些配對**（`entity_a < entity_b`）。`replace_document_mapping` 從這裡讀舊集合做差集 |
| `entity_cooccurrences` | 兩個實體在幾份文件的同一段一起出現（`document_count ≥ 1`，歸零就刪列）、`first_seen`／`last_seen` |
| `chunk_entity_state` | 每份文件的對應是用哪一版段落（`chunk_ids_hash`）／抽取／mapper 算的、跳過幾段，給對帳判斷是否過時 |

為什麼要另存 `chunk_entity_pairs`，而不是從 `chunk_entities` 重推舊配對：配對規則（衍生配對排除、
單段超過 K 跳過）在呼叫端、而且會改版，重推的結果不保證等於當初 +1 的那一組，計數就會漂移。

### diff-replace 語意

| 方法 | 契約 |
|---|---|
| `replace_document_mapping(mapping)` | **一個交易**：鎖文件列 → 讀舊配對集合 → `pair_set_diff` → 刪舊 `chunk_entities`／`chunk_entity_pairs`、寫新的 → 舊有新無 `−1`（歸零刪列，記進 `pairs_deleted`）、新有舊無 `+1`（不存在就建，`first_seen = mapped_at`）、兩邊都有只把 `last_seen` 往後推 → upsert `chunk_entity_state`。輸入檢查（`validate_mapping`）失敗回 `Configuration`、什麼都不寫；文件不存在回 `NotFound` |
| `clear_document_mapping(document_id)` | 等同「新集合為空」的 replace，外加刪 `chunk_entity_state`。文件已不存在時是 no-op |
| `list_document_chunk_entities` | 依 `chunk_id`、`entity_id` 升序 |
| `get_cooccurrence(pair)` | 不存在或已歸零回 `None` |
| `list_cooccurrences(after, limit)` | 依 `(entity_a, entity_b)` 升序 keyset 分頁，`limit` 夾在 1..=1000 |
| `cooccurrence_stats()` | 已對應文件數、對應列數、配對數、**孤兒對應數**（`chunk_id` 不在 `document_chunks`）、跳過段數 |

**同一個 mapping 重送 → delta 全空、計數不變。** 所以事件重送是 no-op。

**交易：** 直接呼叫時 adapter 自開一條交易（SQLite 用 `BEGIN IMMEDIATE`）。要和其他寫入
（例如 `cooccurrence.changed` outbox）同一交易時，改呼叫 `tx.chunk_entities().replace_document_mapping(..)`
（見上方「交易 handle 上的 capability」）。

兩邊都有的配對只把 `last_seen` 往後推（`GREATEST`／`max`），不會往回拉：舊事件晚到時不會把時間倒退。

### 兩個做錯了不會報錯的規則

**`chunk_entities.chunk_id` 刻意不設 FK 到 `document_chunks`。** 重切段落時 `replace_document_chunks`
會整批刪掉舊段落：若有 `ON DELETE CASCADE`，對應列被靜默刪掉，但 `chunk_entity_pairs` 與
`entity_cooccurrences` 的計數不會跟著減；若是不帶 CASCADE 的 FK，重切段落會直接失敗。
現在的做法是讓舊對應暫時留著（孤兒），由 `cooccurrence_stats().orphan_chunk_entities` 回報，
下一次 `replace_document_mapping` 整份取代時自然清掉。

**刪文件前要先呼叫 `clear_document_mapping`。** `document_id` 的 FK 是 `ON DELETE CASCADE`，
刪文件會帶走 `chunk_entities`／`chunk_entity_pairs`／`chunk_entity_state`，但 `entity_cooccurrences`
是跨文件彙總，沒有 `document_id` 可以 CASCADE，它的 `document_count` **不會**減。
沒先 clear 就刪，計數會永遠多 1（而且之後 clear 也救不回來，因為貢獻紀錄已經被 CASCADE 刪了）。
conformance 用斷言把「CASCADE 不減計數」寫死。

### entity FK

`entity_id`、`entity_a`／`entity_b` 都 `REFERENCES entities (id)`、不帶 CASCADE，照 `entity_extractions`（0001）
與同為無向實體配對的 `resolution_candidates`（0007）的慣例。`relationships` 沒有 FK 是因為它的兩端是多型
`object_id`，不適用。實體在正式流程不刪列（merge 只寫 `merged_into`），FK 不會擋到正常操作；
真的要刪實體時會被擋下，而不是留下指向不存在實體的配對、讓投影畫出幽靈邊。

### 並發

- **同一份文件被兩個 worker 同時處理**：postgres 在交易開頭對 `documents` 那一列取
  `SELECT … FOR NO KEY UPDATE`，後到的那個等先到的 commit 後才讀舊集合，所以重送不會兩邊都 +1。
  選列鎖而不選 advisory lock：鎖的對象就是文件本身，不用另外約定 key 空間，也不會雜湊碰撞讓不相干的文件互等。
  用 `NO KEY UPDATE` 而不是 `UPDATE`：前者不擋其他表 FK 檢查取的 `KEY SHARE`（例如同時寫 `document_chunks`）。
  實測：拿掉這個鎖，並發測試會在第 0 輪撞 `chunk_entities_pkey` 失敗。
- **兩份不同文件同時改同一對**：`+1` 走 `INSERT … ON CONFLICT DO UPDATE SET document_count = document_count + 1`（原子）；
  `−1` 先 `SELECT … FOR UPDATE` 鎖住該對再決定減一或刪列（不這樣做的話，「減一」與「歸零刪列」兩句之間別的交易可能改了計數，
  會撞 `CHECK (document_count >= 1)` 或漏刪）。每個交易都依 `(a, b)` 升序處理配對，取列鎖順序一致，不會死結。
- **sqlite**：單寫者。自開交易用 `BEGIN IMMEDIATE`，一開始就拿寫鎖；deferred 交易「先讀後寫」在 WAL 多連線下
  升級寫鎖時可能直接回 `SQLITE_BUSY`（`busy_timeout` 不涵蓋這種情況）。

conformance：`storage_core::conformance::assert_chunk_entity_store`（新增 +1、重送冪等、兩份文件同一對 2→1→刪列、
`clear` 遞減、兩種錯誤輸入不寫入、keyset 分頁、`get_mapping_state`、對帳統計含孤兒、重切段落後孤兒增加、
刪文件 CASCADE 不減計數、不存在文件回 `NotFound`）與 `assert_chunk_entity_concurrent`
（多 task 對不同文件同時 +1／同時清、同一份文件並發重送與並發首寫都只 +1 一次）。
postgres 在 `TestDatabase` 裡跑（`postgres_chunk_entity_store_contract`、
`postgres_chunk_entity_concurrent_writers_keep_counts_exact`，後者 4 個 writer × 5 輪，
4 是因為 `TestDatabase` 池子只有 5 條），sqlite 用一次性檔（`sqlite_chunk_entity_store_contract`，兩支都跑）。

## `ReferenceListStore`（ADR-018 M-b 外部參考名單，migration `0023`，2026-12-08）

介面與型別在 `crates/storage-core/src/reference_list.rs`（trait 的 doc comment 就是規格）；
PG／SQLite 實作在各 adapter 的 `src/reference_list.rs`；mock 是 `storage_core::mock::MockReferenceListStore`。
三者跑同一套 `conformance::assert_reference_list_store`。

**消費端**（2026-12-09）：

| 消費者 | 用到的方法 | 說明 |
|---|---|---|
| core-api 名單 API（M-b） | `import_version`、`activate_version`、`list_reference_lists` | 匯入、回退、列表 |
| resolver 的 `reference_list` 方法（M-c） | `find_entries_by_normalized_key`（配對）、`list_reference_lists`（啟動時的過時檢查） | 經 `Arc<dyn ReferenceListStore + Send + Sync>`（`resolver::SharedReferenceListStore`）注入，綁 capability、不綁後端。core-api 的名單 API 與 resolver 共用同一份 handle；stix-worker 自己建一份。見 `docs/developer/resolver.md`「`reference_list`」 |

M-c **沒有**為 resolver 新增 storage 方法或 migration（ADR-018 Q-c1）。resolver 從 `find_entries_by_normalized_key` 回傳的
`ReferenceMatch` 讀三樣東西：`version.key_normalizer`（過時就丟掉該命中）、`entry`（型別與 external id）、
該 entry 的全部別名**原文**（拿去找另一個 Entity）。匯入去重時同 entry 內 key 相同的別名只保留第一個原文，
這直接影響 resolver 找得到誰（`docs/KNOWN_GAPS.md` §36）。

owner 裁決 Q1 (a)：名單存在獨立參考表、**不**寫進 `entity_aliases`、**沒有任何 FK 指向 `entities`**——
`entity_aliases.entity_id` 有 FK，寫進去等於先為每一筆名單建一個沒有任何證據的實體。

### 四張表（migration `0023`）

| 表 | 欄位重點 | 約束 |
|---|---|---|
| `reference_lists` | `name`（`^[a-z0-9][a-z0-9-]{0,63}$`）、`source_url`、`license`（文字）、`attribution`（顯名全文，≤ 8192 字）、`created_at`、`updated_at` | `name` UNIQUE。匯入新版本時以請求的 meta 覆寫 url／license／attribution |
| `reference_list_versions` | `version`（標籤）、`fetched_at`、`source_sha256`（原始檔）、`key_normalizer`、`entry_count`、`alias_count`、`aliases_truncated`、`active`、`imported_at`、`imported_by` | `(list_id, version)` UNIQUE、`(list_id, source_sha256)` UNIQUE、**partial unique index `reference_list_versions_one_active`**（PG `WHERE active`、SQLite `WHERE active = 1`）：同一 list 同時最多一個 active。`list_id` FK **不帶** CASCADE |
| `reference_list_entries` | `external_id`（G 編號／Q 號／機關代碼）、`entity_type`（`EntityType` snake_case）、`canonical_name` | `(version_id, external_id)` UNIQUE；`version_id` FK ON DELETE CASCADE |
| `reference_list_aliases` | `alias`（原文）、`lang`（可 null）、`normalized_key` | PK `(entry_id, normalized_key)`；`idx_reference_list_aliases_key (normalized_key)` 是查詢主路徑；`entry_id` FK ON DELETE CASCADE |

欄位決策：

- `key_normalizer`（任務規格沒有，我加的）：記錄算 key 的規則版本（`name_lexicon::KEY_NORMALIZER_VERSION`）。
  規則一改，舊版本的 key 跟新查詢對不上而且**不報錯**，這欄是唯一能看出「要重匯」的地方。
- `aliases_truncated`（同上）：超過每 entry 64 個別名被截掉的數量，存進版本列才能事後對帳，不只出現在一次性的 API 回應。
- `entity_type` 不在 DB 做列舉 CHECK：與 `entities.entity_type` 一致，合法值由 adapter 用 `EntityType` 解析把關。
- `source_sha256` 的格式 CHECK：PG 用 regex、SQLite 用 `GLOB`（SQLite 沒有 regex）。
- 舊版本與其 entries **不刪**：可追溯、可切回。目前沒有刪除舊版本的 API（缺口，量大時要補清理）。

### 語意

- `import_version(list, version_meta, entries)`：一個交易內 建立或鎖住 list 列（PG `FOR UPDATE`；SQLite `BEGIN IMMEDIATE`
  單寫者）→ 同 list 已有相同 `source_sha256` → 回 `Unchanged`、什麼都不寫、報告既有版本計數（既有版本若非 active **不會**
  自動切回）→ 建版本（active=false）→ 寫 entries／aliases（PG 用 UNNEST 每批 5,000）→ **從 DB 數實際寫入列數**與預期對帳，
  不符回 `CorruptionSuspected` 並回滾 → 寫計數 → 舊 active 設 false、新的設 true。任一步失敗整個回滾。
- 同版本 `external_id` 重複 → DB UNIQUE → `Conflict`、整批回滾。版本標籤重複（換了檔案卻沿用舊標籤）→ `Conflict`。
- `prepare_reference_import`（三邊共用）：同 entry 內 key 相同的別名合併（保留第一個原文，計 `aliases_merged`）、
  key 為空（沒有任何字母數字）的丟棄（計 `aliases_dropped_empty`）、每 entry 超過 `REFERENCE_ALIASES_PER_ENTRY_MAX`（64）
  截斷（計 `aliases_truncated`）。單次 entry 上限 `REFERENCE_ENTRIES_PER_IMPORT_MAX`（200,000），超過**整批拒收**（不截斷）。
  空 entries 拒收（空版本切成 active 等於清空名單）。
- `activate_version(list, version)`：回退路徑。同一交易內舊 active 設 false。本來就 active 是 no-op。
- `find_entries_by_normalized_key(key, entity_type, limit)`：只查 active 版本；key 必須是 `reference_lookup_key` 算的
  （與匯入同一支 `name_lexicon::normalize_key`）；空 key 回空；`limit` 夾 1..=100。
- `list_reference_lists()`、`list_reference_versions(name, limit)`、`get_entry_aliases(entry_id, limit)`。

### key 由誰算（不信任客戶端）

`ReferenceAliasInput` 的 `normalized_key` 是私有欄位，只能經 `ReferenceAliasInput::new` 算出來——型別上不可能把客戶端給的
key 寫進 DB。API body 也沒有 key 欄位（`deny_unknown_fields`，送了回 400）。

### 驗證

- `assert_reference_list_store`：匯入→查得到（繁簡、全形、空白同 key）；同 sha256 → `Unchanged`、版本數不變；
  中途失敗（同版本 `external_id` 重複）→ 整個回滾、舊 active 不變、沒有殘留版本；版本標籤重複 → `Conflict`；
  新版本 → 舊版查不到、新版查得到、舊版資料仍在；切回舊版；alias 截斷與合併計數；entity_type 過濾；不合法 sha256。
- PG／SQLite 各有一支「繞過 adapter 直接 `UPDATE … SET active = TRUE`」的測試，驗 partial unique index 擋得下。
- 突變驗證（2026-12-08 實測）：拿掉 SQLite 的 `reference_list_versions_one_active` → 該測試失敗（`changes: 2`）；
  把 PG adapter 的交易換成自動 commit 的連線 → conformance 失敗於「失敗的匯入沒有完全回滾」（殘留 `broken` 版本列）。

## `ProjectionStore`（V0.2 Phase 0f）

投影的**進度與重建狀態**。介面在 `storage_core::traits`，
`storage-opensearch` 與 `storage-neo4j` 都實作。

```rust
store.checkpoint("osint-documents").await?          // Option<ProjectionCheckpoint>
store.save_checkpoint(&checkpoint).await?
store.projection_lag("osint-documents", now).await? // ProjectionLag
store.rebuild_status("osint-documents").await?      // 沒記錄 → RebuildStatus::idle
store.set_rebuild_status(&status).await?
store.reset_projection("osint-documents").await?    // 清 checkpoint + 重建狀態
```

`projection` 參數是**目標 index／graph 名**，不是後端名。同一個後端可以同時承載多個
投影，用後端名當鍵會讓它們互相覆寫。

型別：`ProjectionCheckpoint`、`ProjectionLag`、`RebuildStatus`、
`RebuildState`（`Idle` / `Running` / `Completed` / `Failed`，序列化成 snake_case
字串存進後端——**改掉那些字串等於讓既有的狀態列讀不回來**）。

### 語意（三條做錯了不會報錯的）

| 規則 | 做錯的後果 |
|---|---|
| 沒有 checkpoint 時 `lag_seconds` 是 `None`，**不是 `0`** | 0 會被讀成「沒落後」。一個從來沒跑過的投影在儀表板上變成健康的 |
| `rebuild_status` 查不到記錄回 `Idle`，**不是 `Err`** | 「還沒有人跑過重建」是正常狀態。變成錯誤會逼每個呼叫端去分辨「查不到」與「真的壞了」，而那兩者的錯誤型別一樣 |
| `last_source_at` 是**來源物件**的時間戳，不是投影寫入時間 | 寫入時間永遠是「剛剛」，lag 會永遠接近 0——一個看起來很健康但毫無資訊的數字 |

累加與「只前進」的合併邏輯在 `ProjectionCheckpoint::advance`，**不在 adapter 裡**：

- `objects_written` 累加；
- `last_source_at` **只前進不後退**。重建是 `id DESC`（最新在前）掃過來的，
  第二頁的來源時間戳比第一頁舊，直接覆寫會讓一次成功的 rebuild 結束後 checkpoint
  停在**最舊**那一頁，lag 看起來像落後好幾個月而投影其實是完整的；
- `last_object_id` 跟著 `last_source_at` 一起換，兩者必須是同一筆物件。

### 這個 trait 為什麼沒有 upsert / delete

`STORAGE_ARCHITECTURE.md` §7 的示意有 `upsert_projection` / `delete_projection`，
那一段明寫是 illustrative。實作**刻意不照抄**：寫入已經由各後端自己的能力介面涵蓋
（搜尋投影是 `SearchStore::index`／`bulk_index`／`delete`，圖投影會是 `GraphStore`）。
再疊一套中立的寫入介面等於兩條寫入路徑——bulk 的逐筆失敗（`BulkFailure`）、
mapping 衝突、nested 欄位在中立介面裡無處可放，只能退化成「成功／失敗」，
那正是資料靜默消失的入口；而且兩條路徑遲早分岔，分岔的那條最難被測到。

### 為什麼狀態放獨立 index（`osint-projection-state`）

OpenSearch 的狀態列存在**另一個** index，`_id` 就是投影名，不放進被投影的
`osint-documents`：

- `osint-indexer --rebuild --drop` 會**刪掉整個** `osint-documents`。狀態放裡面的話，
  「上次 rebuild 何時、寫了幾筆、失敗了嗎」會在重建開始的那一瞬間消失——
  而那正是重建當下最需要回報的東西（SPEC_V0.2 §27）。
- 反過來說，狀態因此**不會**隨投影一起消失，所以要清掉只能明確呼叫
  `reset_projection`。`--drop` 重建時 indexer 會在刪 index **之前**呼叫它
  （順序不能反：先寫 `Running` 再 reset，那個 `Running` 會被 reset 清掉，
  於是重建過程中 `rebuild_status` 是 `Idle`——看起來像沒人在重建）。

mapping 是 `dynamic: strict`（理由同 `osint-documents`）。checkpoint 與 rebuild 狀態
同在一列，所以寫入一律用 `_update` 的**部分更新**（`doc_as_upsert`）：整列覆寫的話
每次 flush 寫 checkpoint 都會把上次的重建紀錄清成 null。conformance 有一條專門驗
「兩者不會互相蓋掉」。

「有沒有 checkpoint」由 `checkpoint_updated_at` 有無值判斷，
「有沒有重建紀錄」由 `rebuild_state` 有無值判斷——兩者可以只存在一個。

### `refresh=true` 而不是 `wait_for`（實測）

兩者都保證「寫完就讀得到」，但 `wait_for` 是等到下一次排程 refresh，也就是等滿
`index.refresh_interval`（預設 1 秒）。2026-09-12 在本機 19200 實測同一個單 shard
index，5 次 `_update`：

| refresh | 5 次總耗時 |
|---|---|
| `wait_for` | 4985 ms（≈1 秒／次） |
| `true` | 44 ms（≈9 ms／次） |

rebuild 每頁寫兩次狀態，`wait_for` 等於每 100 份文件多花 2 秒純等待。
換成 `true` 之後 `storage-opensearch` 的 conformance 從 6.30 s 降到 0.69 s、
indexer 的兩支 rebuild e2e 從超過 60 s（各自）降到兩支合計 20.6 s。

> ⚠️ 同樣的推論**不適用於** `osint-documents`：那裡是高頻 bulk，每批強制 refresh
> 會把 segment 數量炸開。不要把這個選擇複製過去。

### 已知限制

- **累加沒有樂觀鎖。** `objects_written` 是「讀 → 加 → 寫」，沒有 `if_seq_no`。
  同一個投影跑**兩個以上** writer 時計數會少算。`last_source_at` 因為只前進，
  最壞情況是慢一批才更新。V0.2 的部署假設是一個投影一個 writer。
- **每次寫狀態都會先 `ensure_projection_state_index`**（一次 exists 檢查）。
  寫入頻率是每批一次，這個成本可接受；要省的話得在 adapter 裡快取「已確認存在」。
- 測試必須用 `with_projection_state_index()` 換成 per-run 名稱並在結尾刪除，
  否則會寫到正式的狀態 index（`CLAUDE.md` §15）。

### `GraphStore`（V0.2 Phase 0g）

PostgreSQL 仍是 relationship truth。這個 trait 是圖**投影**的寫入與查詢面
（SPEC_V0.2 §8／§9）。`POST /graph/rebuild` 走 `ProjectionStore`，不在這裡。

Neo4j adapter（`storage-neo4j`）同時實作 `GraphStore` + `ProjectionStore`。

| 方法 | 對應 Graph API | 備註 |
|---|---|---|
| `upsert_node`／`upsert_edge` | graph-worker 同步 | upsert |
| `delete_node` | 實體刪除／merge 後清理 | **連帶刪邊**。不連帶會留下幽靈邊，shortest path 會算錯而且不報錯 |
| `delete_edge` | 關係刪除 | 不存在也 `Ok` |
| `wipe` | `osint-graph-worker --rebuild --drop` | 刪掉所有 `:Entity` 節點與邊（`DETACH DELETE`），**不碰** `:ProjectionState`。空圖也 `Ok`。沒有這個方法的話 `--drop` 只能靠逐筆 `delete_node`，Entity 已從 Postgres 刪掉的幽靈節點清不掉 |
| `neighbors`／`relationships` | `GET .../neighbors`、`GET .../relationships` | 邊當**無向**；`entity_types` 過濾的是**結果**不是沿途（否則 1→org→domain 的兩跳會走不到 domain） |
| `shortest_path` | `GET /graph/path` | 找不到或節點不存在回 `Ok(None)`，不是 `Err` |
| `query` | `POST /graph/query` | 吃結構化 `GraphQuery`，**不吃** Cypher／Gremlin 字串 |

`GraphQuery` 由 `starts` + `GraphPattern` + `GraphTraversalOptions` 組成。
`starts` 不可為空——空起點等於掃完整張圖。`GraphPattern` 是
`Neighbors`／`Relationships`／`ShortestPath { to }`／`BoundedWalk { end }`，
對齊 SPEC §9 的讀 API，不是 Cypher 字串。`GraphTraversalOptions` 帶
`max_hops`（adapter 夾硬上限；mock 是 32）、關係／實體型別、信心門檻、
時間區間。時間過濾是邊的 `[first_seen, last_seen]` 與查詢區間**重疊**，
不是 `last_seen` 落在區間內。

沒有「原始查詢字串」的後門。運維臨時查詢走 Neo4j Browser。

#### 共現邊在讀取端看不到（ADR-016 D9 M4-1，2026-12-08）

`GraphEdge` 新增可選欄位 `document_count: Option<u32>`（共現權重，其他型別是
`None`；`None` 時序列化**不輸出這個鍵**，既有回應位元組不變——
API_COMPATIBILITY.md §2「new optional response fields」）。

段落共現邊的型別常數在 `storage_core`：`CO_OCCURS_WITH`（`"co_occurs_with"`，
`GraphEdge.relationship_type`／API 用）與 `CO_OCCURS_WITH_GRAPH_TYPE`
（`"CO_OCCURS_WITH"`，Neo4j 關聯型別）。不要在別處寫字面字串。

**所有 `GraphStore` 讀取方法預設排除共現邊**，行為等同它不存在：
neighbors／relationships／shortest_path／query（四種 pattern，含 bounded walk）。
理由是共現邊比語意關係多一個數量級，上圖後 resolver graph-context（Jaccard）、
discovery graph expansion、Graph API 的結果都會被它改變——owner 裁決 D9-9：
GraphRAG 讀取端完成前，公開 API 不開放共現邊。

- `relationship_types` 指名共現邊（大小寫不分、`-` 等同 `_`）→
  `StorageError::ConstraintViolation`，**不靜默忽略**。檢查放在 `max_hops == 0`、
  `from == to` 這些 early return **之前**，同一個非法參數不會時錯時不錯。
  core-api 在碰 store 之前先回 400（沒接 Neo4j 時也是 400 不是 503）。
  共用 helper：`storage_core::reject_cooccurrence_filter`（adapter 讀取方法開頭呼叫）、
  `is_cooccurrence_relationship_type`、錯誤訊息常數 `COOCCURRENCE_QUERY_DISABLED_MESSAGE`
  （core-api 400 與 adapter 錯誤同一段文字）。新 adapter 實作 `GraphStore` 也要照做。
- `upsert_edge` **允許**寫共現邊（graph-worker 消費 `cooccurrence.changed` 時使用，M4-3），`document_count`
  存成邊屬性；`None` 寫成 null 等於不設。`delete_edge` 依 `relationship_id` 刪，不限型別，共現邊同樣適用、
  刪不存在的邊回 `Ok`（conformance 驗證，M4-3 補）。
- 讀出共現邊的唯一途徑是 adapter 的測試用方法：`MockGraphStore::stored_edge`、
  `Neo4jStore::stored_edge`（`#[doc(hidden)]`），不在 trait 上，core-api 拿不到。
  conformance 用它確認「邊真的寫進去了」，讀不到才算排除生效。
- Mock：`edge_matches` 第一行排除，所有遍歷都經過它。
- Neo4j：見下方 Cypher schema 表的「共現邊排除」列。

conformance：`assert_graph_cooccurrence_excluded`（Mock 與 Neo4j 都跑）。小圖
a─b─c─d 先快照 neighbors／relationships（a、b、d、孤立點 x）、shortest_path、
`query` 四種 pattern，max_hops 1／2／3 與帶過濾的組合；再寫入會**縮短路徑**
（a─d、b─d）與**新增鄰居**（a─x、x─c）的共現邊，斷言所有結果逐一相同。
突變測試確認過：拿掉 mock 的排除，三支共現測試（conformance、resolver、discovery）
全紅；拿掉 Cypher 的排除，Neo4j conformance 紅。

計數查詢（M4-4）尚未提供。

### `storage-neo4j`（V0.2 Phase 2）

真實圖投影。連線由呼叫端注入（`Neo4jStore::connect(bolt_uri, username, password, pool_max)`），
**不**讀 env、不寫死 `bolt://127.0.0.1:7687`。驅動是 `neo4rs 0.8.0`（穩定版，不用 0.9 RC）。
`pool_max` 來自 `[storage.graph].pool_max`（預設 5）。

`osint-api` 的 graph-context resolution 走
`GraphContextResolver<PostgresCanonicalStore, Neo4jStore>`，**不**再把
`GraphStore` 塞進 `ResolverService`。`ResolverService` 只吃
`RelationalStore` + `EmbeddingProvider`；Neo4j 斷線只讓
`POST /entities/{id}/resolve/graph-context` 回 503。
單元測試仍可注入 `storage_core::mock::MockGraphStore`。

```rust
let store = Neo4jStore::connect(&uri, &user, &password, 5).await?;
store.health().await?;
store.upsert_node(&node).await?;
store.upsert_edge(&edge).await?;
```

啟動時 `connect` 會呼叫 `ensure_constraints`（也可單獨再跑；`IF NOT EXISTS` 冪等）：

- `:Entity` 上 `entity_id` unique
- `core_model::RelationshipType` 的 17 個變體，加上 `CO_OCCURS_WITH`（段落共現邊，
  不是 canonical relationship 所以不在 enum 裡），各一條 relationship uniqueness
  （`relationship_id`，constraint 名 `rel_id_unique_<TYPE>`）。Community 版的這個
  constraint **必須綁特定關聯型別**，不能寫一條涵蓋全部型別的。執行期才出現的未知型別字串不建 constraint，
  靠 `MERGE (s)-[r:$($relType)]->(t)` 保證同一對同一型別只有一條。

#### Cypher schema

| 東西 | 決定 | 為什麼 |
|---|---|---|
| 節點 label | `:Entity` + 具體型別（`person` → `:Person`，`snake_to_pascal`） | 共用 constraint 掛 `:Entity`；型別 label 給運維在 Browser 裡看 |
| `entity_id` | hyphenated UUID 字串 | Neo4j 沒有 UUID 型別 |
| `attributes` | 整包 JSON 字串存 `attributes_json` | Neo4j 沒有原生 JSON；目前呼叫端多數是 `{}`，不拆 property |
| 時間 | RFC 3339 `Z` 字串（毫秒） | neo4rs 0.8 的 `From` 接 `DateTime<FixedOffset>` 不接 `Utc`；固定 `Z` 下字串比較等同時間序 |
| 邊方向 | 寫入 `source → target`；查詢 `-[r]-` 無向 | Neo4j 底層關聯有方向。讀取語意對齊 `MockGraphStore` |
| 關聯型別 | `associated_with` → `ASSOCIATED_WITH`（`to_uppercase`） | Cypher 型別慣例 |
| `max_hops` | 硬上限 **10**，超過回 `ConstraintViolation` | 無界 `[*]` 會掃完整張圖 |
| 關係型別過濾 | 變長路徑用 `[*1..N]` + `WHERE ALL(... type(r) IN $relTypes)` | Neo4j 5.26 的 `[:$any($list)*1..N]` 在變長時**不過濾**（單跳 `$any` 正常；`*1..1` 仍會掃到其他型別）。本機 Community 5.26.30 已實測 |
| 共現邊排除 | `EdgeFilters::where_all_rels` **永遠**輸出 `WHERE ALL(r IN relationships(path) WHERE type(r) <> 'CO_OCCURS_WITH' ...)`；neighbors、relationships、shortest_path（緊跟 `shortestPath` 的 MATCH，搜尋時就套用）、bounded_walk 四條 Cypher 都掛它，`query` 走這四者 | 不能寫 `[:!CO_OCCURS_WITH*1..N]`：Neo4j 5.26 拒絕變長 pattern 用 type expression（實測）。舊版「沒過濾就省略 WHERE」的分支已刪，新增讀取 Cypher 必須掛 `where_all_rels` |

**共現邊寫入與 sweep（M4-4）**：`upsert_cooccurrence_edge` 只收 `co_occurs_with`，`MERGE (s)-[r:CO_OCCURS_WITH]->(t)` 後
`SET` 全部內容欄位＋`rebuild_epoch`（`None` → null，即移除屬性）＋`projected_at_ms = timestamp()`（伺服器時鐘，毫秒）。
`sweep_stale_cooccurrence_edges` 是
`MATCH ()-[r:CO_OCCURS_WITH]->() WHERE (r.rebuild_epoch IS NULL OR r.rebuild_epoch <> $epoch) AND coalesce(r.projected_at_ms, 0) < $before WITH r LIMIT $limit DELETE r`，
一批一個交易，`limit` 夾在 1..=10,000。M4-4 之前用 `upsert_edge` 寫的共現邊沒有這兩個屬性，視為 (null, 0)，會被第一次 rebuild sweep 或改寫。
計數三個 Cypher 都是 count store 形狀（`MATCH (n:Entity)`、`MATCH ()-[r]->()`、`MATCH ()-[r:CO_OCCURS_WITH]->()`），
非共現邊 = 全部邊 − 共現邊（`:ProjectionState` 沒有邊）。rebuild 共現階段狀態存在 `:ProjectionState.rebuild_cooccurrence_json`。
契約：conformance `assert_cooccurrence_sweep_and_counts`（**會 wipe**，同 graph 契約）。

`delete_node` 用 `DETACH DELETE`。`delete_edge` 只靠 `relationship_id` property
定位（`MATCH ()-[r {relationship_id: $rid}]-() DELETE r`），不需要兩端 entity_id。

時間過濾是邊的 `[first_seen, last_seen]` 與查詢區間**重疊**：
`r.first_seen <= $to AND r.last_seen >= $from`。

#### 沒有 APOC 時怎麼設動態 label

`NEO4J_PLUGINS` 是空陣列，不能 `CALL apoc.create.addLabels`。
Neo4j 5.26 的 `$()` 動態語法（與關聯型別同一組擴充）在本機 Community 實測可用：

```cypher
MERGE (n:Entity {entity_id: $id})
SET n:$($label)
```

`REMOVE n:$($old)` 同樣可用，用來在 `entity_type` 變更時清掉舊的型別 label。
進 query 之前 label／關聯型別都經過 sanitize（ASCII 字母開頭、只含字母數字底線），
避免字串拼接造成 Cypher injection。未知的 `entity_type` 仍會寫入，不 panic。

#### `ProjectionStore` 為什麼存在 `:ProjectionState`

對齊 OpenSearch 把狀態放獨立 index 的理由：`--rebuild --drop` 會清空 `:Entity`。
狀態若掛在圖節點上，「上次 rebuild 何時、寫了幾筆」會在重建開始的瞬間消失。
`ProjectionStore` 的方法**只**操作 `:ProjectionState`，不碰 `:Entity`。
graph-worker 清空圖時必須排除這個 label（那是 worker 的責任）。

checkpoint 與 rebuild 狀態可以同在一個節點上，寫入用 `SET` 部分欄位，
不會整節點覆寫——conformance 有一條驗兩者不會互相蓋掉。

#### 已知限制

- unique constraint 只覆蓋 13 種既知 `RelationshipType`。未知型別靠 MERGE 冪等，
  **不**保證 `relationship_id` 全域唯一（兩條不同型別的邊可以碰巧同 id；
  呼叫端的 id 是 UUID v5／v7，實務上不會撞）。
- 寫入仍用 `$($relType)` 動態關聯型別（單跳 MERGE 已實測可用）。讀取不要用變長 `$any()`。
- `max_hops` 上限 10，比 mock 的 32 緊。Graph API 的預設是 1 跳。
- 累加沒有樂觀鎖（同 OpenSearch adapter）：一個投影一個 writer。
- 沒有 adapter metrics／連線 semaphore 接到 Resource Guard（與其他 adapter 一樣，列在「尚未做」）。

### `EmbeddingProvider`（V0.2 Phase 0g trait／Phase 3 生產 adapter）

不是資料庫 port。生產實作是 `storage_opensearch::MlCommonsEmbeddingProvider`，
包 OpenSearch ml-commons `_predict`。上層測試仍可注入 mock，或
`MockEmbeddingProvider::unsupported()` 測「還沒接語意」的路徑。

五條硬約束寫進 trait，不要留給呼叫端各自小心：

1. **per-language 路由**：`model_for(language)`／`embed` 的 `language`。
   英文 → MiniLM，中文／其他／`None` → e5。`None` **不是**英文——MiniLM
   中文檢索 top-1 2/5（`docs/developer/embedding.md` §5.2），默認英文會
   靜默得到無意義鄰居。語言偵測在 Core，不在 provider。
2. **維度可問**：`dimensions()`／`dimensions_for(language)` 是方法。
   兩個模型目前都 384，不要把 384 寫成常數。
3. **非對稱前綴**：`EmbeddingKind::{Query, Passage}`。實作依模型決定要不要
   加 `query: `／`passage: `。呼叫端不要自己拼（拼錯會靜默降低召回率）。
4. **回傳對齊 Embedding record**：`EmbeddingVector` 帶 `model`／
   `model_version`／`dimensions`／`content_hash`／`vector`。上游沒版本號時
   用 `model_content_hash_value` 頂替，不要填 ml-commons 的 `"1"`。
5. **向量空間不相通**：同一段文字、兩個模型，向量不可比。呼叫端用
   `model_for` 決定寫進哪個 k-NN 欄位／index。Document 分
   `embedding_en`／`embedding_multi`（Phase 3 Step 2）；Entity 寫進獨立
   `osint-entities` 的 `description_vector_multi`（Phase 3 Step 3，見
   `docs/developer/embedding-worker.md`）。

`content_hash` 的唯一定義是 `embedding_content_hash`：SHA-256 打在**原始
文字** UTF-8 上，不含前綴、不含模型名。re-generate 比的是內容有沒有變。

#### `MlCommonsEmbeddingProvider`（V0.2 Phase 3）

`connect(url)` 啟動時用內容雜湊查兩個模型的 `model_id`，兩個都必須是
`DEPLOYED`，否則回 `StorageError::Configuration` 並指出該跑哪支 setup
腳本。`model_id` **快取到重啟**：重新註冊後 id 會換，V0.2 接受「換過要
重啟服務」，每次 `embed` 重查太浪費。

`model_version` 填的是內容雜湊（MiniLM 上游 `config.json` 的 SHA-256、
e5 是**打包後 zip** 的 SHA-256），**不是** ml-commons 內部序號 `"1"`。
MiniLM 雜湊可由環境變數 `ML_MODEL_SHA256` 覆寫，與
`scripts/opensearch-ml-setup.sh` 同一顆變數。

`embed_batch` 真的走 `_predict` 的 `text_docs` 陣列。一批裡若同時有英文
與非英文，會拆成兩次呼叫（MiniLM／e5 各一批）再依原始順序組回——
不能假設呼叫端永遠傳同語言。兩次呼叫**串行**，避免兩個模型同時佔
JVM heap 觸發已知的 429 斷路器（`docs/developer/embedding.md` §4）。

錯誤分類：HTTP 429／`circuit_breaking_exception` → `Timeout`（暫時性，
可重試、把批次調小）；連不上／逾時 → `Unavailable`；回應缺
`inference_results` 或維度不符 → `CorruptionSuspected`。對應函式是
`classify_ml_http`，有單元測試，不靠撐爆 heap 來驗證。

conformance：`cargo test -p storage-opensearch --test embedding_conformance`。
**唯讀查詢＋推論**，不會 undeploy／delete 模型。

#### 已知限制

- 換模型（重新註冊）必須重啟吃新的 `model_id`。
- 尚未接到 Resource Guard 的 embedding 併發上限。
- 尚未把推論延遲／429 次數接到 Operations Center metrics。

### `KeyValueStore` 的第一個應用資料用途（V0.2 Phase 3 Step 6）

在這之前 Redis 只做 health／conformance。Stage 5 語意去重是第一個
**真正寫應用資料**的呼叫端。

| 項目 | 值 |
|---|---|
| key | `storage_core::embedding_cache_key(content_hash)` → `embedding-cache:v1:{hash}` |
| value | `EmbeddingVector` 的 JSON（含 `model`／`vector`） |
| TTL | `[embedding].dedup_cache_ttl_secs`，`dedup_cache_ttl()` 夾 300..=3600，預設 900 |
| 寫 | `osint-deduplicator` Stage 5，`set_ex`，best-effort |
| 讀 | `osint-embedding-worker` 打 ml-commons 之前；model／hash 對不上當 miss |

常數 `EMBEDDING_CACHE_KEY_PREFIX` 帶版本號：改 JSON 格式時換 `v2`，不要覆寫舊資料。
key **不含模型名**——同一段文字在同一語言路由下兩個服務會用同一個模型；
讀取端仍必須核對 `EmbeddingVector.model`。

`MockKeyValueStore`（記憶體 + `Instant` TTL）給單元測試用。生產路徑是
`storage_redis::RedisKeyValueStore`。deduplicator 組裝時 Redis 是 all-or-nothing
的一環（連不上就整份停用 Stage 5）；embedding-worker 是 `Option`（連不上永遠
miss，服務照常啟動）。

conformance 的 Redis key 前綴仍是 `osint-core-conformance:`，跟應用 key 分開。

## 尚未做（不要當成已完成）

- adapter metrics 接到各 adapter／Operations Center
- 連線 semaphore 尚未接到 Resource Guard
- SQLite 版的 `AuditLog` / `ApiTokenStore`（0006 只建了 schema，沒有 adapter）
