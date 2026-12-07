# 段落共現（ADR-016 D9）

段落層級共現邊：同一**段落**內一起出現的兩個實體，在圖上連一條 `CO_OCCURS_WITH` 邊，
權重是「幾份文件」（`document_count`）。這是 GraphRAG 的地基，也是組織上圖的路徑（名單比對，M5）。
設計與 owner 裁決見 `docs/adr/ADR-016-retrieval-foundation-chunking-graphrag.md` D9 與「D9 段落共現邊」一節。

| 里程碑 | 內容 | 狀態 |
|---|---|---|
| M1 | migration 0022、`ChunkEntityStore`（storage-core）＋ PG／SQLite adapter、conformance | 見 `storage-adapters.md` |
| M2 | `crates/cooccurrence`：對應與配對規則（純計算） | **完成**（本文） |
| M3 | cooccurrence-worker（訂 `entity.extracted`／`document.chunked`／`entity.merged`）、回填、`/ops` | 未開始 |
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
  配對少一截而不報錯。2026-12-07 實測現有資料單份最多 62 筆，所以還沒發生。M3 要補不截斷的讀法。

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
- 這批全是匯入資料，**數字不能外推到網頁／報告**。K 的預設值要等那類語料進來後用實測分佈重定。
