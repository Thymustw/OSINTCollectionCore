# Search API（`POST /api/v1/search`）

SPEC §19 的 `POST /search`、SPEC §18 的八種搜尋。V0.1 Phase 5。
程式在 `crates/core-api/src/search.rs`（HTTP 層）與 `crates/indexer/src/search.rs`
（請求 → 查詢的翻譯）。

## 為什麼是 POST 而不是 GET

搜尋是唯讀的（viewer 即可），但查詢條件有巢狀結構（`entity` 物件、日期、布林語法），
塞進 query string 需要多層編碼，而且長查詢會撞到 URL 長度上限。SPEC §19 寫的也是
`POST /search`。

## 只有一份查詢翻譯

`core-api` 與 `osint-cli search` 都呼叫 `indexer::search::build()`。
兩邊各寫一份的結果是「CLI 查得到、API 查不到」，而且不會有任何錯誤訊息——只是結果不一樣。

## 認證與授權

| 項目 | 值 |
|---|---|
| 認證 | `Authorization: Bearer <jwt>` 或 `Bearer osint_<id>.<secret>` |
| 權限 | `Permission::Read`（**viewer 以上**） |
| 沒有 token | `401 unauthorized` |
| OpenSearch 沒接上 | `503 unavailable` |

## Request

```jsonc
{
  "query": "ransomware AND \"lockbit gang\" NOT decryptor",
  "source_id": "0199....",          // 可選，UUID
  "connector_id": "0199....",       // 可選，UUID
  "entity": {                        // 可選
    "type": "vulnerability",         //   可省略 → 任何型別
    "name": "CVE-2026-0001"          //   必填，大小寫不敏感
  },
  "date_from": "2026-01-01T00:00:00Z",   // 可選，RFC3339
  "date_to":   "2026-09-10T23:59:59Z",   // 可選，RFC3339
  "date_field": "effective",             // effective（預設）/ published / observed
  "language": "en",                      // 可選
  "object_type": "article",              // 可選
  "include_duplicates": false,           // 預設 false
  "limit": 20,                           // 1..=100，預設 20
  "cursor": "eyJ..."                     // 上一頁的 next_cursor
}
```

**全部欄位皆可省略。** `{}` 是合法請求，代表「列出全部（不含 duplicate），
依時間由新到舊」。

### `deny_unknown_fields`

打錯欄位名（`langauge`）會回 **422**，不會被靜默忽略。
靜默忽略的話使用者以為自己過濾了，其實沒有——那是最難發現的一種錯。

### `date_field` 的選擇

| 值 | 比對欄位 |
|---|---|
| `effective`（預設） | `published_at` 有值時用它，否則 `observed_at` |
| `published` | 只看 `published_at`。**沒有發布時間的文件不會出現** |
| `observed` | 只看 `observed_at`（本系統第一次看到它的時間） |

預設是 `effective` 而不是 `published`：很多來源沒有發布時間，用 `published` 當預設
會讓那些文件在任何日期區間查詢裡消失，使用者看到的是「這個來源沒資料」。
細節見 `docs/developer/indexer.md` 的 `effective_date`。

### `entity` 是 nested 過濾

`type` 與 `name` 必須落在**同一個** entity 上。扁平陣列會命中
「有某個漏洞、也有某個叫 CVE-2026-0001 的東西」的文件。

## Response

```jsonc
{
  "total": 42,                    // 精確值（track_total_hits=true），不是「至少 10000」
  "hits": [
    {
      "document_id": "0199....",
      "score": 3.14,              // 沒有全文條件時可能是 null
      "title": "…",
      "snippet": "…<em>ransomware</em>…",
      "object_type": "article",
      "language": "en",
      "source_id": "0199....",
      "connector_id": "0199....",
      "raw_evidence_id": "0199....",   // Acceptance E 的起點
      "canonical_url": "https://…",
      "published_at": "2026-09-10T12:00:00Z",
      "observed_at": "2026-09-10T12:05:00Z",
      "entities": [
        { "entity_id": "…", "entity_type": "vulnerability",
          "name": "CVE-2026-0001", "normalized_name": "CVE-2026-0001" }
      ]
    }
  ],
  "next_cursor": "eyJ..."         // null 代表已經是最後一頁
}
```

### `raw_evidence_id` 為什麼一定要在

SPEC §26 Acceptance E：search result 必須能一路反查到 RawEvidence／Source／Connector。
少了這一欄，那條鏈在第一步就斷了，而使用者看到的是一個完全正常的搜尋結果。

回溯路徑：

```text
hit.raw_evidence_id
  → GET raw_evidence            → raw.source_id / raw.connector_id
  → GET sources/{source_id}
  → GET connectors/{connector_id}
```

`crates/core-api/tests/search_api_e2e.rs` 逐步 assert 這條鏈，
而且刻意只用 hit 裡的欄位（不拿管線中間的變數當捷徑）。

### `snippet` 的退回機制

優先用 highlight。每個欄位先看 `.cjk` 再看母欄位（`title.cjk` → `title` →
`summary.cjk` → `summary` → `body.cjk` → `body`）：cjk bigram 才能把「秦剛」框成一整詞，
standard 欄位常常只框單字。沒有 highlight 時退回摘要開頭 200 字元。
**退回是必要的**：只用過濾條件（沒有全文查詢）時 OpenSearch
不會產生任何 highlight，若不退回，那些結果的 snippet 會全部是 null，看起來像資料有問題。

highlight 查詢是「使用者原文 OR 轉簡後的同一棵樹」（`highlight_expression`），
不是只拿轉簡後的主查詢去標。只拿轉簡查詢時，繁體文件的標題只會被標成單字。

### `entities` 上限 20

一份 IOC 清單型的文件可能有上百個 entity，全部塞進每一筆 hit 會讓 20 筆結果的回應
變成好幾 MB。完整清單請用 `osint-cli documents show`（V0.2 會有 `GET /objects/{id}`）。

## 查詢語法與注入防護

### 語法

| 寫法 | 意義 |
|---|---|
| `ransomware` | 一個詞 |
| `"ransomware gang"` | 片語，詞序必須相符 |
| `a b` | 兩個詞都要有（相鄰預設是 AND） |
| `a AND b` / `a OR b` / `a NOT b` | 布林 |
| `(a OR b) AND c` | 括號分組 |

`AND`／`OR`／`NOT` 必須**全大寫**才算運算子。小寫的 `and` 是普通的詞——
否則使用者查 `crowdstrike and falcon` 會得到一個他沒打算下的布林運算。

簡體與繁體在 `title`／`summary`／`body` 互通：每個 Term／Phrase 是「原文打原文欄位、
轉簡打 `*_s`（簡體副本，見 `docs/developer/indexer.md`）」取高分（`StructuredSearch.normalized`）。
`NOT` 底下的詞一樣配對，但不會被 highlight。作者欄與 entity 名稱**不**轉。
**單字**跨字形查不到（`罚` 找不到只寫「罰鍰」的文件），多字詞沒有這個問題。

### 為什麼自己 parse

使用者的字串**永遠不會**被交給 OpenSearch 的查詢語言。
`indexer::query::parse()` 先把它解析成 `storage_core::QueryExpr`
（Term／Phrase／And／Or／Not），adapter 再把樹翻成 `multi_match` + `bool`。

| 輸入 | `query_string` 的行為 | 這裡的行為 |
|---|---|---|
| `title:*` | 對 title 做萬用比對 | 一個要比對的**詞**：字面上的 `title:*` |
| `*` | 命中全部文件 | 一個要比對的詞 |
| `body:/.*(a\|b)*.*/` | 正規表示式，可做 CPU DoS | 一個要比對的詞 |
| `_id:abc` | 直接指定內部欄位 | 一個要比對的詞 |
| `a~2` | 模糊比對（昂貴） | 一個要比對的詞 |

不用 `simple_query_string` 的理由：它擋掉了欄位名與 regex，但仍保留 `*` 前綴萬用與
`~` 模糊比對，而且會**靜默吞掉**語法錯誤（`AND AND` 不報錯，只是不照你想的做）。

代價是語法比較少，換到的是：任何使用者字串都只可能落在 `Term`／`Phrase` 的值裡，
不可能變成查詢語言的結構。

> ⚠️ `*probe*` 這種輸入**會**命中含 `probe` 的文件——因為 standard analyzer 把 `*`
> 當標點去掉，剩下字面上的 `probe`。那是「當成文字」的正確行為，不是萬用比對。
> e2e 用 `*prob*`（真萬用會命中 `probe`，當成文字則不會）來驗這個區別。

### 上限

| 項目 | 上限 | 錯在哪一層 |
|---|---|---|
| 查詢字串長度 | 1024 字元 | `query::parse` → 400 |
| token 數 | 64 | `query::parse` → 400 |
| 括號巢狀 | 8 層 | `query::parse` → 400 |
| 語法樹深度 | 8 層 | `storage-opensearch` 再夾一次 |
| `limit` | 100 | `SearchRequest::effective_limit()` 夾住，不報錯 |
| adapter 端 `size` | 200 | `storage-opensearch` 再夾一次 |

上限在**兩層都夾**是刻意的：少一個地方忘了夾就是一個 DoS 入口。

### `storage_core::SearchQuery` 不可接使用者輸入

`SearchStore::query()`（原始 `query_string`）只給 conformance 與運維臨時查詢用。
面向使用者的路徑一律走 `SearchStore::search()` + `StructuredSearch`。

## 分頁

`search_after`，不是 `from/size`。

`from/size` 深分頁在每個 shard 上都要取回 `from + size` 筆再丟掉前面的，
翻到第 1000 頁時等於每個 shard 排序 20000 筆。`search_after` 是「從這個排序鍵之後
繼續」，成本與頁碼無關。

### 排序鍵

| 情況 | 排序 |
|---|---|
| 有全文條件 | `_score` desc, `document_id` asc |
| 只有過濾條件 | `effective_date` desc, `document_id` asc |

**一律以 `document_id` 收尾。** 排序值能唯一決定一筆文件，否則同分（或同日期）的
文件在翻頁時會漏掉或重複。e2e 用五份內容完全相同的文件驗這一點
（`cursor_pagination_walks_every_document_exactly_once`）。

只有過濾條件時不用 `_score` 排序：每筆分數都一樣，等於隨機順序。

### cursor 格式

`base64url(JSON 陣列的排序值)`。不攤在 query string 裡是為了讓人不要自己編——
編出來的值會被原樣送進 `search_after`。cursor 解不開時回 400
並提示「請直接使用上一頁回應裡的 next_cursor」。

## 錯誤

| 狀況 | 狀態碼 | error |
|---|---|---|
| 沒有／壞 token | 401 | `unauthorized` |
| 角色不足 | 403 | `forbidden` |
| 查詢語法錯、日期區間顛倒、entity 名稱空、cursor 壞 | 400 | `bad_request` |
| 未知欄位、JSON 型別錯 | 422 | — |
| OpenSearch 沒接上 | 503 | `unavailable` |
| OpenSearch 逾時 | 504 | `timeout` |

**查詢語法錯是 400 不是 500。** 回 500 會讓人去查伺服器 log 找一個不存在的故障。
每一則訊息都寫了怎麼修（例如「引號沒有成對。請補上結尾的 `"`」）。

### index 不存在時回 200 + 0 筆

indexer 從沒跑過時 OpenSearch 會回 404。那不是伺服器錯誤，而是「還沒有任何文件被
索引」，所以 adapter 把它轉成空結果。

## Metrics

| metric | 意義 |
|---|---|
| `osint_search_latency_ms_sum` / `_count` | 全文搜尋延遲（BM25） |
| `osint_search_requests_total` | 全文搜尋請求數 |
| `osint_semantic_search_requests_total` | 語意搜尋請求數（`POST /search/semantic`） |
| `osint_semantic_search_latency_ms_sum` / `_count` | 語意搜尋延遲（含 ml-commons 推論）。**獨立計**，不灌進上面的 BM25 histogram |
| `osint_hybrid_search_requests_total` | hybrid 搜尋請求數（`POST /search/hybrid`） |
| `osint_hybrid_search_fused_requests_total` | 其中 `retrieval: "fused"` 的請求數（含降級成兩路的） |
| `osint_hybrid_search_fused_latency_ms_sum` | fused 請求總延遲（除以上一列得平均） |
| `osint_hybrid_search_latency_ms_sum` / `_count` | hybrid 延遲（BM25 + embed + k-NN，並行）。獨立計 |
| `osint_chunk_search_requests_total` | 要求走段落路的次數（semantic 與 hybrid 合計） |
| `osint_chunk_search_inference_ms_sum` / `_count` | 段落路查詢向量的推論耗時（osint-inference） |
| `osint_chunk_search_degraded_total` | 段落路降級成文件路的次數；`osint_chunk_search_degraded_<原因>_total` 依原因分 |

## 段落檢索（M3-1，2026-11-30）

`/search/semantic` 與 `/search/hybrid` 的向量路可以改查段落向量（`osint-chunks`，ADR-016 階段 5）。
實作在 `crates/core-api/src/chunk_search.rs`，設定是 `[search_chunks]`。

1. 查詢加 `query: ` 前綴送 osint-inference（`X-Priority: interactive`，見 `services/inference/README.md`
   「互動查詢優先」）。段落路**一律 e5**，`language` 不影響它。
2. `osint-chunks` kNN 取 `k`（預設 200）段，只取 `chunk_id`／`document_id`／`seq`／`text`
   （`VectorSearch.source_includes`，不搬 200 個 384 維向量回來）。
3. 依文件去重：每份文件取分數最高那一段，文件排名＝那一段的排名。
4. 用 `SearchFilter::Terms` 一次回查 `osint-documents` 補標題、來源、時間。

**API 相容性**（`API_COMPATIBILITY.md` §2）：只**新增**欄位——請求的 `retrieval`、回應的 `retrieval`／
`degraded_reason`、每筆的 `chunk`。既有欄位意義不變：`matched_section` 仍是文件層級的近似值；
`model` 是實際算查詢向量的模型（段落路是推論服務回報的名稱）；段落路的 `model_version` 是
`"osint-inference"`（推論服務不回版本號，模型檔由服務啟動時驗 sha256 釘住）。

**降級，不回 5xx**：推論連不上／逾時（`inference_timeout_ms`，預設 3000）→ `inference_unavailable`；
推論拒絕（超過 512 token）→ `inference_rejected`；段落 kNN 失敗 → `chunk_search_failed`；段落 0 筆 →
`no_chunk_hits`；請求要段落但沒有設定 → `chunk_search_not_configured`。降級後走原本的文件向量；
文件向量本身失敗照舊回錯。

**k=200 段去重後只剩 43～97 份文件**（2026-11-30 OSINT 前 12 題實測）。semantic `limit` ≤ 100 時通常夠；
hybrid 要 `limit×3` 的候選池（limit 50 → 150 份），段落路給不滿。

### 評估（2026-11-30，同一批題目、同一個 API，只切換 `retrieval`）

`eval/run_eval.py --set v0|osint --retrieval document|chunk`。四次跑分 semantic 的實際走向與宣告一致
（`semantic_retrieval_counts` 全為 chunk 或全為 document），**0 次降級**。

| 題組 | 路由 | 文件路 R@5 / R@10 / MRR | 段落路 R@5 / R@10 / MRR | 逐題（較好／較差／相同） |
|---|---|---|---|---|
| v0（70 可回答） | semantic | 0.77 / 0.80 / 0.715 | **0.83 / 0.84 / 0.797** | — |
| v0 | hybrid（問句） | 0.77 / 0.80 / 0.715 | **0.83 / 0.84 / 0.797** | — |
| v0 | hybrid_kw（關鍵字） | 0.87 / 0.91 / 0.835 | 0.90 / 0.93 / **0.815** | 5／11／68 |
| OSINT（38 可回答） | semantic | 0.45 / 0.50 / 0.354 | 0.47 / **0.61** / 0.351 | 12／8／27 |
| OSINT | hybrid（問句） | 0.47 / 0.53 / 0.335 | **0.39** / 0.61 / 0.325 | — |
| OSINT | hybrid_kw（關鍵字） | 0.61 / 0.71 / 0.460 | **0.53 / 0.68 / 0.428** | 6／12／29 |

v0 semantic 的段落路與 M2-4 直接打 OpenSearch 的 `chunk_knn`（0.83 / 0.86 / 0.799）幾乎相同；
差異來自 M2-4 在 kNN 內用評估範圍的 document id 過濾，API 不過濾。

**hybrid 變差的原因（已排除一個假設）**：我原本推測是段落路候選文件數不足（見上），讓 RRF 少了向量那邊的
候選。實測 top10 裡帶 `bm25_rank` 的比例兩條路幾乎相同（OSINT hybrid_kw 0.773 vs 0.767），**這個推測不成立**。
逐題看變差的題目：正確文件的 BM25 名次兩條路**完全一樣**，是段落路給它的向量名次較低，被其他 BM25 文件超過。
變差的多是 1～3 個詞的關鍵字查詢——短關鍵字對 300 token 段落的向量比對，推測不如對整篇文件向量（未驗證）。

**測試**：純邏輯（去重、預設判斷、降級字串）在 `chunk_search.rs` 單元測試。對真實 OpenSearch＋osint-inference 的
`crates/core-api/tests/chunk_search_api_e2e.rs` 標 `#[ignore]`（`SemanticSearchState` 建立時要 ml-commons 兩個模型
DEPLOYED，CI 沒有）；改到這裡要在本機跑 `cargo nextest run -p core-api --run-ignored only`。它涵蓋：命中段落正確、
同文件只出現一次、metadata 補回、hybrid 帶 chunk、`retrieval` 覆寫、推論不在時 200＋`inference_unavailable`、
段落 index 不存在時 `no_chunk_hits`。改壞去重邏輯（保留最後一段而非第一段）時這支與單元測試都會紅（2026-11-30 實測）。

**因此預設值分路由**：`semantic_default = true`、`hybrid_default = false`。hybrid 走段落要請求帶
`"retrieval": "chunk"`。題數小（OSINT 可回答 38 題，單題 2.6 個百分點），結論只在這兩個題組上成立。

### 三路融合 `retrieval: "fused"`（2026-12-01，可選）

`search_hybrid::fuse_three`：BM25（`bm25_weight`）＋文件向量（`vector_weight/2`）＋段落向量（`vector_weight/2`）。
向量權重對半分，是為了讓「向量訊號」總權重與兩路時相同，不會因為多一路就壓過 BM25。三路用 `tokio::join!` 並行；
段落路走 `chunk_leg_only`（不自己退回文件路），失敗時整個請求退回 `fuse_ranks` 兩路，回應 `retrieval: "document"`。
`chunk_rank` 型別是 `Option<Option<u32>>`：非 fused 模式省略欄位，fused 模式沒命中是 `null`——既有回應形狀不變。
Metrics：`osint_hybrid_search_fused_requests_total`、`osint_hybrid_search_fused_latency_ms_sum`（另外也計入一般 hybrid 計數）。

**為什麼不做使用者原本提的「分數低於門檻自動切段落、比分數取高者」**：兩條向量路分數尺度不同
（英文文件路 MiniLM `1/(1+l2)` top1 中位約 0.54，段落 e5 cosine 約 0.93），直接比高低幾乎全選段落路；
門檻切換在中文子集上，0.93 ≈ 文件路、0.95 ≈ 段落路，沒有任何門檻在兩題組同時勝出，題數小定門檻是過擬合。

**實測**（同一 API、同一題組 hybrid limit 10，每題三種模式各打一次、交錯順序；開發環境，0 次降級）：

| 題組 | 模式 | 問句 R@5 / R@10 / MRR | 關鍵字 R@5 / R@10 / MRR | 延遲中位 / P95 |
|---|---|---|---|---|
| v0 | document | 0.76 / 0.79 / 0.700 | 0.87 / 0.90 / 0.832 | 174 / 303 ms |
| v0 | chunk | **0.83 / 0.84 / 0.797** | **0.90 / 0.93** / 0.815 | **131 / 147 ms** |
| v0 | fused | 0.80 / 0.81 / 0.772 | 0.87 / 0.91 / 0.830 | 285 / 408 ms |
| OSINT | document | **0.45** / 0.50 / **0.326** | 0.58 / **0.71** / 0.457 | 261 / 298 ms |
| OSINT | chunk | 0.39 / **0.61** / 0.325 | 0.50 / 0.68 / 0.427 | **130 / 150 ms** |
| OSINT | fused | 0.42 / 0.50 / 0.310 | **0.63** / 0.68 / 0.457 | 285 / 387 ms |

- 沒有一個模式在四組都最好；fused 只在 OSINT 關鍵字 R@5 最高，OSINT 問句反而比 document 差一題。
- **離線模擬（Python 融合）與實測不完全一致**：模擬 OSINT 問句 fused R@5 0.45，實測 0.42。差一題，未追原因。
- fused 延遲是 chunk 路的 2 倍以上：總時間取決於較慢的文件向量路（ml-commons），P95 408 ms 的來源未查。
- 段落路延遲比文件路低，推測是 osint-inference（ONNX）比 ml-commons 推論快（未拆解驗證）。

## 相關文件

- `docs/developer/indexer.md`：index mapping、analyzer 取捨、rebuild
- `docs/user/search.md`：使用者導向的語法說明
- `docs/user/cli.md`：`osint-cli search`
- `docs/user/api.md`：`POST /api/v1/search/semantic`（語意搜尋，SPEC_V0.2 §13）、
  `POST /api/v1/search/hybrid`（RRF 融合，SPEC_V0.2 §15）、
  `GET /api/v1/objects/{id}/similar`（SPEC_V0.2 §16）
- 內部治理文件 API_COMPATIBILITY.md（未隨原始碼公開）
