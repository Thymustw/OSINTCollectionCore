# Core API 使用指南（V0.1）

這份是給**使用 API 的人**看的：怎麼拿到 token、怎麼建立來源與連接器、
怎麼把資料推進來、怎麼查出去。

完整的欄位、狀態碼與設計理由在 `docs/developer/api-skeleton.md`；
這裡只走一條從零到查得到資料的路。

---

## 先讀這段

| | |
|---|---|
| **Base URL** | `http://127.0.0.1:18080/api/v1`（預設綁 loopback） |
| **認證** | `Authorization: Bearer <token>`，每一條 `/api/v1/*` 都要 |
| **角色** | `viewer` 只能讀、`operator` 可以寫、`admin` 可以管 token |
| **寫入的方式** | 上傳原始資料走 `POST /import`；**不能**直接 POST 一份文件（見下方「為什麼沒有 POST /objects」） |
| **每一個寫入動作** | 都會寫進稽核紀錄（誰、從哪個 IP、做了什麼、成功或被拒） |

本機 8080 可能是別的系統（這台機器上是 OpenCTI），所以 Core API 預設是
**18080**。埠號在 `config/default.toml` 的 `[http].bind`。

---

## 1. 拿一把 token

有兩種憑證，都放在同一個 header 裡：

| | JWT | API token |
|---|---|---|
| 長相 | `eyJhbGci…` | `osint_<uuid>.<secret>` |
| 誰發的 | 你自己的簽發流程（密鑰是 `JWT_SECRET`） | `POST /api/v1/tokens`（admin） |
| 存活 | 短期（預設 1 小時） | 長期，可撤銷 |
| 適合 | 人 | 服務、CI、腳本 |

用 admin 身分發一把給服務用的 token：

```bash
curl -s -X POST http://127.0.0.1:18080/api/v1/tokens \
  -H "Authorization: Bearer $ADMIN_JWT" \
  -H 'Content-Type: application/json' \
  -d '{"name":"ci-importer","role":"operator","expires_in_days":30}'
```

回應裡的 `token` 欄位是**唯一一次**能看到明文的地方——伺服器只留 argon2 雜湊，
所以「再顯示一次」在結構上不可能。弄丟了就撤銷重發：

```bash
curl -s -X DELETE http://127.0.0.1:18080/api/v1/tokens/$ID \
  -H "Authorization: Bearer $ADMIN_JWT"      # 204，該 token 立刻失效
```

省略 `expires_in_days` 代表**不會自動到期**（只能撤銷）。那會被單獨記進稽核——
「躺在 CI 設定檔裡三年的 operator token」正是要避免的東西。

之後的例子都假設：

```bash
export TOKEN=...        # operator 以上
export API=http://127.0.0.1:18080/api/v1
```

確認憑證有效：

```bash
curl -s $API/whoami -H "Authorization: Bearer $TOKEN"
# {"subject":"token:ci-importer","role":"operator","auth_method":"ApiToken"}
```

---

## 2. 建一個 Source

Source 是「資料從哪裡來」。所有證據都掛在它底下。

```bash
curl -s -X POST $API/sources \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{
    "name": "某資安部落格",
    "source_type": "rss",
    "base_url": "https://example.org/feed.xml",
    "language": "zh"
  }'
```

`source_type` 必須是這幾個之一：`rss`、`atom`、`static_web`、`rest_api`、
`manual_upload`、`json_import`、`csv_import`。

**要手動上傳檔案的話**，Source 的型別必須與上傳種類相符
（`manual_upload` / `json_import` / `csv_import`）。混用會被擋下來，
理由是：RSS 的 Source 底下混進 CSV 匯入之後，「這個來源的資料怎麼來的」
會得到互相矛盾的答案。

---

## 3. 建一個 Connector

Connector 是「怎麼去拿」。它必須掛在一個已存在的 Source 底下
（`source_id` 不存在會回 422）。

```bash
curl -s -X POST $API/connectors \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{
    "source_id": "'"$SOURCE_ID"'",
    "name": "blog-rss",
    "type": "rss",
    "schedule": "0 */6 * * *",
    "credential_reference": "env:BLOG_TOKEN"
  }'
```

> **密碼不要寫在這裡。** `credential_reference` 與 `proxy_reference` 只接受
> **密鑰的位置**，不接受密鑰本身：
>
> - `env:BLOG_TOKEN` — 從環境變數讀
> - `file:/run/secrets/blog-token` — 從檔案讀
> - `store:vault/osint#blog` — 外部 secret store
>
> 直接填 `hunter2` 或 `https://user:pw@…` 會回 400。這不是龜毛：明文一旦落進
> 資料表，它就會出現在備份、log 與每一次 `GET /connectors` 的回應裡，事後清不乾淨。

看哪些 connector 被停用了：

```bash
curl -s "$API/connectors?enabled=false" -H "Authorization: Bearer $TOKEN"
```

---

## 4. 修改：先讀，再改

`PATCH` 一定要帶 `If-Match`，內容是你剛剛讀到的 `ETag`。

```bash
# 讀，順便拿 ETag
ETAG=$(curl -sI $API/sources/$SOURCE_ID -H "Authorization: Bearer $TOKEN" \
       | awk -F': ' '/^etag/{print $2}' | tr -d '\r')

# 改。只會動到你寫出來的欄位
curl -s -X PATCH $API/sources/$SOURCE_ID \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -H "If-Match: $ETAG" \
  -d '{"enabled": false, "description": null}'
```

- 沒帶 `If-Match` → **428**
- 帶的版本過期（有人在你之後改過）→ **412**，請重新讀一次再改
- body 裡**沒出現的欄位不會被動到**；寫 `null` 代表**清除**那個欄位
- `name` 這類不能為空的欄位寫 `null` 會回 400（不會被默默忽略）

為什麼這麼麻煩：沒有這道檢查的話，兩個人同時修改同一筆時，
後送出的會靜默蓋掉先送出的，而且兩邊都看到「成功」。

---

## 5. 把資料推進來

**上傳檔案**（Manual／JSON／CSV）：

```bash
curl -s -X POST $API/import \
  -H "Authorization: Bearer $TOKEN" \
  -F 'request={"source_id":"'"$SOURCE_ID"'","kind":"csv"};type=application/json' \
  -F 'file=@iocs.csv'
```

流程是：內容先原樣落地成**不可變的 Raw Evidence**（body 存物件儲存），
接著發出 `raw.collected`，由 normalizer 產生 Document。
完整的欄位對映與上限見 `docs/developer/import-api.md`。

### 為什麼沒有「直接建立一份文件」的 API

`POST /objects` 存在，但**一律回 501**。

直接塞一份文件進來，會產生一份**沒有來源證據**的資料：它在列表與搜尋結果裡看起來
完全正常，但當你之後想問「這句話是哪裡來的」時，鏈在第一步就斷了——
而且在那之前不會有任何錯誤訊息。

所以推資料一律走 `/import`：你上傳的那份檔案**本身就是**證據，
連同上傳者與時間一起被記下來。理由的完整版在
`docs/adr/ADR-006-no-direct-object-post.md`。

---

## 6. 查資料

```bash
# 文件列表（預設不含重複轉載）
curl -s "$API/objects?limit=20" -H "Authorization: Bearer $TOKEN"

# 只看資安公告
curl -s "$API/objects?object_type=advisory" -H "Authorization: Bearer $TOKEN"

# 單篇：含來源證據、去重關係、抽出的 IOC
curl -s $API/objects/$DOC_ID -H "Authorization: Bearer $TOKEN"

# 抽出的實體（IP／網域／CVE…）
curl -s "$API/entities?entity_type=vulnerability" -H "Authorization: Bearer $TOKEN"

# 某個實體牽涉到哪些關聯，以及支持這些關聯的證據
curl -s $API/entities/$ENTITY_ID -H "Authorization: Bearer $TOKEN"
curl -s $API/relationships/$REL_ID -H "Authorization: Bearer $TOKEN"

# 原始證據：預設只回 metadata
curl -s $API/raw/$RAW_ID -H "Authorization: Bearer $TOKEN"
curl -s "$API/raw/$RAW_ID?body=true" -H "Authorization: Bearer $TOKEN"   # 連內容一起
```

### 審核實體合併候選

系統找到「可能是同一個實體」的兩筆資料時，會建立一筆**合併候選**（pending）。
全部待審的候選集中在一個佇列：

```bash
# 待審佇列（viewer 以上）。method 可省略，例如 alias／domain／exact_identifier
curl -s "$API/resolution-candidates?status=pending&limit=50" -H "Authorization: Bearer $TOKEN"

# 核准＝合併（operator 以上）。survivor_id 選要留下的那一端（候選的 entity_a_id 或 entity_b_id）
curl -s -X POST $API/resolution-candidates/$CAND_ID/approve \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"survivor_id": "'$KEEP_ID'", "reason": "官方網域相同"}'

# 駁回（operator 以上）。reason 可省略
curl -s -X POST $API/resolution-candidates/$CAND_ID/reject \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"reason": "同名但不同組織"}'
```

- 只有 pending 的候選能核准或駁回；已處理的回 **409**。
- 核准時若合併失敗（例如兩端類型不同、其中一端已經被合併過），候選維持 pending。
- 核准或直接用 `POST /entities/merge` 合併後，這兩個實體之間其他待審候選也會一起標成已確認。
  被併掉的那一端與**其他**實體之間的候選維持 pending，仍在佇列裡，請另外處理。
- 同一對實體重新跑 `POST /entities/{id}/resolve` 會更新待審候選的分數與證據；
  已核准／已駁回的不會被改回 pending。
- 要推翻已完成的合併用 `POST /merge-history/{id}/undo`；撤銷不會把候選改回 pending。

**全文搜尋**用 `POST /search`（條件有巢狀結構，所以用 POST 而不是 query string），
語法見 `docs/user/search.md`。

**語意搜尋**用 `POST /search/semantic`（SPEC_V0.2 §13）。把一句話丟進去，
回的是向量空間裡最近的文件，不是關鍵字命中：

```bash
curl -s $API/search/semantic \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"query": "ransomware campaign against hospitals", "language": "en", "limit": 10}'
```

```jsonc
{
  "hits": [
    {
      "document_id": "…",
      "score": 0.91,                 // k-NN 分數，不是 BM25；見下方限制
      "object_type": "article",
      "matched_section": "body",     // 近似值，不是精確溯源；見下方限制
      "title": "…",
      "source_id": "…",
      "published_at": "2026-09-10T12:00:00Z"
    }
  ],
  "model": "huggingface/sentence-transformers/all-MiniLM-L6-v2",
  "model_version": "89b6737c…"       // 內容雜湊，不是 ml-commons 的 "1"
}
```

三件這條路由**現在做不到**、而且不會報錯的事：

1. **語言要你自己帶。** 沒有自動偵測。省略 `language` 會走多語 e5，
   只搜得到 `embedding_multi` 有值的文件——只寫了英文 MiniLM 向量的文件
   會靜默消失。英文請帶 `"language": "en"`。
2. **`matched_section` 是近似值。** 每份文件每個語言空間只有一個向量欄位，
   title 與 body 共用、body 後寫蓋過 title。系統沒辦法回答「這次命中是靠
   title 還是 body」，只能告訴你這份文件目前那個欄位裡放的是哪一種內容。
3. **不要拿這裡的 `score` 跟 `POST /search` 的 `score` 比大小。**
   一個是 cosine／l2 最近鄰，一個是 Lucene BM25，尺度不同。
   融合請用下面的 hybrid search。

沒接上 OpenSearch 或 ml-commons 模型未部署時，**只有這條路由**回 503，
全文搜尋不受影響。viewer 即可。目前只查文件（`osint-documents`），不查實體。

**段落檢索（語意搜尋預設開啟，M3-1）**：向量路預設改查**段落向量**（`osint-chunks`）。每份文件被切成約
300 token 的段落各自有向量，查詢時取最像的 200 段、依文件去重（每份文件取分數最高那一段）。
長文的重點在後段時也找得到，回應會告訴你**是哪一段**命中：

```jsonc
{
  "hits": [
    {
      "document_id": "…",
      "score": 0.95,                 // 命中段落的分數
      "matched_section": "body",     // 意義不變（仍是文件層級的近似值）
      "title": "…",
      "chunk": {                     // 段落路才有
        "chunk_id": "…",
        "seq": 3,                    // 文件內第幾段（從 0 起）
        "text": "Crazyhunter 此勒索軟體集團近期針對…",
        "score": 0.95
      }
    }
  ],
  "model": "multilingual-e5-small-int8",
  "model_version": "osint-inference",
  "retrieval": "chunk",            // 實際走的路：chunk 或 document
  "degraded_reason": null          // 要段落卻退回文件時才有值，見下表
}
```

- 段落路**一律用多語 e5**，`language` 不影響它（`language` 只在文件路決定模型）。
- 想要舊行為：請求帶 `"retrieval": "document"`；全站預設改 `[search_chunks].semantic_default = false`。
- 段落路需要 `osint-inference` 服務。它不在、或段落還沒回填時**不會回 5xx**，改走文件向量並標明原因：

| `degraded_reason` | 意思 | 怎麼處理 |
|---|---|---|
| `inference_unavailable` | osint-inference 連不上、逾時（預設 3 秒）或 5xx | 檢查 `osint-inference` 容器與 `/ready` |
| `inference_rejected` | 查詢被推論服務拒絕（例如超過 512 token） | 縮短查詢 |
| `chunk_search_failed` | `osint-chunks` 查詢失敗 | 看 osint-api log |
| `no_chunk_hits` | 段落 index 沒有任何結果 | 段落還沒回填，見 `GET /api/v1/ops/chunks` |
| `chunk_search_not_configured` | 請求要 `chunk` 但 API 沒有段落設定 | 檢查 `[search_chunks]` |

評估集實測（同一批題目，文件路 vs 段落路）見 `docs/developer/search-api.md`「段落檢索」。

**混合搜尋**用 `POST /search/hybrid`（SPEC_V0.2 §15）。同時跑 BM25 全文與
語意 k-NN，再用 **RRF（Reciprocal Rank Fusion）** 融合排名，不是把兩種分數
加權相加——尺度不同，硬加沒意義。公式是
`fused_score = Σ weight_i / (60 + rank_i)`；`60` 是 RRF 論文與
Elasticsearch／OpenSearch 內建 RRF 的預設 k。文件沒出現在某條訊號裡就不計
那一項（不是給一個很差的排名）。

```bash
curl -s $API/search/hybrid \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"query": "ransomware campaign against hospitals", "language": "en", "limit": 10}'
```

```jsonc
{
  "hits": [
    {
      "document_id": "…",
      "title": "…",
      "object_type": "article",
      "source_id": "…",
      "published_at": "2026-09-10T12:00:00Z",
      "fused_score": 0.0325,
      "bm25_rank": 1,          // 從 1 開始；沒出現在該訊號就是 null
      "vector_rank": 2
    }
  ]
}
```

`language` 只影響向量那條訊號要嵌入哪個模型（規則與語意搜尋相同），BM25
那條跟語言無關。兩條訊號各自先抓 `limit × 3` 筆再融合、截斷到 `limit`。

向量訊號**預設仍用文件向量**；請求帶 `"retrieval": "chunk"` 才改用段落（回應的 `retrieval`、
`degraded_reason`、每筆的 `chunk` 與語意搜尋相同，只被 BM25 找到的文件沒有 `chunk`）。
預設不開，是因為 2026-11-30 評估在 OSINT 題組上 hybrid 走段落反而變差（問句 R@5 0.47→0.39、
關鍵字 R@5 0.61→0.53），細節見 `docs/developer/search-api.md`「段落檢索」。

`"retrieval": "fused"`（只有 hybrid）：BM25、文件向量、段落向量**三路**一起融合，兩條向量路各分一半
`vector_weight`。每筆多一個 `chunk_rank`（段落那一路的排名，沒命中是 `null`），`vector_rank` 是文件向量那一路。
推論服務不在時降級成一般兩路融合：回應 `retrieval: "document"`＋`degraded_reason`，不帶 `chunk_rank`。
`/search/semantic` 收到 `fused` 回 400。**可選，不是預設**：實測有升有降，延遲較高（見 developer 文件）。

V0.2 **只有兩個訊號真的有算**：`[search_hybrid].bm25_weight` 與
`vector_weight`（預設都是 1.0）。另外四個
（`entity_match_weight`／`recency_weight`／`source_score_weight`／
`confidence_weight`）**完全沒有對應的排名清單**——不是「權重設 0 但其實有算」。
設成非 0 時 osint-api 啟動會打 warning，排序不會變。

`search` 或 `semantic_search` 任一沒接上，這條整條回 503，訊息會講是哪一個。
viewer 即可。

**相似文件**用 `GET /objects/{id}/similar`（SPEC_V0.2 §16）。拿這份文件自己的
向量找最近鄰，不需要再 embed 一次查詢文字：

```bash
curl -s "$API/objects/$DOC_ID/similar?limit=10" -H "Authorization: Bearer $TOKEN"
```

```jsonc
{
  "hits": [
    {
      "document_id": "…",
      "score": 0.88,            // k-NN 分數，不是 BM25
      "object_type": "article",
      "title": "…",
      "source_id": "…",
      "published_at": "2026-09-10T12:00:00Z"
    }
  ]
}
```

自己不會出現在清單裡。還沒被 embedding-worker 處理（沒有向量）時回 200、
`hits: []`，不是錯誤。文件不存在回 404。已被判為重複的文件回 **409**——
請改打 canonical id（`GET /objects/{id}` 對 duplicate 仍是 200，所以不是
404）。沒接上 ml-commons 時回 503（跟語意搜尋同一組依賴）。viewer 即可。

### 翻頁

所有列表都長這樣：

```json
{"items": [ ... ], "next_cursor": "0199c0de-..."}
```

把 `next_cursor` 放回 `?cursor=` 就是下一頁；`null` 代表沒有了。
`limit` 預設 20、最大 100（填更大不會報錯，會被夾回 100）。

> **不要用「筆數」判斷有沒有資料。** 明細回應裡的關聯清單（collection 的成員、
> relationship 的 evidence、entity 的關聯數）上限都是 100，
> 旁邊有一個 `*_truncated` 欄位告訴你「還有更多」。
> `relationship_count` 在 truncated 時代表「至少這麼多」，不是總數。

### 為什麼 `/events` 是空的

這是**正常的**。V0.1 只定義了事件模型，沒有做自動事件偵測，
所以那張表目前沒有任何寫入者。它回空清單或 404 不代表故障。

---

## 7. 出事的時候

```bash
# 後端服務活著沒有（任一掛掉整體回 503，並指出是哪一個；含 neo4j HTTP 與 neo4j_bolt）
curl -s -o /dev/null -w '%{http_code}\n' $API/ops/health -H "Authorization: Bearer $TOKEN"
curl -s $API/ops/health -H "Authorization: Bearer $TOKEN"

# 圖投影 lag／rebuild，以及 PG 對 Neo4j 的數量對帳 counts（沒接 Neo4j 回 503；counts 查不到時是 null 並附 counts_error）。
# counts.*.diff = 圖上 − PG：負＝圖上少、正＝圖上多；判讀見 docs/operations/OPERATIONS.md「圖投影計數對帳」
curl -s $API/ops/graph -H "Authorization: Bearer $TOKEN"

# 段落向量有沒有跟上段落表（沒接 Postgres 或 OpenSearch 回 503）。
# missing_vectors／extra_vectors 在寫入進行中會跳動，穩定後才有意義；段落向量目前還沒被搜尋使用
curl -s $API/ops/chunks -H "Authorization: Bearer $TOKEN"

# AI / Discovery 讀側（沒接 Postgres 回 503）。這是設定值與近似 backlog，不是即時 GPU 負載
curl -s $API/ops/discovery -H "Authorization: Bearer $TOKEN"

# 這個 API 行程用了多少記憶體與 CPU
curl -s $API/ops/metrics -H "Authorization: Bearer $TOKEN"

# 哪些連接器沒在採集、是不是還在失敗退避
curl -s $API/ops/connectors -H "Authorization: Bearer $TOKEN"

# 來源修好後立刻結束退避（operator；不清上次錯誤訊息）
curl -s -X POST $API/ops/connectors/$CONNECTOR_ID/reset-backoff \
  -H "Authorization: Bearer $TOKEN"

# 哪些工作失敗了
curl -s "$API/jobs?status=failed" -H "Authorization: Bearer $TOKEN"

# 重試一個失敗的工作（只有 failed 的可以，其他狀態回 409）
curl -s -X POST $API/jobs/$JOB_ID/retry -H "Authorization: Bearer $TOKEN"
```

`/ops/health` 的回應裡有兩組名單，意思不一樣：

- `unhealthy` — 接上了但**壞掉**：去看那個服務
- `not_configured` — **根本沒接**：去看設定檔

重試會把工作轉成 `retrying`（不是 `queued`），然後立刻重新派工。
用 `retrying` 是為了讓 `retry_count` 累加得起來——否則「這個工作重試過幾次」
會在每次重試時被抹掉。

---

## 常見錯誤碼

| 碼 | 意思 | 你要做什麼 |
|---|---|---|
| 401 | 沒帶 token，或 token 無效／過期／已撤銷 | 換一把 |
| 403 | 角色不夠（viewer 想寫） | 用 operator 以上的憑證 |
| 409 | 你指定的 id 已經存在；或工作狀態不允許重試；或合併候選已不是 pending | 改用 PATCH、或省略 id；候選請重新讀取狀態 |
| 412 | 有人在你讀取之後改過這筆 | 重新讀一次，再套用你的改動 |
| 413 | 要拿的原始內容太大 | 去掉 `?body=true`，或請管理者調高上限 |
| 422 | 你引用的資源不存在（例如 connector 的 source） | 先建立它 |
| 428 | PATCH 沒帶 `If-Match` | 先 GET 拿 `ETag` |
| 503 | 後端沒接上 | 看訊息裡提到的環境變數 |

錯誤回應一律是這個形狀，`message` 會講下一步：

```json
{"error": "precondition_failed", "message": "If-Match 與目前的版本不符：…請重新 GET 一次…"}
```

---

## 相關文件

- 完整 API 參考（欄位、所有狀態碼、設計理由）：`docs/developer/api-skeleton.md`
- 上傳格式與欄位對映：`docs/developer/import-api.md`
- 搜尋語法：`docs/user/search.md`
- 本機唯讀查詢工具：`docs/user/cli.md`
- 為什麼沒有 `POST /objects`：`docs/adr/ADR-006-no-direct-object-post.md`
