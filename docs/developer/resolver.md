# Resolver（V0.2 Phase 1c）

對應內部規格 V0.2 §5（Resolution Candidate）、§6（Resolution Methods）。

```text
crates/resolver    函式庫；HTTP 入口在 osint-api
```

給 Entity 跑 resolution method，產出 `ResolutionCandidate` 寫進 canonical store。
**不做事件消費／發布**——`entity.resolution.requested`／`completed` 是之後 Phase 1h。

## 方法狀態

SPEC §6 列了十種方法（`core_model::RESOLUTION_METHODS` 是拼法來源，不是白名單）。

| 方法 | 狀態 | 為什麼現在做／不做 |
|---|---|---|
| `normalized_name` | **已實作，接進 `resolve_entity` 聚合** | 資料在既有 `entities` 表，`find_entity_by_normalized_name` 就能查 |
| `exact_identifier` | 純函式 helper + entity-worker 呼叫端 | 見下文；寫入衝突時組候選，不是掃描式方法 |
| `alias` | **已實作，接進 `resolve_entity` 聚合** | 讀 `entity_aliases`；V0.2 還沒有生產寫入者，真實表可能仍空 |
| `domain` | **已實作（走 Relationship，接進 `resolve_entity` 聚合）** | 見下文；舊版 identifier 反查是結構性死碼 |
| `url` | **已併入 `domain`，函式退場** | URL／Email 共用網域都由 entity-worker 寫成 Relationship |
| `account_handle` | **已實作，接進 `resolve_entity` 聚合** | 跨平台同 handle（namespace 字串不同，UNIQUE 擋不住）；分數 0.35 |
| `email`／`external_id` | **刻意不做** | 訊號已被 `exact_identifier` 寫入衝突機制蓋掉（entity-worker 寫 `email`／`cve` namespace 時，UNIQUE 撞號會直接觸發 `exact_identifier` 候選）。批次掃描版本會是跟舊版 `check_domain` 一樣的結構性死碼 |
| `semantic_similarity` | **已實作**；`resolve_entity` 仍聚合，另有獨立入口 `resolve_semantic_similarity` | 暴力 cosine，只適合驗證 plumbing；門檻 `SEMANTIC_SIMILARITY_THRESHOLD`。獨立入口預留給 Phase 3 接 ml-commons |
| `graph_context` | **已實作，獨立成 `GraphContextResolver`** | 只依賴 `GraphStore`，不查 Entity 本體；門檻 `GRAPH_CONTEXT_THRESHOLD`。不進 `resolve_entity`，避免 Neo4j 斷線拖累另外幾個方法 |
| `reference_list` | **已實作，接進 `resolve_entity` 聚合（要注入才跑）**（ADR-018 M-c，2026-12-09） | 不在 SPEC §6 十種之內，是 ADR-018 多段方法的第 1 段。兩個同型別 Entity 在本機參考名單裡對到同一筆 entry；分數 0.80／歧義 0.45。見下方「`reference_list`」 |

`resolve_entity` 聚合五個只需要 Postgres 的既有方法，外加有接上才跑的 `reference_list`。`graph_context` 走獨立的 `GraphContextResolver`／獨立 endpoint。`semantic_similarity` 雖然還在 `ResolverService` 上，但也有獨立呼叫 `resolve_semantic_similarity`；Phase 3 接 ml-commons 時若也需要解耦合，可以比照 `GraphContextResolver` 再抽一次。

## HTTP API

`osint-api` 把 `ResolverService` 放進
`AppState.resolver: Option<SharedResolverService>`
（`Arc<ResolverService<PostgresCanonicalStore, MockEmbeddingProvider>>`）。
組裝時注入的是 `MockEmbeddingProvider::unsupported()`：

- `check_semantic_similarity` 誠實回空（不是假造相似度）

`graph_context` **不**在這個 service 上。它走獨立欄位
`AppState.graph_resolver: Option<SharedGraphContextResolver>`
（`Arc<GraphContextResolver<PostgresCanonicalStore, Neo4jStore>>`）。
Neo4j 沒接上時這個欄位是 `None`，**只有**
`POST /api/v1/entities/{id}/resolve/graph-context` 回 503，
不影響 `POST /entities/{id}/resolve` 的另外幾個方法。這是刻意拆開的設計。

因此 `POST /api/v1/entities/{id}/resolve` **目前會真的產生候選的**是
`normalized_name`／`alias`／`domain`／`account_handle`。
`semantic_similarity` 在 API 組裝路徑上仍因 mock embedder 而誠實回空。
這不是 workaround，是已知限制——等 ml-commons adapter 接上才會補齊。
`reference_list` 在 `[resolver.reference_list] enabled = true`（預設）時也會產生候選，
前提是名單已匯入、而且有同型別的 Entity 名稱對得上（見下方「`reference_list`」的限制）。

| 方法 | 路徑 | 角色 | 成功碼 |
|---|---|---|---|
| POST | `/api/v1/entities/{id}/resolve` | operator | 200（這次新寫入的候選；不含 graph_context） |
| POST | `/api/v1/entities/{id}/resolve/graph-context` | operator | 200（這次新寫入的 graph_context 候選；Neo4j 沒接上回 503） |
| GET | `/api/v1/entities/{id}/resolution-candidates` | viewer | 200（cursor 分頁，`?status=`） |
| GET | `/api/v1/resolution-candidates` | viewer | 200（全域待審佇列；cursor 分頁，`?status=`、`?method=`） |
| POST | `/api/v1/resolution-candidates/{id}/approve` | operator | 200（執行 merge＋候選 confirmed，見 `merge.md`） |
| POST | `/api/v1/resolution-candidates/{id}/reject` | operator | 200（pending → rejected） |

Entity 不存在回 404。成功與失敗都寫稽核
（`entity.resolve`／`entity.resolve_graph_context`）。
請求／回應形狀見 `docs/developer/api-skeleton.md`。

## `ResolverService`

```text
ResolverService<S: RelationalStore, E: EmbeddingProvider>
  new(store, embedder)
  with_reference_lists(ReferenceListWiring { store, config }, Option<MetricsRegistry>) -> Self
  reference_list_enabled() -> bool
  resolve_entity(entity_id) -> Result<Vec<ResolutionCandidate>, ResolverError>
  resolve_semantic_similarity(entity_id) -> Result<Vec<ResolutionCandidate>, ResolverError>
  check_normalized_name(entity) -> Result<Vec<ResolutionCandidate>, ResolverError>
```

- `resolve_entity` 先 `get_entity`。找不到回 `ResolverError::EntityNotFound`，不 panic。
- 聚合順序：`normalized_name` → `alias` → `domain` → `semantic_similarity` → `account_handle`
  → `reference_list`（有接上才跑）。**不含** `graph_context`（見下方 `GraphContextResolver`）。
- 組好的 candidate 經 `persist_candidate` 寫入，底層是
  `upsert_resolution_candidate`（依 `(a, b, method)` upsert，ADR-018 M-a），回
  `PersistOutcome`：
  - `Inserted`：第一次出現，以傳入值插入。
  - `Refreshed`：既有列仍 pending，**score／evidence 刷新為這次的值**，`id` 沿用第一次的。
  - `AlreadyReviewed`：既有列已被人工或自動處理（confirmed／rejected／auto_confirmed），
    **完全不動**——重跑不會把人審過的打回 pending、也不會改掉審核時看到的分數。

  HTTP 回應只含 `Inserted`（維持「這次新寫入」的契約）。
  ADR-018 之前這裡用 `put_resolution_candidate`（`ON CONFLICT (id)`），每次新 id，
  重跑必撞 `(a,b,method)` UNIQUE 回 `Conflict` 被吞掉，score／evidence 永遠不更新。
  現在 `Conflict` **不再吞**，所有 storage 錯誤用 `?` 往上傳播——**唯一的例外是
  `reference_list` 的查詢**：它出錯時降級（見下方「`reference_list`」），候選寫入的錯誤仍照常傳播。
- `check_normalized_name`／`check_alias`／`check_domain`／`check_semantic_similarity`／
  `check_graph_context`／`check_account_handle`／`check_reference_list` **不寫 store**，只組候選；寫入由
  `resolve_entity`／`resolve_semantic_similarity`／`GraphContextResolver::resolve`
  經共用的 `persist_candidate` 負責。
- `resolve_semantic_similarity` 是獨立入口：先 `get_entity`（找不到同樣回
  `EntityNotFound`），再跑 `check_semantic_similarity`、persist。預留給 Phase 3。
- `SEMANTIC_SIMILARITY_THRESHOLD = 0.85`、`GRAPH_CONTEXT_THRESHOLD = 0.5` 是合理預設，
  之後應該可設定，不是最終定案。

### `normalized_name` 規則

對 `ALL_ENTITY_TYPES`（目前 17 個變體：SPEC §10 原有型別＋STIX 對應的 ThreatActor／Malware／Indicator＋V0.3 的 Product）逐一
`find_entity_by_normalized_name(type, entity.normalized_name)`。

- **跳過 entity 自己的 `entity_type`**。同 type 同名在 UUID v5 自然鍵下去重後
  已經是同一個 Entity；仍做防禦：查到 `id` 等於自己也跳過。
- 跨 type 命中：`score = 0.40`、`method = "normalized_name"`、
  `status = pending`、`id = Uuid::now_v7()`、`reviewed_at = None`。
- pair 用 `ResolutionCandidate::ordered_pair` 排序（migration 0007 CHECK
  `entity_a_id < entity_b_id`）。
- evidence：

```json
{
  "method": "normalized_name",
  "normalized_name": "...",
  "entity_a_type": "...",
  "entity_b_type": "...",
  "match_type": "cross_type_exact"
}
```

`entity_a_type`／`entity_b_type` 對齊排序後的 a／b，不是傳入參數的順序。

0.40 是弱訊號：Person「acme」與 Organization「acme」同名不代表同一實體，
只夠進 Review，遠不到 `auto_confirmed`。

## `alias`／`domain`

```text
check_alias(store, entity)           -> Result<Vec<ResolutionCandidate>, ResolverError>
check_domain(store, entity)          -> Result<Vec<ResolutionCandidate>, ResolverError>
check_account_handle(store, entity)  -> Result<Vec<ResolutionCandidate>, ResolverError>
```

兩個都是自由函式，**不寫 candidate 表**；`resolve_entity` 會呼叫它們再 persist。
pair 用 `ResolutionCandidate::ordered_pair` 排序，`status = pending`、
`id = Uuid::now_v7()`、`reviewed_at = None`。

### `alias` 規則

1. `list_entity_aliases_by_entity(entity.id, 100)` 取這個 Entity 的 alias。
2. 對每個 alias 文字 `find_entity_aliases_by_text`（精確比對，不做大小寫折疊）。
3. 過濾掉 `entity_id == entity.id`（不對自己產生候選）。
4. 同一對因多個共用 alias 命中多次時只留第一筆，`evidence` 不合併所有 alias。
5. 命中：`score = 0.55`、`method = "alias"`。

evidence：

```json
{
  "method": "alias",
  "shared_alias": "...",
  "entity_a_alias_confidence": 0.9,
  "entity_b_alias_confidence": 0.7
}
```

`entity_a_alias_confidence`／`entity_b_alias_confidence` 對齊排序後的 a／b，
取自兩邊各自 alias 列的 `confidence`。

0.55 是中等訊號：同一個顯示名稱出現在兩個 Entity 上夠進 Review，不到自動合併。
V0.2 還沒有 `entity_aliases` 的生產寫入者，真實表可能仍空——空 `Vec` 多半是「沒資料」，
不要讀成「確定沒有同一實體」。

### `domain` 規則（走 Relationship）

舊版對自己列上的 `namespace="domain"` identifier 做 `find_entity_identifier_owner`。
`(namespace, normalized_value)` UNIQUE 保證一個值只有一個 owner，而這個 owner
一定就是查詢者自己——**已用真實 PostgreSQL 驗證為結構性死碼**，不是測試 double
種不出資料。舊版 `check_url` 唯一會命中的路徑是正規化不一致的意外邊緣案例
（結尾斜線），不是設計要抓的訊號。

真正該比的訊號已經在 `relationships` 表：entity-worker 抽到 Email／URL 時會衍生
Domain Entity，並寫 `Email --AssociatedWith--> Domain` 或 `URL --BelongsTo--> Domain`
（`source` 是 Email／URL，`target` 是 Domain）。兩份文件抽到指向同一個網域的
Email／URL 會因 UUID v5 自然鍵收斂到同一個 Domain Entity，所以「共享網域」
這件事已經完整記錄。

新版步驟：

1. `list_relationships_by_object(entity.id, 100)`，留下 `AssociatedWith`／`BelongsTo`，
   另一端視為衍生 Domain Entity。
2. 對每個 Domain 再 `list_relationships_by_object(domain_id, 100)`，找其他一端。
3. 跳過自己；同一對因多個共用 Domain 命中多次時只留第一筆。
4. 命中：`score = 0.30`、`method = "domain"`。

evidence：

```json
{
  "method": "domain",
  "shared_domain_entity_id": "<domain entity uuid>",
  "relationship_types": ["associated_with", "belongs_to"]
}
```

`relationship_types` 是兩段邊各自的 type 字串：第一段是查詢 Entity 連到 Domain 的
那條，第二段是另一端連到同一個 Domain 的那條。方便 Review 判斷是 email 還是 url
牽的線；不合併所有可能路徑。

0.30 是弱訊號（共用網域基礎設施不代表同一實體）。

`AssociatedWith`／`BelongsTo` 目前**不是**專屬於 domain 衍生（`RelationshipType`
是共用列舉）。V0.2 只有 entity-worker 會寫這兩種 type；之後有其他寫入者要再檢視，
否則會把非 domain 的關聯誤當成共用網域。

`url` 方法已併入這條路徑，函式本體退場。SPEC §6 清單仍保留 `"url"` 這個名字，
只是 crate 不再實作獨立掃描。

### `account_handle` 規則

只對 `EntityType::Account` 有意義。非 Account 直接回空，**不查 store**。

1. `list_entity_identifiers_by_entity(entity.id, 100)`，只留 namespace 以 `_handle`
   結尾的（`github_handle`／`twitter_handle`／`telegram_handle`）。
2. 對每個 handle 的 `normalized_value` 呼叫
   `find_entity_identifiers_by_normalized_value`（**不限 namespace**）。
3. 丟掉自己、丟掉同 namespace（同平台不是這個方法要抓的訊號；生產路徑上
   UNIQUE 本來就擋得掉，記憶體 double 沒有 UNIQUE，所以顯式排除）、
   丟掉對方 namespace 不是 `_handle` 的列（`email` 碰巧同字串不算帳號）。
4. 同一對因多個平台命中多次時只留第一筆。
5. 命中：`score = 0.35`、`method = "account_handle"`。

0.35 放在 `domain`（0.30）之上、`alias`（0.55）之下：同一個 username 出現在
GitHub 與 Twitter 比「剛好共用一台主機」稍強一點，但仍遠不到能自動合併。
SPEC §6 明文禁止只因同 username 就判定同一真實人物。

evidence：

```json
{
  "method": "account_handle",
  "handle": "alice",
  "entity_a_namespace": "github_handle",
  "entity_b_namespace": "twitter_handle",
  "warning": "SPEC §6 禁止僅依 username 判定同人"
}
```

`entity_a_namespace`／`entity_b_namespace` 對齊排序後的 a／b。

這個方法能做，是因為跨平台 namespace 字串不同，UNIQUE 擋不住
`github_handle=alice` 與 `twitter_handle=alice`。同 namespace 的訊號
（兩個 Entity 都寫 `email=alice@x`）走 `exact_identifier` 寫入衝突，
不要再做一批掃描。

## `email`／`external_id`（刻意不做）

這兩個方法的「兩個 Entity 宣稱同一個值」訊號，早就被 `exact_identifier`
蓋掉：entity-worker 寫 `email`／`cve` namespace 時，撞到
`entity_identifiers` 的 `(namespace, normalized_value)` UNIQUE 就會觸發
衝突候選。做一個批次掃描版本會是第二個舊版 `check_domain` 式的死碼——
同一個 UNIQUE 保證「查自己 identifier 的目前 owner」永遠是自己。

SPEC §6 清單仍保留這兩個名字，crate 不再實作獨立掃描，也不要把「未做」
讀成待辦。

## `semantic_similarity`

```text
check_semantic_similarity(store, embedder, entity, threshold)
  -> Result<Vec<ResolutionCandidate>, ResolverError>
```

同 type 的 Entity 用 embedding cosine 比對。**不寫 candidate 表**；
`resolve_entity` 與獨立入口 `resolve_semantic_similarity` 都用
`SEMANTIC_SIMILARITY_THRESHOLD`（0.85）呼叫。

### 跳過 identity-type

`Domain`／`Hostname`／`Ip`／`Url`／`Email`／`Hash` 的 name 本身就是識別碼，
「192.168.1.1」跟「192.168.1.2」語意相近不代表同一實體。這類直接回空 Vec，
**不呼叫** embedder、也不查 store。

### 怎麼比

1. 組合文字：優先 `entity.name`；`description` 是 `Some` 時用
   `"{name}: {description}"`。
2. `EmbeddingRequest { kind: Passage, language: None }`。語言偵測不在這個
   函式範圍（簡化，不是遺漏）；`None` 走多語模型。
3. `embedder.embed`。`StorageError::UnsupportedCapability` → 記一行 info、
   回空 Vec，**不是錯誤**（還沒接 ml-commons 時的預期路徑）。其他錯誤往上傳播。
4. `list_entities_by_type(Some(entity.entity_type), None, 100)` 取同 type
   其他 Entity。過濾掉自己，對每個候選同樣組文字、embed、算 cosine。
5. `cosine >= threshold` 才組候選：
   - `score = cosine * 0.8`
   - `method = "semantic_similarity"`
   - `status = pending`、`id = Uuid::now_v7()`、`reviewed_at = None`
   - pair 用 `ResolutionCandidate::ordered_pair` 排序
   - evidence：

```json
{
  "method": "semantic_similarity",
  "cosine_similarity": 1.0,
  "model": "intfloat/multilingual-e5-small-int8",
  "embedding_kind": "passage"
}
```

`model` 來自 `embedder.model_for(None)`（語言固定 `None` 時的那一個）。

### 效能限制

一次最多拉 100 筆同 type Entity **逐一 embed**。這是暴力比對，只適合驗證
邏輯正確，不是效能設計。真實規模需要 ANN／embedding index。超過 100 的列
這次看不到，靜默漏比——不要把空結果讀成「沒有相似實體」。

單元測試用 crate 內記憶體 `RelationalStore` double +
`storage_core::mock::MockEmbeddingProvider`，不打真實 DB 或真實 embedding
服務。mock 向量**不是**真語意：相同文字 cosine ≈ 1.0 可以斷言，不同文字
的 cosine 是偽隨機的，不要斷言「一定不命中」。真實語意品質要接上
ml-commons adapter 才能驗證。

## `graph_context`

```text
check_graph_context(graph, entity_id, threshold) -> Result<Vec<ResolutionCandidate>, ResolverError>
```

純圖結構比對，**不吃 `RelationalStore`、不寫 candidate 表、不查 Entity 本體**。
`GraphContextResolver::resolve` 用 `GRAPH_CONTEXT_THRESHOLD`（0.5）呼叫，
**不**由 `resolve_entity` 聚合。

```text
GraphContextResolver<S: RelationalStore, G: GraphStore>
  new(store, graph)
  resolve(entity_id) -> Result<Vec<ResolutionCandidate>, ResolverError>
```

- 先 `get_entity`。找不到回 `ResolverError::EntityNotFound`，與 `resolve_entity` 一致。
- 再 `check_graph_context`，命中的候選經 `persist_candidate` 寫入。
- HTTP 入口是 `POST /api/v1/entities/{id}/resolve/graph-context`。Neo4j 沒接上
  這條路由回 503，訊息會講明這不影響 `POST /entities/{id}/resolve`。

### 候選集合怎麼產生

1. `GraphTraversalOptions { max_hops: 1, 其餘 Default／None }` 取 A 的一跳鄰居 `N(A)`。
   空集合直接回空 Vec——沒鄰居就沒有 graph context 可比。
2. 對每個 B ∈ `N(A)` 再取 `N(B)`，把「不是 A、也不是 A 的鄰居」的節點收成候選 C
   （A 的鄰居的鄰居，2-hop）。
3. **候選數量上限 50。** 超過就截斷並 `warn`。這是**效能上限、不是精確窮舉**：
   hub 節點的 2-hop 會爆炸，漏比是刻意的，不要把「沒產出候選」讀成「圖上沒有相似節點」。

Mock 把邊當無向處理（與 `GraphStore` 契約一致），所以菱形 A—B、A—C、D—B、D—C
裡 A 與 D 互為 2-hop 候選。

### Jaccard 與 score

```text
jaccard = |N(A) ∩ N(C)| / |N(A) ∪ N(C)|
```

兩個鄰居集合都空時定義為 `0.0`（避免除以零）。`jaccard >= threshold` 才組候選：

- `score = jaccard * 0.7`（圖結構是弱訊號，遠不到自動合併）
- `method = "graph_context"`
- `status = pending`、`id = Uuid::now_v7()`、`reviewed_at = None`
- pair 用 `ResolutionCandidate::ordered_pair` 排序
- evidence：

```json
{
  "method": "graph_context",
  "jaccard_similarity": 1.0,
  "shared_neighbors": ["…", "…"],
  "entity_a_neighbor_count": 2,
  "entity_b_neighbor_count": 2,
  "shared_count": 2,
  "union_count": 2
}
```

`shared_neighbors` 是交集的 EntityId 字串列表。`entity_a_neighbor_count` 是查詢起點
A 的 `|N(A)|`，`entity_b_neighbor_count` 是候選 C 的 `|N(C)|`——**不**隨 ordered pair
對調。菱形圖（A 與 D 共享 {B,C}）Jaccard = 1.0，score 接近 0.7。

單元測試用 `storage_core::mock::MockGraphStore`，不打真實 Neo4j。真實遍歷效能
與 mock 行為是否一致，要等 Phase 2 的 `storage-neo4j` adapter。

## `reference_list`（ADR-018 M-c，2026-12-09）

```text
check_reference_list(store, lists, entity, cfg) -> Result<ReferenceListOutcome, ResolverError>
  ReferenceListOutcome { candidates: Vec<ResolutionCandidate>, stats: ReferenceListStats }
```

兩個**同型別**的 Entity 若在同一份名單裡對到同一筆 entry（例如 ATT&CK `G0007` 同時列了 `APT28` 與
`Fancy Bear`），就組一筆 Pending 候選。程式在 `crates/resolver/src/reference_list.rs`（配對）與
`reference_list_wiring.rs`（組裝端：設定檢查、指標、過時檢查）。和其他 check 一樣**不寫 candidate 表**，
也**不碰指標**：回傳的 `ReferenceListStats` 帶齊計數，由 `resolve_entity` 加到指標上。

### 為什麼分兩個方向查

名單 key 與 Entity 的 `normalized_name` 是兩套正規化：

| | 函式 | 規則 |
|---|---|---|
| 名單 key | `name_lexicon::normalize_key` | t2s、全形轉半形、小寫、只留字母數字 |
| Entity `normalized_name` | `core_model::normalize_person_or_org` | 空白壓成一格、小寫；不轉繁簡、不刪標點 |

所以不能拿名單 key 直接查 `entities.normalized_name`。ADR-018 Q-c1 裁決 M-c 不替 Entity 加 key 索引
（不加 migration、不加新 storage 方法），做法因此是：

1. **跳過**：`cfg.enabled = false` → 回空；Entity 已被合併 → 回空、計 `skipped_merged`；
   型別不在 `cfg.entity_types` 內 → 回空、計 `skipped_type`。這三種 `runs` 都是 0。
2. **自己這一側**：本名＋`list_entity_aliases_by_entity` 的別名，各算 `normalize_key`；去空、去超過 512 字元的、
   去重，最多 `max_keys_per_entity` 個。每個 key 呼叫
   `find_entries_by_normalized_key(key, Some(entity.entity_type), max_entries_per_key)`
   （同一次呼叫內依 key 快取）。不同的 entry 最多留 `max_entries_total` 筆。
3. **找另一個 Entity**：對每筆命中 entry 的每個別名**原文**，產生一或兩個查詢名稱——
   `normalize_person_or_org(原文)`，以及 `normalize_person_or_org(fold_for_scan(原文))`（兩者相同時只留一個）。
   去重、扣掉自己的 `normalized_name`，逐一 `find_entity_by_normalized_name(entity.entity_type, 名稱)`，
   最多 `max_name_lookups` 次。丟掉自己、已合併的、型別不同的。
4. **防呆檢查**：查到的 Entity，`normalize_key(它的 name)` 必須等於該別名的 `normalized_key`；
   不等就丟掉、計 `guard_rejected`、記 debug。不等代表兩套正規化在這個名稱上分岔了（或 `name` 與
   `normalized_name` 兩欄不一致的髒資料），不拿來當證據。
5. **對象那一側也查名單**：對每個對象（依 id 升序取前 `max_candidates` 個）重做第 2 步，取兩邊**共同的 entry**
   （用 entry id 比）。沒有共同 entry 就不組候選——兩個名稱各自命中名單但對到不同 entry，不算同一個對象。
6. **組候選**：同一對的所有命中合成一筆。

### 分數與歧義

| 情況 | score | 常數 |
|---|---|---|
| 至少一筆命中裡，雙方的 key 在該名單都只對到同一筆 entry | 0.80 | `REFERENCE_LIST_SCORE` |
| 所有命中都歧義 | 0.45 | `REFERENCE_LIST_AMBIGUOUS_SCORE` |

**歧義**＝任一方的 key 在**同一份名單**裡對到不只一筆 entry。實例：ATT&CK 的 `thrip` 同時是 G0030
Lotus Blossom 的別名與 G0076 Thrip 的名稱，所以名為 `Thrip` 的 Entity 到底是哪一個無法由名單判定。

- 0.80 高於 `alias`（0.55）：人工整理的名單比「共用一段別名文字」強。但刻意低於預設 `auto_confirm_score`（0.95）。
- 0.45 低於預設 `llm_review_score`（0.70）：只能當弱證據，照樣寫成 Pending 讓人審。
- 多份名單都命中同一對時取最高分、**不累加**（同一份知識被兩份名單收錄，不算獨立證據）。
- 分數看**全部**命中，不是 evidence 截斷後的前 8 筆。
- 分數是常數、不是設定。`scores_stay_below_auto_approval_thresholds` 這支測試釘住上面兩個不等式
  （測試用字面量 0.95／0.70，因為 resolver 不依賴 core-config）。

名單候選與自動核准的關係見 `docs/developer/auto-approval.md`：擋下它的是 `eligible_methods` 白名單，不是分數。

### evidence（`resolution-evidence/v1`）

```json
{
  "schema": "resolution-evidence/v1",
  "method": "reference_list",
  "stage": "reference_list",
  "egress": "none",
  "key_normalizer": "name-lexicon-key/1+opencc-t2s/ferrous-opencc-0.4.0",
  "ambiguous": false,
  "truncated": false,
  "hits": [{
    "list": "mitre-attack-enterprise",
    "list_version": "20.1",
    "list_version_id": "<uuid>",
    "entry_external_id": "G0007",
    "entry_canonical_name": "APT28",
    "entry_entity_type": "threat_actor",
    "ambiguous": false,
    "entity_a": {"matched_alias": "APT28", "key": "apt28", "entries_for_key": ["G0007"]},
    "entity_b": {"matched_alias": "Fancy Bear", "key": "fancybear", "entries_for_key": ["G0007"]}
  }]
}
```

- `entity_a`／`entity_b` 對齊排序後的 a／b（id 小的是 a），**不是**「呼叫方／對象」。resolve 會從兩邊各跑一次，
  upsert 會刷新 evidence；依呼叫方向組的話內容會來回翻。
- `matched_alias` 是 **Entity 這邊**命中的名稱原文（本名或別名），不是名單上的寫法。
- `entries_for_key`：這個 key 在同一份名單對到的全部 entry（external id，升序）。超過一筆就是歧義；
  歧義的例子裡 `Thrip` 那一側是 `["G0030","G0076"]`。
- 頂層 `ambiguous` = 所有命中都歧義（等同分數是 0.45）；`hits[].ambiguous` 是單筆。
- `hits` 依（名單名稱, external id）排序，最多 8 筆；超過就截斷並設 `truncated`。
- `truncated` 是**整次呼叫**的旗標：任何一個上限生效，這次呼叫組出的每筆候選都帶 `true`。
- 不放時間戳記，也不複製授權顯名全文；審核者要看授權走 `GET /api/v1/reference-lists`。

### 每次 resolve 的上限

全部循序 await，沒有 spawn，沒有新的並行度。上限在 `ReferenceListConfig`
（設定檔 `[resolver.reference_list]`，core-api 與 stix-worker 讀同一段）：

| 欄位 | 預設 | 意義 |
|---|---|---|
| `enabled` | `true` | `false` = 不查名單、不產生候選、不登錄指標 |
| `entity_types` | `organization`、`threat_actor`、`person` | 只有這些型別會查名單。其他型別（例如數量最多的 vulnerability、domain）直接跳過，不多打查詢 |
| `max_keys_per_entity` | 8 | 每個 Entity 最多用幾個 key（名稱 1 個＋別名）。小於 1 視為 1 |
| `max_entries_per_key` | 10 | 每個 key 最多取幾筆 entry。執行時夾在 1..=100。拿滿就當作可能還有、標截斷 |
| `max_entries_total` | 16 | 每個 Entity 最多保留幾筆不同的 entry。小於 1 視為 1 |
| `max_name_lookups` | 64 | 每次呼叫最多幾次 `find_entity_by_normalized_name` |
| `max_candidates` | 32 | 每次呼叫最多考慮幾個對象 Entity（依 id 升序取前幾個，截斷結果可重現） |

對象那一側的名單查詢沒有獨立的設定，上界是 `max_candidates × max_keys_per_entity`（同一個 key 有快取）。
實際打了幾次查詢看 `name_lookups`、`list_lookups` 兩個指標。

`entity_types` 用 `EntityType` 的 snake_case 名稱，前後空白會去掉、**大小寫不折疊**（`ThreatActor` 會被拒）。
`assemble_reference_list_config` 的行為：

| 設定 | 行為 |
|---|---|
| 含不認識的型別 | `error!`，回傳的設定 `enabled = false`、`entity_types` 清空（**強制停用**）；服務照常啟動。選停用而不是略過那一個：打錯字的型別會永遠不查名單而且沒有任何訊息 |
| `enabled = true` 但清單是空的 | `warn!`（等同永遠不查），仍是 `enabled = true` |
| 任何情況 | 最後用 `info!` 記下這個方法是啟用還是停用，讓「沒產生候選」和「被關掉」分得開 |

### 降級

`check_reference_list` 遇到 storage 錯誤（名單 store 或 canonical 查詢）一律回 `Err`。`resolve_entity` 收到後
**不往上傳**：記 warn（帶 `entity_id`、`entity_type`、原始錯誤）、`osint_resolver_reference_list_errors_total` 加 1、
這次不產生名單候選，其他方法已組好的候選照常寫入與回傳。它是鏈上唯一會降級的方法——名單是輔助證據，
不該讓其他方法的候選一起丟掉。

代價：`POST /entities/{id}/resolve` 照樣回 200，呼叫端從回應看不出名單段降級了，只能看指標與 log。
沒有改回傳型別，是為了維持 HTTP 契約。

### 名單版本過時（`key_normalizer`）

名單版本列記著匯入當時算 key 的規則版本。它不等於目前的 `name_lexicon::KEY_NORMALIZER_VERSION` 時：

- **查詢時**：該筆命中丟掉，計 `stale_skipped`，記 debug。fail-closed 的理由：舊規則算的 key 可能誤中也可能漏中，
  兩種都不該當證據。此時 `entry_hits`、`candidates` 是 0，`errors_total` 不動。
- 查詢時只看得到「命中了」的過時列；**「該中卻沒中」是靜默的**。所以另有兩處：
  - 啟動時 `warn_stale_reference_lists`：有 active 版本而且過時的名單各記一筆 warn。查詢失敗只記 warn、不擋啟動。
  - `GET /api/v1/reference-lists` 每份名單的 `key_normalizer_current`。沒有 active 版本時也是 `false`
    （這個值回答的是「這份名單現在能不能拿來配對」）；要分辨看 `active_version` 是不是 `null`。
- **已知缺口**：同一個檔案重新匯入會回 `unchanged`，key 不會重算（`docs/KNOWN_GAPS.md` §35）。
  處理步驟見 `docs/operations/OPERATIONS.md`「名單比對（`reference_list` 方法）」。

### 指標

12 個，全部以 `osint_resolver_reference_list_` 開頭、`_total` 結尾；名稱清單取自
`resolver::reference_list_metric_names()`，錯誤計數是 `resolver::METRIC_REFERENCE_LIST_ERRORS`。
逐項意義見 `docs/developer/observability.md`。兩個容易讀錯的地方：

- `with_reference_lists` 在啟用且有給 registry 時先把 12 個全部登錄成 0。`/metrics` **沒有**這組名稱＝沒接上或停用；
  有而且 `runs_total` 是 0＝接上了但還沒有任何 Entity 真的查過名單。
- `candidates_total` 數的是**組出的候選**，含刷新既有列，不是新寫入的列數。同一對從兩邊各 resolve 一次會是 2，
  候選表只有 1 列；第二次的 HTTP 回應也不含這筆（回應只含新寫入的）。

`stat_counters` 用解構取 `ReferenceListStats` 的欄位：新增欄位時會編譯失敗，強迫決定要不要出指標。

### 組裝與測試裡怎麼接上

```rust
ResolverService::new(store, embedder).with_reference_lists(
    resolver::ReferenceListWiring { store: lists, config },   // lists: Arc<dyn ReferenceListStore + Send + Sync>
    Some(metrics.clone()),
)
```

- `resolver::SharedReferenceListStore` 與 `core_api::SharedReferenceLists` 是同一個型別，可共用一份 handle；
  core-api 的名單 API 與 resolver 就是共用同一份。
- `config` 在生產組裝來自 `resolver::assemble_reference_list_config(&ReferenceListSettings { .. }, "<元件名>")`。
  resolver 不依賴 `core-config`，所以 core-api 與 stix-worker 各有幾行把設定段抄成 `ReferenceListSettings`；
  檢查與 log 只有 `assemble_reference_list_config` 這一份。
- `config.enabled = false` 時 `with_reference_lists` **不接**，等同沒呼叫（也不登錄指標）。
  `reference_list_enabled()` 可斷言有沒有接上。
- stix-worker：`StixWorkerOptions { reference_lists: Some(ReferenceListWiring { .. }), .. }`，`None` 就不注入；
  指標記在傳給 `StixWorker::new` 的那份 registry（也是它 health server `/metrics` 輸出的那份）。
- 啟動時要先呼叫 `name_lexicon::init()` 並處理錯誤：t2s 表在第一次算 key 時載入，載入失敗 `normalize_key` 會 **panic**。
  core-api 與 stix-worker 的 `main.rs` 都有這一行（失敗即中止啟動）。
- 單元測試：名單用 `storage_core::mock::MockReferenceListStore`（經 `import_version` 種資料），canonical 用
  `crates/resolver/src/test_support.rs` 的 `MemoryStore`；直接給
  `ReferenceListConfig { enabled: false, ..Default::default() }` 或不呼叫 `with_reference_lists` 就是關閉。
  同檔有 `FailingLists`（名單 store 全回錯）與 `LogCapture`（擷取 log 的最小 subscriber）。
- 整合測試：core-api 用 `resources_api_e2e.rs` 的 `build_api_with_reference_list`；stix-worker 的 `worker_with`
  多一個 `reference_lists` 參數。

### 已知限制

- **召回缺口（推論、未量；ADR-018 Q-c1）**：找另一個 Entity 只能用名單別名**原文**查。兩個 Entity 的名稱都不是
  名單別名原文寫法時找不到（例：`APT-28` 對 `Fancy-Bear`）。只要其中一邊的名稱等於某個別名原文的寫法，
  從另一邊出發就找得到。`docs/KNOWN_GAPS.md` §36。
- **只有繁轉簡**：`fold_for_scan` 沒有簡轉繁。繁體名單別名找得到簡體命名的 Entity
  （測試 `traditional_alias_finds_simplified_entity_via_fold_for_scan`）；名單別名是簡體、Entity 名稱是繁體時，
  從簡體那一邊出發沒有對應的查詢寫法。§37。
- **嚴格同型別**：被建成 `organization` 的 `Lazarus Group` 不會命中 ATT&CK 的 `threat_actor` 條目。沒有型別相容表。§38。
- **防呆檢查的前提只在樣本上成立**：`lookup_names_keep_the_alias_key` 用 11 個樣本驗「別名原文的兩種查詢寫法，
  算出的 key 都等於別名自己的 key」。這是樣本上的實測，不是對所有字串的證明（`fold_for_scan` 與 `normalize_key`
  的 t2s 粒度不同）。不成立時的行為是丟掉該筆並計 `guard_rejected`——少配、不誤配。
- **開發 DB 目前沒有東西可配**：規劃時實測未合併的 `threat_actor`、`person` 是 0 筆，`organization` 232 筆
  幾乎都是網域。預期候選 0 筆；有沒有東西可篩是 ADR-018 M-d 的評估題。
- 整合測試驗到的是兩個 `main.rs` 呼叫的函式與 `StixWorker::new` 這一層，不含 `main.rs` 本身。`main.rs` 的啟動路徑
  已於 2026-12-09 在開發堆疊實際啟動驗證（ADR-018「M-c 驗收」）；`name_lexicon::init()` 失敗即中止那個分支沒有
  被觸發過，仍未驗證。

## `exact_identifier` 衝突 helper

```text
resolution_candidate_from_identifier_conflict(
    existing_owner: &EntityIdentifier,
    conflicting_entity_id: EntityId,
) -> ResolutionCandidate
```

純函式，**不吃 store、不寫入**。設計給 identifier 寫入者在
`put_entity_identifier` 收到 `StorageError::Conflict` 時組候選
（那正是 schema 把 `(namespace, normalized_value)` 設 UNIQUE 的原因，
見 `docs/developer/schema-v0.2.md`）。

- `score = 0.95`、`method = "exact_identifier"`、`trigger = "write_conflict"`。
- 0.95 正好等於 ADR-012 的預設 `auto_confirm_score`。當 `auto_approval.enabled=true`
  時，`POST /api/v1/entities/{id}/resolve` 的 handler 會額外撈這個 Entity 全部
  Pending 候選——包含 entity-worker 之前寫入的 `exact_identifier` 候選——然後觸發
  高信心自動核准並 merge。功能預設關閉，啟用與操作方式見 `docs/developer/auto-approval.md`。

**entity-worker 是第一個呼叫端。** `upsert_entity` 對 Domain／Ip／Url／Email／CVE
以及 Account（per-platform `{platform}_handle`）寫 `entity_identifiers`，
撞到 `(namespace, normalized_value)` UNIQUE 時呼叫這個
helper 再 `upsert_resolution_candidate`。這**不是** `ResolverService::resolve_entity`
裡的掃描式方法——掃描式 `exact_identifier` 還沒做，不要把「寫入衝突會產候選」
理解成「resolve_entity 已經會跑 exact identifier」。

## 錯誤

| 變體 | 何時 |
|---|---|
| `ResolverError::Storage` | 底層 `StorageError`（含 `Conflict`——upsert 之後還撞衝突代表異常，不再吞） |
| `ResolverError::EntityNotFound` | `resolve_entity`／`resolve_semantic_similarity`／`GraphContextResolver::resolve` 的 id 在 store 裡沒有對應列 |

## 測試策略

單元測試用 crate 內的記憶體 `RelationalStore` double，不打真實 PostgreSQL／SQLite。
理由：

- `normalized_name` 的比對、skip-self、重跑 upsert（刷新 pending、不動已處理）、
  非預期 Conflict 往上傳播，都是這個 crate 的邏輯，
  不是 adapter 的 SQL。
- skip-self 必須能種「同 type 同名的第二個 Entity」來證明是程式跳過、
  不是碰巧查不到——真實 DB 的自然鍵 unique index 不允許這種列存在。
- `check_domain` 用 Relationship 種子模擬「Email A → Domain X」「Email B → Domain X」，
  不需要 identifier UNIQUE 的假衝突。
- adapter 對 `find_entity_by_normalized_name`、`upsert_resolution_candidate`、
  `list_relationships_by_object` 的契約已由 `storage-core::conformance` 覆蓋。
- `resolve_entity` 聚合測試注入 `MockEmbeddingProvider::unsupported()`，
  讓 semantic 回空，不干擾 normalized_name／alias 斷言。`graph_context` 已不在
  這條呼叫鏈上。`GraphContextResolver` 與 `resolve_semantic_similarity` 各自有
  獨立測試（菱形圖命中、entity 不存在、空鄰居／unsupported embedder）。

`reference_list` 另有真實 PostgreSQL 的整合測試（一次性 `TestDatabase`）：
`core-api/tests/resources_api_e2e.rs` 的四支 `reference_list_*` 與 `stix-worker/tests/e2e.rs` 的
`import_with_reference_list_wired_produces_reference_list_candidate`。量到的數字見 ADR-018「M-c 測試」。

未覆蓋：對真實 Docker Postgres 跑一次 end-to-end 的 Relationship-based `check_domain`。
那要等 Phase 1h 接上事件之後，用 entity-worker 抽出的真實 Entity 再補。
這次 Relationship 設計沒有打過真實 Postgres，靠既有 conformance 保證
`list_relationships_by_object` 的契約。
