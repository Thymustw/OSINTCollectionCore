# `name-lexicon`：名稱正規化與名單比對（ADR-018 M-b）

純函式庫、無 I/O。`crates/name-lexicon/src/lib.rs`。resolver 的名單方法（M-c）與 cooccurrence-worker 的段落比對
（ADR-016 D9 M5）共用這一份。現況（2026-12-09，ADR-018 M-c）：

- `storage_core::ReferenceAliasInput`（匯入時算 `normalized_key`，M-b）；
- resolver 的 `reference_list` 方法用 `normalize_key`、`fold_for_scan` 與 `KEY_NORMALIZER_VERSION`
  （`crates/resolver/src/reference_list.rs`），經 core-api 與 stix-worker 兩個行程執行；
- `NameScanner`（段落比對）仍**沒有接任何服務**，等 ADR-016 D9 M5。離線評估用 `examples/scan_tsv.rs` 呼叫它（見「離線掃描工具」）。

## 兩種正規化，刻意分開

| 函式 | 用途 | 長度 | 規則 |
|---|---|---|---|
| `normalize_key(s)` | 查表用的 key（`reference_list_aliases.normalized_key`） | **可變** | OpenCC t2s（含詞組）→ 全形轉半形 → `to_lowercase`（可展開）→ 只留 `is_alphanumeric()` 的字元 |
| `fold_for_scan(s)` | 段落比對（要回報原文字元 offset） | **字元數不變** | 全形轉半形、單字元小寫、單字元 t2s；不刪任何字元 |

ADR-016 D9 寫「只做一對一字元正規化、不用 NFKC」，理由是 NFKC 會改長度、offset 對不回原文。那條限制只對
**段落比對**成立：key 只做等值查詢，不需要對回原文，所以可以刪標點與空白（`APT 28`、`APT-28`、`APT28` 同 key）、
可以讓 OpenCC 做詞組轉換。合成一個函式的話，要嘛 key 太嚴、要嘛 offset 漂移。

已知代價與限制：

- 只差在符號的名稱撞 key（`C++` 與 `C`、`AT&T` 與 `ATT`）。名單只產生 Pending 候選（ADR-018），後果是多一筆候選。
- 名單**來源本身**就會讓同一個 key 對到多筆 entry：ATT&CK 20.1 有 3 組（`luminousmoth`、`thrip`、`uac0056`，
  實測見 ADR-018「M-b 驗收」）。`find_entries_by_normalized_key` 回傳的是多筆，呼叫端不可只取第一筆。
- 全形只處理 U+FF01–U+FF5E 與 U+3000。圈號數字、上標、羅馬數字、半形片假名**不摺疊**。
- `fold_for_scan` 的 t2s：整串轉換結果字數不變才採用，否則逐字、只採用一字轉一字。兩個函式的 t2s 粒度因此不同——
  **推測、未量**：極少數詞組兩邊可能轉出不同字形。M5 的 pattern 要用 `fold_for_scan` 從名單**原文**別名重算，
  不要拿 `normalized_key` 當 pattern（它已經刪了空白與標點）。
- `fold_for_scan` 保證的是**字元**（`char`）數不變，不是位元組數。offset 一律用字元計（同 `document_chunks.start_char`）。

`KEY_NORMALIZER_VERSION`（目前 `name-lexicon-key/1+opencc-t2s/ferrous-opencc-0.4.0`）寫進
`reference_list_versions.key_normalizer`。`normalize_key` 規則或 OpenCC 版本一改就要改這個字串並讓名單的 key 用新規則重算，
否則舊 key 與新查詢對不上。M-c 之後這件事不再是完全靜默的：resolver 會丟掉過時版本的命中並計
`osint_resolver_reference_list_stale_skipped_total`，啟動時記 warn，`GET /api/v1/reference-lists` 回
`key_normalizer_current=false`（見 `resolver.md`「名單版本過時」）。

⚠️ **「重新匯入」目前修不了同一個檔案**：同一份名單、同一個 sha256 再匯入會回 `unchanged`，什麼都不寫，key 不會重算
（`docs/KNOWN_GAPS.md` §35）。這個版本字串到 2026-12-09 為止還沒變過，所以這條路還沒有人真的走過。

`init()`：載入 t2s 表，失敗回錯誤。osint-api 與 osint-stix-worker 啟動時呼叫，失敗就不起來（同 `indexer::script::init`
的理由）。t2s 表是第一次算 key 時才載入的；沒有先呼叫 `init()` 的話，載入失敗會讓 `normalize_key` 在 resolve 途中 **panic**。
stix-worker 的這一行是 M-c 補的——它從 M-c 起才會算 key。

## 與 Entity `normalized_name` 是兩套正規化（M-c）

上表兩個函式之外，Entity 自己的 `normalized_name` 用的是第三支：`core_model::normalize_person_or_org`
（空白壓成一格、小寫；**不轉繁簡、不刪標點**）。所以：

| 原文 | `normalize_key` | `normalize_person_or_org` |
|---|---|---|
| `Fancy Bear` | `fancybear` | `fancy bear` |
| `國家發展委員會` | `国家发展委员会` | `國家發展委員會` |

名單 key **不能**直接拿去查 `entities.normalized_name`。resolver 的做法是把名單別名的**原文**過
`normalize_person_or_org`（另加一組先過 `fold_for_scan` 的寫法）去查 Entity，查到之後再做一次防呆檢查：
`normalize_key(Entity 的 name)` 必須等於該別名的 `normalized_key`，不等就丟掉該筆並計
`osint_resolver_reference_list_guard_rejected_total`。

這個防呆檢查的前提是「別名原文的兩種查詢寫法，算出的 key 都等於別名自己的 key」。它**只在 11 個樣本上測過**
（resolver 的 `lookup_names_keep_the_alias_key`，樣本如 `國家發展委員會`、`ＡＰＴ２８`、含全形空白的 `Fancy　Bear`、
`TWCERT/CC`、`İstanbul Group`、`乾坤科技`、`頭髮與發展研究院`、`APT 28`），不是對所有字串的證明——上面說的「兩個函式 t2s 粒度不同」正是它可能不成立的地方。
不成立時的後果是**少配一筆**（計數可見），不會誤配。`guard_rejected` 不為 0 就該回頭看是哪個名稱。

`fold_for_scan` 只有繁轉簡、沒有簡轉繁：繁體別名找得到簡體命名的 Entity，反方向沒有對應寫法
（`docs/KNOWN_GAPS.md` §37）。

## 拉丁字邊界

`has_latin_word_boundary(text, start, end)`（位元組 offset）：pattern 開頭／結尾是拉丁詞字元（ASCII 英數字、
拉丁字母區含擴充 A／B 與附加區）時，前／後一個字元不可是拉丁詞字元。CJK 不算詞字元——`外交部發言人` 裡的
`外交部` 要命中、`美國CISA表示` 裡的 `CISA` 也要命中；`cisa` 不命中 `cisas`、`APT` 不命中 `APT28`。

## Aho-Corasick 掃描器

`NameScanner::new(patterns)` → `scan(text) -> Vec<ScanMatch { pattern, start_char, end_char }>`：

- pattern 與文字都過 `fold_for_scan`；`MatchKind::LeftmostLongest`（同起點取最長，`APT28` 優先於 `APT`，不重疊）；
- 命中後檢查字邊界，不合格的丟掉；offset 是原文字元（左閉右開）；
- 摺疊後為空的 pattern 不進自動機，索引列在 `skipped_empty()`（不靜默）。

已知限制（有測試釘住）：非重疊掃描下，最長命中若因字邊界被丟，同一起點較短的 pattern **不會**補回
（pattern `ab`、`abc`，文字 `abcd` → 兩個都不命中）。對名單比對是保守方向（少報，不誤報）。

### 離線掃描工具 `examples/scan_tsv.rs`

把 `NameScanner` 包成命令列工具，給離線評估用（不接任何服務、不連資料庫）：

```bash
cargo build -p name-lexicon --example scan_tsv --release
target/release/examples/scan_tsv <pattern 檔> < 輸入.tsv > 命中.tsv
```

pattern 檔與輸入都是「識別碼＋tab＋文字」一行一筆，文字裡的換行、tab、反斜線用跳脫表示（格式寫在檔頭註解）。
每個命中輸出輸入識別碼、pattern 識別碼、原文字元起訖 offset，以及一個旗標：該位置的原文是否與 pattern 原文
**逐字元完全相同**。這個旗標不改變掃描行為，只用來量「摺疊（大小寫、全半形、繁簡）帶進多少命中」。
摺疊後相同的多個 pattern，自動機只回報其中一個；工具會把同組的每個 pattern 各輸出一列，呼叫端不必自己補。

### 已知會誤中的情況（2026-12-09 以兩份參考名單對約 1.68 萬個段落實測）

`fold_for_scan` 對 pattern 與文字一律做大小寫、全半形、繁簡摺疊，**沒有逐 pattern 關閉的選項**。對名稱比對的後果：

- **全大寫的短別名會中到普通字。** 名單別名 `CHROMIUM`（某威脅組織的別名）命中 233 次，逐字相同的是 0 次，
  全部是瀏覽器名稱 `Chromium`；`MOST`（機關英文縮寫）命中 165 次，逐字相同 2 次。字邊界擋得住 `almost`，擋不住 `Most`。
- **繁體別名會中到簡體寫法。** 這是設計目的，但同名的不同機關因此分不開：某一份機關名錄的別名有 611 次命中
  是簡體寫法帶進來的。
- **拉丁別名緊鄰中日韓文字時算有邊界**（字邊界只看拉丁詞字元），所以夾在中文句子裡的英文單字也會命中。
- **較長的別名會吃掉另一筆條目的較短別名**（LeftmostLongest）：`Emperor Dragonfly` 出現時，`Dragonfly` 不會另外命中。
- **名單原文以外的寫法掃不到**：別名是 `APT28` 時，文字裡的 `APT 28` 不命中（`fold_for_scan` 不刪空白與標點）。

接進服務（ADR-016 D9 M5）之前，至少要決定前兩項怎麼處理；候選做法（未實作、未評估）是讓 pattern 帶
「是否允許大小寫摺疊」之類的旗標，或在命中後用上面的逐字相同旗標過濾。

## 相依

`aho-corasick 1.1.5`（本來就在 Cargo.lock，regex 帶進來；改成 workspace 相依，沒有新增 crate）、
`ferrous-opencc =0.4.0`（workspace，與 indexer 同一版）、`thiserror`。

## 測試

`cargo nextest run -p name-lexicon`：繁簡同 key、全形／大小寫／空白／標點、key 可變長與空 key、掃描摺疊字元數不變、
拉丁字邊界、LeftmostLongest（`APT` vs `APT28`）、CJK 與全形命中的 offset、空 pattern 回報、邊界丟棄不補回。
