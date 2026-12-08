# `name-lexicon`：名稱正規化與名單比對（ADR-018 M-b）

純函式庫、無 I/O。`crates/name-lexicon/src/lib.rs`。resolver 的名單方法（M-c）與 cooccurrence-worker 的段落比對
（ADR-016 D9 M5）共用這一份；M-b 只接到 `storage_core::ReferenceAliasInput`（算 `normalized_key`），
**還沒有接任何 worker**。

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
`reference_list_versions.key_normalizer`。`normalize_key` 規則或 OpenCC 版本一改就要改這個字串並重新匯入名單，
否則舊 key 與新查詢對不上而且**不報錯**。

`init()`：載入 t2s 表，失敗回錯誤。osint-api 啟動時呼叫，失敗就不起來（同 `indexer::script::init` 的理由：
沒有 t2s 時退回原文，繁體與簡體 key 會靜默分家）。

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

## 相依

`aho-corasick 1.1.5`（本來就在 Cargo.lock，regex 帶進來；改成 workspace 相依，沒有新增 crate）、
`ferrous-opencc =0.4.0`（workspace，與 indexer 同一版）、`thiserror`。

## 測試

`cargo nextest run -p name-lexicon`：繁簡同 key、全形／大小寫／空白／標點、key 可變長與空 key、掃描摺疊字元數不變、
拉丁字邊界、LeftmostLongest（`APT` vs `APT28`）、CJK 與全形命中的 offset、空 pattern 回報、邊界丟棄不補回。
