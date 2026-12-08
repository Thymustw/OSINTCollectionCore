//! 名稱正規化與名單比對（ADR-018 M-b；ADR-016 D9 M5 共用）。純函式庫，無 I/O。
//!
//! # 兩種正規化，刻意分開
//!
//! | 函式 | 用途 | 長度 | 規則 |
//! |---|---|---|---|
//! | [`normalize_key`] | **查表用的 key**（`reference_list_aliases.normalized_key`、resolver 查名單） | **可變** | t2s（含詞組）→ 全形轉半形 → 大小寫摺疊（可展開）→ 只留字母與數字 |
//! | [`fold_for_scan`] | **段落比對**（M5：在文件文字裡找名單名稱，要回報字元 offset） | **字元數不變** | 全形轉半形、單字元小寫、單字元 t2s；不刪任何字元 |
//!
//! ADR-016 D9 規劃寫「只做一對一字元正規化、不用 NFKC」，理由是 NFKC 會改長度、讓 offset 對不回原文。
//! 那條限制只對**段落比對**成立：key 只拿來做等值查詢，不需要對回原文位置，所以可以刪標點、
//! 可以展開大小寫（`ß` 之類）、可以讓 OpenCC 做詞組轉換。兩者混成一個函式，要嘛 key 比對太嚴
//! （`APT 28` 查不到 `APT28`），要嘛段落 offset 漂移——所以拆成兩個。
//!
//! ⚠️ 推論、未驗證：兩個函式的 t2s 粒度不同（key 走整串詞組轉換，掃描走「整串轉換結果字數不變才採用，
//! 否則逐字」），極少數詞組在兩邊可能轉出不同字形。M5 掃描的 pattern 必須用 [`fold_for_scan`]
//! 從名單**原文**別名重算，不要拿 `normalized_key` 當 pattern（它已經刪了空白與標點）。
//!
//! # 不用 NFKC 的其他代價
//!
//! 只處理 U+FF01–U+FF5E 與 U+3000 的全形→半形。其他相容字元（圈號數字 `①`、上標、羅馬數字 `Ⅻ`、
//! 半形片假名）**不摺疊**，key 照原樣比。名單裡真的出現這類字時再補規則並升 [`KEY_NORMALIZER_VERSION`]。

use std::sync::LazyLock;

use aho_corasick::{AhoCorasick, MatchKind};
use ferrous_opencc::{OpenCC, config::BuiltinConfig};

/// 寫進 `reference_list_versions.key_normalizer` 的識別字串。
///
/// [`normalize_key`] 的規則或 OpenCC 版本一改，舊版本匯入的 key 就和新查詢對不上（**靜默查不到**），
/// 所以規則變更必須改這個字串，並重新匯入（或重算）名單。
pub const KEY_NORMALIZER_VERSION: &str = "name-lexicon-key/1+opencc-t2s/ferrous-opencc-0.4.0";

#[derive(Debug, thiserror::Error)]
pub enum LexiconError {
    #[error(
        "簡繁轉換表載入失敗（{KEY_NORMALIZER_VERSION}）：{0}。名單 key 不能在沒有 t2s 的情況下計算，\
         否則繁體與簡體名稱會變成不同 key、查詢靜默漏掉。請確認 ferrous-opencc 有帶 t2s-conversion feature 後重新建置"
    )]
    OpenCc(String),
    #[error("名單 pattern 建構失敗：{0}。請減少名單筆數或分批建構")]
    Build(String),
}

static T2S: LazyLock<Result<OpenCC, String>> =
    LazyLock::new(|| OpenCC::from_config(BuiltinConfig::T2s).map_err(|err| err.to_string()));

/// 強制載入 t2s 轉換表。服務啟動時呼叫一次，失敗就中止啟動（同 `indexer::script::init` 的理由）。
pub fn init() -> Result<(), LexiconError> {
    T2S.as_ref()
        .map(|_| ())
        .map_err(|err| LexiconError::OpenCc(err.clone()))
}

fn t2s(text: &str) -> String {
    match T2S.as_ref() {
        Ok(converter) => converter.convert(text),
        // 不退回原文：退回會讓繁體 key 與簡體 key 分家，而且完全不報錯。
        Err(err) => panic!(
            "簡繁轉換尚未就緒就被呼叫：{err}。啟動流程必須先呼叫 name_lexicon::init() 並處理錯誤"
        ),
    }
}

/// 全形 ASCII（U+FF01–U+FF5E）→ 半形，全形空白（U+3000）→ 半形空白。其他字元原樣。一對一。
#[must_use]
pub fn fullwidth_to_halfwidth(c: char) -> char {
    match c {
        '\u{3000}' => ' ',
        '\u{FF01}'..='\u{FF5E}' => char::from_u32(c as u32 - 0xFEE0).unwrap_or(c),
        _ => c,
    }
}

/// 單字元小寫：`to_lowercase` 只產生一個字元時才採用，否則保留原字（例如 `İ` 會展開成兩個字元）。
fn lowercase_one(c: char) -> char {
    let mut lower = c.to_lowercase();
    match (lower.next(), lower.next()) {
        (Some(l), None) => l,
        _ => c,
    }
}

/// 名單查表用的 key。**長度可變**，不能拿來算 offset（見模組說明）。
///
/// 1. OpenCC t2s（含詞組）：「國家安全部」「国家安全部」→ 同 key；
/// 2. 全形→半形；
/// 3. 大小寫摺疊（`to_lowercase`，可展開成多字元）；
/// 4. **只保留** `char::is_alphanumeric()` 的字元：空白、標點、符號全刪（`APT 28`、`APT-28`、`APT28` 同 key；
///    `TWCERT/CC` → `twcertcc`）。
///
/// 已知代價：只差在符號的名稱會撞 key（`C++` 與 `C`、`AT&T` 與 `ATT`）。名單只產生 Pending 候選、
/// 由人工核准（ADR-018），撞 key 的後果是多一筆候選，不是自動合併。
///
/// 回傳空字串代表這個名稱沒有任何字母或數字（例如 `---`）——呼叫端應拒收，不要拿空 key 去查。
#[must_use]
pub fn normalize_key(text: &str) -> String {
    let simplified = t2s(text);
    let mut out = String::with_capacity(simplified.len());
    for c in simplified.chars() {
        let c = fullwidth_to_halfwidth(c);
        for l in c.to_lowercase() {
            if l.is_alphanumeric() {
                out.push(l);
            }
        }
    }
    out
}

/// 段落比對用的一對一字元摺疊：**輸出字元數與輸入相同**，第 i 個字元對應原文第 i 個字元。
///
/// 規則：全形→半形、單字元小寫、單字元 t2s。不刪空白與標點（刪了 offset 就對不回原文）。
///
/// t2s：先整串轉換（可用到詞組），轉出來字元數相同才採用；否則逐字轉換、只採用「一字轉一字」的結果。
/// 這保證字元數不變，代價是字數改變的詞組轉換會退回逐字（推論：t2s 表幾乎都是等長，未量過實際比例）。
///
/// 注意是**字元**（`char`）數不變，不是位元組數：全形 `Ａ`（3 bytes）→ `a`（1 byte）。
/// offset 一律用字元計（同 `document_chunks.start_char`、`entity_extractions.text_offset`）。
#[must_use]
pub fn fold_for_scan(text: &str) -> String {
    let pre: String = text
        .chars()
        .map(|c| lowercase_one(fullwidth_to_halfwidth(c)))
        .collect();
    let whole = t2s(&pre);
    if whole.chars().count() == pre.chars().count() {
        return whole;
    }
    let mut buf = [0_u8; 4];
    pre.chars()
        .map(|c| {
            let converted = t2s(c.encode_utf8(&mut buf));
            let mut it = converted.chars();
            match (it.next(), it.next()) {
                (Some(s), None) => s,
                _ => c,
            }
        })
        .collect()
}

/// 拉丁字（需要字邊界）的「詞字元」：ASCII 英數字，或拉丁字母區（含擴充 A／B、附加區）的字母。
///
/// CJK、假名、韓文**不算**：中文沒有空白分詞，`外交部發言人` 裡的 `外交部` 必須命中。
#[must_use]
pub fn is_latin_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric()
        || (c.is_alphabetic() && matches!(c as u32, 0x00C0..=0x024F | 0x1E00..=0x1EFF))
}

/// `text[start..end]`（**位元組** offset，必須落在字元邊界上）這個命中是否符合拉丁字邊界：
///
/// - pattern 開頭是拉丁詞字元 → 前一個字元不可是拉丁詞字元；
/// - pattern 結尾是拉丁詞字元 → 後一個字元不可是拉丁詞字元。
///
/// 所以 `cisa` 不命中 `cisas`、`xcisa`；`APT` 不命中 `APT28`；但 `CISA的` 、`(CISA)` 命中。
/// pattern 開頭／結尾是中文時該側不檢查。`start..end` 不合法（越界、不在字元邊界、空）回 `false`。
#[must_use]
pub fn has_latin_word_boundary(text: &str, start: usize, end: usize) -> bool {
    let Some(matched) = text.get(start..end) else {
        return false;
    };
    let (Some(first), Some(last)) = (matched.chars().next(), matched.chars().next_back()) else {
        return false;
    };
    if is_latin_word_char(first)
        && text[..start]
            .chars()
            .next_back()
            .is_some_and(is_latin_word_char)
    {
        return false;
    }
    if is_latin_word_char(last) && text[end..].chars().next().is_some_and(is_latin_word_char) {
        return false;
    }
    true
}

/// 掃描結果。offset 以**原文字元**計（左閉右開），可直接對 `document_chunks.start_char` 那套座標。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanMatch {
    /// 建構 [`NameScanner`] 時傳入的 pattern 索引。
    pub pattern: usize,
    pub start_char: usize,
    pub end_char: usize,
}

/// Aho-Corasick（`LeftmostLongest`）名單掃描器的薄包裝。給 M5 段落比對用；M-b 先做好、測好，不接 worker。
///
/// - pattern 與文字都過 [`fold_for_scan`]：大小寫、全形、繁簡不影響命中，offset 對回原文字元；
/// - `LeftmostLongest`：同一起點取最長（`APT28` 優先於 `APT`），命中不重疊；
/// - 命中後再檢查 [`has_latin_word_boundary`]，不合格的丟掉。
///
/// 已知限制：`LeftmostLongest` 是非重疊掃描。最長命中若因字邊界被丟掉，同一起點較短的 pattern
/// **不會**再補回來（例：pattern `ab`、`abc`，文字 `abcd` → `abc` 因右邊界丟掉，`ab` 也不會命中）。
/// 對名單比對來說這是保守方向（少報，不誤報）。
#[derive(Debug, Clone)]
pub struct NameScanner {
    automaton: AhoCorasick,
    /// 建構時被略過的 pattern（摺疊後為空字串）的索引。
    skipped_empty: Vec<usize>,
    /// `automaton` 內部 pattern 索引 → 呼叫端索引（略過空 pattern 後兩者不同）。
    index_map: Vec<usize>,
}

impl NameScanner {
    /// 摺疊後為空的 pattern 不進自動機，索引記在 [`Self::skipped_empty`]（不靜默）。
    pub fn new<I, S>(patterns: I) -> Result<Self, LexiconError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut folded = Vec::new();
        let mut index_map = Vec::new();
        let mut skipped_empty = Vec::new();
        for (i, p) in patterns.into_iter().enumerate() {
            let f = fold_for_scan(p.as_ref());
            if f.trim().is_empty() {
                skipped_empty.push(i);
            } else {
                folded.push(f);
                index_map.push(i);
            }
        }
        let automaton = AhoCorasick::builder()
            .match_kind(MatchKind::LeftmostLongest)
            .build(&folded)
            .map_err(|err| LexiconError::Build(err.to_string()))?;
        Ok(Self {
            automaton,
            skipped_empty,
            index_map,
        })
    }

    #[must_use]
    pub fn skipped_empty(&self) -> &[usize] {
        &self.skipped_empty
    }

    /// 掃一段文字。依起點升序、互不重疊。
    #[must_use]
    pub fn scan(&self, text: &str) -> Vec<ScanMatch> {
        let folded = fold_for_scan(text);
        // 摺疊後第 i 個字元的位元組起點；最後補一個總長，讓 end 也查得到。
        let mut starts: Vec<usize> = folded.char_indices().map(|(b, _)| b).collect();
        starts.push(folded.len());
        let to_char = |byte: usize| starts.binary_search(&byte).ok();
        self.automaton
            .find_iter(&folded)
            .filter(|m| has_latin_word_boundary(&folded, m.start(), m.end()))
            .filter_map(|m| {
                Some(ScanMatch {
                    pattern: self.index_map[m.pattern().as_usize()],
                    start_char: to_char(m.start())?,
                    end_char: to_char(m.end())?,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opencc_loads() {
        init().expect("t2s 表要能載入");
    }

    #[test]
    fn key_traditional_and_simplified_collide() {
        assert_eq!(normalize_key("國家安全部"), normalize_key("国家安全部"));
        assert_eq!(normalize_key("國家安全部"), "国家安全部");
        assert_eq!(
            normalize_key("中華人民共和國外交部"),
            normalize_key("中华人民共和国外交部")
        );
    }

    #[test]
    fn key_fullwidth_case_whitespace_punctuation() {
        assert_eq!(normalize_key("ＡＰＴ２８"), "apt28");
        assert_eq!(normalize_key("APT 28"), "apt28");
        assert_eq!(normalize_key("apt-28"), "apt28");
        assert_eq!(normalize_key("  Fancy\tBear "), "fancybear");
        assert_eq!(normalize_key("TWCERT/CC"), "twcertcc");
        assert_eq!(normalize_key("U.S. Dept."), "usdept");
        assert_eq!(normalize_key("「外交部」（台灣）"), "外交部台湾");
        assert_eq!(normalize_key("中國·外交部"), "中国外交部");
        assert_eq!(normalize_key("中國　外交部"), "中国外交部", "全形空白");
    }

    #[test]
    fn key_can_change_length_and_empty_means_reject() {
        // 大小寫展開（ß 的大寫 ẞ → ß；İ → i + U+0307，後者不是字母數字被刪）
        assert_eq!(normalize_key("İstanbul"), "istanbul");
        assert_eq!(normalize_key("---"), "");
        assert_eq!(normalize_key("  "), "");
    }

    #[test]
    fn scan_fold_preserves_char_count() {
        for s in [
            "ＡＰＴ２８與國家安全部",
            "İstanbul 外交部",
            "Fancy Bear（APT28）",
            "",
            "😀 emoji 與 ＣＩＳＡ",
        ] {
            assert_eq!(
                fold_for_scan(s).chars().count(),
                s.chars().count(),
                "字元數要不變：{s}"
            );
        }
        assert_eq!(fold_for_scan("ＡＰＴ２８"), "apt28");
        assert_eq!(fold_for_scan("國家安全部"), "国家安全部");
        // İ 小寫會展開成兩個字元 → 掃描摺疊保留原字
        assert!(fold_for_scan("İ").starts_with('İ'));
    }

    #[test]
    fn latin_word_boundary() {
        let ok = |text: &str, pat: &str| {
            let start = text.find(pat).expect("測試字串要含 pattern");
            has_latin_word_boundary(text, start, start + pat.len())
        };
        assert!(ok("cisa said", "cisa"));
        assert!(ok("(cisa)", "cisa"));
        assert!(ok("美國cisa表示", "cisa"), "中文緊鄰不算詞字元");
        assert!(!ok("ciscas", "cisc"), "右邊還有字母");
        assert!(!ok("xcisa", "cisa"), "左邊還有字母");
        assert!(!ok("cisas", "cisa"));
        assert!(!ok("apt28", "apt"), "數字也算詞字元");
        assert!(ok("外交部發言人", "外交部"), "中文 pattern 不檢查邊界");
        assert!(!has_latin_word_boundary("abc", 1, 9), "越界回 false");
        assert!(!has_latin_word_boundary("abc", 1, 1), "空範圍回 false");
    }

    #[test]
    fn scanner_leftmost_longest_apt_vs_apt28() {
        let scanner = NameScanner::new(["APT", "APT28", "Fancy Bear"]).expect("build");
        let hits = scanner.scan("報告指出 apt28（Fancy Bear）與 APT 組織");
        let got: Vec<(usize, usize, usize)> = hits
            .iter()
            .map(|m| (m.pattern, m.start_char, m.end_char))
            .collect();
        // 「報告指出 」5 字元 → apt28 在 5..10；Fancy Bear 在 11..21；「）與 」之後 APT 在 24..27
        assert_eq!(got, vec![(1, 5, 10), (2, 11, 21), (0, 24, 27)]);
    }

    #[test]
    fn scanner_word_boundary_and_cjk() {
        let scanner = NameScanner::new(["CISA", "國家安全部"]).expect("build");
        assert!(
            scanner.scan("ciscas cisas xcisa").is_empty(),
            "拉丁要字邊界"
        );
        let hits = scanner.scan("美國ＣＩＳＡ與国家安全部發言人");
        assert_eq!(
            hits,
            vec![
                ScanMatch {
                    pattern: 0,
                    start_char: 2,
                    end_char: 6
                },
                ScanMatch {
                    pattern: 1,
                    start_char: 7,
                    end_char: 12
                },
            ],
            "全形、簡繁都命中，offset 是原文字元"
        );
    }

    #[test]
    fn scanner_reports_empty_patterns() {
        let scanner = NameScanner::new(["", "  ", "APT"]).expect("build");
        assert_eq!(scanner.skipped_empty(), &[0, 1]);
        let hits = scanner.scan("apt");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].pattern, 2, "回報的是呼叫端索引");
    }

    #[test]
    fn scanner_longest_dropped_by_boundary_is_not_backfilled() {
        // 文件化的已知限制：abc 因右邊界被丟，ab 不會補回。
        let scanner = NameScanner::new(["ab", "abc"]).expect("build");
        assert!(scanner.scan("abcd").is_empty());
    }
}
