//! 中英斷句（ADR-016 D7 第 2 點）。輸出是**連續、不重疊、覆蓋全文**的字元區間——
//! 段落 offset 直接由這些區間組成，所以空白與換行一律歸給前一句，不丟任何字元。
//!
//! 句界：
//! - 全形 `。！？；`、半形 `!?;`：遇到就斷（連續標點如 `？！`、`……` 視為一個句尾）。
//! - 半形 `.`：後面接空白或文末才斷（`3.14`、`example.com`、`v1.2.3` 不斷），而且**不是縮寫**
//!   （KNOWN_GAPS §30，見 [`is_abbreviation_before`]）。
//! - 換行：一律斷（標題、清單、段落）。
//! - 句尾後緊接的收尾引號／括號（`」』”’）)】》`）併入前一句。
//! - 在 `「『（(【《“` 等開括號內不斷句；括號深度遇到換行歸零，避免一個沒關的括號吃掉整篇。

/// 一句：`[start, end)` 字元偏移。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

impl Span {
    #[must_use]
    pub fn len(self) -> usize {
        self.end - self.start
    }

    #[must_use]
    pub fn is_empty(self) -> bool {
        self.end == self.start
    }
}

fn is_hard_terminator(c: char) -> bool {
    matches!(c, '。' | '！' | '？' | '；' | '!' | '?' | ';' | '…')
}

fn is_closer(c: char) -> bool {
    matches!(
        c,
        '」' | '』' | '”' | '’' | '）' | ')' | '】' | '》' | '〉' | ']' | '"' | '\''
    )
}

fn is_opener(c: char) -> bool {
    matches!(c, '「' | '『' | '“' | '（' | '(' | '【' | '《' | '〈' | '[')
}

/// 稱謂、公司與常見縮寫（不含點，比對時忽略大小寫的第一個字母以外部分不做）。
///
/// **封閉清單，刻意不用「大寫開頭、四個字母以內」這類寬鬆規則**：2026-12-07 開發 DB 16,833 段統計
/// 「X. 後接空白」的高頻詞，`News.` 60、`Post.` 35、`Iran.` 6、`June.` 5 都是真句尾
/// （「…said the Washington Post. The…」），寬鬆規則會把它們黏住。這裡只收統計裡出現、而且幾乎
/// 不會出現在句尾的：Mr. 84、Ltd. 37、Co. 30、Inc. 30、No. 24、Ms. 11、St. 10、Dr. 10、Dept. 7，
/// 加上同類的 Mrs／Prof／Corp／Jr／Sr／vs／etc／Vol／Fig／approx。
const ABBREVIATIONS: &[&str] = &[
    "Mr", "Mrs", "Ms", "Dr", "Prof", "St", "Jr", "Sr", "Ltd", "Co", "Inc", "Corp", "Dept", "No",
    "Vol", "Fig", "vs", "etc", "approx",
];

/// `chars[dot]` 是 `.`：它是不是縮寫的一部分（不該當句尾）。
///
/// 1. **點號縮寫**：句點前是「單一字母＋`.`」連續兩組以上，例 `U.S.`、`U.K.`、`D.C.`、`e.g.`、`i.e.`
///    （統計：U.S. 396、U.K. 10、D.C. 9、U.N. 9、e.g. 13）。
/// 2. **單一大寫字母**：`J. Smith` 的人名縮寫（統計：S. 23、J. 18、R. 13…）。
/// 3. [`ABBREVIATIONS`] 裡的詞。
///
/// 取捨：句子剛好以縮寫結尾（「…made in the U.S. Then…」）會跟下一句黏成一句。只讓段落稍長，
/// 不會像多切一刀那樣產生語意碎片——對 `pack` 與語意切段，少切比多切安全。
fn is_abbreviation_before(chars: &[char], dot: usize) -> bool {
    // 往前取緊鄰句點的「字母與點」串（遇到其他字元停）。
    let mut start = dot;
    while start > 0 && (chars[start - 1].is_ascii_alphabetic() || chars[start - 1] == '.') {
        start -= 1;
    }
    let token: String = chars[start..dot].iter().collect();
    if token.is_empty() {
        return false;
    }
    // 1. 點號縮寫：token（不含最後的點）形如 "U.S" → 以 '.' 切開後每段都是單一字母、至少兩段。
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() >= 2 && parts.iter().all(|p| p.chars().count() == 1) {
        return true;
    }
    if token.contains('.') {
        return false;
    }
    // 2. 單一大寫字母（人名縮寫）。小寫單字母（"a."）多半是清單編號或句尾，不擋。
    let mut it = token.chars();
    if let (Some(c), None) = (it.next(), it.next()) {
        return c.is_ascii_uppercase();
    }
    // 3. 縮寫表。
    ABBREVIATIONS.contains(&token.as_str())
}

/// `chars` 是整份串接文字的字元。回傳的區間依序覆蓋 `0..chars.len()`。
#[must_use]
pub fn split_sentences(chars: &[char]) -> Vec<Span> {
    let n = chars.len();
    let mut spans = Vec::new();
    let mut start = 0;
    let mut depth: u32 = 0;
    let mut i = 0;
    while i < n {
        let c = chars[i];
        if c == '\n' {
            depth = 0;
            let end = i + 1;
            spans.push(Span { start, end });
            start = end;
            i = end;
            continue;
        }
        if is_opener(c) {
            depth = depth.saturating_add(1);
            i += 1;
            continue;
        }
        let mut closes_quoted = false;
        if is_closer(c) && depth > 0 && !matches!(c, '"' | '\'') {
            depth -= 1;
            // 「已修補。」：句尾標點在引號內、緊接收尾引號 → 句子在引號之後結束。
            closes_quoted =
                depth == 0 && i > 0 && (is_hard_terminator(chars[i - 1]) || chars[i - 1] == '.');
            if !closes_quoted {
                i += 1;
                continue;
            }
        }
        let ends_sentence = closes_quoted
            || depth == 0
                && (is_hard_terminator(c)
                    || (c == '.'
                        && (i + 1 == n
                            || (chars[i + 1].is_whitespace()
                                && !is_abbreviation_before(chars, i)))));
        if !ends_sentence {
            i += 1;
            continue;
        }
        // 吃掉連續句尾標點、收尾引號括號、以及同一行的後續空白（不含換行：換行自己是句界）。
        let mut end = i + 1;
        while end < n && (is_hard_terminator(chars[end]) || chars[end] == '.') {
            end += 1;
        }
        while end < n && is_closer(chars[end]) {
            end += 1;
        }
        while end < n && chars[end].is_whitespace() && chars[end] != '\n' {
            end += 1;
        }
        spans.push(Span { start, end });
        start = end;
        i = end;
    }
    if start < n {
        spans.push(Span { start, end: n });
    }
    spans
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(text: &str) -> Vec<String> {
        let chars: Vec<char> = text.chars().collect();
        split_sentences(&chars)
            .into_iter()
            .map(|s| chars[s.start..s.end].iter().collect())
            .collect()
    }

    fn assert_covers(text: &str) {
        let chars: Vec<char> = text.chars().collect();
        let spans = split_sentences(&chars);
        let mut pos = 0;
        for s in &spans {
            assert_eq!(s.start, pos, "區間不連續：{spans:?}");
            assert!(s.end > s.start, "空區間：{spans:?}");
            pos = s.end;
        }
        assert_eq!(pos, chars.len(), "沒有覆蓋到文末");
    }

    #[test]
    fn chinese_terminators_split() {
        assert_eq!(
            split("第一句。第二句！第三句？第四；尾"),
            vec!["第一句。", "第二句！", "第三句？", "第四；", "尾"]
        );
    }

    #[test]
    fn closing_quote_stays_with_sentence() {
        assert_eq!(
            split("他說：「已修補。」接著離開。"),
            vec!["他說：「已修補。」", "接著離開。"]
        );
    }

    #[test]
    fn period_inside_brackets_does_not_split() {
        assert_eq!(
            split("影響版本（7.2.0。含以下）均需更新。下一句"),
            vec!["影響版本（7.2.0。含以下）均需更新。", "下一句"]
        );
    }

    #[test]
    fn english_period_needs_whitespace() {
        assert_eq!(
            split("See example.com v1.2.3 now. Pi is 3.14. End"),
            vec!["See example.com v1.2.3 now. ", "Pi is 3.14. ", "End"]
        );
    }

    /// KNOWN_GAPS §30：縮寫不當句尾。每一類都取自 2026-12-07 語料統計的高頻詞。
    #[test]
    fn abbreviations_do_not_end_sentences() {
        for text in [
            "In 2019, the U.S. government said so.",
            "Talks between the U.K. and D.C. officials continued.",
            "Some vendors, e.g. Cisco, patched.",
            "That is, i.e. the second one.",
            "Mr. Smith and Dr. Lee met Ms. Wang.",
            "Acme Ltd. and Foo Co. merged with Bar Inc. last year.",
            "See No. 5 in Vol. 3 and Fig. 2 for details.",
            "J. R. Smith wrote it.",
        ] {
            assert_eq!(split(text), vec![text], "不該斷：{text}");
        }
    }

    /// 反例：統計裡同樣高頻、但其實是真句尾的（News.／Post.／Iran.／June.），以及數字、小寫單字母。
    #[test]
    fn real_sentence_ends_still_split() {
        assert_eq!(
            split("He told the Washington Post. The next day he left."),
            vec!["He told the Washington Post. ", "The next day he left."]
        );
        assert_eq!(
            split("Sanctions on Iran. Talks resumed in June. Then stopped."),
            vec![
                "Sanctions on Iran. ",
                "Talks resumed in June. ",
                "Then stopped."
            ]
        );
        assert_eq!(split("Version 2. Next"), vec!["Version 2. ", "Next"]);
        assert_eq!(split("item a. Next"), vec!["item a. ", "Next"]);
        // 文末的縮寫仍是文末（沒有下一句可黏）。
        assert_eq!(split("Made in the U.S."), vec!["Made in the U.S."]);
    }

    /// 取捨（見 is_abbreviation_before）：句子剛好以縮寫結尾時會跟下一句黏在一起。寫死這個行為。
    #[test]
    fn sentence_ending_in_abbreviation_merges_with_next() {
        assert_eq!(
            split("It was made in the U.S. Then it shipped."),
            vec!["It was made in the U.S. Then it shipped."]
        );
    }

    #[test]
    fn newline_always_splits_and_resets_depth() {
        assert_eq!(split("標題（未關\n正文。"), vec!["標題（未關\n", "正文。"]);
    }

    #[test]
    fn repeated_punctuation_is_one_terminator() {
        assert_eq!(split("真的？！好……然後"), vec!["真的？！", "好……", "然後"]);
    }

    #[test]
    fn spans_cover_everything() {
        for text in [
            "",
            "\n\n",
            "  前導空白。  中間  \n\n尾巴",
            "沒有標點的一長串文字",
            "Mixed 中英. 混合！ end?",
            "🔥 emoji。é 組合字元。",
        ] {
            assert_covers(text);
        }
    }
}
