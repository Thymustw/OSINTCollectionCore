//! 內容清理（ADR-016 D4，階段 5 M3-2）。
//!
//! 兩個入口：
//!
//! - [`extract_main`]：整份網頁 → 主內容純文字＋擷取品質分數。用 `rs-trafilatura`，
//!   送進去前先 [`split_cells`]，避免同一個表格儲存格裡的多個段落被黏成一串。
//! - [`html_to_text`]：HTML **片段**（RSS 的 summary／content）→ 保留段落、標題、清單、表格列的純文字。
//!   片段沒有版型雜訊，不需要主內容擷取；拿 trafilatura 處理短片段反而會把它當雜訊丟掉。
//!
//! 清理結果是衍生資料，原始證據不動（ADR-016 D4）。規則一改就調 [`CLEAN_VERSION`]，
//! 重新正規化（M3-3）靠它分辨文件是用哪一版規則清的。

use rs_trafilatura::{Options, extract_with_options};
use scraper::{ElementRef, Html, Node};

/// 清理規則版本。寫進 Document `attributes.clean_version`。**改了任何清理行為就加 1**。
///
/// - 1（2026-12-01）：網頁改用 rs-trafilatura＋split_cells；RSS content 轉純文字並寫入 body。
pub const CLEAN_VERSION: u32 = 1;

/// 擷取品質低於這個值就標成「擷取品質可疑」。
///
/// 依據（2026-12-01，eval 快取 379 頁新聞＋106 頁 TWCERT 實測）：分數 < 0.6 的 30 頁全是 BBC 影片／
/// 圖輯頁，正文只有一兩句圖說或影片說明；其中至少 1 頁（圖輯）確實漏掉了寫在圖說裡的正文。
/// 0.6 也是 rs-trafilatura 文件建議「考慮改用 LLM 擷取」的分界。只標記、不丟棄。
pub const LOW_QUALITY: f64 = 0.6;

/// [`extract_main`] 的結果。
#[derive(Debug, Clone, PartialEq)]
pub struct MainContent {
    /// 主內容純文字。段落之間有換行。
    pub text: String,
    /// rs-trafilatura 的擷取品質估計（0～1）。
    pub quality: f64,
}

impl MainContent {
    #[must_use]
    pub fn is_suspect(&self) -> bool {
        self.quality < LOW_QUALITY
    }
}

/// 整份網頁 → 主內容。擷取失敗（例如不是 HTML）回 `None`，呼叫端退回自己的做法。
#[must_use]
pub fn extract_main(html: &str) -> Option<MainContent> {
    let options = Options {
        include_tables: true,
        ..Options::default()
    };
    let result = extract_with_options(&split_cells(html), &options).ok()?;
    let text = match result.content_html.as_deref() {
        Some(structure) => restore_breaks(&result.content_text, structure),
        None => result.content_text,
    };
    let text = tidy(&text);
    if text.is_empty() {
        return None;
    }
    Some(MainContent {
        text,
        quality: result.extraction_quality,
    })
}

/// 在表格儲存格內，於 `</p>`、`<br>`、`</div>`、`</li>` 之後補一個 `<br>`，
/// 讓擷取器把同一格的多個段落當成不同行。
///
/// 為什麼需要：rs-trafilatura 0.2.2 把同一格的多個 `<p>` 直接相接、不加分隔。TWCERT 一份 IoC 公告
/// 一格有 13 個 SHA-256，原樣擷取只剩 2 個可辨識的雜湊（其餘黏成 832 字元的十六進位串），
/// 前處理後 27／27（2026-12-01 實測，同批其他 8 頁含雜湊的公告結果不變）。
///
/// 只動儲存格內部；儲存格外的 HTML 原樣保留。不完整的標籤（沒有 `>`）原樣輸出。
#[must_use]
pub fn split_cells(html: &str) -> String {
    let mut out = String::with_capacity(html.len() + html.len() / 64);
    let mut depth = 0usize;
    let mut rest = html;
    while let Some(lt) = rest.find('<') {
        out.push_str(&rest[..lt]);
        let tail = &rest[lt..];
        let Some(gt) = tail.find('>') else {
            out.push_str(tail);
            return out;
        };
        let tag = &tail[..=gt];
        let name = tag_name(tag);
        out.push_str(tag);
        match name.as_str() {
            "td" | "th" => depth += 1,
            "/td" | "/th" => depth = depth.saturating_sub(1),
            // 前後的空白不能省：rs-trafilatura 的 content_text 遇到 <br> 不一定補分隔，
            // 只插 "<br>" 時同一格的雜湊仍黏在一起（2026-12-01 實測 TWCERT 頁 2／27）；加空白後 27／27。
            "/p" | "br" | "/div" | "/li" if depth > 0 => out.push_str(" <br> "),
            _ => {}
        }
        rest = &tail[gt + 1..];
    }
    out.push_str(rest);
    out
}

/// 依 `content_html` 的區塊邊界，在 `content_text` 裡補換行。**只插換行，不增刪任何非空白字元。**
///
/// 為什麼需要：rs-trafilatura 0.2.2 的 `content_text` 只有在原始 HTML 的區塊之間本來就有空白時才換行；
/// 壓縮過的頁面（`</p></div><div><p>` 緊貼）整篇會黏成一行（2026-12-01 eval 快取 599 頁新聞中 18 頁
/// 超過 500 字卻 0 換行，全是 BBC Next.js 頁）。段落邊界是切段（M3-4）的依據，不能丟。
///
/// 為什麼不直接用 `content_html`：它**沒有經過**過濾，相關文章、排行榜等雜訊還在（同批頁面以 Python
/// trafilatura 為參考，`content_text` 字元二元組精確度平均 0.947、`content_html` 轉文字只有 0.748）。
/// 也不能在送進擷取器前全域補換行：那會改變擷取器的判斷，同批約 35 頁精確度從 0.97 掉到 0.55。
///
/// 做法：把 `content_html` 拆成依序的區塊文字，在 `content_text`（去空白後）裡由左往右對齊；
/// 對得上的區塊頭尾就是換行點。被過濾掉的雜訊區塊在 `content_text` 找不到，自然略過。
/// 短區塊（< 8 字）只在緊接目前位置時才算對上，避免在別處誤配。
fn restore_breaks(text: &str, structure: &str) -> String {
    let compact = squeeze(text);
    // 換行點，以 `compact` 的位元組位置表示。
    let mut cuts = std::collections::BTreeSet::new();
    let mut cursor = 0usize;
    for block in html_blocks(structure) {
        let block = squeeze(&block);
        if block.is_empty() {
            continue;
        }
        let rest = &compact[cursor..];
        let found = if rest.starts_with(&block) {
            Some(0)
        } else if block.chars().count() >= 8 {
            rest.find(&block)
        } else {
            None
        };
        if let Some(offset) = found {
            cuts.insert(cursor + offset);
            cursor += offset + block.len();
            cuts.insert(cursor);
        }
    }
    let mut out = String::with_capacity(text.len() + cuts.len());
    let mut seen = 0usize;
    for c in text.chars() {
        if !c.is_whitespace() {
            if seen > 0 && cuts.contains(&seen) && !out.ends_with('\n') {
                out.push('\n');
            }
            seen += c.len_utf8();
        }
        out.push(c);
    }
    out
}

fn squeeze(text: &str) -> String {
    text.chars().filter(|c| !c.is_whitespace()).collect()
}

/// `content_html` → 依序的區塊文字。區塊元素與表格儲存格的頭尾都是邊界。
fn html_blocks(structure: &str) -> Vec<String> {
    let doc = Html::parse_fragment(structure);
    let mut out = String::new();
    walk_blocks(doc.root_element(), &mut out);
    out.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect()
}

/// 跟 [`walk`] 一樣，但儲存格也換行、不輸出「 | 」：`content_text` 裡沒有那個分隔符號，加了就對不上。
fn walk_blocks(el: ElementRef<'_>, out: &mut String) {
    for child in el.children() {
        match child.value() {
            Node::Text(text) => out.push_str(text),
            Node::Element(e) => {
                let name = e.name();
                if SKIP.contains(&name) {
                    continue;
                }
                let Some(child_el) = ElementRef::wrap(child) else {
                    continue;
                };
                if name == "br" {
                    out.push('\n');
                } else if BLOCK.contains(&name) || name == "td" || name == "th" {
                    out.push('\n');
                    walk_blocks(child_el, out);
                    out.push('\n');
                } else {
                    walk_blocks(child_el, out);
                }
            }
            _ => {}
        }
    }
}

/// `<TD class=x>` → `td`；`</p >` → `/p`；`<br/>` → `br`。小寫、去屬性。
fn tag_name(tag: &str) -> String {
    let inner = tag.trim_start_matches('<');
    let closing = inner.starts_with('/');
    let inner = inner.trim_start_matches('/');
    let name: String = inner
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if closing { format!("/{name}") } else { name }
}

/// HTML 片段 → 保留結構的純文字。
///
/// 區塊元素（段落、標題、清單項、表格列、引言、`<br>`）換行；同一列的儲存格以「 | 」分隔；
/// 略過 `script`／`style`／`noscript`／`template`／`svg`。不含任何 HTML 標籤的輸入原樣整理空白後回傳。
#[must_use]
pub fn html_to_text(fragment: &str) -> String {
    if !fragment.contains('<') {
        return tidy(&decode_basic_entities(fragment));
    }
    let doc = Html::parse_fragment(fragment);
    let mut out = String::new();
    walk(doc.root_element(), &mut out);
    tidy_cells(&out)
}

const SKIP: &[&str] = &["script", "style", "noscript", "template", "svg", "head"];
const BLOCK: &[&str] = &[
    "p",
    "div",
    "section",
    "article",
    "header",
    "footer",
    "blockquote",
    "pre",
    "ul",
    "ol",
    "li",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "table",
    "tr",
    "dl",
    "dt",
    "dd",
    "figure",
    "figcaption",
    "hr",
];

fn walk(el: ElementRef<'_>, out: &mut String) {
    for child in el.children() {
        match child.value() {
            Node::Text(text) => out.push_str(text),
            Node::Element(e) => {
                let name = e.name();
                if SKIP.contains(&name) {
                    continue;
                }
                let Some(child_el) = ElementRef::wrap(child) else {
                    continue;
                };
                match name {
                    "br" => out.push('\n'),
                    "td" | "th" => {
                        walk(child_el, out);
                        out.push_str(" | ");
                    }
                    _ if BLOCK.contains(&name) => {
                        out.push('\n');
                        walk(child_el, out);
                        out.push('\n');
                    }
                    _ => walk(child_el, out),
                }
            }
            _ => {}
        }
    }
}

/// 每行壓縮空白，連續空行最多留一行。
fn tidy(text: &str) -> String {
    tidy_lines(text, false)
}

/// [`tidy`] 再去掉列尾的「 |」：那是 [`walk`] 在每個儲存格後補的分隔，最後一格後面那個是多餘的。
/// 只給 [`html_to_text`] 用；rs-trafilatura 自己的輸出裡也有「|」，那是內容，不能刪
/// （2026-12-01 實測：外交部記者會頁的附件表格，刪了就少字）。
fn tidy_cells(text: &str) -> String {
    tidy_lines(text, true)
}

fn tidy_lines(text: &str, strip_cell_separator: bool) -> String {
    let mut lines: Vec<String> = Vec::new();
    for raw in text.lines() {
        let line = raw.split_whitespace().collect::<Vec<_>>().join(" ");
        let line = if strip_cell_separator {
            line.trim_end_matches(" |").trim_end_matches('|').trim()
        } else {
            line.trim()
        };
        if line.is_empty() {
            if lines.last().is_some_and(|l| !l.is_empty()) {
                lines.push(String::new());
            }
        } else {
            lines.push(line.to_string());
        }
    }
    while lines.last().is_some_and(String::is_empty) {
        lines.pop();
    }
    lines.join("\n")
}

/// 純文字輸入（沒有標籤）也可能帶實體。只處理最常見的五個，其餘原樣。
fn decode_basic_entities(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
}

#[cfg(test)]
mod tests {
    use super::*;
    use scraper::Html;

    const HASH_A: &str = "a3f1c2d4e5b6a7980123456789abcdef0123456789abcdef0123456789abcdef";
    const HASH_B: &str = "b4e2d3c5f6a7b8091234567890abcdef1234567890abcdef1234567890abcdef";

    fn count_hashes(text: &str) -> usize {
        text.split(|c: char| !c.is_ascii_hexdigit())
            .filter(|t| t.len() == 64)
            .count()
    }

    #[test]
    fn split_cells_separates_paragraphs_inside_a_cell_only() {
        let html = format!(
            "<p>外</p><p>面</p><table><tr><td><p>{HASH_A}</p><p>{HASH_B}</p></td></tr></table>"
        );
        let out = split_cells(&html);
        assert!(
            out.contains(&format!("{HASH_A}</p> <br> <p>{HASH_B}")),
            "{out}"
        );
        assert!(out.starts_with("<p>外</p><p>面</p>"), "儲存格外不動：{out}");
    }

    #[test]
    fn split_cells_handles_case_attributes_and_broken_tags() {
        assert_eq!(
            split_cells("<TD class=\"x\">a<BR/>b</TD>"),
            "<TD class=\"x\">a<BR/> <br> b</TD>"
        );
        // 沒有 `>` 的殘缺標籤原樣輸出，不 panic、不吞內容。
        assert_eq!(split_cells("<td>a</p><br"), "<td>a</p> <br> <br");
        assert_eq!(split_cells("沒有標籤"), "沒有標籤");
    }

    #[test]
    fn split_cells_then_text_keeps_every_hash_in_a_cell() {
        // 結構照抄 TWCERT IoC 公告的表格（ADR-016 實驗 5-2d）：一格裡多個 <p>，<p> 之間沒有空白。
        let table = format!(
            "<table><tbody><tr><td><p><strong>描述</strong><br></p></td><td>IoC</td></tr>\
             <tr><td><p>The Gentlemen Windows<br></p></td><td><p>{HASH_A}</p><p>{HASH_B}</p></td></tr>\
             </tbody></table>"
        );
        // 對照組：不前處理時，儲存格的文字節點直接相接，兩個雜湊黏成一個 128 字元串。
        let glued: String = Html::parse_fragment(&table).root_element().text().collect();
        assert_eq!(count_hashes(&glued), 0, "對照組應重現黏接：{glued}");
        let text = html_to_text(&split_cells(&table));
        assert_eq!(count_hashes(&text), 2, "{text}");
    }

    /// 真實頁面：TWCERT 那份一格 13 個雜湊的公告，原始 HTML 有 27 個 SHA-256。
    /// 頁面不進 repo（ADR-016 Q6：語料不進 repo、避開轉載條款），放在 eval 快取。
    #[test]
    #[ignore = "需要本機 eval/.cache/raw/twcert/cp-104-10889-f86c4-1.html；CI 沒有"]
    fn extract_main_keeps_all_27_hashes_on_the_twcert_page() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../eval/.cache/raw/twcert/cp-104-10889-f86c4-1.html"
        );
        let html = std::fs::read_to_string(path)
            .expect("找不到 eval 快取頁面，請先跑 eval/fetch_corpus.py");
        assert_eq!(count_hashes(&html), 27, "快取頁面內容變了");
        let main = extract_main(&html).expect("應抽得到主內容");
        assert_eq!(count_hashes(&main.text), 27, "{}", main.text);
    }

    #[test]
    fn restore_breaks_only_inserts_newlines() {
        // content_text 黏成一行（壓縮過的頁面），content_html 有段落結構，另含一個被過濾掉的雜訊區塊。
        let text = "標題第一段內容很長很長很長。第二段內容也很長很長。表頭甲乙";
        let html = "<div><h1>標題</h1><p>第一段內容很長很長很長。</p>\
                    <ul><li>相關文章：完全不在正文裡的雜訊標題</li></ul>\
                    <p>第二段內容也很長很長。</p><table><tr><td>表頭</td><td>甲</td><td>乙</td></tr></table></div>";
        let out = restore_breaks(text, html);
        assert_eq!(
            out,
            "標題\n第一段內容很長很長很長。\n第二段內容也很長很長。\n表頭\n甲\n乙"
        );
        assert_eq!(squeeze(&out), squeeze(text), "非空白字元不能增刪");
    }

    #[test]
    fn restore_breaks_keeps_existing_layout_and_survives_mismatch() {
        // 已有換行的不重複加；結構完全對不上時原樣回傳。
        assert_eq!(
            restore_breaks("一段\n二段", "<p>一段</p><p>二段</p>"),
            "一段\n二段"
        );
        assert_eq!(restore_breaks("正文", "<p>完全無關的內容區塊</p>"), "正文");
        assert_eq!(restore_breaks("abc", ""), "abc");
    }

    /// 真實頁：eval 快取的新聞頁。壓縮過的頁面（標籤緊貼）以前整篇黏成一行。
    /// 驗兩件事：還原換行後非空白字元與 rs-trafilatura 原輸出完全相同；超過 500 字的正文都有換行。
    #[test]
    #[ignore = "需要本機 eval/.cache/pages/；CI 沒有。debug 建置約 3 分鐘，建議加 --cargo-profile release（約 16 秒）"]
    fn restore_breaks_on_cached_news_pages() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../eval/.cache/pages");
        let options = Options {
            include_tables: true,
            ..Options::default()
        };
        let (mut pages, mut glued_before, mut glued_after) = (0, 0, 0);
        for entry in std::fs::read_dir(dir).expect("找不到 eval 快取，請先跑 eval/fetch_corpus.py")
        {
            let path = entry.unwrap().path();
            let html = std::fs::read_to_string(&path).unwrap_or_default();
            let Ok(raw) = extract_with_options(&split_cells(&html), &options) else {
                continue;
            };
            let Some(main) = extract_main(&html) else {
                continue;
            };
            pages += 1;
            let (a, b) = (squeeze(&main.text), squeeze(&raw.content_text));
            if a != b {
                let i = a.chars().zip(b.chars()).take_while(|(x, y)| x == y).count();
                let around = |s: &str| {
                    s.chars()
                        .skip(i.saturating_sub(20))
                        .take(40)
                        .collect::<String>()
                };
                panic!(
                    "{} 第 {i} 字起不同\n還原後：{}\n原輸出：{}",
                    path.display(),
                    around(&a),
                    around(&b)
                );
            }
            let glued = |t: &str| t.chars().count() > 500 && !t.contains('\n');
            glued_before += usize::from(glued(&raw.content_text));
            glued_after += usize::from(glued(&main.text));
        }
        eprintln!("頁數 {pages}，>500 字且 0 換行：還原前 {glued_before}，還原後 {glued_after}");
        assert!(pages > 0);
        assert_eq!(glued_after, 0);
    }

    #[test]
    fn extract_main_returns_none_for_empty_input() {
        assert!(extract_main("").is_none());
    }

    #[test]
    fn html_to_text_keeps_structure() {
        let text = html_to_text(
            "<h2>摘要</h2><p>第一段<b>粗體</b>。</p><p>第二段</p><ul><li>甲</li><li>乙</li></ul>\
             <table><tr><td>CVE</td><td>分數</td></tr><tr><td>CVE-2026-1234</td><td>9.8</td></tr></table>\
             <script>alert(1)</script>",
        );
        assert_eq!(
            text,
            "摘要\n\n第一段粗體。\n\n第二段\n\n甲\n\n乙\n\nCVE | 分數\n\nCVE-2026-1234 | 9.8"
        );
    }

    #[test]
    fn html_to_text_passes_plain_text_through() {
        assert_eq!(
            html_to_text("  純文字   摘要 &amp; 說明 "),
            "純文字 摘要 & 說明"
        );
        assert_eq!(html_to_text(""), "");
    }

    #[test]
    fn html_to_text_br_becomes_newline() {
        assert_eq!(html_to_text("一<br>二<br/>三"), "一\n二\n三");
    }

    #[test]
    fn low_quality_threshold() {
        let m = |quality| MainContent {
            text: "x".into(),
            quality,
        };
        assert!(m(0.59).is_suspect());
        assert!(!m(0.6).is_suspect());
    }
}
