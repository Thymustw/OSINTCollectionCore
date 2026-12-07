//! Static Web connector。
//!
//! 抓取走 `connector-sdk` 的 SSRF Guard／rate limit；title／description 用 `scraper` 抽，
//! 正文用 `content-clean::extract_main`（rs-trafilatura，ADR-016 D4／M3-2）；擷取失敗時退回
//! 舊的「article／main／body 可見文字」做法，不讓原本抽得到的頁面變成空白。
//! 一次 collect 把整份 HTML 存成一筆 RawEvidence。
//!
//! Checkpoint：優先 HTTP ETag／Last-Modified（304 不算新內容）；沒有條件標頭時用 body SHA-256
//! 比對。規格沒指定 Static Web 增量策略，選這組是因為多數靜態頁至少會給其中一種訊號，
//! 而且比「每次都當新證據」少寫重複 blob。

use async_trait::async_trait;
use connector_sdk::{
    CheckpointStore, CollectContext, CollectResult, ConnectorCheckpoint, ConnectorError,
    ConnectorHealth, ConnectorTrait, DiscoverItem, EvidenceSink, GuardedFetcher, NewRawEvidence,
    ParsedItem, sha256_hex,
};
use core_model::{Connector, RawEvidence, Source};
use scraper::{Html, Selector};
use serde::Deserialize;
use serde_json::json;

/// 從 HTML 抽出的主要欄位。
#[derive(Debug, Clone, PartialEq)]
pub struct ExtractedPage {
    pub title: Option<String>,
    pub description: Option<String>,
    pub body_text: String,
    pub site_name: Option<String>,
    pub author: Option<String>,
    /// rs-trafilatura 的擷取品質（0～1）。`None`＝主內容擷取失敗、正文來自退回做法。
    pub extraction_quality: Option<f64>,
}

/// Static Web connector。
pub struct StaticWebConnector<E, C> {
    fetcher: GuardedFetcher,
    evidence: E,
    checkpoints: C,
}

impl<E, C> StaticWebConnector<E, C> {
    pub const CONNECTOR_TYPE: &'static str = "static_web";
    pub const VERSION: &'static str = env!("CARGO_PKG_VERSION");

    pub fn new(fetcher: GuardedFetcher, evidence: E, checkpoints: C) -> Self {
        Self {
            fetcher,
            evidence,
            checkpoints,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
struct StaticWebConfig {
    /// 覆寫 Source.base_url。未填就用 Source.base_url。
    url: Option<String>,
}

fn page_url(source: &Source, connector: &Connector) -> Result<String, ConnectorError> {
    let cfg: StaticWebConfig =
        serde_json::from_value(connector.configuration.clone()).unwrap_or_default();
    if let Some(url) = cfg.url.filter(|u| !u.trim().is_empty()) {
        return Ok(url);
    }
    source
        .base_url
        .as_ref()
        .filter(|u| !u.trim().is_empty())
        .cloned()
        .ok_or_else(|| ConnectorError::Policy {
            message:
                "Source.base_url 與 configuration.url 都是空的。Static Web connector 需要一個頁面 URL"
                    .into(),
        })
}

#[async_trait]
impl<E, C> ConnectorTrait for StaticWebConnector<E, C>
where
    E: EvidenceSink,
    C: CheckpointStore,
{
    fn connector_type(&self) -> &'static str {
        Self::CONNECTOR_TYPE
    }

    fn version(&self) -> &'static str {
        Self::VERSION
    }

    async fn discover(&self, source: &Source) -> Result<Vec<DiscoverItem>, ConnectorError> {
        let url = source
            .base_url
            .as_ref()
            .filter(|u| !u.trim().is_empty())
            .ok_or_else(|| ConnectorError::Policy {
                message: "Source.base_url 是空的。請在 Source 填靜態頁 URL".into(),
            })?;
        Ok(vec![DiscoverItem {
            url: url.clone(),
            title: Some(source.name.clone()),
        }])
    }

    async fn collect(&self, ctx: &CollectContext) -> Result<CollectResult, ConnectorError> {
        let url = page_url(&ctx.source, &ctx.connector)?;
        let etag = ctx.checkpoint.etag.clone();
        let last_modified = ctx.checkpoint.last_modified.clone();
        let mut extra: Vec<(&str, &str)> = Vec::new();
        if let Some(value) = etag.as_deref() {
            extra.push(("If-None-Match", value));
        }
        if let Some(value) = last_modified.as_deref() {
            extra.push(("If-Modified-Since", value));
        }

        let fetched = self.fetcher.get(&url, &extra).await?;
        let mut checkpoint = ctx.checkpoint.clone();
        checkpoint.last_retrieved_at = Some(ctx.now);
        if let Some(value) = fetched.header("etag").map(str::to_string) {
            checkpoint.etag = Some(value);
        }
        if let Some(value) = fetched.header("last-modified").map(str::to_string) {
            checkpoint.last_modified = Some(value);
        }

        if fetched.is_not_modified() {
            return Ok(CollectResult {
                fetched: false,
                evidence: None,
                checkpoint,
            });
        }

        let digest = sha256_hex(&fetched.body);
        if ctx
            .checkpoint
            .content_sha256
            .as_deref()
            .is_some_and(|prev| prev == digest)
        {
            checkpoint.content_sha256 = Some(digest);
            return Ok(CollectResult {
                fetched: false,
                evidence: None,
                checkpoint,
            });
        }
        checkpoint.content_sha256 = Some(digest);

        let content_type = fetched
            .header("content-type")
            .map(|value| value.split(';').next().unwrap_or(value).trim().to_string())
            .or_else(|| Some("text/html".into()));
        let mime_type = content_type.clone();
        let evidence = NewRawEvidence {
            source_id: ctx.source.id,
            connector_id: ctx.connector.id,
            collection_ids: ctx.collection_ids.clone(),
            external_id: Some(url.clone()),
            source_url: fetched.url.to_string(),
            retrieved_at: ctx.now,
            content_type,
            mime_type,
            http_status: Some(i32::from(fetched.status)),
            http_headers: fetched.headers_json(),
            metadata: json!({
                "connector_type": Self::CONNECTOR_TYPE,
                "elapsed_ms": fetched.elapsed_ms,
            }),
            collector_version: Self::VERSION.to_string(),
            body: fetched.body,
        };
        Ok(CollectResult {
            fetched: true,
            evidence: Some(evidence),
            checkpoint,
        })
    }

    async fn parse(&self, body: &[u8]) -> Result<Vec<ParsedItem>, ConnectorError> {
        parse_html(body)
    }

    async fn create_raw_evidence(
        &self,
        evidence: NewRawEvidence,
    ) -> Result<RawEvidence, ConnectorError> {
        self.evidence.persist(evidence).await
    }

    async fn update_checkpoint(
        &self,
        connector: &Connector,
        checkpoint: &ConnectorCheckpoint,
    ) -> Result<(), ConnectorError> {
        self.checkpoints.save(connector, checkpoint).await
    }

    async fn health(&self) -> ConnectorHealth {
        ConnectorHealth {
            healthy: true,
            message: format!(
                "{} {} 就緒（遠端探活由 collect 執行，health 不對外發請求）",
                Self::CONNECTOR_TYPE,
                Self::VERSION
            ),
        }
    }
}

/// 給測試與 normalizer 共用的 HTML 抽取。
pub fn parse_html(body: &[u8]) -> Result<Vec<ParsedItem>, ConnectorError> {
    let page = extract_page(body);
    if page.title.is_none() && page.body_text.is_empty() {
        return Err(ConnectorError::Parse {
            message:
                "HTML 抽不到 title 也抽不到正文。請確認內容是 HTML，或改用 REST／RSS connector"
                    .into(),
        });
    }
    let mut attributes = serde_json::Map::new();
    attributes.insert("body_text".into(), json!(page.body_text));
    attributes.insert("connector_type".into(), json!("static_web"));
    attributes.insert("clean_version".into(), json!(content_clean::CLEAN_VERSION));
    match page.extraction_quality {
        Some(quality) => {
            attributes.insert("extraction_quality".into(), json!(quality));
            // 只標記不丟棄：低分頁多半是影片／圖輯頁，正文本來就只有一兩句（2026-12-01 實測）。
            attributes.insert(
                "extraction_suspect".into(),
                json!(quality < content_clean::LOW_QUALITY),
            );
        }
        None => {
            attributes.insert("extraction_suspect".into(), json!(true));
            attributes.insert("extraction_fallback".into(), json!(true));
        }
    }
    if let Some(site_name) = &page.site_name {
        attributes.insert("site_name".into(), json!(site_name));
    }
    Ok(vec![ParsedItem {
        external_id: None,
        url: None,
        title: page.title,
        published_at: None,
        summary: page.description,
        author: page.author,
        attributes: serde_json::Value::Object(attributes),
    }])
}

/// 合理但不完美的內容抽取：title、meta description、可見文字。
pub fn extract_page(body: &[u8]) -> ExtractedPage {
    let html = String::from_utf8_lossy(body);
    let document = Html::parse_document(&html);
    let title = first_text(&document, "title")
        .or_else(|| meta_content(&document, "og:title"))
        .or_else(|| meta_content(&document, "twitter:title"));
    let description = meta_content(&document, "description")
        .or_else(|| meta_content(&document, "og:description"))
        .or_else(|| meta_content(&document, "twitter:description"));
    let (body_text, extraction_quality) = match content_clean::extract_main(&html) {
        Some(main) => (main.text, Some(main.quality)),
        None => (visible_text(&document), None),
    };
    let site_name = meta_content(&document, "og:site_name");
    let author = meta_content(&document, "author");
    ExtractedPage {
        title,
        description,
        body_text,
        site_name,
        author,
        extraction_quality,
    }
}

fn first_text(document: &Html, selector: &str) -> Option<String> {
    let sel = Selector::parse(selector).ok()?;
    let text = document
        .select(&sel)
        .next()?
        .text()
        .collect::<Vec<_>>()
        .join(" ");
    let trimmed = collapse_ws(&text);
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

fn meta_content(document: &Html, property: &str) -> Option<String> {
    let sel = Selector::parse("meta").ok()?;
    for el in document.select(&sel) {
        let prop = el
            .value()
            .attr("property")
            .or_else(|| el.value().attr("name"))
            .unwrap_or("");
        if prop.eq_ignore_ascii_case(property) {
            let content = el.value().attr("content").unwrap_or("").trim();
            if !content.is_empty() {
                return Some(content.to_string());
            }
        }
    }
    None
}

fn visible_text(document: &Html) -> String {
    let skip = Selector::parse("script, style, noscript, svg, template").ok();
    let root_sel = Selector::parse("article, main, [role=main], body").ok();
    let Some(root_sel) = root_sel else {
        return String::new();
    };
    let root = document.select(&root_sel).next();
    let Some(root) = root else {
        return collapse_ws(&document.root_element().text().collect::<String>());
    };
    let mut parts = Vec::new();
    collect_visible(&root, skip.as_ref(), &mut parts);
    collapse_ws(&parts.join(" "))
}

fn collect_visible(
    element: &scraper::ElementRef<'_>,
    skip: Option<&Selector>,
    parts: &mut Vec<String>,
) {
    if let Some(skip) = skip
        && skip.matches(element)
    {
        return;
    }
    for child in element.children() {
        match child.value() {
            scraper::node::Node::Text(text) => {
                let t = text.text.trim();
                if !t.is_empty() {
                    parts.push(t.to_string());
                }
            }
            scraper::node::Node::Element(_) => {
                if let Some(el) = scraper::ElementRef::wrap(child) {
                    collect_visible(&el, skip, parts);
                }
            }
            _ => {}
        }
    }
}

fn collapse_ws(input: &str) -> String {
    input.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    const HTML: &str = r#"<!doctype html>
<html>
<head>
  <title>CVE-2026-0001 advisory</title>
  <meta name="description" content="fixture page">
  <meta property="og:site_name" content="NVD">
  <meta name="author" content="Jane Doe">
</head>
<body>
  <script>alert(1)</script>
  <article>
    <h1>CVE-2026-0001</h1>
    <p>This is the main body text.</p>
  </article>
</body>
</html>
"#;

    #[test]
    fn extracts_title_description_and_body() {
        let page = extract_page(HTML.as_bytes());
        assert_eq!(page.title.as_deref(), Some("CVE-2026-0001 advisory"));
        assert_eq!(page.description.as_deref(), Some("fixture page"));
        assert_eq!(page.site_name.as_deref(), Some("NVD"));
        assert_eq!(page.author.as_deref(), Some("Jane Doe"));
        assert!(page.body_text.contains("This is the main body text."));
        assert!(
            !page.body_text.contains("alert"),
            "script 不該進正文：{}",
            page.body_text
        );
    }

    #[test]
    fn parse_html_returns_one_item() {
        let items = parse_html(HTML.as_bytes()).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title.as_deref(), Some("CVE-2026-0001 advisory"));
        assert_eq!(items[0].summary.as_deref(), Some("fixture page"));
        assert_eq!(items[0].author.as_deref(), Some("Jane Doe"));
        assert_eq!(items[0].attributes["site_name"], "NVD");
        assert!(
            items[0].attributes["body_text"]
                .as_str()
                .unwrap()
                .contains("main body")
        );
    }

    #[test]
    fn main_content_drops_navigation_and_keeps_paragraph_breaks() {
        // 版型照新聞網站（壓縮過、標籤緊貼）：<main> 裡每段一個 <div><p>。
        // rs-trafilatura 對太短或太單純的合成頁會走另一條路徑（整篇併成一個 <p>，甚至只留一段），
        // 不代表真實頁的行為，所以正文要有幾段不同的句子。
        let sentences = [
            "研究人員指出，攻擊者利用路由器韌體漏洞取得遠端控制權限，影響範圍遍及多個國家。",
            "資安廠商表示，受影響的設備多半仍使用出廠預設密碼，管理介面直接暴露在網際網路上。",
            "主管機關呼籲使用者盡速更新韌體，並關閉不必要的遠端管理功能，以降低遭入侵的風險。",
            "分析人員認為，這波攻擊與先前針對邊界設備的行動手法相近，可能出自同一個組織。",
            "部分企業已開始盤點網路設備清單，並要求供應商提供修補時程與替代方案。",
        ];
        let body: String = sentences
            .iter()
            .map(|s| format!("<div class=\"x\"><p class=\"y\">{s}</p></div>"))
            .collect();
        let html = format!(
            "<html><head><title>韌體漏洞</title></head><body>\
             <nav><a href='/'>首頁</a> <a href='/news'>新聞</a> <a href='/about'>關於我們</a></nav>\
             <main><div><h1>韌體漏洞</h1></div>{body}</main>\
             <footer>訂閱電子報 版權所有</footer></body></html>"
        );
        let page = extract_page(html.as_bytes());
        for s in sentences {
            assert!(
                page.body_text.lines().any(|l| l == s),
                "每段要各自成行：{s}\n---\n{}",
                page.body_text
            );
        }
        assert!(
            !page.body_text.contains("關於我們"),
            "導覽列不該進正文：{}",
            page.body_text
        );
        assert!(
            !page.body_text.contains("訂閱電子報"),
            "頁尾不該進正文：{}",
            page.body_text
        );
        assert!(page.extraction_quality.is_some());
        let items = parse_html(html.as_bytes()).unwrap();
        assert_eq!(
            items[0].attributes["clean_version"],
            content_clean::CLEAN_VERSION
        );
        assert!(items[0].attributes["extraction_quality"].is_number());
    }

    #[test]
    fn empty_html_explains_next_step() {
        let err = parse_html(b"<html><body></body></html>").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("HTML"), "{msg}");
    }
}
