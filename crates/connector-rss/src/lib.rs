//! RSS 2.0／Atom 1.0 connector。
//!
//! 抓取走 `connector-sdk` 的 SSRF Guard／rate limit；解析用 `feed-rs`。
//! 一次 collect 把整份 feed body 存成一筆 RawEvidence（V0.1 不做 per-item blob）。

use std::io::Cursor;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use connector_sdk::{
    CheckpointStore, CollectContext, CollectResult, ConnectorCheckpoint, ConnectorError,
    ConnectorHealth, ConnectorTrait, DiscoverItem, EvidenceSink, GuardedFetcher, NewRawEvidence,
    ParsedItem,
};
use core_model::{Connector, RawEvidence, Source};
use feed_rs::model::{Content, FeedType, Text};
use serde_json::{Value, json};

/// RSS／Atom connector。
pub struct RssConnector<E, C> {
    fetcher: GuardedFetcher,
    evidence: E,
    checkpoints: C,
}

impl<E, C> RssConnector<E, C> {
    pub const CONNECTOR_TYPE: &'static str = "rss";
    pub const VERSION: &'static str = env!("CARGO_PKG_VERSION");

    pub fn new(fetcher: GuardedFetcher, evidence: E, checkpoints: C) -> Self {
        Self {
            fetcher,
            evidence,
            checkpoints,
        }
    }
}

#[async_trait]
impl<E, C> ConnectorTrait for RssConnector<E, C>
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
        discover_feed(source)
    }

    async fn collect(&self, ctx: &CollectContext) -> Result<CollectResult, ConnectorError> {
        let url = ctx
            .source
            .base_url
            .as_ref()
            .ok_or_else(|| ConnectorError::Policy {
                message: "Source.base_url 是空的。RSS／Atom connector 需要一個 feed URL".into(),
            })?;

        let etag = ctx.checkpoint.etag.clone();
        let last_modified = ctx.checkpoint.last_modified.clone();
        let mut extra: Vec<(&str, &str)> = Vec::new();
        if let Some(value) = etag.as_deref() {
            extra.push(("If-None-Match", value));
        }
        if let Some(value) = last_modified.as_deref() {
            extra.push(("If-Modified-Since", value));
        }

        let fetched = self.fetcher.get(url, &extra).await?;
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

        let content_type = fetched
            .header("content-type")
            .map(|value| value.split(';').next().unwrap_or(value).trim().to_string());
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
        parse_feed(body)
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

fn discover_feed(source: &Source) -> Result<Vec<DiscoverItem>, ConnectorError> {
    let url = source
        .base_url
        .as_ref()
        .ok_or_else(|| ConnectorError::Policy {
            message: "Source.base_url 是空的。請在 Source 填 RSS／Atom feed URL".into(),
        })?;
    Ok(vec![DiscoverItem {
        url: url.clone(),
        title: Some(source.name.clone()),
    }])
}

/// 給測試與不需要完整 connector 的呼叫端。
pub fn parse_feed(body: &[u8]) -> Result<Vec<ParsedItem>, ConnectorError> {
    let feed = feed_rs::parser::parse(Cursor::new(body)).map_err(|err| ConnectorError::Parse {
        message: format!("feed-rs 無法解析這份 RSS／Atom：{err}。請確認內容是 RSS 2.0 或 Atom 1.0"),
    })?;
    let feed_kind = match feed.feed_type {
        FeedType::Atom => "atom",
        FeedType::JSON => "json_feed",
        FeedType::RSS0 | FeedType::RSS1 | FeedType::RSS2 => "rss",
    };
    let feed_title = feed
        .title
        .as_ref()
        .map(text_value)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let items = feed
        .entries
        .into_iter()
        .map(|entry| {
            let url = entry.links.first().map(|link| link.href.clone());
            let title = entry.title.as_ref().map(text_value);
            // summary／content 常是 HTML（RSS description、content:encoded、Atom type="html"），
            // 轉成保留段落的純文字（ADR-016 D4，M3-2）。全文放 body_text，不再塞進 summary：
            // 以前沒有 summary 時拿全文 HTML 當 summary，body 永遠是空的，切段只切得到摘要。
            let summary = entry
                .summary
                .as_ref()
                .map(|t| content_clean::html_to_text(&t.content))
                .filter(|s| !s.is_empty());
            let body_text = entry
                .content
                .as_ref()
                .filter(|c| is_textual(c))
                .and_then(|c| c.body.as_deref())
                .map(content_clean::html_to_text)
                .filter(|s| !s.is_empty());
            let published_at: Option<DateTime<Utc>> =
                entry.published.map(|ts| ts.with_timezone(&Utc));
            let author = entry
                .authors
                .first()
                .map(|person| person.name.trim().to_string())
                .filter(|s| !s.is_empty());
            let mut attributes = serde_json::Map::new();
            attributes.insert("feed_type".into(), json!(feed_kind));
            if let Some(feed_title) = &feed_title {
                attributes.insert("feed_title".into(), json!(feed_title));
            }
            attributes.insert("clean_version".into(), json!(content_clean::CLEAN_VERSION));
            if let Some(body_text) = body_text {
                attributes.insert("body_text".into(), json!(body_text));
            }
            ParsedItem {
                external_id: Some(entry.id),
                url,
                title,
                published_at,
                summary,
                author,
                attributes: Value::Object(attributes),
            }
        })
        .collect();
    Ok(items)
}

fn text_value(text: &Text) -> String {
    text.content.clone()
}

/// Atom 的 content 若是非文字 MIME（例如 image/png），body 是 base64，不能當正文。
/// RSS 的 content:encoded 由 feed-rs 標成 text/html。
fn is_textual(content: &Content) -> bool {
    let mime = content.content_type.as_str();
    mime.starts_with("text/") || mime.contains("html") || mime.contains("xml")
}

#[cfg(test)]
mod tests {
    use super::*;

    const RSS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/">
  <channel>
    <title>Test Feed</title>
    <link>http://127.0.0.1/feed</link>
    <description>fixture</description>
    <item>
      <title>CVE-2026-0001</title>
      <link>http://127.0.0.1/cve</link>
      <guid>CVE-2026-0001</guid>
      <pubDate>Wed, 10 Sep 2026 12:00:00 GMT</pubDate>
      <description>test item</description>
      <dc:creator>Example Press</dc:creator>
    </item>
  </channel>
</rss>
"#;

    const ATOM: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Atom Fixture</title>
  <id>urn:osint:atom-fixture</id>
  <updated>2026-09-10T12:00:00Z</updated>
  <entry>
    <title>Atom Item</title>
    <id>urn:osint:atom-1</id>
    <link href="http://127.0.0.1/atom-1"/>
    <updated>2026-09-10T12:00:00Z</updated>
    <summary>atom summary</summary>
    <author><name>Atom Author</name></author>
  </entry>
</feed>
"#;

    #[test]
    fn parses_rss2() {
        let items = parse_feed(RSS.as_bytes()).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title.as_deref(), Some("CVE-2026-0001"));
        assert_eq!(items[0].external_id.as_deref(), Some("CVE-2026-0001"));
        assert_eq!(items[0].attributes["feed_type"], "rss");
        assert_eq!(items[0].attributes["feed_title"], "Test Feed");
        assert_eq!(items[0].author.as_deref(), Some("Example Press"));
    }

    #[test]
    fn parses_atom() {
        let items = parse_feed(ATOM.as_bytes()).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title.as_deref(), Some("Atom Item"));
        assert_eq!(items[0].attributes["feed_type"], "atom");
        assert_eq!(items[0].attributes["feed_title"], "Atom Fixture");
        assert_eq!(items[0].author.as_deref(), Some("Atom Author"));
    }

    /// 新聞網站常見寫法：description 是包 HTML 的短摘要，content:encoded 是全文 HTML。
    const RSS_FULLTEXT: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">
  <channel>
    <title>News</title>
    <link>http://127.0.0.1/</link>
    <description>fixture</description>
    <item>
      <title>韌體漏洞</title>
      <link>http://127.0.0.1/a</link>
      <guid>a</guid>
      <description><![CDATA[<p><img src="x.jpg"/>研究人員指出<b>路由器</b>漏洞。</p>]]></description>
      <content:encoded><![CDATA[<p>第一段。</p><p>第二段 &amp; 補充。</p><ul><li>受影響型號甲</li></ul><script>alert(1)</script>]]></content:encoded>
    </item>
    <item>
      <title>只有全文</title>
      <link>http://127.0.0.1/b</link>
      <guid>b</guid>
      <content:encoded><![CDATA[<p>全文一。</p><p>全文二。</p>]]></content:encoded>
    </item>
  </channel>
</rss>
"#;

    #[test]
    fn rss_content_becomes_body_text_and_summary_is_plain() {
        let items = parse_feed(RSS_FULLTEXT.as_bytes()).unwrap();
        assert_eq!(
            items[0].summary.as_deref(),
            Some("研究人員指出路由器漏洞。")
        );
        assert_eq!(
            items[0].attributes["body_text"],
            "第一段。\n\n第二段 & 補充。\n\n受影響型號甲"
        );
        assert_eq!(
            items[0].attributes["clean_version"],
            content_clean::CLEAN_VERSION
        );
        // 以前沒有 description 時把全文 HTML 塞進 summary；現在 summary 留空、全文進 body。
        assert_eq!(items[1].summary, None);
        assert_eq!(items[1].attributes["body_text"], "全文一。\n\n全文二。");
    }

    #[test]
    fn atom_html_content_becomes_body_text() {
        let atom = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>A</title><id>urn:a</id><updated>2026-09-10T12:00:00Z</updated>
  <entry>
    <title>T</title><id>urn:a:1</id><updated>2026-09-10T12:00:00Z</updated>
    <summary type="html">&lt;p&gt;摘要&lt;/p&gt;</summary>
    <content type="html">&lt;h2&gt;小標&lt;/h2&gt;&lt;p&gt;內文&lt;/p&gt;</content>
  </entry>
</feed>"#;
        let items = parse_feed(atom.as_bytes()).unwrap();
        assert_eq!(items[0].summary.as_deref(), Some("摘要"));
        assert_eq!(items[0].attributes["body_text"], "小標\n\n內文");
    }

    #[test]
    fn plain_rss_has_no_body_text() {
        let items = parse_feed(RSS.as_bytes()).unwrap();
        assert_eq!(items[0].summary.as_deref(), Some("test item"));
        assert!(items[0].attributes.get("body_text").is_none());
    }

    #[test]
    fn malformed_feed_explains_next_step() {
        let err = parse_feed(b"<not-a-feed/>").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("RSS"), "{msg}");
    }
}
