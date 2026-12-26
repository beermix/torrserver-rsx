//! Torznab XML client matching TorrServer `server/torznab/torznab.go`.
//!
//! Parses Torznab RSS search results and `t=caps` probe responses using `quick-xml`.

use std::time::Duration;

use chrono::{DateTime, Utc};
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

use crate::models::TorrentDetails;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CategoryType {
    #[default]
    Default,
    Manual,
    All,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TorznabConfig {
    pub host: String,
    pub key: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub categories: String,
    #[serde(default)]
    pub cat_type: CategoryType,
}

#[derive(Debug, Error)]
pub enum TorznabError {
    #[error("invalid torznab host URL: {0}")]
    InvalidUrl(#[from] url::ParseError),
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("status: {0}")]
    Status(reqwest::StatusCode),
    #[error("invalid xml response: {0}")]
    Xml(String),
    #[error("api error: {0}")]
    Api(String),
    #[error("unexpected xml root: {0}")]
    UnexpectedRoot(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TorznabAttribute {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TorznabEnclosure {
    pub url: String,
    pub length: i64,
    pub content_type: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TorznabItem {
    pub title: String,
    pub link: String,
    pub description: String,
    pub pub_date: String,
    pub size: i64,
    pub indexer: String,
    pub prowlarr: String,
    pub enclosures: Vec<TorznabEnclosure>,
    pub attributes: Vec<TorznabAttribute>,
}

/// Normalizes a Torznab host and returns the URL pointing to `/api`.
/// Accepts hosts with or without scheme and with or without trailing `/api`.
pub fn build_api_url(host: &str) -> Result<Url, TorznabError> {
    let mut h = host.trim().to_string();
    if !h.starts_with("http://") && !h.starts_with("https://") {
        h = format!("http://{h}");
    }
    let h = h.trim_end_matches('/');
    let h = h.strip_suffix("/api").unwrap_or(h).trim_end_matches('/');
    Ok(Url::parse(&format!("{h}/api"))?)
}

/// Formats byte counts in binary units matching Go `torznab.formatSize` (`"512 B"`, `"1.5 GiB"`).
pub fn format_size(bytes: i64) -> String {
    const UNIT: i64 = 1024;
    if bytes < UNIT {
        return format!("{bytes} B");
    }
    let mut div = UNIT;
    let mut exp = 0usize;
    let mut n = bytes / UNIT;
    while n >= UNIT && exp < 5 {
        div *= UNIT;
        exp += 1;
        n /= UNIT;
    }
    let unit = ["K", "M", "G", "T", "P", "E"][exp];
    format!("{:.1} {unit}iB", bytes as f64 / div as f64)
}

/// Extracts a `btih` hash from a magnet URI.
pub fn extract_hash(magnet: &str) -> String {
    if !magnet.starts_with("magnet:?") {
        return String::new();
    }
    if let Ok(u) = Url::parse(magnet) {
        for (k, v) in u.query_pairs() {
            if k == "xt"
                && let Some(hash) = v.strip_prefix("urn:btih:")
            {
                return hash.to_string();
            }
        }
    }
    String::new()
}

fn parse_date(date_str: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc2822(date_str.trim())
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

fn resolve_xml_ref(name: &str) -> Option<String> {
    match name {
        "amp" => Some("&".to_string()),
        "lt" => Some("<".to_string()),
        "gt" => Some(">".to_string()),
        "quot" => Some("\"".to_string()),
        "apos" => Some("'".to_string()),
        s if s.starts_with("#x") || s.starts_with("#X") => u32::from_str_radix(&s[2..], 16)
            .ok()
            .and_then(char::from_u32)
            .map(|c| c.to_string()),
        s if s.starts_with('#') => s[1..]
            .parse::<u32>()
            .ok()
            .and_then(char::from_u32)
            .map(|c| c.to_string()),
        _ => None,
    }
}

/// Parses a Torznab RSS XML document into [`TorrentDetails`] items.
pub fn parse_torznab_rss(xml: &str) -> Result<Vec<TorrentDetails>, TorznabError> {
    let mut reader = Reader::from_str(xml);
    let mut items: Vec<TorznabItem> = Vec::new();
    let mut cur_item: Option<TorznabItem> = None;
    let mut cur_field: Option<String> = None;
    let mut text_buf = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let local = e.local_name().into_inner().to_string();
                if local == "item" {
                    cur_item = Some(TorznabItem::default());
                } else if cur_item.is_some() {
                    if local == "enclosure" {
                        if let Some(ref mut item) = cur_item {
                            item.enclosures.push(parse_enclosure(&e));
                        }
                    } else if local == "attr" {
                        if let Some(ref mut item) = cur_item {
                            item.attributes.push(parse_attr(&e));
                        }
                    } else {
                        cur_field = Some(local);
                        text_buf.clear();
                    }
                }
            }
            Ok(Event::Empty(e)) => {
                let local = e.local_name().into_inner();
                if let Some(ref mut item) = cur_item {
                    if local == "enclosure" {
                        item.enclosures.push(parse_enclosure(&e));
                    } else if local == "attr" {
                        item.attributes.push(parse_attr(&e));
                    }
                }
            }
            Ok(Event::Text(t)) => {
                if cur_field.is_some() {
                    text_buf.push_str(&t.xml10_content());
                }
            }
            Ok(Event::CData(c)) => {
                if cur_field.is_some() {
                    text_buf.push_str(&c);
                }
            }
            Ok(Event::GeneralRef(r)) => {
                if cur_field.is_some()
                    && let Some(resolved) = resolve_xml_ref(&r)
                {
                    text_buf.push_str(&resolved);
                }
            }
            Ok(Event::End(e)) => {
                let local = e.local_name().into_inner().to_string();
                if local == "item" {
                    if let Some(item) = cur_item.take() {
                        items.push(item);
                    }
                    cur_field = None;
                    text_buf.clear();
                } else if cur_field.as_deref() == Some(local.as_str()) {
                    if let Some(ref mut item) = cur_item {
                        let val = text_buf.trim().to_string();
                        match local.as_str() {
                            "title" => item.title = val,
                            "link" => item.link = val,
                            "description" => item.description = val,
                            "pubDate" => item.pub_date = val,
                            "size" => item.size = val.parse::<i64>().unwrap_or(0),
                            "jackettindexer" => item.indexer = val,
                            "prowlarrindexer" => item.prowlarr = val,
                            _ => {}
                        }
                    }
                    cur_field = None;
                    text_buf.clear();
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(TorznabError::Xml(e.to_string())),
            _ => {}
        }
    }

    let results = items
        .into_iter()
        .map(|item| {
            let tracker = if item.indexer.is_empty() {
                item.prowlarr
            } else {
                item.indexer
            };
            let mut detail = TorrentDetails {
                title: item.title.clone(),
                name: item.title,
                link: item.link,
                tracker,
                create_date: parse_date(&item.pub_date),
                ..Default::default()
            };

            if let Some(enc) = item.enclosures.first() {
                detail.link = enc.url.clone();
                detail.size = format_size(enc.length);
            } else {
                detail.size = format_size(item.size);
            }

            for attr in item.attributes {
                match attr.name.as_str() {
                    "magneturl" => {
                        detail.magnet = attr.value;
                        detail.hash = extract_hash(&detail.magnet);
                    }
                    "seeders" => detail.seed = attr.value.parse().unwrap_or(0),
                    "peers" => detail.peer = attr.value.parse().unwrap_or(0),
                    _ => {}
                }
            }

            if detail.magnet.is_empty() && detail.link.starts_with("magnet:") {
                detail.magnet = detail.link.clone();
                detail.hash = extract_hash(&detail.magnet);
            }

            detail
        })
        .collect();

    Ok(results)
}

fn parse_enclosure(e: &quick_xml::events::BytesStart<'_>) -> TorznabEnclosure {
    let mut enc = TorznabEnclosure::default();
    for attr in e.attributes().flatten() {
        let val = attr
            .normalized_value(quick_xml::XmlVersion::Implicit1_0)
            .map(|c| c.into_owned())
            .unwrap_or_default();
        match attr.key.into_inner() {
            "url" => enc.url = val,
            "length" => enc.length = val.parse().unwrap_or(0),
            "type" => enc.content_type = val,
            _ => {}
        }
    }
    enc
}

fn parse_attr(e: &quick_xml::events::BytesStart<'_>) -> TorznabAttribute {
    let mut out = TorznabAttribute::default();
    for attr in e.attributes().flatten() {
        let val = attr
            .normalized_value(quick_xml::XmlVersion::Implicit1_0)
            .map(|c| c.into_owned())
            .unwrap_or_default();
        match attr.key.into_inner() {
            "name" => out.name = val,
            "value" => out.value = val,
            _ => {}
        }
    }
    out
}

/// Validates a Torznab `t=caps` XML probe response.
pub fn parse_torznab_caps(xml: &str) -> Result<(), TorznabError> {
    let mut reader = Reader::from_str(xml);
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) | Ok(Event::Empty(e)) => {
                let local = e.local_name().into_inner().to_string();
                if local == "error" {
                    let mut code = String::new();
                    let mut desc = String::new();
                    for attr in e.attributes().flatten() {
                        let val = attr
                            .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                            .map(|c| c.into_owned())
                            .unwrap_or_default();
                        match attr.key.into_inner() {
                            "code" => code = val,
                            "description" => desc = val,
                            _ => {}
                        }
                    }
                    let msg = if desc.is_empty() { code } else { desc };
                    return Err(TorznabError::Api(msg));
                }
                if local != "caps" {
                    return Err(TorznabError::UnexpectedRoot(local));
                }
                return Ok(());
            }
            Ok(Event::Eof) => return Err(TorznabError::Xml("empty xml document".into())),
            Err(e) => return Err(TorznabError::Xml(e.to_string())),
            _ => {}
        }
    }
}

/// HTTP client for Torznab indexers.
#[derive(Clone)]
pub struct TorznabClient {
    http: Client,
    user_agent: String,
}

impl TorznabClient {
    pub fn new(http: Client, version: &str) -> Self {
        Self {
            http,
            user_agent: format!("TorrServer-Torznab/{version}"),
        }
    }

    /// Searches one or all configured Torznab indexers.
    pub async fn search(
        &self,
        configs: &[TorznabConfig],
        query: &str,
        index: isize,
    ) -> Vec<TorrentDetails> {
        if configs.is_empty() {
            return Vec::new();
        }
        if index >= 0 && (index as usize) < configs.len() {
            let cfg = &configs[index as usize];
            if cfg.host.is_empty() || cfg.key.is_empty() {
                return Vec::new();
            }
            return self.search_one(cfg, query).await.unwrap_or_default();
        }

        let mut all = Vec::new();
        for cfg in configs {
            if cfg.host.is_empty() || cfg.key.is_empty() {
                continue;
            }
            if let Ok(results) = self.search_one(cfg, query).await {
                all.extend(results);
            }
        }
        all
    }

    /// Performs a search against a single Torznab indexer.
    pub async fn search_one(
        &self,
        cfg: &TorznabConfig,
        query: &str,
    ) -> Result<Vec<TorrentDetails>, TorznabError> {
        let mut u = build_api_url(&cfg.host)?;
        {
            let mut pairs = u.query_pairs_mut();
            pairs.append_pair("apikey", &cfg.key);
            pairs.append_pair("t", "search");
            pairs.append_pair("q", query);
            match cfg.cat_type {
                CategoryType::All => {}
                CategoryType::Manual => {
                    if !cfg.categories.is_empty() {
                        pairs.append_pair("cat", &cfg.categories);
                    }
                }
                CategoryType::Default => {
                    pairs.append_pair("cat", "5000,2000");
                }
            }
        }

        let resp = self
            .http
            .get(u)
            .header("User-Agent", &self.user_agent)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;

        if !resp.status().is_success() {
            return Err(TorznabError::Status(resp.status()));
        }

        let xml = resp.text().await?;
        parse_torznab_rss(&xml)
    }

    /// Tests connectivity and API key against a Torznab indexer (`t=caps`).
    pub async fn test(&self, host: &str, key: &str) -> Result<(), TorznabError> {
        let mut u = build_api_url(host)?;
        u.query_pairs_mut()
            .append_pair("apikey", key)
            .append_pair("t", "caps");

        let resp = self
            .http
            .get(u)
            .header("User-Agent", &self.user_agent)
            .timeout(Duration::from_secs(15))
            .send()
            .await?;

        if !resp.status().is_success() {
            return Err(TorznabError::Status(resp.status()));
        }

        let xml = resp.text().await?;
        parse_torznab_caps(&xml)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_api_url() {
        assert_eq!(
            build_api_url("localhost:9117").unwrap().as_str(),
            "http://localhost:9117/api"
        );
        assert_eq!(
            build_api_url("https://idx.example.com/api/").unwrap().as_str(),
            "https://idx.example.com/api"
        );
    }

    #[test]
    fn test_parse_torznab_rss_formats_size_in_binary_units() {
        let xml = r#"<rss><channel>
<item><title>a &amp; b</title><enclosure url="magnet:?xt=urn:btih:aa" length="1610612736" type="application/x-bittorrent"/><torznab:attr name="seeders" value="42"/><torznab:attr name="peers" value="7"/></item>
<item><title>b</title><size>512</size></item>
</channel></rss>"#;
        let results = parse_torznab_rss(xml).unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].title, "a & b");
        assert_eq!(results[0].size, "1.5 GiB");
        assert_eq!(results[0].hash, "aa");
        assert_eq!(results[0].seed, 42);
        assert_eq!(results[0].peer, 7);
        assert_eq!(results[1].size, "512 B");
    }

    #[test]
    fn test_parse_torznab_caps() {
        assert!(parse_torznab_caps("<caps></caps>").is_ok());
        assert!(matches!(
            parse_torznab_caps(r#"<error code="100" description="Invalid API Key"/>"#),
            Err(TorznabError::Api(msg)) if msg == "Invalid API Key"
        ));
        assert!(matches!(
            parse_torznab_caps("<rss/>"),
            Err(TorznabError::UnexpectedRoot(root)) if root == "rss"
        ));
    }

    #[test]
    fn test_extract_hash() {
        assert_eq!(
            extract_hash("magnet:?xt=urn:btih:deadbeef&dn=test"),
            "deadbeef"
        );
        assert_eq!(extract_hash("http://example.com/a.torrent"), "");
    }
}
