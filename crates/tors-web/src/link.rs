//! Query unescaping, link/magnet/`torrs://` parsing, and `resolve_file_index`.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use url::Url;

use crate::backend::TorrentFileStatDto;

/// Parsed torrent link specification handed to `WebBackend`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TorrentLinkSpec {
    /// Original link or source identifier.
    pub source: String,
    /// Lowercase 40-char hex infohash (if known synchronously, e.g. magnet/hash/`torrs://`).
    pub info_hash: String,
    /// Display name from magnet `dn` or `torrs://`.
    pub display_name: String,
    /// Trackers from magnet `tr` or `torrs://`.
    pub trackers: Vec<String>,
    /// Optional metadata from `torrs://` compact link.
    pub title: String,
    pub poster: String,
    pub category: String,
    /// Raw `.torrent` bytes if loaded from HTTP/file/upload.
    #[serde(skip)]
    pub torrent_bytes: Option<Vec<u8>>,
}

/// Decodes a query value once more, matching Go `api.unescapeQuery`.
/// A value whose `%` is not a valid escape (e.g. `"100% Pure"`, `"50%"`, `"%zz"`)
/// is kept unchanged instead of becoming empty or failing.
pub fn unescape_query(value: &str) -> String {
    match query_unescape_strict(value) {
        Ok(decoded) => decoded,
        Err(()) => value.to_string(),
    }
}

fn query_unescape_strict(s: &str) -> Result<String, ()> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(());
                }
                let hi = hex_val(bytes[i + 1]).ok_or(())?;
                let lo = hex_val(bytes[i + 2]).ok_or(())?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| ())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Extract raw query parameters (single-decoded) into a map, plus key presence tracking.
/// Matches Go's `c.Query("k")` and `_, ok := c.GetQuery("k")` semantics (note: we preserve
/// the raw percent-encoded value so callers can apply `unescape_query` explicitly).
pub fn parse_query_params(raw_query: Option<&str>) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Some(q) = raw_query else {
        return map;
    };
    if q.is_empty() {
        return map;
    }
    for part in q.split('&') {
        if part.is_empty() {
            continue;
        }
        let (k, v) = match part.split_once('=') {
            Some((k, v)) => (k, v),
            None => (part, ""),
        };
        let key = unescape_query(k);
        let val = unescape_query(v);
        map.entry(key).or_insert(val);
    }
    map
}

/// Resolve a file index from `file_stats`, `raw_file_count`, and the `index` query/path string.
///
/// **Single-file `.iso` fix**: Go TorrServer forced `index = 1` whenever `len(tor.Files()) == 1`,
/// which breaks virtual-disc `.iso` torrents that have 1 raw `.iso` file in BitTorrent but
/// expose virtual entries with IDs like `30000001`, `30000002`, ...!
///
/// Rules:
/// 1. If `index_str` parses as a non-negative integer `id` and either `file_stats.len() != 1`
///    or `file_stats` contains `id`, return `id`.
/// 2. If `file_stats.len() == 1` (single real file OR single virtual entry), return `file_stats[0].id`.
/// 3. If `file_stats` is empty and `raw_file_count == 1`, return `1` (compat before status ready).
/// 4. Otherwise parse `index_str` as `i32`, returning `-1` if missing or invalid.
pub fn resolve_file_index(
    file_stats: &[TorrentFileStatDto],
    raw_file_count: usize,
    index_str: &str,
) -> i32 {
    let parsed = index_str.trim().parse::<i32>().ok();

    if file_stats.len() == 1 {
        if let Some(id) = parsed {
            if file_stats[0].id == id {
                return id;
            }
            // Also accept index=1 for a single-file torrent whose only entry is virtual?
            // If index is explicitly requested and differs from the single virtual entry,
            // return the parsed id so callers can report 404 or match raw ID.
            return id;
        }
        return file_stats[0].id;
    }

    if let Some(id) = parsed {
        return id;
    }

    if file_stats.is_empty() && raw_file_count == 1 {
        return 1;
    }

    -1
}

/// Checks if a string consists solely of Base62 characters (`0-9a-zA-Z`).
pub fn is_base62(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Checks if a link is a `torrs://` URI or a compact Base62 token (`len > 45`).
pub fn is_torrs_link(link: &str) -> bool {
    link.starts_with("torrs://") || (link.len() > 45 && is_base62(link))
}

/// Parse a magnet URI, 40-hex infohash, 32-base32 infohash, `torrs://`/Base62 token,
/// HTTP(S) `.torrent` URL, or `file://` URL into a `TorrentLinkSpec`.
pub fn parse_link(link: &str) -> Result<TorrentLinkSpec, String> {
    let trimmed = link.trim().replace("&amp;", "&");
    if trimmed.is_empty() {
        return Err("link is empty".to_string());
    }

    if is_torrs_link(&trimmed) {
        return parse_torrs_hash(&trimmed);
    }

    // Raw 40-char hex or 32-char base32 hash without scheme
    if is_hex_hash(&trimmed) {
        return Ok(TorrentLinkSpec {
            source: trimmed.clone(),
            info_hash: trimmed.to_ascii_lowercase(),
            ..Default::default()
        });
    }
    if trimmed.len() == 32 && base32_decode(&trimmed).is_some_and(|b| b.len() == 20) {
        let bytes = base32_decode(&trimmed).unwrap();
        return Ok(TorrentLinkSpec {
            source: trimmed,
            info_hash: hex::encode(bytes),
            ..Default::default()
        });
    }

    if trimmed.to_ascii_lowercase().starts_with("magnet:") {
        return parse_magnet(&trimmed);
    }

    let url = Url::parse(&trimmed).map_err(|e| format!("invalid link: {e}"))?;
    match url.scheme().to_ascii_lowercase().as_str() {
        "magnet" => parse_magnet(&trimmed),
        "http" | "https" => Ok(TorrentLinkSpec {
            source: trimmed,
            ..Default::default()
        }),
        "file" => Ok(TorrentLinkSpec {
            source: trimmed,
            ..Default::default()
        }),
        other => Err(format!("unknown scheme \"{other}\": {trimmed}")),
    }
}

/// Validate a link (used by `/stream` when unauthenticated).
pub fn test_link(link: &str, allow_remote_urls: bool) -> Result<(), String> {
    if link.is_empty() {
        return Err("empty link".to_string());
    }
    let decoded = unescape_query(link);
    if is_torrs_link(&decoded) {
        parse_torrs_hash(&decoded)?;
        return Ok(());
    }
    if is_hex_hash(&decoded) {
        return Ok(());
    }
    if decoded.to_ascii_lowercase().starts_with("magnet:") {
        parse_magnet(&decoded)?;
        return Ok(());
    }
    if allow_remote_urls {
        let u = Url::parse(&decoded).map_err(|e| e.to_string())?;
        if matches!(u.scheme(), "http" | "https" | "file") {
            return Ok(());
        }
    }
    Err("invalid or disallowed link".to_string())
}

fn parse_magnet(uri: &str) -> Result<TorrentLinkSpec, String> {
    let url = Url::parse(uri).map_err(|e| format!("invalid magnet URI: {e}"))?;
    let mut info_hash = String::new();
    let mut display_name = String::new();
    let mut trackers = Vec::new();

    for (k, v) in url.query_pairs() {
        match k.as_ref() {
            "xt" => {
                let lower = v.to_ascii_lowercase();
                if let Some(h) = lower.strip_prefix("urn:btih:") {
                    if is_hex_hash(h) {
                        info_hash = h.to_string();
                    } else if let Some(bytes) = base32_decode(h) {
                        if bytes.len() == 20 {
                            info_hash = hex::encode(bytes);
                        }
                    }
                } else if let Some(h) = lower.strip_prefix("urn:btmh:1220") {
                    if h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()) {
                        info_hash = h[..40].to_string();
                    }
                }
            }
            "dn" => {
                if display_name.is_empty() {
                    display_name = v.into_owned();
                }
            }
            "tr" => {
                if !v.is_empty() {
                    trackers.push(v.into_owned());
                }
            }
            _ => {}
        }
    }

    if info_hash.is_empty() {
        return Err("magnet URI missing valid infohash".to_string());
    }

    Ok(TorrentLinkSpec {
        source: uri.to_string(),
        info_hash,
        display_name,
        trackers,
        ..Default::default()
    })
}

/// Minimal `torrs://` / Base62 decoder (supports TorrServer compact hash format:
/// Base62-encoded bytes starting with version byte + 20-byte SHA-1 hash + optional
/// length-prefixed JSON/fields).
pub fn parse_torrs_hash(raw: &str) -> Result<TorrentLinkSpec, String> {
    let token = raw.strip_prefix("torrs://").unwrap_or(raw).trim();
    if token.is_empty() {
        return Err("empty torrs hash".to_string());
    }
    let bytes = base62_decode(token).ok_or_else(|| "invalid base62 torrs hash".to_string())?;
    if bytes.len() < 20 {
        return Err("torrs hash too short".to_string());
    }

    // TorrServer torrshash format:
    // version byte (optional when raw is exactly 20 bytes) or tag-value JSON payload.
    // Check if the payload starts with a known version byte (1..=3) followed by 20-byte hash.
    let (hash_bytes, rest) = if bytes.len() >= 21 && (bytes[0] == 1 || bytes[0] == 2) {
        (&bytes[1..21], &bytes[21..])
    } else {
        (&bytes[..20], &bytes[20..])
    };
    let info_hash = hex::encode(hash_bytes);

    let mut spec = TorrentLinkSpec {
        source: raw.to_string(),
        info_hash,
        ..Default::default()
    };

    // Try parsing optional metadata JSON if present.
    if let Ok(text) = std::str::from_utf8(rest) {
        let trimmed = text.trim_matches('\0').trim();
        if trimmed.starts_with('{') {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
                if let Some(t) = v.get("title").and_then(|x| x.as_str()) {
                    spec.title = t.to_string();
                    spec.display_name = t.to_string();
                }
                if let Some(p) = v.get("poster").and_then(|x| x.as_str()) {
                    spec.poster = p.to_string();
                }
                if let Some(c) = v.get("category").and_then(|x| x.as_str()) {
                    spec.category = c.to_string();
                }
                if let Some(trs) = v.get("trackers").and_then(|x| x.as_array()) {
                    for tr in trs {
                        if let Some(s) = tr.as_str() {
                            spec.trackers.push(s.to_string());
                        }
                    }
                }
            }
        }
    }

    Ok(spec)
}

pub fn is_hex_hash(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn base32_decode(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut buffer: u64 = 0;
    let mut bits_left = 0u32;
    for ch in input.bytes() {
        if ch == b'=' || ch.is_ascii_whitespace() {
            continue;
        }
        let val = match ch.to_ascii_uppercase() {
            b'A'..=b'Z' => (ch.to_ascii_uppercase() - b'A') as u64,
            b'2'..=b'7' => (ch - b'2' + 26) as u64,
            _ => return None,
        };
        buffer = (buffer << 5) | val;
        bits_left += 5;
        if bits_left >= 8 {
            bits_left -= 8;
            out.push(((buffer >> bits_left) & 0xff) as u8);
        }
    }
    Some(out)
}

fn base62_decode(input: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    if input.is_empty() {
        return None;
    }
    let mut bytes = vec![0u8];
    for ch in input.bytes() {
        let digit = ALPHABET.iter().position(|&c| c == ch)? as u32;
        let mut carry = digit;
        for b in bytes.iter_mut().rev() {
            let val = (*b as u32) * 62 + carry;
            *b = (val & 0xff) as u8;
            carry = val >> 8;
        }
        while carry > 0 {
            bytes.insert(0, (carry & 0xff) as u8);
            carry >>= 8;
        }
    }
    // Preserve leading zeros represented by leading '0' chars.
    let leading_zeros = input.bytes().take_while(|&c| c == b'0').count();
    let trimmed = bytes.iter().position(|&b| b != 0).unwrap_or(bytes.len());
    let mut result = vec![0u8; leading_zeros];
    result.extend_from_slice(&bytes[trimmed..]);
    Some(result)
}

/// Extract infohash placeholder / filename when parsing raw `.torrent` bytes.
pub fn parse_torrent_bytes(data: &[u8], fallback_name: &str) -> TorrentLinkSpec {
    TorrentLinkSpec {
        source: fallback_name.to_string(),
        display_name: fallback_name
            .strip_suffix(".torrent")
            .unwrap_or(fallback_name)
            .to_string(),
        torrent_bytes: Some(data.to_vec()),
        ..Default::default()
    }
}
