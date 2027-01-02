//! Saved torrent metadata models (`TorrentMeta`, `FileStatEntry`, and legacy v1 `TorrentDb`)
//! plus bencoded `info` dictionary summary extraction.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use librqbit_buffers::ByteBuf;
use librqbit_core::torrent_metainfo::TorrentMetaV1Info;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Natural numeric string comparator matching Go `server/utils/strings.go::CompareStrings`.
/// UTF-8 char-boundary safe.
pub fn compare_strings(first: &str, second: &str) -> Ordering {
    if first == second {
        return Ordering::Equal;
    }
    let fb = first.as_bytes();
    let sb = second.as_bytes();
    let min_len = fb.len().min(sb.len());
    let mut prefix_len = 0;
    while prefix_len < min_len && fb[prefix_len] == sb[prefix_len] {
        prefix_len += 1;
    }
    // Back up to a valid UTF-8 boundary in both strings before slicing.
    while prefix_len > 0 && (!first.is_char_boundary(prefix_len) || !second.is_char_boundary(prefix_len))
    {
        prefix_len -= 1;
    }
    // Back up to the first digit of a number the common prefix ends in ("1" of "1" and "10")
    while prefix_len > 0 && fb[prefix_len - 1].is_ascii_digit() {
        prefix_len -= 1;
    }
    let r1 = &first[prefix_len..];
    let r2 = &second[prefix_len..];

    let n1 = number_prefix(r1);
    let n2 = number_prefix(r2);
    match (n1, n2) {
        (Some(a), Some(b)) => {
            if a == b {
                r1.cmp(r2)
            } else {
                a.cmp(&b)
            }
        }
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => r1.cmp(r2),
    }
}

fn number_prefix(s: &str) -> Option<u128> {
    let end = s.bytes().take_while(|b| b.is_ascii_digit()).count();
    if end == 0 {
        return None;
    }
    s[..end].parse::<u128>().ok()
}

/// Canonical raw BitTorrent file entry stored in `torrents_meta.file_stats` (1-based `id`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStatEntry {
    pub id: i32,
    pub path: String,
    pub length: i64,
}

/// Normalized torrent metadata stored in the `torrents_meta` table (schema v2).
///
/// Does NOT embed `InfoBytes` (stored as raw binary chunks in `torrents_info`) and does NOT
/// use `#[serde(flatten)]` extra maps. Pre-stores `name` and canonical `file_stats` so
/// `/torrents list` never parses bencoded `info_bytes` or relies on LAMPA's `data` field.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentMeta {
    pub info_hash: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trackers: Vec<Vec<String>>,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub display_name: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub category: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub poster: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data: String,

    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub timestamp: i64,

    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub size: i64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_stats: Vec<FileStatEntry>,
}

impl TorrentMeta {
    /// Parses a v2 `TorrentMeta` from compact JSON bytes, filling `info_hash` from `fallback_hash`
    /// if absent and normalizing to lowercase.
    pub fn from_json_bytes(
        buf: &[u8],
        fallback_hash: Option<&str>,
    ) -> Result<Self, serde_json::Error> {
        let mut meta: Self = serde_json::from_slice(buf)?;
        if meta.info_hash.is_empty()
            && let Some(h) = fallback_hash
        {
            meta.info_hash = h.trim().to_ascii_lowercase();
        } else {
            meta.info_hash = meta.info_hash.trim().to_ascii_lowercase();
        }
        Ok(meta)
    }

    pub fn hash_hex(&self) -> String {
        self.info_hash.trim().to_ascii_lowercase()
    }

    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// Populates missing `name`, `size`, and `file_stats` from raw bencoded `info_bytes`
    /// (falling back to `data` JSON's `TorrServer.Files` when `info_bytes` is absent).
    pub fn hydrate_from_info_bytes(&mut self, info_bytes: Option<&[u8]>) {
        if let Some(bytes) = info_bytes
            && let Some((name, total_len, stats)) = extract_info_summary(bytes, &self.info_hash)
        {
            if self.name.is_empty() {
                self.name = name;
            }
            if self.size == 0 && total_len > 0 {
                self.size = total_len;
            }
            if self.file_stats.is_empty() {
                self.file_stats = stats;
            }
            return;
        }

        if self.file_stats.is_empty() && !self.data.is_empty() {
            let from_data = extract_files_from_data(&self.data);
            if !from_data.is_empty() {
                self.file_stats = from_data;
            }
        }
        if self.name.is_empty() && !self.display_name.is_empty() {
            self.name = self.display_name.clone();
        }
    }
}

/// Extracts `(name, total_length, sorted_file_stats)` from a bencoded BitTorrent v1 `info` dict
/// without computing SHA-1, matching `tors_bt::TorrentMetaInfo::from_info_bytes` file sorting
/// and 1-based `id` assignment.
pub fn extract_info_summary(
    info_bytes: &[u8],
    fallback_hash: &str,
) -> Option<(String, i64, Vec<FileStatEntry>)> {
    let info: TorrentMetaV1Info<ByteBuf<'_>> = librqbit_bencode::from_bytes(info_bytes).ok()?;
    let encoding = info.detect_encoding();
    let name = info
        .name
        .as_ref()
        .map(|n| encoding.decode(n.0).0.into_owned())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| fallback_hash.trim().to_ascii_lowercase());

    let mut raw_files: Vec<(String, i64)> = Vec::new();
    let mut total_length: u64 = 0;

    match (info.length, info.files.as_ref()) {
        (Some(len), None) => {
            let padding = info
                .attr
                .as_ref()
                .map(|a| a.0.contains(&b'p'))
                .unwrap_or(false);
            if !padding {
                raw_files.push((name.clone(), len as i64));
            }
            total_length = len;
        }
        (None, Some(multi)) => {
            for f in multi {
                total_length = total_length.saturating_add(f.length);
                let padding = f
                    .attr
                    .as_ref()
                    .map(|a| a.0.contains(&b'p'))
                    .unwrap_or(false);
                if padding {
                    continue;
                }
                let parts: Vec<String> = f
                    .path
                    .iter()
                    .map(|p| encoding.decode(p.0).0.into_owned())
                    .collect();
                let rel_path = parts.join("/");
                let full_path = if name.is_empty() {
                    rel_path
                } else {
                    format!("{name}/{rel_path}")
                };
                raw_files.push((full_path, f.length as i64));
            }
        }
        _ => return None,
    }

    raw_files.sort_by(|a, b| compare_strings(&a.0, &b.0));
    let stats = raw_files
        .into_iter()
        .enumerate()
        .map(|(idx, (path, length))| FileStatEntry {
            id: (idx + 1) as i32,
            path,
            length,
        })
        .collect();

    Some((name, total_length as i64, stats))
}

/// Fallback extractor for `TorrServer.Files` inside legacy `TorrentDb.data` JSON when
/// `info_bytes` is unavailable.
pub fn extract_files_from_data(data: &str) -> Vec<FileStatEntry> {
    let Ok(val) = serde_json::from_str::<Value>(data) else {
        return Vec::new();
    };
    let Some(files) = val
        .get("TorrServer")
        .and_then(|ts| ts.get("Files"))
        .and_then(|f| f.as_array())
    else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(files.len());
    for (idx, item) in files.iter().enumerate() {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let path = obj
            .get("path")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if path.is_empty() {
            continue;
        }
        let id = obj
            .get("id")
            .and_then(|v| v.as_i64())
            .map(|n| n as i32)
            .unwrap_or((idx + 1) as i32);
        let length = obj.get("length").and_then(|v| v.as_i64()).unwrap_or(0);
        out.push(FileStatEntry { id, path, length });
    }
    out
}

/// Legacy v1 saved torrent entry (stored in `tors_kv` under `Torrents\0<hash>`).
///
/// Retained for automatic v1 -> v2 migration, `--rdb` v1 fallback, and compatibility callers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TorrentDb {
    #[serde(rename = "Trackers", default, skip_serializing_if = "Option::is_none")]
    pub trackers: Option<Vec<Vec<String>>>,

    #[serde(rename = "InfoHash", default)]
    pub info_hash: String,

    #[serde(rename = "InfoBytes", default, skip_serializing_if = "Option::is_none")]
    pub info_bytes: Option<String>,

    #[serde(rename = "DisplayName", default, skip_serializing_if = "String::is_empty")]
    pub display_name: String,

    #[serde(rename = "ChunkSize", default, skip_serializing_if = "Option::is_none")]
    pub chunk_size: Option<i64>,

    #[serde(rename = "Storage", default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<Value>,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub category: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub poster: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data: String,

    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub timestamp: i64,

    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub size: i64,

    /// Additional legacy fields preserved on v1 JSON round-trip.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

impl TorrentDb {
    /// Parses a `TorrentDb` entry from JSON bytes. If `InfoHash` is empty in JSON,
    /// fills it from `fallback_hash`.
    pub fn from_json_bytes(
        buf: &[u8],
        fallback_hash: Option<&str>,
    ) -> Result<Self, serde_json::Error> {
        let mut t: TorrentDb = serde_json::from_slice(buf)?;
        if t.info_hash.is_empty()
            && let Some(h) = fallback_hash
        {
            t.info_hash = h.trim().to_ascii_lowercase();
        } else {
            t.info_hash = t.info_hash.trim().to_ascii_lowercase();
        }
        Ok(t)
    }

    /// Decodes base64 `InfoBytes` if present.
    pub fn decode_info_bytes(&self) -> Option<Vec<u8>> {
        use base64::Engine as _;
        let b64 = self.info_bytes.as_deref()?;
        if b64.is_empty() {
            return None;
        }
        base64::engine::general_purpose::STANDARD.decode(b64).ok()
    }

    /// Encodes raw `InfoBytes` as standard base64.
    pub fn set_info_bytes(&mut self, bytes: &[u8]) {
        use base64::Engine as _;
        self.info_bytes = Some(base64::engine::general_purpose::STANDARD.encode(bytes));
    }

    /// Normalized lowercase hex infohash.
    pub fn hash_hex(&self) -> String {
        self.info_hash.trim().to_ascii_lowercase()
    }

    /// Serializes to compact JSON.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// Converts a legacy `TorrentDb` into normalized `(TorrentMeta, Option<Vec<u8>>)`,
    /// pre-computing `name` and `file_stats` from decoded `InfoBytes` (or `data` fallback).
    pub fn into_meta_and_info(self) -> (TorrentMeta, Option<Vec<u8>>) {
        let info_bytes = self.decode_info_bytes();
        let hash = self.hash_hex();
        let mut meta = TorrentMeta {
            info_hash: hash,
            trackers: self.trackers.unwrap_or_default(),
            display_name: self.display_name,
            name: String::new(),
            title: self.title,
            category: self.category,
            poster: self.poster,
            data: self.data,
            timestamp: self.timestamp,
            size: self.size,
            file_stats: Vec::new(),
        };
        meta.hydrate_from_info_bytes(info_bytes.as_deref());
        (meta, info_bytes)
    }

    /// Reconstructs a `TorrentDb` from normalized `TorrentMeta` + optional raw `info_bytes`.
    pub fn from_meta_and_info(meta: TorrentMeta, info_bytes: Option<&[u8]>) -> Self {
        let mut db = Self {
            trackers: if meta.trackers.is_empty() {
                None
            } else {
                Some(meta.trackers)
            },
            info_hash: meta.info_hash,
            info_bytes: None,
            display_name: if !meta.display_name.is_empty() {
                meta.display_name
            } else {
                meta.name
            },
            chunk_size: None,
            storage: None,
            title: meta.title,
            category: meta.category,
            poster: meta.poster,
            data: meta.data,
            timestamp: meta.timestamp,
            size: meta.size,
            extra: BTreeMap::new(),
        };
        if let Some(bytes) = info_bytes {
            db.set_info_bytes(bytes);
        }
        db
    }
}

/// File descriptor entry matching Go `settings.File`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub id: i32,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub size: i64,
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_preserves_unknown_spec_fields() {
        let raw = br#"{
            "Trackers": [["http://tracker.example/announce"]],
            "InfoHash": "b78ce278fc8f1b7e57d95b09f0a9629fdf8a6af8",
            "InfoBytes": "AQID",
            "DisplayName": "Test",
            "ChunkSize": 1048576,
            "Storage": null,
            "Webseeds": ["http://seed.example/file"],
            "title": "Black Hawk Down",
            "category": "movie",
            "poster": "http://img.example/p.jpg",
            "data": "{\"TorrServer\":{\"Files\":[]}}",
            "timestamp": 1700000000,
            "size": 123456789
        }"#;
        let t = TorrentDb::from_json_bytes(raw, None).unwrap();
        assert_eq!(t.info_hash, "b78ce278fc8f1b7e57d95b09f0a9629fdf8a6af8");
        assert_eq!(t.decode_info_bytes().as_deref(), Some(&[1, 2, 3][..]));
        assert_eq!(t.title, "Black Hawk Down");
        assert!(t.extra.contains_key("Webseeds"));

        let out = t.to_json_bytes().unwrap();
        let t2 = TorrentDb::from_json_bytes(&out, None).unwrap();
        assert_eq!(t, t2);
    }

    #[test]
    fn extract_info_summary_computes_name_and_sorted_file_stats_even_with_lampa_data() {
        // Multi-file bencoded info dict with out-of-order episodes ("Ep10.mkv", "Ep2.mkv", "Ep1.mkv")
        let mut info = Vec::new();
        info.extend_from_slice(b"d5:filesl");
        for (name, len) in [("Ep10.mkv", 1000u64), ("Ep2.mkv", 2000), ("Ep1.mkv", 3000)] {
            info.extend_from_slice(
                format!("d6:lengthi{len}e4:pathl{}:{name}ee", name.len()).as_bytes(),
            );
        }
        info.extend_from_slice(b"e4:name4:Show12:piece lengthi16384e6:pieces20:01234567890123456789e");

        let mut legacy = TorrentDb {
            info_hash: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
            title: "Show".into(),
            data: r#"{"lampa":true,"movie":{"id":42,"title":"Show"}}"#.into(),
            ..Default::default()
        };
        legacy.set_info_bytes(&info);

        let (meta, decoded) = legacy.into_meta_and_info();
        assert_eq!(meta.info_hash, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert_eq!(meta.name, "Show");
        assert_eq!(meta.size, 6000);
        assert_eq!(decoded.as_deref(), Some(info.as_slice()));
        assert_eq!(meta.file_stats.len(), 3);
        assert_eq!(meta.file_stats[0], FileStatEntry { id: 1, path: "Show/Ep1.mkv".into(), length: 3000 });
        assert_eq!(meta.file_stats[1], FileStatEntry { id: 2, path: "Show/Ep2.mkv".into(), length: 2000 });
        assert_eq!(meta.file_stats[2], FileStatEntry { id: 3, path: "Show/Ep10.mkv".into(), length: 1000 });
        assert!(meta.data.contains("\"lampa\":true"));
    }

    #[test]
    fn compare_strings_handles_cyrillic_and_numbers() {
        assert_eq!(compare_strings("Серия 2.mkv", "Серия 10.mkv"), Ordering::Less);
        assert_eq!(compare_strings("А", "Б"), Ordering::Less);
    }
}
