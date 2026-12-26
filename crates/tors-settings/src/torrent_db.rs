//! Saved torrent metadata matching Go `settings.TorrentDB` and `anacrolix/torrent.TorrentSpec`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Saved torrent entry stored in the `Torrents` bucket keyed by 40-char lowercase hex infohash.
///
/// Preserves all unknown Go `TorrentSpec` JSON keys via `extra` so round-tripping an imported
/// Go `config.db` is lossless.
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

    /// Any additional Go `TorrentSpec` fields preserved verbatim on round-trip.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

impl TorrentDb {
    /// Parses a `TorrentDb` entry from JSON bytes. If `InfoHash` is empty in JSON,
    /// fills it from `fallback_hash`.
    pub fn from_json_bytes(buf: &[u8], fallback_hash: Option<&str>) -> Result<Self, serde_json::Error> {
        let mut t: TorrentDb = serde_json::from_slice(buf)?;
        if t.info_hash.is_empty() && let Some(h) = fallback_hash {
            t.info_hash = h.to_lowercase();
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
        self.info_hash.to_lowercase()
    }

    /// Serializes to compact JSON matching Go `json.Marshal(db)`.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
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
}
