//! Exact Go TorrServer `MatriX.153` wire types (`server/torr/state/state.go` and
//! `server/torr/storage/state/state.go`).

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Torrent lifecycle status matching Go `state.TorrentStat` (`0..=5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(i32)]
pub enum TorrentStat {
    #[default]
    TorrentAdded = 0,
    TorrentGettingInfo = 1,
    TorrentPreload = 2,
    TorrentWorking = 3,
    TorrentClosed = 4,
    TorrentInDb = 5,
}

impl TorrentStat {
    pub fn as_i32(self) -> i32 {
        self as i32
    }

    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            0 => Some(Self::TorrentAdded),
            1 => Some(Self::TorrentGettingInfo),
            2 => Some(Self::TorrentPreload),
            3 => Some(Self::TorrentWorking),
            4 => Some(Self::TorrentClosed),
            5 => Some(Self::TorrentInDb),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::TorrentAdded => "Torrent added",
            Self::TorrentGettingInfo => "Torrent getting info",
            Self::TorrentPreload => "Torrent preload",
            Self::TorrentWorking => "Torrent working",
            Self::TorrentClosed => "Torrent closed",
            Self::TorrentInDb => "Torrent in db",
        }
    }
}

impl fmt::Display for TorrentStat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for TorrentStat {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_i32(self.as_i32())
    }
}

impl<'de> Deserialize<'de> for TorrentStat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let v = i32::deserialize(deserializer)?;
        Self::from_i32(v)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown TorrentStat value: {v}")))
    }
}

/// Piece download priority matching anacrolix/torrent `PiecePriority`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(i32)]
pub enum PiecePriority {
    #[default]
    None = 0,
    Normal = 1,
    High = 2,
    Readahead = 3,
    Next = 4,
    Now = 5,
}

impl PiecePriority {
    pub fn as_i32(self) -> i32 {
        self as i32
    }
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_zero_f64(v: &f64) -> bool {
    *v == 0.0
}

/// Exact JSON wire format matching Go `server/torr/state/state.go::TorrentStatus`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TorrentStatus {
    pub title: String,
    pub category: String,
    pub poster: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data: String,
    pub timestamp: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub torrs_hash: String,
    pub stat: TorrentStat,
    pub stat_string: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub loaded_size: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub torrent_size: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub preloaded_bytes: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub preload_size: i64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub download_speed: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub upload_speed: f64,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub total_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub pending_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub active_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub connected_seeders: i32,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub half_open_peers: i32,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_written: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_written_data: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_read: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_read_data: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub bytes_read_useful_data: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_written: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_read: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_read_useful: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub chunks_read_wasted: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub pieces_dirtied_good: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub pieces_dirtied_bad: i64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub duration_seconds: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bit_rate: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_stats: Vec<TorrentFileStat>,
}

/// File entry in `TorrentStatus::file_stats` (1-based `id`, matching Go).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TorrentFileStat {
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub id: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub length: i64,
}

/// Exact PascalCase wire format matching Go `server/torr/storage/state/state.go::CacheState`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct CacheState {
    pub hash: String,
    pub capacity: i64,
    pub filled: i64,
    pub pieces_length: i64,
    pub pieces_count: i32,
    pub torrent: Option<Box<TorrentStatus>>,
    pub pieces: HashMap<i32, ItemState>,
    pub readers: Vec<ReaderState>,
}

/// Exact PascalCase wire format matching Go `server/torr/storage/state/state.go::ItemState`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct ItemState {
    pub id: i32,
    pub length: i64,
    pub size: i64,
    pub completed: bool,
    pub priority: i32,
}

/// Exact PascalCase wire format matching Go `server/torr/storage/state/state.go::ReaderState`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct ReaderState {
    pub start: i32,
    pub end: i32,
    pub reader: i32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn torrent_stat_strings_and_serde() {
        let cases = [
            (TorrentStat::TorrentAdded, 0, "Torrent added"),
            (TorrentStat::TorrentGettingInfo, 1, "Torrent getting info"),
            (TorrentStat::TorrentPreload, 2, "Torrent preload"),
            (TorrentStat::TorrentWorking, 3, "Torrent working"),
            (TorrentStat::TorrentClosed, 4, "Torrent closed"),
            (TorrentStat::TorrentInDb, 5, "Torrent in db"),
        ];
        for (stat, num, text) in cases {
            assert_eq!(stat.to_string(), text);
            let json = serde_json::to_string(&stat).unwrap();
            assert_eq!(json, num.to_string());
            let back: TorrentStat = serde_json::from_str(&json).unwrap();
            assert_eq!(back, stat);
        }
    }

    #[test]
    fn torrent_status_omitempty_and_cache_state_pascal_case() {
        let st = TorrentStatus {
            title: "Test".into(),
            stat: TorrentStat::TorrentWorking,
            stat_string: TorrentStat::TorrentWorking.to_string(),
            hash: "0123456789abcdef0123456789abcdef01234567".into(),
            ..Default::default()
        };
        let v: serde_json::Value = serde_json::to_value(&st).unwrap();
        assert_eq!(v["title"], "Test");
        assert_eq!(v["category"], "");
        assert_eq!(v["poster"], "");
        assert_eq!(v["timestamp"], 0);
        assert_eq!(v["stat"], 3);
        assert_eq!(v["stat_string"], "Torrent working");
        // omitempty fields are omitted when empty/zero
        assert!(v.get("data").is_none());
        assert!(v.get("loaded_size").is_none());
        assert!(v.get("file_stats").is_none());

        let mut pieces = HashMap::new();
        pieces.insert(
            0,
            ItemState {
                id: 0,
                length: 1024,
                size: 512,
                completed: false,
                priority: 5,
            },
        );
        let cs = CacheState {
            hash: st.hash.clone(),
            capacity: 64 << 20,
            filled: 512,
            pieces_length: 1024,
            pieces_count: 10,
            torrent: Some(Box::new(st)),
            pieces,
            readers: vec![ReaderState {
                start: 0,
                end: 4,
                reader: 1,
            }],
        };
        let cv: serde_json::Value = serde_json::to_value(&cs).unwrap();
        assert_eq!(cv["Capacity"], 64 << 20);
        assert_eq!(cv["PiecesLength"], 1024);
        assert_eq!(cv["PiecesCount"], 10);
        assert_eq!(cv["Pieces"]["0"]["Completed"], false);
        assert_eq!(cv["Readers"][0]["Reader"], 1);
    }
}
