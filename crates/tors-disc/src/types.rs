use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::error::DiscError;

/// Bumped whenever the serialized `DiscPlan` layout or semantics change so stale
/// entries in `DiscCache` are automatically ignored.
pub const CURRENT_SCHEMA_VERSION: u32 = 2;

/// Non-colliding virtual file ID ranges (supports up to 100 discs per torrent).
pub const ID_BASE_BDMV: i32 = 10_000_000;
pub const ID_BASE_DVD: i32 = 20_000_000;
pub const ID_BASE_ISO: i32 = 30_000_000;
pub const ID_DISC_STRIDE: i32 = 100_000;

/// Identifies the detected optical disc structure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DiscKind {
    #[serde(rename = "bdmv")]
    Bdmv,
    #[serde(rename = "dvd")]
    Dvd,
    #[serde(rename = "bdmv_iso")]
    BdmvIso,
    #[serde(rename = "dvd_iso")]
    DvdIso,
}

/// Selects how a `VirtualEntry` is streamed to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StreamMode {
    /// 1:1 alias to a single physical torrent file.
    #[serde(rename = "direct")]
    Direct,
    /// 192B BDAV `.m2ts` clips -> 188B MPEG-TS with PCR/OPCR/PTS/DTS rebase & CC continuity.
    #[serde(rename = "ts_rebase")]
    TsRebase,
    /// Linear byte concatenation (DVD VOB or ISO-backed raw extents).
    #[serde(rename = "raw_concat")]
    RawConcat,
}

/// A contiguous byte range inside a single physical torrent file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteExtent {
    #[serde(rename = "f", alias = "file_path")]
    pub file_path: String,
    #[serde(rename = "o", alias = "offset")]
    pub offset: u64,
    #[serde(rename = "l", alias = "length")]
    pub length: u64,
}

/// One clip in a virtual timeline (MPLS PlayItem or DVD Cell/VOB slice).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClipSegment {
    #[serde(rename = "ext", alias = "extents")]
    pub extents: Vec<ByteExtent>,
    #[serde(rename = "sb", alias = "clip_start_byte")]
    pub clip_start_byte: u64,
    #[serde(rename = "bl", alias = "clip_byte_len")]
    pub clip_byte_len: u64,
    #[serde(
        rename = "in",
        alias = "in_time_45k",
        default,
        skip_serializing_if = "is_zero_u32"
    )]
    pub in_time_45k: u32,
    #[serde(
        rename = "out",
        alias = "out_time_45k",
        default,
        skip_serializing_if = "is_zero_u32"
    )]
    pub out_time_45k: u32,
    #[serde(
        rename = "cc",
        alias = "conn_condition",
        default,
        skip_serializing_if = "is_zero_u8"
    )]
    pub conn_condition: u8,
    #[serde(
        rename = "ts90",
        alias = "timeline_start_90k",
        default,
        skip_serializing_if = "is_zero_i64"
    )]
    pub timeline_start_90k: i64,
}

/// A single virtual playable file exposed in `file_stats`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VirtualEntry {
    pub id: i32,
    pub path: String,
    pub length: i64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub duration_ms: u64,
    #[serde(rename = "dur", alias = "duration_sec", default)]
    pub duration_sec: f64,
    pub mode: StreamMode,
    #[serde(rename = "src", alias = "source_ref", default)]
    pub source_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_hint: Option<String>,
    #[serde(
        rename = "sp",
        alias = "screen_pass",
        default,
        skip_serializing_if = "is_false"
    )]
    pub screen_pass: bool,
    #[serde(rename = "segs", alias = "segments")]
    pub segs: Vec<ClipSegment>,
}

/// Serializable disc resolution result cached in `DiscCache`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscPlan {
    #[serde(rename = "v", alias = "version")]
    pub version: u32,
    #[serde(rename = "hash", alias = "info_hash", default)]
    pub info_hash: String,
    pub kind: DiscKind,
    #[serde(
        rename = "sp",
        alias = "screen_pass",
        default,
        skip_serializing_if = "is_false"
    )]
    pub screen_pass: bool,
    #[serde(
        rename = "hp",
        alias = "hidden_prefixes",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub hidden_prefixes: Vec<String>,
    pub entries: Vec<VirtualEntry>,
    #[serde(
        rename = "hidden",
        alias = "raw_hidden_count",
        default,
        skip_serializing_if = "is_zero_usize"
    )]
    pub raw_hidden_count: usize,
}

impl DiscPlan {
    /// Looks up a virtual entry by its virtual file ID.
    pub fn find_entry(&self, id: i32) -> Option<&VirtualEntry> {
        self.entries.iter().find(|e| e.id == id)
    }

    /// Returns whether this cached plan matches `CURRENT_SCHEMA_VERSION` and has entries.
    pub fn is_valid(&self) -> bool {
        self.version == CURRENT_SCHEMA_VERSION && !self.entries.is_empty()
    }
}

/// Public file stat item matching TorrServer's `TorrentFileStat` contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStat {
    pub id: i32,
    pub path: String,
    pub length: i64,
}

/// Lightweight descriptor of a real torrent file used by pure helpers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawFile {
    #[serde(default)]
    pub id: i32,
    pub path: String,
    pub length: i64,
}

impl RawFile {
    pub fn new(path: impl Into<String>, length: i64) -> Self {
        Self {
            id: 0,
            path: path.into(),
            length,
        }
    }

    pub fn with_id(id: i32, path: impl Into<String>, length: i64) -> Self {
        Self {
            id,
            path: path.into(),
            length,
        }
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}
fn is_zero_u8(v: &u8) -> bool {
    *v == 0
}
fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}
fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}
fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}
fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

/// Converts backslashes to forward slashes and trims leading slashes.
pub fn normalize_path(p: &str) -> String {
    let replaced = p.replace('\\', "/");
    replaced.trim_start_matches('/').to_string()
}

/// Produces a compact human-readable duration label like `"2h 24m"` or `"45m"`.
pub fn format_duration(sec: f64) -> String {
    let clamped = if sec.is_finite() && sec > 0.0 {
        sec
    } else {
        0.0
    };
    let total_sec = (clamped + 0.5) as u64;
    let h = total_sec / 3600;
    let m = (total_sec % 3600) / 60;
    let s = total_sec % 60;
    if h > 0 {
        format!("{h}h {m:02}m")
    } else if m > 0 {
        format!("{m}m")
    } else {
        format!("{s}s")
    }
}

/// Reports whether `raw_path` matches any hidden prefix/file in `hidden_prefixes`
/// (case-insensitive normalized forward-slash matching).
pub fn is_hidden_path(raw_path: &str, hidden_prefixes: &[String]) -> bool {
    if hidden_prefixes.is_empty() {
        return false;
    }
    let norm = normalize_path(raw_path).to_lowercase();
    for hp in hidden_prefixes {
        let hp_norm = normalize_path(hp).to_lowercase();
        if hp_norm.is_empty() {
            continue;
        }
        if hp_norm.ends_with('/') {
            if norm.starts_with(&hp_norm) {
                return true;
            }
        } else if norm == hp_norm
            || (norm.len() > hp_norm.len()
                && norm.starts_with(&hp_norm)
                && norm.as_bytes()[hp_norm.len()] == b'/')
        {
            return true;
        }
    }
    false
}

/// Parses a leading ASCII unsigned integer prefix, matching Go `utils.NumberPrefix`.
fn number_prefix(bytes: &[u8]) -> Option<u128> {
    let mut end = 0usize;
    while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
    }
    if end == 0 {
        return None;
    }
    let s = std::str::from_utf8(&bytes[..end]).ok()?;
    s.parse::<u128>().ok()
}

/// Deterministic natural numeric string comparison matching TorrServer Go `utils.CompareStrings`.
///
/// Operates on raw UTF-8 byte prefixes safely (never slicing mid-codepoint) while
/// comparing embedded decimal integers numerically (e.g. `"Disc 2"` < `"Disc 10"`).
pub fn compare_strings(first: &str, second: &str) -> Ordering {
    if first == second {
        return Ordering::Equal;
    }
    let a = first.as_bytes();
    let b = second.as_bytes();
    let min_len = a.len().min(b.len());
    let mut prefix_len = 0usize;
    while prefix_len < min_len && a[prefix_len] == b[prefix_len] {
        prefix_len += 1;
    }
    // Back up to the first ASCII digit of a number that the common prefix ended inside
    // (e.g. "1" of "1" and "10", or "1" of "12" and "100").
    while prefix_len > 0 && a[prefix_len - 1].is_ascii_digit() {
        prefix_len -= 1;
    }
    let rem1 = &a[prefix_len..];
    let rem2 = &b[prefix_len..];

    match (number_prefix(rem1), number_prefix(rem2)) {
        (Some(n1), Some(n2)) => {
            if n1 == n2 {
                rem1.cmp(rem2)
            } else {
                n1.cmp(&n2)
            }
        }
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => rem1.cmp(rem2),
    }
}

/// Boolean helper mirroring Go `utils.CompareStrings(first, second) bool`.
pub fn compare_strings_lt(first: &str, second: &str) -> bool {
    compare_strings(first, second) == Ordering::Less
}

/// Builds the deterministic `file_stats` list for both `status()`/`status_wait()`
/// and M3U/DLNA handlers.
///
/// Raw files are sorted with `compare_strings` and assigned stable 1-based IDs
/// regardless of `show_raw` so hiding disc internals never shifts external file IDs.
pub fn build_file_stats(
    raw_files: &[RawFile],
    plan: Option<&DiscPlan>,
    show_raw: bool,
) -> Vec<FileStat> {
    let mut sorted: Vec<&RawFile> = raw_files.iter().collect();
    sorted.sort_by(|a, b| compare_strings(&a.path, &b.path));

    let active_plan = plan.filter(|p| !p.entries.is_empty());
    let Some(plan) = active_plan else {
        return sorted
            .into_iter()
            .enumerate()
            .map(|(i, f)| FileStat {
                id: (i + 1) as i32,
                path: f.path.clone(),
                length: f.length,
            })
            .collect();
    };

    let mut out = Vec::with_capacity(plan.entries.len() + sorted.len());
    for e in &plan.entries {
        out.push(FileStat {
            id: e.id,
            path: e.path.clone(),
            length: e.length,
        });
    }
    for (i, f) in sorted.into_iter().enumerate() {
        if !show_raw && is_hidden_path(&f.path, &plan.hidden_prefixes) {
            continue;
        }
        out.push(FileStat {
            id: (i + 1) as i32,
            path: f.path.clone(),
            length: f.length,
        });
    }
    out
}

/// Resolves the target file ID from an HTTP query `index` parameter and the current
/// `file_stats` list.
///
/// Replaces the legacy `len(tor.Files()) == 1 -> index = 1` trap:
/// - Explicit non-empty `index_str` is always respected (including virtual IDs `>= 10_000_000`).
/// - Empty `index_str` selects `file_stats[0].id` when `file_stats.len() == 1`
///   (works for single-file `.iso` torrents whose virtual ID is `30_000_xxx`!).
pub fn resolve_file_index(file_stats: &[FileStat], index_str: &str) -> Result<i32, DiscError> {
    let trimmed = index_str.trim();
    if !trimmed.is_empty() {
        let parsed = trimmed
            .parse::<i32>()
            .map_err(|_| DiscError::InvalidIndex(format!("invalid index {trimmed:?}")))?;
        if parsed <= 0 {
            return Err(DiscError::InvalidIndex(format!(
                "index must be positive, got {parsed}"
            )));
        }
        return Ok(parsed);
    }

    if file_stats.len() == 1 {
        return Ok(file_stats[0].id);
    }

    Err(DiscError::InvalidIndex(format!(
        "missing index parameter for torrent with {} files",
        file_stats.len()
    )))
}
