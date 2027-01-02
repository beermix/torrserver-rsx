//! InfoHash, TorrentSpec, TorrentMetaInfo, magnet / HTTP `.torrent` / file / `torrs://` parser.

use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use librqbit_buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use librqbit_core::torrent_metainfo::{TorrentMetaV1, TorrentMetaV1Info};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha1::{Digest, Sha1};
use url::Url;

use crate::torrshash::{self, TorrsHash};
use crate::utils::compare_strings;

/// 20-byte BitTorrent v1 InfoHash.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct InfoHash(pub [u8; 20]);

impl InfoHash {
    pub const fn new(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn to_id20(&self) -> Id20 {
        Id20::new(self.0)
    }

    pub fn from_id20(id: Id20) -> Self {
        Self(id.0)
    }

    /// Parses either a 40-char hex info hash or a 32-char RFC 4648 base32 info hash.
    /// Matches Go `apihelper.go::hashFromHex`.
    pub fn from_hex_or_base32(input: &str) -> Option<Self> {
        let s = input.trim();
        if s.len() == 40 {
            let mut out = [0u8; 20];
            if hex::decode_to_slice(s, &mut out).is_ok() {
                return Some(Self(out));
            }
            return None;
        }
        if s.len() == 32 {
            return decode_base32_20(s).map(Self);
        }
        None
    }

    /// Computes SHA-1 infohash of raw bencoded `info` dictionary bytes.
    pub fn from_info_bytes(info_bytes: &[u8]) -> Self {
        let digest = Sha1::digest(info_bytes);
        let mut out = [0u8; 20];
        out.copy_from_slice(&digest);
        Self(out)
    }
}

/// Decodes a 32-character RFC 4648 Base32 string (strict uppercase, matching Go `base32.StdEncoding`) into 20 bytes.
fn decode_base32_20(s: &str) -> Option<[u8; 20]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 20];
    let mut bit_buf: u64 = 0;
    let mut bits: u32 = 0;
    let mut out_idx = 0usize;

    for b in s.bytes() {
        let val: u64 = match b {
            b'A'..=b'Z' => (b - b'A') as u64,
            b'2'..=b'7' => (b - b'2' + 26) as u64,
            _ => return None,
        };
        bit_buf = (bit_buf << 5) | val;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            if out_idx >= 20 {
                return None;
            }
            out[out_idx] = ((bit_buf >> bits) & 0xff) as u8;
            out_idx += 1;
        }
    }
    if out_idx == 20 && bits == 0 {
        Some(out)
    } else {
        None
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InfoHash({})", self.to_hex())
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl FromStr for InfoHash {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::from_hex_or_base32(s)
            .ok_or_else(|| anyhow::anyhow!("invalid info hash (expected 40 hex or 32 base32): {s:?}"))
    }
}

impl Serialize for InfoHash {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for InfoHash {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Self::from_hex_or_base32(&s)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid info hash: {s:?}")))
    }
}

/// Parsed torrent specification (equivalent to `anacrolix/torrent.TorrentSpec`).
#[derive(Debug, Clone, Default)]
pub struct TorrentSpec {
    pub info_hash: InfoHash,
    pub info_bytes: Option<Arc<[u8]>>,
    pub trackers: Vec<Vec<String>>,
    pub display_name: String,
    pub web_seeds: Vec<String>,
    pub peer_addrs: Vec<SocketAddr>,
}

/// File entry inside a resolved torrent metainfo.
#[derive(Debug, Clone)]
pub struct TorrentFileInfo {
    /// 0-based index in the torrent's flat byte layout.
    pub raw_index: usize,
    /// 1-based TorrServer API file ID (assigned after `compare_strings` sorting).
    pub api_id: i32,
    /// Forward-slash normalized display path (matching Go `file.Path()`).
    pub path: String,
    /// Byte offset inside the torrent's flat piece space.
    pub offset: u64,
    /// Byte length of this file.
    pub length: u64,
    pub padding: bool,
}

/// Parsed and validated torrent metadata (`info` dictionary).
#[derive(Debug, Clone)]
pub struct TorrentMetaInfo {
    pub info_hash: InfoHash,
    pub info_bytes: Arc<[u8]>,
    pub name: String,
    pub piece_length: u64,
    pub piece_hashes: Vec<[u8; 20]>,
    pub total_length: u64,
    pub private: bool,
    /// Files in flat byte-layout order.
    pub files: Vec<TorrentFileInfo>,
    /// Files sorted by `compare_strings(path)` with 1-based `api_id`.
    pub sorted_files: Vec<TorrentFileInfo>,
}

impl TorrentMetaInfo {
    /// Parse from raw bencoded `info` dictionary bytes and verify optional expected hash.
    pub fn from_info_bytes(
        info_bytes: impl Into<Arc<[u8]>>,
        expected_hash: Option<InfoHash>,
    ) -> Result<Self> {
        let info_bytes: Arc<[u8]> = info_bytes.into();
        let computed = InfoHash::from_info_bytes(&info_bytes);
        if let Some(exp) = expected_hash
            && exp != computed
        {
            bail!(
                "info hash mismatch: expected {}, computed {}",
                exp,
                computed
            );
        }

        let info: TorrentMetaV1Info<ByteBuf<'_>> = librqbit_bencode::from_bytes(&info_bytes)
            .map_err(|e| anyhow::anyhow!("failed to decode bencoded info dict: {e}"))?;

        let piece_length = info.piece_length as u64;
        if piece_length == 0 {
            bail!("torrent piece_length is 0");
        }

        let pieces_raw = info.pieces.0;
        if pieces_raw.len() % 20 != 0 || pieces_raw.is_empty() {
            bail!(
                "invalid pieces hash buffer length: {} bytes",
                pieces_raw.len()
            );
        }
        let mut piece_hashes = Vec::with_capacity(pieces_raw.len() / 20);
        for chunk in pieces_raw.chunks_exact(20) {
            let mut h = [0u8; 20];
            h.copy_from_slice(chunk);
            piece_hashes.push(h);
        }

        let encoding = info.detect_encoding();
        let name = info
            .name
            .as_ref()
            .map(|n| encoding.decode(n.0).0.into_owned())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| computed.to_hex());

        let mut files = Vec::new();
        let mut offset = 0u64;

        match (info.length, info.files.as_ref()) {
            (Some(len), None) => {
                let padding = info
                    .attr
                    .as_ref()
                    .map(|a| a.0.contains(&b'p'))
                    .unwrap_or(false);
                files.push(TorrentFileInfo {
                    raw_index: 0,
                    api_id: 1,
                    path: name.clone(),
                    offset: 0,
                    length: len,
                    padding,
                });
                offset = len;
            }
            (None, Some(multi)) => {
                if multi.is_empty() {
                    bail!("multi-file torrent has empty files list");
                }
                for (idx, f) in multi.iter().enumerate() {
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
                    let padding = f
                        .attr
                        .as_ref()
                        .map(|a| a.0.contains(&b'p'))
                        .unwrap_or(false);
                    files.push(TorrentFileInfo {
                        raw_index: idx,
                        api_id: 0,
                        path: full_path,
                        offset,
                        length: f.length,
                        padding,
                    });
                    offset = offset.saturating_add(f.length);
                }
            }
            _ => bail!("torrent info dict must have either length or files"),
        }

        let total_length = offset;
        let expected_pieces = if total_length == 0 {
            0
        } else {
            total_length.div_ceil(piece_length) as usize
        };
        if piece_hashes.len() != expected_pieces {
            bail!(
                "piece count mismatch: info has {} hashes, total_length {} / piece_length {} expects {}",
                piece_hashes.len(),
                total_length,
                piece_length,
                expected_pieces
            );
        }

        // Build sorted_files matching Go TorrServer `Torrent.Status()`
        let mut sorted_files: Vec<TorrentFileInfo> =
            files.iter().filter(|f| !f.padding).cloned().collect();
        sorted_files.sort_by(|a, b| compare_strings(&a.path, &b.path));
        for (i, f) in sorted_files.iter_mut().enumerate() {
            f.api_id = (i + 1) as i32;
        }
        // Sync api_id back onto `files`
        for sf in &sorted_files {
            if let Some(rf) = files.get_mut(sf.raw_index) {
                rf.api_id = sf.api_id;
            }
        }

        let private = info.private;
        Ok(Self {
            info_hash: computed,
            info_bytes,
            name,
            piece_length,
            piece_hashes,
            total_length,
            private,
            files,
            sorted_files,
        })
    }

    pub fn piece_count(&self) -> usize {
        self.piece_hashes.len()
    }

    pub fn piece_len(&self, piece_id: usize) -> usize {
        if piece_id >= self.piece_hashes.len() {
            return 0;
        }
        if piece_id + 1 == self.piece_hashes.len() {
            let rem = self.total_length % self.piece_length;
            if rem == 0 {
                self.piece_length as usize
            } else {
                rem as usize
            }
        } else {
            self.piece_length as usize
        }
    }

    pub fn verify_piece(&self, piece_id: usize, data: &[u8]) -> bool {
        let Some(expected) = self.piece_hashes.get(piece_id) else {
            return false;
        };
        if data.len() != self.piece_len(piece_id) {
            return false;
        }
        let digest = Sha1::digest(data);
        digest.as_slice() == expected.as_slice()
    }

    pub fn find_file_by_id(&self, api_id: i32) -> Option<&TorrentFileInfo> {
        self.sorted_files.iter().find(|f| f.api_id == api_id)
    }

    pub fn find_file_by_path(&self, path: &str) -> Option<&TorrentFileInfo> {
        let norm = path.replace('\\', "/");
        self.sorted_files
            .iter()
            .find(|f| f.path == norm)
            .or_else(|| {
                let prefix = format!("{}/", self.name);
                self.sorted_files.iter().find(|f| {
                    f.path
                        .strip_prefix(&prefix)
                        .is_some_and(|stripped| stripped == norm)
                })
            })
    }

    /// Finds the next playable media file of the same category (video or audio)
    /// after `current_file_id` in sorted playlist order, skipping subtitles/extras/samples.
    pub fn find_next_playlist_file(&self, current_file_id: i32) -> Option<&TorrentFileInfo> {
        find_next_playlist_file(&self.sorted_files, current_file_id)
    }
}

/// Returns true if `path` has a playable video or audio extension.
pub fn is_playable_media_path(path: &str) -> bool {
    media_category(path).is_some()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MediaCategory {
    Video,
    Audio,
}

fn media_category(path: &str) -> Option<MediaCategory> {
    let ext = path
        .rsplit('.')
        .next()
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "mkv" | "mp4" | "m4v" | "avi" | "ts" | "m2ts" | "mts" | "mov" | "webm" | "vob" | "mpg"
        | "mpeg" | "wmv" | "flv" | "asf" | "ogv" | "3gp" | "divx" => Some(MediaCategory::Video),
        "mp3" | "flac" | "aac" | "m4a" | "mka" | "ogg" | "oga" | "opus" | "wav" | "ac3"
        | "eac3" | "dts" | "wma" => Some(MediaCategory::Audio),
        _ => None,
    }
}

fn is_sample_like(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.split(['/', '\\']).any(|seg| {
        if seg == "sample" || seg == "samples" {
            return true;
        }
        let stem = seg.rsplit_once('.').map(|(s, _)| s).unwrap_or(seg);
        stem == "sample"
            || stem.starts_with("sample-")
            || stem.starts_with("sample_")
            || stem.starts_with("sample.")
            || stem.ends_with("-sample")
            || stem.ends_with("_sample")
            || stem.ends_with(".sample")
    })
}

/// Finds the next playable media file of the same category (video or audio)
/// after `current_file_id` in sorted playlist order, skipping non-media files and samples.
pub fn find_next_playlist_file(
    files: &[TorrentFileInfo],
    current_file_id: i32,
) -> Option<&TorrentFileInfo> {
    let pos = files.iter().position(|f| f.api_id == current_file_id)?;
    let current = &files[pos];
    let cat = media_category(&current.path)?;

    for candidate in &files[pos + 1..] {
        if media_category(&candidate.path) != Some(cat) {
            continue;
        }
        if current.length >= (10 << 20)
            && is_sample_like(&candidate.path)
            && candidate.length.saturating_mul(10) < current.length
        {
            continue;
        }
        return Some(candidate);
    }
    None
}

/// Parses a full `.torrent` file from bytes into a `TorrentSpec`.
pub fn parse_from_bytes(data: &[u8]) -> Result<TorrentSpec> {
    let meta: TorrentMetaV1<ByteBuf<'_>> = librqbit_bencode::from_bytes(data)
        .map_err(|e| anyhow::anyhow!("failed to parse .torrent bencode: {e}"))?;

    let info_bytes: Arc<[u8]> = Arc::from(meta.info.raw_bytes.0);
    let parsed_info = TorrentMetaInfo::from_info_bytes(Arc::clone(&info_bytes), None)?;

    let mut trackers: Vec<Vec<String>> = Vec::new();
    if !meta.announce_list.is_empty() {
        for tier in &meta.announce_list {
            let urls: Vec<String> = tier
                .iter()
                .filter_map(|u| std::str::from_utf8(u.0).ok().map(|s| s.trim().to_string()))
                .filter(|s| !s.is_empty())
                .collect();
            if !urls.is_empty() {
                trackers.push(urls);
            }
        }
    } else if let Some(ann) = &meta.announce
        && let Ok(s) = std::str::from_utf8(ann.0)
    {
        let s = s.trim();
        if !s.is_empty() {
            trackers.push(vec![s.to_string()]);
        }
    }

    Ok(TorrentSpec {
        info_hash: parsed_info.info_hash,
        info_bytes: Some(info_bytes),
        trackers,
        display_name: parsed_info.name,
        web_seeds: Vec::new(),
        peer_addrs: Vec::new(),
    })
}

/// Opens and parses a local `.torrent` file.
pub fn open_torrent_file(path: &Path) -> Result<TorrentSpec> {
    let data = std::fs::read(path)
        .with_context(|| format!("failed to read torrent file {}", path.display()))?;
    parse_from_bytes(&data)
}

/// Parses a `magnet:` URI (supports 40-hex & 32-base32 `xt=urn:btih:...`, `tr`, `dn`, `ws`, `x.pe`).
pub fn parse_magnet(link: &str) -> Result<TorrentSpec> {
    let trimmed = link.trim();
    let url = Url::parse(trimmed).context("invalid magnet URI")?;
    if !url.scheme().eq_ignore_ascii_case("magnet") {
        bail!("expected magnet scheme, got {:?}", url.scheme());
    }

    let mut info_hash: Option<InfoHash> = None;
    let mut trackers = Vec::new();
    let mut display_name = String::new();
    let mut web_seeds = Vec::new();
    let mut peer_addrs = Vec::new();

    for (key, value) in url.query_pairs() {
        match key.as_ref() {
            "xt" => {
                let v = value.as_ref();
                if let Some(ih_str) = v
                    .strip_prefix("urn:btih:")
                    .or_else(|| v.strip_prefix("URN:BTIH:"))
                {
                    let ih = InfoHash::from_hex_or_base32(ih_str)
                        .or_else(|| (ih_str.len() == 32).then(|| InfoHash::from_hex_or_base32(&ih_str.to_ascii_uppercase())).flatten())
                        .ok_or_else(|| anyhow::anyhow!("invalid btih info hash: {ih_str:?}"))?;
                    info_hash = Some(ih);
                }
            }
            "tr" => {
                let tr = value.trim();
                if !tr.is_empty() && !trackers.iter().any(|existing| existing == tr) {
                    trackers.push(tr.to_string());
                }
            }
            "dn" => {
                if !value.is_empty() {
                    display_name = value.into_owned();
                }
            }
            "ws" => {
                let ws = value.trim();
                if !ws.is_empty() {
                    web_seeds.push(ws.to_string());
                }
            }
            "x.pe" => {
                if let Ok(addr) = value.trim().parse::<SocketAddr>() {
                    peer_addrs.push(addr);
                }
            }
            _ => {}
        }
    }

    let info_hash =
        info_hash.ok_or_else(|| anyhow::anyhow!("magnet link missing xt=urn:btih info hash"))?;

    let tracker_tiers = if trackers.is_empty() {
        Vec::new()
    } else {
        vec![trackers]
    };

    Ok(TorrentSpec {
        info_hash,
        info_bytes: None,
        trackers: tracker_tiers,
        display_name,
        web_seeds,
        peer_addrs,
    })
}

/// Parses a `torrs://` or raw Base62 compact token into `(TorrentSpec, TorrsHash)`.
pub fn parse_torrs_hash(token: &str) -> Result<(TorrentSpec, TorrsHash)> {
    let th = torrshash::unpack(token)?;
    let info_hash = InfoHash::from_hex_or_base32(&th.hash)
        .ok_or_else(|| anyhow::anyhow!("invalid hash inside torrshash: {:?}", th.hash))?;
    let trs = th.trackers();
    let trackers = if trs.is_empty() {
        Vec::new()
    } else {
        vec![trs]
    };
    let spec = TorrentSpec {
        info_hash,
        info_bytes: None,
        trackers,
        display_name: th.title().to_string(),
        web_seeds: Vec::new(),
        peer_addrs: Vec::new(),
    };
    Ok((spec, th))
}

/// Parses any torrent link: `magnet:`, `http://`, `https://` (following redirects including
/// redirect to `magnet:`), `torrs://`, `file://`, local `.torrent` path, raw 40-hex or 32-base32 hash.
pub async fn parse_link(link: &str, client: Option<&reqwest::Client>) -> Result<TorrentSpec> {
    let trimmed = link.trim();
    if trimmed.is_empty() {
        bail!("empty torrent link");
    }

    // Raw 40-char hex or 32-char base32 hash
    if let Some(ih) = InfoHash::from_hex_or_base32(trimmed) {
        return Ok(TorrentSpec {
            info_hash: ih,
            ..Default::default()
        });
    }

    // torrs:// compact hash
    if trimmed.starts_with("torrs://") || trimmed.starts_with("TORRS://") {
        let (spec, _) = parse_torrs_hash(trimmed)?;
        return Ok(spec);
    }

    // magnet: URI
    if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("magnet:") {
        return parse_magnet(trimmed);
    }

    // http:// or https:// .torrent URL
    if (trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("http://"))
        || (trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("https://"))
    {
        return fetch_torrent_from_http(trimmed, client).await;
    }

    // file:// URI
    if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("file://") {
        let url = Url::parse(trimmed).context("invalid file:// URI")?;
        let path = url
            .to_file_path()
            .map_err(|_| anyhow::anyhow!("cannot convert file URI to path: {trimmed:?}"))?;
        return open_torrent_file(&path);
    }

    // Local file path if it exists on disk
    let local_path = Path::new(trimmed);
    if local_path.is_file() {
        return open_torrent_file(local_path);
    }

    // Try Base62 torrs hash fallback if purely alphanumeric
    if torrshash::is_base62(trimmed)
        && let Ok((spec, _)) = parse_torrs_hash(trimmed)
    {
        return Ok(spec);
    }

    bail!("unsupported torrent link format: {trimmed:?}")
}

async fn fetch_torrent_from_http(
    url_str: &str,
    provided_client: Option<&reqwest::Client>,
) -> Result<TorrentSpec> {
    let owned_client;
    let client = match provided_client {
        Some(c) => c,
        None => {
            owned_client = crate::utils::build_http_client(
                std::time::Duration::from_secs(60),
                None,
                "DWL/1.1.1 (Torrent)",
            )?;
            &owned_client
        }
    };

    // Follow redirects manually up to 10 hops so a redirect to `magnet:` is handled cleanly.
    let mut current = url_str.to_string();
    for _ in 0..10 {
        let resp = client
            .get(&current)
            .header(reqwest::header::USER_AGENT, "DWL/1.1.1 (Torrent)")
            .send()
            .await;

        let resp = match resp {
            Ok(r) => r,
            Err(e) => {
                if let Some(u) = e.url()
                    && u.scheme().eq_ignore_ascii_case("magnet")
                {
                    return parse_magnet(u.as_str());
                }
                return Err(anyhow::anyhow!("HTTP torrent fetch error: {e}"));
            }
        };

        if resp.status().is_redirection()
            && let Some(loc) = resp
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
        {
            if loc.len() >= 7 && loc[..7].eq_ignore_ascii_case("magnet:") {
                return parse_magnet(loc);
            }
            let base = Url::parse(&current)?;
            current = base.join(loc)?.to_string();
            continue;
        }

        if !resp.status().is_success() {
            bail!("HTTP status {}", resp.status());
        }
        let body = resp.bytes().await?;
        return parse_from_bytes(&body);
    }
    bail!("too many redirects fetching {url_str}")
}

/// Convenience helper for building a single-file `.torrent` metainfo in tests.
pub fn build_single_file_torrent_bytes(
    name: &str,
    data: &[u8],
    piece_length: u32,
    announce: Option<&str>,
) -> Vec<u8> {
    let mut pieces = Vec::new();
    for chunk in data.chunks(piece_length as usize) {
        let digest = Sha1::digest(chunk);
        pieces.extend_from_slice(&digest);
    }

    let mut info_dict = Vec::new();
    info_dict.push(b'd');
    // keys in lexicographical order: length, name, piece length, pieces
    info_dict.extend_from_slice(format!("6:lengthi{}e", data.len()).as_bytes());
    info_dict.extend_from_slice(format!("4:name{}:", name.len()).as_bytes());
    info_dict.extend_from_slice(name.as_bytes());
    info_dict.extend_from_slice(format!("12:piece lengthi{}e", piece_length).as_bytes());
    info_dict.extend_from_slice(format!("6:pieces{}:", pieces.len()).as_bytes());
    info_dict.extend_from_slice(&pieces);
    info_dict.push(b'e');

    let mut root = Vec::new();
    root.push(b'd');
    if let Some(ann) = announce {
        root.extend_from_slice(format!("8:announce{}:", ann.len()).as_bytes());
        root.extend_from_slice(ann.as_bytes());
    }
    root.extend_from_slice(b"4:info");
    root.extend_from_slice(&info_dict);
    root.push(b'e');
    root
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Port of Go `server/torr/apihelper_hash_test.go::TestHashFromHexAcceptsBase32`.
    #[test]
    fn hash_from_hex_accepts_base32() {
        let raw: [u8; 20] = [
            0xde, 0xad, 0xbe, 0xef, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99,
            0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        ];
        let hex_form = hex::encode(raw);
        // RFC 4648 base32 for `raw`
        let b32_form = "32W353YACERDGRCVMZ3YRGNKXPGN33X7";

        let h_hex = InfoHash::from_hex_or_base32(&hex_form).expect("40-char hex rejected");
        assert_eq!(h_hex.to_hex(), hex_form);

        let h_b32 = InfoHash::from_hex_or_base32(b32_form).expect("32-char base32 rejected");
        assert_eq!(h_b32.to_hex(), hex_form);
    }

    /// Port of Go `server/torr/apihelper_hash_test.go::TestHashFromHexRejectsGarbage`.
    #[test]
    fn hash_from_hex_rejects_garbage() {
        for s in [
            "",
            "abc",
            &"z".repeat(32),
            &"!".repeat(40),
            &"g".repeat(40),
            &"0".repeat(39),
            &"0".repeat(41),
        ] {
            assert!(
                InfoHash::from_hex_or_base32(s).is_none(),
                "accepted invalid info hash {s:?}"
            );
        }
    }

    #[test]
    fn parse_magnet_hex_and_base32() {
        let m = parse_magnet(
            "magnet:?xt=urn:btih:a621779b5e3d486e127c3efbca9b6f8d135f52e5&dn=My+Movie&tr=http%3A%2F%2Ftracker.example%2Fann&ws=https%3A%2F%2Fcdn.example%2Ffile",
        )
        .unwrap();
        assert_eq!(
            m.info_hash.to_hex(),
            "a621779b5e3d486e127c3efbca9b6f8d135f52e5"
        );
        assert_eq!(m.display_name, "My Movie");
        assert_eq!(m.trackers, vec![vec!["http://tracker.example/ann".to_string()]]);
        assert_eq!(m.web_seeds, vec!["https://cdn.example/file".to_string()]);

        let m2 = parse_magnet("magnet:?xt=urn:btih:Z7QRDHYSJCA4U4HXGBXTFYUSDFGIRQMV").unwrap();
        assert_eq!(
            m2.info_hash.to_hex(),
            "cfe1119f124881ca70f7306f32e292194c88c195"
        );
    }

    #[test]
    fn parse_single_file_torrent_roundtrip() {
        let payload = vec![0xABu8; 40_000];
        let torrent = build_single_file_torrent_bytes(
            "sample.bin",
            &payload,
            16_384,
            Some("http://127.0.0.1:6969/announce"),
        );
        let spec = parse_from_bytes(&torrent).unwrap();
        assert_eq!(spec.display_name, "sample.bin");
        assert_eq!(
            spec.trackers,
            vec![vec!["http://127.0.0.1:6969/announce".to_string()]]
        );
        let meta =
            TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
                .unwrap();
        assert_eq!(meta.piece_count(), 3);
        assert_eq!(meta.piece_len(0), 16_384);
        assert_eq!(meta.piece_len(1), 16_384);
        assert_eq!(meta.piece_len(2), 40_000 - 32_768);
        assert!(meta.verify_piece(0, &payload[..16_384]));
        assert!(meta.verify_piece(2, &payload[32_768..]));
        assert!(!meta.verify_piece(0, &vec![0u8; 16_384]));
    }
}
