use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;

use crate::error::DiscError;
use crate::fs::DiscFs;
use crate::types::{compare_strings, normalize_path, ByteExtent, RawFile};

/// Minimal surface required from a BitTorrent torrent handle so `TorrentDirFS`,
/// `IsoFs`, and `resolve_torrent` work identically in production and unit tests.
#[async_trait]
pub trait TorrentFileSource: Send + Sync {
    /// Returns all raw files in the torrent.
    fn files(&self) -> Vec<RawFile>;

    /// Fast-path check reporting whether all torrent pieces covering
    /// `[offset, offset + len)` of `file_path` are already complete in cache.
    fn is_piece_complete(&self, file_path: &str, offset: u64, len: u64) -> bool;

    /// Fast-path read of `[offset, offset + len)` from already-complete pieces
    /// WITHOUT opening or closing a streaming reader (prevents reader storms when
    /// reading 174 `.mpls` files or ISO directory sectors).
    fn read_complete_range(
        &self,
        file_path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, DiscError>;

    /// Async fallback read of `[offset, offset + len)` from `file_path`, fetching
    /// any missing pieces from peers.
    async fn read_range(
        &self,
        file_path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, DiscError>;
}

/// Disc roots discovered purely from torrent file paths (zero network I/O).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscRoots {
    /// Root prefixes (e.g. `""`, `"Disc 1/"`) containing `BDMV/PLAYLIST/*.mpls`.
    pub bdmv_roots: Vec<String>,
    /// Root prefixes (e.g. `""`, `"Disc 1/"`) containing `VIDEO_TS/VTS_xx_...`.
    pub dvd_roots: Vec<String>,
    /// `.iso` files in the torrent, sorted deterministically by path.
    pub iso_files: Vec<RawFile>,
}

impl DiscRoots {
    pub fn is_empty(&self) -> bool {
        self.bdmv_roots.is_empty() && self.dvd_roots.is_empty() && self.iso_files.is_empty()
    }
}

/// Scans raw torrent file paths and returns deterministically sorted unique disc
/// roots for BDMV folders, DVD `VIDEO_TS` folders, and `.iso` images.
///
/// Performs zero network I/O.
pub fn find_disc_roots(files: &[RawFile]) -> DiscRoots {
    let mut bdmv_seen: HashSet<String> = HashSet::new();
    let mut dvd_seen: HashSet<String> = HashSet::new();
    let mut bdmv_roots: Vec<String> = Vec::new();
    let mut dvd_roots: Vec<String> = Vec::new();
    let mut iso_files: Vec<RawFile> = Vec::new();

    for f in files {
        let norm = normalize_path(&f.path);
        let lower = norm.to_lowercase();

        if lower.ends_with(".iso") && f.length >= 2048 * 17 {
            iso_files.push(f.clone());
            continue;
        }

        let parts: Vec<&str> = lower.split('/').collect();
        let raw_parts: Vec<&str> = norm.split('/').collect();

        for i in 0..parts.len().saturating_sub(1) {
            // BDMV/PLAYLIST/*.mpls
            if parts[i] == "bdmv"
                && i + 2 < parts.len()
                && parts[i + 1] == "playlist"
                && parts[parts.len() - 1].ends_with(".mpls")
            {
                let root = if i > 0 {
                    format!("{}/", raw_parts[..i].join("/"))
                } else {
                    String::new()
                };
                let key = root.to_lowercase();
                if bdmv_seen.insert(key) {
                    bdmv_roots.push(root);
                }
            }

            // VIDEO_TS/VTS_xx_0.IFO or VIDEO_TS/VTS_xx_[1-9].VOB
            if parts[i] == "video_ts" && i + 2 == parts.len() {
                let base = parts[i + 1];
                if base.starts_with("vts_")
                    && (base.ends_with("_0.ifo") || base.ends_with(".vob"))
                    && !base.ends_with("_0.vob")
                {
                    let root = if i > 0 {
                        format!("{}/", raw_parts[..i].join("/"))
                    } else {
                        String::new()
                    };
                    let key = root.to_lowercase();
                    if dvd_seen.insert(key) {
                        dvd_roots.push(root);
                    }
                }
            }
        }
    }

    bdmv_roots.sort_by(|a, b| compare_strings(a, b));
    dvd_roots.sort_by(|a, b| compare_strings(a, b));
    iso_files.sort_by(|a, b| compare_strings(&a.path, &b.path));

    DiscRoots {
        bdmv_roots,
        dvd_roots,
        iso_files,
    }
}

/// `DiscFs` implementation scoped to a single directory root prefix inside a torrent.
pub struct TorrentDirFs {
    src: Arc<dyn TorrentFileSource>,
    root_prefix: String,
    /// Lowercased relative path -> `RawFile`.
    lower_rel_to_file: HashMap<String, RawFile>,
    /// Original relative paths (sorted deterministically).
    all_rel_files: Vec<String>,
    /// Lowercased directory relative path (`""` for root) -> sorted child names.
    dir_children: HashMap<String, Vec<String>>,
}

impl TorrentDirFs {
    /// Constructs a `TorrentDirFs` scoped to `root_prefix` (`""` or `"Dir/"`).
    pub fn new(src: Arc<dyn TorrentFileSource>, root_prefix: &str) -> Self {
        let mut root = normalize_path(root_prefix);
        if !root.is_empty() && !root.ends_with('/') {
            root.push('/');
        }
        let lower_root = root.to_lowercase();

        let mut lower_rel_to_file = HashMap::new();
        let mut all_rel_files = Vec::new();
        let mut dir_children: HashMap<String, Vec<String>> = HashMap::new();
        let mut seen_dir_child: HashMap<String, HashSet<String>> = HashMap::new();

        for f in src.files() {
            let norm = normalize_path(&f.path);
            let rel = if lower_root.is_empty() {
                norm.as_str()
            } else {
                match strip_prefix_case_insensitive(&norm, &root) {
                    Some(rest) => rest,
                    None => continue,
                }
            };
            if rel.is_empty() {
                continue;
            }
            let lower_rel = rel.to_lowercase();
            lower_rel_to_file.insert(lower_rel, f);
            all_rel_files.push(rel.to_string());

            let parts: Vec<&str> = rel.split('/').collect();
            for depth in 0..parts.len() {
                let dir_key = if depth > 0 {
                    parts[..depth].join("/").to_lowercase()
                } else {
                    String::new()
                };
                let child_name = parts[depth];
                let child_key = child_name.to_lowercase();
                let seen = seen_dir_child.entry(dir_key.clone()).or_default();
                if seen.insert(child_key) {
                    dir_children
                        .entry(dir_key)
                        .or_default()
                        .push(child_name.to_string());
                }
            }
        }

        all_rel_files.sort_by(|a, b| compare_strings(a, b));
        for children in dir_children.values_mut() {
            children.sort_by(|a, b| compare_strings(a, b));
        }

        Self {
            src,
            root_prefix: root,
            lower_rel_to_file,
            all_rel_files,
            dir_children,
        }
    }
}

fn strip_prefix_case_insensitive<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let mut s_chars = s.char_indices();
    for p_ch in prefix.chars() {
        let (_, s_ch) = s_chars.next()?;
        if !s_ch.to_lowercase().eq(p_ch.to_lowercase()) {
            return None;
        }
    }
    match s_chars.next() {
        Some((idx, _)) => Some(&s[idx..]),
        None => Some(""),
    }
}

pub(crate) fn clean_rel_path(rel_path: &str) -> String {
    let norm = normalize_path(rel_path);
    let trimmed = norm.trim_matches('/');
    if trimmed.is_empty() || trimmed == "." {
        return String::new();
    }
    let mut stack: Vec<&str> = Vec::new();
    for seg in trimmed.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                stack.pop();
            }
            other => stack.push(other),
        }
    }
    stack.join("/").to_lowercase()
}

#[async_trait]
impl DiscFs for TorrentDirFs {
    fn root_prefix(&self) -> &str {
        &self.root_prefix
    }

    async fn list_dir(&self, rel_path: &str) -> Result<Vec<String>, DiscError> {
        let key = clean_rel_path(rel_path);
        self.dir_children
            .get(&key)
            .cloned()
            .ok_or_else(|| DiscError::NotFound(rel_path.to_string()))
    }

    async fn list_files(&self) -> Result<Vec<String>, DiscError> {
        Ok(self.all_rel_files.clone())
    }

    async fn file_size(&self, rel_path: &str) -> Result<u64, DiscError> {
        let key = clean_rel_path(rel_path);
        let rf = self
            .lower_rel_to_file
            .get(&key)
            .ok_or_else(|| DiscError::NotFound(rel_path.to_string()))?;
        Ok(rf.length.max(0) as u64)
    }

    async fn read_file(&self, rel_path: &str, max_size: u64) -> Result<Vec<u8>, DiscError> {
        let key = clean_rel_path(rel_path);
        let rf = self
            .lower_rel_to_file
            .get(&key)
            .ok_or_else(|| DiscError::NotFound(rel_path.to_string()))?;
        let file_len = rf.length.max(0) as u64;
        if max_size > 0 && file_len > max_size {
            return Err(DiscError::SizeLimitExceeded(format!(
                "file {rel_path} size {file_len} exceeds limit {max_size}"
            )));
        }
        if file_len == 0 {
            return Ok(Vec::new());
        }
        let len_usize = usize::try_from(file_len)
            .map_err(|_| DiscError::SizeLimitExceeded(format!("file {rel_path} too large")))?;

        // Fast-path: avoid opening/closing a streaming Reader when pieces are already complete.
        if self.src.is_piece_complete(&rf.path, 0, file_len) {
            if let Ok(data) = self.src.read_complete_range(&rf.path, 0, len_usize) {
                return Ok(data);
            }
        }
        self.src.read_range(&rf.path, 0, len_usize).await
    }

    async fn extents(&self, rel_path: &str) -> Result<Vec<ByteExtent>, DiscError> {
        let key = clean_rel_path(rel_path);
        let rf = self
            .lower_rel_to_file
            .get(&key)
            .ok_or_else(|| DiscError::NotFound(rel_path.to_string()))?;
        Ok(vec![ByteExtent {
            file_path: rf.path.clone(),
            offset: 0,
            length: rf.length.max(0) as u64,
        }])
    }
}
