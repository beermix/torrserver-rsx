use std::collections::HashMap;
use std::sync::Arc;

use crate::bdmv::detect_bdmv_with_title;
use crate::dvd::detect_dvd_with_title;
use crate::error::DiscError;
use crate::extent_reader::ExtentSliceReader;
use crate::fs::{FileOpener, ReaderMetrics, VirtualStreamReader, DEFAULT_STREAM_READAHEAD};
use crate::iso::IsoFs;
use crate::torrent_fs::{find_disc_roots, TorrentDirFs, TorrentFileSource};
use crate::ts_rebaser::MultiClipTSReadSeeker;
use crate::types::{
    is_hidden_path, normalize_path, ByteExtent, DiscKind, DiscPlan, StreamMode, VirtualEntry,
    CURRENT_SCHEMA_VERSION, ID_BASE_BDMV, ID_BASE_DVD, ID_BASE_ISO,
};
use crate::vob_reader::MultiVOBReadSeeker;

/// Inspects a torrent's file tree, detects all BDMV folders, DVD `VIDEO_TS` folders,
/// and `.iso` disc images (BD-ISO UDF 2.50/2.60 and DVD-ISO ISO9660/UDF 1.02),
/// including multi-disc torrents, and returns a serializable `DiscPlan`.
///
/// Returns `Ok(None)` with **zero network I/O** when no optical disc roots or `.iso`
/// files exist.
pub async fn resolve_torrent(
    info_hash: &str,
    src: Arc<dyn TorrentFileSource>,
) -> Result<Option<DiscPlan>, DiscError> {
    let files = src.files();
    let roots = find_disc_roots(&files);
    if roots.is_empty() {
        return Ok(None);
    }

    let size_by_path: HashMap<String, u64> = files
        .iter()
        .map(|f| (f.path.clone(), f.length.max(0) as u64))
        .collect();

    let direct_ok = |ext: &ByteExtent| -> bool {
        if ext.offset != 0 {
            return false;
        }
        size_by_path.get(&ext.file_path).copied() == Some(ext.length)
    };

    let mut kind: Option<DiscKind> = None;
    let mut screen_pass = false;
    let mut entries: Vec<VirtualEntry> = Vec::new();
    let mut hidden_prefixes: Vec<String> = Vec::new();

    // 1. BDMV directory roots
    for (idx, root) in roots.bdmv_roots.iter().enumerate() {
        let fs = TorrentDirFs::new(Arc::clone(&src), root);
        let label = disc_label_from_root(root);
        let Ok((found, sp)) =
            detect_bdmv_with_title(&fs, idx as i32, ID_BASE_BDMV, &label, &label, direct_ok).await
        else {
            continue;
        };
        if found.is_empty() {
            continue;
        }
        if kind.is_none() {
            kind = Some(DiscKind::Bdmv);
        }
        if sp {
            screen_pass = true;
        }
        entries.extend(found);
        hidden_prefixes.push(format!("{root}BDMV/"));
        hidden_prefixes.push(format!("{root}CERTIFICATE/"));
        hidden_prefixes.push(format!("{root}AACS/"));
    }

    // 2. DVD VIDEO_TS directory roots
    for (idx, root) in roots.dvd_roots.iter().enumerate() {
        let fs = TorrentDirFs::new(Arc::clone(&src), root);
        let label = disc_label_from_root(root);
        let Ok(found) =
            detect_dvd_with_title(&fs, idx as i32, ID_BASE_DVD, &label, &label).await
        else {
            continue;
        };
        if found.is_empty() {
            continue;
        }
        if kind.is_none() {
            kind = Some(DiscKind::Dvd);
        }
        entries.extend(found);
        hidden_prefixes.push(format!("{root}VIDEO_TS/"));
        hidden_prefixes.push(format!("{root}AUDIO_TS/"));
    }

    // 3. Stage 2: .iso images (BD-ISO UDF 2.50/2.60 & DVD-ISO ISO9660/UDF 1.02)
    let multi_iso = roots.iso_files.len() > 1 || !entries.is_empty();
    for (iso_idx, iso_file) in roots.iso_files.iter().enumerate() {
        let iso_size = iso_file.length.max(0) as u64;
        let label = iso_label_from_path(&iso_file.path, multi_iso);
        let title_source = iso_title_source_from_path(&iso_file.path);
        let Ok(iso_fs) =
            IsoFs::open(Arc::clone(&src), iso_file.path.clone(), iso_size, &label).await
        else {
            continue;
        };

        // Try BDMV inside ISO first (ISO clips are never Direct since they live inside .iso).
        if let Ok((found, sp)) = detect_bdmv_with_title(
            &iso_fs,
            iso_idx as i32,
            ID_BASE_ISO,
            &label,
            &title_source,
            |_| false,
        )
        .await
        {
            if !found.is_empty() {
                if kind.is_none() {
                    kind = Some(DiscKind::BdmvIso);
                }
                if sp {
                    screen_pass = true;
                }
                entries.extend(found);
                hidden_prefixes.push(iso_file.path.clone());
                continue;
            }
        }

        // Try DVD VIDEO_TS inside ISO.
        if let Ok(found) = detect_dvd_with_title(
            &iso_fs,
            iso_idx as i32,
            ID_BASE_ISO,
            &label,
            &title_source,
        )
        .await
        {
            if !found.is_empty() {
                if kind.is_none() {
                    kind = Some(DiscKind::DvdIso);
                }
                entries.extend(found);
                hidden_prefixes.push(iso_file.path.clone());
            }
        }
    }

    let Some(plan_kind) = kind else {
        return Ok(None);
    };
    if entries.is_empty() {
        return Ok(None);
    }

    let raw_hidden_count = files
        .iter()
        .filter(|f| is_hidden_path(&f.path, &hidden_prefixes))
        .count();

    Ok(Some(DiscPlan {
        version: CURRENT_SCHEMA_VERSION,
        info_hash: info_hash.to_string(),
        kind: plan_kind,
        screen_pass,
        hidden_prefixes,
        entries,
        raw_hidden_count,
    }))
}

/// Opens a `VirtualStreamReader` for `entry` with default responsive mode and 16 MiB readahead.
pub fn open_virtual_reader(
    opener: Arc<dyn FileOpener>,
    entry: &VirtualEntry,
) -> Result<Box<dyn VirtualStreamReader>, DiscError> {
    open_virtual_reader_with_options(opener, entry, true, DEFAULT_STREAM_READAHEAD, None)
}

/// Opens a `VirtualStreamReader` for `entry` with explicit responsive/readahead/metrics options.
pub fn open_virtual_reader_with_options(
    opener: Arc<dyn FileOpener>,
    entry: &VirtualEntry,
    responsive: bool,
    readahead_bytes: u64,
    metrics: Option<Arc<ReaderMetrics>>,
) -> Result<Box<dyn VirtualStreamReader>, DiscError> {
    match entry.mode {
        StreamMode::Direct => {
            let seg = entry.segs.first().ok_or_else(|| {
                DiscError::InvalidFormat("direct entry has no segments".into())
            })?;
            let mut r = ExtentSliceReader::new(
                opener,
                seg.extents.clone(),
                seg.clip_start_byte,
                seg.clip_byte_len,
            )?
            .with_responsive(responsive)
            .with_readahead(readahead_bytes);
            if let Some(m) = metrics {
                r = r.with_metrics(m);
            }
            Ok(Box::new(r))
        }
        StreamMode::TsRebase => {
            let mut r = MultiClipTSReadSeeker::new(opener, entry.segs.clone())?
                .with_responsive(responsive)
                .with_readahead(readahead_bytes);
            if let Some(m) = metrics {
                r = r.with_metrics(m);
            }
            Ok(Box::new(r))
        }
        StreamMode::RawConcat => {
            let mut r = MultiVOBReadSeeker::new(opener, entry.segs.clone())?
                .with_responsive(responsive)
                .with_readahead(readahead_bytes);
            if let Some(m) = metrics {
                r = r.with_metrics(m);
            }
            Ok(Box::new(r))
        }
    }
}

/// Serializes a `DiscPlan` to compact JSON for storage in `DiscCache`.
pub fn serialize_disc_plan(plan: &DiscPlan) -> Result<Vec<u8>, DiscError> {
    Ok(serde_json::to_vec(plan)?)
}

/// Deserializes a `DiscPlan` from `DiscCache` JSON, returning `Ok(None)` when the
/// cached entry has an outdated `schema_version` or contains no entries.
pub fn deserialize_disc_plan(data: &[u8]) -> Result<Option<DiscPlan>, DiscError> {
    let plan: DiscPlan = serde_json::from_slice(data)?;
    if !plan.is_valid() {
        return Ok(None);
    }
    Ok(Some(plan))
}

fn disc_label_from_root(root: &str) -> String {
    let norm = normalize_path(root);
    norm.trim_matches('/').to_string()
}

fn iso_label_from_path(iso_path: &str, multi_iso: bool) -> String {
    let norm = normalize_path(iso_path);
    let trimmed = norm.trim_matches('/');
    if multi_iso {
        // Strip trailing `.iso` (case-insensitive) so multi-disc ISOs keep unique prefixes.
        let lower = trimmed.to_ascii_lowercase();
        if lower.ends_with(".iso") {
            return trimmed[..trimmed.len() - 4].to_string();
        }
        return trimmed.to_string();
    }
    // Single ISO: preserve parent directory if any, empty label at root.
    match trimmed.rsplit_once('/') {
        Some((parent, _)) => parent.to_string(),
        None => String::new(),
    }
}

fn iso_title_source_from_path(iso_path: &str) -> String {
    let norm = normalize_path(iso_path);
    let trimmed = norm.trim_matches('/');
    let lower = trimmed.to_ascii_lowercase();
    if lower.ends_with(".iso") && trimmed.len() > 4 {
        trimmed[..trimmed.len() - 4].to_string()
    } else {
        trimmed.to_string()
    }
}
