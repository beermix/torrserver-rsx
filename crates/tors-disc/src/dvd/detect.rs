use std::cmp::Ordering;
use std::collections::HashMap;

use crate::dvd::ifo::{
    parse_vts_ifo, parse_vts_media_info, CellRange, Pgc, VtsMediaInfo, DVD_SECTOR_SIZE,
    MAX_IFO_FILE_SIZE,
};
use crate::error::DiscError;
use crate::fs::DiscFs;
use crate::naming::{
    disambiguate_names, format_virtual_filename, resolve_title_and_lang, PlaylistRole,
};
use crate::types::{
    normalize_path, ByteExtent, ClipSegment, StreamMode, VirtualEntry, ID_DISC_STRIDE,
};

struct VtsFileInfo {
    extents: Vec<ByteExtent>,
    size: u64,
    start: u64, // linear start offset inside VTS_XX_1..N.VOB
}

struct DvdCandidate {
    vts_num: i32,
    pgc: Pgc,
    is_play_all: bool,
    media: VtsMediaInfo,
}

struct ResolvedDvd {
    vts_num: i32,
    pgc_num: i32,
    duration_sec: f64,
    total_len: u64,
    bitrate_mbps: f64,
    segs: Vec<ClipSegment>,
    cells: Vec<CellRange>,
    media: VtsMediaInfo,
}

/// Parses `VTS_XX_Y.VOB` (where `XX` is `01..=99` and `Y` is `1..=9`).
fn parse_vts_vob_name(name: &str) -> Option<(i32, u8)> {
    let lower = name.to_ascii_lowercase();
    let b = lower.as_bytes();
    if b.len() != 12 || !lower.starts_with("vts_") || !lower.ends_with(".vob") || b[6] != b'_' {
        return None;
    }
    if !b[4].is_ascii_digit() || !b[5].is_ascii_digit() {
        return None;
    }
    if !(b'1'..=b'9').contains(&b[7]) {
        return None;
    }
    let vts_num = ((b[4] - b'0') as i32) * 10 + ((b[5] - b'0') as i32);
    let part_num = b[7] - b'0';
    Some((vts_num, part_num))
}

/// Parses `VTS_XX_0.IFO`.
fn parse_vts_ifo_name(name: &str) -> Option<i32> {
    let lower = name.to_ascii_lowercase();
    let b = lower.as_bytes();
    if b.len() != 12 || !lower.starts_with("vts_") || !lower.ends_with("_0.ifo") {
        return None;
    }
    if !b[4].is_ascii_digit() || !b[5].is_ascii_digit() {
        return None;
    }
    Some(((b[4] - b'0') as i32) * 10 + ((b[5] - b'0') as i32))
}

/// Discovers DVD `VIDEO_TS` titles via `VTS_XX_0.IFO` (separating multi-PGC series
/// episodes cleanly and falling back to concatenating `VTS_XX_1..N.VOB` of the
/// largest VTS when IFO parsing fails).
pub async fn detect_dvd(
    fs: &dyn DiscFs,
    disc_idx: i32,
    id_base: i32,
    disc_label: &str,
) -> Result<Vec<VirtualEntry>, DiscError> {
    detect_dvd_with_title(fs, disc_idx, id_base, disc_label, disc_label).await
}

/// Like `detect_dvd`, allowing a separate `title_source` (e.g. an `.iso` filename)
/// for human-readable fallback naming without altering the virtual directory prefix.
pub async fn detect_dvd_with_title(
    fs: &dyn DiscFs,
    disc_idx: i32,
    id_base: i32,
    disc_label: &str,
    title_source: &str,
) -> Result<Vec<VirtualEntry>, DiscError> {
    let names = fs.list_dir("VIDEO_TS").await?;

    let mut vts_files: HashMap<i32, Vec<(u8, String)>> = HashMap::new();
    let mut ifo_by_vts: HashMap<i32, String> = HashMap::new();

    for n in names {
        if let Some((vts_num, part_num)) = parse_vts_vob_name(&n) {
            vts_files.entry(vts_num).or_default().push((part_num, n));
        } else if let Some(vts_num) = parse_vts_ifo_name(&n) {
            ifo_by_vts.insert(vts_num, n);
        }
    }
    if vts_files.is_empty() {
        return Ok(Vec::new());
    }

    let mut vts_nums: Vec<i32> = vts_files.keys().copied().collect();
    vts_nums.sort();
    for files in vts_files.values_mut() {
        files.sort_by_key(|(part, _)| *part);
    }

    let mut vts_map: HashMap<i32, Vec<VtsFileInfo>> = HashMap::with_capacity(vts_nums.len());
    let mut vts_total: HashMap<i32, u64> = HashMap::with_capacity(vts_nums.len());

    for &num in &vts_nums {
        let mut off: u64 = 0;
        let mut infos = Vec::new();
        for (_, fn_name) in &vts_files[&num] {
            let rel = format!("VIDEO_TS/{fn_name}");
            let Ok(exts) = fs.extents(&rel).await else {
                continue;
            };
            if exts.is_empty() {
                continue;
            }
            let sz: u64 = exts.iter().map(|e| e.length).sum();
            infos.push(VtsFileInfo {
                extents: exts,
                size: sz,
                start: off,
            });
            off += sz;
        }
        vts_map.insert(num, infos);
        vts_total.insert(num, off);
    }

    // Try IFO-based PGC discovery first.
    let mut dedup: HashMap<String, DvdCandidate> = HashMap::new();
    for &num in &vts_nums {
        let Some(ifo_name) = ifo_by_vts.get(&num) else {
            continue;
        };
        let total = vts_total.get(&num).copied().unwrap_or(0);
        if total == 0 {
            continue;
        }
        let rel = format!("VIDEO_TS/{ifo_name}");
        let Ok(raw_ifo) = fs.read_file(&rel, MAX_IFO_FILE_SIZE).await else {
            continue;
        };
        let Ok(pgcs) = parse_vts_ifo(&raw_ifo) else {
            continue;
        };
        let media = parse_vts_media_info(&raw_ifo);
        let max_sec = (total / DVD_SECTOR_SIZE) as u32;
        if max_sec == 0 {
            continue;
        }
        for mut pgc in pgcs {
            let mut valid_cells = Vec::with_capacity(pgc.cells.len());
            let mut kp = Vec::with_capacity(pgc.cells.len());
            for mut c in pgc.cells {
                if c.first_sector >= max_sec {
                    continue;
                }
                if c.last_sector >= max_sec {
                    c.last_sector = max_sec - 1;
                }
                kp.push(format!("{num}:{}-{}", c.first_sector, c.last_sector));
                valid_cells.push(c);
            }
            if valid_cells.is_empty() {
                continue;
            }
            pgc.cells = valid_cells;
            let key = kp.join("|");
            let pgc_num = pgc.number;
            let cand = DvdCandidate {
                vts_num: num,
                pgc,
                is_play_all: false,
                media: media.clone(),
            };
            match dedup.get(&key) {
                Some(prev) if pgc_num >= prev.pgc.number => {}
                _ => {
                    dedup.insert(key, cand);
                }
            }
        }
    }

    let prefix_owned = normalize_path(disc_label);
    let prefix = prefix_owned.trim_matches('/');

    // Safe fallback when all IFOs are missing or malformed: concatenate largest VTS.
    if dedup.is_empty() {
        let mut best_num: Option<i32> = None;
        let mut best_size: u64 = 0;
        for &num in &vts_nums {
            let sz = vts_total.get(&num).copied().unwrap_or(0);
            if sz > best_size {
                best_size = sz;
                best_num = Some(num);
            }
        }
        let Some(best_num) = best_num else {
            return Ok(Vec::new());
        };
        if best_size == 0 {
            return Ok(Vec::new());
        }
        let segs: Vec<ClipSegment> = vts_map[&best_num]
            .iter()
            .map(|fi| ClipSegment {
                extents: fi.extents.clone(),
                clip_start_byte: 0,
                clip_byte_len: fi.size,
                in_time_45k: 0,
                out_time_45k: 0,
                conn_condition: 0,
                timeline_start_90k: 0,
            })
            .collect();
        let empty_meta = HashMap::new();
        let (disc_title, label_lang) =
            resolve_title_and_lang(&empty_meta, &[], &[], title_source);
        let base_name = format_virtual_filename(
            disc_title.as_deref(),
            PlaylistRole::MainFeature,
            best_num,
            Some("DVD"),
            0.0,
            label_lang,
            ".vob",
        );
        let v_path = if prefix.is_empty() {
            base_name.clone()
        } else {
            format!("{prefix}/{base_name}")
        };
        let hint = base_name
            .rfind('.')
            .filter(|&d| d > 0)
            .map_or_else(|| base_name.clone(), |d| base_name[..d].to_string());
        return Ok(vec![VirtualEntry {
            id: id_base + disc_idx * ID_DISC_STRIDE + best_num * 100 + 1,
            path: v_path,
            length: best_size as i64,
            duration_ms: 0,
            duration_sec: 0.0,
            mode: StreamMode::RawConcat,
            source_ref: format!("VTS_{best_num:02}"),
            title_hint: Some(hint),
            screen_pass: false,
            segs,
        }]);
    }

    let mut cands: Vec<DvdCandidate> = dedup.into_values().collect();
    mark_dvd_play_all(&mut cands);

    let mut ref_max_dur = 0.0f64;
    for c in &cands {
        if !c.is_play_all && c.pgc.duration_sec > ref_max_dur {
            ref_max_dur = c.pgc.duration_sec;
        }
    }
    if ref_max_dur == 0.0 {
        for c in &cands {
            if c.pgc.duration_sec > ref_max_dur {
                ref_max_dur = c.pgc.duration_sec;
            }
        }
    }

    let mut threshold = 0.40 * ref_max_dur;
    if ref_max_dur >= 15.0 * 60.0 && threshold < 15.0 * 60.0 {
        threshold = 15.0 * 60.0;
    }

    let mut selected: Vec<&DvdCandidate> = cands
        .iter()
        .filter(|c| !c.is_play_all && c.pgc.duration_sec >= threshold)
        .collect();
    selected.sort_by(|a, b| {
        a.vts_num
            .cmp(&b.vts_num)
            .then_with(|| a.pgc.number.cmp(&b.pgc.number))
    });

    let mut resolved: Vec<ResolvedDvd> = Vec::with_capacity(selected.len());
    for c in selected {
        let (segs, total_len) = map_cells_to_segments(&vts_map[&c.vts_num], &c.pgc.cells);
        if segs.is_empty() || total_len == 0 {
            continue;
        }
        let bitrate_mbps = if c.pgc.duration_sec > 0.0 && c.pgc.duration_sec.is_finite() {
            (total_len as f64 * 8.0) / (c.pgc.duration_sec * 1_000_000.0)
        } else {
            0.0
        };
        resolved.push(ResolvedDvd {
            vts_num: c.vts_num,
            pgc_num: c.pgc.number,
            duration_sec: c.pgc.duration_sec,
            total_len,
            bitrate_mbps,
            segs,
            cells: c.pgc.cells.clone(),
            media: c.media.clone(),
        });
    }
    if resolved.is_empty() {
        return Ok(Vec::new());
    }

    let mut all_audio_langs: Vec<String> = Vec::new();
    for r in &resolved {
        for l in &r.media.audio_langs {
            if !all_audio_langs.iter().any(|x| x == l) {
                all_audio_langs.push(l.clone());
            }
        }
    }
    let empty_meta = HashMap::new();
    let (disc_title, label_lang) =
        resolve_title_and_lang(&empty_meta, &[], &all_audio_langs, title_source);

    let ordered_roles = classify_dvd_roles(&resolved);
    let mut base_names: Vec<String> = Vec::with_capacity(ordered_roles.len());
    for &(idx, role) in &ordered_roles {
        let r = &resolved[idx];
        let vspec = r.media.video_spec.as_deref().or(Some("DVD"));
        base_names.push(format_virtual_filename(
            disc_title.as_deref(),
            role,
            r.vts_num * 100 + r.pgc_num,
            vspec,
            r.duration_sec,
            label_lang,
            ".vob",
        ));
    }
    let skip_mask = vec![false; base_names.len()];
    disambiguate_names(&mut base_names, &skip_mask);

    let mut entries = Vec::with_capacity(ordered_roles.len());
    for ((idx, _role), base_name) in ordered_roles.into_iter().zip(base_names) {
        let r = &resolved[idx];
        let v_path = if prefix.is_empty() {
            base_name.clone()
        } else {
            format!("{prefix}/{base_name}")
        };
        let hint = base_name
            .rfind('.')
            .filter(|&d| d > 0)
            .map_or_else(|| base_name.clone(), |d| base_name[..d].to_string());
        entries.push(VirtualEntry {
            id: id_base + disc_idx * ID_DISC_STRIDE + r.vts_num * 100 + r.pgc_num,
            path: v_path,
            length: r.total_len as i64,
            duration_ms: (r.duration_sec * 1000.0).round().max(0.0) as u64,
            duration_sec: r.duration_sec,
            mode: StreamMode::RawConcat,
            source_ref: format!("VTS_{:02}/PGC_{}", r.vts_num, r.pgc_num),
            title_hint: Some(hint),
            screen_pass: false,
            segs: r.segs.clone(),
        });
    }

    Ok(entries)
}

fn classify_dvd_roles(resolved: &[ResolvedDvd]) -> Vec<(usize, PlaylistRole)> {
    let n = resolved.len();
    if n == 1 {
        return vec![(0, PlaylistRole::MainFeature)];
    }

    let max_bitrate = resolved
        .iter()
        .map(|r| r.bitrate_mbps)
        .fold(0.0f64, f64::max);
    let max_dur = resolved
        .iter()
        .map(|r| r.duration_sec)
        .fold(0.0f64, f64::max);

    let anchor_idx = (0..n)
        .max_by(|&a, &b| {
            resolved[a]
                .duration_sec
                .partial_cmp(&resolved[b].duration_sec)
                .unwrap_or(Ordering::Equal)
                .then_with(|| {
                    resolved[a]
                        .bitrate_mbps
                        .partial_cmp(&resolved[b].bitrate_mbps)
                        .unwrap_or(Ordering::Equal)
                })
        })
        .unwrap_or(0);

    let mut main_indices = Vec::new();
    let mut bonus_indices = Vec::new();
    for (i, r) in resolved.iter().enumerate() {
        if i == anchor_idx {
            main_indices.push(i);
            continue;
        }
        let low_bitrate =
            max_bitrate >= 2.5 && r.bitrate_mbps > 0.0 && r.bitrate_mbps < max_bitrate * 0.35;
        let much_shorter =
            max_dur >= 45.0 * 60.0 && r.duration_sec > 0.0 && r.duration_sec < max_dur * 0.55;
        if low_bitrate || much_shorter {
            bonus_indices.push(i);
        } else {
            main_indices.push(i);
        }
    }

    let mut out = Vec::with_capacity(n);
    if main_indices.len() == 1 {
        out.push((main_indices[0], PlaylistRole::MainFeature));
    } else {
        // Check whether main PGCs share sectors inside the same VTS.
        let mut any_overlap = false;
        for a in 0..main_indices.len() {
            for b in (a + 1)..main_indices.len() {
                let ra = &resolved[main_indices[a]];
                let rb = &resolved[main_indices[b]];
                if ra.vts_num == rb.vts_num && cells_overlap(&ra.cells, &rb.cells) {
                    any_overlap = true;
                    break;
                }
            }
            if any_overlap {
                break;
            }
        }

        if !any_overlap {
            main_indices.sort_by_key(|&i| (resolved[i].vts_num, resolved[i].pgc_num));
            for (ep_i, &idx) in main_indices.iter().enumerate() {
                out.push((idx, PlaylistRole::Episode(ep_i + 1)));
            }
        } else {
            main_indices.sort_by(|&a, &b| {
                resolved[b]
                    .duration_sec
                    .partial_cmp(&resolved[a].duration_sec)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| {
                        (resolved[a].vts_num, resolved[a].pgc_num)
                            .cmp(&(resolved[b].vts_num, resolved[b].pgc_num))
                    })
            });
            if main_indices.len() == 2 {
                let diff =
                    (resolved[main_indices[0]].duration_sec - resolved[main_indices[1]].duration_sec)
                        .abs();
                if diff >= 60.0 {
                    out.push((main_indices[0], PlaylistRole::ExtendedCut));
                    out.push((main_indices[1], PlaylistRole::TheatricalCut));
                } else {
                    out.push((main_indices[0], PlaylistRole::MainFeature));
                    out.push((main_indices[1], PlaylistRole::AlternateCut));
                }
            } else {
                let max_d = resolved[main_indices[0]].duration_sec;
                let last_idx = main_indices.len() - 1;
                for (pos, &idx) in main_indices.iter().enumerate() {
                    let role = if pos == 0 {
                        PlaylistRole::ExtendedCut
                    } else if pos == last_idx && (max_d - resolved[idx].duration_sec) >= 60.0 {
                        PlaylistRole::TheatricalCut
                    } else {
                        PlaylistRole::AlternateCut
                    };
                    out.push((idx, role));
                }
            }
        }
    }

    bonus_indices.sort_by(|&a, &b| {
        resolved[b]
            .duration_sec
            .partial_cmp(&resolved[a].duration_sec)
            .unwrap_or(Ordering::Equal)
            .then_with(|| {
                (resolved[a].vts_num, resolved[a].pgc_num)
                    .cmp(&(resolved[b].vts_num, resolved[b].pgc_num))
            })
    });
    for idx in bonus_indices {
        out.push((idx, PlaylistRole::Bonus));
    }

    out
}

fn map_cells_to_segments(files: &[VtsFileInfo], cells: &[CellRange]) -> (Vec<ClipSegment>, u64) {
    let mut segs = Vec::new();
    let mut total: u64 = 0;

    for cell in cells {
        let cell_start = (cell.first_sector as u64) * DVD_SECTOR_SIZE;
        let cell_end = ((cell.last_sector as u64) + 1) * DVD_SECTOR_SIZE; // inclusive last_sector
        for fi in files {
            let f_start = fi.start;
            let f_end = fi.start + fi.size;
            let lo = cell_start.max(f_start);
            let hi = cell_end.min(f_end);
            if hi <= lo {
                continue;
            }
            segs.push(ClipSegment {
                extents: fi.extents.clone(),
                clip_start_byte: lo - f_start,
                clip_byte_len: hi - lo,
                in_time_45k: 0,
                out_time_45k: 0,
                conn_condition: 0,
                timeline_start_90k: 0,
            });
            total += hi - lo;
        }
    }
    (segs, total)
}

fn mark_dvd_play_all(cands: &mut [DvdCandidate]) {
    const MIN_EP_SEC: f64 = 15.0 * 60.0;
    let n = cands.len();
    let mut flags = vec![false; n];

    for p_idx in 0..n {
        let p = &cands[p_idx];
        if p.pgc.duration_sec < 2.0 * MIN_EP_SEC {
            continue;
        }
        let mut matched = 0usize;
        let mut matched_dur = 0.0f64;
        let mut used_ranges: Vec<CellRange> = Vec::new();

        for e_idx in 0..n {
            if e_idx == p_idx {
                continue;
            }
            let e = &cands[e_idx];
            if e.vts_num != p.vts_num
                || e.pgc.duration_sec < MIN_EP_SEC
                || e.pgc.duration_sec >= p.pgc.duration_sec
            {
                continue;
            }
            if !cells_subset(&e.pgc.cells, &p.pgc.cells) {
                continue;
            }
            if cells_overlap(&e.pgc.cells, &used_ranges) {
                continue;
            }
            used_ranges.extend_from_slice(&e.pgc.cells);
            matched += 1;
            matched_dur += e.pgc.duration_sec;
        }
        if matched >= 2 && matched_dur >= 0.80 * p.pgc.duration_sec {
            flags[p_idx] = true;
        }
    }

    for (c, f) in cands.iter_mut().zip(flags) {
        c.is_play_all = f;
    }
}

fn cells_overlap(a: &[CellRange], b: &[CellRange]) -> bool {
    for x in a {
        for y in b {
            if x.first_sector <= y.last_sector && y.first_sector <= x.last_sector {
                return true;
            }
        }
    }
    false
}

fn cells_subset(sub: &[CellRange], sup: &[CellRange]) -> bool {
    sub.iter().all(|s| {
        sup.iter()
            .any(|p| s.first_sector >= p.first_sector && s.last_sector <= p.last_sector)
    })
}
