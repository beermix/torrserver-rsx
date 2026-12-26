use std::collections::HashMap;

use crate::dvd::ifo::{
    parse_vts_ifo, CellRange, Pgc, DVD_SECTOR_SIZE, MAX_IFO_FILE_SIZE,
};
use crate::error::DiscError;
use crate::fs::DiscFs;
use crate::types::{
    format_duration, normalize_path, ByteExtent, ClipSegment, StreamMode, VirtualEntry,
    ID_DISC_STRIDE,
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
        let base_name = format!("[DVD] VTS_{best_num:02}.vob");
        let v_path = if prefix.is_empty() {
            base_name
        } else {
            format!("{prefix}/{base_name}")
        };
        return Ok(vec![VirtualEntry {
            id: id_base + disc_idx * ID_DISC_STRIDE + best_num * 100 + 1,
            path: v_path,
            length: best_size as i64,
            duration_ms: 0,
            duration_sec: 0.0,
            mode: StreamMode::RawConcat,
            source_ref: format!("VTS_{best_num:02}"),
            title_hint: Some(format!("VTS_{best_num:02}")),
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

    let mut entries = Vec::with_capacity(selected.len());
    for c in selected {
        let (segs, total_len) = map_cells_to_segments(&vts_map[&c.vts_num], &c.pgc.cells);
        if segs.is_empty() || total_len == 0 {
            continue;
        }
        let base_name = format!(
            "[DVD] Title {:02}_{:02} ({}).vob",
            c.vts_num,
            c.pgc.number,
            format_duration(c.pgc.duration_sec)
        );
        let v_path = if prefix.is_empty() {
            base_name
        } else {
            format!("{prefix}/{base_name}")
        };
        entries.push(VirtualEntry {
            id: id_base + disc_idx * ID_DISC_STRIDE + c.vts_num * 100 + c.pgc.number,
            path: v_path,
            length: total_len as i64,
            duration_ms: (c.pgc.duration_sec * 1000.0).round().max(0.0) as u64,
            duration_sec: c.pgc.duration_sec,
            mode: StreamMode::RawConcat,
            source_ref: format!("VTS_{:02}/PGC_{}", c.vts_num, c.pgc.number),
            title_hint: Some(format!("Title {:02}_{:02}", c.vts_num, c.pgc.number)),
            screen_pass: false,
            segs,
        });
    }

    Ok(entries)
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
