use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use crate::bdmv::clpi::{
    parse_clpi, resolve_clip_byte_range, EPEntry, M2TS_PACKET_SIZE, MAX_CLPI_FILE_SIZE,
};
use crate::bdmv::mpls::{parse_mpls, PlayItem, PlayList, MAX_MPLS_FILE_SIZE};
use crate::error::DiscError;
use crate::fs::DiscFs;
use crate::types::{
    format_duration, normalize_path, ByteExtent, ClipSegment, StreamMode, VirtualEntry,
    ID_DISC_STRIDE,
};

/// Prevents 33-bit PCR/DTS underflow on segment 0 when Blu-ray clips contain
/// PCR/DTS samples slightly earlier than `IN_time`.
pub const BASE_TIMELINE_MIN_90K: i64 = 90_000 * 10;
pub const SCREEN_PASS_MAX_ITEMS: usize = 30;

struct ParsedCandidate {
    mpls_num: i32,
    mpls_name: String,
    pl: PlayList,
    #[allow(dead_code)]
    canon_key: String,
    clip_set: HashSet<String>,
    has_repeat: bool,
    is_play_all: bool,
}

/// Discovers, parses, deduplicates, and clusters Blu-ray playlists exposed through `fs`.
/// Returns `(virtual_entries, screen_pass_detected)`.
pub async fn detect_bdmv<F>(
    fs: &dyn DiscFs,
    disc_idx: i32,
    id_base: i32,
    disc_label: &str,
    is_direct_eligible: F,
) -> Result<(Vec<VirtualEntry>, bool), DiscError>
where
    F: Fn(&ByteExtent) -> bool,
{
    let names = fs.list_dir("BDMV/PLAYLIST").await?;
    let mut mpls_files: Vec<String> = names
        .into_iter()
        .filter(|n| n.to_lowercase().ends_with(".mpls"))
        .collect();
    if mpls_files.is_empty() {
        return Ok((Vec::new(), false));
    }
    mpls_files.sort();

    // Index available STREAM files quickly to skip playlists referencing missing .m2ts files.
    let stream_files = fs.list_dir("BDMV/STREAM").await?;
    let mut stream_size: HashMap<String, u64> = HashMap::new();
    for sn in stream_files {
        if !sn.to_lowercase().ends_with(".m2ts") {
            continue;
        }
        let rel = format!("BDMV/STREAM/{sn}");
        if let Ok(sz) = fs.file_size(&rel).await {
            if sz > 0 {
                stream_size.insert(sn.to_lowercase(), sz);
            }
        }
    }
    if stream_size.is_empty() {
        return Ok((Vec::new(), false));
    }

    // Parse & deduplicate playlists by canonical Angle-0 clip sequence.
    let mut dedup: HashMap<String, ParsedCandidate> = HashMap::new();
    for name in mpls_files {
        let rel = format!("BDMV/PLAYLIST/{name}");
        let Ok(data) = fs.read_file(&rel, MAX_MPLS_FILE_SIZE).await else {
            continue;
        };
        let Ok(pl) = parse_mpls(&data) else {
            continue;
        };
        if pl.play_items.is_empty() {
            continue;
        }

        let mut valid = true;
        let mut key_parts = Vec::with_capacity(pl.play_items.len());
        let mut clip_set = HashSet::with_capacity(pl.play_items.len());
        let mut has_repeat = false;
        for pi in &pl.play_items {
            let m2ts_key = format!("{}.m2ts", pi.clip_name.to_lowercase());
            if !stream_size.contains_key(&m2ts_key) {
                valid = false;
                break;
            }
            if !clip_set.insert(m2ts_key.clone()) {
                has_repeat = true;
            }
            key_parts.push(format!("{m2ts_key}:{}-{}", pi.in_time_45k, pi.out_time_45k));
        }
        if !valid {
            continue;
        }

        let mpls_num = parse_mpls_num(&name);
        let canon_key = key_parts.join("|");
        let cand = ParsedCandidate {
            mpls_num,
            mpls_name: name,
            pl,
            canon_key: canon_key.clone(),
            clip_set,
            has_repeat,
            is_play_all: false,
        };
        match dedup.get(&canon_key) {
            Some(prev) if !better_candidate(&cand, prev) => {}
            _ => {
                dedup.insert(canon_key, cand);
            }
        }
    }
    if dedup.is_empty() {
        return Ok((Vec::new(), false));
    }

    let mut cands: Vec<ParsedCandidate> = dedup.into_values().collect();

    // Play-All guard: identify playlists composed of >= 2 disjoint >= 15-min playlists
    // covering >= 80% of duration, so a 3.5h Play-All playlist doesn't hide 45m episodes.
    mark_play_all(&mut cands);

    let mut ref_max_dur = 0.0f64;
    for c in &cands {
        if !c.is_play_all && c.pl.duration_sec > ref_max_dur {
            ref_max_dur = c.pl.duration_sec;
        }
    }
    if ref_max_dur == 0.0 {
        for c in &cands {
            if c.pl.duration_sec > ref_max_dur {
                ref_max_dur = c.pl.duration_sec;
            }
        }
    }

    // ScreenPass detection: > 10 deduplicated playlists near ref_max_dur sharing > 60% clip pool.
    let mut screen_pass = false;
    let sp_min_dur = (0.80 * ref_max_dur).max(45.0 * 60.0);
    let mut sp_pool_indices: Vec<usize> = Vec::new();
    let mut longest_idx: Option<usize> = None;

    for (idx, c) in cands.iter().enumerate() {
        if c.is_play_all {
            continue;
        }
        if c.pl.duration_sec >= sp_min_dur {
            sp_pool_indices.push(idx);
            match longest_idx {
                None => longest_idx = Some(idx),
                Some(li) if c.pl.duration_sec > cands[li].pl.duration_sec => {
                    longest_idx = Some(idx);
                }
                _ => {}
            }
        }
    }

    if sp_pool_indices.len() > 10 {
        if let Some(li) = longest_idx {
            let sum_jaccard: f64 = sp_pool_indices
                .iter()
                .map(|&idx| jaccard(&cands[idx].clip_set, &cands[li].clip_set))
                .sum();
            if sum_jaccard / (sp_pool_indices.len() as f64) > 0.60 {
                screen_pass = true;
            }
        }
    }

    let mut selected_indices: Vec<usize> = if screen_pass {
        let mut sel = sp_pool_indices;
        sel.sort_by(|&a, &b| screen_pass_cmp(&cands[a], &cands[b]));
        sel.truncate(SCREEN_PASS_MAX_ITEMS);
        sel
    } else {
        let mut threshold = 0.40 * ref_max_dur;
        if ref_max_dur >= 15.0 * 60.0 && threshold < 15.0 * 60.0 {
            threshold = 15.0 * 60.0;
        }
        let mut sel: Vec<usize> = cands
            .iter()
            .enumerate()
            .filter(|(_, c)| !c.is_play_all && c.pl.duration_sec >= threshold)
            .map(|(i, _)| i)
            .collect();
        sel.sort_by(|&i, &j| {
            let di = cands[i].pl.duration_sec;
            let dj = cands[j].pl.duration_sec;
            let diff = (di - dj).abs();
            let max_d = di.max(dj);
            if max_d > 0.0 && diff / max_d <= 0.02 {
                cands[i].mpls_num.cmp(&cands[j].mpls_num)
            } else {
                dj.partial_cmp(&di).unwrap_or(Ordering::Equal)
            }
        });
        sel
    };

    if selected_indices.is_empty() {
        return Ok((Vec::new(), false));
    }

    // Cache parsed CLPI EP_maps across candidates (cuts share clips).
    let mut clpi_cache: HashMap<String, Vec<EPEntry>> = HashMap::new();
    let mut entries = Vec::with_capacity(selected_indices.len());

    let prefix_owned = normalize_path(disc_label);
    let prefix = prefix_owned.trim_matches('/');

    for cand_idx in selected_indices.drain(..) {
        let c = &cands[cand_idx];
        let mut segs = Vec::with_capacity(c.pl.play_items.len());
        let mut cum_dur_90k: i64 = 0;
        let mut base_timeline_90k: i64 = 0;
        let mut total_ts_bytes: u64 = 0;
        let mut valid = true;

        for (idx, pi) in c.pl.play_items.iter().enumerate() {
            let m2ts_rel = format!("BDMV/STREAM/{}.m2ts", pi.clip_name);
            let Ok(exts) = fs.extents(&m2ts_rel).await else {
                valid = false;
                break;
            };
            if exts.is_empty() {
                valid = false;
                break;
            }
            let file_size: u64 = exts.iter().map(|ex| ex.length).sum();

            let clip_key = pi.clip_name.to_lowercase();
            if !clpi_cache.contains_key(&clip_key) {
                let mut ep = Vec::new();
                let clpi_rel = format!("BDMV/CLIPINF/{}.clpi", pi.clip_name);
                if let Ok(raw_clpi) = fs.read_file(&clpi_rel, MAX_CLPI_FILE_SIZE).await {
                    if let Ok(parsed) = parse_clpi(&raw_clpi) {
                        ep = parsed;
                    }
                }
                clpi_cache.insert(clip_key.clone(), ep);
            }
            let ep = &clpi_cache[&clip_key];

            let (sb, bl) = resolve_clip_byte_range(ep, pi.in_time_45k, pi.out_time_45k, file_size);
            if bl == 0 {
                valid = false;
                break;
            }
            if idx == 0 {
                base_timeline_90k = ((pi.in_time_45k as i64) * 2).max(BASE_TIMELINE_MIN_90K);
            }

            segs.push(ClipSegment {
                extents: exts,
                clip_start_byte: sb,
                clip_byte_len: bl,
                in_time_45k: pi.in_time_45k,
                out_time_45k: pi.out_time_45k,
                conn_condition: pi.conn_condition,
                timeline_start_90k: base_timeline_90k + cum_dur_90k,
            });
            cum_dur_90k += (pi.duration_ticks() as i64) * 2;
            total_ts_bytes += (bl / M2TS_PACKET_SIZE) * 188;
        }

        if !valid || segs.is_empty() {
            continue;
        }

        // StreamMode::Direct is ONLY eligible for a single full un-offset real torrent file.
        let mut mode = StreamMode::TsRebase;
        let mut ext = ".ts";
        let mut out_len = total_ts_bytes;

        if segs.len() == 1 && segs[0].extents.len() == 1 && segs[0].clip_start_byte == 0 {
            let e0 = &segs[0].extents[0];
            if e0.offset == 0 && is_direct_eligible(e0) && segs[0].clip_byte_len == e0.length {
                mode = StreamMode::Direct;
                ext = ".m2ts";
                out_len = e0.length;
            }
        }

        let tag = if screen_pass {
            "[BDMV][ScreenPass]"
        } else {
            "[BDMV]"
        };
        let base_name = format!(
            "{tag} {:05} ({}){ext}",
            c.mpls_num,
            format_duration(c.pl.duration_sec)
        );
        let v_path = if prefix.is_empty() {
            base_name
        } else {
            format!("{prefix}/{base_name}")
        };

        entries.push(VirtualEntry {
            id: id_base + disc_idx * ID_DISC_STRIDE + c.mpls_num,
            path: v_path,
            length: out_len as i64,
            duration_ms: (c.pl.duration_sec * 1000.0).round().max(0.0) as u64,
            duration_sec: c.pl.duration_sec,
            mode,
            source_ref: c.mpls_name.clone(),
            title_hint: Some(format!("MPLS {:05}", c.mpls_num)),
            screen_pass,
            segs,
        });
    }

    Ok((entries, screen_pass))
}

fn parse_mpls_num(name: &str) -> i32 {
    let base = name
        .rsplit('/')
        .next()
        .unwrap_or(name)
        .to_lowercase();
    let stem = base.strip_suffix(".mpls").unwrap_or(&base);
    match stem.parse::<i32>() {
        Ok(n) if (0..ID_DISC_STRIDE).contains(&n) => n,
        _ => 0,
    }
}

fn better_candidate(a: &ParsedCandidate, b: &ParsedCandidate) -> bool {
    let sa = a.pl.audio_count + a.pl.pg_count;
    let sb = b.pl.audio_count + b.pl.pg_count;
    if sa != sb {
        return sa > sb;
    }
    a.mpls_num < b.mpls_num
}

fn mark_play_all(cands: &mut [ParsedCandidate]) {
    const MIN_EP_SEC: f64 = 15.0 * 60.0;
    let n = cands.len();
    let mut play_all_flags = vec![false; n];

    for p_idx in 0..n {
        let p = &cands[p_idx];
        if p.pl.play_items.len() < 2 || p.pl.duration_sec < 2.0 * MIN_EP_SEC {
            continue;
        }
        let mut matched_dur = 0.0f64;
        let mut matched_count = 0usize;
        let mut used = vec![false; p.pl.play_items.len()];

        for e_idx in 0..n {
            if e_idx == p_idx {
                continue;
            }
            let e = &cands[e_idx];
            if e.pl.duration_sec < MIN_EP_SEC || e.pl.play_items.len() >= p.pl.play_items.len() {
                continue;
            }
            if let Some(pos) = find_subsequence(&p.pl.play_items, &e.pl.play_items, &used) {
                for slot in &mut used[pos..pos + e.pl.play_items.len()] {
                    *slot = true;
                }
                matched_count += 1;
                matched_dur += e.pl.duration_sec;
            }
        }
        if matched_count >= 2 && matched_dur >= 0.80 * p.pl.duration_sec {
            play_all_flags[p_idx] = true;
        }
    }

    for (c, flag) in cands.iter_mut().zip(play_all_flags) {
        c.is_play_all = flag;
    }
}

fn find_subsequence(haystack: &[PlayItem], needle: &[PlayItem], used: &[bool]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    for i in 0..=(haystack.len() - needle.len()) {
        let mut ok = true;
        for j in 0..needle.len() {
            if used[i + j]
                || !haystack[i + j]
                    .clip_name
                    .eq_ignore_ascii_case(&needle[j].clip_name)
                || haystack[i + j].in_time_45k != needle[j].in_time_45k
                || haystack[i + j].out_time_45k != needle[j].out_time_45k
            {
                ok = false;
                break;
            }
        }
        if ok {
            return Some(i);
        }
    }
    None
}

fn jaccard(a: &HashSet<String>, b: &HashSet<String>) -> f64 {
    if a.is_empty() && b.is_empty() {
        return 1.0;
    }
    let inter = a.iter().filter(|k| b.contains(*k)).count();
    let union = a.len() + b.len() - inter;
    if union == 0 {
        0.0
    } else {
        (inter as f64) / (union as f64)
    }
}

fn screen_pass_cmp(a: &ParsedCandidate, b: &ParsedCandidate) -> Ordering {
    let a_marks = a.pl.chapter_marks > 5;
    let b_marks = b.pl.chapter_marks > 5;
    if a_marks != b_marks {
        return if a_marks {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    if a.has_repeat != b.has_repeat {
        return if !a.has_repeat {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    let a_800 = a.mpls_num == 800;
    let b_800 = b.mpls_num == 800;
    if a_800 != b_800 {
        return if a_800 {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    a.mpls_num.cmp(&b.mpls_num)
}
