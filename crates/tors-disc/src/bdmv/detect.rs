use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use crate::bdmv::clpi::{
    parse_clpi, resolve_clip_byte_range, EPEntry, M2TS_PACKET_SIZE, MAX_CLPI_FILE_SIZE,
};
use crate::bdmv::meta::BdmvMeta;
use crate::bdmv::mpls::{parse_mpls, PlayItem, PlayList, VideoInfo, MAX_MPLS_FILE_SIZE};
use crate::error::DiscError;
use crate::fs::DiscFs;
use crate::naming::{
    disambiguate_names, format_virtual_filename, resolve_title_and_lang, PlaylistRole,
};
use crate::types::{
    normalize_path, ByteExtent, ClipSegment, StreamMode, VirtualEntry, ID_DISC_STRIDE,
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

struct ResolvedBdmv {
    mpls_num: i32,
    mpls_name: String,
    duration_sec: f64,
    out_len: u64,
    bitrate_mbps: f64,
    mode: StreamMode,
    ext: &'static str,
    segs: Vec<ClipSegment>,
    video_info: Option<VideoInfo>,
    audio_langs: Vec<String>,
    clip_ticks: HashMap<String, u64>,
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
    detect_bdmv_with_title(fs, disc_idx, id_base, disc_label, disc_label, is_direct_eligible).await
}

/// Like `detect_bdmv`, allowing a separate `title_source` (e.g. an `.iso` filename)
/// for human-readable fallback naming without altering the virtual directory prefix.
pub async fn detect_bdmv_with_title<F>(
    fs: &dyn DiscFs,
    disc_idx: i32,
    id_base: i32,
    disc_label: &str,
    title_source: &str,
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
    // Pass 1: resolve segments, byte lengths, and bitrate for every selected candidate.
    let mut clpi_cache: HashMap<String, Vec<EPEntry>> = HashMap::new();
    let mut resolved: Vec<ResolvedBdmv> = Vec::with_capacity(selected_indices.len());

    let prefix_owned = normalize_path(disc_label);
    let prefix = prefix_owned.trim_matches('/');

    for cand_idx in selected_indices.drain(..) {
        let c = &cands[cand_idx];
        let mut segs = Vec::with_capacity(c.pl.play_items.len());
        let mut cum_dur_90k: i64 = 0;
        let mut base_timeline_90k: i64 = 0;
        let mut total_ts_bytes: u64 = 0;
        let mut clip_ticks: HashMap<String, u64> = HashMap::new();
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

            let ticks = pi.duration_ticks();
            *clip_ticks.entry(clip_key).or_insert(0) += ticks;

            segs.push(ClipSegment {
                extents: exts,
                clip_start_byte: sb,
                clip_byte_len: bl,
                in_time_45k: pi.in_time_45k,
                out_time_45k: pi.out_time_45k,
                conn_condition: pi.conn_condition,
                timeline_start_90k: base_timeline_90k + cum_dur_90k,
            });
            cum_dur_90k += (ticks as i64) * 2;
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

        let bitrate_mbps = if c.pl.duration_sec > 0.0 && c.pl.duration_sec.is_finite() {
            (out_len as f64 * 8.0) / (c.pl.duration_sec * 1_000_000.0)
        } else {
            0.0
        };

        resolved.push(ResolvedBdmv {
            mpls_num: c.mpls_num,
            mpls_name: c.mpls_name.clone(),
            duration_sec: c.pl.duration_sec,
            out_len,
            bitrate_mbps,
            mode,
            ext,
            segs,
            video_info: c.pl.video_info.clone(),
            audio_langs: c.pl.audio_langs.clone(),
            clip_ticks,
        });
    }

    if resolved.is_empty() {
        return Ok((Vec::new(), false));
    }

    // Read disc metadata (zero network I/O when BDMV/META/DL is absent).
    let meta = BdmvMeta::read_from_fs(fs).await;

    // Collect audio languages across all resolved playlists for language selection.
    let mut all_audio_langs: Vec<String> = Vec::new();
    for r in &resolved {
        for l in &r.audio_langs {
            if !all_audio_langs.iter().any(|x| x == l) {
                all_audio_langs.push(l.clone());
            }
        }
    }
    let (disc_title, label_lang) = resolve_title_and_lang(
        &meta.titles_by_lang,
        &meta.available_langs,
        &all_audio_langs,
        title_source,
    );

    // Pass 2: classify roles (Bonus / ScreenPass / Series episodes / Seamless branching cuts).
    let (ordered_roles, is_screen_pass_flags) = classify_bdmv_roles(&resolved, screen_pass);

    let mut base_names: Vec<String> = Vec::with_capacity(ordered_roles.len());
    for &(idx, role) in &ordered_roles {
        let r = &resolved[idx];
        let vspec = r.video_info.as_ref().and_then(|v| v.format_spec());
        base_names.push(format_virtual_filename(
            disc_title.as_deref(),
            role,
            r.mpls_num,
            vspec.as_deref(),
            r.duration_sec,
            label_lang,
            r.ext,
        ));
    }
    disambiguate_names(&mut base_names, &is_screen_pass_flags);

    let mut entries = Vec::with_capacity(ordered_roles.len());
    for ((idx, _role), base_name) in ordered_roles.into_iter().zip(base_names) {
        let r = &resolved[idx];
        let v_path = if prefix.is_empty() {
            base_name.clone()
        } else {
            format!("{prefix}/{base_name}")
        };
        let hint = match base_name.rfind('.') {
            Some(dot) if dot > 0 => base_name[..dot].to_string(),
            _ => base_name.clone(),
        };

        entries.push(VirtualEntry {
            id: id_base + disc_idx * ID_DISC_STRIDE + r.mpls_num,
            path: v_path,
            length: r.out_len as i64,
            duration_ms: (r.duration_sec * 1000.0).round().max(0.0) as u64,
            duration_sec: r.duration_sec,
            mode: r.mode,
            source_ref: r.mpls_name.clone(),
            title_hint: Some(hint),
            screen_pass,
            segs: r.segs.clone(),
        });
    }

    Ok((entries, screen_pass))
}

/// Computes weighted duration overlap between two playlists:
/// `shared_ticks / max(total_a, total_b)`.
/// Resilient against short shared studio logos on episodic TV discs.
fn clip_duration_overlap(a: &HashMap<String, u64>, b: &HashMap<String, u64>) -> f64 {
    let total_a: u64 = a.values().sum();
    let total_b: u64 = b.values().sum();
    let denom = total_a.max(total_b);
    if denom == 0 {
        return 0.0;
    }
    let mut shared: u64 = 0;
    for (clip, &ta) in a {
        if let Some(&tb) = b.get(clip) {
            shared += ta.min(tb);
        }
    }
    (shared as f64) / (denom as f64)
}

/// Classifies playlists into main features, extended/theatrical/alternate cuts,
/// episodic series, bonus extras, or ScreenPass entries, returning `(idx, role)`
/// in display order plus a parallel mask indicating ScreenPass items (which already
/// carry `#mpls_num` disambiguators).
fn classify_bdmv_roles(
    resolved: &[ResolvedBdmv],
    screen_pass: bool,
) -> (Vec<(usize, PlaylistRole)>, Vec<bool>) {
    let n = resolved.len();
    if screen_pass {
        let out = (0..n).map(|i| (i, PlaylistRole::ScreenPass)).collect();
        return (out, vec![true; n]);
    }
    if n == 1 {
        return (vec![(0, PlaylistRole::MainFeature)], vec![false]);
    }

    let max_bitrate = resolved
        .iter()
        .map(|r| r.bitrate_mbps)
        .fold(0.0f64, f64::max);
    let max_height = resolved
        .iter()
        .map(|r| r.video_info.as_ref().map_or(0, |v| v.height))
        .max()
        .unwrap_or(0);

    // Anchor index guaranteed never to be marked as Bonus.
    let anchor_idx = (0..n)
        .max_by(|&a, &b| {
            let ha = resolved[a].video_info.as_ref().map_or(0, |v| v.height);
            let hb = resolved[b].video_info.as_ref().map_or(0, |v| v.height);
            ha.cmp(&hb)
                .then_with(|| {
                    resolved[a]
                        .bitrate_mbps
                        .partial_cmp(&resolved[b].bitrate_mbps)
                        .unwrap_or(Ordering::Equal)
                })
                .then_with(|| {
                    resolved[a]
                        .duration_sec
                        .partial_cmp(&resolved[b].duration_sec)
                        .unwrap_or(Ordering::Equal)
                })
        })
        .unwrap_or(0);

    let mut main_indices: Vec<usize> = Vec::new();
    let mut bonus_indices: Vec<usize> = Vec::new();

    for (i, r) in resolved.iter().enumerate() {
        if i == anchor_idx {
            main_indices.push(i);
            continue;
        }
        let h = r.video_info.as_ref().map_or(0, |v| v.height);
        let low_bitrate =
            max_bitrate >= 8.0 && r.bitrate_mbps > 0.0 && r.bitrate_mbps < max_bitrate * 0.30;
        let low_res = max_height >= 1080
            && h > 0
            && h < max_height
            && (r.bitrate_mbps < max_bitrate * 0.60 || h <= 576);
        if low_bitrate || low_res {
            bonus_indices.push(i);
        } else {
            main_indices.push(i);
        }
    }

    let mut out: Vec<(usize, PlaylistRole)> = Vec::with_capacity(n);

    if main_indices.len() == 1 {
        out.push((main_indices[0], PlaylistRole::MainFeature));
    } else {
        let mut max_overlap = 0.0f64;
        for a in 0..main_indices.len() {
            for b in (a + 1)..main_indices.len() {
                let ov = clip_duration_overlap(
                    &resolved[main_indices[a]].clip_ticks,
                    &resolved[main_indices[b]].clip_ticks,
                );
                if ov > max_overlap {
                    max_overlap = ov;
                }
            }
        }

        if max_overlap < 0.25 {
            // Disjoint playlists -> TV series episodes ordered by MPLS number.
            main_indices.sort_by_key(|&i| resolved[i].mpls_num);
            for (ep_i, &idx) in main_indices.iter().enumerate() {
                out.push((idx, PlaylistRole::Episode(ep_i + 1)));
            }
        } else {
            // Seamless branching cuts sharing clips with the longest main playlist.
            let longest_idx = *main_indices
                .iter()
                .max_by(|&&a, &&b| {
                    resolved[a]
                        .duration_sec
                        .partial_cmp(&resolved[b].duration_sec)
                        .unwrap_or(Ordering::Equal)
                })
                .unwrap();

            let mut cuts: Vec<usize> = Vec::new();
            let mut disjoint_alt: Vec<usize> = Vec::new();
            let longest_dur = resolved[longest_idx].duration_sec;
            let longest_codec = resolved[longest_idx]
                .video_info
                .as_ref()
                .map(|v| v.codec)
                .unwrap_or("");
            for &idx in &main_indices {
                if idx == longest_idx
                    || clip_duration_overlap(
                        &resolved[idx].clip_ticks,
                        &resolved[longest_idx].clip_ticks,
                    ) >= 0.25
                {
                    cuts.push(idx);
                } else {
                    let codec = resolved[idx]
                        .video_info
                        .as_ref()
                        .map(|v| v.codec)
                        .unwrap_or("");
                    let same_codec =
                        longest_codec.is_empty() || codec.is_empty() || codec == longest_codec;
                    if same_codec
                        && longest_dur > 0.0
                        && resolved[idx].duration_sec >= longest_dur * 0.85
                    {
                        disjoint_alt.push(idx);
                    } else {
                        bonus_indices.push(idx);
                    }
                }
            }

            cuts.sort_by(|&a, &b| {
                resolved[b]
                    .duration_sec
                    .partial_cmp(&resolved[a].duration_sec)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| resolved[a].mpls_num.cmp(&resolved[b].mpls_num))
            });

            if cuts.len() == 1 {
                out.push((cuts[0], PlaylistRole::MainFeature));
            } else if cuts.len() == 2 {
                let diff = (resolved[cuts[0]].duration_sec - resolved[cuts[1]].duration_sec).abs();
                if diff >= 60.0 {
                    out.push((cuts[0], PlaylistRole::ExtendedCut));
                    out.push((cuts[1], PlaylistRole::TheatricalCut));
                } else {
                    out.push((cuts[0], PlaylistRole::MainFeature));
                    out.push((cuts[1], PlaylistRole::AlternateCut));
                }
            } else {
                let max_d = resolved[cuts[0]].duration_sec;
                let last_idx = cuts.len() - 1;
                for (pos, &idx) in cuts.iter().enumerate() {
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

            disjoint_alt.sort_by(|&a, &b| {
                resolved[b]
                    .duration_sec
                    .partial_cmp(&resolved[a].duration_sec)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| resolved[a].mpls_num.cmp(&resolved[b].mpls_num))
            });
            for idx in disjoint_alt {
                out.push((idx, PlaylistRole::AlternateCut));
            }
        }
    }

    bonus_indices.sort_by(|&a, &b| {
        resolved[b]
            .duration_sec
            .partial_cmp(&resolved[a].duration_sec)
            .unwrap_or(Ordering::Equal)
            .then_with(|| resolved[a].mpls_num.cmp(&resolved[b].mpls_num))
    });
    for idx in bonus_indices {
        out.push((idx, PlaylistRole::Bonus));
    }

    (out, vec![false; n])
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
