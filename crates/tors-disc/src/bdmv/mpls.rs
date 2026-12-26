use crate::error::DiscError;

pub const MAX_MPLS_FILE_SIZE: u64 = 2 * 1024 * 1024; // 2 MiB safety cap
pub const MAX_PLAY_ITEMS: usize = 500;

/// Primary video stream metadata extracted from a Blu-ray `STN_table`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VideoInfo {
    /// Video codec label, e.g. `"HEVC"`, `"AVC"`, `"VC-1"`, `"MPEG-2"`, `"MPEG-1"`, or `""`.
    pub codec: &'static str,
    /// Video resolution label, e.g. `"2160p"`, `"1080p"`, `"1080i"`, `"720p"`, `"576i"`, `"480i"`, or `""`.
    pub resolution: &'static str,
    /// Vertical pixel height (`2160`, `1080`, `720`, `576`, `480`, or `0` if unknown).
    pub height: u16,
}

impl VideoInfo {
    /// Formats a compact parameter string such as `"2160p HEVC"`, `"1080p"`, or `"HEVC"`.
    pub fn format_spec(&self) -> Option<String> {
        match (!self.resolution.is_empty(), !self.codec.is_empty()) {
            (true, true) => Some(format!("{} {}", self.resolution, self.codec)),
            (true, false) => Some(self.resolution.to_string()),
            (false, true) => Some(self.codec.to_string()),
            (false, false) => None,
        }
    }
}

/// A single clip reference in a Blu-ray MPLS PlayList (Angle 0).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlayItem {
    /// 5-char ASCII clip identifier, e.g. `"00365"`.
    pub clip_name: String,
    /// 4-char ASCII codec identifier, e.g. `"M2TS"`.
    pub codec: String,
    pub is_multi_angle: bool,
    /// 1 = non-seamless, 5 = seamless reset STC/ATC, 6 = seamless concat.
    pub conn_condition: u8,
    pub ref_stc: u8,
    /// Start timestamp in 45 kHz ticks.
    pub in_time_45k: u32,
    /// End timestamp in 45 kHz ticks.
    pub out_time_45k: u32,
    pub num_angles: u8,
    pub num_prim_video: u8,
    pub num_prim_audio: u8,
    pub num_pg: u8,
    /// Primary video stream format/codec extracted from `STN_table` (when present).
    pub video_info: Option<VideoInfo>,
    /// Deduplicated lowercase ISO-639-2 audio languages extracted from `STN_table`.
    pub audio_langs: Vec<String>,
}

impl PlayItem {
    /// Returns PlayItem duration in 45 kHz ticks.
    pub fn duration_ticks(&self) -> u64 {
        if self.out_time_45k <= self.in_time_45k {
            0
        } else {
            (self.out_time_45k - self.in_time_45k) as u64
        }
    }
}

/// Parsed representation of a Blu-ray `.mpls` playlist file.
#[derive(Debug, Clone, PartialEq)]
pub struct PlayList {
    pub version: String,
    pub play_items: Vec<PlayItem>,
    pub chapter_marks: usize,
    pub duration_sec: f64,
    pub audio_count: usize,
    pub pg_count: usize,
    /// Primary video stream info (taken from the longest `PlayItem` that exposes one).
    pub video_info: Option<VideoInfo>,
    /// Deduplicated audio languages across all `PlayItem`s, prioritized by longest item.
    pub audio_langs: Vec<String>,
}

fn read_be_u16(data: &[u8], off: usize) -> Option<u16> {
    let bytes: [u8; 2] = data.get(off..off.checked_add(2)?)?.try_into().ok()?;
    Some(u16::from_be_bytes(bytes))
}

fn read_be_u32(data: &[u8], off: usize) -> Option<u32> {
    let bytes: [u8; 4] = data.get(off..off.checked_add(4)?)?.try_into().ok()?;
    Some(u32::from_be_bytes(bytes))
}

/// Parses a Blu-ray `MPLS0100` / `0200` / `0300` file from raw bytes.
pub fn parse_mpls(data: &[u8]) -> Result<PlayList, DiscError> {
    if data.len() < 40 {
        return Err(DiscError::InvalidFormat("mpls: file too short".into()));
    }
    if (data.len() as u64) > MAX_MPLS_FILE_SIZE {
        return Err(DiscError::SizeLimitExceeded(format!(
            "mpls: file size {} exceeds cap {}",
            data.len(),
            MAX_MPLS_FILE_SIZE
        )));
    }
    if &data[0..4] != b"MPLS" {
        return Err(DiscError::InvalidFormat("mpls: bad signature".into()));
    }
    let ver = std::str::from_utf8(&data[4..8])
        .map_err(|_| DiscError::InvalidFormat("mpls: non-ascii version".into()))?;
    if !matches!(ver, "0100" | "0200" | "0300") {
        return Err(DiscError::InvalidFormat(format!(
            "mpls: unsupported version {ver:?}"
        )));
    }

    let pl_addr = read_be_u32(data, 8)
        .ok_or_else(|| DiscError::InvalidFormat("mpls: truncated header".into()))?
        as usize;
    let mark_addr = read_be_u32(data, 12)
        .ok_or_else(|| DiscError::InvalidFormat("mpls: truncated header".into()))?
        as usize;

    if pl_addr < 40 || pl_addr.checked_add(10).is_none_or(|e| e > data.len()) {
        return Err(DiscError::InvalidFormat(
            "mpls: invalid PlayList_start_address".into(),
        ));
    }

    let pl_len = read_be_u32(data, pl_addr)
        .ok_or_else(|| DiscError::InvalidFormat("mpls: truncated PlayList length".into()))?
        as usize;
    let pl_end = pl_addr
        .checked_add(4)
        .and_then(|v| v.checked_add(pl_len))
        .ok_or_else(|| DiscError::InvalidFormat("mpls: PlayList length overflow".into()))?;
    if pl_len < 6 || pl_end > data.len() {
        return Err(DiscError::InvalidFormat(
            "mpls: invalid PlayList length".into(),
        ));
    }

    let num_play_items = read_be_u16(data, pl_addr + 6)
        .ok_or_else(|| DiscError::InvalidFormat("mpls: truncated PlayItem count".into()))?
        as usize;
    if num_play_items == 0 || num_play_items > MAX_PLAY_ITEMS {
        return Err(DiscError::InvalidFormat(format!(
            "mpls: invalid PlayItem count {num_play_items}"
        )));
    }

    let mut cur = pl_addr + 10;
    let mut items = Vec::with_capacity(num_play_items);
    let mut total_ticks: u64 = 0;
    let mut max_audio: usize = 0;
    let mut max_pg: usize = 0;

    for i in 0..num_play_items {
        if cur.checked_add(2).is_none_or(|e| e > pl_end) {
            return Err(DiscError::InvalidFormat(format!(
                "mpls: truncated PlayItem {i} length"
            )));
        }
        let item_len = read_be_u16(data, cur).unwrap() as usize;
        let item_start = cur + 2;
        let next_off = item_start
            .checked_add(item_len)
            .ok_or_else(|| DiscError::InvalidFormat(format!("mpls: PlayItem {i} overflow")))?;
        if item_len < 32 || next_off > pl_end {
            return Err(DiscError::InvalidFormat(format!(
                "mpls: invalid PlayItem {i} length {item_len}"
            )));
        }

        let clip_name = String::from_utf8_lossy(&data[item_start..item_start + 5]).into_owned();
        let codec = String::from_utf8_lossy(&data[item_start + 5..item_start + 9]).into_owned();
        let flags = read_be_u16(data, item_start + 9).unwrap();
        let is_multi_angle = ((flags >> 4) & 1) != 0;
        let conn_condition = (flags & 0x0F) as u8;
        let ref_stc = data[item_start + 11];
        let in_time = read_be_u32(data, item_start + 12).unwrap();
        let out_time = read_be_u32(data, item_start + 16).unwrap();
        if out_time <= in_time {
            return Err(DiscError::InvalidFormat(format!(
                "mpls: PlayItem {i} invalid time range [{in_time}, {out_time}]"
            )));
        }

        // After IN_time/OUT_time: UO_mask (8B) + random_access/reserved (1B) + still_mode (1B) + still_time (2B) = 12B.
        let mut off = item_start + 32;
        let mut num_angles: u8 = 1;
        if is_multi_angle {
            if off.checked_add(2).is_none_or(|e| e > next_off) {
                return Err(DiscError::InvalidFormat(format!(
                    "mpls: PlayItem {i} truncated multi-angle header"
                )));
            }
            num_angles = data[off];
            if num_angles < 1 {
                return Err(DiscError::InvalidFormat(format!(
                    "mpls: PlayItem {i} invalid number_of_angles {num_angles}"
                )));
            }
            off += 2;
            let skip = (num_angles as usize - 1) * 10;
            if off.checked_add(skip).is_none_or(|e| e > next_off) {
                return Err(DiscError::InvalidFormat(format!(
                    "mpls: PlayItem {i} truncated multi-angle entries"
                )));
            }
            // Always use Angle 0.
            off += skip;
        }

        let mut num_video: u8 = 0;
        let mut num_audio: u8 = 0;
        let mut num_pg: u8 = 0;
        let mut video_info: Option<VideoInfo> = None;
        let mut audio_langs: Vec<String> = Vec::new();
        // Optional STN_table: +0..1 len, +2..3 reserved, +4 numPrimVideo, +5 numPrimAudio, +6 numPG.
        if off.checked_add(7).is_some_and(|e| e <= next_off) {
            let stn_len = read_be_u16(data, off).unwrap() as usize;
            if stn_len >= 5
                && off
                    .checked_add(2)
                    .and_then(|v| v.checked_add(stn_len))
                    .is_some_and(|e| e <= next_off)
            {
                num_video = data[off + 4];
                num_audio = data[off + 5];
                num_pg = data[off + 6];

                // Full STN_table entries start after:
                // 2B length + 2B reserved + 8B stream counts + 4B reserved = 16B.
                let stn_end = off + 2 + stn_len;
                if stn_len >= 14 && off.checked_add(16).is_some_and(|p| p <= stn_end) {
                    let (vi, langs) = parse_stn_entries(&data[off + 16..stn_end], num_video, num_audio);
                    video_info = vi;
                    audio_langs = langs;
                }
            }
        }

        let pi = PlayItem {
            clip_name,
            codec,
            is_multi_angle,
            conn_condition,
            ref_stc,
            in_time_45k: in_time,
            out_time_45k: out_time,
            num_angles,
            num_prim_video: num_video,
            num_prim_audio: num_audio,
            num_pg,
            video_info,
            audio_langs,
        };
        total_ticks = total_ticks.saturating_add(pi.duration_ticks());
        max_audio = max_audio.max(num_audio as usize);
        max_pg = max_pg.max(num_pg as usize);
        items.push(pi);
        cur = next_off;
    }

    let mut chapter_marks: usize = 0;
    if mark_addr > 0 && mark_addr.checked_add(6).is_some_and(|e| e <= data.len()) {
        let m_len = read_be_u32(data, mark_addr).unwrap() as usize;
        if let Some(m_end) = mark_addr.checked_add(4).and_then(|v| v.checked_add(m_len)) {
            if m_len >= 2 && m_end <= data.len() {
                let num_marks = read_be_u16(data, mark_addr + 4).unwrap() as usize;
                let mut off = mark_addr + 6;
                for _ in 0..num_marks {
                    if off.checked_add(14).is_none_or(|e| e > m_end) {
                        break;
                    }
                    if data[off + 1] == 1 {
                        // mark_type == 1 (entry-mark / chapter)
                        chapter_marks += 1;
                    }
                    off += 14;
                }
            }
        }
    }

    // Pick playlist-level video_info from the longest PlayItem with video metadata,
    // and union audio languages starting with the longest PlayItem.
    let mut order: Vec<usize> = (0..items.len()).collect();
    order.sort_by(|&a, &b| items[b].duration_ticks().cmp(&items[a].duration_ticks()));
    let video_info = order
        .iter()
        .find_map(|&idx| items[idx].video_info.clone());
    let mut audio_langs: Vec<String> = Vec::new();
    for idx in order {
        for lang in &items[idx].audio_langs {
            if !audio_langs.iter().any(|l| l == lang) {
                audio_langs.push(lang.clone());
            }
        }
    }

    Ok(PlayList {
        version: ver.to_string(),
        play_items: items,
        chapter_marks,
        duration_sec: (total_ticks as f64) / 45_000.0,
        audio_count: max_audio,
        pg_count: max_pg,
        video_info,
        audio_langs,
    })
}

/// Parses primary video and primary audio stream attribute records from a full
/// Blu-ray `STN_table` body (starting immediately after the 4-byte reserved field).
///
/// Any truncated or malformed entry stops parsing gracefully without failing the MPLS.
fn parse_stn_entries(
    body: &[u8],
    num_video: u8,
    num_audio: u8,
) -> (Option<VideoInfo>, Vec<String>) {
    let mut pos = 0usize;
    let mut video_info: Option<VideoInfo> = None;
    let mut audio_langs: Vec<String> = Vec::new();

    for _ in 0..num_video {
        let Some(attr) = read_stn_stream_attr(body, &mut pos) else {
            return (video_info, audio_langs);
        };
        if video_info.is_none() && attr.len() >= 2 {
            let coding = match attr[0] {
                0x24 => "HEVC",
                0x1B => "AVC",
                0xEA => "VC-1",
                0x02 => "MPEG-2",
                0x01 => "MPEG-1",
                _ => "",
            };
            let (resolution, height) = match (attr[1] >> 4) & 0x0F {
                8 => ("2160p", 2160),
                6 => ("1080p", 1080),
                4 => ("1080i", 1080),
                5 => ("720p", 720),
                7 => ("576p", 576),
                2 => ("576i", 576),
                3 => ("480p", 480),
                1 => ("480i", 480),
                _ => ("", 0),
            };
            if !coding.is_empty() || !resolution.is_empty() {
                video_info = Some(VideoInfo {
                    codec: coding,
                    resolution,
                    height,
                });
            }
        }
    }

    for _ in 0..num_audio {
        let Some(attr) = read_stn_stream_attr(body, &mut pos) else {
            break;
        };
        if attr.len() >= 5 {
            let lang_bytes = &attr[2..5];
            if lang_bytes.iter().all(|b| b.is_ascii_alphabetic()) {
                let lang = std::str::from_utf8(lang_bytes)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if !matches!(lang.as_str(), "und" | "zxx" | "mis" | "")
                    && !audio_langs.iter().any(|l| l == &lang)
                {
                    audio_langs.push(lang);
                }
            }
        }
    }

    (video_info, audio_langs)
}

fn read_stn_stream_attr<'a>(body: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let entry_len = *body.get(*pos)? as usize;
    let after_entry = pos.checked_add(1)?.checked_add(entry_len)?;
    if after_entry >= body.len() {
        return None;
    }
    let attr_len = body[after_entry] as usize;
    let attr_start = after_entry.checked_add(1)?;
    let attr_end = attr_start.checked_add(attr_len)?;
    if attr_end > body.len() {
        return None;
    }
    *pos = attr_end;
    Some(&body[attr_start..attr_end])
}
