use crate::error::DiscError;

pub const MAX_MPLS_FILE_SIZE: u64 = 2 * 1024 * 1024; // 2 MiB safety cap
pub const MAX_PLAY_ITEMS: usize = 500;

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

    Ok(PlayList {
        version: ver.to_string(),
        play_items: items,
        chapter_marks,
        duration_sec: (total_ticks as f64) / 45_000.0,
        audio_count: max_audio,
        pg_count: max_pg,
    })
}
