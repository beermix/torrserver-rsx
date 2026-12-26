use crate::error::DiscError;

pub const DVD_SECTOR_SIZE: u64 = 2048;
pub const MAX_IFO_FILE_SIZE: u64 = 4 * 1024 * 1024;

/// Inclusive sector range in the linear `VTS_XX_1..N.VOB` address space.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CellRange {
    pub first_sector: u32,
    /// Inclusive last sector (`sector_count = last_sector - first_sector + 1`).
    pub last_sector: u32,
}

impl CellRange {
    pub fn sector_count(&self) -> u64 {
        (self.last_sector as u64) - (self.first_sector as u64) + 1
    }
}

/// Parsed Program Chain from `VTS_XX_0.IFO`.
#[derive(Debug, Clone, PartialEq)]
pub struct Pgc {
    /// 1-based PGC index.
    pub number: i32,
    pub duration_sec: f64,
    pub cells: Vec<CellRange>,
}

/// Title entry from `VIDEO_TS.IFO` (`TT_SRPT`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VmgTitleInfo {
    pub title_number: u16,
    pub num_angles: u8,
    pub num_chapters: u16,
    pub vts_num: u8,
    pub vts_title_num: u8,
}

fn read_be_u16(data: &[u8], off: usize) -> Option<u16> {
    let bytes: [u8; 2] = data.get(off..off.checked_add(2)?)?.try_into().ok()?;
    Some(u16::from_be_bytes(bytes))
}

fn read_be_u32(data: &[u8], off: usize) -> Option<u32> {
    let bytes: [u8; 4] = data.get(off..off.checked_add(4)?)?.try_into().ok()?;
    Some(u32::from_be_bytes(bytes))
}

/// Video and audio language metadata parsed from fixed offsets inside `VTS_XX_0.IFO`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VtsMediaInfo {
    /// Human-readable spec such as `"576i MPEG-2"` or `"480i MPEG-2"`.
    pub video_spec: Option<String>,
    /// Deduplicated lowercase ISO-639-2 audio languages mapped from 2-letter DVD codes.
    pub audio_langs: Vec<String>,
}

/// Parses video attributes (`0x200..0x202`) and audio stream languages (`0x202..0x244`)
/// from an already-loaded `VTS_XX_0.IFO` buffer with zero extra I/O.
pub fn parse_vts_media_info(data: &[u8]) -> VtsMediaInfo {
    if data.len() < 0x204 || &data[0..12] != b"DVDVIDEO-VTS" {
        return VtsMediaInfo::default();
    }

    let vid_attr = read_be_u16(data, 0x200).unwrap_or(0);
    let codec = match (vid_attr >> 14) & 0x03 {
        0 => "MPEG-1",
        1 => "MPEG-2",
        _ => "",
    };
    let tv_standard = (vid_attr >> 12) & 0x03;
    let res_bits = (vid_attr >> 2) & 0x03;
    let resolution = match (tv_standard, res_bits) {
        (0, 0 | 1) => "480i", // NTSC 720x480 / 704x480
        (0, 2) => "240p",     // NTSC 352x240
        (1, 0 | 1) => "576i", // PAL 720x576 / 704x576
        (1, 2) => "288p",     // PAL 352x288
        _ => "",
    };
    let video_spec = match (!resolution.is_empty(), !codec.is_empty()) {
        (true, true) => Some(format!("{resolution} {codec}")),
        (true, false) => Some(resolution.to_string()),
        (false, true) => Some(codec.to_string()),
        (false, false) => None,
    };

    let mut audio_langs = Vec::new();
    let num_audio = read_be_u16(data, 0x202).unwrap_or(0).min(8) as usize;
    for i in 0..num_audio {
        let entry_off = 0x204 + i * 8;
        if entry_off + 4 > data.len() {
            break;
        }
        let lang_type = data[entry_off] & 0x0C;
        if lang_type == 0 {
            continue;
        }
        let c1 = data[entry_off + 2];
        let c2 = data[entry_off + 3];
        if c1.is_ascii_alphabetic() && c2.is_ascii_alphabetic() {
            let code2 = [c1.to_ascii_lowercase(), c2.to_ascii_lowercase()];
            if let Some(code3) = dvd_lang2_to_iso3(&code2) {
                if !audio_langs.iter().any(|l| l == code3) {
                    audio_langs.push(code3.to_string());
                }
            }
        }
    }

    VtsMediaInfo {
        video_spec,
        audio_langs,
    }
}

fn dvd_lang2_to_iso3(code: &[u8; 2]) -> Option<&'static str> {
    match code {
        b"ru" => Some("rus"),
        b"en" => Some("eng"),
        b"uk" => Some("ukr"),
        b"ja" => Some("jpn"),
        b"de" => Some("deu"),
        b"fr" => Some("fra"),
        b"es" => Some("spa"),
        b"it" => Some("ita"),
        b"pt" => Some("por"),
        b"pl" => Some("pol"),
        b"zh" => Some("zho"),
        b"ko" => Some("kor"),
        b"cs" => Some("ces"),
        b"nl" => Some("nld"),
        b"sv" => Some("swe"),
        b"no" => Some("nor"),
        b"fi" => Some("fin"),
        b"da" => Some("dan"),
        b"tr" => Some("tur"),
        b"be" => Some("bel"),
        b"el" => Some("ell"),
        b"he" => Some("heb"),
        b"ar" => Some("ara"),
        _ => None,
    }
}

/// Parses `TT_SRPT` from a DVD `VIDEO_TS.IFO` (`DVDVIDEO-VMG`) file.
pub fn parse_vmg_ifo(data: &[u8]) -> Result<Vec<VmgTitleInfo>, DiscError> {
    if data.len() < 0xC8 {
        return Err(DiscError::InvalidFormat("vmg ifo: file too short".into()));
    }
    if (data.len() as u64) > MAX_IFO_FILE_SIZE {
        return Err(DiscError::SizeLimitExceeded(format!(
            "vmg ifo: file size {} exceeds cap {}",
            data.len(),
            MAX_IFO_FILE_SIZE
        )));
    }
    if &data[0..12] != b"DVDVIDEO-VMG" {
        return Err(DiscError::InvalidFormat("vmg ifo: bad signature".into()));
    }

    let tt_srpt_sector = read_be_u32(data, 0xC4).unwrap() as usize;
    if tt_srpt_sector == 0 {
        return Ok(Vec::new());
    }
    let off = tt_srpt_sector
        .checked_mul(DVD_SECTOR_SIZE as usize)
        .ok_or_else(|| DiscError::InvalidFormat("vmg ifo: TT_SRPT offset overflow".into()))?;
    if off.checked_add(8).is_none_or(|e| e > data.len()) {
        return Err(DiscError::InvalidFormat(
            "vmg ifo: TT_SRPT out of bounds".into(),
        ));
    }

    let nr_titles = read_be_u16(data, off).unwrap() as usize;
    let last_byte = read_be_u32(data, off + 4).unwrap() as usize;
    let end = off
        .checked_add(last_byte)
        .and_then(|v| v.checked_add(1))
        .unwrap_or(data.len())
        .min(data.len());
    if nr_titles > 99 {
        return Err(DiscError::InvalidFormat(format!(
            "vmg ifo: invalid title count {nr_titles}"
        )));
    }

    let mut titles = Vec::with_capacity(nr_titles);
    for i in 0..nr_titles {
        let entry_off = off + 8 + i * 12;
        if entry_off + 12 > end {
            break;
        }
        titles.push(VmgTitleInfo {
            title_number: (i + 1) as u16,
            num_angles: data[entry_off + 1],
            num_chapters: read_be_u16(data, entry_off + 2).unwrap(),
            vts_num: data[entry_off + 6],
            vts_title_num: data[entry_off + 7],
        });
    }
    Ok(titles)
}

/// Parses `VTS_PGCIT` from a DVD `VTS_XX_0.IFO` (`DVDVIDEO-VTS`) file.
pub fn parse_vts_ifo(data: &[u8]) -> Result<Vec<Pgc>, DiscError> {
    if data.len() < 0xD0 {
        return Err(DiscError::InvalidFormat("ifo: file too short".into()));
    }
    if (data.len() as u64) > MAX_IFO_FILE_SIZE {
        return Err(DiscError::SizeLimitExceeded(format!(
            "ifo: file size {} exceeds cap {}",
            data.len(),
            MAX_IFO_FILE_SIZE
        )));
    }
    if &data[0..12] != b"DVDVIDEO-VTS" {
        return Err(DiscError::InvalidFormat("ifo: bad signature".into()));
    }

    let pgcit_sector = read_be_u32(data, 0xCC).unwrap() as usize;
    if pgcit_sector == 0 {
        return Err(DiscError::InvalidFormat("ifo: missing VTS_PGCIT".into()));
    }
    let pgcit_off = pgcit_sector
        .checked_mul(DVD_SECTOR_SIZE as usize)
        .ok_or_else(|| DiscError::InvalidFormat("ifo: VTS_PGCIT offset overflow".into()))?;
    // VTS_PGCIT 8-byte header: +0..1 nr_of_srp, +2..3 zero, +4..7 last_byte.
    if pgcit_off.checked_add(8).is_none_or(|e| e > data.len()) {
        return Err(DiscError::InvalidFormat(
            "ifo: VTS_PGCIT out of bounds".into(),
        ));
    }

    let nr_srp = read_be_u16(data, pgcit_off).unwrap() as usize;
    let last_byte = read_be_u32(data, pgcit_off + 4).unwrap() as usize;
    let pgcit_end = pgcit_off
        .checked_add(last_byte)
        .and_then(|v| v.checked_add(1))
        .unwrap_or(data.len())
        .min(data.len());
    if nr_srp == 0 || nr_srp > 500 {
        return Err(DiscError::InvalidFormat(format!(
            "ifo: invalid nr_of_srp {nr_srp}"
        )));
    }

    // 8-byte SRP records start at pgcit_off + 8.
    let srp_table_start = pgcit_off + 8;
    if srp_table_start
        .checked_add(nr_srp * 8)
        .is_none_or(|e| e > pgcit_end)
    {
        return Err(DiscError::InvalidFormat(
            "ifo: truncated VTS_PGCIT SRP table".into(),
        ));
    }

    let mut pgcs = Vec::with_capacity(nr_srp);
    for i in 0..nr_srp {
        let srp_off = srp_table_start + i * 8;
        let pgc_rel_off = read_be_u32(data, srp_off + 4).unwrap() as usize;
        let Some(pgc_off) = pgcit_off.checked_add(pgc_rel_off) else {
            continue;
        };
        if pgc_off.checked_add(0xEA).is_none_or(|e| e > pgcit_end) {
            continue;
        }

        let nr_cells = data[pgc_off + 3] as usize;
        let dur_sec = decode_bcd_duration(&data[pgc_off + 4..pgc_off + 8]);
        let cpbit_rel = read_be_u16(data, pgc_off + 0xE8).unwrap() as usize;
        if nr_cells == 0 || cpbit_rel == 0 {
            continue;
        }
        let Some(cpbit_off) = pgc_off.checked_add(cpbit_rel) else {
            continue;
        };
        if cpbit_off
            .checked_add(nr_cells * 24)
            .is_none_or(|e| e > pgcit_end)
        {
            continue;
        }

        let mut cells = Vec::with_capacity(nr_cells);
        for c in 0..nr_cells {
            let cb = &data[cpbit_off + c * 24..cpbit_off + (c + 1) * 24];
            let cat = read_be_u32(cb, 0).unwrap();
            let block_mode = (cat >> 30) & 0x03;
            let block_type = (cat >> 28) & 0x03;
            // Multi-angle block (block_type == 1): keep only Angle 0 (block_mode == 1).
            if block_type == 1 && (block_mode == 2 || block_mode == 3) {
                continue;
            }
            let first_sec = read_be_u32(cb, 8).unwrap();
            let last_sec = read_be_u32(cb, 20).unwrap();
            if last_sec < first_sec {
                continue;
            }
            cells.push(CellRange {
                first_sector: first_sec,
                last_sector: last_sec,
            });
        }
        if cells.is_empty() {
            continue;
        }
        pgcs.push(Pgc {
            number: (i + 1) as i32,
            duration_sec: dur_sec,
            cells: merge_adjacent_cells(cells),
        });
    }

    if pgcs.is_empty() {
        return Err(DiscError::InvalidFormat("ifo: no valid PGCs found".into()));
    }
    Ok(pgcs)
}

fn merge_adjacent_cells(cells: Vec<CellRange>) -> Vec<CellRange> {
    if cells.len() <= 1 {
        return cells;
    }
    let mut out = Vec::with_capacity(cells.len());
    let mut cur = cells[0];
    for c in cells.into_iter().skip(1) {
        if cur.last_sector.checked_add(1) == Some(c.first_sector) {
            cur.last_sector = c.last_sector;
        } else {
            out.push(cur);
            cur = c;
        }
    }
    out.push(cur);
    out
}

fn bcd_byte(b: u8) -> u32 {
    (((b >> 4) & 0x0F) as u32) * 10 + ((b & 0x0F) as u32)
}

fn decode_bcd_duration(b: &[u8]) -> f64 {
    let hh = bcd_byte(b[0]);
    let mm = bcd_byte(b[1]);
    let ss = bcd_byte(b[2]);
    let fps_bits = (b[3] >> 6) & 0x03;
    let ff = bcd_byte(b[3] & 0x3F);
    let fps = if fps_bits == 0x03 { 30.0 } else { 25.0 };
    ((hh * 3600 + mm * 60 + ss) as f64) + (ff as f64) / fps
}
