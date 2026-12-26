use crate::error::DiscError;

pub const MAX_CLPI_FILE_SIZE: u64 = 4 * 1024 * 1024; // 4 MiB safety cap
pub const M2TS_PACKET_SIZE: u64 = 192;

/// Reconstructed IDR entry point from a Blu-ray CLPI `EP_map`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EPEntry {
    pub pts_45k: u64,
    /// Source Packet Number (192-byte packet index).
    pub spn: u32,
}

fn read_be_u16(data: &[u8], off: usize) -> Option<u16> {
    let bytes: [u8; 2] = data.get(off..off.checked_add(2)?)?.try_into().ok()?;
    Some(u16::from_be_bytes(bytes))
}

fn read_be_u32(data: &[u8], off: usize) -> Option<u32> {
    let bytes: [u8; 4] = data.get(off..off.checked_add(4)?)?.try_into().ok()?;
    Some(u32::from_be_bytes(bytes))
}

fn read_be_u64(data: &[u8], off: usize) -> Option<u64> {
    let bytes: [u8; 8] = data.get(off..off.checked_add(8)?)?.try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

/// Parses the primary video `EP_map` (PID `0x1011`, or first PID entry) from a
/// Blu-ray `HDMV0100` / `0200` / `0300` `.clpi` file.
pub fn parse_clpi(data: &[u8]) -> Result<Vec<EPEntry>, DiscError> {
    if data.len() < 40 {
        return Err(DiscError::InvalidFormat("clpi: file too short".into()));
    }
    if (data.len() as u64) > MAX_CLPI_FILE_SIZE {
        return Err(DiscError::SizeLimitExceeded(format!(
            "clpi: file size {} exceeds cap {}",
            data.len(),
            MAX_CLPI_FILE_SIZE
        )));
    }
    if &data[0..4] != b"HDMV" {
        return Err(DiscError::InvalidFormat("clpi: bad signature".into()));
    }
    let ver = std::str::from_utf8(&data[4..8])
        .map_err(|_| DiscError::InvalidFormat("clpi: non-ascii version".into()))?;
    if !matches!(ver, "0100" | "0200" | "0300") {
        return Err(DiscError::InvalidFormat(format!(
            "clpi: unsupported version {ver:?}"
        )));
    }

    let cpi_addr = read_be_u32(data, 16)
        .ok_or_else(|| DiscError::InvalidFormat("clpi: truncated header".into()))?
        as usize;
    if cpi_addr == 0 || cpi_addr.checked_add(6).is_none_or(|e| e > data.len()) {
        return Ok(Vec::new()); // no CPI table
    }

    let cpi_len = read_be_u32(data, cpi_addr).unwrap() as usize;
    if cpi_len == 0 {
        return Ok(Vec::new());
    }
    let cpi_end = cpi_addr
        .checked_add(4)
        .and_then(|v| v.checked_add(cpi_len))
        .ok_or_else(|| DiscError::InvalidFormat("clpi: CPI length overflow".into()))?;
    if cpi_len < 2 || cpi_end > data.len() {
        return Err(DiscError::InvalidFormat("clpi: invalid CPI length".into()));
    }
    let cpi_type = data[cpi_addr + 5] & 0x0F;
    if cpi_type != 1 {
        // 1 = EP_map
        return Ok(Vec::new());
    }

    // ep_map_start is immediately after 4B length + 12b reserved + 4b CPI_type.
    let ep_map_start = cpi_addr + 6;
    if ep_map_start.checked_add(2).is_none_or(|e| e > cpi_end) {
        return Err(DiscError::InvalidFormat(
            "clpi: truncated EP_map header".into(),
        ));
    }
    let num_pids = data[ep_map_start + 1] as usize;
    if num_pids == 0 {
        return Ok(Vec::new());
    }
    let pid_table_start = ep_map_start + 2;
    let pid_table_end = pid_table_start
        .checked_add(num_pids * 12)
        .ok_or_else(|| DiscError::InvalidFormat("clpi: PID table overflow".into()))?;
    if pid_table_end > cpi_end {
        return Err(DiscError::InvalidFormat(
            "clpi: truncated EP_map PID entries".into(),
        ));
    }

    struct PidEntry {
        num_coarse: usize,
        num_fine: usize,
        table_start: u32,
    }

    let mut chosen: Option<PidEntry> = None;
    for i in 0..num_pids {
        let base = pid_table_start + i * 12;
        let b = &data[base..base + 12];
        // 12-byte layout:
        // 16b stream_PID | 14b (10b reserved + 4b EP_stream_type) | 16b numCoarse | 18b numFine | 32b tableStart
        let pid = read_be_u16(b, 0).unwrap();
        let num_coarse =
            (((b[3] & 0x03) as usize) << 14) | ((b[4] as usize) << 6) | ((b[5] as usize) >> 2);
        let num_fine = (((b[5] & 0x03) as usize) << 16) | ((b[6] as usize) << 8) | (b[7] as usize);
        let table_start = read_be_u32(b, 8).unwrap();

        if i == 0 || pid == 0x1011 {
            chosen = Some(PidEntry {
                num_coarse,
                num_fine,
                table_start,
            });
            if pid == 0x1011 {
                break;
            }
        }
    }

    let Some(chosen) = chosen else {
        return Ok(Vec::new());
    };
    if chosen.num_coarse == 0 || chosen.num_fine == 0 {
        return Ok(Vec::new());
    }
    if chosen.num_coarse > 200_000 || chosen.num_fine > 2_000_000 {
        return Err(DiscError::InvalidFormat(
            "clpi: EP_map entry count exceeds cap".into(),
        ));
    }

    let sub_start = ep_map_start
        .checked_add(chosen.table_start as usize)
        .ok_or_else(|| DiscError::InvalidFormat("clpi: sub_start overflow".into()))?;
    if sub_start < ep_map_start || sub_start.checked_add(4).is_none_or(|e| e > cpi_end) {
        return Err(DiscError::InvalidFormat(
            "clpi: invalid EP_map_for_one_stream_PID_start_address".into(),
        ));
    }

    let fine_rel_off = read_be_u32(data, sub_start).unwrap() as usize;
    let coarse_start = sub_start + 4;
    let coarse_end = coarse_start
        .checked_add(chosen.num_coarse.checked_mul(8).ok_or_else(|| {
            DiscError::InvalidFormat("clpi: coarse size overflow".into())
        })?)
        .ok_or_else(|| DiscError::InvalidFormat("clpi: coarse_end overflow".into()))?;
    let fine_start = sub_start
        .checked_add(fine_rel_off)
        .ok_or_else(|| DiscError::InvalidFormat("clpi: fine_start overflow".into()))?;
    let fine_end = fine_start
        .checked_add(chosen.num_fine.checked_mul(4).ok_or_else(|| {
            DiscError::InvalidFormat("clpi: fine size overflow".into())
        })?)
        .ok_or_else(|| DiscError::InvalidFormat("clpi: fine_end overflow".into()))?;

    if coarse_end > cpi_end || fine_start < sub_start || fine_end > cpi_end {
        return Err(DiscError::InvalidFormat(
            "clpi: EP_map coarse/fine table out of bounds".into(),
        ));
    }

    let mut entries = Vec::with_capacity(chosen.num_fine);
    for c in 0..chosen.num_coarse {
        let w = read_be_u64(data, coarse_start + c * 8).unwrap();
        let ref_fine = ((w >> 46) & 0x3FFFF) as usize;
        let pts_coarse = ((w >> 32) & 0x3FFF) as u32;
        let spn_coarse = (w & 0xFFFF_FFFF) as u32;

        let end_fine = if c + 1 < chosen.num_coarse {
            let nw = read_be_u64(data, coarse_start + (c + 1) * 8).unwrap();
            let next_ref = ((nw >> 46) & 0x3FFFF) as usize;
            if next_ref < ref_fine {
                return Err(DiscError::InvalidFormat(format!(
                    "clpi: non-monotonic ref_fine at coarse {c} ({next_ref} < {ref_fine})"
                )));
            }
            next_ref
        } else {
            chosen.num_fine
        };

        if ref_fine >= chosen.num_fine || end_fine > chosen.num_fine {
            return Err(DiscError::InvalidFormat(format!(
                "clpi: ref_fine range [{ref_fine}, {end_fine}) out of bounds ({})",
                chosen.num_fine
            )));
        }

        for fi in ref_fine..end_fine {
            let f = read_be_u32(data, fine_start + fi * 4).unwrap();
            let pts_fine = (f >> 17) & 0x7FF;
            let spn_fine = f & 0x1FFFF;
            let pts_45k = (((pts_coarse & !1) as u64) << 18) | ((pts_fine as u64) << 8);
            let spn = (spn_coarse & !0x1FFFF) | spn_fine;
            entries.push(EPEntry { pts_45k, spn });
        }
    }

    Ok(entries)
}

/// Converts `[in_time, out_time]` (45 kHz) into an aligned `(start_byte, byte_len)`
/// slice inside a `.m2ts` file using its CLPI `EP_map`.
/// Falls back cleanly to the whole 192B-aligned file when `ep` is empty.
pub fn resolve_clip_byte_range(
    ep: &[EPEntry],
    in_time: u32,
    out_time: u32,
    file_size: u64,
) -> (u64, u64) {
    let total_packets = file_size / M2TS_PACKET_SIZE;
    if total_packets == 0 {
        return (0, 0);
    }
    if ep.is_empty() {
        return (0, total_packets * M2TS_PACKET_SIZE);
    }

    const TOL_45K: u64 = 90_000; // 2 seconds
    let in64 = in_time as u64;
    let out64 = out_time as u64;

    let mut start_pkt: u64 = if in64 <= ep[0].pts_45k.saturating_add(TOL_45K) {
        0
    } else {
        let mut best: u64 = 0;
        for e in ep {
            if e.pts_45k <= in64 && (e.spn as u64) > best {
                best = e.spn as u64;
            }
        }
        best
    };
    if start_pkt >= total_packets {
        start_pkt = 0;
    }

    let mut end_pkt = total_packets;
    let last_pts = ep[ep.len() - 1].pts_45k;
    if out64.saturating_add(TOL_45K) < last_pts {
        for e in ep {
            if e.pts_45k >= out64 {
                let epkt = e.spn as u64;
                if epkt > start_pkt && epkt < total_packets {
                    end_pkt = epkt;
                    break;
                }
            }
        }
    }

    if end_pkt <= start_pkt {
        start_pkt = 0;
        end_pkt = total_packets;
    }
    (
        start_pkt * M2TS_PACKET_SIZE,
        (end_pkt - start_pkt) * M2TS_PACKET_SIZE,
    )
}
