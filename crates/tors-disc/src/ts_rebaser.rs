use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Arc;

use crate::error::DiscError;
use crate::extent_reader::ExtentSliceReader;
use crate::fs::{FileOpener, ReaderMetrics, VirtualStreamReader, DEFAULT_STREAM_READAHEAD};
use crate::types::ClipSegment;

pub const M2TS_PACKET_LEN: usize = 192;
pub const TS_PACKET_LEN: usize = 188;
const TS_CHUNK_PACKETS: usize = 256;
const TS_MASK_33: u64 = (1u64 << 33) - 1;

/// Concatenates one or more 192-byte BDAV `.m2ts` `ClipSegment`s into a deterministic
/// 188-byte MPEG-TS stream with in-place PCR/OPCR/PTS/DTS rebasing and continuous
/// per-PID Continuity Counters.
///
/// # Invariants
/// - Strictly **<= 1** active `ExtentSliceReader` (and **<= 1** `FileReader`) at any instant.
/// - Exact `len()` known upfront (`sum((clip_byte_len / 192) * 188)`) for HTTP `Content-Length` & `Range`.
/// - Handles arbitrary non-188B-aligned `Seek` and tiny `Read` calls (1B, 7B, 188B, 1MB).
/// - Handles non-192B-aligned 2048B UDF extent boundaries transparently via `ExtentSliceReader`.
pub struct MultiClipTSReadSeeker {
    opener: Arc<dyn FileOpener>,
    segs: Vec<ClipSegment>,
    seg_out_start: Vec<u64>,
    seg_out_len: u64,
    seg_pkts: Vec<u64>,
    seg_delta_90k: Vec<i64>,

    pos: u64,
    cur_seg: Option<usize>,
    cur_sr: Option<ExtentSliceReader>,
    closed: bool,

    responsive: bool,
    readahead_bytes: u64,
    metrics: Option<Arc<ReaderMetrics>>,

    // Aligned chunk cache for arbitrary unaligned Seek / tiny Read.
    raw_buf: Vec<u8>,
    out_buf: Vec<u8>,
    buf_base: u64,
    buf_len: usize,

    // Per-PID Continuity Counter state (cleared on Seek outside cached chunk).
    cc_val: [u8; 8192],
    cc_seen: [bool; 8192],
}

impl MultiClipTSReadSeeker {
    pub fn new(opener: Arc<dyn FileOpener>, segs: Vec<ClipSegment>) -> Result<Self, DiscError> {
        if segs.is_empty() {
            return Err(DiscError::InvalidFormat("no clip segments".into()));
        }

        let mut starts = Vec::with_capacity(segs.len());
        let mut pkts = Vec::with_capacity(segs.len());
        let mut deltas = Vec::with_capacity(segs.len());
        let mut total: u64 = 0;

        for (i, s) in segs.iter().enumerate() {
            let p = s.clip_byte_len / (M2TS_PACKET_LEN as u64);
            if p == 0 {
                return Err(DiscError::InvalidFormat(format!(
                    "segment {i} has no complete 192B packets (len={})",
                    s.clip_byte_len
                )));
            }
            starts.push(total);
            pkts.push(p);
            let delta = s
                .timeline_start_90k
                .wrapping_sub((s.in_time_45k as i64) * 2);
            deltas.push(delta);
            total = total
                .checked_add(p * (TS_PACKET_LEN as u64))
                .ok_or_else(|| DiscError::InvalidFormat("TS output length overflow".into()))?;
        }

        Ok(Self {
            opener,
            segs,
            seg_out_start: starts,
            seg_out_len: total,
            seg_pkts: pkts,
            seg_delta_90k: deltas,
            pos: 0,
            cur_seg: None,
            cur_sr: None,
            closed: false,
            responsive: true,
            readahead_bytes: DEFAULT_STREAM_READAHEAD,
            metrics: None,
            raw_buf: vec![0u8; TS_CHUNK_PACKETS * M2TS_PACKET_LEN],
            out_buf: vec![0u8; TS_CHUNK_PACKETS * TS_PACKET_LEN],
            buf_base: 0,
            buf_len: 0,
            cc_val: [0u8; 8192],
            cc_seen: [false; 8192],
        })
    }

    pub fn with_responsive(mut self, responsive: bool) -> Self {
        self.responsive = responsive;
        self
    }

    pub fn with_readahead(mut self, readahead_bytes: u64) -> Self {
        self.readahead_bytes = readahead_bytes;
        self
    }

    pub fn with_metrics(mut self, metrics: Arc<ReaderMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn len(&self) -> u64 {
        self.seg_out_len
    }

    pub fn is_empty(&self) -> bool {
        self.seg_out_len == 0
    }

    fn close_cur_seg(&mut self) -> io::Result<()> {
        self.cur_seg = None;
        if let Some(mut sr) = self.cur_sr.take() {
            return sr.close();
        }
        Ok(())
    }

    fn ensure_seg(&mut self, idx: usize) -> io::Result<&mut ExtentSliceReader> {
        if self.cur_seg == Some(idx) && self.cur_sr.is_some() {
            return Ok(self.cur_sr.as_mut().expect("checked is_some"));
        }

        // Strict invariant: close previous segment reader BEFORE opening next.
        let _ = self.close_cur_seg();

        let seg = &self.segs[idx];
        let mut sr = ExtentSliceReader::new(
            Arc::clone(&self.opener),
            seg.extents.clone(),
            seg.clip_start_byte,
            self.seg_pkts[idx] * (M2TS_PACKET_LEN as u64),
        )
        .map_err(DiscError::into_io)?
        .with_responsive(self.responsive)
        .with_readahead(self.readahead_bytes);

        if let Some(m) = &self.metrics {
            sr = sr.with_metrics(Arc::clone(m));
        }

        self.cur_sr = Some(sr);
        self.cur_seg = Some(idx);
        Ok(self.cur_sr.as_mut().expect("just inserted"))
    }

    fn find_seg(&self, out_pos: u64) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.segs.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let seg_end = self.seg_out_start[mid] + self.seg_pkts[mid] * (TS_PACKET_LEN as u64);
            if seg_end <= out_pos {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo >= self.segs.len() {
            None
        } else {
            Some(lo)
        }
    }

    fn fill_chunk(&mut self, out_pos: u64) -> io::Result<bool> {
        let Some(seg_idx) = self.find_seg(out_pos) else {
            return Ok(false);
        };
        let seg_start = self.seg_out_start[seg_idx];
        let local_pkt = (out_pos - seg_start) / (TS_PACKET_LEN as u64);
        let rem_pkts = self.seg_pkts[seg_idx].saturating_sub(local_pkt);
        if rem_pkts == 0 {
            return Ok(false);
        }
        let chunk_pkts = rem_pkts.min(TS_CHUNK_PACKETS as u64) as usize;
        let raw_need = chunk_pkts * M2TS_PACKET_LEN;

        let mut raw_buf = std::mem::take(&mut self.raw_buf);
        let sr = match self.ensure_seg(seg_idx) {
            Ok(sr) => sr,
            Err(e) => {
                self.raw_buf = raw_buf;
                return Err(e);
            }
        };
        if let Err(e) = sr.seek(SeekFrom::Start(local_pkt * (M2TS_PACKET_LEN as u64))) {
            self.raw_buf = raw_buf;
            return Err(e);
        }

        // Read full raw chunk (handling partial reads across extent boundaries).
        let read_res = sr.read_exact(&mut raw_buf[..raw_need]);
        self.raw_buf = raw_buf;
        read_res?;

        let delta = self.seg_delta_90k[seg_idx];
        for i in 0..chunk_pkts {
            let src_start = i * M2TS_PACKET_LEN + 4;
            let src_end = (i + 1) * M2TS_PACKET_LEN;
            let dst_start = i * TS_PACKET_LEN;
            let dst_end = (i + 1) * TS_PACKET_LEN;
            self.out_buf[dst_start..dst_end].copy_from_slice(&self.raw_buf[src_start..src_end]);

            let mut pkt = [0u8; TS_PACKET_LEN];
            pkt.copy_from_slice(&self.out_buf[dst_start..dst_end]);
            rebase_packet(&mut pkt, delta, &mut self.cc_val, &mut self.cc_seen);
            self.out_buf[dst_start..dst_end].copy_from_slice(&pkt);
        }

        self.buf_base = seg_start + local_pkt * (TS_PACKET_LEN as u64);
        self.buf_len = chunk_pkts * TS_PACKET_LEN;
        Ok(true)
    }
}

impl Read for MultiClipTSReadSeeker {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.closed {
            return Err(DiscError::ReaderClosed.into_io());
        }
        if buf.is_empty() || self.pos >= self.seg_out_len {
            return Ok(0);
        }

        let mut total_read = 0usize;
        while total_read < buf.len() && self.pos < self.seg_out_len {
            if self.pos < self.buf_base || self.pos >= self.buf_base + (self.buf_len as u64) {
                match self.fill_chunk(self.pos) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) if total_read > 0 && e.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(e) => return Err(e),
                }
            }
            let off = (self.pos - self.buf_base) as usize;
            let avail = self.buf_len - off;
            let to_copy = (buf.len() - total_read).min(avail);
            buf[total_read..total_read + to_copy]
                .copy_from_slice(&self.out_buf[off..off + to_copy]);
            self.pos += to_copy as u64;
            total_read += to_copy;
        }
        Ok(total_read)
    }
}

impl Seek for MultiClipTSReadSeeker {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        if self.closed {
            return Err(DiscError::ReaderClosed.into_io());
        }
        let target: i128 = match pos {
            SeekFrom::Start(off) => off as i128,
            SeekFrom::Current(off) => self.pos as i128 + off as i128,
            SeekFrom::End(off) => self.seg_out_len as i128 + off as i128,
        };
        if target < 0 {
            return Err(DiscError::NegativeOffset.into_io());
        }
        let target_u64 = u64::try_from(target)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "seek offset overflow"))?;

        if target_u64 != self.pos {
            self.pos = target_u64;
            if target_u64 < self.buf_base || target_u64 >= self.buf_base + (self.buf_len as u64) {
                self.buf_len = 0;
                self.cc_seen.fill(false);
            }
        }
        Ok(self.pos)
    }
}

impl VirtualStreamReader for MultiClipTSReadSeeker {
    fn len(&self) -> u64 {
        self.seg_out_len
    }

    fn close(&mut self) -> io::Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.close_cur_seg()
    }
}

impl Drop for MultiClipTSReadSeeker {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn rebase_packet(
    pkt: &mut [u8; TS_PACKET_LEN],
    delta_90k: i64,
    cc_val: &mut [u8; 8192],
    cc_seen: &mut [bool; 8192],
) {
    if pkt[0] != 0x47 {
        return;
    }
    let pusi = (pkt[1] & 0x40) != 0;
    let pid = (((pkt[1] & 0x1F) as usize) << 8) | (pkt[2] as usize);
    let afc = (pkt[3] >> 4) & 0x03;

    // Continuity Counter (skip null packets PID 0x1FFF).
    if pid != 0x1FFF {
        if !cc_seen[pid] {
            cc_val[pid] = pkt[3] & 0x0F;
            cc_seen[pid] = true;
        } else if afc == 1 || afc == 3 {
            cc_val[pid] = (cc_val[pid] + 1) & 0x0F;
            pkt[3] = (pkt[3] & 0xF0) | cc_val[pid];
        } else {
            pkt[3] = (pkt[3] & 0xF0) | cc_val[pid];
        }
    }

    // Adaptation field: PCR and dynamic-offset OPCR.
    if afc == 2 || afc == 3 {
        let af_len = pkt[4] as usize;
        let af_end = (5 + af_len).min(TS_PACKET_LEN);
        if af_len >= 1 && af_end >= 6 {
            let flags = pkt[5];
            let mut af_off = 6usize;
            if (flags & 0x10) != 0 {
                // PCR_flag
                if af_off + 6 <= af_end {
                    rebase_pcr(&mut pkt[af_off..af_off + 6], delta_90k);
                    af_off += 6;
                }
            }
            if (flags & 0x08) != 0 {
                // OPCR_flag
                if af_off + 6 <= af_end {
                    rebase_pcr(&mut pkt[af_off..af_off + 6], delta_90k);
                }
            }
        }
    }

    // PES header: PTS / DTS.
    if !pusi || (afc != 1 && afc != 3) {
        return;
    }
    // Skip PSI PIDs (PAT, SIT, PMT/CAT).
    if pid == 0x0000 || pid == 0x001F || pid == 0x0100 || pid == 0x1FFF {
        return;
    }

    let pay_off = if afc == 3 { 5 + (pkt[4] as usize) } else { 4 };
    if pay_off + 9 > TS_PACKET_LEN {
        return;
    }
    if pkt[pay_off] != 0x00 || pkt[pay_off + 1] != 0x00 || pkt[pay_off + 2] != 0x01 {
        return;
    }
    let stream_id = pkt[pay_off + 3];
    if is_non_pes_stream_id(stream_id) {
        return;
    }
    // Verify MPEG-2 PES marker bits ('10' in top 2 bits).
    if (pkt[pay_off + 6] & 0xC0) != 0x80 {
        return;
    }

    let pts_dts_flags = (pkt[pay_off + 7] >> 6) & 0x03;
    let hdr_data_len = pkt[pay_off + 8] as usize;
    if pts_dts_flags == 0x02 && hdr_data_len >= 5 && pay_off + 14 <= TS_PACKET_LEN {
        rebase_ts(&mut pkt[pay_off + 9..pay_off + 14], delta_90k);
    } else if pts_dts_flags == 0x03 && hdr_data_len >= 10 && pay_off + 19 <= TS_PACKET_LEN {
        rebase_ts(&mut pkt[pay_off + 9..pay_off + 14], delta_90k);
        rebase_ts(&mut pkt[pay_off + 14..pay_off + 19], delta_90k);
    }
}

fn is_non_pes_stream_id(id: u8) -> bool {
    matches!(id, 0xBC | 0xBE | 0xBF | 0xF0 | 0xF1 | 0xF2 | 0xF8 | 0xFF)
}

fn rebase_pcr(b: &mut [u8], delta_90k: i64) {
    let base = ((b[0] as u64) << 25)
        | ((b[1] as u64) << 17)
        | ((b[2] as u64) << 9)
        | ((b[3] as u64) << 1)
        | ((b[4] as u64) >> 7);
    let nb = (base as i64).wrapping_add(delta_90k) as u64 & TS_MASK_33;
    b[0] = (nb >> 25) as u8;
    b[1] = (nb >> 17) as u8;
    b[2] = (nb >> 9) as u8;
    b[3] = (nb >> 1) as u8;
    b[4] = (((nb & 1) as u8) << 7) | (b[4] & 0x7F);
}

fn rebase_ts(ts: &mut [u8], delta_90k: i64) {
    // Validate MPEG-2 PTS/DTS marker bits before rewriting.
    if (ts[0] & 1) != 1 || (ts[2] & 1) != 1 || (ts[4] & 1) != 1 {
        return;
    }
    let val = (((ts[0] & 0x0E) as u64) << 29)
        | ((ts[1] as u64) << 22)
        | (((ts[2] & 0xFE) as u64) << 14)
        | ((ts[3] as u64) << 7)
        | ((ts[4] as u64) >> 1);
    let nv = (val as i64).wrapping_add(delta_90k) as u64 & TS_MASK_33;
    ts[0] = (ts[0] & 0xF0) | (((nv >> 29) as u8) & 0x0E) | 0x01;
    ts[1] = (nv >> 22) as u8;
    ts[2] = (((nv >> 14) as u8) & 0xFE) | 0x01;
    ts[3] = (nv >> 7) as u8;
    ts[4] = (((nv << 1) as u8) & 0xFE) | 0x01;
}

/// Decodes a 33-bit PCR base from a 6-byte adaptation field PCR/OPCR slice.
pub fn decode_pcr_base(b: &[u8]) -> Option<u64> {
    if b.len() < 6 {
        return None;
    }
    Some(
        ((b[0] as u64) << 25)
            | ((b[1] as u64) << 17)
            | ((b[2] as u64) << 9)
            | ((b[3] as u64) << 1)
            | ((b[4] as u64) >> 7),
    )
}

/// Decodes a 33-bit PTS/DTS timestamp from a 5-byte PES timestamp field.
pub fn decode_pts_dts(ts: &[u8]) -> Option<u64> {
    if ts.len() < 5 || (ts[0] & 1) != 1 || (ts[2] & 1) != 1 || (ts[4] & 1) != 1 {
        return None;
    }
    Some(
        (((ts[0] & 0x0E) as u64) << 29)
            | ((ts[1] as u64) << 22)
            | (((ts[2] & 0xFE) as u64) << 14)
            | ((ts[3] as u64) << 7)
            | ((ts[4] as u64) >> 1),
    )
}
