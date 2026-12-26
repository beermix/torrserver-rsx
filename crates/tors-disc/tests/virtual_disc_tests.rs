use std::collections::HashMap;
use std::io::{self, Cursor, Read, Seek, SeekFrom};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use encoding_rs::UTF_16BE;
use tors_disc::bdmv::{parse_clpi, parse_mpls, resolve_clip_byte_range, EPEntry, BASE_TIMELINE_MIN_90K};
use tors_disc::dvd::{parse_vmg_ifo, parse_vts_ifo, DVD_SECTOR_SIZE};
use tors_disc::iso::udf::compute_udf_tag_checksum;
use tors_disc::iso::{IsoBlockSource, Iso9660Volume, IsoFs, UdfVolume, ISO_SECTOR_SIZE};
use tors_disc::ts_rebaser::{decode_pcr_base, decode_pts_dts, M2TS_PACKET_LEN, TS_PACKET_LEN};
use tors_disc::{
    build_file_stats, compare_strings, deserialize_disc_plan, open_virtual_reader_with_options,
    resolve_file_index, resolve_torrent, serialize_disc_plan, ByteExtent, ClipSegment, DiscError,
    DiscFs, DiscKind, ExtentSliceReader, FileOpener, FileReader, FileStat, MultiClipTSReadSeeker,
    RawFile, ReaderMetrics, StreamMode, TorrentFileSource, VirtualStreamReader, DEFAULT_STREAM_READAHEAD, ID_BASE_BDMV,
    ID_BASE_DVD, ID_BASE_ISO, ID_DISC_STRIDE,
};

// ============================================================================
// Mock TorrentFileSource & FileOpener with strict active-reader concurrency tracking
// ============================================================================

struct MemTorrent {
    files: Vec<RawFile>,
    data: HashMap<String, Vec<u8>>,
    complete: bool,
    complete_reads: AtomicUsize,
    uncached_reads: AtomicUsize,
    active_readers: Arc<AtomicUsize>,
    max_concurrent: Arc<AtomicUsize>,
    responsive_calls: Arc<AtomicUsize>,
    last_readahead: Arc<AtomicU64>,
}

impl MemTorrent {
    fn new(entries: Vec<(&str, Vec<u8>)>, complete: bool) -> Arc<Self> {
        let mut files = Vec::with_capacity(entries.len());
        let mut data = HashMap::with_capacity(entries.len());
        for (p, bytes) in entries {
            files.push(RawFile::new(p, bytes.len() as i64));
            data.insert(p.to_string(), bytes);
        }
        Arc::new(Self {
            files,
            data,
            complete,
            complete_reads: AtomicUsize::new(0),
            uncached_reads: AtomicUsize::new(0),
            active_readers: Arc::new(AtomicUsize::new(0)),
            max_concurrent: Arc::new(AtomicUsize::new(0)),
            responsive_calls: Arc::new(AtomicUsize::new(0)),
            last_readahead: Arc::new(AtomicU64::new(0)),
        })
    }

    fn max_concurrent_readers(&self) -> usize {
        self.max_concurrent.load(Ordering::SeqCst)
    }

    fn active_readers(&self) -> usize {
        self.active_readers.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TorrentFileSource for MemTorrent {
    fn files(&self) -> Vec<RawFile> {
        self.files.clone()
    }

    fn is_piece_complete(&self, file_path: &str, offset: u64, len: u64) -> bool {
        if !self.complete {
            return false;
        }
        self.data
            .get(file_path)
            .is_some_and(|b| offset.saturating_add(len) <= b.len() as u64)
    }

    fn read_complete_range(
        &self,
        file_path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, DiscError> {
        self.complete_reads.fetch_add(1, Ordering::SeqCst);
        let b = self
            .data
            .get(file_path)
            .ok_or_else(|| DiscError::NotFound(file_path.to_string()))?;
        let start = offset as usize;
        let end = start + len;
        if end > b.len() {
            return Err(DiscError::InvalidFormat("range out of bounds".into()));
        }
        Ok(b[start..end].to_vec())
    }

    async fn read_range(
        &self,
        file_path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, DiscError> {
        self.uncached_reads.fetch_add(1, Ordering::SeqCst);
        let b = self
            .data
            .get(file_path)
            .ok_or_else(|| DiscError::NotFound(file_path.to_string()))?;
        let start = offset as usize;
        let end = start + len;
        if end > b.len() {
            return Err(DiscError::InvalidFormat("range out of bounds".into()));
        }
        Ok(b[start..end].to_vec())
    }
}

struct TrackedMemReader {
    cursor: Cursor<Vec<u8>>,
    closed: AtomicBool,
    active: Arc<AtomicUsize>,
    responsive_calls: Arc<AtomicUsize>,
    last_readahead: Arc<AtomicU64>,
}

impl Read for TrackedMemReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.cursor.read(buf)
    }
}

impl Seek for TrackedMemReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.cursor.seek(pos)
    }
}

impl FileReader for TrackedMemReader {
    fn set_readahead(&mut self, bytes: u64) {
        self.last_readahead.store(bytes, Ordering::SeqCst);
    }

    fn set_responsive(&mut self) {
        self.responsive_calls.fetch_add(1, Ordering::SeqCst);
    }

    fn close(&mut self) -> io::Result<()> {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

impl Drop for TrackedMemReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl FileOpener for MemTorrent {
    fn open_file(&self, file_path: &str) -> io::Result<Box<dyn FileReader>> {
        let bytes = self
            .data
            .get(file_path)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, file_path))?
            .clone();
        let cur = self.active_readers.fetch_add(1, Ordering::SeqCst) + 1;
        let mut prev = self.max_concurrent.load(Ordering::SeqCst);
        while cur > prev {
            match self.max_concurrent.compare_exchange(
                prev,
                cur,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(a) => prev = a,
            }
        }
        Ok(Box::new(TrackedMemReader {
            cursor: Cursor::new(bytes),
            closed: AtomicBool::new(false),
            active: Arc::clone(&self.active_readers),
            responsive_calls: Arc::clone(&self.responsive_calls),
            last_readahead: Arc::clone(&self.last_readahead),
        }))
    }
}

// ============================================================================
// Synthetic Binary Builders: MPLS, CLPI, 192B M2TS, DVD IFO, ISO9660, UDF
// ============================================================================

struct MplsItemSpec<'a> {
    clip: &'a str,
    in_45k: u32,
    out_45k: u32,
    conn_cond: u8,
    extra_angles: &'a [&'a str],
    audio_count: u8,
    pg_count: u8,
}

fn build_mpls(items: &[MplsItemSpec<'_>], chapter_marks: usize) -> Vec<u8> {
    let mut playlist_body = Vec::new();
    playlist_body.extend_from_slice(&[0u8; 2]); // reserved
    playlist_body.extend_from_slice(&(items.len() as u16).to_be_bytes());
    playlist_body.extend_from_slice(&0u16.to_be_bytes()); // subpaths

    for it in items {
        let mut item_bytes = Vec::new();
        assert_eq!(it.clip.len(), 5);
        item_bytes.extend_from_slice(it.clip.as_bytes());
        item_bytes.extend_from_slice(b"M2TS");
        let is_multi_angle = !it.extra_angles.is_empty();
        let flags: u16 = ((is_multi_angle as u16) << 4) | ((it.conn_cond as u16) & 0x0F);
        item_bytes.extend_from_slice(&flags.to_be_bytes());
        item_bytes.push(0); // ref_stc
        item_bytes.extend_from_slice(&it.in_45k.to_be_bytes());
        item_bytes.extend_from_slice(&it.out_45k.to_be_bytes());
        item_bytes.extend_from_slice(&[0u8; 8]); // UO_mask
        item_bytes.extend_from_slice(&[0u8; 4]); // random_access + still_mode + still_time

        if is_multi_angle {
            let num_angles = (1 + it.extra_angles.len()) as u8;
            item_bytes.push(num_angles);
            item_bytes.push(0); // flags
            for ang in it.extra_angles {
                assert_eq!(ang.len(), 5);
                item_bytes.extend_from_slice(ang.as_bytes());
                item_bytes.extend_from_slice(b"M2TS");
                item_bytes.push(0); // ref_stc
            }
        }

        // STN_table: +0..1 len (5), +2..3 reserved, +4 numVideo(1), +5 numAudio, +6 numPG
        item_bytes.extend_from_slice(&5u16.to_be_bytes());
        item_bytes.extend_from_slice(&0u16.to_be_bytes());
        item_bytes.push(1);
        item_bytes.push(it.audio_count);
        item_bytes.push(it.pg_count);

        playlist_body.extend_from_slice(&(item_bytes.len() as u16).to_be_bytes());
        playlist_body.extend_from_slice(&item_bytes);
    }

    let mut marks_body = Vec::new();
    marks_body.extend_from_slice(&(chapter_marks as u16).to_be_bytes());
    for i in 0..chapter_marks {
        let mut m = [0u8; 14];
        m[0] = i as u8;
        m[1] = 1; // entry-mark (chapter)
        marks_body.extend_from_slice(&m);
    }

    let pl_addr: u32 = 40;
    let mark_addr: u32 = pl_addr + 4 + (playlist_body.len() as u32);

    let mut out = vec![0u8; 40];
    out[0..4].copy_from_slice(b"MPLS");
    out[4..8].copy_from_slice(b"0200");
    out[8..12].copy_from_slice(&pl_addr.to_be_bytes());
    out[12..16].copy_from_slice(&mark_addr.to_be_bytes());

    out.extend_from_slice(&(playlist_body.len() as u32).to_be_bytes());
    out.extend_from_slice(&playlist_body);
    out.extend_from_slice(&(marks_body.len() as u32).to_be_bytes());
    out.extend_from_slice(&marks_body);
    out
}

fn build_clpi(entries: &[(u64, u32)]) -> Vec<u8> {
    // Build a single coarse entry covering all fine entries (valid when pts_coarse matches)
    // or one coarse entry per EPEntry to support arbitrary PTS/SPN ranges!
    let num_coarse = entries.len();
    let num_fine = entries.len();

    let mut sub = Vec::new();
    let fine_rel_off: u32 = 4 + (num_coarse as u32) * 8;
    sub.extend_from_slice(&fine_rel_off.to_be_bytes());

    for (i, &(pts_45k, spn)) in entries.iter().enumerate() {
        let ref_fine = i as u64;
        let pts_coarse = ((pts_45k >> 18) & 0x3FFF) as u64;
        let spn_coarse = (spn & !0x1FFFF) as u64;
        let w: u64 = (ref_fine << 46) | (pts_coarse << 32) | spn_coarse;
        sub.extend_from_slice(&w.to_be_bytes());
    }
    for &(pts_45k, spn) in entries {
        let pts_fine = ((pts_45k >> 8) & 0x7FF) as u32;
        let spn_fine = spn & 0x1FFFF;
        let f: u32 = (pts_fine << 17) | spn_fine;
        sub.extend_from_slice(&f.to_be_bytes());
    }

    // EP_map layout: 2B header + 12B PID entry + sub
    let mut ep_map = Vec::new();
    ep_map.push(0); // reserved
    ep_map.push(1); // num_pids = 1
    let table_start: u32 = 2 + 12;
    let mut pid_entry = [0u8; 12];
    pid_entry[0..2].copy_from_slice(&0x1011u16.to_be_bytes());
    // 14b skip + 16b num_coarse + 18b num_fine
    pid_entry[3] = ((num_coarse >> 14) & 0x03) as u8;
    pid_entry[4] = ((num_coarse >> 6) & 0xFF) as u8;
    pid_entry[5] = (((num_coarse & 0x3F) << 2) | ((num_fine >> 16) & 0x03)) as u8;
    pid_entry[6] = ((num_fine >> 8) & 0xFF) as u8;
    pid_entry[7] = (num_fine & 0xFF) as u8;
    pid_entry[8..12].copy_from_slice(&table_start.to_be_bytes());
    ep_map.extend_from_slice(&pid_entry);
    ep_map.extend_from_slice(&sub);

    let cpi_addr: u32 = 40;
    let cpi_len: u32 = 2 + (ep_map.len() as u32);
    let mut out = vec![0u8; 40];
    out[0..4].copy_from_slice(b"HDMV");
    out[4..8].copy_from_slice(b"0200");
    out[16..20].copy_from_slice(&cpi_addr.to_be_bytes());
    out.extend_from_slice(&cpi_len.to_be_bytes());
    out.push(0); // reserved
    out.push(1); // CPI_type = 1 (EP_map)
    out.extend_from_slice(&ep_map);
    out
}

fn encode_pcr(base_90k: u64) -> [u8; 6] {
    let nb = base_90k & ((1u64 << 33) - 1);
    [
        (nb >> 25) as u8,
        (nb >> 17) as u8,
        (nb >> 9) as u8,
        (nb >> 1) as u8,
        (((nb & 1) as u8) << 7) | 0x7E,
        0x00,
    ]
}

fn encode_pts_dts(prefix_nibble: u8, val_90k: u64) -> [u8; 5] {
    let nv = val_90k & ((1u64 << 33) - 1);
    [
        (prefix_nibble << 4) | (((nv >> 29) as u8) & 0x0E) | 0x01,
        (nv >> 22) as u8,
        (((nv >> 14) as u8) & 0xFE) | 0x01,
        (nv >> 7) as u8,
        (((nv << 1) as u8) & 0xFE) | 0x01,
    ]
}

/// Builds a 192-byte BDAV packet wrapping a 188-byte TS packet.
fn build_m2ts_packet(
    pid: u16,
    pusi: bool,
    cc: u8,
    pcr: Option<u64>,
    opcr: Option<u64>,
    pes: Option<(u8, Option<u64>, Option<u64>, bool)>, // (stream_id, pts, dts, valid_mpeg2_marker)
    payload_fill: u8,
) -> [u8; M2TS_PACKET_LEN] {
    let mut raw = [0u8; M2TS_PACKET_LEN];
    let pkt = &mut raw[4..];
    pkt[0] = 0x47;
    pkt[1] = ((pusi as u8) << 6) | (((pid >> 8) as u8) & 0x1F);
    pkt[2] = (pid & 0xFF) as u8;

    let has_af = pcr.is_some() || opcr.is_some();
    let has_payload = pes.is_some() || !has_af;
    let afc: u8 = match (has_af, has_payload) {
        (false, true) => 1,
        (true, false) => 2,
        (true, true) => 3,
        (false, false) => 1,
    };
    pkt[3] = (afc << 4) | (cc & 0x0F);

    let mut pay_off = 4usize;
    if has_af {
        let mut flags = 0u8;
        let mut af_bytes = Vec::new();
        if let Some(p) = pcr {
            flags |= 0x10;
            af_bytes.extend_from_slice(&encode_pcr(p));
        }
        if let Some(op) = opcr {
            flags |= 0x08;
            af_bytes.extend_from_slice(&encode_pcr(op));
        }
        let af_len = 1 + af_bytes.len();
        pkt[4] = af_len as u8;
        pkt[5] = flags;
        pkt[6..6 + af_bytes.len()].copy_from_slice(&af_bytes);
        pay_off = 5 + af_len;
    }

    if has_payload {
        pkt[pay_off..TS_PACKET_LEN].fill(payload_fill);
        if let Some((stream_id, pts, dts, mpeg2_marker)) = pes {
            pkt[pay_off] = 0x00;
            pkt[pay_off + 1] = 0x00;
            pkt[pay_off + 2] = 0x01;
            pkt[pay_off + 3] = stream_id;
            pkt[pay_off + 4] = 0x00;
            pkt[pay_off + 5] = 0x20;
            pkt[pay_off + 6] = if mpeg2_marker { 0x80 } else { 0x00 };
            match (pts, dts) {
                (Some(p), Some(d)) => {
                    pkt[pay_off + 7] = 0xC0;
                    pkt[pay_off + 8] = 10;
                    pkt[pay_off + 9..pay_off + 14].copy_from_slice(&encode_pts_dts(0x03, p));
                    pkt[pay_off + 14..pay_off + 19].copy_from_slice(&encode_pts_dts(0x01, d));
                }
                (Some(p), None) => {
                    pkt[pay_off + 7] = 0x80;
                    pkt[pay_off + 8] = 5;
                    pkt[pay_off + 9..pay_off + 14].copy_from_slice(&encode_pts_dts(0x02, p));
                }
                _ => {
                    pkt[pay_off + 7] = 0x00;
                    pkt[pay_off + 8] = 0;
                }
            }
        }
    }
    raw
}

fn to_bcd(v: u8) -> u8 {
    ((v / 10) << 4) | (v % 10)
}

struct DvdCellSpec {
    block_mode: u8,
    block_type: u8,
    first_sec: u32,
    last_sec: u32,
}

struct DvdPgcSpec {
    hours: u8,
    mins: u8,
    secs: u8,
    cells: Vec<DvdCellSpec>,
}

fn build_vts_ifo(pgcs: &[DvdPgcSpec]) -> Vec<u8> {
    let pgcit_sector: u32 = 1;
    let pgcit_off = (pgcit_sector as usize) * (DVD_SECTOR_SIZE as usize);

    // Build VTS_PGCIT body
    let srp_table_size = pgcs.len() * 8;
    let mut pgc_rel_offs = Vec::with_capacity(pgcs.len());
    let mut pgc_blobs = Vec::with_capacity(pgcs.len());
    let mut cur_rel = 8 + srp_table_size;

    for p in pgcs {
        pgc_rel_offs.push(cur_rel as u32);
        let cpbit_rel: u16 = 0xEC;
        let mut blob = vec![0u8; (cpbit_rel as usize) + p.cells.len() * 24];
        blob[2] = p.cells.len() as u8;
        blob[3] = p.cells.len() as u8;
        blob[4] = to_bcd(p.hours);
        blob[5] = to_bcd(p.mins);
        blob[6] = to_bcd(p.secs);
        blob[7] = 0xC0; // 30fps, 0 frames
        blob[0xE8..0xEA].copy_from_slice(&cpbit_rel.to_be_bytes());
        for (ci, c) in p.cells.iter().enumerate() {
            let off = (cpbit_rel as usize) + ci * 24;
            let cat: u32 = ((c.block_mode as u32) << 30) | ((c.block_type as u32) << 28);
            blob[off..off + 4].copy_from_slice(&cat.to_be_bytes());
            blob[off + 8..off + 12].copy_from_slice(&c.first_sec.to_be_bytes());
            blob[off + 20..off + 24].copy_from_slice(&c.last_sec.to_be_bytes());
        }
        cur_rel += blob.len();
        pgc_blobs.push(blob);
    }

    let last_byte = (cur_rel - 1) as u32;
    let total_size = pgcit_off + cur_rel;
    let mut out = vec![0u8; total_size];
    out[0..12].copy_from_slice(b"DVDVIDEO-VTS");
    out[0xCC..0xD0].copy_from_slice(&pgcit_sector.to_be_bytes());

    out[pgcit_off..pgcit_off + 2].copy_from_slice(&(pgcs.len() as u16).to_be_bytes());
    out[pgcit_off + 4..pgcit_off + 8].copy_from_slice(&last_byte.to_be_bytes());

    for (i, &rel) in pgc_rel_offs.iter().enumerate() {
        let srp_off = pgcit_off + 8 + i * 8;
        out[srp_off] = 0x81; // entry PGC
        out[srp_off + 4..srp_off + 8].copy_from_slice(&rel.to_be_bytes());
    }
    for (rel, blob) in pgc_rel_offs.iter().zip(pgc_blobs.iter()) {
        let dst = pgcit_off + (*rel as usize);
        out[dst..dst + blob.len()].copy_from_slice(blob);
    }
    out
}

fn build_vmg_ifo(vts_nums: &[u8]) -> Vec<u8> {
    let tt_sector: u32 = 1;
    let off = (tt_sector as usize) * (DVD_SECTOR_SIZE as usize);
    let table_len = 8 + vts_nums.len() * 12;
    let mut out = vec![0u8; off + table_len];
    out[0..12].copy_from_slice(b"DVDVIDEO-VMG");
    out[0xC4..0xC8].copy_from_slice(&tt_sector.to_be_bytes());
    out[off..off + 2].copy_from_slice(&(vts_nums.len() as u16).to_be_bytes());
    out[off + 4..off + 8].copy_from_slice(&((table_len - 1) as u32).to_be_bytes());
    for (i, &vts) in vts_nums.iter().enumerate() {
        let e = off + 8 + i * 12;
        out[e + 1] = 1; // 1 angle
        out[e + 2..e + 4].copy_from_slice(&10u16.to_be_bytes()); // 10 chapters
        out[e + 6] = vts;
        out[e + 7] = 1;
    }
    out
}

// ---------- Synthetic ISO 9660 (Joliet + Rock Ridge + multi-extent 0x80) ----------

fn iso_dir_record(
    lba: u32,
    len: u32,
    flags: u8,
    file_id: &[u8],
    system_use: &[u8],
) -> Vec<u8> {
    let pad = if file_id.len() % 2 == 0 { 1 } else { 0 };
    let rec_len = 33 + file_id.len() + pad + system_use.len();
    assert!(rec_len <= 255);
    let mut r = vec![0u8; rec_len];
    r[0] = rec_len as u8;
    r[2..6].copy_from_slice(&lba.to_le_bytes());
    r[6..10].copy_from_slice(&lba.to_be_bytes());
    r[10..14].copy_from_slice(&len.to_le_bytes());
    r[14..18].copy_from_slice(&len.to_be_bytes());
    r[25] = flags;
    r[32] = file_id.len() as u8;
    r[33..33 + file_id.len()].copy_from_slice(file_id);
    let su_start = 33 + file_id.len() + pad;
    r[su_start..su_start + system_use.len()].copy_from_slice(system_use);
    r
}

fn encode_utf16be(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len() * 2);
    for u in s.encode_utf16() {
        out.extend_from_slice(&u.to_be_bytes());
    }
    out
}

/// Builds a synthetic DVD-ISO (ISO9660 + Joliet SVD + Rock Ridge NM + multi-extent 0x80 VOB).
fn build_iso9660_dvd_iso(ifo_bytes: &[u8], vob_part1: &[u8], vob_part2: &[u8]) -> Vec<u8> {
    let bs = ISO_SECTOR_SIZE as usize;
    // Layout:
    // Sec 16: PVD
    // Sec 17: Joliet SVD
    // Sec 18: Terminator
    // Sec 20: Root dir (Joliet)
    // Sec 21: VIDEO_TS dir (Joliet + Rock Ridge NM + multi-extent 0x80)
    // Sec 24..: VTS_01_0.IFO
    // Sec 30..: VTS_01_1.VOB extent 1
    // Sec 40..: VTS_01_1.VOB extent 2
    let total_sectors = 64usize;
    let mut img = vec![0u8; total_sectors * bs];

    let ifo_lba = 24u32;
    let vob_ext1_lba = 30u32;
    let vob_ext2_lba = 40u32;

    img[ifo_lba as usize * bs..ifo_lba as usize * bs + ifo_bytes.len()].copy_from_slice(ifo_bytes);
    img[vob_ext1_lba as usize * bs..vob_ext1_lba as usize * bs + vob_part1.len()]
        .copy_from_slice(vob_part1);
    img[vob_ext2_lba as usize * bs..vob_ext2_lba as usize * bs + vob_part2.len()]
        .copy_from_slice(vob_part2);

    // Build VIDEO_TS dir (sector 21)
    let mut vts_dir = Vec::new();
    vts_dir.extend_from_slice(&iso_dir_record(21, bs as u32, 0x02, &[0x00], &[]));
    vts_dir.extend_from_slice(&iso_dir_record(20, bs as u32, 0x02, &[0x01], &[]));
    // VTS_01_0.IFO with Joliet UTF-16BE + ";1"
    let ifo_id = encode_utf16be("VTS_01_0.IFO;1");
    vts_dir.extend_from_slice(&iso_dir_record(ifo_lba, ifo_bytes.len() as u32, 0x00, &ifo_id, &[]));
    // VTS_01_1.VOB split into 2 extents with flag 0x80 + Rock Ridge NM override
    let mut rr_nm = vec![b'N', b'M', 5 + 12, 1, 0];
    rr_nm.extend_from_slice(b"VTS_01_1.VOB");
    let vob_id = encode_utf16be("VTS_01_1.VOB;1");
    vts_dir.extend_from_slice(&iso_dir_record(
        vob_ext1_lba,
        vob_part1.len() as u32,
        0x80, // Multi-extent!
        &vob_id,
        &rr_nm,
    ));
    vts_dir.extend_from_slice(&iso_dir_record(
        vob_ext2_lba,
        vob_part2.len() as u32,
        0x00, // Final extent
        &vob_id,
        &rr_nm,
    ));
    img[21 * bs..21 * bs + vts_dir.len()].copy_from_slice(&vts_dir);

    // Build Root dir (sector 20)
    let mut root_dir = Vec::new();
    root_dir.extend_from_slice(&iso_dir_record(20, bs as u32, 0x02, &[0x00], &[]));
    root_dir.extend_from_slice(&iso_dir_record(20, bs as u32, 0x02, &[0x01], &[]));
    let mut rr_px = vec![b'P', b'X', 12, 1];
    rr_px.extend_from_slice(&0o040755u32.to_le_bytes());
    rr_px.extend_from_slice(&0o040755u32.to_be_bytes());
    let video_ts_id = encode_utf16be("VIDEO_TS");
    root_dir.extend_from_slice(&iso_dir_record(21, bs as u32, 0x02, &video_ts_id, &rr_px));
    img[20 * bs..20 * bs + root_dir.len()].copy_from_slice(&root_dir);

    // PVD (sector 16)
    let pvd = &mut img[16 * bs..17 * bs];
    pvd[0] = 1;
    pvd[1..6].copy_from_slice(b"CD001");
    pvd[6] = 1;
    pvd[80..84].copy_from_slice(&(total_sectors as u32).to_le_bytes());
    pvd[128..130].copy_from_slice(&(bs as u16).to_le_bytes());
    let root_rec = iso_dir_record(20, bs as u32, 0x02, &[0x00], &[]);
    pvd[156..156 + root_rec.len()].copy_from_slice(&root_rec);

    // Joliet SVD (sector 17)
    let svd = &mut img[17 * bs..18 * bs];
    svd[0] = 2;
    svd[1..6].copy_from_slice(b"CD001");
    svd[6] = 1;
    svd[88..91].copy_from_slice(&[0x25, 0x2F, 0x45]); // Joliet Level 3
    svd[128..130].copy_from_slice(&(bs as u16).to_le_bytes());
    svd[156..156 + root_rec.len()].copy_from_slice(&root_rec);

    // Terminator (sector 18)
    let term = &mut img[18 * bs..19 * bs];
    term[0] = 255;
    term[1..6].copy_from_slice(b"CD001");
    term[6] = 1;

    img
}

// ---------- Synthetic UDF 1.02 & UDF 2.50/2.60 Image Builders ----------

fn write_udf_tag(buf: &mut [u8], tag_id: u16, loc: u32) {
    buf[0..2].copy_from_slice(&tag_id.to_le_bytes());
    buf[2..4].copy_from_slice(&3u16.to_le_bytes());
    buf[12..16].copy_from_slice(&loc.to_le_bytes());
    buf[4] = compute_udf_tag_checksum(buf);
}

fn write_long_ad(dst: &mut [u8], len: u32, lbn: u32, part_ref: u16) {
    dst[0..4].copy_from_slice(&len.to_le_bytes());
    dst[4..8].copy_from_slice(&lbn.to_le_bytes());
    dst[8..10].copy_from_slice(&part_ref.to_le_bytes());
}

fn build_udf_fid(name: &str, is_dir: bool, chars_extra: u8, icb_lbn: u32, icb_part_ref: u16, utf16: bool) -> Vec<u8> {
    let mut fi = Vec::new();
    if !name.is_empty() {
        if utf16 {
            fi.push(16);
            fi.extend_from_slice(&encode_utf16be(name));
        } else {
            fi.push(8);
            fi.extend_from_slice(name.as_bytes());
        }
    }
    let raw_len = 38 + fi.len();
    let padded_len = (raw_len + 3) & !3;
    let mut buf = vec![0u8; padded_len];
    buf[16..18].copy_from_slice(&1u16.to_le_bytes());
    buf[18] = (if is_dir { 0x02 } else { 0x00 }) | chars_extra;
    buf[19] = fi.len() as u8;
    write_long_ad(&mut buf[20..36], ISO_SECTOR_SIZE as u32, icb_lbn, icb_part_ref);
    buf[38..38 + fi.len()].copy_from_slice(&fi);
    write_udf_tag(&mut buf, 257, 0);
    buf
}

fn build_udf_fe_or_efe(
    use_efe: bool,
    file_type: u8,
    ad_type: u16,
    info_len: u64,
    ad_bytes: &[u8],
    l_ea: usize,
) -> Vec<u8> {
    let bs = ISO_SECTOR_SIZE as usize;
    let mut sec = vec![0u8; bs];
    sec[27] = file_type;
    sec[34..36].copy_from_slice(&ad_type.to_le_bytes());
    sec[56..64].copy_from_slice(&info_len.to_le_bytes());
    let (tag_id, lea_off, lad_off, hdr) = if use_efe {
        (266u16, 208usize, 212usize, 216usize)
    } else {
        (261u16, 168usize, 172usize, 176usize)
    };
    sec[lea_off..lea_off + 4].copy_from_slice(&(l_ea as u32).to_le_bytes());
    sec[lad_off..lad_off + 4].copy_from_slice(&(ad_bytes.len() as u32).to_le_bytes());
    let ad_start = hdr + l_ea;
    sec[ad_start..ad_start + ad_bytes.len()].copy_from_slice(ad_bytes);
    write_udf_tag(&mut sec, tag_id, 0);
    sec
}

/// Builds a full synthetic BD-ISO UDF 2.50/2.60 image:
/// - `partition_number = 7` (deliberately != `part_ref 0` and `part_ref 1`!)
/// - Type 1 Physical Partition Map at `part_ref = 0` (`part_num = 7`)
/// - Type 2 Metadata Partition Map at `part_ref = 1` (`part_num = 7`), optionally corrupting
///   the primary `MetadataFileLocation` so `MetadataMirrorFileLocation` (+44) MUST be used!
/// - Uses `EFE` (Tag 266), inline directories (`ad_type == 3`), UTF-16BE CS0 filenames,
///   deleted/parent FIDs (`0x04`, `0x08`) that must be skipped, and a `.m2ts` file split
///   across TWO non-192B-aligned 2048B extents!
fn build_udf250_bdmv_iso(
    mpls_bytes: &[u8],
    clpi_bytes: &[u8],
    m2ts_bytes: &[u8],
    corrupt_primary_meta: bool,
) -> Vec<u8> {
    let bs = ISO_SECTOR_SIZE as usize;
    let total_sectors = 320usize;
    let mut img = vec![0u8; total_sectors * bs];

    // VRS NSR03 at sector 16
    img[16 * bs + 1..16 * bs + 6].copy_from_slice(b"NSR03");

    // Physical partition #7 starts at sector 64, length 200 sectors.
    let part_num: u16 = 7;
    let part_start: u32 = 64;

    // Metadata partition storage lives at physical LBN 10..26 (primary) & LBN 10..26 via mirror FE!
    // Primary Metadata File EFE at physical LBN 1; Mirror Metadata File EFE at physical LBN 2.
    let meta_primary_fe_lbn: u32 = 1;
    let meta_mirror_fe_lbn: u32 = 2;
    let meta_data_lbn: u32 = 10; // physical LBN 10 -> sector 74
    let meta_data_sectors: u32 = 16;

    // File payloads in Physical Partition (part_ref = 0):
    // MPLS at LBN 40, CLPI at LBN 42, M2TS split into TWO 2048B-aligned non-192B-aligned extents:
    // Extent 1: 4096 bytes at LBN 50 (4096 % 192 == 64 != 0!)
    // Extent 2: remaining bytes at LBN 60 (non-contiguous!)
    let mpls_lbn: u32 = 40;
    let clpi_lbn: u32 = 42;
    let m2ts_ext1_lbn: u32 = 50;
    let m2ts_ext1_len: usize = 4096.min(m2ts_bytes.len());
    let m2ts_ext2_lbn: u32 = 60;
    let m2ts_ext2_len: usize = m2ts_bytes.len() - m2ts_ext1_len;

    let write_phys_lbn = |img: &mut [u8], lbn: u32, data: &[u8]| {
        let off = ((part_start + lbn) as usize) * bs;
        img[off..off + data.len()].copy_from_slice(data);
    };

    write_phys_lbn(&mut img, mpls_lbn, mpls_bytes);
    write_phys_lbn(&mut img, clpi_lbn, clpi_bytes);
    write_phys_lbn(&mut img, m2ts_ext1_lbn, &m2ts_bytes[..m2ts_ext1_len]);
    if m2ts_ext2_len > 0 {
        write_phys_lbn(&mut img, m2ts_ext2_lbn, &m2ts_bytes[m2ts_ext1_len..]);
    }

    // Metadata File EFE (Short AD pointing to physical LBN 10, 16 sectors)
    let mut meta_short_ad = [0u8; 8];
    meta_short_ad[0..4].copy_from_slice(&(meta_data_sectors * (bs as u32)).to_le_bytes());
    meta_short_ad[4..8].copy_from_slice(&meta_data_lbn.to_le_bytes());
    let meta_efe = build_udf_fe_or_efe(
        true,
        250,
        0, // Short AD
        (meta_data_sectors as u64) * (bs as u64),
        &meta_short_ad,
        0,
    );
    if !corrupt_primary_meta {
        write_phys_lbn(&mut img, meta_primary_fe_lbn, &meta_efe);
    } else {
        // Corrupt primary metadata FE so mirror fallback (+44) MUST kick in!
        write_phys_lbn(&mut img, meta_primary_fe_lbn, &[0xDE, 0xAD, 0xBE, 0xEF]);
    }
    write_phys_lbn(&mut img, meta_mirror_fe_lbn, &meta_efe);

    // Now populate Metadata Partition blocks (meta LBN 0..15 -> physical LBN 10..25):
    // meta LBN 0: FSD (Tag 256) -> root_icb = (part_ref=1, lbn=1)
    // meta LBN 1: Root dir EFE (inline) -> "BDMV" (lbn=2) + deleted FID + parent FID
    // meta LBN 2: BDMV dir EFE (inline) -> "PLAYLIST" (3), "CLIPINF" (4), "STREAM" (5)
    // meta LBN 3: PLAYLIST dir EFE (inline) -> "00800.mpls" (6)
    // meta LBN 4: CLIPINF dir EFE (inline) -> "00001.clpi" (7)
    // meta LBN 5: STREAM dir EFE (inline) -> "00001.m2ts" (8)
    // meta LBN 6: 00800.mpls EFE (Long AD -> part_ref=0, mpls_lbn)
    // meta LBN 7: 00001.clpi EFE (Long AD -> part_ref=0, clpi_lbn)
    // meta LBN 8: 00001.m2ts EFE (Long AD -> 2 non-contiguous extents in part_ref=0)
    let write_meta_lbn = |img: &mut [u8], mlbn: u32, sec: &[u8]| {
        let off = ((part_start + meta_data_lbn + mlbn) as usize) * bs;
        img[off..off + sec.len()].copy_from_slice(sec);
    };

    let mut fsd = vec![0u8; bs];
    write_long_ad(&mut fsd[400..416], bs as u32, 1, 1); // root dir at (part_ref=1, lbn=1)
    write_udf_tag(&mut fsd, 256, 0);
    write_meta_lbn(&mut img, 0, &fsd);

    // Root dir (includes Parent 0x08 & Deleted 0x04 FIDs to verify skipping!)
    let mut root_fids = Vec::new();
    root_fids.extend_from_slice(&build_udf_fid("", true, 0x08, 1, 1, false)); // Parent
    root_fids.extend_from_slice(&build_udf_fid("GHOST.mpls", false, 0x04, 6, 1, false)); // Deleted
    root_fids.extend_from_slice(&build_udf_fid("BDMV", true, 0x00, 2, 1, true)); // UTF-16BE
    write_meta_lbn(
        &mut img,
        1,
        &build_udf_fe_or_efe(true, 4, 3, root_fids.len() as u64, &root_fids, 8), // L_EA = 8
    );

    let mut bdmv_fids = Vec::new();
    bdmv_fids.extend_from_slice(&build_udf_fid("PLAYLIST", true, 0, 3, 1, false));
    bdmv_fids.extend_from_slice(&build_udf_fid("CLIPINF", true, 0, 4, 1, false));
    bdmv_fids.extend_from_slice(&build_udf_fid("STREAM", true, 0, 5, 1, false));
    write_meta_lbn(
        &mut img,
        2,
        &build_udf_fe_or_efe(true, 4, 3, bdmv_fids.len() as u64, &bdmv_fids, 0),
    );

    let pl_fids = build_udf_fid("00800.mpls", false, 0, 6, 1, true);
    write_meta_lbn(
        &mut img,
        3,
        &build_udf_fe_or_efe(true, 4, 3, pl_fids.len() as u64, &pl_fids, 0),
    );

    let cl_fids = build_udf_fid("00001.clpi", false, 0, 7, 1, false);
    write_meta_lbn(
        &mut img,
        4,
        &build_udf_fe_or_efe(true, 4, 3, cl_fids.len() as u64, &cl_fids, 0),
    );

    let st_fids = build_udf_fid("00001.m2ts", false, 0, 8, 1, false);
    write_meta_lbn(
        &mut img,
        5,
        &build_udf_fe_or_efe(true, 4, 3, st_fids.len() as u64, &st_fids, 0),
    );

    let mut ad_mpls = [0u8; 16];
    write_long_ad(&mut ad_mpls, mpls_bytes.len() as u32, mpls_lbn, 0);
    write_meta_lbn(
        &mut img,
        6,
        &build_udf_fe_or_efe(true, 5, 1, mpls_bytes.len() as u64, &ad_mpls, 0),
    );

    let mut ad_clpi = [0u8; 16];
    write_long_ad(&mut ad_clpi, clpi_bytes.len() as u32, clpi_lbn, 0);
    write_meta_lbn(
        &mut img,
        7,
        &build_udf_fe_or_efe(true, 5, 1, clpi_bytes.len() as u64, &ad_clpi, 0),
    );

    let mut ad_m2ts = vec![0u8; 32];
    write_long_ad(&mut ad_m2ts[0..16], m2ts_ext1_len as u32, m2ts_ext1_lbn, 0);
    write_long_ad(&mut ad_m2ts[16..32], m2ts_ext2_len as u32, m2ts_ext2_lbn, 0);
    write_meta_lbn(
        &mut img,
        8,
        &build_udf_fe_or_efe(true, 5, 1, m2ts_bytes.len() as u64, &ad_m2ts, 0),
    );

    // VDS at sector 32..36:
    // Sec 32: Partition Descriptor (Tag 5, partition_number = 7, start = 64, len = 200)
    let pd = &mut img[32 * bs..33 * bs];
    pd[22..24].copy_from_slice(&part_num.to_le_bytes());
    pd[188..192].copy_from_slice(&part_start.to_le_bytes());
    pd[192..196].copy_from_slice(&200u32.to_le_bytes());
    write_udf_tag(pd, 5, 32);

    // Sec 33: LVD (Tag 6) with Type 1 (part_ref=0 -> part_num=7) + Type 2 Metadata (part_ref=1 -> part_num=7)
    let lvd = &mut img[33 * bs..34 * bs];
    lvd[212..216].copy_from_slice(&(bs as u32).to_le_bytes());
    write_long_ad(&mut lvd[248..264], bs as u32, 0, 1); // FSD at (part_ref=1, lbn=0)
    let map_table_len: u32 = 6 + 64;
    lvd[264..268].copy_from_slice(&map_table_len.to_le_bytes());
    lvd[268..272].copy_from_slice(&2u32.to_le_bytes()); // 2 partition maps
    // Map 0 (Type 1, 6B)
    lvd[440] = 1;
    lvd[441] = 6;
    lvd[444..446].copy_from_slice(&part_num.to_le_bytes());
    // Map 1 (Type 2 Metadata, 64B)
    let m2 = &mut lvd[446..446 + 64];
    m2[0] = 2;
    m2[1] = 64;
    m2[5..28].copy_from_slice(b"*UDF Metadata Partition");
    m2[38..40].copy_from_slice(&part_num.to_le_bytes());
    m2[40..44].copy_from_slice(&meta_primary_fe_lbn.to_le_bytes());
    m2[44..48].copy_from_slice(&meta_mirror_fe_lbn.to_le_bytes());
    write_udf_tag(lvd, 6, 33);

    // Sec 34: Terminating Descriptor (Tag 8)
    let td = &mut img[34 * bs..35 * bs];
    write_udf_tag(td, 8, 34);

    // AVDP (Tag 2) at sector 256
    let avdp = &mut img[256 * bs..257 * bs];
    avdp[16..20].copy_from_slice(&(4 * (bs as u32)).to_le_bytes());
    avdp[20..24].copy_from_slice(&32u32.to_le_bytes());
    write_udf_tag(avdp, 2, 256);

    img
}

/// Builds a synthetic UDF 1.02 DVD-ISO using `FE` (Tag 261, `L_EA@168`, `L_AD@172`) & Short ADs.
fn build_udf102_dvd_iso(ifo_bytes: &[u8], vob_bytes: &[u8]) -> Vec<u8> {
    let bs = ISO_SECTOR_SIZE as usize;
    let total_sectors = 300usize;
    let mut img = vec![0u8; total_sectors * bs];

    img[16 * bs + 1..16 * bs + 6].copy_from_slice(b"NSR02");

    let part_start: u32 = 64;
    let write_lbn = |img: &mut [u8], lbn: u32, data: &[u8]| {
        let off = ((part_start + lbn) as usize) * bs;
        img[off..off + data.len()].copy_from_slice(data);
    };

    // LBN 0: FSD -> root_icb (part_ref=0, lbn=1)
    let mut fsd = vec![0u8; bs];
    write_long_ad(&mut fsd[400..416], bs as u32, 1, 0);
    write_udf_tag(&mut fsd, 256, 0);
    write_lbn(&mut img, 0, &fsd);

    // LBN 1: Root dir FE (Tag 261, Short AD -> LBN 2)
    let root_fids = build_udf_fid("VIDEO_TS", true, 0, 3, 0, false);
    write_lbn(&mut img, 2, &root_fids);
    let mut short_ad = [0u8; 8];
    short_ad[0..4].copy_from_slice(&(root_fids.len() as u32).to_le_bytes());
    short_ad[4..8].copy_from_slice(&2u32.to_le_bytes());
    write_lbn(
        &mut img,
        1,
        &build_udf_fe_or_efe(false, 4, 0, root_fids.len() as u64, &short_ad, 4), // FE Tag 261, L_EA = 4
    );

    // LBN 3: VIDEO_TS dir FE (Tag 261, Short AD -> LBN 4)
    let mut vts_fids = Vec::new();
    vts_fids.extend_from_slice(&build_udf_fid("VTS_01_0.IFO", false, 0, 5, 0, false));
    vts_fids.extend_from_slice(&build_udf_fid("VTS_01_1.VOB", false, 0, 6, 0, false));
    write_lbn(&mut img, 4, &vts_fids);
    short_ad[0..4].copy_from_slice(&(vts_fids.len() as u32).to_le_bytes());
    short_ad[4..8].copy_from_slice(&4u32.to_le_bytes());
    write_lbn(
        &mut img,
        3,
        &build_udf_fe_or_efe(false, 4, 0, vts_fids.len() as u64, &short_ad, 0),
    );

    // LBN 10: IFO payload, LBN 20: VOB payload
    write_lbn(&mut img, 10, ifo_bytes);
    write_lbn(&mut img, 20, vob_bytes);

    short_ad[0..4].copy_from_slice(&(ifo_bytes.len() as u32).to_le_bytes());
    short_ad[4..8].copy_from_slice(&10u32.to_le_bytes());
    write_lbn(
        &mut img,
        5,
        &build_udf_fe_or_efe(false, 5, 0, ifo_bytes.len() as u64, &short_ad, 0),
    );

    short_ad[0..4].copy_from_slice(&(vob_bytes.len() as u32).to_le_bytes());
    short_ad[4..8].copy_from_slice(&20u32.to_le_bytes());
    write_lbn(
        &mut img,
        6,
        &build_udf_fe_or_efe(false, 5, 0, vob_bytes.len() as u64, &short_ad, 0),
    );

    // VDS at sector 32
    let pd = &mut img[32 * bs..33 * bs];
    pd[22..24].copy_from_slice(&0u16.to_le_bytes());
    pd[188..192].copy_from_slice(&part_start.to_le_bytes());
    pd[192..196].copy_from_slice(&200u32.to_le_bytes());
    write_udf_tag(pd, 5, 32);

    let lvd = &mut img[33 * bs..34 * bs];
    lvd[212..216].copy_from_slice(&(bs as u32).to_le_bytes());
    write_long_ad(&mut lvd[248..264], bs as u32, 0, 0);
    lvd[264..268].copy_from_slice(&6u32.to_le_bytes());
    lvd[268..272].copy_from_slice(&1u32.to_le_bytes());
    lvd[440] = 1;
    lvd[441] = 6;
    lvd[444..446].copy_from_slice(&0u16.to_le_bytes());
    write_udf_tag(lvd, 6, 33);

    let td = &mut img[34 * bs..35 * bs];
    write_udf_tag(td, 8, 34);

    // Put AVDP at N-1 (last sector = 299) to test AVDP fallback from sector 256!
    let avdp = &mut img[(total_sectors - 1) * bs..total_sectors * bs];
    avdp[16..20].copy_from_slice(&(4 * (bs as u32)).to_le_bytes());
    avdp[20..24].copy_from_slice(&32u32.to_le_bytes());
    write_udf_tag(avdp, 2, (total_sectors - 1) as u32);

    img
}

// ============================================================================
// Scenario 1: Single-m2ts BDMV (StreamMode::Direct) + external .srt/.mka
// ============================================================================

#[tokio::test]
async fn scenario_01_single_m2ts_bdmv_direct() {
    let m2ts: Vec<u8> = (0..100)
        .flat_map(|i| {
            build_m2ts_packet(
                0x1011,
                true,
                (i % 16) as u8,
                Some(90_000 + i * 3000),
                None,
                Some((0xE0, Some(90_000 + i * 3000), None, true)),
                0xAA,
            )
        })
        .collect();
    let mpls = build_mpls(
        &[MplsItemSpec {
            clip: "00001",
            in_45k: 45_000,
            out_45k: 45_000 + 45_000 * 5400, // 90m
            conn_cond: 1,
            extra_angles: &[],
            audio_count: 3,
            pg_count: 2,
        }],
        12,
    );
    let clpi = build_clpi(&[(45_000, 0), (45_000 + 45_000 * 5400, 99)]);

    let tor = MemTorrent::new(
        vec![
            ("BDMV/PLAYLIST/00800.mpls", mpls),
            ("BDMV/CLIPINF/00001.clpi", clpi),
            ("BDMV/STREAM/00001.m2ts", m2ts.clone()),
            ("CERTIFICATE/id.bdmv", vec![1, 2, 3]),
            ("Movie.rus.srt", b"1\n00:00:01,000 --> 00:00:02,000\nHi\n".to_vec()),
            ("Movie.rus.mka", vec![0x1A, 0x45, 0xDF, 0xA3]),
        ],
        true,
    );

    let plan = resolve_torrent("deadbeef", tor.clone())
        .await
        .unwrap()
        .expect("expected BDMV plan");
    assert_eq!(plan.kind, DiscKind::Bdmv);
    assert!(!plan.screen_pass);
    assert_eq!(plan.entries.len(), 1);

    let entry = &plan.entries[0];
    assert_eq!(entry.id, ID_BASE_BDMV + 800);
    assert_eq!(entry.mode, StreamMode::Direct);
    assert_eq!(entry.length, m2ts.len() as i64);
    assert!(entry.path.ends_with(".m2ts"));
    assert!(entry.path.contains("1h 30m"));
    assert_eq!(tor.uncached_reads.load(Ordering::SeqCst), 0); // used complete fast-path!

    // External .srt and .mka remain visible and keep stable 1-based IDs regardless of show_raw.
    let stats_hidden = build_file_stats(&tor.files(), Some(&plan), false);
    let stats_raw = build_file_stats(&tor.files(), Some(&plan), true);
    assert_eq!(stats_hidden.len(), 3); // 1 virtual + .mka + .srt
    assert_eq!(stats_raw.len(), 7); // 1 virtual + 6 raw files

    let srt_hidden = stats_hidden.iter().find(|s| s.path == "Movie.rus.srt").unwrap();
    let srt_raw = stats_raw.iter().find(|s| s.path == "Movie.rus.srt").unwrap();
    assert_eq!(srt_hidden.id, srt_raw.id);

    // Stream via Direct reader and verify exact bytes.
    let metrics = Arc::new(ReaderMetrics::new());
    let mut reader = open_virtual_reader_with_options(
        tor.clone(),
        entry,
        true,
        DEFAULT_STREAM_READAHEAD,
        Some(metrics.clone()),
    )
    .unwrap();
    assert_eq!(reader.len(), m2ts.len() as u64);
    let mut got = Vec::new();
    reader.read_to_end(&mut got).unwrap();
    assert_eq!(got, m2ts);
    reader.close().unwrap();
    assert_eq!(metrics.max_concurrent(), 1);
    assert_eq!(tor.max_concurrent_readers(), 1);
    assert_eq!(tor.active_readers(), 0);
}

// ============================================================================
// Scenario 2 & 12: Seamless branching 2-cut & 3-cut + PCR/OPCR/PTS/DTS rebase
// + 100 random Seek offsets + non-192B-aligned 2048B extents + <= 1 reader
// ============================================================================

#[tokio::test]
async fn scenario_02_seamless_branching_and_100_random_seeks() {
    // Clip 00001: 40 packets, in_time=45_000 (1s), contains DTS slightly BEFORE in_time (0.5s) to test underflow guard!
    // Clip 00002: 40 packets, in_time=900_000 (20s)
    // Clip 00003: 40 packets, in_time=180_000 (4s)
    let make_clip = |start_pts_90k: u64, step_90k: u64, marker: u8| -> Vec<u8> {
        let mut out = Vec::with_capacity(40 * M2TS_PACKET_LEN);
        for i in 0..40u64 {
            let t = start_pts_90k + i * step_90k;
            match i % 6 {
                0 => {
                    // Video packet with PCR + OPCR (dynamic offset!) + PTS + DTS
                    out.extend_from_slice(&build_m2ts_packet(
                        0x1011,
                        true,
                        (i % 16) as u8,
                        Some(t),
                        Some(t.saturating_sub(100)),
                        Some((0xE0, Some(t + 3000), Some(t.saturating_sub(45_000)), true)),
                        marker,
                    ));
                }
                1 => {
                    // OPCR-only (no PCR flag!) adaptation field + PTS-only audio PES
                    out.extend_from_slice(&build_m2ts_packet(
                        0x1100,
                        true,
                        (i % 16) as u8,
                        None,
                        Some(t),
                        Some((0xC0, Some(t + 1500), None, true)),
                        marker ^ 0x11,
                    ));
                }
                2 => {
                    // PSI PAT (PID 0x0000) — must NOT be PES-rebased even if payload starts with 00 00 01!
                    out.extend_from_slice(&build_m2ts_packet(
                        0x0000,
                        true,
                        (i % 16) as u8,
                        None,
                        None,
                        Some((0xE0, Some(12345), None, true)),
                        0x55,
                    ));
                }
                3 => {
                    // Non-PES stream_id 0xBE (padding stream) — must NOT be modified
                    out.extend_from_slice(&build_m2ts_packet(
                        0x1011,
                        true,
                        (i % 16) as u8,
                        None,
                        None,
                        Some((0xBE, Some(77777), None, true)),
                        marker,
                    ));
                }
                4 => {
                    // Invalid MPEG-2 PES marker bits (0x00 != 0x80) — must NOT be modified
                    out.extend_from_slice(&build_m2ts_packet(
                        0x1011,
                        true,
                        (i % 16) as u8,
                        None,
                        None,
                        Some((0xE0, Some(88888), None, false)),
                        marker,
                    ));
                }
                _ => {
                    // Continuation payload packet (pusi = false)
                    out.extend_from_slice(&build_m2ts_packet(
                        0x1011,
                        false,
                        (i % 16) as u8,
                        None,
                        None,
                        None,
                        marker,
                    ));
                }
            }
        }
        out
    };

    // Clip 1 starts at 45kHz = 45_000 (90kHz = 90_000), duration 30m (81_000_000 ticks @ 45kHz)
    let c1 = make_clip(90_000, 90_000, 0xA1);
    let c2 = make_clip(1_800_000, 90_000, 0xB2);
    let c3 = make_clip(360_000, 90_000, 0xC3);

    // Theatrical Cut (2 cuts: 00001 + 00003) & Extended Cut (3 cuts: 00001 + 00002 + 00003)
    let theatrical = build_mpls(
        &[
            MplsItemSpec {
                clip: "00001",
                in_45k: 45_000,
                out_45k: 45_000 + 45_000 * 3000,
                conn_cond: 1,
                extra_angles: &[],
                audio_count: 2,
                pg_count: 1,
            },
            MplsItemSpec {
                clip: "00003",
                in_45k: 180_000,
                out_45k: 180_000 + 45_000 * 3000,
                conn_cond: 5,
                extra_angles: &[],
                audio_count: 2,
                pg_count: 1,
            },
        ],
        10,
    );
    let extended = build_mpls(
        &[
            MplsItemSpec {
                clip: "00001",
                in_45k: 45_000,
                out_45k: 45_000 + 45_000 * 3000,
                conn_cond: 1,
                extra_angles: &[],
                audio_count: 2,
                pg_count: 1,
            },
            MplsItemSpec {
                clip: "00002",
                in_45k: 900_000,
                out_45k: 900_000 + 45_000 * 600,
                conn_cond: 5,
                extra_angles: &[],
                audio_count: 2,
                pg_count: 1,
            },
            MplsItemSpec {
                clip: "00003",
                in_45k: 180_000,
                out_45k: 180_000 + 45_000 * 3000,
                conn_cond: 5,
                extra_angles: &[],
                audio_count: 2,
                pg_count: 1,
            },
        ],
        12,
    );

    let tor = MemTorrent::new(
        vec![
            ("BDMV/PLAYLIST/00800.mpls", theatrical),
            ("BDMV/PLAYLIST/00801.mpls", extended),
            ("BDMV/STREAM/00001.m2ts", c1.clone()),
            ("BDMV/STREAM/00002.m2ts", c2.clone()),
            ("BDMV/STREAM/00003.m2ts", c3.clone()),
        ],
        true,
    );

    let plan = resolve_torrent("bhd", tor.clone()).await.unwrap().unwrap();
    assert_eq!(plan.entries.len(), 2);
    let ext_entry = plan.entries.iter().find(|e| e.id == ID_BASE_BDMV + 801).unwrap();
    assert_eq!(ext_entry.mode, StreamMode::TsRebase);
    assert_eq!(ext_entry.length, (120 * TS_PACKET_LEN) as i64);

    // Split each clip's extents into non-192B-aligned 2048B pieces to test UDF-like boundaries!
    let mut split_segs = ext_entry.segs.clone();
    for seg in &mut split_segs {
        let orig = seg.extents[0].clone();
        let mut exts = Vec::new();
        let mut off = 0u64;
        while off < orig.length {
            let chunk = 2048u64.min(orig.length - off);
            exts.push(ByteExtent {
                file_path: orig.file_path.clone(),
                offset: orig.offset + off,
                length: chunk,
            });
            off += chunk;
        }
        seg.extents = exts;
    }

    let metrics = Arc::new(ReaderMetrics::new());
    let mut rebaser = MultiClipTSReadSeeker::new(tor.clone(), split_segs)
        .unwrap()
        .with_metrics(metrics.clone());
    assert_eq!(rebaser.len(), (120 * TS_PACKET_LEN) as u64);

    // Read sequentially using tiny odd reads (7 bytes at a time!).
    let mut seq = Vec::new();
    let mut tiny = [0u8; 7];
    loop {
        let n = rebaser.read(&mut tiny).unwrap();
        if n == 0 {
            break;
        }
        seq.extend_from_slice(&tiny[..n]);
    }
    assert_eq!(seq.len(), 120 * TS_PACKET_LEN);

    // Verify every single 188B packet:
    let mut last_pcr: Option<u64> = None;
    let mut last_cc_1011: Option<u8> = None;
    for (idx, pkt) in seq.chunks_exact(TS_PACKET_LEN).enumerate() {
        assert_eq!(pkt[0], 0x47, "missing sync byte at packet {idx}");
        let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
        let afc = (pkt[3] >> 4) & 0x03;
        let cc = pkt[3] & 0x0F;

        if pid == 0x1011 {
            if let Some(prev) = last_cc_1011 {
                assert_eq!(cc, (prev + 1) & 0x0F, "CC discontinuity at pkt {idx}");
            }
            last_cc_1011 = Some(cc);
        }

        // Check PCR + OPCR monotonically increase and NEVER underflow!
        if afc == 3 && pkt[4] >= 13 && (pkt[5] & 0x18) == 0x18 {
            let pcr = decode_pcr_base(&pkt[6..12]).unwrap();
            let opcr = decode_pcr_base(&pkt[12..18]).unwrap();
            assert!(pcr >= BASE_TIMELINE_MIN_90K as u64, "PCR underflow: {pcr}");
            assert!(opcr >= (BASE_TIMELINE_MIN_90K as u64) - 100, "OPCR underflow: {opcr}");
            if let Some(prev) = last_pcr {
                assert!(pcr > prev, "PCR not monotonic at pkt {idx}: {pcr} <= {prev}");
            }
            last_pcr = Some(pcr);

            // Check PTS & DTS (even DTS slightly before in_time must NOT underflow!)
            let pay_off = 5 + pkt[4] as usize;
            let pts = decode_pts_dts(&pkt[pay_off + 9..pay_off + 14]).unwrap();
            let dts = decode_pts_dts(&pkt[pay_off + 14..pay_off + 19]).unwrap();
            assert!(pts > dts);
            assert!(dts >= (BASE_TIMELINE_MIN_90K as u64) - 45_000);
            assert!(dts < (1u64 << 32), "33-bit underflow detected in DTS: {dts}");
        }

        // Verify PSI PID 0x0000 was NOT modified (original PTS 12345 preserved!)
        if pid == 0x0000 {
            let pts = decode_pts_dts(&pkt[4 + 9..4 + 14]).unwrap();
            assert_eq!(pts, 12345);
        }
        // Verify non-PES stream_id 0xBE was NOT modified
        if pid == 0x1011 && afc == 1 && (pkt[1] & 0x40) != 0 && pkt[7] == 0xBE {
            let pts = decode_pts_dts(&pkt[4 + 9..4 + 14]).unwrap();
            assert_eq!(pts, 77777);
        }
        // Verify non-MPEG2 PES marker (0x00) was NOT modified
        if pid == 0x1011 && afc == 1 && (pkt[1] & 0x40) != 0 && pkt[10] == 0x00 {
            let pts = decode_pts_dts(&pkt[4 + 9..4 + 14]).unwrap();
            assert_eq!(pts, 88888);
        }
    }

    // 100 deterministic random arbitrary Seek offsets (including non-188B-aligned!)
    let mut rng: u64 = 0xCAFE_BABE_1234_5678;
    let total_len = rebaser.len();
    for _ in 0..100 {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let off = rng % total_len;
        let read_len = ((rng >> 16) % 777 + 1) as usize;
        let clamped = read_len.min((total_len - off) as usize);

        let pos = rebaser.seek(SeekFrom::Start(off)).unwrap();
        assert_eq!(pos, off);

        let mut buf = vec![0u8; clamped];
        rebaser.read_exact(&mut buf).unwrap();

        // Check sync bytes at every packet start covered by [off, off + clamped)
        let first_pkt_start = ((off + (TS_PACKET_LEN as u64) - 1) / (TS_PACKET_LEN as u64))
            * (TS_PACKET_LEN as u64);
        let mut p = first_pkt_start;
        while p < off + (clamped as u64) {
            let rel = (p - off) as usize;
            assert_eq!(buf[rel], 0x47, "bad sync after seek to {off}");
            p += TS_PACKET_LEN as u64;
        }

        // Verify all bytes except CC low nibble (byte 3 of each 188B packet) match sequential output identically!
        for i in 0..clamped {
            let abs = (off as usize) + i;
            if abs % TS_PACKET_LEN == 3 {
                assert_eq!(buf[i] & 0xF0, seq[abs] & 0xF0);
            } else {
                assert_eq!(buf[i], seq[abs], "mismatch at abs byte {abs} (seek {off})");
            }
        }
    }

    // Negative seek must error
    assert!(rebaser.seek(SeekFrom::Current(-(total_len as i64) - 1)).is_err());

    rebaser.close().unwrap();
    assert_eq!(metrics.max_concurrent(), 1);
    assert_eq!(tor.max_concurrent_readers(), 1);
    assert_eq!(tor.active_readers(), 0);
    assert!(tor.responsive_calls.load(Ordering::SeqCst) >= 3);
    assert_eq!(
        tor.last_readahead.load(Ordering::SeqCst),
        DEFAULT_STREAM_READAHEAD
    );
}

// ============================================================================
// Scenario 3: Episodic BDMV + Play-All Guard
// ============================================================================

#[tokio::test]
async fn scenario_03_episodic_bdmv_play_all_guard() {
    let ep_ticks = 45_000 * 45 * 60; // 45m
    let short_ticks = 45_000 * 5 * 60; // 5m
    let dummy_m2ts = vec![0u8; M2TS_PACKET_LEN * 10];

    let ep_items: Vec<MplsItemSpec<'_>> = ["00001", "00002", "00003", "00004"]
        .iter()
        .map(|c| MplsItemSpec {
            clip: c,
            in_45k: 45_000,
            out_45k: 45_000 + ep_ticks,
            conn_cond: 1,
            extra_angles: &[],
            audio_count: 2,
            pg_count: 2,
        })
        .collect();

    let files = vec![
        ("BDMV/PLAYLIST/00001.mpls", build_mpls(&ep_items[0..1], 5)),
        ("BDMV/PLAYLIST/00002.mpls", build_mpls(&ep_items[1..2], 5)),
        ("BDMV/PLAYLIST/00003.mpls", build_mpls(&ep_items[2..3], 5)),
        ("BDMV/PLAYLIST/00004.mpls", build_mpls(&ep_items[3..4], 5)),
        // Play-All combining all 4 episodes (3 hours)
        ("BDMV/PLAYLIST/00800.mpls", build_mpls(&ep_items, 20)),
        // Short 5m bonus
        (
            "BDMV/PLAYLIST/00900.mpls",
            build_mpls(
                &[MplsItemSpec {
                    clip: "00005",
                    in_45k: 45_000,
                    out_45k: 45_000 + short_ticks,
                    conn_cond: 1,
                    extra_angles: &[],
                    audio_count: 1,
                    pg_count: 0,
                }],
                1,
            ),
        ),
        ("BDMV/STREAM/00001.m2ts", dummy_m2ts.clone()),
        ("BDMV/STREAM/00002.m2ts", dummy_m2ts.clone()),
        ("BDMV/STREAM/00003.m2ts", dummy_m2ts.clone()),
        ("BDMV/STREAM/00004.m2ts", dummy_m2ts.clone()),
        ("BDMV/STREAM/00005.m2ts", dummy_m2ts),
    ];

    let tor = MemTorrent::new(files, true);
    let plan = resolve_torrent("eps", tor).await.unwrap().unwrap();
    assert!(!plan.screen_pass);
    // All 4 episodes preserved; Play-All (00800) and 5m bonus (00900) excluded!
    assert_eq!(plan.entries.len(), 4);
    let ids: Vec<i32> = plan.entries.iter().map(|e| e.id).collect();
    assert_eq!(
        ids,
        vec![
            ID_BASE_BDMV + 1,
            ID_BASE_BDMV + 2,
            ID_BASE_BDMV + 3,
            ID_BASE_BDMV + 4
        ]
    );
}

// ============================================================================
// Scenario 4: ScreenPass (200 fake playlists -> top 30, heuristic ranks 00800 #1)
// ============================================================================

#[tokio::test]
async fn scenario_04_screenpass_200_playlists() {
    let dummy_m2ts = vec![0u8; M2TS_PACKET_LEN * 4];
    let clip_names: Vec<String> = (1..=20).map(|i| format!("{i:05}")).collect();
    let clip_ticks = 45_000 * 6 * 60; // 6m per clip -> 20 clips = 120m

    let mut owned_files: Vec<(String, Vec<u8>)> = Vec::new();
    for cn in &clip_names {
        owned_files.push((format!("BDMV/STREAM/{cn}.m2ts"), dummy_m2ts.clone()));
    }

    // Genuine playlist 00800: 20 unique clips in order, 16 chapter marks!
    let real_specs: Vec<MplsItemSpec<'_>> = clip_names
        .iter()
        .map(|c| MplsItemSpec {
            clip: c.as_str(),
            in_45k: 45_000,
            out_45k: 45_000 + clip_ticks,
            conn_cond: 5,
            extra_angles: &[],
            audio_count: 3,
            pg_count: 2,
        })
        .collect();
    owned_files.push(("BDMV/PLAYLIST/00800.mpls".into(), build_mpls(&real_specs, 16)));

    // 199 fake obfuscated playlists sharing the same 20-clip pool with swaps/repeats
    for p in 1..200usize {
        let mut order: Vec<usize> = (0..20).collect();
        order.swap(0, 1 + (p % 18));
        order.swap(2, 3 + ((p * 7) % 16));
        if p % 2 == 0 {
            // Introduce repeated clip on half the fakes
            order[19] = order[0];
        } else {
            order.swap(1, 2 + ((p * 5) % 17));
        }
        if order == (0..20).collect::<Vec<_>>() {
            order.swap(0, 1);
        }
        let specs: Vec<MplsItemSpec<'_>> = order
            .iter()
            .map(|&idx| MplsItemSpec {
                clip: clip_names[idx].as_str(),
                in_45k: 45_000,
                out_45k: 45_000 + clip_ticks,
                conn_cond: 5,
                extra_angles: &[],
                audio_count: 3,
                pg_count: 2,
            })
            .collect();
        let num = if p >= 800 { p + 1 } else { p };
        let chapters = if p % 5 == 0 { 8 } else { 2 };
        owned_files.push((
            format!("BDMV/PLAYLIST/{num:05}.mpls"),
            build_mpls(&specs, chapters),
        ));
    }

    let refs: Vec<(&str, Vec<u8>)> = owned_files
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    let tor = MemTorrent::new(refs, true);

    let plan = resolve_torrent("knivesout", tor.clone()).await.unwrap().unwrap();
    assert!(plan.screen_pass);
    assert_eq!(plan.entries.len(), 30);
    assert!(plan.entries[0].screen_pass);
    assert!(plan.entries[0].path.contains("[ScreenPass]"));
    // Heuristic ranks 00800 (chapters > 5, no repeats, mpls 800) first!
    assert_eq!(plan.entries[0].id, ID_BASE_BDMV + 800);
    // Zero uncached reader storms across 200 MPLS files!
    assert_eq!(tor.uncached_reads.load(Ordering::SeqCst), 0);
}

// ============================================================================
// Scenario 5: Multi-angle BDMV (Angle 0 + STN_table after skipping extra angles)
// ============================================================================

#[test]
fn scenario_05_multi_angle_mpls_and_clpi_ep_map() {
    let mpls = build_mpls(
        &[MplsItemSpec {
            clip: "00100",
            in_45k: 45_000 * 10,
            out_45k: 45_000 * 600,
            conn_cond: 1,
            extra_angles: &["00101", "00102"], // 3 angles total -> skip (3-1)*10 = 20B
            audio_count: 5,
            pg_count: 4,
        }],
        8,
    );
    let pl = parse_mpls(&mpls).unwrap();
    assert_eq!(pl.play_items.len(), 1);
    let pi = &pl.play_items[0];
    assert!(pi.is_multi_angle);
    assert_eq!(pi.num_angles, 3);
    assert_eq!(pi.clip_name, "00100"); // Always Angle 0
    assert_eq!(pi.num_prim_audio, 5);
    assert_eq!(pi.num_pg, 4);
    assert_eq!(pl.chapter_marks, 8);

    // Verify CLPI EP_map parsing & sub-clip trimming (multiples of 32s => exact 256-tick CLPI alignment)
    let clpi = build_clpi(&[
        (0, 0),
        (45_000 * 32, 50),
        (45_000 * 640, 300),
        (45_000 * 960, 500),
    ]);
    let ep: Vec<EPEntry> = parse_clpi(&clpi).unwrap();
    assert_eq!(ep.len(), 4);
    let (sb, bl) = resolve_clip_byte_range(&ep, 45_000 * 32, 45_000 * 640, 600 * 192);
    assert_eq!(sb, 50 * 192);
    assert_eq!(bl, 250 * 192);
}

// ============================================================================
// Scenario 6: DVD VIDEO_TS film (multi-angle Angle 0) + multi-PGC series + IFO fallback
// ============================================================================

#[tokio::test]
async fn scenario_06_dvd_film_series_and_fallback() {
    let sec = DVD_SECTOR_SIZE as usize;
    // 1. Film spanning VTS_01_1.VOB (4 sectors) + VTS_01_2.VOB (4 sectors)
    let mut vob1 = vec![0u8; 4 * sec];
    let mut vob2 = vec![0u8; 4 * sec];
    for s in 0..4 {
        vob1[s * sec..(s + 1) * sec].fill((0x10 + s) as u8);
        vob2[s * sec..(s + 1) * sec].fill((0x20 + s) as u8);
    }
    let vmg = build_vmg_ifo(&[1]);
    let titles = parse_vmg_ifo(&vmg).unwrap();
    assert_eq!(titles.len(), 1);
    assert_eq!(titles[0].vts_num, 1);

    let film_ifo = build_vts_ifo(&[DvdPgcSpec {
        hours: 1,
        mins: 40,
        secs: 0,
        cells: vec![
            // Angle 0 (block_type=1, block_mode=1): sectors 0..=2 (3 sectors inclusive!)
            DvdCellSpec {
                block_mode: 1,
                block_type: 1,
                first_sec: 0,
                last_sec: 2,
            },
            // Angle 1 (block_type=1, block_mode=2): MUST BE SKIPPED!
            DvdCellSpec {
                block_mode: 2,
                block_type: 1,
                first_sec: 3,
                last_sec: 3,
            },
            // Normal cell spanning across VOB1/VOB2 boundary: sectors 4..=6 (3 sectors inclusive!)
            DvdCellSpec {
                block_mode: 0,
                block_type: 0,
                first_sec: 4,
                last_sec: 6,
            },
        ],
    }]);

    let tor = MemTorrent::new(
        vec![
            ("VIDEO_TS/VIDEO_TS.IFO", vmg),
            ("VIDEO_TS/VTS_01_0.IFO", film_ifo),
            ("VIDEO_TS/VTS_01_1.VOB", vob1.clone()),
            ("VIDEO_TS/VTS_01_2.VOB", vob2.clone()),
        ],
        true,
    );
    let plan = resolve_torrent("brat", tor.clone()).await.unwrap().unwrap();
    assert_eq!(plan.kind, DiscKind::Dvd);
    assert_eq!(plan.entries.len(), 1);
    let entry = &plan.entries[0];
    assert_eq!(entry.id, ID_BASE_DVD + 101);
    assert_eq!(entry.mode, StreamMode::RawConcat);
    // 3 sectors (0..=2) + 3 sectors (4..=6) = 6 sectors = 12288 bytes (sector 3 Angle 1 skipped!)
    assert_eq!(entry.length, (6 * sec) as i64);

    let metrics = Arc::new(ReaderMetrics::new());
    let mut reader = open_virtual_reader_with_options(
        tor.clone(),
        entry,
        true,
        DEFAULT_STREAM_READAHEAD,
        Some(metrics.clone()),
    )
    .unwrap();
    let mut data = Vec::new();
    reader.read_to_end(&mut data).unwrap();
    assert_eq!(data.len(), 6 * sec);
    assert_eq!(&data[0..3 * sec], &vob1[0..3 * sec]);
    assert_eq!(&data[3 * sec..6 * sec], &vob2[0..3 * sec]);
    reader.close().unwrap();
    assert_eq!(metrics.max_concurrent(), 1);
    assert_eq!(tor.max_concurrent_readers(), 1);

    // 2. Multi-PGC Series (3 episodes of 45m + 1 Play-All of 2h15m in single VTS)
    let series_ifo = build_vts_ifo(&[
        DvdPgcSpec {
            hours: 0,
            mins: 45,
            secs: 0,
            cells: vec![DvdCellSpec {
                block_mode: 0,
                block_type: 0,
                first_sec: 0,
                last_sec: 1,
            }],
        },
        DvdPgcSpec {
            hours: 0,
            mins: 45,
            secs: 0,
            cells: vec![DvdCellSpec {
                block_mode: 0,
                block_type: 0,
                first_sec: 2,
                last_sec: 3,
            }],
        },
        DvdPgcSpec {
            hours: 0,
            mins: 45,
            secs: 0,
            cells: vec![DvdCellSpec {
                block_mode: 0,
                block_type: 0,
                first_sec: 4,
                last_sec: 5,
            }],
        },
        // Play-All covering sectors 0..=5
        DvdPgcSpec {
            hours: 2,
            mins: 15,
            secs: 0,
            cells: vec![DvdCellSpec {
                block_mode: 0,
                block_type: 0,
                first_sec: 0,
                last_sec: 5,
            }],
        },
    ]);
    let tor_series = MemTorrent::new(
        vec![
            ("VIDEO_TS/VTS_01_0.IFO", series_ifo),
            ("VIDEO_TS/VTS_01_1.VOB", vob1.clone()),
            ("VIDEO_TS/VTS_01_2.VOB", vob2.clone()),
        ],
        true,
    );
    let plan_series = resolve_torrent("firefly", tor_series).await.unwrap().unwrap();
    assert_eq!(plan_series.entries.len(), 3);
    assert_eq!(
        plan_series.entries.iter().map(|e| e.id).collect::<Vec<_>>(),
        vec![ID_BASE_DVD + 101, ID_BASE_DVD + 102, ID_BASE_DVD + 103]
    );

    // 3. Corrupt IFO fallback -> safely concatenates VTS_01_1.VOB + VTS_01_2.VOB
    let tor_corrupt = MemTorrent::new(
        vec![
            ("VIDEO_TS/VTS_01_0.IFO", b"CORRUPT_IFO_DATA".to_vec()),
            ("VIDEO_TS/VTS_01_1.VOB", vob1),
            ("VIDEO_TS/VTS_01_2.VOB", vob2),
        ],
        true,
    );
    let plan_fb = resolve_torrent("fallback", tor_corrupt).await.unwrap().unwrap();
    assert_eq!(plan_fb.entries.len(), 1);
    assert_eq!(plan_fb.entries[0].length, (8 * sec) as i64);
}

// ============================================================================
// Scenario 7: BD-ISO UDF 2.50/2.60 + Metadata Mirror Fallback + >4GB Tag 258 AED
// ============================================================================

#[tokio::test]
async fn scenario_07_bd_iso_udf250_mirror_and_over_4gb_tag258() {
    // 40 packets = 7680 bytes -> split across 4096B (non-192B-aligned!) + 3584B UDF extents!
    let m2ts: Vec<u8> = (0..40u64)
        .flat_map(|i| {
            build_m2ts_packet(
                0x1011,
                true,
                (i % 16) as u8,
                Some(90_000 + i * 9000),
                None,
                Some((0xE0, Some(90_000 + i * 9000), None, true)),
                0x77,
            )
        })
        .collect();
    let mpls = build_mpls(
        &[MplsItemSpec {
            clip: "00001",
            in_45k: 45_000,
            out_45k: 45_000 + 45_000 * 6000,
            conn_cond: 1,
            extra_angles: &[],
            audio_count: 2,
            pg_count: 1,
        }],
        10,
    );
    let clpi = build_clpi(&[(45_000, 0), (45_000 + 45_000 * 6000, 39)]);

    // Test BOTH primary Metadata Partition AND MetadataMirrorFileLocation (+44) fallback!
    for corrupt_primary in [false, true] {
        let iso_bytes = build_udf250_bdmv_iso(&mpls, &clpi, &m2ts, corrupt_primary);
        let tor = MemTorrent::new(vec![("Movie.iso", iso_bytes.clone())], true);

        let iso_fs = IsoFs::open(tor.clone(), "Movie.iso", iso_bytes.len() as u64, "")
            .await
            .unwrap();
        assert_eq!(iso_fs.backend_name(), "udf");
        assert_eq!(iso_fs.used_metadata_mirror(), corrupt_primary);
        // Deleted/Parent FIDs skipped -> only "BDMV" at root!
        assert_eq!(iso_fs.list_dir("").await.unwrap(), vec!["BDMV"]);
        // Verify 2 non-192B-aligned physical extents inside Movie.iso!
        let exts = iso_fs.extents("BDMV/STREAM/00001.m2ts").await.unwrap();
        assert_eq!(exts.len(), 2);
        assert_eq!(exts[0].length, 4096);
        assert_eq!(exts[1].length, (m2ts.len() - 4096) as u64);

        let plan = resolve_torrent("bdiso", tor.clone()).await.unwrap().unwrap();
        assert_eq!(plan.kind, DiscKind::BdmvIso);
        assert_eq!(plan.entries.len(), 1);
        let entry = &plan.entries[0];
        assert_eq!(entry.id, ID_BASE_ISO + 800);
        // ISO-backed BDMV is NEVER StreamMode::Direct!
        assert_eq!(entry.mode, StreamMode::TsRebase);
        assert_eq!(entry.length, (40 * TS_PACKET_LEN) as i64);

        // Single-file .iso torrent resolves empty index to virtual ID 30_000_800!
        let stats = build_file_stats(&tor.files(), Some(&plan), false);
        assert_eq!(stats.len(), 1);
        assert_eq!(resolve_file_index(&stats, "").unwrap(), ID_BASE_ISO + 800);

        // Stream 188B TS directly out of .iso across the 4096B (non-192B-aligned!) UDF boundary!
        let mut reader = open_virtual_reader_with_options(
            tor.clone(),
            entry,
            true,
            DEFAULT_STREAM_READAHEAD,
            None,
        )
        .unwrap();
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        assert_eq!(out.len(), 40 * TS_PACKET_LEN);
        for pkt in out.chunks_exact(TS_PACKET_LEN) {
            assert_eq!(pkt[0], 0x47);
        }
        reader.close().unwrap();
        assert_eq!(tor.max_concurrent_readers(), 1);
    }

    // Synthetic >4 GB multi-extent + Tag 258 Allocation Extent Descriptor (24-byte header!) test
    struct SparseBigIso {
        total_size: u64,
        sectors: HashMap<u64, Vec<u8>>,
    }

    #[async_trait]
    impl IsoBlockSource for SparseBigIso {
        fn total_size(&self) -> u64 {
            self.total_size
        }

        async fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>, DiscError> {
            let bs = ISO_SECTOR_SIZE;
            let sec = offset / bs;
            let in_sec = (offset % bs) as usize;
            if let Some(buf) = self.sectors.get(&sec) {
                let end = (in_sec + len).min(buf.len());
                let mut out = vec![0u8; len];
                out[..end - in_sec].copy_from_slice(&buf[in_sec..end]);
                return Ok(out);
            }
            Ok(vec![0u8; len])
        }
    }

    let bs = ISO_SECTOR_SIZE as usize;
    let mut sectors: HashMap<u64, Vec<u8>> = HashMap::new();
    let part_start: u32 = 300;

    // VRS NSR03
    let mut vrs = vec![0u8; bs];
    vrs[1..6].copy_from_slice(b"NSR03");
    sectors.insert(16, vrs);

    // AVDP at 256 -> VDS at 32
    let mut avdp = vec![0u8; bs];
    avdp[16..20].copy_from_slice(&(4 * bs as u32).to_le_bytes());
    avdp[20..24].copy_from_slice(&32u32.to_le_bytes());
    write_udf_tag(&mut avdp, 2, 256);
    sectors.insert(256, avdp);

    // PD (Tag 5) & LVD (Tag 6) & TD (Tag 8)
    let mut pd = vec![0u8; bs];
    pd[22..24].copy_from_slice(&0u16.to_le_bytes());
    pd[188..192].copy_from_slice(&part_start.to_le_bytes());
    pd[192..196].copy_from_slice(&0x0100_0000u32.to_le_bytes());
    write_udf_tag(&mut pd, 5, 32);
    sectors.insert(32, pd);

    let mut lvd = vec![0u8; bs];
    lvd[212..216].copy_from_slice(&(bs as u32).to_le_bytes());
    write_long_ad(&mut lvd[248..264], bs as u32, 0, 0);
    lvd[264..268].copy_from_slice(&6u32.to_le_bytes());
    lvd[268..272].copy_from_slice(&1u32.to_le_bytes());
    lvd[440] = 1;
    lvd[441] = 6;
    write_udf_tag(&mut lvd, 6, 33);
    sectors.insert(33, lvd);

    let mut td = vec![0u8; bs];
    write_udf_tag(&mut td, 8, 34);
    sectors.insert(34, td);

    // FSD at LBN 0 -> root at LBN 1
    let mut fsd = vec![0u8; bs];
    write_long_ad(&mut fsd[400..416], bs as u32, 1, 0);
    write_udf_tag(&mut fsd, 256, 0);
    sectors.insert(part_start as u64, fsd);

    // Root dir at LBN 1 -> "BIG_5GB.m2ts" at LBN 2
    let root_fids = build_udf_fid("BIG_5GB.m2ts", false, 0, 2, 0, false);
    sectors.insert(
        (part_start + 1) as u64,
        build_udf_fe_or_efe(true, 4, 3, root_fids.len() as u64, &root_fids, 0),
    );

    // BIG_5GB.m2ts EFE at LBN 2:
    // 5 extents of 1 GiB (0x3FFE_0000 = 1_073_610_752 bytes, multiple of 2048):
    // First 3 extents in EFE Short ADs, then ext_type=3 pointing to Tag 258 AED at LBN 3!
    let chunk_1g: u32 = 0x3FFE_0000;
    let total_5g: u64 = (chunk_1g as u64) * 5;
    let mut fe_ads = Vec::new();
    for i in 0..3u32 {
        fe_ads.extend_from_slice(&chunk_1g.to_le_bytes());
        // Place each extent non-contiguously at different LBNs (stride 600_000 sectors > 1 GiB)
        fe_ads.extend_from_slice(&(100 + i * 600_000).to_le_bytes());
    }
    // Continuation AD: top 2 bits = 3 (0xC000_0000) -> Tag 258 AED at LBN 3!
    let cont_len: u32 = (3u32 << 30) | (bs as u32);
    fe_ads.extend_from_slice(&cont_len.to_le_bytes());
    fe_ads.extend_from_slice(&3u32.to_le_bytes());
    sectors.insert(
        (part_start + 2) as u64,
        build_udf_fe_or_efe(true, 5, 0, total_5g, &fe_ads, 0),
    );

    // Allocation Extent Descriptor (Tag 258) at LBN 3 with 24-byte header!
    let mut aed = vec![0u8; bs];
    let mut aed_ads = Vec::new();
    for i in 3..5u32 {
        aed_ads.extend_from_slice(&chunk_1g.to_le_bytes());
        aed_ads.extend_from_slice(&(100 + i * 600_000).to_le_bytes());
    }
    aed[16..20].copy_from_slice(&2u32.to_le_bytes()); // PreviousAllocationExtentLocation
    aed[20..24].copy_from_slice(&(aed_ads.len() as u32).to_le_bytes()); // L_AD
    aed[24..24 + aed_ads.len()].copy_from_slice(&aed_ads);
    write_udf_tag(&mut aed, 258, 3);
    sectors.insert((part_start + 3) as u64, aed);

    let sparse = SparseBigIso {
        total_size: 7u64 * 1024 * 1024 * 1024, // 7 GiB virtual ISO!
        sectors,
    };
    let udf = UdfVolume::open(&sparse).await.unwrap();
    let entry = udf.resolve_path(&sparse, "BIG_5GB.m2ts").await.unwrap();
    assert_eq!(entry.size, total_5g);
    assert!(entry.size > 4u64 * 1024 * 1024 * 1024);
    assert_eq!(entry.extents.len(), 5);
    assert_eq!(
        entry.extents[4].0,
        ((part_start as u64) + 100 + 4 * 600_000) * ISO_SECTOR_SIZE
    );
    assert_eq!(entry.extents[4].1, chunk_1g as u64);
}

// ============================================================================
// Scenario 8: DVD-ISO ISO 9660 (Joliet + Rock Ridge + multi-extent 0x80) & UDF 1.02
// ============================================================================

#[tokio::test]
async fn scenario_08_dvd_iso_iso9660_and_udf102() {
    let sec = DVD_SECTOR_SIZE as usize;
    let ifo = build_vts_ifo(&[DvdPgcSpec {
        hours: 1,
        mins: 35,
        secs: 0,
        cells: vec![DvdCellSpec {
            block_mode: 0,
            block_type: 0,
            first_sec: 0,
            last_sec: 3, // 4 sectors inclusive
        }],
    }]);
    let vob_part1 = vec![0x31u8; 2 * sec];
    let vob_part2 = vec![0x32u8; 2 * sec];

    // 1. ISO 9660 + Joliet + Rock Ridge + multi-extent 0x80
    let iso9660_bytes = build_iso9660_dvd_iso(&ifo, &vob_part1, &vob_part2);
    let tor_iso = MemTorrent::new(vec![("DVD_Movie.iso", iso9660_bytes.clone())], true);

    let iso_fs = IsoFs::open(tor_iso.clone(), "DVD_Movie.iso", iso9660_bytes.len() as u64, "")
        .await
        .unwrap();
    assert_eq!(iso_fs.backend_name(), "iso9660");
    let exts = iso_fs.extents("VIDEO_TS/VTS_01_1.VOB").await.unwrap();
    assert_eq!(exts.len(), 2); // Multi-extent 0x80 preserved!

    let plan_iso = resolve_torrent("dvdiso1", tor_iso.clone()).await.unwrap().unwrap();
    assert_eq!(plan_iso.kind, DiscKind::DvdIso);
    assert_eq!(plan_iso.entries.len(), 1);
    assert_eq!(plan_iso.entries[0].id, ID_BASE_ISO + 101);
    assert_eq!(plan_iso.entries[0].length, (4 * sec) as i64);

    let mut r1 = open_virtual_reader_with_options(
        tor_iso.clone(),
        &plan_iso.entries[0],
        true,
        DEFAULT_STREAM_READAHEAD,
        None,
    )
    .unwrap();
    let mut got1 = Vec::new();
    r1.read_to_end(&mut got1).unwrap();
    assert_eq!(&got1[..2 * sec], &vob_part1[..]);
    assert_eq!(&got1[2 * sec..], &vob_part2[..]);

    // 2. UDF 1.02 (FE Tag 261 + AVDP at N-1 last sector)
    let mut full_vob = vob_part1.clone();
    full_vob.extend_from_slice(&vob_part2);
    let udf102_bytes = build_udf102_dvd_iso(&ifo, &full_vob);
    let tor_udf = MemTorrent::new(vec![("DVD_UDF102.iso", udf102_bytes.clone())], true);

    let udf_fs = IsoFs::open(tor_udf.clone(), "DVD_UDF102.iso", udf102_bytes.len() as u64, "")
        .await
        .unwrap();
    assert_eq!(udf_fs.backend_name(), "udf");

    let plan_udf = resolve_torrent("dvdiso2", tor_udf.clone()).await.unwrap().unwrap();
    assert_eq!(plan_udf.kind, DiscKind::DvdIso);
    assert_eq!(plan_udf.entries.len(), 1);
    assert_eq!(plan_udf.entries[0].length, (4 * sec) as i64);

    let mut r2 = open_virtual_reader_with_options(
        tor_udf.clone(),
        &plan_udf.entries[0],
        true,
        DEFAULT_STREAM_READAHEAD,
        None,
    )
    .unwrap();
    let mut got2 = Vec::new();
    r2.read_to_end(&mut got2).unwrap();
    assert_eq!(got2, full_vob);
}

// ============================================================================
// Scenario 9: Multi-disc (2xBDMV & 2xDVD) non-colliding IDs & paths
// ============================================================================

#[tokio::test]
async fn scenario_09_multi_disc_bdmv_and_dvd() {
    let m2ts = vec![0u8; M2TS_PACKET_LEN * 10];
    let mpls = build_mpls(
        &[MplsItemSpec {
            clip: "00001",
            in_45k: 45_000,
            out_45k: 45_000 + 45_000 * 6000,
            conn_cond: 1,
            extra_angles: &[],
            audio_count: 2,
            pg_count: 1,
        }],
        10,
    );

    let tor_bd = MemTorrent::new(
        vec![
            ("Disc 1/BDMV/PLAYLIST/00800.mpls", mpls.clone()),
            ("Disc 1/BDMV/STREAM/00001.m2ts", m2ts.clone()),
            ("Disc 2/BDMV/PLAYLIST/00800.mpls", mpls),
            ("Disc 2/BDMV/STREAM/00001.m2ts", m2ts),
        ],
        true,
    );
    let plan_bd = resolve_torrent("lotr", tor_bd).await.unwrap().unwrap();
    assert_eq!(plan_bd.entries.len(), 2);
    assert_eq!(plan_bd.entries[0].id, ID_BASE_BDMV + 800);
    assert_eq!(plan_bd.entries[1].id, ID_BASE_BDMV + ID_DISC_STRIDE + 800);
    assert!(plan_bd.entries[0].path.starts_with("Disc 1/"));
    assert!(plan_bd.entries[1].path.starts_with("Disc 2/"));

    let sec = DVD_SECTOR_SIZE as usize;
    let ifo = build_vts_ifo(&[DvdPgcSpec {
        hours: 1,
        mins: 10,
        secs: 0,
        cells: vec![DvdCellSpec {
            block_mode: 0,
            block_type: 0,
            first_sec: 0,
            last_sec: 1,
        }],
    }]);
    let vob = vec![0x55u8; 2 * sec];
    let tor_dvd = MemTorrent::new(
        vec![
            ("Disc 1/VIDEO_TS/VTS_01_0.IFO", ifo.clone()),
            ("Disc 1/VIDEO_TS/VTS_01_1.VOB", vob.clone()),
            ("Disc 2/VIDEO_TS/VTS_01_0.IFO", ifo),
            ("Disc 2/VIDEO_TS/VTS_01_1.VOB", vob),
        ],
        true,
    );
    let plan_dvd = resolve_torrent("kindzadza", tor_dvd).await.unwrap().unwrap();
    assert_eq!(plan_dvd.entries.len(), 2);
    assert_eq!(plan_dvd.entries[0].id, ID_BASE_DVD + 101);
    assert_eq!(plan_dvd.entries[1].id, ID_BASE_DVD + ID_DISC_STRIDE + 101);
    assert!(plan_dvd.entries[0].path.starts_with("Disc 1/"));
    assert!(plan_dvd.entries[1].path.starts_with("Disc 2/"));
}

// ============================================================================
// Scenario 10: Regression plain MKV + external .srt/.mka + resolve_file_index
// + compare_strings + DiscCache JSON round-trip & stale schema invalidation
// ============================================================================

#[tokio::test]
async fn scenario_10_regression_plain_mkv_and_helpers() {
    let tor = MemTorrent::new(
        vec![
            ("Movie.mkv", vec![0u8; 1024]),
            ("Movie.rus.mka", vec![0u8; 256]),
            ("Movie.rus.srt", vec![0u8; 128]),
        ],
        true,
    );
    let plan = resolve_torrent("plain", tor.clone()).await.unwrap();
    assert!(plan.is_none());
    // Zero network / cache reads when torrent has no optical disc roots!
    assert_eq!(tor.complete_reads.load(Ordering::SeqCst), 0);
    assert_eq!(tor.uncached_reads.load(Ordering::SeqCst), 0);

    // Natural numeric sorting including Cyrillic safety (UTF-8 multi-byte prefix)
    let mut names = vec![
        "Фильм 10.mkv",
        "Фильм 2.mkv",
        "Фильм 1.mkv",
        "Disc 10/a",
        "Disc 2/a",
        "Disc 1/a",
    ];
    names.sort_by(|a, b| compare_strings(a, b));
    assert_eq!(
        names,
        vec![
            "Disc 1/a",
            "Disc 2/a",
            "Disc 10/a",
            "Фильм 1.mkv",
            "Фильм 2.mkv",
            "Фильм 10.mkv"
        ]
    );

    // resolve_file_index edge cases
    let single_iso = vec![FileStat {
        id: ID_BASE_ISO + 800,
        path: "[BDMV] 00800 (2h 00m).ts".into(),
        length: 1000,
    }];
    assert_eq!(resolve_file_index(&single_iso, "").unwrap(), ID_BASE_ISO + 800);
    assert_eq!(resolve_file_index(&single_iso, "30000800").unwrap(), ID_BASE_ISO + 800);
    assert!(resolve_file_index(&single_iso, "0").is_err());
    assert!(resolve_file_index(&single_iso, "abc").is_err());
    assert!(resolve_file_index(&[], "").is_err());

    // DiscCache JSON serialization round-trip & stale schema version rejection
    let plan_sample = tors_disc::DiscPlan {
        version: tors_disc::CURRENT_SCHEMA_VERSION,
        info_hash: "abc".into(),
        kind: DiscKind::Bdmv,
        screen_pass: false,
        hidden_prefixes: vec!["BDMV/".into()],
        entries: vec![tors_disc::VirtualEntry {
            id: ID_BASE_BDMV + 800,
            path: "[BDMV] 00800 (1h 30m).ts".into(),
            length: 18800,
            duration_ms: 5_400_000,
            duration_sec: 5400.0,
            mode: StreamMode::TsRebase,
            source_ref: "00800.mpls".into(),
            title_hint: Some("MPLS 00800".into()),
            screen_pass: false,
            segs: vec![ClipSegment {
                extents: vec![ByteExtent {
                    file_path: "BDMV/STREAM/00001.m2ts".into(),
                    offset: 0,
                    length: 19200,
                }],
                clip_start_byte: 0,
                clip_byte_len: 19200,
                in_time_45k: 45_000,
                out_time_45k: 90_000,
                conn_condition: 1,
                timeline_start_90k: BASE_TIMELINE_MIN_90K,
            }],
        }],
        raw_hidden_count: 10,
    };
    let json = serialize_disc_plan(&plan_sample).unwrap();
    let decoded = deserialize_disc_plan(&json).unwrap().unwrap();
    assert_eq!(decoded.entries.len(), 1);
    assert_eq!(decoded.entries[0].id, ID_BASE_BDMV + 800);

    let mut stale = plan_sample;
    stale.version = 1;
    let stale_json = serialize_disc_plan(&stale).unwrap();
    assert!(deserialize_disc_plan(&stale_json).unwrap().is_none());
    assert_eq!(tors_disc::CURRENT_SCHEMA_VERSION, 2);
}

// ============================================================================
// Scenario 11: Corrupt / truncated binary robustness (ZERO panics!)
// ============================================================================

#[tokio::test]
async fn scenario_11_corrupt_and_truncated_binaries_never_panic() {
    let mut bad_inputs: Vec<Vec<u8>> = vec![
        vec![],
        vec![0],
        vec![0xFF; 40],
        vec![0xFF; 2048],
        b"MPLS0200".to_vec(),
        b"HDMV0200".to_vec(),
        b"DVDVIDEO-VTS".to_vec(),
        b"DVDVIDEO-VMG".to_vec(),
    ];

    // Crafted headers with huge u32::MAX offsets & lengths
    let mut huge_mpls = vec![0xFFu8; 64];
    huge_mpls[0..8].copy_from_slice(b"MPLS0200");
    bad_inputs.push(huge_mpls);

    let mut huge_clpi = vec![0xFFu8; 64];
    huge_clpi[0..8].copy_from_slice(b"HDMV0200");
    bad_inputs.push(huge_clpi);

    let mut huge_ifo = vec![0xFFu8; 256];
    huge_ifo[0..12].copy_from_slice(b"DVDVIDEO-VTS");
    bad_inputs.push(huge_ifo);

    // Truncated prefixes of valid MPLS, CLPI, IFO
    let valid_mpls = build_mpls(
        &[MplsItemSpec {
            clip: "00001",
            in_45k: 100,
            out_45k: 200,
            conn_cond: 1,
            extra_angles: &["00002"],
            audio_count: 1,
            pg_count: 1,
        }],
        2,
    );
    for len in 0..valid_mpls.len() {
        bad_inputs.push(valid_mpls[..len].to_vec());
    }

    let valid_clpi = build_clpi(&[(45_000, 0), (90_000, 100)]);
    for len in 0..valid_clpi.len() {
        bad_inputs.push(valid_clpi[..len].to_vec());
    }

    for buf in &bad_inputs {
        let _ = parse_mpls(buf);
        let _ = parse_clpi(buf);
        let _ = parse_vts_ifo(buf);
        let _ = parse_vmg_ifo(buf);
    }

    // Corrupt ISO images fed to UdfVolume & Iso9660Volume
    struct RawSource(Vec<u8>);
    #[async_trait]
    impl IsoBlockSource for RawSource {
        fn total_size(&self) -> u64 {
            self.0.len() as u64
        }
        async fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>, DiscError> {
            let s = offset as usize;
            let e = s.saturating_add(len).min(self.0.len());
            if s >= self.0.len() {
                return Err(DiscError::InvalidFormat("eof".into()));
            }
            Ok(self.0[s..e].to_vec())
        }
    }

    for garbage in [vec![0u8; 100], vec![0xFFu8; 64 * 2048], vec![0u8; 300 * 2048]] {
        let src = RawSource(garbage);
        assert!(UdfVolume::open(&src).await.is_err());
        assert!(Iso9660Volume::open(&src).await.is_err());
    }

    // ExtentSliceReader invalid bounds must error cleanly without panic
    let tor = MemTorrent::new(vec![("a.bin", vec![1, 2, 3, 4])], true);
    assert!(ExtentSliceReader::new(
        tor.clone(),
        vec![ByteExtent {
            file_path: "a.bin".into(),
            offset: 0,
            length: 4
        }],
        2,
        10
    )
    .is_err());
    // Double-check UTF_16BE usage doesn't panic on odd byte counts
    let _ = UTF_16BE.decode_without_bom_handling(&[0x00, 0x41]);
}
