use std::collections::HashMap;

use encoding_rs::UTF_16BE;
use parking_lot::Mutex;

use crate::error::DiscError;
use crate::iso::{IsoBlockSource, IsoEntry, ISO_SECTOR_SIZE};
use crate::types::compare_strings;

const TAG_AVDP: u16 = 2;
const TAG_PARTITION: u16 = 5;
const TAG_LVD: u16 = 6;
const TAG_TERMINATING: u16 = 8;
const TAG_FSD: u16 = 256;
const TAG_FID: u16 = 257;
const TAG_AED: u16 = 258;
const TAG_FE: u16 = 261;
const TAG_EFE: u16 = 266;

const MAX_AD_CHAIN_DEPTH: usize = 128;
const MAX_DIR_BYTES: usize = 16 * 1024 * 1024;
const MAX_VDS_SECTORS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct LongAd {
    raw_len: u32,
    lbn: u32,
    part_ref: u16,
}

impl LongAd {
    fn parse(b: &[u8]) -> Option<Self> {
        if b.len() < 16 {
            return None;
        }
        Some(Self {
            raw_len: u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
            lbn: u32::from_le_bytes([b[4], b[5], b[6], b[7]]),
            part_ref: u16::from_le_bytes([b[8], b[9]]),
        })
    }

    fn byte_len(self) -> u32 {
        self.raw_len & 0x3FFF_FFFF
    }
}

#[derive(Debug, Clone, Copy)]
struct PartitionDesc {
    start_sector: u32,
}

#[derive(Debug, Clone)]
enum PartitionMap {
    /// Type 1 Physical Partition Map (maps `part_ref` -> `partition_number` -> physical sectors).
    Physical { start_sector: u32 },
    /// Type 2 UDF 2.50/2.60 Metadata Partition Map (logical metadata file -> physical ISO extents).
    Metadata {
        extents: Vec<(u64, u64)>,
        used_mirror: bool,
    },
}

#[derive(Debug, Clone)]
struct ParsedFileEntry {
    file_type: u8,
    info_length: u64,
    extents: Vec<(u64, u64)>,
    inline_data: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
struct UdfDirItem {
    name: String,
    is_dir: bool,
    icb: LongAd,
}

/// Pure-Rust UDF 1.02 / 2.50 / 2.60 (`NSR02`/`NSR03`) volume reader.
///
/// Supports:
/// - AVDP at sector `256`, `N - 256`, `N` (with Main + Reserve VDS fallback).
/// - Partition Maps Type 1 (Physical) and Type 2 (Metadata Partition with automatic
///   `MetadataMirrorFileLocation` `+44` fallback and strict `PartitionReferenceNumber`
///   vs `PartitionNumber` separation).
/// - `FE` (Tag 261: `L_EA@168`, `L_AD@172`, data `@176+L_EA`) AND
///   `EFE` (Tag 266: `L_EA@208`, `L_AD@212`, data `@216+L_EA`).
/// - Short AD (`ad_type == 0`), Long AD (`1`), Extended AD (`2`), Inline (`3`),
///   and chained Allocation Extent Descriptors (Tag 258 with 24-byte header!).
/// - Multi-extent >4 GB files (`u64` offsets & lengths).
/// - `FID` (Tag 257) with 4-byte alignment, skipping `FileCharacteristics & 0x0C`
///   (Deleted/Parent), and OSTA CS0 (8-bit Latin-1 + 16-bit UTF-16BE via `encoding_rs`).
pub struct UdfVolume {
    block_size: u64,
    partition_maps: Vec<PartitionMap>,
    root_icb: LongAd,
    dir_cache: Mutex<HashMap<(u16, u32), Vec<UdfDirItem>>>,
    fe_cache: Mutex<HashMap<(u16, u32), ParsedFileEntry>>,
}

impl UdfVolume {
    /// Opens and validates a UDF 1.02 / 2.50 / 2.60 volume from `src`.
    pub async fn open(src: &dyn IsoBlockSource) -> Result<Self, DiscError> {
        let total_size = src.total_size();
        let total_sectors = total_size / ISO_SECTOR_SIZE;
        if total_sectors == 0 {
            return Err(DiscError::InvalidFormat(
                "udf: image too small for AVDP".into(),
            ));
        }

        // Probe VRS (sectors 16..48) for NSR02/NSR03; tolerate absence if AVDP is valid.
        let _has_nsr = probe_vrs(src, total_sectors).await;

        // Locate AVDP at sector 256, N-256, N (0-indexed last sector = total_sectors - 1), or N-257.
        let mut avdp_candidates = Vec::with_capacity(4);
        if total_sectors > 256 {
            avdp_candidates.push(256u64);
            avdp_candidates.push(total_sectors - 256);
        }
        avdp_candidates.push(total_sectors - 1);
        if total_sectors > 257 {
            avdp_candidates.push(total_sectors - 257);
        }

        let mut avdp_sec: Option<Vec<u8>> = None;
        for sec_num in avdp_candidates {
            let off = sec_num * ISO_SECTOR_SIZE;
            if off + ISO_SECTOR_SIZE > total_size {
                continue;
            }
            if let Ok(buf) = src.read_at(off, ISO_SECTOR_SIZE as usize).await {
                if check_tag(&buf, TAG_AVDP) {
                    avdp_sec = Some(buf);
                    break;
                }
            }
        }

        let avdp = avdp_sec
            .ok_or_else(|| DiscError::InvalidFormat("udf: no valid AVDP (Tag 2) found".into()))?;

        let main_len = read_le_u32(&avdp, 16);
        let main_loc = read_le_u32(&avdp, 20);
        let res_len = read_le_u32(&avdp, 24);
        let res_loc = read_le_u32(&avdp, 28);

        let vds_result = parse_vds(src, main_loc, main_len).await;
        let vds = match vds_result {
            Ok(v) => v,
            Err(_) if res_len > 0 && res_loc > 0 => parse_vds(src, res_loc, res_len).await?,
            Err(e) => return Err(e),
        };

        // Build partition map table (indexed by PartitionReferenceNumber).
        let mut partition_maps: Vec<PartitionMap> = Vec::with_capacity(vds.raw_maps.len());
        for raw_map in &vds.raw_maps {
            match raw_map {
                RawPartitionMap::Type1 { partition_number } => {
                    let pd = vds.partitions.get(partition_number).ok_or_else(|| {
                        DiscError::InvalidFormat(format!(
                            "udf: Type 1 map references missing partition_number {partition_number}"
                        ))
                    })?;
                    partition_maps.push(PartitionMap::Physical {
                        start_sector: pd.start_sector,
                    });
                }
                RawPartitionMap::Type2Metadata {
                    partition_number,
                    meta_file_loc,
                    mirror_file_loc,
                } => {
                    let pd = vds.partitions.get(partition_number).ok_or_else(|| {
                        DiscError::InvalidFormat(format!(
                            "udf: Type 2 Metadata map references missing partition_number {partition_number}"
                        ))
                    })?;
                    let (extents, used_mirror) = resolve_metadata_partition(
                        src,
                        vds.block_size,
                        *pd,
                        *meta_file_loc,
                        *mirror_file_loc,
                    )
                    .await?;
                    partition_maps.push(PartitionMap::Metadata {
                        extents,
                        used_mirror,
                    });
                }
            }
        }

        if partition_maps.is_empty() {
            return Err(DiscError::InvalidFormat(
                "udf: no usable partition maps in LVD".into(),
            ));
        }

        let mut vol = Self {
            block_size: vds.block_size,
            partition_maps,
            root_icb: LongAd {
                raw_len: 0,
                lbn: 0,
                part_ref: 0,
            },
            dir_cache: Mutex::new(HashMap::new()),
            fe_cache: Mutex::new(HashMap::new()),
        };

        // Read File Set Descriptor (Tag 256) using fsd_ad.part_ref (PartitionReferenceNumber).
        let fsd_len = (vds.fsd_ad.byte_len() as usize).max(vol.block_size as usize);
        let fsd_buf = vol
            .read_partition_bytes(src, vds.fsd_ad.part_ref, vds.fsd_ad.lbn, fsd_len)
            .await?;
        if fsd_buf.len() < 416 || !check_tag(&fsd_buf, TAG_FSD) {
            return Err(DiscError::InvalidFormat(
                "udf: invalid File Set Descriptor (Tag 256)".into(),
            ));
        }
        let root_icb = LongAd::parse(&fsd_buf[400..416]).ok_or_else(|| {
            DiscError::InvalidFormat("udf: missing RootDirectoryICB in FSD".into())
        })?;
        vol.root_icb = root_icb;

        Ok(vol)
    }

    pub fn block_size(&self) -> u64 {
        self.block_size
    }

    /// Reports whether any Type 2 Metadata Partition fell back to `MetadataMirrorFileLocation`.
    pub fn used_metadata_mirror(&self) -> bool {
        self.partition_maps.iter().any(|pm| {
            matches!(
                pm,
                PartitionMap::Metadata {
                    used_mirror: true,
                    ..
                }
            )
        })
    }

    /// Translates `(part_ref, lbn, byte_len)` into physical ISO byte extents `(offset, length)`.
    fn translate_partition_range(
        &self,
        part_ref: u16,
        lbn: u32,
        byte_len: u64,
    ) -> Result<Vec<(u64, u64)>, DiscError> {
        if byte_len == 0 {
            return Ok(Vec::new());
        }
        let pm = self.partition_maps.get(part_ref as usize).ok_or_else(|| {
            DiscError::InvalidFormat(format!(
                "udf: PartitionReferenceNumber {part_ref} out of range ({})",
                self.partition_maps.len()
            ))
        })?;
        match pm {
            PartitionMap::Physical { start_sector } => {
                let phys_off = ((*start_sector as u64) + (lbn as u64))
                    .checked_mul(self.block_size)
                    .ok_or_else(|| DiscError::InvalidFormat("udf: physical offset overflow".into()))?;
                Ok(vec![(phys_off, byte_len)])
            }
            PartitionMap::Metadata { extents, .. } => {
                let meta_off = (lbn as u64)
                    .checked_mul(self.block_size)
                    .ok_or_else(|| DiscError::InvalidFormat("udf: metadata offset overflow".into()))?;
                slice_extents(extents, meta_off, byte_len)
            }
        }
    }

    async fn read_partition_bytes(
        &self,
        src: &dyn IsoBlockSource,
        part_ref: u16,
        lbn: u32,
        len: usize,
    ) -> Result<Vec<u8>, DiscError> {
        let exts = self.translate_partition_range(part_ref, lbn, len as u64)?;
        read_extents(src, &exts).await
    }

    async fn read_file_entry(
        &self,
        src: &dyn IsoBlockSource,
        icb: LongAd,
    ) -> Result<ParsedFileEntry, DiscError> {
        let key = (icb.part_ref, icb.lbn);
        if let Some(cached) = self.fe_cache.lock().get(&key) {
            return Ok(cached.clone());
        }

        let fe_len = (icb.byte_len() as usize)
            .max(self.block_size as usize)
            .min(64 * 1024);
        let fe_exts = self.translate_partition_range(icb.part_ref, icb.lbn, fe_len as u64)?;
        let fe_buf = read_extents(src, &fe_exts).await?;
        let fe_phys_base = if fe_exts.len() == 1 {
            Some(fe_exts[0].0)
        } else {
            None
        };

        let parsed = self
            .parse_fe_or_efe(src, &fe_buf, icb.part_ref, fe_phys_base)
            .await?;
        self.fe_cache.lock().insert(key, parsed.clone());
        Ok(parsed)
    }

    async fn parse_fe_or_efe(
        &self,
        src: &dyn IsoBlockSource,
        buf: &[u8],
        own_part_ref: u16,
        fe_phys_base: Option<u64>,
    ) -> Result<ParsedFileEntry, DiscError> {
        if buf.len() < 176 {
            return Err(DiscError::InvalidFormat("udf: FE/EFE too short".into()));
        }
        let tag_id = read_le_u16(buf, 0);
        let (l_ea_off, l_ad_off, fixed_hdr) = match tag_id {
            TAG_FE if check_tag(buf, TAG_FE) => (168usize, 172usize, 176usize),
            TAG_EFE if buf.len() >= 216 && check_tag(buf, TAG_EFE) => (208usize, 212usize, 216usize),
            _ => {
                return Err(DiscError::InvalidFormat(format!(
                    "udf: unexpected FE/EFE tag {tag_id}"
                )));
            }
        };

        let file_type = buf[27];
        let icb_flags = read_le_u16(buf, 34);
        let ad_type = (icb_flags & 0x07) as u8;
        let info_length = read_le_u64(buf, 56);

        let l_ea = read_le_u32(buf, l_ea_off) as usize;
        let l_ad = read_le_u32(buf, l_ad_off) as usize;
        let ad_start = fixed_hdr
            .checked_add(l_ea)
            .ok_or_else(|| DiscError::InvalidFormat("udf: L_EA overflow".into()))?;
        let ad_end = ad_start
            .checked_add(l_ad)
            .ok_or_else(|| DiscError::InvalidFormat("udf: L_AD overflow".into()))?;
        if ad_end > buf.len() {
            return Err(DiscError::InvalidFormat(
                "udf: allocation descriptors exceed FE/EFE block".into(),
            ));
        }

        if ad_type == 3 {
            // Inline data stored directly inside FE/EFE.
            let inline_len = (info_length as usize).min(l_ad);
            let inline = buf[ad_start..ad_start + inline_len].to_vec();
            let extents = match fe_phys_base {
                Some(base) if inline_len > 0 => vec![(base + ad_start as u64, inline_len as u64)],
                _ => Vec::new(),
            };
            return Ok(ParsedFileEntry {
                file_type,
                info_length,
                extents,
                inline_data: Some(inline),
            });
        }

        let mut extents: Vec<(u64, u64)> = Vec::new();
        let mut cur_ad_buf: Vec<u8> = buf[ad_start..ad_end].to_vec();
        let mut cur_part_ref = own_part_ref;

        for _depth in 0..MAX_AD_CHAIN_DEPTH {
            let mut next_aed: Option<(u16, u32, u32)> = None;
            let step = match ad_type {
                0 => 8usize,  // Short AD
                1 => 16usize, // Long AD
                2 => 20usize, // Extended AD
                _ => {
                    return Err(DiscError::InvalidFormat(format!(
                        "udf: unsupported ad_type {ad_type}"
                    )));
                }
            };

            let mut off = 0usize;
            while off + step <= cur_ad_buf.len() {
                let (raw_len, lbn, part_ref) = match ad_type {
                    0 => {
                        let rl = read_le_u32(&cur_ad_buf, off);
                        let pos = read_le_u32(&cur_ad_buf, off + 4);
                        (rl, pos, cur_part_ref)
                    }
                    1 => {
                        let rl = read_le_u32(&cur_ad_buf, off);
                        let pos = read_le_u32(&cur_ad_buf, off + 4);
                        let pr = read_le_u16(&cur_ad_buf, off + 8);
                        (rl, pos, pr)
                    }
                    2 => {
                        let rl = read_le_u32(&cur_ad_buf, off);
                        let pos = read_le_u32(&cur_ad_buf, off + 12);
                        let pr = read_le_u16(&cur_ad_buf, off + 16);
                        (rl, pos, pr)
                    }
                    _ => unreachable!(),
                };
                off += step;

                let ext_type = ((raw_len >> 30) & 0x03) as u8;
                let ext_len = (raw_len & 0x3FFF_FFFF) as u64;
                if ext_len == 0 {
                    break;
                }

                match ext_type {
                    0 => {
                        // Recorded and allocated data extent.
                        let phys_exts = self.translate_partition_range(part_ref, lbn, ext_len)?;
                        for (po, pl) in phys_exts {
                            push_merged_extent(&mut extents, po, pl);
                        }
                    }
                    3 => {
                        // Continuation Allocation Extent Descriptor (Tag 258, 24-byte header!).
                        next_aed = Some((part_ref, lbn, ext_len as u32));
                        break;
                    }
                    _ => {
                        // Unrecorded / sparse extent: skip safely without misinterpreting top bits.
                    }
                }
            }

            let Some((aed_part, aed_lbn, aed_len)) = next_aed else {
                break;
            };
            let read_len = (aed_len as usize)
                .max(self.block_size as usize)
                .min(256 * 1024);
            let aed_buf = self
                .read_partition_bytes(src, aed_part, aed_lbn, read_len)
                .await?;
            if aed_buf.len() < 24 || !check_tag(&aed_buf, TAG_AED) {
                return Err(DiscError::InvalidFormat(
                    "udf: invalid Allocation Extent Descriptor (Tag 258)".into(),
                ));
            }
            let aed_l_ad = read_le_u32(&aed_buf, 20) as usize;
            if 24 + aed_l_ad > aed_buf.len() {
                return Err(DiscError::InvalidFormat(
                    "udf: Tag 258 L_AD exceeds block".into(),
                ));
            }
            cur_ad_buf = aed_buf[24..24 + aed_l_ad].to_vec();
            cur_part_ref = aed_part;
        }

        // Clamp total extent length to information_length (exact logical file size).
        trim_extents_to_len(&mut extents, info_length);

        Ok(ParsedFileEntry {
            file_type,
            info_length,
            extents,
            inline_data: None,
        })
    }

    async fn read_dir_items(
        &self,
        src: &dyn IsoBlockSource,
        dir_icb: LongAd,
    ) -> Result<Vec<UdfDirItem>, DiscError> {
        let key = (dir_icb.part_ref, dir_icb.lbn);
        if let Some(cached) = self.dir_cache.lock().get(&key) {
            return Ok(cached.clone());
        }

        let fe = self.read_file_entry(src, dir_icb).await?;
        let raw_dir = if let Some(inline) = fe.inline_data {
            inline
        } else {
            let cap = (fe.info_length as usize).min(MAX_DIR_BYTES);
            let mut exts = fe.extents.clone();
            trim_extents_to_len(&mut exts, cap as u64);
            read_extents(src, &exts).await?
        };

        let mut items = Vec::new();
        let mut off = 0usize;
        while off + 38 <= raw_dir.len() {
            let slice = &raw_dir[off..];
            if !check_tag(slice, TAG_FID) {
                break;
            }
            let file_chars = slice[18];
            let l_fi = slice[19] as usize;
            let Some(icb) = LongAd::parse(&slice[20..36]) else {
                break;
            };
            let l_iu = read_le_u16(slice, 36) as usize;
            let name_start = 38 + l_iu;
            let name_end = name_start + l_fi;
            // 4-byte aligned FID length per ECMA-167 / spec 3.6.
            let fid_len = (name_end + 3) & !3;
            if name_end > slice.len() || fid_len == 0 {
                break;
            }
            off += fid_len;

            // Skip Deleted (0x04) and Parent (0x08) FIDs per spec 3.6.
            if (file_chars & 0x0C) != 0 {
                continue;
            }
            let name = decode_cs0(&slice[name_start..name_end]);
            if name.is_empty() {
                continue;
            }
            let is_dir = (file_chars & 0x02) != 0;
            items.push(UdfDirItem { name, is_dir, icb });
        }

        items.sort_by(|a, b| compare_strings(&a.name, &b.name));
        self.dir_cache.lock().insert(key, items.clone());
        Ok(items)
    }

    async fn resolve_icb(
        &self,
        src: &dyn IsoBlockSource,
        rel_path: &str,
    ) -> Result<(String, bool, LongAd), DiscError> {
        let parts: Vec<&str> = rel_path
            .trim_matches('/')
            .split('/')
            .filter(|s| !s.is_empty() && *s != ".")
            .collect();
        if parts.is_empty() {
            return Ok((String::new(), true, self.root_icb));
        }

        let mut cur_icb = self.root_icb;
        for (i, part) in parts.iter().enumerate() {
            let items = self.read_dir_items(src, cur_icb).await?;
            let found = items
                .into_iter()
                .find(|it| {
                    it.name.eq_ignore_ascii_case(part)
                        || it.name.to_lowercase() == part.to_lowercase()
                })
                .ok_or_else(|| DiscError::NotFound(rel_path.to_string()))?;

            if i + 1 == parts.len() {
                return Ok((found.name, found.is_dir, found.icb));
            }
            if !found.is_dir {
                return Err(DiscError::NotFound(rel_path.to_string()));
            }
            cur_icb = found.icb;
        }
        Err(DiscError::NotFound(rel_path.to_string()))
    }

    /// Resolves a relative path (case-insensitive) to its `IsoEntry` (extents & size).
    pub async fn resolve_path(
        &self,
        src: &dyn IsoBlockSource,
        rel_path: &str,
    ) -> Result<IsoEntry, DiscError> {
        let (name, is_dir, icb) = self.resolve_icb(src, rel_path).await?;
        let fe = self.read_file_entry(src, icb).await?;
        Ok(IsoEntry {
            name,
            is_dir: is_dir || fe.file_type == 4,
            size: fe.info_length,
            extents: fe.extents,
            inline_data: fe.inline_data,
        })
    }

    /// Lists child names inside `rel_path` (case-insensitive).
    pub async fn list_dir(
        &self,
        src: &dyn IsoBlockSource,
        rel_path: &str,
    ) -> Result<Vec<String>, DiscError> {
        let (_, is_dir, icb) = self.resolve_icb(src, rel_path).await?;
        if !is_dir {
            return Err(DiscError::NotFound(rel_path.to_string()));
        }
        let items = self.read_dir_items(src, icb).await?;
        Ok(items.into_iter().map(|it| it.name).collect())
    }

    /// Recursively lists all file paths in the UDF volume (capped for safety).
    pub async fn list_all_files(&self, src: &dyn IsoBlockSource) -> Result<Vec<String>, DiscError> {
        const MAX_FILES: usize = 50_000;
        const MAX_DEPTH: usize = 32;

        let mut out = Vec::new();
        let mut stack: Vec<(String, LongAd, usize)> = vec![(String::new(), self.root_icb, 0)];

        while let Some((prefix, icb, depth)) = stack.pop() {
            if depth > MAX_DEPTH || out.len() >= MAX_FILES {
                continue;
            }
            let Ok(items) = self.read_dir_items(src, icb).await else {
                continue;
            };
            for it in items {
                let full = if prefix.is_empty() {
                    it.name.clone()
                } else {
                    format!("{prefix}/{}", it.name)
                };
                if it.is_dir {
                    stack.push((full, it.icb, depth + 1));
                } else {
                    out.push(full);
                    if out.len() >= MAX_FILES {
                        break;
                    }
                }
            }
        }
        out.sort_by(|a, b| compare_strings(a, b));
        Ok(out)
    }
}

enum RawPartitionMap {
    Type1 {
        partition_number: u16,
    },
    Type2Metadata {
        partition_number: u16,
        meta_file_loc: u32,
        mirror_file_loc: u32,
    },
}

struct ParsedVds {
    block_size: u64,
    partitions: HashMap<u16, PartitionDesc>,
    raw_maps: Vec<RawPartitionMap>,
    fsd_ad: LongAd,
}

async fn probe_vrs(src: &dyn IsoBlockSource, total_sectors: u64) -> bool {
    let limit = total_sectors.min(48);
    for sec in 16..limit {
        let off = sec * ISO_SECTOR_SIZE;
        let Ok(buf) = src.read_at(off, 16).await else {
            break;
        };
        if buf.len() >= 6 && buf[0] == 0 && (&buf[1..6] == b"NSR02" || &buf[1..6] == b"NSR03") {
            return true;
        }
    }
    false
}

async fn parse_vds(
    src: &dyn IsoBlockSource,
    vds_loc: u32,
    vds_len: u32,
) -> Result<ParsedVds, DiscError> {
    let num_sectors = ((vds_len as u64) / ISO_SECTOR_SIZE).min(MAX_VDS_SECTORS as u64);
    if num_sectors == 0 {
        return Err(DiscError::InvalidFormat("udf: empty VDS extent".into()));
    }

    let mut partitions: HashMap<u16, PartitionDesc> = HashMap::new();
    let mut block_size: Option<u64> = None;
    let mut raw_maps: Vec<RawPartitionMap> = Vec::new();
    let mut fsd_ad: Option<LongAd> = None;

    for i in 0..num_sectors {
        let off = ((vds_loc as u64) + i) * ISO_SECTOR_SIZE;
        if off + ISO_SECTOR_SIZE > src.total_size() {
            break;
        }
        let sec = src.read_at(off, ISO_SECTOR_SIZE as usize).await?;
        if sec.len() < 16 {
            break;
        }
        let tag_id = read_le_u16(&sec, 0);
        if tag_id == 0 || tag_id == TAG_TERMINATING {
            break;
        }
        if !verify_tag_checksum(&sec) {
            continue;
        }

        match tag_id {
            TAG_PARTITION => {
                if sec.len() >= 196 {
                    let part_num = read_le_u16(&sec, 22);
                    let start_sec = read_le_u32(&sec, 188);
                    partitions.insert(
                        part_num,
                        PartitionDesc {
                            start_sector: start_sec,
                        },
                    );
                }
            }
            TAG_LVD => {
                if sec.len() >= 440 {
                    let bs = read_le_u32(&sec, 212) as u64;
                    let valid_bs = if bs.is_power_of_two() && (512..=8192).contains(&bs) {
                        bs
                    } else {
                        ISO_SECTOR_SIZE
                    };
                    block_size = Some(valid_bs);
                    fsd_ad = LongAd::parse(&sec[248..264]);

                    let map_table_len = read_le_u32(&sec, 264) as usize;
                    let num_maps = read_le_u32(&sec, 268) as usize;
                    let table_end = (440 + map_table_len).min(sec.len());
                    let mut off = 440usize;
                    raw_maps.clear();

                    for _ in 0..num_maps {
                        if off + 2 > table_end {
                            break;
                        }
                        let pm_type = sec[off];
                        let pm_len = sec[off + 1] as usize;
                        if pm_len < 2 || off + pm_len > table_end {
                            break;
                        }
                        let pm = &sec[off..off + pm_len];
                        off += pm_len;

                        if pm_type == 1 && pm_len >= 6 {
                            let part_num = read_le_u16(pm, 4);
                            raw_maps.push(RawPartitionMap::Type1 {
                                partition_number: part_num,
                            });
                        } else if pm_type == 2 && pm_len >= 48 {
                            // OSTA UDF 2.50/2.60 Metadata Partition Map:
                            // +38..40 PartitionNumber, +40..44 MetadataFileLocation, +44..48 MetadataMirrorFileLocation.
                            let part_num = read_le_u16(pm, 38);
                            let meta_loc = read_le_u32(pm, 40);
                            let mirror_loc = read_le_u32(pm, 44);
                            raw_maps.push(RawPartitionMap::Type2Metadata {
                                partition_number: part_num,
                                meta_file_loc: meta_loc,
                                mirror_file_loc: mirror_loc,
                            });
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let bs = block_size.ok_or_else(|| DiscError::InvalidFormat("udf: missing LVD".into()))?;
    let fsd = fsd_ad.ok_or_else(|| DiscError::InvalidFormat("udf: missing FSD pointer".into()))?;
    if partitions.is_empty() || raw_maps.is_empty() {
        return Err(DiscError::InvalidFormat(
            "udf: incomplete partition descriptors/maps in VDS".into(),
        ));
    }

    Ok(ParsedVds {
        block_size: bs,
        partitions,
        raw_maps,
        fsd_ad: fsd,
    })
}

/// Resolves a Type 2 UDF 2.50/2.60 Metadata Partition by parsing the Metadata File FE/EFE
/// at `meta_file_loc`, falling back cleanly to `mirror_file_loc` (`+44`) if primary is
/// missing, invalid, or corrupt.
async fn resolve_metadata_partition(
    src: &dyn IsoBlockSource,
    block_size: u64,
    pd: PartitionDesc,
    meta_file_loc: u32,
    mirror_file_loc: u32,
) -> Result<(Vec<(u64, u64)>, bool), DiscError> {
    // Temporary single-physical-partition volume to reuse the full FE/EFE + Tag 258 AED parser.
    let helper = UdfVolume {
        block_size,
        partition_maps: vec![PartitionMap::Physical {
            start_sector: pd.start_sector,
        }],
        root_icb: LongAd {
            raw_len: 0,
            lbn: 0,
            part_ref: 0,
        },
        dir_cache: Mutex::new(HashMap::new()),
        fe_cache: Mutex::new(HashMap::new()),
    };

    if meta_file_loc != u32::MAX {
        let primary_icb = LongAd {
            raw_len: block_size as u32,
            lbn: meta_file_loc,
            part_ref: 0,
        };
        if let Ok(fe) = helper.read_file_entry(src, primary_icb).await {
            if !fe.extents.is_empty() {
                return Ok((fe.extents, false));
            }
        }
    }

    // Fallback to MetadataMirrorFileLocation (+44).
    if mirror_file_loc != u32::MAX {
        let mirror_icb = LongAd {
            raw_len: block_size as u32,
            lbn: mirror_file_loc,
            part_ref: 0,
        };
        if let Ok(fe) = helper.read_file_entry(src, mirror_icb).await {
            if !fe.extents.is_empty() {
                return Ok((fe.extents, true));
            }
        }
    }

    Err(DiscError::InvalidFormat(
        "udf: both MetadataFileLocation and MetadataMirrorFileLocation failed".into(),
    ))
}

/// Computes ECMA-167 Descriptor Tag checksum (sum of bytes 0..4 and 5..16 mod 256).
pub fn compute_udf_tag_checksum(tag16: &[u8]) -> u8 {
    let mut sum: u16 = 0;
    for (i, &b) in tag16.iter().take(16).enumerate() {
        if i != 4 {
            sum = sum.wrapping_add(b as u16);
        }
    }
    (sum & 0xFF) as u8
}

fn verify_tag_checksum(buf: &[u8]) -> bool {
    buf.len() >= 16 && buf[4] == compute_udf_tag_checksum(buf)
}

fn check_tag(buf: &[u8], expected_id: u16) -> bool {
    buf.len() >= 16 && read_le_u16(buf, 0) == expected_id && verify_tag_checksum(buf)
}

fn read_le_u16(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([b[off], b[off + 1]])
}

fn read_le_u32(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

fn read_le_u64(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        b[off],
        b[off + 1],
        b[off + 2],
        b[off + 3],
        b[off + 4],
        b[off + 5],
        b[off + 6],
        b[off + 7],
    ])
}

/// Decodes OSTA Compressed Unicode CS0 (8-bit Latin-1 or 16-bit UTF-16BE).
fn decode_cs0(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return String::new();
    }
    match bytes[0] {
        8 => bytes[1..].iter().map(|&b| b as char).collect(),
        16 => {
            let payload = &bytes[1..];
            let even_len = payload.len() & !1;
            let (decoded, _) = UTF_16BE.decode_without_bom_handling(&payload[..even_len]);
            decoded.into_owned()
        }
        _ => String::new(),
    }
}

fn push_merged_extent(extents: &mut Vec<(u64, u64)>, off: u64, len: u64) {
    if len == 0 {
        return;
    }
    if let Some(last) = extents.last_mut() {
        if last.0.checked_add(last.1) == Some(off) {
            last.1 = last.1.saturating_add(len);
            return;
        }
    }
    extents.push((off, len));
}

fn trim_extents_to_len(extents: &mut Vec<(u64, u64)>, max_len: u64) {
    let mut rem = max_len;
    let mut keep = 0usize;
    for ext in extents.iter_mut() {
        if rem == 0 {
            break;
        }
        if ext.1 > rem {
            ext.1 = rem;
        }
        rem -= ext.1;
        keep += 1;
    }
    extents.truncate(keep);
}

fn slice_extents(
    extents: &[(u64, u64)],
    start: u64,
    len: u64,
) -> Result<Vec<(u64, u64)>, DiscError> {
    let mut out = Vec::new();
    let mut cur_log: u64 = 0;
    let end = start
        .checked_add(len)
        .ok_or_else(|| DiscError::InvalidFormat("udf: extent slice overflow".into()))?;

    for &(phys_off, ext_len) in extents {
        let ext_end = cur_log.saturating_add(ext_len);
        if ext_end > start && cur_log < end {
            let lo = start.max(cur_log);
            let hi = end.min(ext_end);
            let delta = lo - cur_log;
            push_merged_extent(&mut out, phys_off + delta, hi - lo);
        }
        cur_log = ext_end;
        if cur_log >= end {
            break;
        }
    }
    if out.is_empty() && len > 0 {
        return Err(DiscError::InvalidFormat(format!(
            "udf: slice [{start}, {end}) outside metadata partition"
        )));
    }
    Ok(out)
}

async fn read_extents(
    src: &dyn IsoBlockSource,
    extents: &[(u64, u64)],
) -> Result<Vec<u8>, DiscError> {
    let total: usize = extents
        .iter()
        .map(|(_, l)| *l as usize)
        .sum();
    let mut out = Vec::with_capacity(total);
    for &(off, len) in extents {
        if len == 0 {
            continue;
        }
        let chunk = src.read_at(off, len as usize).await?;
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}
