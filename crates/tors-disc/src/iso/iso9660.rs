use std::collections::HashMap;

use encoding_rs::UTF_16BE;
use parking_lot::Mutex;

use crate::error::DiscError;
use crate::iso::{IsoBlockSource, IsoEntry, ISO_SECTOR_SIZE};
use crate::types::compare_strings;

const MAX_VD_SECTORS: u64 = 64;
const MAX_DIR_BYTES: usize = 16 * 1024 * 1024;
const MAX_CE_HOPS: usize = 4;

#[derive(Debug, Clone)]
struct DirLocation {
    lba: u32,
    length: u32,
}

/// Pure-Rust ISO 9660 volume reader with Joliet (UCS-2BE via `encoding_rs`),
/// Rock Ridge (`NM`/`PX`/`CE`), and multi-extent (`flags & 0x80`) support.
pub struct Iso9660Volume {
    block_size: u64,
    is_joliet: bool,
    root: DirLocation,
    dir_cache: Mutex<HashMap<(u32, u32), Vec<IsoEntry>>>,
}

impl Iso9660Volume {
    /// Probes Volume Descriptors starting at sector 16 (`PVD` + optional Joliet `SVD`).
    pub async fn open(src: &dyn IsoBlockSource) -> Result<Self, DiscError> {
        let total_size = src.total_size();
        if total_size < 17 * ISO_SECTOR_SIZE {
            return Err(DiscError::InvalidFormat("iso9660: image too small".into()));
        }

        let mut pvd_block_size: Option<u64> = None;
        let mut pvd_root: Option<DirLocation> = None;
        let mut svd_root: Option<(u64, DirLocation)> = None;

        for idx in 0..MAX_VD_SECTORS {
            let off = (16 + idx) * ISO_SECTOR_SIZE;
            if off + ISO_SECTOR_SIZE > total_size {
                break;
            }
            let sec = src.read_at(off, ISO_SECTOR_SIZE as usize).await?;
            if sec.len() < 2048 || &sec[1..6] != b"CD001" || sec[6] != 1 {
                if idx == 0 {
                    return Err(DiscError::InvalidFormat(
                        "iso9660: missing CD001 volume descriptor at sector 16".into(),
                    ));
                }
                break;
            }

            let vd_type = sec[0];
            match vd_type {
                1 => {
                    // Primary Volume Descriptor
                    let bs = u16::from_le_bytes([sec[128], sec[129]]) as u64;
                    let block_size = validate_block_size(bs);
                    if let Some(root) = parse_root_record(&sec[156..190]) {
                        pvd_block_size = Some(block_size);
                        pvd_root = Some(root);
                    }
                }
                2 => {
                    // Supplementary Volume Descriptor: check Joliet escape sequences at 88..91.
                    let esc = &sec[88..91];
                    let is_joliet_esc = esc == [0x25, 0x2F, 0x40]
                        || esc == [0x25, 0x2F, 0x43]
                        || esc == [0x25, 0x2F, 0x45];
                    if is_joliet_esc && svd_root.is_none() {
                        let bs = u16::from_le_bytes([sec[128], sec[129]]) as u64;
                        let block_size = validate_block_size(bs);
                        if let Some(root) = parse_root_record(&sec[156..190]) {
                            svd_root = Some((block_size, root));
                        }
                    }
                }
                255 => break, // Volume Descriptor Set Terminator
                _ => {}
            }
        }

        if let Some((bs, root)) = svd_root {
            Ok(Self {
                block_size: bs,
                is_joliet: true,
                root,
                dir_cache: Mutex::new(HashMap::new()),
            })
        } else if let (Some(bs), Some(root)) = (pvd_block_size, pvd_root) {
            Ok(Self {
                block_size: bs,
                is_joliet: false,
                root,
                dir_cache: Mutex::new(HashMap::new()),
            })
        } else {
            Err(DiscError::InvalidFormat(
                "iso9660: no valid PVD/SVD root directory found".into(),
            ))
        }
    }

    pub fn is_joliet(&self) -> bool {
        self.is_joliet
    }

    pub fn block_size(&self) -> u64 {
        self.block_size
    }

    async fn read_dir_entries(
        &self,
        src: &dyn IsoBlockSource,
        loc: &DirLocation,
    ) -> Result<Vec<IsoEntry>, DiscError> {
        let cache_key = (loc.lba, loc.length);
        if let Some(cached) = self.dir_cache.lock().get(&cache_key) {
            return Ok(cached.clone());
        }

        let dir_len = (loc.length as usize).min(MAX_DIR_BYTES);
        if dir_len == 0 {
            return Ok(Vec::new());
        }
        let dir_off = (loc.lba as u64)
            .checked_mul(self.block_size)
            .ok_or_else(|| DiscError::InvalidFormat("iso9660: dir offset overflow".into()))?;
        if dir_off >= src.total_size() {
            return Err(DiscError::InvalidFormat(
                "iso9660: directory beyond image end".into(),
            ));
        }
        let clamped_len = dir_len.min((src.total_size() - dir_off) as usize);
        let buf = src.read_at(dir_off, clamped_len).await?;

        let bs = self.block_size as usize;
        let mut pos = 0usize;
        let mut entries: Vec<IsoEntry> = Vec::new();
        let mut pending_multi: Option<IsoEntry> = None;

        while pos < buf.len() {
            let rec_len = buf[pos] as usize;
            if rec_len == 0 {
                // Zero byte pads to the next logical sector boundary.
                let next_sector = ((pos / bs) + 1) * bs;
                if next_sector <= pos {
                    break;
                }
                pos = next_sector;
                continue;
            }
            if rec_len < 34 || pos + rec_len > buf.len() {
                break;
            }

            let rec = &buf[pos..pos + rec_len];
            pos += rec_len;

            let extent_lba = u32::from_le_bytes([rec[2], rec[3], rec[4], rec[5]]);
            let data_len = u32::from_le_bytes([rec[10], rec[11], rec[12], rec[13]]);
            let flags = rec[25];
            let file_id_len = rec[32] as usize;
            if 33 + file_id_len > rec_len {
                continue;
            }
            let file_id = &rec[33..33 + file_id_len];

            // Skip "." (0x00) and ".." (0x01) special directory records.
            if file_id_len == 1 && (file_id[0] == 0x00 || file_id[0] == 0x01) {
                continue;
            }

            let mut is_dir = (flags & 0x02) != 0;
            let is_multi_extent = (flags & 0x80) != 0;

            let raw_name = if self.is_joliet {
                decode_joliet_name(file_id)
            } else {
                decode_iso9660_name(file_id)
            };

            // System Use (Rock Ridge) area starts after file_id + 1 pad byte if file_id_len is even.
            let su_start = 33 + file_id_len + if file_id_len % 2 == 0 { 1 } else { 0 };
            let mut rr_name = String::new();
            let mut rr_is_dir: Option<bool> = None;
            if su_start < rec_len {
                self.parse_system_use(src, &rec[su_start..], &mut rr_name, &mut rr_is_dir)
                    .await;
            }
            if let Some(d) = rr_is_dir {
                is_dir = d;
            }

            let name = if !rr_name.is_empty() {
                rr_name
            } else {
                raw_name
            };
            if name.is_empty() {
                continue;
            }

            let ext_off = (extent_lba as u64).saturating_mul(self.block_size);
            let ext_len = data_len as u64;

            if !is_dir && is_multi_extent {
                if let Some(mut cur) = pending_multi.take() {
                    if cur.name.eq_ignore_ascii_case(&name) {
                        cur.extents.push((ext_off, ext_len));
                        cur.size = cur.size.saturating_add(ext_len);
                        pending_multi = Some(cur);
                        continue;
                    } else {
                        entries.push(cur);
                    }
                }
                pending_multi = Some(IsoEntry {
                    name,
                    is_dir: false,
                    size: ext_len,
                    extents: vec![(ext_off, ext_len)],
                    inline_data: None,
                });
                continue;
            }

            if let Some(mut cur) = pending_multi.take() {
                if !is_dir && cur.name.eq_ignore_ascii_case(&name) {
                    cur.extents.push((ext_off, ext_len));
                    cur.size = cur.size.saturating_add(ext_len);
                    entries.push(cur);
                    continue;
                } else {
                    entries.push(cur);
                }
            }

            entries.push(IsoEntry {
                name,
                is_dir,
                size: ext_len,
                extents: vec![(ext_off, ext_len)],
                inline_data: None,
            });
        }

        if let Some(cur) = pending_multi.take() {
            entries.push(cur);
        }

        entries.sort_by(|a, b| compare_strings(&a.name, &b.name));
        self.dir_cache.lock().insert(cache_key, entries.clone());
        Ok(entries)
    }

    async fn parse_system_use(
        &self,
        src: &dyn IsoBlockSource,
        initial: &[u8],
        rr_name: &mut String,
        rr_is_dir: &mut Option<bool>,
    ) {
        let mut owned_buf: Vec<u8> = initial.to_vec();
        for _ in 0..=MAX_CE_HOPS {
            let mut next_ce: Option<(u32, u32, u32)> = None;
            let mut off = 0usize;
            while off + 4 <= owned_buf.len() {
                let sig = &owned_buf[off..off + 2];
                let entry_len = owned_buf[off + 2] as usize;
                if entry_len < 4 || off + entry_len > owned_buf.len() {
                    break;
                }
                let entry = &owned_buf[off..off + entry_len];
                off += entry_len;

                match sig {
                    b"NM" => {
                        if entry_len >= 5 {
                            let nm_flags = entry[4];
                            // Ignore CURRENT (0x02) and PARENT (0x04) flags.
                            if (nm_flags & 0x06) == 0 && entry_len > 5 {
                                rr_name.push_str(&String::from_utf8_lossy(&entry[5..]));
                            }
                        }
                    }
                    b"PX" => {
                        if entry_len >= 12 {
                            let mode =
                                u32::from_le_bytes([entry[4], entry[5], entry[6], entry[7]]);
                            *rr_is_dir = Some((mode & 0o170000) == 0o040000);
                        }
                    }
                    b"CE" => {
                        if entry_len >= 28 {
                            let block =
                                u32::from_le_bytes([entry[4], entry[5], entry[6], entry[7]]);
                            let area_off =
                                u32::from_le_bytes([entry[12], entry[13], entry[14], entry[15]]);
                            let area_len =
                                u32::from_le_bytes([entry[20], entry[21], entry[22], entry[23]]);
                            if area_len > 0 && area_len <= 65536 {
                                next_ce = Some((block, area_off, area_len));
                            }
                        }
                    }
                    b"ST" => break, // System Use Terminator
                    _ => {}
                }
            }

            let Some((block, area_off, area_len)) = next_ce else {
                break;
            };
            let phys = (block as u64)
                .saturating_mul(self.block_size)
                .saturating_add(area_off as u64);
            if phys.saturating_add(area_len as u64) > src.total_size() {
                break;
            }
            match src.read_at(phys, area_len as usize).await {
                Ok(buf) => owned_buf = buf,
                Err(_) => break,
            }
        }
    }

    /// Resolves a relative path (case-insensitive) to its `IsoEntry`.
    pub async fn resolve_path(
        &self,
        src: &dyn IsoBlockSource,
        rel_path: &str,
    ) -> Result<IsoEntry, DiscError> {
        let parts: Vec<&str> = rel_path
            .trim_matches('/')
            .split('/')
            .filter(|s| !s.is_empty() && *s != ".")
            .collect();

        if parts.is_empty() {
            return Ok(IsoEntry {
                name: String::new(),
                is_dir: true,
                size: self.root.length as u64,
                extents: vec![(
                    (self.root.lba as u64) * self.block_size,
                    self.root.length as u64,
                )],
                inline_data: None,
            });
        }

        let mut cur_dir = self.root.clone();
        for (i, part) in parts.iter().enumerate() {
            let entries = self.read_dir_entries(src, &cur_dir).await?;
            let found = entries
                .into_iter()
                .find(|e| e.name.eq_ignore_ascii_case(part) || e.name.to_lowercase() == part.to_lowercase())
                .ok_or_else(|| DiscError::NotFound(rel_path.to_string()))?;

            if i + 1 == parts.len() {
                return Ok(found);
            }
            if !found.is_dir {
                return Err(DiscError::NotFound(rel_path.to_string()));
            }
            let lba = found
                .extents
                .first()
                .map(|(off, _)| (*off / self.block_size) as u32)
                .unwrap_or(0);
            cur_dir = DirLocation {
                lba,
                length: found.size as u32,
            };
        }
        Err(DiscError::NotFound(rel_path.to_string()))
    }

    /// Lists child names inside `rel_path` (case-insensitive).
    pub async fn list_dir(
        &self,
        src: &dyn IsoBlockSource,
        rel_path: &str,
    ) -> Result<Vec<String>, DiscError> {
        let entry = self.resolve_path(src, rel_path).await?;
        if !entry.is_dir {
            return Err(DiscError::NotFound(rel_path.to_string()));
        }
        let lba = entry
            .extents
            .first()
            .map(|(off, _)| (*off / self.block_size) as u32)
            .unwrap_or(0);
        let children = self
            .read_dir_entries(
                src,
                &DirLocation {
                    lba,
                    length: entry.size as u32,
                },
            )
            .await?;
        Ok(children.into_iter().map(|e| e.name).collect())
    }

    /// Recursively lists all file paths in the ISO (capped for safety).
    pub async fn list_all_files(&self, src: &dyn IsoBlockSource) -> Result<Vec<String>, DiscError> {
        const MAX_FILES: usize = 50_000;
        const MAX_DEPTH: usize = 32;

        let mut out = Vec::new();
        let mut stack: Vec<(String, DirLocation, usize)> =
            vec![(String::new(), self.root.clone(), 0)];

        while let Some((prefix, loc, depth)) = stack.pop() {
            if depth > MAX_DEPTH || out.len() >= MAX_FILES {
                continue;
            }
            let Ok(children) = self.read_dir_entries(src, &loc).await else {
                continue;
            };
            for ch in children {
                let full = if prefix.is_empty() {
                    ch.name.clone()
                } else {
                    format!("{prefix}/{}", ch.name)
                };
                if ch.is_dir {
                    let lba = ch
                        .extents
                        .first()
                        .map(|(off, _)| (*off / self.block_size) as u32)
                        .unwrap_or(0);
                    stack.push((
                        full,
                        DirLocation {
                            lba,
                            length: ch.size as u32,
                        },
                        depth + 1,
                    ));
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

fn validate_block_size(bs: u64) -> u64 {
    if bs.is_power_of_two() && (512..=8192).contains(&bs) {
        bs
    } else {
        ISO_SECTOR_SIZE
    }
}

fn parse_root_record(rec: &[u8]) -> Option<DirLocation> {
    if rec.len() < 34 || rec[0] < 34 {
        return None;
    }
    let lba = u32::from_le_bytes([rec[2], rec[3], rec[4], rec[5]]);
    let length = u32::from_le_bytes([rec[10], rec[11], rec[12], rec[13]]);
    if length == 0 {
        return None;
    }
    Some(DirLocation { lba, length })
}

fn strip_iso_version(s: &str) -> String {
    let without_ver = match s.rfind(';') {
        Some(idx) if s[idx + 1..].chars().all(|c| c.is_ascii_digit()) => &s[..idx],
        _ => s,
    };
    without_ver.trim_end_matches('.').to_string()
}

fn decode_iso9660_name(bytes: &[u8]) -> String {
    let raw = String::from_utf8_lossy(bytes);
    strip_iso_version(&raw)
}

fn decode_joliet_name(bytes: &[u8]) -> String {
    let even_len = bytes.len() & !1;
    let (decoded, _) = UTF_16BE.decode_without_bom_handling(&bytes[..even_len]);
    strip_iso_version(&decoded)
}
