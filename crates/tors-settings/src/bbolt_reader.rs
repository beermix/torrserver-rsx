//! Pure-Rust, strictly read-only Go `bbolt` v2 database reader.
//!
//! Never mutates the source database file. Handles:
//! - meta0 / meta1 selection by highest `txid` (with FNV-1a 64-bit checksum validation)
//! - branch pages (`flags == 1`)
//! - leaf pages (`flags == 2`)
//! - overflow pages (`overflow > 0`)
//! - sub-buckets (`eflags & 1 != 0`), including inline buckets (`root == 0`)

use std::collections::{BTreeMap, HashSet};
use std::fs::OpenOptions;
use std::io::{Cursor, Read, Seek, SeekFrom};
use std::path::Path;

use thiserror::Error;

const MAGIC: u32 = 0xED0C_DAED;
const EXPECTED_VERSION: u32 = 2;
const PAGE_HEADER_SIZE: usize = 16;
const BRANCH_ELEM_SIZE: usize = 16;
const LEAF_ELEM_SIZE: usize = 16;
const BUCKET_HEADER_SIZE: usize = 16;

const FLAG_BRANCH: u16 = 0x01;
const FLAG_LEAF: u16 = 0x02;
const FLAG_META: u16 = 0x04;
const BUCKET_LEAF_FLAG: u32 = 0x01;

const MAX_REASONABLE_PAGE_SIZE: usize = 1024 * 1024;
const MAX_OVERFLOW_PAGES: u64 = 1024 * 64;

#[derive(Debug, Error)]
pub enum BboltError {
    #[error("I/O error reading bbolt database: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid bbolt file: {0}")]
    InvalidFormat(String),
    #[error("out-of-bounds page reference: pgid={pgid}, overflow={overflow}, file_len={file_len}")]
    OutOfBounds {
        pgid: u64,
        overflow: u32,
        file_len: u64,
    },
    #[error("cycle detected traversing page {0}")]
    Cycle(u64),
}

#[derive(Debug, Clone)]
struct Meta {
    page_size: usize,
    root_pgid: u64,
    txid: u64,
    checksum_ok: bool,
}

/// Recursive representation of a `bbolt` bucket tree.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BboltBucket {
    pub entries: BTreeMap<Vec<u8>, Vec<u8>>,
    pub sub_buckets: BTreeMap<Vec<u8>, BboltBucket>,
}

impl BboltBucket {
    /// Looks up a child sub-bucket by UTF-8 name.
    pub fn bucket_str(&self, name: &str) -> Option<&BboltBucket> {
        self.sub_buckets.get(name.as_bytes())
    }

    /// Looks up a value inside this bucket by UTF-8 key.
    pub fn get_str(&self, key: &str) -> Option<&[u8]> {
        self.entries.get(key.as_bytes()).map(|v| v.as_slice())
    }

    /// Flattens all `(xpath, key, value)` entries in this tree using `/` as separator.
    pub fn flatten(&self) -> Vec<(String, Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        self.flatten_into("", &mut out);
        out
    }

    fn flatten_into(&self, prefix: &str, out: &mut Vec<(String, Vec<u8>, Vec<u8>)>) {
        if !prefix.is_empty() {
            for (k, v) in &self.entries {
                out.push((prefix.to_string(), k.clone(), v.clone()));
            }
        }
        for (bname, sub) in &self.sub_buckets {
            let bname_str = String::from_utf8_lossy(bname);
            let next_prefix = if prefix.is_empty() {
                bname_str.into_owned()
            } else {
                format!("{prefix}/{bname_str}")
            };
            sub.flatten_into(&next_prefix, out);
        }
    }

    /// Total count of leaf key/value entries across all nested buckets.
    pub fn total_entries(&self) -> usize {
        let sub: usize = self.sub_buckets.values().map(|b| b.total_entries()).sum();
        self.entries.len() + sub
    }
}

/// Opens a `bbolt` v2 file strictly read-only and reads all buckets and entries.
pub fn read_bbolt_file(path: &Path) -> Result<BboltBucket, BboltError> {
    let mut file = OpenOptions::new().read(true).write(false).open(path)?;
    read_bbolt_from_reader(&mut file)
}

/// Parses a `bbolt` v2 database from an in-memory byte slice.
pub fn read_bbolt_bytes(bytes: &[u8]) -> Result<BboltBucket, BboltError> {
    let mut cursor = Cursor::new(bytes);
    read_bbolt_from_reader(&mut cursor)
}

/// Parses a `bbolt` v2 database from any `Read + Seek` source.
pub fn read_bbolt_from_reader<R: Read + Seek>(reader: &mut R) -> Result<BboltBucket, BboltError> {
    let file_len = reader.seek(SeekFrom::End(0))?;
    if file_len < 1024 {
        return Err(BboltError::InvalidFormat("file too small for meta pages".into()));
    }

    let meta0 = read_meta(reader, 0, file_len);
    let meta1 = meta0
        .as_ref()
        .map(|m| m.page_size as u64)
        .and_then(|ps| read_meta(reader, ps, file_len))
        .or_else(|| read_meta(reader, 4096, file_len));

    let chosen = pick_meta(meta0, meta1)
        .ok_or_else(|| BboltError::InvalidFormat("no valid bbolt v2 meta page found".into()))?;

    let mut visited = HashSet::new();
    read_bucket_pages(reader, file_len, chosen.page_size, chosen.root_pgid, &mut visited)
}

fn fnv1a_64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn read_u16(buf: &[u8], off: usize) -> Result<u16, BboltError> {
    let slice = buf
        .get(off..off + 2)
        .ok_or_else(|| BboltError::InvalidFormat(format!("truncated u16 at offset {off}")))?;
    Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

fn read_u32(buf: &[u8], off: usize) -> Result<u32, BboltError> {
    let slice = buf
        .get(off..off + 4)
        .ok_or_else(|| BboltError::InvalidFormat(format!("truncated u32 at offset {off}")))?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64(buf: &[u8], off: usize) -> Result<u64, BboltError> {
    let slice = buf
        .get(off..off + 8)
        .ok_or_else(|| BboltError::InvalidFormat(format!("truncated u64 at offset {off}")))?;
    Ok(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

fn read_meta<R: Read + Seek>(reader: &mut R, offset: u64, file_len: u64) -> Option<Meta> {
    if offset + 80 > file_len {
        return None;
    }
    let mut buf = [0u8; 80];
    reader.seek(SeekFrom::Start(offset)).ok()?;
    reader.read_exact(&mut buf).ok()?;

    let flags = read_u16(&buf, 8).ok()?;
    if flags & FLAG_META == 0 {
        return None;
    }

    let magic = read_u32(&buf, 16).ok()?;
    let version = read_u32(&buf, 20).ok()?;
    let page_size = read_u32(&buf, 24).ok()? as usize;
    let root_pgid = read_u64(&buf, 32).ok()?;
    let txid = read_u64(&buf, 64).ok()?;
    let stored_csum = read_u64(&buf, 72).ok()?;

    if magic != MAGIC || version != EXPECTED_VERSION {
        return None;
    }
    if page_size < 512 || page_size > MAX_REASONABLE_PAGE_SIZE || !page_size.is_power_of_two() {
        return None;
    }
    let total_pages = file_len / (page_size as u64);
    if root_pgid >= total_pages {
        return None;
    }

    let checksum_ok = fnv1a_64(&buf[16..72]) == stored_csum;
    Some(Meta {
        page_size,
        root_pgid,
        txid,
        checksum_ok,
    })
}

fn pick_meta(m0: Option<Meta>, m1: Option<Meta>) -> Option<Meta> {
    match (m0, m1) {
        (Some(a), Some(b)) => {
            if a.checksum_ok && !b.checksum_ok {
                Some(a)
            } else if b.checksum_ok && !a.checksum_ok {
                Some(b)
            } else if a.txid >= b.txid {
                Some(a)
            } else {
                Some(b)
            }
        }
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn read_page<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    page_size: usize,
    pgid: u64,
) -> Result<Vec<u8>, BboltError> {
    let start = pgid
        .checked_mul(page_size as u64)
        .ok_or_else(|| BboltError::OutOfBounds {
            pgid,
            overflow: 0,
            file_len,
        })?;
    if start + PAGE_HEADER_SIZE as u64 > file_len {
        return Err(BboltError::OutOfBounds {
            pgid,
            overflow: 0,
            file_len,
        });
    }

    let mut hdr = [0u8; PAGE_HEADER_SIZE];
    reader.seek(SeekFrom::Start(start))?;
    reader.read_exact(&mut hdr)?;

    let overflow = read_u32(&hdr, 12)?;
    if overflow as u64 > MAX_OVERFLOW_PAGES {
        return Err(BboltError::InvalidFormat(format!(
            "unreasonable overflow page count {overflow} on pgid {pgid}"
        )));
    }
    let total_pages = 1u64 + overflow as u64;
    let total_bytes = total_pages
        .checked_mul(page_size as u64)
        .ok_or_else(|| BboltError::OutOfBounds {
            pgid,
            overflow,
            file_len,
        })?;
    if start + total_bytes > file_len {
        return Err(BboltError::OutOfBounds {
            pgid,
            overflow,
            file_len,
        });
    }

    let mut buf = vec![0u8; total_bytes as usize];
    reader.seek(SeekFrom::Start(start))?;
    reader.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_bucket_pages<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    page_size: usize,
    root_pgid: u64,
    visited: &mut HashSet<u64>,
) -> Result<BboltBucket, BboltError> {
    let mut bucket = BboltBucket::default();
    if root_pgid == 0 {
        return Ok(bucket);
    }
    let mut stack = vec![root_pgid];
    while let Some(pgid) = stack.pop() {
        if !visited.insert(pgid) {
            return Err(BboltError::Cycle(pgid));
        }
        let page = read_page(reader, file_len, page_size, pgid)?;
        parse_page_into(reader, file_len, page_size, &page, &mut bucket, &mut stack, visited)?;
    }
    Ok(bucket)
}

fn parse_page_into<R: Read + Seek>(
    reader: &mut R,
    file_len: u64,
    page_size: usize,
    page: &[u8],
    bucket: &mut BboltBucket,
    stack: &mut Vec<u64>,
    visited: &mut HashSet<u64>,
) -> Result<(), BboltError> {
    if page.len() < PAGE_HEADER_SIZE {
        return Err(BboltError::InvalidFormat("page shorter than header".into()));
    }
    let flags = read_u16(page, 8)?;
    let count = read_u16(page, 10)? as usize;

    match flags {
        FLAG_BRANCH => {
            let need = PAGE_HEADER_SIZE + count * BRANCH_ELEM_SIZE;
            if page.len() < need {
                return Err(BboltError::InvalidFormat(format!(
                    "branch page truncated: len={} need={need}",
                    page.len()
                )));
            }
            // Push in reverse so pop() visits children in ascending key order.
            for i in (0..count).rev() {
                let elem_off = PAGE_HEADER_SIZE + i * BRANCH_ELEM_SIZE;
                let child_pgid = read_u64(page, elem_off + 8)?;
                stack.push(child_pgid);
            }
        }
        FLAG_LEAF => {
            let need = PAGE_HEADER_SIZE + count * LEAF_ELEM_SIZE;
            if page.len() < need {
                return Err(BboltError::InvalidFormat(format!(
                    "leaf page truncated: len={} need={need}",
                    page.len()
                )));
            }
            for i in 0..count {
                let elem_off = PAGE_HEADER_SIZE + i * LEAF_ELEM_SIZE;
                let eflags = read_u32(page, elem_off)?;
                let pos = read_u32(page, elem_off + 4)? as usize;
                let ksize = read_u32(page, elem_off + 8)? as usize;
                let vsize = read_u32(page, elem_off + 12)? as usize;

                let key_start = elem_off
                    .checked_add(pos)
                    .ok_or_else(|| BboltError::InvalidFormat("key offset overflow".into()))?;
                let key_end = key_start
                    .checked_add(ksize)
                    .ok_or_else(|| BboltError::InvalidFormat("key end overflow".into()))?;
                let val_end = key_end
                    .checked_add(vsize)
                    .ok_or_else(|| BboltError::InvalidFormat("value end overflow".into()))?;

                if val_end > page.len() {
                    return Err(BboltError::InvalidFormat(format!(
                        "leaf entry out of bounds: val_end={val_end}, page_len={}",
                        page.len()
                    )));
                }

                let key = page[key_start..key_end].to_vec();
                let val = &page[key_end..val_end];

                if eflags & BUCKET_LEAF_FLAG != 0 {
                    if val.len() < BUCKET_HEADER_SIZE {
                        return Err(BboltError::InvalidFormat(
                            "sub-bucket value shorter than 16B header".into(),
                        ));
                    }
                    let sub_root = read_u64(val, 0)?;
                    let sub_bucket = if sub_root == 0 {
                        let inline_page = &val[BUCKET_HEADER_SIZE..];
                        let mut sub = BboltBucket::default();
                        if inline_page.len() >= PAGE_HEADER_SIZE {
                            let mut sub_stack = Vec::new();
                            parse_page_into(
                                reader,
                                file_len,
                                page_size,
                                inline_page,
                                &mut sub,
                                &mut sub_stack,
                                visited,
                            )?;
                            while let Some(pgid) = sub_stack.pop() {
                                if !visited.insert(pgid) {
                                    return Err(BboltError::Cycle(pgid));
                                }
                                let sub_page = read_page(reader, file_len, page_size, pgid)?;
                                parse_page_into(
                                    reader,
                                    file_len,
                                    page_size,
                                    &sub_page,
                                    &mut sub,
                                    &mut sub_stack,
                                    visited,
                                )?;
                            }
                        }
                        sub
                    } else {
                        read_bucket_pages(reader, file_len, page_size, sub_root, visited)?
                    };
                    bucket.sub_buckets.insert(key, sub_bucket);
                } else {
                    bucket.entries.insert(key, val.to_vec());
                }
            }
        }
        other => {
            return Err(BboltError::InvalidFormat(format!(
                "unexpected page flags: 0x{other:x}"
            )));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_meta_page(buf: &mut [u8], page_size: usize, pgid: u64, root_pgid: u64, txid: u64, valid_csum: bool) {
        let base = pgid as usize * page_size;
        buf[base..base + 8].copy_from_slice(&pgid.to_le_bytes());
        buf[base + 8..base + 10].copy_from_slice(&FLAG_META.to_le_bytes());
        buf[base + 16..base + 20].copy_from_slice(&MAGIC.to_le_bytes());
        buf[base + 20..base + 24].copy_from_slice(&EXPECTED_VERSION.to_le_bytes());
        buf[base + 24..base + 28].copy_from_slice(&(page_size as u32).to_le_bytes());
        buf[base + 32..base + 40].copy_from_slice(&root_pgid.to_le_bytes());
        buf[base + 64..base + 72].copy_from_slice(&txid.to_le_bytes());
        let csum = if valid_csum {
            fnv1a_64(&buf[base + 16..base + 72])
        } else {
            0xDEAD_BEEF
        };
        buf[base + 72..base + 80].copy_from_slice(&csum.to_le_bytes());
    }

    fn build_leaf_page(pgid: u64, overflow: u32, page_size: usize, items: &[(u32, &[u8], &[u8])]) -> Vec<u8> {
        let total = page_size * (1 + overflow as usize);
        let mut page = vec![0u8; total];
        page[0..8].copy_from_slice(&pgid.to_le_bytes());
        page[8..10].copy_from_slice(&FLAG_LEAF.to_le_bytes());
        page[10..12].copy_from_slice(&(items.len() as u16).to_le_bytes());
        page[12..16].copy_from_slice(&overflow.to_le_bytes());

        let mut data_off = PAGE_HEADER_SIZE + items.len() * LEAF_ELEM_SIZE;
        for (i, (eflags, k, v)) in items.iter().enumerate() {
            let elem_off = PAGE_HEADER_SIZE + i * LEAF_ELEM_SIZE;
            let pos = (data_off - elem_off) as u32;
            page[elem_off..elem_off + 4].copy_from_slice(&eflags.to_le_bytes());
            page[elem_off + 4..elem_off + 8].copy_from_slice(&pos.to_le_bytes());
            page[elem_off + 8..elem_off + 12].copy_from_slice(&(k.len() as u32).to_le_bytes());
            page[elem_off + 12..elem_off + 16].copy_from_slice(&(v.len() as u32).to_le_bytes());
            page[data_off..data_off + k.len()].copy_from_slice(k);
            data_off += k.len();
            page[data_off..data_off + v.len()].copy_from_slice(v);
            data_off += v.len();
        }
        page
    }

    #[test]
    fn reads_meta_txid_inline_bucket_branch_and_overflow() {
        let ps = 4096usize;
        // pages: 0=meta0(txid=1), 1=meta1(txid=5), 2=root leaf, 3=branch, 4=leaf(overflow=1 -> 4,5)
        let mut db = vec![0u8; ps * 6];
        write_meta_page(&mut db, ps, 0, 2, 1, true);
        write_meta_page(&mut db, ps, 1, 2, 5, true);

        // Inline sub-bucket for "Settings"
        let inline = build_leaf_page(0, 0, 128, &[(0, b"BitTorr", br#"{"CacheSize":123}"#)]);
        let mut inline_val = vec![0u8; 16 + inline.len()];
        inline_val[16..].copy_from_slice(&inline);

        // Sub-bucket for "Big" pointing to branch page 3
        let mut big_val = vec![0u8; 16];
        big_val[0..8].copy_from_slice(&3u64.to_le_bytes());

        let root_page = build_leaf_page(
            2,
            0,
            ps,
            &[
                (BUCKET_LEAF_FLAG, b"Big", &big_val),
                (BUCKET_LEAF_FLAG, b"Settings", &inline_val),
            ],
        );
        db[2 * ps..3 * ps].copy_from_slice(&root_page);

        // Branch page 3 -> child leaf page 4
        let b_off = 3 * ps;
        db[b_off..b_off + 8].copy_from_slice(&3u64.to_le_bytes());
        db[b_off + 8..b_off + 10].copy_from_slice(&FLAG_BRANCH.to_le_bytes());
        db[b_off + 10..b_off + 12].copy_from_slice(&1u16.to_le_bytes());
        db[b_off + 16..b_off + 20].copy_from_slice(&16u32.to_le_bytes()); // pos
        db[b_off + 20..b_off + 24].copy_from_slice(&1u32.to_le_bytes()); // ksize
        db[b_off + 24..b_off + 32].copy_from_slice(&4u64.to_le_bytes()); // child pgid
        db[b_off + 32] = b'a';

        // Overflow leaf page 4+5 with 5000-byte value
        let big_payload = vec![0xABu8; 5000];
        let big_leaf = build_leaf_page(4, 1, ps, &[(0, b"blob", &big_payload)]);
        db[4 * ps..6 * ps].copy_from_slice(&big_leaf);

        let root = read_bbolt_bytes(&db).unwrap();
        assert_eq!(
            root.bucket_str("Settings").unwrap().get_str("BitTorr").unwrap(),
            br#"{"CacheSize":123}"#
        );
        assert_eq!(
            root.bucket_str("Big").unwrap().get_str("blob").unwrap(),
            big_payload.as_slice()
        );
    }

    #[test]
    fn picks_valid_checksum_meta_over_corrupt_higher_txid() {
        let ps = 4096usize;
        let mut db = vec![0u8; ps * 4];
        write_meta_page(&mut db, ps, 0, 2, 2, true);
        write_meta_page(&mut db, ps, 1, 3, 99, false);

        let p2 = build_leaf_page(2, 0, ps, &[(0, b"k", b"good")]);
        let p3 = build_leaf_page(3, 0, ps, &[(0, b"k", b"bad")]);
        db[2 * ps..3 * ps].copy_from_slice(&p2);
        db[3 * ps..4 * ps].copy_from_slice(&p3);

        let root = read_bbolt_bytes(&db).unwrap();
        assert_eq!(root.get_str("k").unwrap(), b"good");
    }
}
