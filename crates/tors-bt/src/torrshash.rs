//! Compact `torrs://` Base62 + zlib metadata token codec.
//!
//! Wire-compatible 1:1 port of Go `server/torrshash/*.go`.

use std::fmt;
use std::io::{Read, Write};

use anyhow::{Context, Result, bail};
use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use serde::{Deserialize, Serialize};

const BASE62_ALPHABET: &[u8; 62] =
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Field tag matching Go `torrshash.Tag`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum Tag {
    Title = 0,
    Poster = 1,
    Tracker = 2,
    Category = 3,
    Size = 4,
}

impl Tag {
    pub fn from_u8(b: u8) -> Option<Self> {
        match b {
            0 => Some(Self::Title),
            1 => Some(Self::Poster),
            2 => Some(Self::Tracker),
            3 => Some(Self::Category),
            4 => Some(Self::Size),
            _ => None,
        }
    }

    pub fn is_binary(self) -> bool {
        matches!(self, Self::Size)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Title => "Title",
            Self::Poster => "Poster",
            Self::Tracker => "Tracker",
            Self::Category => "Category",
            Self::Size => "Size",
        }
    }
}

impl fmt::Display for Tag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    pub tag: Tag,
    pub value: String,
}

impl Field {
    pub fn new(tag: Tag, value: impl Into<String>) -> Self {
        Self {
            tag,
            value: value.into(),
        }
    }

    fn write_to<W: Write>(&self, writer: &mut W) -> Result<()> {
        let value = self.value.trim();
        if value.is_empty() {
            return Ok(());
        }
        if self.tag.is_binary() && value == "0" {
            return Ok(());
        }

        if self.tag.is_binary() {
            let v: i64 = value
                .parse()
                .with_context(|| format!("invalid binary size field: {value:?}"))?;
            if v == 0 {
                return Ok(());
            }
            writer.write_all(&[self.tag as u8])?;
            writer.write_all(&v.to_le_bytes())?;
            return Ok(());
        }

        let bytes = value.as_bytes();
        let len = u16::try_from(bytes.len())
            .map_err(|_| anyhow::anyhow!("torrshash field too long: {} bytes", bytes.len()))?;
        writer.write_all(&[self.tag as u8])?;
        writer.write_all(&len.to_le_bytes())?;
        writer.write_all(bytes)?;
        Ok(())
    }

    fn read_from<R: Read>(reader: &mut R) -> Result<Option<Self>> {
        let mut tag_buf = [0u8; 1];
        match reader.read(&mut tag_buf)? {
            0 => return Ok(None),
            1 => {}
            _ => unreachable!(),
        }
        let tag = Tag::from_u8(tag_buf[0])
            .ok_or_else(|| anyhow::anyhow!("unknown torrshash tag: {}", tag_buf[0]))?;

        if tag.is_binary() {
            let mut vbuf = [0u8; 8];
            reader.read_exact(&mut vbuf)?;
            let v = i64::from_le_bytes(vbuf);
            return Ok(Some(Self::new(tag, v.to_string())));
        }

        let mut len_buf = [0u8; 2];
        reader.read_exact(&mut len_buf)?;
        let len = u16::from_le_bytes(len_buf) as usize;
        let mut val_buf = vec![0u8; len];
        reader.read_exact(&mut val_buf)?;
        let s = String::from_utf8(val_buf).context("invalid UTF-8 in torrshash field")?;
        Ok(Some(Self::new(tag, s)))
    }
}

/// Decoded `torrs://` compact token.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrsHash {
    pub hash: String,
    pub fields: Vec<Field>,
}

impl TorrsHash {
    pub fn new(hash: impl Into<String>) -> Self {
        Self {
            hash: hash.into(),
            fields: Vec::new(),
        }
    }

    pub fn add_field(&mut self, tag: Tag, value: impl Into<String>) {
        self.fields.push(Field::new(tag, value));
    }

    pub fn title(&self) -> &str {
        self.fields
            .iter()
            .find(|f| f.tag == Tag::Title)
            .map(|f| f.value.as_str())
            .unwrap_or("")
    }

    pub fn poster(&self) -> &str {
        self.fields
            .iter()
            .find(|f| f.tag == Tag::Poster)
            .map(|f| f.value.as_str())
            .unwrap_or("")
    }

    pub fn category(&self) -> &str {
        self.fields
            .iter()
            .find(|f| f.tag == Tag::Category)
            .map(|f| f.value.as_str())
            .unwrap_or("")
    }

    pub fn size(&self) -> i64 {
        self.fields
            .iter()
            .find(|f| f.tag == Tag::Size)
            .and_then(|f| f.value.parse().ok())
            .unwrap_or(0)
    }

    pub fn trackers(&self) -> Vec<String> {
        self.fields
            .iter()
            .filter(|f| f.tag == Tag::Tracker)
            .map(|f| f.value.clone())
            .collect()
    }
}

impl fmt::Display for TorrsHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hash: {}", self.hash)?;
        for field in &self.fields {
            write!(f, " {}: {}", field.tag, field.value)?;
        }
        Ok(())
    }
}

/// Returns true iff `s` (trimmed) is non-empty ASCII alphanumeric Base62.
pub fn is_base62(s: &str) -> bool {
    let s = s.trim();
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Encodes arbitrary bytes into Base62 matching Go `big.Int.SetBytes(b)` + base-62 division.
pub fn encode62(bytes: &[u8]) -> String {
    // Strip leading zeros to match Go big.Int.SetBytes semantics.
    let mut num: Vec<u8> = bytes.iter().copied().skip_while(|&b| b == 0).collect();
    if num.is_empty() {
        return String::new();
    }

    let mut out = Vec::new();
    while !num.is_empty() {
        let mut rem: u32 = 0;
        let mut next = Vec::with_capacity(num.len());
        for &byte in &num {
            let acc = (rem << 8) | u32::from(byte);
            let q = (acc / 62) as u8;
            rem = acc % 62;
            if !next.is_empty() || q != 0 {
                next.push(q);
            }
        }
        out.push(BASE62_ALPHABET[rem as usize]);
        num = next;
    }
    out.reverse();
    String::from_utf8(out).expect("BASE62_ALPHABET is ASCII")
}

/// Decodes a Base62 string into big-endian bytes matching Go `Decode62`.
pub fn decode62(s: &str) -> Result<Vec<u8>> {
    let s = s.trim();
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let mut bytes: Vec<u8> = Vec::new();
    for b in s.bytes() {
        let digit = match b {
            b'0'..=b'9' => (b - b'0') as u32,
            b'A'..=b'Z' => (b - b'A' + 10) as u32,
            b'a'..=b'z' => (b - b'a' + 36) as u32,
            _ => bail!("invalid base62 character: {:?}", b as char),
        };
        let mut carry = digit;
        for byte in bytes.iter_mut().rev() {
            let val = u32::from(*byte) * 62 + carry;
            *byte = (val & 0xff) as u8;
            carry = val >> 8;
        }
        while carry > 0 {
            bytes.insert(0, (carry & 0xff) as u8);
            carry >>= 8;
        }
    }
    Ok(bytes)
}

/// Packs `TorrsHash` into raw zlib-compressed bytes.
pub fn pack_bytes(th: &TorrsHash) -> Result<Vec<u8>> {
    let hash_bytes = hex::decode(th.hash.trim()).context("invalid hex infohash in TorrsHash")?;
    if hash_bytes.len() != 20 {
        bail!("expected 20-byte infohash, got {}", hash_bytes.len());
    }

    let mut enc = ZlibEncoder::new(Vec::new(), Compression::best());
    enc.write_all(&hash_bytes)?;
    for field in &th.fields {
        field.write_to(&mut enc)?;
    }
    let compressed = enc.finish()?;
    Ok(compressed)
}

/// Packs `TorrsHash` into a Base62 string token.
pub fn pack(th: &TorrsHash) -> Result<String> {
    let data = pack_bytes(th)?;
    Ok(encode62(&data))
}

/// Unpacks raw zlib-compressed bytes into `TorrsHash`.
pub fn unpack_bytes(data: &[u8]) -> Result<TorrsHash> {
    let mut dec = ZlibDecoder::new(data);
    let mut hash_buf = [0u8; 20];
    dec.read_exact(&mut hash_buf)
        .context("failed to read 20-byte infohash from torrshash payload")?;

    let mut th = TorrsHash::new(hex::encode(hash_buf));
    while let Some(field) = Field::read_from(&mut dec)? {
        th.fields.push(field);
    }
    Ok(th)
}

/// Unpacks a Base62 token (with optional `torrs://` prefix) into `TorrsHash`.
pub fn unpack(token: &str) -> Result<TorrsHash> {
    let token = token.trim();
    let token = token.strip_prefix("torrs://").unwrap_or(token);
    let data = decode62(token)?;
    unpack_bytes(&data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base62_roundtrip() {
        let sample = b"\x78\xda\x01\x02\x03\xff\x00\xfe\x42";
        let enc = encode62(sample);
        assert!(is_base62(&enc));
        let dec = decode62(&enc).unwrap();
        assert_eq!(dec, sample);
    }

    #[test]
    fn pack_unpack_roundtrip() {
        let mut th = TorrsHash::new("a621779b5e3d486e127c3efbca9b6f8d135f52e5");
        th.add_field(Tag::Title, "Test Movie (2025)");
        th.add_field(Tag::Poster, "https://example.com/poster.jpg");
        th.add_field(Tag::Category, "movie");
        th.add_field(Tag::Size, "1073741824");
        th.add_field(Tag::Tracker, "http://retracker.local/announce");
        th.add_field(Tag::Tracker, "udp://tracker.opentrackr.org:1337/announce");

        let token = pack(&th).unwrap();
        assert!(is_base62(&token));

        let unpacked = unpack(&format!("torrs://{token}")).unwrap();
        assert_eq!(unpacked.hash, th.hash);
        assert_eq!(unpacked.title(), "Test Movie (2025)");
        assert_eq!(unpacked.poster(), "https://example.com/poster.jpg");
        assert_eq!(unpacked.category(), "movie");
        assert_eq!(unpacked.size(), 1073741824);
        assert_eq!(
            unpacked.trackers(),
            vec![
                "http://retracker.local/announce".to_string(),
                "udp://tracker.opentrackr.org:1337/announce".to_string()
            ]
        );
    }
}
