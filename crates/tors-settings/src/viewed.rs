//! Viewed file tracking and playback timecodes matching Go `settings.Viewed`.
//!
//! Supports both the current format (`{"1": 123.4}`) and the legacy Go format (`{"1": {}}`).

use std::collections::BTreeMap;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::torrserver_db::TorrServerDb;

/// A single viewed file entry matching Go `settings.Viewed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Viewed {
    pub hash: String,
    pub file_index: i32,
    #[serde(default)]
    pub timecode: f64,
}

/// Parses a `Viewed` bucket value JSON supporting both `{"1": 123.4}` and legacy `{"1": {}}`.
pub fn read_viewed_indexes(buf: Option<&[u8]>) -> BTreeMap<i32, f64> {
    let mut out = BTreeMap::new();
    let Some(bytes) = buf else {
        return out;
    };
    if bytes.is_empty() {
        return out;
    }

    if let Ok(map) = serde_json::from_slice::<BTreeMap<String, f64>>(bytes) {
        for (k, v) in map {
            if let Ok(idx) = k.parse::<i32>() {
                out.insert(idx, v);
            }
        }
        return out;
    }

    if let Ok(Value::Object(obj)) = serde_json::from_slice::<Value>(bytes) {
        for (k, v) in obj {
            let Ok(idx) = k.parse::<i32>() else {
                continue;
            };
            let tc = match v {
                Value::Number(n) => n.as_f64().unwrap_or(0.0),
                Value::Object(_) | Value::Null => 0.0,
                _ => 0.0,
            };
            out.insert(idx, tc);
        }
    }

    out
}

/// Serializes a viewed index map back to JSON (`{"1": 123.4}`).
pub fn serialize_viewed_indexes(map: &BTreeMap<i32, f64>) -> Result<Vec<u8>, serde_json::Error> {
    let str_map: BTreeMap<String, f64> = map.iter().map(|(k, v)| (k.to_string(), *v)).collect();
    serde_json::to_vec(&str_map)
}

/// Records a file as viewed in `db`, storing `timecode` only when `track_timecode` is true.
pub fn set_viewed(db: &dyn TorrServerDb, vv: &Viewed, track_timecode: bool) -> Result<()> {
    let hash = vv.hash.trim().to_ascii_lowercase();
    if hash.is_empty() {
        return Ok(());
    }
    let val = if track_timecode { vv.timecode } else { 0.0 };
    let existing = db.get("Viewed", &hash);
    let mut m = read_viewed_indexes(existing.as_deref());
    m.insert(vv.file_index, val);
    let buf = serialize_viewed_indexes(&m)?;
    db.set("Viewed", &hash, &buf)
}

/// Removes a single file index (or all entries for `vv.hash` when `file_index == -1`).
/// When removing the last remaining file index for a hash, deletes the key completely
/// instead of leaving an empty `{}` tombstone.
pub fn rem_viewed(db: &dyn TorrServerDb, vv: &Viewed) -> Result<()> {
    let hash = vv.hash.trim().to_ascii_lowercase();
    if hash.is_empty() {
        return Ok(());
    }
    if vv.file_index == -1 {
        let _ = db.rem("Viewed", &hash)?;
        return Ok(());
    }
    let existing = db.get("Viewed", &hash);
    let mut m = read_viewed_indexes(existing.as_deref());
    if m.remove(&vv.file_index).is_none() {
        return Ok(());
    }
    if m.is_empty() {
        let _ = db.rem("Viewed", &hash)?;
    } else {
        let buf = serialize_viewed_indexes(&m)?;
        db.set("Viewed", &hash, &buf)?;
    }
    Ok(())
}

/// Lists viewed entries for a specific `hash`, or all hashes when `hash` is empty.
pub fn list_viewed(db: &dyn TorrServerDb, hash: &str) -> Vec<Viewed> {
    let mut ret = Vec::new();
    let norm = hash.trim().to_ascii_lowercase();
    if !norm.is_empty() {
        let buf = db.get("Viewed", &norm);
        if let Some(bytes) = buf.as_deref()
            && !bytes.is_empty()
        {
            for (idx, tc) in read_viewed_indexes(Some(bytes)) {
                ret.push(Viewed {
                    hash: norm.clone(),
                    file_index: idx,
                    timecode: tc,
                });
            }
        }
        return ret;
    }

    for key in db.list("Viewed") {
        let buf = db.get("Viewed", &key);
        if let Some(bytes) = buf.as_deref()
            && !bytes.is_empty()
        {
            let norm_key = key.to_ascii_lowercase();
            for (idx, tc) in read_viewed_indexes(Some(bytes)) {
                ret.push(Viewed {
                    hash: norm_key.clone(),
                    file_index: idx,
                    timecode: tc,
                });
            }
        }
    }
    ret
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_new_and_legacy_viewed_formats() {
        let m_new = read_viewed_indexes(Some(br#"{"1":123.4,"2":0}"#));
        assert_eq!(m_new.get(&1), Some(&123.4));
        assert_eq!(m_new.get(&2), Some(&0.0));

        let m_legacy = read_viewed_indexes(Some(br#"{"1":{},"5":{}}"#));
        assert_eq!(m_legacy.get(&1), Some(&0.0));
        assert_eq!(m_legacy.get(&5), Some(&0.0));

        let m_mixed = read_viewed_indexes(Some(br#"{"1":42.5,"2":{}}"#));
        assert_eq!(m_mixed.get(&1), Some(&42.5));
        assert_eq!(m_mixed.get(&2), Some(&0.0));
    }
}
