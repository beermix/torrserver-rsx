//! Atomic JSON-file-backed `TorrServerDb` matching Go `settings.JsonDB`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use parking_lot::Mutex;
use serde_json::{Map, Value};

use crate::torrserver_db::TorrServerDb;
use crate::viewed::{read_viewed_indexes, serialize_viewed_indexes};

fn is_hash_xpath(xpath: &str) -> bool {
    matches!(
        xpath.trim().to_ascii_lowercase().as_str(),
        "viewed" | "torrents" | "disccache"
    )
}

fn norm_hash_key(name: &str) -> String {
    name.trim().to_ascii_lowercase()
}

/// Stores each `xpath` in a lowercased `<xpath>.json` file (replacing `/` with `.`).
///
/// Writes are atomic (`tmp` + `sync_all` + `rename` + parent dir `fsync`). Empty maps delete the
/// underlying JSON file instead of leaving a 2-byte `{}` stub. On `set`/`rem`, a corrupted JSON
/// file is preserved by moving it to `<name>.bad` before writing fresh data.
pub struct JsonDb {
    path: PathBuf,
    read_only: bool,
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl JsonDb {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self::new_with_read_only(dir, false)
    }

    pub fn new_with_read_only(dir: impl Into<PathBuf>, read_only: bool) -> Self {
        Self {
            path: dir.into(),
            read_only,
            locks: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    pub fn base_path(&self) -> &Path {
        &self.path
    }

    pub fn xpath_to_filename(xpath: &str) -> Result<String, &'static str> {
        let parts: Vec<&str> = xpath.split('/').collect();
        if parts.is_empty() || xpath.is_empty() {
            return Err("xPath has no components");
        }
        Ok(format!("{}.json", parts.join(".").to_lowercase()))
    }

    pub fn file_lock(&self, filename: &str) -> Arc<Mutex<()>> {
        let mut map = self.locks.lock();
        map.entry(filename.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn read_json_map(&self, filename: &str) -> Result<Map<String, Value>, JsonReadError> {
        let full = self.path.join(filename);
        let data = match fs::read(&full) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Map::new()),
            Err(e) => {
                tracing::warn!("JsonDB: read({filename}) error: {e}");
                return Err(JsonReadError::Io(e));
            }
        };
        let value: Value = serde_json::from_slice(&data).map_err(|e| {
            tracing::warn!(
                "JsonDB: parse({filename}) error ({} bytes): {e}",
                data.len()
            );
            JsonReadError::BadJson(e)
        })?;
        match value {
            Value::Object(map) => Ok(map),
            _ => Err(JsonReadError::NotObject),
        }
    }

    fn read_for_update(&self, filename: &str) -> Result<Map<String, Value>, JsonReadError> {
        match self.read_json_map(filename) {
            Ok(map) => Ok(map),
            Err(JsonReadError::BadJson(_)) | Err(JsonReadError::NotObject) => {
                let full = self.path.join(filename);
                let bad = self.path.join(format!("{filename}.bad"));
                if fs::rename(&full, &bad).is_ok() {
                    let _ = sync_parent_dir(&self.path);
                    tracing::warn!("{filename} is damaged, moved it to {filename}.bad");
                    Ok(Map::new())
                } else {
                    Err(JsonReadError::NotObject)
                }
            }
            Err(e) => Err(e),
        }
    }

    fn remove_file_if_exists(&self, filename: &str) -> std::io::Result<()> {
        let full = self.path.join(filename);
        match fs::remove_file(&full) {
            Ok(()) => {
                sync_parent_dir(&self.path)?;
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn write_map_atomic(&self, filename: &str, map: &Map<String, Value>) -> std::io::Result<()> {
        if map.is_empty() {
            return self.remove_file_if_exists(filename);
        }
        fs::create_dir_all(&self.path)?;
        let full = self.path.join(filename);
        let tmp = self.path.join(format!("{filename}.tmp"));
        let bytes = serde_json::to_vec_pretty(map)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let write_res = write_file_sync(&tmp, &bytes)
            .and_then(|_| fs::rename(&tmp, &full))
            .and_then(|_| sync_parent_dir(&self.path));
        if let Err(e) = &write_res {
            let _ = fs::remove_file(&tmp);
            tracing::warn!("JsonDB: write_map_atomic({}): {e}", full.display());
        }
        write_res
    }
}

#[derive(Debug)]
#[allow(dead_code)]
enum JsonReadError {
    Io(std::io::Error),
    BadJson(serde_json::Error),
    NotObject,
}

impl std::fmt::Display for JsonReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::BadJson(e) => write!(f, "invalid json: {e}"),
            Self::NotObject => write!(f, "json root is not an object"),
        }
    }
}

impl std::error::Error for JsonReadError {}

pub(crate) fn write_file_sync(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    f.write_all(data)?;
    f.sync_all()?;
    Ok(())
}

#[cfg(unix)]
fn sync_parent_dir(dir: &Path) -> std::io::Result<()> {
    if let Ok(d) = fs::File::open(dir) {
        d.sync_all()?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn sync_parent_dir(_dir: &Path) -> std::io::Result<()> {
    Ok(())
}

impl TorrServerDb for JsonDb {
    fn close_db(&self) {}

    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>> {
        let filename = Self::xpath_to_filename(xpath).ok()?;
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let root = self.read_json_map(&filename).ok()?;
        if !is_hash_xpath(xpath) {
            let val = root.get(name)?;
            return serde_json::to_vec(val).ok();
        }
        let norm = norm_hash_key(name);
        if norm.is_empty() {
            return None;
        }
        // Fast path: collect case-insensitive matches so legacy uppercase keys in viewed.json
        // are always found (and merged if both uppercase and lowercase copies exist).
        let matches: Vec<&Value> = root
            .iter()
            .filter(|(k, _)| k.trim().eq_ignore_ascii_case(&norm))
            .map(|(_, v)| v)
            .collect();
        match matches.as_slice() {
            [] => None,
            [single] => serde_json::to_vec(single).ok(),
            many if xpath.trim().eq_ignore_ascii_case("viewed") => {
                let mut merged: BTreeMap<i32, f64> = BTreeMap::new();
                for val in many {
                    if let Ok(bytes) = serde_json::to_vec(val) {
                        for (idx, tc) in read_viewed_indexes(Some(&bytes)) {
                            merged
                                .entry(idx)
                                .and_modify(|cur| {
                                    if tc > *cur {
                                        *cur = tc;
                                    }
                                })
                                .or_insert(tc);
                        }
                    }
                }
                serialize_viewed_indexes(&merged).ok()
            }
            many => {
                let exact = root.get(&norm).unwrap_or(many[0]);
                serde_json::to_vec(exact).ok()
            }
        }
    }

    fn set(&self, xpath: &str, name: &str, value: &[u8]) -> Result<()> {
        if self.read_only {
            tracing::debug!("JsonDB.set: read-only mode, ignoring {xpath}/{name}");
            return Ok(());
        }
        let json_val = serde_json::from_slice::<Value>(value)
            .with_context(|| format!("JsonDB: invalid JSON for {xpath}->{name}"))?;
        let filename = Self::xpath_to_filename(xpath).map_err(|e| anyhow::anyhow!("{e}"))?;
        let hash_domain = is_hash_xpath(xpath);
        let target_key = if hash_domain {
            norm_hash_key(name)
        } else {
            name.to_string()
        };
        if target_key.is_empty() {
            return Ok(());
        }
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let mut root = self
            .read_for_update(&filename)
            .with_context(|| format!("JsonDB: read_for_update({filename})"))?;
        if hash_domain {
            root.retain(|k, _| !k.trim().eq_ignore_ascii_case(&target_key));
        }
        root.insert(target_key, json_val);
        self.write_map_atomic(&filename, &root)
            .with_context(|| format!("JsonDB: write_map_atomic({filename})"))
    }

    fn set_many(&self, xpath: &str, entries: &[(&str, &[u8])]) -> Result<()> {
        if self.read_only || entries.is_empty() {
            return Ok(());
        }
        let filename = Self::xpath_to_filename(xpath).map_err(|e| anyhow::anyhow!("{e}"))?;
        let hash_domain = is_hash_xpath(xpath);
        let mut parsed = Vec::with_capacity(entries.len());
        for (name, value) in entries {
            let key = if hash_domain {
                norm_hash_key(name)
            } else {
                (*name).to_string()
            };
            if key.is_empty() {
                continue;
            }
            let val = serde_json::from_slice::<Value>(value)
                .with_context(|| format!("JsonDB: invalid JSON for {xpath}->{name}"))?;
            parsed.push((key, val));
        }
        if parsed.is_empty() {
            return Ok(());
        }
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let mut root = self
            .read_for_update(&filename)
            .with_context(|| format!("JsonDB: read_for_update({filename})"))?;
        for (name, val) in parsed {
            if hash_domain {
                root.retain(|k, _| !k.trim().eq_ignore_ascii_case(&name));
            }
            root.insert(name, val);
        }
        self.write_map_atomic(&filename, &root)
            .with_context(|| format!("JsonDB: write_map_atomic({filename})"))
    }

    fn list(&self, xpath: &str) -> Vec<String> {
        let Ok(filename) = Self::xpath_to_filename(xpath) else {
            return Vec::new();
        };
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let Ok(root) = self.read_json_map(&filename) else {
            return Vec::new();
        };
        if is_hash_xpath(xpath) {
            let unique: BTreeSet<String> = root
                .keys()
                .map(|k| norm_hash_key(k))
                .filter(|k| !k.is_empty())
                .collect();
            return unique.into_iter().collect();
        }
        root.keys().cloned().collect()
    }

    fn rem(&self, xpath: &str, name: &str) -> Result<bool> {
        if self.read_only {
            tracing::debug!("JsonDB.rem: read-only mode, ignoring {xpath}/{name}");
            return Ok(false);
        }
        let filename = Self::xpath_to_filename(xpath).map_err(|e| anyhow::anyhow!("{e}"))?;
        let hash_domain = is_hash_xpath(xpath);
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let mut root = self
            .read_for_update(&filename)
            .with_context(|| format!("JsonDB: read_for_update({filename})"))?;
        let removed = if hash_domain {
            let norm = norm_hash_key(name);
            let before = root.len();
            root.retain(|k, _| !k.trim().eq_ignore_ascii_case(&norm));
            root.len() < before
        } else {
            root.remove(name).is_some()
        };
        if !removed {
            return Ok(false);
        }
        self.write_map_atomic(&filename, &root)
            .with_context(|| format!("JsonDB: write_map_atomic({filename})"))?;
        Ok(true)
    }

    fn rem_many(&self, xpath: &str, names: &[&str]) -> Result<usize> {
        if self.read_only || names.is_empty() {
            return Ok(0);
        }
        let filename = Self::xpath_to_filename(xpath).map_err(|e| anyhow::anyhow!("{e}"))?;
        let hash_domain = is_hash_xpath(xpath);
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let mut root = self
            .read_for_update(&filename)
            .with_context(|| format!("JsonDB: read_for_update({filename})"))?;
        let mut removed = 0usize;
        if hash_domain {
            let targets: BTreeSet<String> = names
                .iter()
                .map(|n| norm_hash_key(n))
                .filter(|n| !n.is_empty())
                .collect();
            let before = root.len();
            root.retain(|k, _| !targets.contains(&norm_hash_key(k)));
            removed = before - root.len();
        } else {
            for name in names {
                if root.remove(*name).is_some() {
                    removed += 1;
                }
            }
        }
        if removed == 0 {
            return Ok(0);
        }
        self.write_map_atomic(&filename, &root)
            .with_context(|| format!("JsonDB: write_map_atomic({filename})"))?;
        Ok(removed)
    }

    fn clear(&self, xpath: &str) -> Result<()> {
        if self.read_only {
            tracing::debug!("JsonDB.clear: read-only mode, ignoring {xpath}");
            return Ok(());
        }
        let filename = Self::xpath_to_filename(xpath).map_err(|e| anyhow::anyhow!("{e}"))?;
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        self.remove_file_if_exists(&filename)
            .with_context(|| format!("JsonDB: remove({filename})"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("tors_jsondb_{tag}_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn set_keeps_other_entries_and_cleans_tmp() {
        let dir = temp_dir("keep");
        let db = JsonDb::new(&dir);
        db.set("Settings", "BitTorr", br#"{"CacheSize":67108864}"#).unwrap();
        db.set("Settings", "Other", br#"{"a":1}"#).unwrap();

        let got = String::from_utf8(db.get("Settings", "BitTorr").unwrap()).unwrap();
        assert!(got.contains("67108864"));
        assert!(!dir.join("settings.json.tmp").exists());

        // Removing the last entries deletes the file instead of leaving `{}`.
        assert!(db.rem("Settings", "BitTorr").unwrap());
        assert!(!db.rem("Settings", "Missing").unwrap());
        assert!(db.rem("Settings", "Other").unwrap());
        assert!(!dir.join("settings.json").exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clear_deletes_json_file_and_read_only_blocks_writes() {
        let dir = temp_dir("clear_ro");
        let db = JsonDb::new(&dir);
        db.set("Viewed", "aaaa", br#"{"1":10.0}"#).unwrap();
        assert!(dir.join("viewed.json").exists());

        let ro = JsonDb::new_with_read_only(&dir, true);
        ro.set("Viewed", "bbbb", br#"{"1":20.0}"#).unwrap();
        assert!(ro.get("Viewed", "bbbb").is_none());
        ro.clear("Viewed").unwrap();
        assert!(dir.join("viewed.json").exists());

        db.clear("Viewed").unwrap();
        assert!(!dir.join("viewed.json").exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn set_moves_damaged_file_aside() {
        let dir = temp_dir("damaged");
        let path = dir.join("settings.json");
        let damaged = br#"{"BitTorr": {"CacheSize": 1073741824}, "waf": {"Allow"#;
        fs::write(&path, damaged).unwrap();

        let db = JsonDb::new(&dir);
        assert!(db.get("Settings", "BitTorr").is_none());
        assert_eq!(fs::read(&path).unwrap(), damaged);

        db.set("Settings", "BitTorr", br#"{"CacheSize":67108864}"#).unwrap();
        assert_eq!(fs::read(dir.join("settings.json.bad")).unwrap(), damaged);
        let got = String::from_utf8(db.get("Settings", "BitTorr").unwrap()).unwrap();
        assert!(got.contains("67108864"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn hash_domains_are_case_insensitive_and_deduplicated() {
        let dir = temp_dir("hash_case");
        let hash_upper = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let hash_lower = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        fs::write(
            dir.join("viewed.json"),
            format!(r#"{{"{hash_upper}":{{"1":10.5}},"{hash_lower}":{{"2":22.0}}}}"#),
        )
        .unwrap();

        let db = JsonDb::new(&dir);
        assert_eq!(db.list("Viewed"), vec![hash_lower.to_string()]);
        let merged = db.get("Viewed", hash_lower).unwrap();
        let map = read_viewed_indexes(Some(&merged));
        assert_eq!(map.get(&1), Some(&10.5));
        assert_eq!(map.get(&2), Some(&22.0));

        // Writing lowercase replaces any legacy uppercase duplicate cleanly.
        db.set("Viewed", hash_lower, br#"{"1":55.0}"#).unwrap();
        let raw = fs::read_to_string(dir.join("viewed.json")).unwrap();
        assert!(!raw.contains(hash_upper));
        assert!(raw.contains(hash_lower));

        // Removing lowercase also removes uppercase keys and deletes the file when empty.
        fs::write(
            dir.join("viewed.json"),
            format!(r#"{{"{hash_upper}":{{"1":10.5}}}}"#),
        )
        .unwrap();
        assert!(db.rem("Viewed", hash_lower).unwrap());
        assert!(!dir.join("viewed.json").exists());

        let _ = fs::remove_dir_all(&dir);
    }
}
