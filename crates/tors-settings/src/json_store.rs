//! Atomic JSON-file-backed `TorrServerDb` matching Go `settings.JsonDB`.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use serde_json::{Map, Value};

use crate::torrserver_db::TorrServerDb;

/// Stores each `xpath` in a lowercased `<xpath>.json` file (replacing `/` with `.`).
///
/// Writes are atomic (`tmp` + `sync_all` + `rename`). On `set`/`rem`, a corrupted JSON file is
/// preserved by moving it to `<name>.bad` before writing fresh data.
pub struct JsonDb {
    path: PathBuf,
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl JsonDb {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            path: dir.into(),
            locks: Mutex::new(HashMap::new()),
        }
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
                    tracing::warn!("{filename} is damaged, moved it to {filename}.bad");
                    Ok(Map::new())
                } else {
                    Err(JsonReadError::NotObject)
                }
            }
            Err(e) => Err(e),
        }
    }

    fn write_map_atomic(&self, filename: &str, map: &Map<String, Value>) -> std::io::Result<()> {
        fs::create_dir_all(&self.path)?;
        let full = self.path.join(filename);
        let tmp = self.path.join(format!("{filename}.tmp"));
        let bytes = serde_json::to_vec_pretty(map)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let write_res = write_file_sync(&tmp, &bytes).and_then(|_| fs::rename(&tmp, &full));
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

impl TorrServerDb for JsonDb {
    fn close_db(&self) {}

    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>> {
        let filename = Self::xpath_to_filename(xpath).ok()?;
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let root = self.read_json_map(&filename).ok()?;
        let val = root.get(name)?;
        serde_json::to_vec(val).ok()
    }

    fn set(&self, xpath: &str, name: &str, value: &[u8]) {
        let Ok(json_val) = serde_json::from_slice::<Value>(value) else {
            tracing::warn!("JsonDB: Set invalid JSON for {xpath}->{name}");
            return;
        };
        let Ok(filename) = Self::xpath_to_filename(xpath) else {
            return;
        };
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let Ok(mut root) = self.read_for_update(&filename) else {
            return;
        };
        root.insert(name.to_string(), json_val);
        let _ = self.write_map_atomic(&filename, &root);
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
        root.keys().cloned().collect()
    }

    fn rem(&self, xpath: &str, name: &str) {
        let Ok(filename) = Self::xpath_to_filename(xpath) else {
            return;
        };
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let Ok(mut root) = self.read_for_update(&filename) else {
            return;
        };
        root.remove(name);
        let _ = self.write_map_atomic(&filename, &root);
    }

    fn clear(&self, xpath: &str) {
        let Ok(filename) = Self::xpath_to_filename(xpath) else {
            return;
        };
        let lock = self.file_lock(&filename);
        let _guard = lock.lock();
        let _ = self.write_map_atomic(&filename, &Map::new());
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
        db.set("Settings", "BitTorr", br#"{"CacheSize":67108864}"#);
        db.set("Settings", "Other", br#"{"a":1}"#);

        let got = String::from_utf8(db.get("Settings", "BitTorr").unwrap()).unwrap();
        assert!(got.contains("67108864"));
        assert!(!dir.join("settings.json.tmp").exists());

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

        db.set("Settings", "BitTorr", br#"{"CacheSize":67108864}"#);
        assert_eq!(fs::read(dir.join("settings.json.bad")).unwrap(), damaged);
        let got = String::from_utf8(db.get("Settings", "BitTorr").unwrap()).unwrap();
        assert!(got.contains("67108864"));

        let _ = fs::remove_dir_all(&dir);
    }
}
