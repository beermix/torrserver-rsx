//! Read-through cache wrapper matching Go `settings.DBReadCache`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::RwLock;

use crate::torrserver_db::TorrServerDb;

/// Caches `get` and `list` results in memory and enforces read-only write suppression.
pub struct DbReadCache {
    db: RwLock<Option<Arc<dyn TorrServerDb>>>,
    read_only: AtomicBool,
    list_cache: RwLock<Option<HashMap<String, Vec<String>>>>,
    data_cache: RwLock<Option<HashMap<(String, String), Option<Vec<u8>>>>>,
}

impl DbReadCache {
    pub fn new(db: Arc<dyn TorrServerDb>, read_only: bool) -> Self {
        Self {
            db: RwLock::new(Some(db)),
            read_only: AtomicBool::new(read_only),
            list_cache: RwLock::new(Some(HashMap::new())),
            data_cache: RwLock::new(Some(HashMap::new())),
        }
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Relaxed)
    }

    pub fn set_read_only(&self, read_only: bool) {
        self.read_only.store(read_only, Ordering::Relaxed);
    }

    /// Drops all cached reads so subsequent calls re-read from the underlying DB.
    pub fn invalidate_all(&self) {
        if let Some(lc) = self.list_cache.write().as_mut() {
            lc.clear();
        }
        if let Some(dc) = self.data_cache.write().as_mut() {
            dc.clear();
        }
    }
}

impl TorrServerDb for DbReadCache {
    fn close_db(&self) {
        let db = self.db.write().take();
        *self.list_cache.write() = None;
        *self.data_cache.write() = None;
        if let Some(db) = db {
            db.close_db();
        }
    }

    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>> {
        let key = (xpath.to_string(), name.to_string());
        {
            let guard = self.data_cache.read();
            let cache = guard.as_ref()?;
            if let Some(cached) = cache.get(&key) {
                return cached.clone();
            }
        }
        let db = self.db.read().clone()?;
        let data = db.get(xpath, name);
        if let Some(cache) = self.data_cache.write().as_mut() {
            cache.insert(key, data.clone());
        }
        data
    }

    fn set(&self, xpath: &str, name: &str, value: &[u8]) {
        if self.is_read_only() {
            tracing::debug!("DbReadCache.set: read-only mode, ignoring {name}");
            return;
        }
        let Some(db) = self.db.read().clone() else {
            return;
        };
        if let Some(cache) = self.data_cache.write().as_mut() {
            cache.insert((xpath.to_string(), name.to_string()), Some(value.to_vec()));
        }
        if let Some(lc) = self.list_cache.write().as_mut() {
            lc.remove(xpath);
        }
        db.set(xpath, name, value);
    }

    fn list(&self, xpath: &str) -> Vec<String> {
        {
            let guard = self.list_cache.read();
            let Some(cache) = guard.as_ref() else {
                return Vec::new();
            };
            if let Some(names) = cache.get(xpath) {
                return names.clone();
            }
        }
        let Some(db) = self.db.read().clone() else {
            return Vec::new();
        };
        let names = db.list(xpath);
        if let Some(cache) = self.list_cache.write().as_mut() {
            cache.insert(xpath.to_string(), names.clone());
        }
        names
    }

    fn rem(&self, xpath: &str, name: &str) {
        if self.is_read_only() {
            tracing::debug!("DbReadCache.rem: read-only mode, ignoring {name}");
            return;
        }
        let Some(db) = self.db.read().clone() else {
            return;
        };
        if let Some(cache) = self.data_cache.write().as_mut() {
            cache.remove(&(xpath.to_string(), name.to_string()));
        }
        if let Some(lc) = self.list_cache.write().as_mut() {
            lc.remove(xpath);
        }
        db.rem(xpath, name);
    }

    fn clear(&self, xpath: &str) {
        if self.is_read_only() {
            tracing::debug!("DbReadCache.clear: read-only mode, ignoring {xpath}");
            return;
        }
        if let Some(db) = self.db.read().clone() {
            db.clear(xpath);
        }
        if let Some(lc) = self.list_cache.write().as_mut() {
            lc.remove(xpath);
        }
        if let Some(dc) = self.data_cache.write().as_mut() {
            dc.retain(|(xp, _), _| xp != xpath);
        }
    }
}
