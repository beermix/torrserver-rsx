//! `redb` v5 persistent key-value store (`torsserver.redb`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use parking_lot::RwLock;
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, TableError};

use crate::torrserver_db::TorrServerDb;

/// Filename of the native Rust database inside the config directory.
pub const REDB_FILENAME: &str = "torsserver.redb";

const KV_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("tors_kv");

fn make_key(xpath: &str, name: &str) -> String {
    format!("{xpath}\0{name}")
}

fn xpath_bounds(xpath: &str) -> (String, String) {
    let start = format!("{xpath}\0");
    let end = format!("{xpath}\x01");
    (start, end)
}

enum Backend {
    Redb(Database),
    Memory(RwLock<BTreeMap<String, Vec<u8>>>),
}

/// Persistent `redb`-backed `TorrServerDb`.
///
/// On `open_or_import(dir, read_only)`:
/// - In read-write mode, opens/creates `dir/torsserver.redb`. If newly created or empty
///   and `dir/config.db` exists (and no prior import marker is set), imports all buckets
///   from `config.db` strictly read-only in a single atomic transaction. `config.db` is
///   never modified.
/// - In read-only mode, if `dir/torsserver.redb` exists, opens it without creating or
///   importing. If only `dir/config.db` exists, loads it into an in-memory snapshot so
///   the filesystem is never mutated.
pub struct RedbStore {
    path: PathBuf,
    read_only: bool,
    backend: RwLock<Option<Backend>>,
}

impl RedbStore {
    /// Opens or creates a `torsserver.redb` file at `redb_path` without auto-import.
    pub fn open(redb_path: impl Into<PathBuf>, read_only: bool) -> Result<Self> {
        let path = redb_path.into();
        if !read_only && let Some(parent) = path.parent() && !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create dir {}", parent.display()))?;
        }

        let db = if path.exists() {
            Database::open(&path)
                .with_context(|| format!("open redb {}", path.display()))?
        } else if read_only {
            return Ok(Self {
                path,
                read_only: true,
                backend: RwLock::new(Some(Backend::Memory(RwLock::new(BTreeMap::new())))),
            });
        } else {
            let db = Database::create(&path)
                .with_context(|| format!("create redb {}", path.display()))?;
            let tx = db.begin_write()?;
            {
                let _ = tx.open_table(KV_TABLE)?;
            }
            tx.commit()?;
            db
        };

        Ok(Self {
            path,
            read_only,
            backend: RwLock::new(Some(Backend::Redb(db))),
        })
    }

    /// Opens `dir/torsserver.redb` (or uses an empty in-memory map in read-only mode if absent).
    pub fn open_in_dir(dir: &Path, read_only: bool) -> Result<Self> {
        let redb_path = dir.join(REDB_FILENAME);
        if read_only && !redb_path.exists() {
            return Ok(Self {
                path: redb_path,
                read_only: true,
                backend: RwLock::new(Some(Backend::Memory(RwLock::new(BTreeMap::new())))),
            });
        }
        Self::open(&redb_path, read_only)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Returns the total number of stored entries across all xpaths.
    pub fn total_entries(&self) -> Result<u64> {
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let rx = db.begin_read()?;
                match rx.open_table(KV_TABLE) {
                    Ok(tbl) => Ok(tbl.len()?),
                    Err(TableError::TableDoesNotExist(_)) => Ok(0),
                    Err(e) => Err(e.into()),
                }
            }
            Some(Backend::Memory(map)) => Ok(map.read().len() as u64),
            None => Ok(0),
        }
    }

    /// Returns an `Arc` clone handle suitable for registering with `XPathDbRouter`.
    pub fn into_arc(self) -> Arc<Self> {
        Arc::new(self)
    }
}

impl TorrServerDb for RedbStore {
    fn close_db(&self) {
        let _ = self.backend.write().take();
    }

    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>> {
        let key = make_key(xpath, name);
        let guard = self.backend.read();
        match guard.as_ref()? {
            Backend::Redb(db) => {
                let rx = db.begin_read().ok()?;
                let tbl = rx.open_table(KV_TABLE).ok()?;
                let val = tbl.get(key.as_str()).ok()??;
                Some(val.value().to_vec())
            }
            Backend::Memory(map) => map.read().get(&key).cloned(),
        }
    }

    fn set(&self, xpath: &str, name: &str, value: &[u8]) {
        if self.read_only {
            tracing::debug!("RedbStore.set: read-only mode, ignoring {xpath}/{name}");
            return;
        }
        let key = make_key(xpath, name);
        let guard = self.backend.read();
        let Some(Backend::Redb(db)) = guard.as_ref() else {
            return;
        };
        let res = (|| -> Result<()> {
            let tx = db.begin_write()?;
            {
                let mut tbl = tx.open_table(KV_TABLE)?;
                tbl.insert(key.as_str(), value)?;
            }
            tx.commit()?;
            Ok(())
        })();
        if let Err(e) = res {
            tracing::warn!("RedbStore.set({xpath}/{name}) error: {e}");
        }
    }

    fn list(&self, xpath: &str) -> Vec<String> {
        let (start, end) = xpath_bounds(xpath);
        let prefix = start.as_str();
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let Ok(rx) = db.begin_read() else {
                    return Vec::new();
                };
                let Ok(tbl) = rx.open_table(KV_TABLE) else {
                    return Vec::new();
                };
                let Ok(iter) = tbl.range(start.as_str()..end.as_str()) else {
                    return Vec::new();
                };
                let mut out = Vec::new();
                for item in iter {
                    if let Ok((k, _)) = item
                        && let Some(name) = k.value().strip_prefix(prefix)
                        && !name.is_empty()
                    {
                        out.push(name.to_string());
                    }
                }
                out
            }
            Some(Backend::Memory(map)) => {
                let m = map.read();
                m.range(start.clone()..end.clone())
                    .filter_map(|(k, _)| k.strip_prefix(prefix).filter(|n| !n.is_empty()))
                    .map(|n| n.to_string())
                    .collect()
            }
            None => Vec::new(),
        }
    }

    fn rem(&self, xpath: &str, name: &str) {
        if self.read_only {
            tracing::debug!("RedbStore.rem: read-only mode, ignoring {xpath}/{name}");
            return;
        }
        let key = make_key(xpath, name);
        let guard = self.backend.read();
        let Some(Backend::Redb(db)) = guard.as_ref() else {
            return;
        };
        let res = (|| -> Result<()> {
            let tx = db.begin_write()?;
            {
                let mut tbl = tx.open_table(KV_TABLE)?;
                tbl.remove(key.as_str())?;
            }
            tx.commit()?;
            Ok(())
        })();
        if let Err(e) = res {
            tracing::warn!("RedbStore.rem({xpath}/{name}) error: {e}");
        }
    }

    fn clear(&self, xpath: &str) {
        if self.read_only {
            tracing::debug!("RedbStore.clear: read-only mode, ignoring {xpath}");
            return;
        }
        let (start, end) = xpath_bounds(xpath);
        let guard = self.backend.read();
        let Some(Backend::Redb(db)) = guard.as_ref() else {
            return;
        };
        let res = (|| -> Result<()> {
            let tx = db.begin_write()?;
            {
                let mut tbl = tx.open_table(KV_TABLE)?;
                let keys: Vec<String> = tbl
                    .range(start.as_str()..end.as_str())?
                    .filter_map(|r| r.ok().map(|(k, _)| k.value().to_string()))
                    .collect();
                for k in keys {
                    tbl.remove(k.as_str())?;
                }
            }
            tx.commit()?;
            Ok(())
        })();
        if let Err(e) = res {
            tracing::warn!("RedbStore.clear({xpath}) error: {e}");
        }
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
        let dir = std::env::temp_dir().join(format!("tors_redb_{tag}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn crud_and_prefix_isolation() {
        let dir = temp_dir("crud");
        let store = RedbStore::open(dir.join(REDB_FILENAME), false).unwrap();

        store.set("Torrents", "aaaa", b"1");
        store.set("Torrents", "bbbb", b"2");
        store.set("TorrentsExtra", "cccc", b"3");
        store.set("Viewed", "aaaa", b"{\"1\":12.5}");

        assert_eq!(store.get("Torrents", "aaaa").as_deref(), Some(&b"1"[..]));
        assert_eq!(store.list("Torrents"), vec!["aaaa", "bbbb"]);
        assert_eq!(store.list("TorrentsExtra"), vec!["cccc"]);

        store.rem("Torrents", "aaaa");
        assert!(store.get("Torrents", "aaaa").is_none());
        assert_eq!(store.list("Torrents"), vec!["bbbb"]);

        store.clear("Torrents");
        assert!(store.list("Torrents").is_empty());
        assert_eq!(store.list("TorrentsExtra"), vec!["cccc"]);
        assert_eq!(store.list("Viewed"), vec!["aaaa"]);

        store.close_db();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
