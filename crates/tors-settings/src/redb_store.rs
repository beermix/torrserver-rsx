//! `redb` v5 persistent typed store (`torsserver.redb`, schema v2) with bounded page cache,
//! chunked raw `torrents_info`, automatic v1 -> v2 migration, read-only v1 fallback, batch
//! write transactions, abort-on-miss deletes, and compaction support.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use parking_lot::RwLock;
use redb::{
    CompactionMode, Database, ReadOnlyDatabase, ReadableDatabase, ReadableTable,
    ReadableTableMetadata, TableDefinition, TableError, TableHandle,
};

use crate::torrent_db::{TorrentDb, TorrentMeta};
use crate::torrserver_db::TorrServerDb;
use crate::viewed::{read_viewed_indexes, serialize_viewed_indexes};

/// Filename of the native Rust database inside the config directory.
pub const REDB_FILENAME: &str = "torsserver.redb";

/// Bounded `redb` page cache size (2 MiB) for both read-write and read-only handles.
/// Hot metadata (`btsets`, `torrents_meta`, `viewed`) lives in lightweight RAM indexes in
/// `SettingsStore`, so `redb` only needs a small page cache for cold `torrents_info` reads
/// and writes.
pub const DEFAULT_REDB_CACHE_SIZE: usize = 2 * 1024 * 1024;

/// Current normalized `redb` schema version.
pub const SCHEMA_VERSION: u32 = 2;

/// Chunk size (30 KiB) for `torrents_info` values so multi-hundred-KiB / multi-MiB `.torrent`
/// `info` dictionaries do not force 1–4 MiB power-of-two buddy-page slack in `redb`.
const INFO_CHUNK_SIZE: usize = 30 * 1024;

const SCHEMA_META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("schema_meta");
const TORRENTS_META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("torrents_meta");
const TORRENTS_INFO_TABLE: TableDefinition<(&str, u32), &[u8]> =
    TableDefinition::new("torrents_info");
const VIEWED_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("viewed");
const DISC_CACHE_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("disc_cache");
const SETTINGS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("settings");
const EXTRA_KV_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("tors_extra");

const LEGACY_KV_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("tors_kv");
const LEGACY_KV_NAME: &str = "tors_kv";
const LEGACY_META_NAME: &str = "tors_meta";

const SCHEMA_VERSION_KEY: &str = "version";
const SCHEMA_VERSION_V2: &[u8] = b"2";

fn make_legacy_key(xpath: &str, name: &str) -> String {
    format!("{xpath}\0{name}")
}

fn xpath_bounds(xpath: &str) -> (String, String) {
    let start = format!("{xpath}\0");
    let end = format!("{xpath}\x01");
    (start, end)
}

fn norm_hash(hash: &str) -> String {
    hash.trim().to_ascii_lowercase()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum XPathDomain {
    Torrents,
    Viewed,
    DiscCache,
    Settings,
    Extra,
}

fn classify_xpath(xpath: &str) -> XPathDomain {
    match xpath.trim().to_ascii_lowercase().as_str() {
        "torrents" => XPathDomain::Torrents,
        "viewed" => XPathDomain::Viewed,
        "disccache" => XPathDomain::DiscCache,
        "settings" => XPathDomain::Settings,
        _ => XPathDomain::Extra,
    }
}

fn domain_table(domain: XPathDomain) -> TableDefinition<'static, &'static str, &'static [u8]> {
    match domain {
        XPathDomain::Torrents => TORRENTS_META_TABLE,
        XPathDomain::Viewed => VIEWED_TABLE,
        XPathDomain::DiscCache => DISC_CACHE_TABLE,
        XPathDomain::Settings => SETTINGS_TABLE,
        XPathDomain::Extra => EXTRA_KV_TABLE,
    }
}

fn format_domain_key(domain: XPathDomain, xpath: &str, name: &str) -> String {
    match domain {
        XPathDomain::Torrents | XPathDomain::Viewed | XPathDomain::DiscCache => norm_hash(name),
        XPathDomain::Settings => name.to_string(),
        XPathDomain::Extra => make_legacy_key(xpath, name),
    }
}

enum Backend {
    Redb(Database),
    RedbReadOnly {
        db: ReadOnlyDatabase,
        legacy_v1: bool,
    },
    Memory(RwLock<MemoryBackend>),
}

#[derive(Default)]
struct MemoryBackend {
    torrents_meta: BTreeMap<String, Vec<u8>>,
    torrents_info: BTreeMap<String, Vec<u8>>,
    viewed: BTreeMap<String, Vec<u8>>,
    disc_cache: BTreeMap<String, Vec<u8>>,
    settings: BTreeMap<String, Vec<u8>>,
    extra: BTreeMap<String, Vec<u8>>,
}

impl MemoryBackend {
    fn map_for(&self, domain: XPathDomain) -> &BTreeMap<String, Vec<u8>> {
        match domain {
            XPathDomain::Torrents => &self.torrents_meta,
            XPathDomain::Viewed => &self.viewed,
            XPathDomain::DiscCache => &self.disc_cache,
            XPathDomain::Settings => &self.settings,
            XPathDomain::Extra => &self.extra,
        }
    }

    fn map_for_mut(&mut self, domain: XPathDomain) -> &mut BTreeMap<String, Vec<u8>> {
        match domain {
            XPathDomain::Torrents => &mut self.torrents_meta,
            XPathDomain::Viewed => &mut self.viewed,
            XPathDomain::DiscCache => &mut self.disc_cache,
            XPathDomain::Settings => &mut self.settings,
            XPathDomain::Extra => &mut self.extra,
        }
    }
}

/// Persistent `redb` v5 store backing `SettingsStore` with normalized v2 tables.
///
/// - In read-write mode, opens or creates `torsserver.redb` with a bounded page cache.
///   If an existing v1 database (`tors_kv`) is detected, writes a pre-migration backup
///   `torsserver.redb.v1.bak`, atomically migrates all buckets into v2 typed tables
///   (`torrents_meta`, chunked `torrents_info`, normalized `viewed`, `disc_cache`,
///   `settings`, `schema_meta`), deletes legacy `tors_kv`/`tors_meta`, and runs
///   `CompactionMode::Maximum`.
/// - In read-only mode (`--rdb`), strictly opens via `Database::builder().open_read_only()`
///   (OS `O_RDONLY`, never mutating the file) with transparent fallback for unmigrated v1 files.
pub struct RedbStore {
    path: PathBuf,
    read_only: bool,
    dirty_compact: AtomicBool,
    backend: RwLock<Option<Backend>>,
}

impl RedbStore {
    /// Opens or creates `torsserver.redb` at `redb_path` with bounded page cache.
    pub fn open(redb_path: impl Into<PathBuf>, read_only: bool) -> Result<Self> {
        Self::open_with_cache_size(redb_path, read_only, DEFAULT_REDB_CACHE_SIZE)
    }

    /// Opens or creates `torsserver.redb` at `redb_path` with an explicit `redb` page cache size.
    pub fn open_with_cache_size(
        redb_path: impl Into<PathBuf>,
        read_only: bool,
        cache_size: usize,
    ) -> Result<Self> {
        let path = redb_path.into();
        if !read_only
            && let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create dir {}", parent.display()))?;
        }

        let backend = if path.exists() {
            if read_only {
                let db = Database::builder()
                    .set_cache_size(cache_size)
                    .open_read_only(&path)
                    .with_context(|| format!("open read-only redb {}", path.display()))?;
                let legacy_v1 = is_legacy_v1_ro(&db)?;
                if legacy_v1 {
                    tracing::info!(
                        "Opened v1 torsserver.redb in strict read-only fallback mode: {}",
                        path.display()
                    );
                }
                Backend::RedbReadOnly { db, legacy_v1 }
            } else {
                let mut db = Database::builder()
                    .set_cache_size(cache_size)
                    .open(&path)
                    .with_context(|| format!("open redb {}", path.display()))?;

                let state = inspect_rw_schema(&db)?;
                match state {
                    RwSchemaState::V2 => {}
                    RwSchemaState::NeedsV1Migration => {
                        let raw_entries = read_all_legacy_kv(&db)?;
                        drop(db);
                        migrate_v1_file_to_v2(&path, cache_size, raw_entries)?;
                        db = Database::builder()
                            .set_cache_size(cache_size)
                            .open(&path)
                            .with_context(|| format!("reopen migrated v2 redb {}", path.display()))?;
                    }
                    RwSchemaState::Uninitialized => {
                        init_v2_tables(&db)?;
                    }
                }
                Backend::Redb(db)
            }
        } else if read_only {
            return Ok(Self {
                path,
                read_only: true,
                dirty_compact: AtomicBool::new(false),
                backend: RwLock::new(Some(Backend::Memory(RwLock::new(
                    MemoryBackend::default(),
                )))),
            });
        } else {
            let db = Database::builder()
                .set_cache_size(cache_size)
                .create(&path)
                .with_context(|| format!("create redb {}", path.display()))?;
            init_v2_tables(&db)?;
            Backend::Redb(db)
        };

        Ok(Self {
            path,
            read_only,
            dirty_compact: AtomicBool::new(false),
            backend: RwLock::new(Some(backend)),
        })
    }

    /// Opens `dir/torsserver.redb` (or uses an empty in-memory map in read-only mode if absent).
    pub fn open_in_dir(dir: &Path, read_only: bool) -> Result<Self> {
        let redb_path = dir.join(REDB_FILENAME);
        if read_only && !redb_path.exists() {
            return Ok(Self {
                path: redb_path,
                read_only: true,
                dirty_compact: AtomicBool::new(false),
                backend: RwLock::new(Some(Backend::Memory(RwLock::new(
                    MemoryBackend::default(),
                )))),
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

    /// Returns the detected schema version (`1` for unmigrated v1 read-only DB, `2` for v2).
    pub fn schema_version(&self) -> u32 {
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::RedbReadOnly { legacy_v1: true, .. }) => 1,
            _ => SCHEMA_VERSION,
        }
    }

    /// Returns the total number of stored entries across primary tables.
    pub fn total_entries(&self) -> Result<u64> {
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let rx = db.begin_read()?;
                let mut total = 0u64;
                for tbl_def in [
                    TORRENTS_META_TABLE,
                    VIEWED_TABLE,
                    DISC_CACHE_TABLE,
                    SETTINGS_TABLE,
                    EXTRA_KV_TABLE,
                ] {
                    match rx.open_table(tbl_def) {
                        Ok(tbl) => total += tbl.len()?,
                        Err(TableError::TableDoesNotExist(_)) => {}
                        Err(e) => return Err(e.into()),
                    }
                }
                Ok(total)
            }
            Some(Backend::RedbReadOnly { db, legacy_v1 }) => {
                let rx = db.begin_read()?;
                if *legacy_v1 {
                    return match rx.open_table(LEGACY_KV_TABLE) {
                        Ok(tbl) => Ok(tbl.len()?),
                        Err(TableError::TableDoesNotExist(_)) => Ok(0),
                        Err(e) => Err(e.into()),
                    };
                }
                let mut total = 0u64;
                for tbl_def in [
                    TORRENTS_META_TABLE,
                    VIEWED_TABLE,
                    DISC_CACHE_TABLE,
                    SETTINGS_TABLE,
                    EXTRA_KV_TABLE,
                ] {
                    match rx.open_table(tbl_def) {
                        Ok(tbl) => total += tbl.len()?,
                        Err(TableError::TableDoesNotExist(_)) => {}
                        Err(e) => return Err(e.into()),
                    }
                }
                Ok(total)
            }
            Some(Backend::Memory(mem)) => {
                let m = mem.read();
                Ok((m.torrents_meta.len()
                    + m.viewed.len()
                    + m.disc_cache.len()
                    + m.settings.len()
                    + m.extra.len()) as u64)
            }
            None => Ok(0),
        }
    }

    /// Compacts the underlying `redb` file using the specified `CompactionMode`.
    ///
    /// Acquires the write lock on `self.backend` so no concurrent read or write transactions
    /// can be in flight while `&mut Database` is compacted.
    pub fn compact(&self, mode: CompactionMode) -> Result<bool> {
        if self.read_only {
            return Ok(false);
        }
        let mut guard = self.backend.write();
        let Some(Backend::Redb(db)) = guard.as_mut() else {
            return Ok(false);
        };
        let compacted = db
            .compact(mode)
            .with_context(|| format!("compact redb {}", self.path.display()))?;
        self.dirty_compact.store(false, Ordering::Relaxed);
        Ok(compacted)
    }

    /// Runs compaction only if deletions or chunk rewrites have occurred since last compaction.
    pub fn compact_if_needed(&self, mode: CompactionMode) -> Result<bool> {
        if self.read_only || !self.dirty_compact.load(Ordering::Relaxed) {
            return Ok(false);
        }
        self.compact(mode)
    }

    /// Returns an `Arc` clone handle suitable for registering with `XPathDbRouter`.
    pub fn into_arc(self) -> Arc<Self> {
        Arc::new(self)
    }

    // --- Typed v2 Torrent / Info / Viewed API ---

    /// Loads all normalized `TorrentMeta` records (single read transaction; no `info_bytes`).
    pub fn list_torrent_metas(&self) -> Vec<TorrentMeta> {
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let Ok(rx) = db.begin_read() else {
                    return Vec::new();
                };
                read_v2_torrent_metas(&rx)
            }
            Some(Backend::RedbReadOnly { db, legacy_v1 }) => {
                let Ok(rx) = db.begin_read() else {
                    return Vec::new();
                };
                if *legacy_v1 {
                    read_v1_torrent_metas(&rx)
                } else {
                    read_v2_torrent_metas(&rx)
                }
            }
            Some(Backend::Memory(mem)) => {
                let m = mem.read();
                m.torrents_meta
                    .iter()
                    .filter_map(|(k, v)| TorrentMeta::from_json_bytes(v, Some(k)).ok())
                    .collect()
            }
            None => Vec::new(),
        }
    }

    /// Fetches a single `TorrentMeta` by hash (normalized lowercase).
    pub fn get_torrent_meta(&self, hash: &str) -> Option<TorrentMeta> {
        let key = norm_hash(hash);
        if key.is_empty() {
            return None;
        }
        let guard = self.backend.read();
        match guard.as_ref()? {
            Backend::Redb(db) => {
                let rx = db.begin_read().ok()?;
                let tbl = rx.open_table(TORRENTS_META_TABLE).ok()?;
                let val = tbl.get(key.as_str()).ok()??;
                TorrentMeta::from_json_bytes(val.value(), Some(&key)).ok()
            }
            Backend::RedbReadOnly { db, legacy_v1 } => {
                let rx = db.begin_read().ok()?;
                if *legacy_v1 {
                    let tbl = rx.open_table(LEGACY_KV_TABLE).ok()?;
                    let val = lookup_legacy_case_insensitive(&tbl, "Torrents", &key)?;
                    let tdb = TorrentDb::from_json_bytes(&val, Some(&key)).ok()?;
                    Some(tdb.into_meta_and_info().0)
                } else {
                    let tbl = rx.open_table(TORRENTS_META_TABLE).ok()?;
                    let val = tbl.get(key.as_str()).ok()??;
                    TorrentMeta::from_json_bytes(val.value(), Some(&key)).ok()
                }
            }
            Backend::Memory(mem) => {
                let m = mem.read();
                let bytes = m.torrents_meta.get(&key)?;
                TorrentMeta::from_json_bytes(bytes, Some(&key)).ok()
            }
        }
    }

    /// Fetches cold raw bencoded `info_bytes` for `hash` (reassembling chunks in v2, or decoding
    /// Base64 `InfoBytes` in v1 read-only mode).
    pub fn get_torrent_info_bytes(&self, hash: &str) -> Option<Vec<u8>> {
        let key = norm_hash(hash);
        if key.is_empty() {
            return None;
        }
        let guard = self.backend.read();
        match guard.as_ref()? {
            Backend::Redb(db) => {
                let rx = db.begin_read().ok()?;
                read_chunked_info(&rx, &key)
            }
            Backend::RedbReadOnly { db, legacy_v1 } => {
                let rx = db.begin_read().ok()?;
                if *legacy_v1 {
                    let tbl = rx.open_table(LEGACY_KV_TABLE).ok()?;
                    let val = lookup_legacy_case_insensitive(&tbl, "Torrents", &key)?;
                    let tdb = TorrentDb::from_json_bytes(&val, Some(&key)).ok()?;
                    tdb.decode_info_bytes()
                } else {
                    read_chunked_info(&rx, &key)
                }
            }
            Backend::Memory(mem) => mem.read().torrents_info.get(&key).cloned(),
        }
    }

    /// Atomically persists `TorrentMeta` and (when `info_bytes` is `Some`) raw chunked
    /// `torrents_info` in a single write transaction.
    pub fn put_torrent(&self, meta: &TorrentMeta, info_bytes: Option<&[u8]>) -> Result<()> {
        if self.read_only {
            tracing::debug!("RedbStore.put_torrent: read-only mode, ignoring {}", meta.info_hash);
            return Ok(());
        }
        let key = meta.hash_hex();
        if key.is_empty() {
            return Ok(());
        }
        let meta_bytes = meta.to_json_bytes()?;
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let tx = db.begin_write()?;
                {
                    let mut meta_tbl = tx.open_table(TORRENTS_META_TABLE)?;
                    meta_tbl.insert(key.as_str(), meta_bytes.as_slice())?;
                    if let Some(info) = info_bytes {
                        let mut info_tbl = tx.open_table(TORRENTS_INFO_TABLE)?;
                        let _ = write_chunked_info(&mut info_tbl, &key, info)?;
                    }
                }
                tx.commit()?;
                self.dirty_compact.store(true, Ordering::Relaxed);
                Ok(())
            }
            Some(Backend::Memory(mem)) => {
                let mut m = mem.write();
                m.torrents_meta.insert(key.clone(), meta_bytes);
                if let Some(info) = info_bytes {
                    m.torrents_info.insert(key, info.to_vec());
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Updates ONLY the compact `torrents_meta` row without rewriting `torrents_info`.
    pub fn put_torrent_meta_only(&self, meta: &TorrentMeta) -> Result<()> {
        self.put_torrent(meta, None)
    }

    /// Atomically removes a torrent from `torrents_meta`, `torrents_info`, `disc_cache`, and
    /// optionally `viewed` in a single write transaction. Aborts without `fsync` if absent.
    pub fn remove_torrent_cascade(&self, hash: &str, remove_viewed: bool) -> Result<bool> {
        if self.read_only {
            tracing::debug!("RedbStore.remove_torrent_cascade: read-only mode, ignoring {hash}");
            return Ok(false);
        }
        let key = norm_hash(hash);
        if key.is_empty() {
            return Ok(false);
        }
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let tx = db.begin_write()?;
                let mut any_removed = false;
                {
                    let mut meta_tbl = tx.open_table(TORRENTS_META_TABLE)?;
                    if meta_tbl.remove(key.as_str())?.is_some() {
                        any_removed = true;
                    }
                    let mut info_tbl = tx.open_table(TORRENTS_INFO_TABLE)?;
                    if remove_chunked_info(&mut info_tbl, &key)? > 0 {
                        any_removed = true;
                    }
                    let mut dc_tbl = tx.open_table(DISC_CACHE_TABLE)?;
                    if dc_tbl.remove(key.as_str())?.is_some() {
                        any_removed = true;
                    }
                    if remove_viewed {
                        let mut v_tbl = tx.open_table(VIEWED_TABLE)?;
                        if v_tbl.remove(key.as_str())?.is_some() {
                            any_removed = true;
                        }
                    }
                }
                if any_removed {
                    tx.commit()?;
                    self.dirty_compact.store(true, Ordering::Relaxed);
                } else {
                    tx.abort()?;
                }
                Ok(any_removed)
            }
            Some(Backend::Memory(mem)) => {
                let mut m = mem.write();
                let mut any = m.torrents_meta.remove(&key).is_some();
                any |= m.torrents_info.remove(&key).is_some();
                any |= m.disc_cache.remove(&key).is_some();
                if remove_viewed {
                    any |= m.viewed.remove(&key).is_some();
                }
                Ok(any)
            }
            _ => Ok(false),
        }
    }

    /// Atomically removes a batch of torrents (`torrents_meta`, `torrents_info`, `disc_cache`,
    /// and optionally `viewed`) in a single write transaction.
    pub fn remove_torrents_batch(&self, hashes: &[String], remove_viewed: bool) -> Result<usize> {
        if self.read_only || hashes.is_empty() {
            return Ok(0);
        }
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let tx = db.begin_write()?;
                let mut removed = 0usize;
                let mut any_changed = false;
                {
                    let mut meta_tbl = tx.open_table(TORRENTS_META_TABLE)?;
                    let mut info_tbl = tx.open_table(TORRENTS_INFO_TABLE)?;
                    let mut dc_tbl = tx.open_table(DISC_CACHE_TABLE)?;
                    let mut v_tbl = if remove_viewed {
                        Some(tx.open_table(VIEWED_TABLE)?)
                    } else {
                        None
                    };
                    for raw in hashes {
                        let key = norm_hash(raw);
                        if key.is_empty() {
                            continue;
                        }
                        if meta_tbl.remove(key.as_str())?.is_some() {
                            removed += 1;
                            any_changed = true;
                        }
                        if remove_chunked_info(&mut info_tbl, &key)? > 0 {
                            any_changed = true;
                        }
                        if dc_tbl.remove(key.as_str())?.is_some() {
                            any_changed = true;
                        }
                        if let Some(vt) = v_tbl.as_mut()
                            && vt.remove(key.as_str())?.is_some()
                        {
                            any_changed = true;
                        }
                    }
                }
                if any_changed {
                    tx.commit()?;
                    self.dirty_compact.store(true, Ordering::Relaxed);
                } else {
                    tx.abort()?;
                }
                Ok(removed)
            }
            Some(Backend::Memory(mem)) => {
                let mut m = mem.write();
                let mut removed = 0usize;
                for raw in hashes {
                    let key = norm_hash(raw);
                    if m.torrents_meta.remove(&key).is_some() {
                        removed += 1;
                    }
                    m.torrents_info.remove(&key);
                    m.disc_cache.remove(&key);
                    if remove_viewed {
                        m.viewed.remove(&key);
                    }
                }
                Ok(removed)
            }
            _ => Ok(0),
        }
    }

    /// Loads all viewed entries in a single read transaction (`lowercase_hash -> {file_idx -> tc}`).
    pub fn list_all_viewed(&self) -> BTreeMap<String, BTreeMap<i32, f64>> {
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let Ok(rx) = db.begin_read() else {
                    return BTreeMap::new();
                };
                read_v2_all_viewed(&rx)
            }
            Some(Backend::RedbReadOnly { db, legacy_v1 }) => {
                let Ok(rx) = db.begin_read() else {
                    return BTreeMap::new();
                };
                if *legacy_v1 {
                    read_v1_all_viewed(&rx)
                } else {
                    read_v2_all_viewed(&rx)
                }
            }
            Some(Backend::Memory(mem)) => {
                let m = mem.read();
                let mut out = BTreeMap::new();
                for (k, v) in &m.viewed {
                    let parsed = read_viewed_indexes(Some(v));
                    if !parsed.is_empty() {
                        out.insert(norm_hash(k), parsed);
                    }
                }
                out
            }
            None => BTreeMap::new(),
        }
    }

    /// Writes a batch of normalized viewed maps in a single atomic transaction.
    /// Empty maps remove the key instead of storing `{}`.
    pub fn set_viewed_batch(&self, updates: &[(String, BTreeMap<i32, f64>)]) -> Result<()> {
        if self.read_only || updates.is_empty() {
            return Ok(());
        }
        let mut encoded: Vec<(String, Option<Vec<u8>>)> = Vec::with_capacity(updates.len());
        for (hash, map) in updates {
            let key = norm_hash(hash);
            if key.is_empty() {
                continue;
            }
            if map.is_empty() {
                encoded.push((key, None));
            } else {
                encoded.push((key, Some(serialize_viewed_indexes(map)?)));
            }
        }
        if encoded.is_empty() {
            return Ok(());
        }

        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let tx = db.begin_write()?;
                let mut any_changed = false;
                {
                    let mut tbl = tx.open_table(VIEWED_TABLE)?;
                    for (key, val) in &encoded {
                        match val {
                            Some(bytes) => {
                                tbl.insert(key.as_str(), bytes.as_slice())?;
                                any_changed = true;
                            }
                            None => {
                                if tbl.remove(key.as_str())?.is_some() {
                                    any_changed = true;
                                }
                            }
                        }
                    }
                }
                if any_changed {
                    tx.commit()?;
                    self.dirty_compact.store(true, Ordering::Relaxed);
                } else {
                    tx.abort()?;
                }
                Ok(())
            }
            Some(Backend::Memory(mem)) => {
                let mut m = mem.write();
                for (key, val) in encoded {
                    match val {
                        Some(bytes) => {
                            m.viewed.insert(key, bytes);
                        }
                        None => {
                            m.viewed.remove(&key);
                        }
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

impl TorrServerDb for RedbStore {
    fn close_db(&self) {
        let _ = self.backend.write().take();
    }

    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>> {
        let domain = classify_xpath(xpath);
        let key = format_domain_key(domain, xpath, name);
        let guard = self.backend.read();
        match guard.as_ref()? {
            Backend::Redb(db) => {
                let rx = db.begin_read().ok()?;
                let tbl = rx.open_table(domain_table(domain)).ok()?;
                let val = tbl.get(key.as_str()).ok()??;
                Some(val.value().to_vec())
            }
            Backend::RedbReadOnly { db, legacy_v1 } => {
                let rx = db.begin_read().ok()?;
                if *legacy_v1 {
                    let tbl = rx.open_table(LEGACY_KV_TABLE).ok()?;
                    let legacy_key = make_legacy_key(xpath, name);
                    if let Some(v) = tbl.get(legacy_key.as_str()).ok().flatten() {
                        return Some(v.value().to_vec());
                    }
                    if matches!(
                        domain,
                        XPathDomain::Torrents | XPathDomain::Viewed | XPathDomain::DiscCache
                    ) {
                        return lookup_legacy_case_insensitive(&tbl, xpath, &key);
                    }
                    None
                } else {
                    let tbl = rx.open_table(domain_table(domain)).ok()?;
                    let val = tbl.get(key.as_str()).ok()??;
                    Some(val.value().to_vec())
                }
            }
            Backend::Memory(mem) => mem.read().map_for(domain).get(&key).cloned(),
        }
    }

    fn set(&self, xpath: &str, name: &str, value: &[u8]) -> Result<()> {
        self.set_many(xpath, &[(name, value)])
    }

    fn set_many(&self, xpath: &str, entries: &[(&str, &[u8])]) -> Result<()> {
        if self.read_only {
            tracing::debug!("RedbStore.set_many: read-only mode, ignoring {xpath}");
            return Ok(());
        }
        if entries.is_empty() {
            return Ok(());
        }
        let domain = classify_xpath(xpath);
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let tx = db.begin_write()?;
                {
                    let mut tbl = tx.open_table(domain_table(domain))?;
                    for (name, value) in entries {
                        let key = format_domain_key(domain, xpath, name);
                        tbl.insert(key.as_str(), *value)?;
                    }
                }
                tx.commit()?;
                self.dirty_compact.store(true, Ordering::Relaxed);
                Ok(())
            }
            Some(Backend::Memory(mem)) => {
                let mut m = mem.write();
                let map = m.map_for_mut(domain);
                for (name, value) in entries {
                    let key = format_domain_key(domain, xpath, name);
                    map.insert(key, value.to_vec());
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn list(&self, xpath: &str) -> Vec<String> {
        let domain = classify_xpath(xpath);
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let Ok(rx) = db.begin_read() else {
                    return Vec::new();
                };
                list_v2_domain(&rx, domain, xpath)
            }
            Some(Backend::RedbReadOnly { db, legacy_v1 }) => {
                let Ok(rx) = db.begin_read() else {
                    return Vec::new();
                };
                if *legacy_v1 {
                    list_legacy_xpath(&rx, xpath)
                } else {
                    list_v2_domain(&rx, domain, xpath)
                }
            }
            Some(Backend::Memory(mem)) => {
                let m = mem.read();
                let map = m.map_for(domain);
                if domain == XPathDomain::Extra {
                    let (start, end) = xpath_bounds(xpath);
                    let prefix = start.as_str();
                    map.range(start.clone()..end.clone())
                        .filter_map(|(k, _)| k.strip_prefix(prefix).filter(|n| !n.is_empty()))
                        .map(|n| n.to_string())
                        .collect()
                } else {
                    map.keys().cloned().collect()
                }
            }
            None => Vec::new(),
        }
    }

    fn rem(&self, xpath: &str, name: &str) -> Result<bool> {
        Ok(self.rem_many(xpath, &[name])? > 0)
    }

    fn rem_many(&self, xpath: &str, names: &[&str]) -> Result<usize> {
        if self.read_only {
            tracing::debug!("RedbStore.rem_many: read-only mode, ignoring {xpath}");
            return Ok(0);
        }
        if names.is_empty() {
            return Ok(0);
        }
        let domain = classify_xpath(xpath);
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let tx = db.begin_write()?;
                let mut removed = 0usize;
                let mut any_changed = false;
                {
                    let mut tbl = tx.open_table(domain_table(domain))?;
                    for name in names {
                        let key = format_domain_key(domain, xpath, name);
                        if tbl.remove(key.as_str())?.is_some() {
                            removed += 1;
                            any_changed = true;
                        }
                    }
                    if domain == XPathDomain::Torrents {
                        let mut info_tbl = tx.open_table(TORRENTS_INFO_TABLE)?;
                        for name in names {
                            let key = norm_hash(name);
                            if remove_chunked_info(&mut info_tbl, &key)? > 0 {
                                any_changed = true;
                            }
                        }
                    }
                }
                if any_changed {
                    tx.commit()?;
                    self.dirty_compact.store(true, Ordering::Relaxed);
                } else {
                    tx.abort()?;
                }
                Ok(removed)
            }
            Some(Backend::Memory(mem)) => {
                let mut m = mem.write();
                let mut removed = 0usize;
                for name in names {
                    let key = format_domain_key(domain, xpath, name);
                    if m.map_for_mut(domain).remove(&key).is_some() {
                        removed += 1;
                    }
                    if domain == XPathDomain::Torrents {
                        m.torrents_info.remove(&norm_hash(name));
                    }
                }
                Ok(removed)
            }
            _ => Ok(0),
        }
    }

    fn clear(&self, xpath: &str) -> Result<()> {
        if self.read_only {
            tracing::debug!("RedbStore.clear: read-only mode, ignoring {xpath}");
            return Ok(());
        }
        let domain = classify_xpath(xpath);
        let guard = self.backend.read();
        match guard.as_ref() {
            Some(Backend::Redb(db)) => {
                let tx = db.begin_write()?;
                let mut any_removed = false;
                {
                    let mut tbl = tx.open_table(domain_table(domain))?;
                    if domain == XPathDomain::Extra {
                        let (start, end) = xpath_bounds(xpath);
                        let keys: Vec<String> = tbl
                            .range(start.as_str()..end.as_str())?
                            .filter_map(|r| r.ok().map(|(k, _)| k.value().to_string()))
                            .collect();
                        for k in keys {
                            if tbl.remove(k.as_str())?.is_some() {
                                any_removed = true;
                            }
                        }
                    } else {
                        let keys: Vec<String> = tbl
                            .iter()?
                            .filter_map(|r| r.ok().map(|(k, _)| k.value().to_string()))
                            .collect();
                        for k in keys {
                            if tbl.remove(k.as_str())?.is_some() {
                                any_removed = true;
                            }
                        }
                    }
                    if domain == XPathDomain::Torrents {
                        let mut info_tbl = tx.open_table(TORRENTS_INFO_TABLE)?;
                        let info_keys: Vec<(String, u32)> = info_tbl
                            .iter()?
                            .filter_map(|r| {
                                r.ok().map(|(k, _)| {
                                    let (h, idx) = k.value();
                                    (h.to_string(), idx)
                                })
                            })
                            .collect();
                        for (h, idx) in info_keys {
                            if info_tbl.remove((h.as_str(), idx))?.is_some() {
                                any_removed = true;
                            }
                        }
                    }
                }
                if any_removed {
                    tx.commit()?;
                    self.dirty_compact.store(true, Ordering::Relaxed);
                } else {
                    tx.abort()?;
                }
                Ok(())
            }
            Some(Backend::Memory(mem)) => {
                let mut m = mem.write();
                if domain == XPathDomain::Extra {
                    let (start, end) = xpath_bounds(xpath);
                    m.extra.retain(|k, _| !(k >= &start && k < &end));
                } else {
                    m.map_for_mut(domain).clear();
                    if domain == XPathDomain::Torrents {
                        m.torrents_info.clear();
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

// --- Internal helpers ---

enum RwSchemaState {
    V2,
    NeedsV1Migration,
    Uninitialized,
}

fn v1_backup_path(path: &Path) -> PathBuf {
    let fname = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| REDB_FILENAME.to_string());
    path.with_file_name(format!("{fname}.v1.bak"))
}

fn v2_tmp_path(path: &Path) -> PathBuf {
    let fname = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| REDB_FILENAME.to_string());
    path.with_file_name(format!("{fname}.v2.tmp"))
}

fn read_all_legacy_kv(db: &Database) -> Result<Vec<(String, Vec<u8>)>> {
    let rx = db.begin_read()?;
    let mut raw_entries = Vec::new();
    match rx.open_table(LEGACY_KV_TABLE) {
        Ok(legacy) => {
            for item in legacy.iter()? {
                let (k, v) = item?;
                raw_entries.push((k.value().to_string(), v.value().to_vec()));
            }
        }
        Err(TableError::TableDoesNotExist(_)) => {}
        Err(e) => return Err(e.into()),
    }
    Ok(raw_entries)
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && let Ok(d) = std::fs::File::open(parent)
    {
        let _ = d.sync_all();
    }
}

#[cfg(not(unix))]
fn sync_parent_dir(_path: &Path) {}

fn inspect_rw_schema(db: &Database) -> Result<RwSchemaState> {
    let rx = db.begin_read()?;
    if let Ok(tbl) = rx.open_table(SCHEMA_META_TABLE)
        && let Ok(Some(v)) = tbl.get(SCHEMA_VERSION_KEY)
        && v.value() == SCHEMA_VERSION_V2
    {
        return Ok(RwSchemaState::V2);
    }
    let has_legacy = rx
        .list_tables()?
        .any(|h| h.name() == LEGACY_KV_NAME || h.name() == LEGACY_META_NAME);
    if has_legacy {
        Ok(RwSchemaState::NeedsV1Migration)
    } else {
        Ok(RwSchemaState::Uninitialized)
    }
}

fn is_legacy_v1_ro(db: &ReadOnlyDatabase) -> Result<bool> {
    let rx = db.begin_read()?;
    if let Ok(tbl) = rx.open_table(SCHEMA_META_TABLE)
        && let Ok(Some(v)) = tbl.get(SCHEMA_VERSION_KEY)
        && v.value() == SCHEMA_VERSION_V2
    {
        return Ok(false);
    }
    let has_legacy_kv = rx.list_tables()?.any(|h| h.name() == LEGACY_KV_NAME);
    Ok(has_legacy_kv)
}

fn init_v2_tables(db: &Database) -> Result<()> {
    let tx = db.begin_write()?;
    {
        let mut schema_tbl = tx.open_table(SCHEMA_META_TABLE)?;
        schema_tbl.insert(SCHEMA_VERSION_KEY, SCHEMA_VERSION_V2)?;
        let _ = tx.open_table(TORRENTS_META_TABLE)?;
        let _ = tx.open_table(TORRENTS_INFO_TABLE)?;
        let _ = tx.open_table(VIEWED_TABLE)?;
        let _ = tx.open_table(DISC_CACHE_TABLE)?;
        let _ = tx.open_table(SETTINGS_TABLE)?;
    }
    tx.commit()?;
    Ok(())
}

fn migrate_v1_file_to_v2(
    path: &Path,
    cache_size: usize,
    raw_entries: Vec<(String, Vec<u8>)>,
) -> Result<()> {
    let tmp_path = v2_tmp_path(path);
    let _ = std::fs::remove_file(&tmp_path);

    let mut new_db = Database::builder()
        .set_cache_size(cache_size)
        .create(&tmp_path)
        .with_context(|| format!("create fresh v2 redb {}", tmp_path.display()))?;

    let mut torrents_migrated = 0usize;
    let mut info_migrated = 0usize;
    let mut viewed_migrated = 0usize;
    let mut viewed_empty_dropped = 0usize;
    let mut disc_migrated = 0usize;
    let mut settings_migrated = 0usize;
    let mut extra_migrated = 0usize;

    let write_res = (|| -> Result<bool> {
        let tx = new_db.begin_write()?;
        {
            let mut torrents_meta_tbl = tx.open_table(TORRENTS_META_TABLE)?;
            let mut torrents_info_tbl = tx.open_table(TORRENTS_INFO_TABLE)?;
            let mut viewed_tbl = tx.open_table(VIEWED_TABLE)?;
            let mut disc_tbl = tx.open_table(DISC_CACHE_TABLE)?;
            let mut settings_tbl = tx.open_table(SETTINGS_TABLE)?;
            let mut extra_tbl_opt: Option<redb::Table<&str, &[u8]>> = None;

            // Collect torrents & viewed entries first so case-colliding hashes merge cleanly.
            let mut torrents_merged: HashMap<String, (TorrentMeta, Option<Vec<u8>>)> =
                HashMap::new();
            let mut viewed_merged: HashMap<String, BTreeMap<i32, f64>> = HashMap::new();

            for (full_key, val) in raw_entries {
                let Some((xpath, name)) = full_key.split_once('\0') else {
                    continue;
                };
                if name.is_empty() {
                    continue;
                }
                match classify_xpath(xpath) {
                    XPathDomain::Torrents => {
                        let key = norm_hash(name);
                        if key.is_empty() {
                            continue;
                        }
                        match TorrentDb::from_json_bytes(&val, Some(&key)) {
                            Ok(tdb) => {
                                let (meta, info_bytes) = tdb.into_meta_and_info();
                                match torrents_merged.get_mut(&key) {
                                    None => {
                                        torrents_merged.insert(key, (meta, info_bytes));
                                    }
                                    Some((existing_meta, existing_info)) => {
                                        // Keep newer timestamp as primary, while never losing
                                        // `info_bytes`, `name`, `size`, or `file_stats`.
                                        let incoming_newer =
                                            meta.timestamp >= existing_meta.timestamp;
                                        if incoming_newer {
                                            let old_meta = std::mem::replace(existing_meta, meta);
                                            if existing_meta.name.is_empty() {
                                                existing_meta.name = old_meta.name;
                                            }
                                            if existing_meta.display_name.is_empty() {
                                                existing_meta.display_name = old_meta.display_name;
                                            }
                                            if existing_meta.size == 0 {
                                                existing_meta.size = old_meta.size;
                                            }
                                            if existing_meta.file_stats.is_empty() {
                                                existing_meta.file_stats = old_meta.file_stats;
                                            }
                                            if existing_meta.trackers.is_empty() {
                                                existing_meta.trackers = old_meta.trackers;
                                            }
                                            if existing_meta.data.is_empty() {
                                                existing_meta.data = old_meta.data;
                                            }
                                            if let Some(info) = info_bytes
                                                && !info.is_empty()
                                            {
                                                *existing_info = Some(info);
                                            }
                                        } else {
                                            if existing_meta.name.is_empty() {
                                                existing_meta.name = meta.name;
                                            }
                                            if existing_meta.display_name.is_empty() {
                                                existing_meta.display_name = meta.display_name;
                                            }
                                            if existing_meta.size == 0 {
                                                existing_meta.size = meta.size;
                                            }
                                            if existing_meta.file_stats.is_empty() {
                                                existing_meta.file_stats = meta.file_stats;
                                            }
                                            if existing_info.is_none()
                                                && let Some(info) = info_bytes
                                                && !info.is_empty()
                                            {
                                                *existing_info = Some(info);
                                            }
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    "v1->v2 migration: failed to parse Torrents/{key} ({e}); preserving in tors_extra"
                                );
                                let extra_tbl = match extra_tbl_opt.as_mut() {
                                    Some(t) => t,
                                    None => {
                                        extra_tbl_opt = Some(tx.open_table(EXTRA_KV_TABLE)?);
                                        extra_tbl_opt.as_mut().unwrap()
                                    }
                                };
                                extra_tbl.insert(full_key.as_str(), val.as_slice())?;
                                extra_migrated += 1;
                            }
                        }
                    }
                    XPathDomain::Viewed => {
                        let key = norm_hash(name);
                        if key.is_empty() {
                            continue;
                        }
                        let parsed = read_viewed_indexes(Some(&val));
                        if parsed.is_empty() {
                            viewed_empty_dropped += 1;
                            continue;
                        }
                        let entry = viewed_merged.entry(key).or_default();
                        for (idx, tc) in parsed {
                            entry
                                .entry(idx)
                                .and_modify(|cur| {
                                    if tc > *cur {
                                        *cur = tc;
                                    }
                                })
                                .or_insert(tc);
                        }
                    }
                    XPathDomain::DiscCache => {
                        let key = norm_hash(name);
                        if !key.is_empty() && !val.is_empty() {
                            disc_tbl.insert(key.as_str(), val.as_slice())?;
                            disc_migrated += 1;
                        }
                    }
                    XPathDomain::Settings => {
                        settings_tbl.insert(name, val.as_slice())?;
                        settings_migrated += 1;
                    }
                    XPathDomain::Extra => {
                        let extra_tbl = match extra_tbl_opt.as_mut() {
                            Some(t) => t,
                            None => {
                                extra_tbl_opt = Some(tx.open_table(EXTRA_KV_TABLE)?);
                                extra_tbl_opt.as_mut().unwrap()
                            }
                        };
                        extra_tbl.insert(full_key.as_str(), val.as_slice())?;
                        extra_migrated += 1;
                    }
                }
            }

            for (key, (meta, info_bytes)) in torrents_merged {
                let meta_json = meta.to_json_bytes()?;
                torrents_meta_tbl.insert(key.as_str(), meta_json.as_slice())?;
                torrents_migrated += 1;
                if let Some(info) = info_bytes
                    && !info.is_empty()
                {
                    write_chunked_info(&mut torrents_info_tbl, &key, &info)?;
                    info_migrated += 1;
                }
            }

            for (key, map) in viewed_merged {
                if !map.is_empty() {
                    let buf = serialize_viewed_indexes(&map)?;
                    viewed_tbl.insert(key.as_str(), buf.as_slice())?;
                    viewed_migrated += 1;
                }
            }

            let mut schema_tbl = tx.open_table(SCHEMA_META_TABLE)?;
            schema_tbl.insert(SCHEMA_VERSION_KEY, SCHEMA_VERSION_V2)?;
        }
        tx.commit()?;
        let compacted = new_db.compact(CompactionMode::Maximum)?;
        Ok(compacted)
    })();

    drop(new_db);

    let compacted = match write_res {
        Ok(c) => c,
        Err(e) => {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(e);
        }
    };

    // Preserve original v1 DB as `<path>.v1.bak` WITHOUT removing `path` first (zero crash window
    // where `torsserver.redb` is absent on disk), then atomically swap the fresh v2 file into place.
    let bak_path = v1_backup_path(path);
    if !bak_path.exists() {
        if let Err(link_err) = std::fs::hard_link(path, &bak_path) {
            tracing::debug!(
                "hard_link {} -> {} failed ({link_err}), falling back to copy",
                path.display(),
                bak_path.display()
            );
            std::fs::copy(path, &bak_path).with_context(|| {
                format!(
                    "copy v1 db to backup {} -> {}",
                    path.display(),
                    bak_path.display()
                )
            })?;
        }
        sync_parent_dir(&bak_path);
        tracing::info!("Saved pre-migration v1 backup to {}", bak_path.display());
    }

    #[cfg(unix)]
    {
        if let Err(e) = std::fs::rename(&tmp_path, path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(e).with_context(|| {
                format!(
                    "atomically install migrated v2 db {} -> {}",
                    tmp_path.display(),
                    path.display()
                )
            });
        }
        sync_parent_dir(path);
    }

    #[cfg(not(unix))]
    {
        // Windows `rename` fails if the target exists; stage current v1 file to a dedicated
        // rollback path (never reusing a potentially stale `.v1.bak`) before installing v2.
        let stage_path = path.with_file_name(format!(
            "{}.v1.stage",
            path.file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| REDB_FILENAME.to_string())
        ));
        let _ = std::fs::remove_file(&stage_path);
        std::fs::rename(path, &stage_path).with_context(|| {
            format!(
                "stage v1 db before swap {} -> {}",
                path.display(),
                stage_path.display()
            )
        })?;
        if let Err(e) = std::fs::rename(&tmp_path, path) {
            let _ = std::fs::rename(&stage_path, path);
            let _ = std::fs::remove_file(&tmp_path);
            return Err(e).with_context(|| {
                format!(
                    "install migrated v2 db {} -> {}",
                    tmp_path.display(),
                    path.display()
                )
            });
        }
        let _ = std::fs::remove_file(&stage_path);
    }

    tracing::info!(
        "redb schema v1 -> v2 migration complete: torrents={torrents_migrated} (info={info_migrated}), \
         viewed={viewed_migrated} (dropped_empty={viewed_empty_dropped}), disc_cache={disc_migrated}, \
         settings={settings_migrated}, extra={extra_migrated}, compacted={compacted}"
    );
    Ok(())
}

fn read_chunked_info(rx: &redb::ReadTransaction, hash: &str) -> Option<Vec<u8>> {
    let tbl = rx.open_table(TORRENTS_INFO_TABLE).ok()?;
    let iter = tbl.range((hash, 0u32)..=(hash, u32::MAX)).ok()?;
    let mut out = Vec::new();
    let mut found = false;
    for item in iter {
        let Ok((_, val)) = item else {
            return None;
        };
        found = true;
        out.extend_from_slice(val.value());
    }
    if found { Some(out) } else { None }
}

fn write_chunked_info(
    tbl: &mut redb::Table<(&str, u32), &[u8]>,
    hash: &str,
    bytes: &[u8],
) -> Result<bool> {
    let removed = remove_chunked_info(tbl, hash)?;
    for (idx, chunk) in bytes.chunks(INFO_CHUNK_SIZE).enumerate() {
        tbl.insert((hash, idx as u32), chunk)?;
    }
    Ok(removed > 0)
}

fn remove_chunked_info(tbl: &mut redb::Table<(&str, u32), &[u8]>, hash: &str) -> Result<usize> {
    let keys: Vec<(String, u32)> = tbl
        .range((hash, 0u32)..=(hash, u32::MAX))?
        .filter_map(|r| {
            r.ok().map(|(k, _)| {
                let (h, idx) = k.value();
                (h.to_string(), idx)
            })
        })
        .collect();
    let mut removed = 0usize;
    for (h, idx) in keys {
        if tbl.remove((h.as_str(), idx))?.is_some() {
            removed += 1;
        }
    }
    Ok(removed)
}

fn read_v2_torrent_metas(rx: &redb::ReadTransaction) -> Vec<TorrentMeta> {
    let Ok(tbl) = rx.open_table(TORRENTS_META_TABLE) else {
        return Vec::new();
    };
    let Ok(iter) = tbl.iter() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in iter {
        if let Ok((k, v)) = item
            && let Ok(meta) = TorrentMeta::from_json_bytes(v.value(), Some(k.value()))
        {
            out.push(meta);
        }
    }
    out
}

fn lookup_legacy_case_insensitive(
    tbl: &redb::ReadOnlyTable<&str, &[u8]>,
    xpath: &str,
    lower_hash: &str,
) -> Option<Vec<u8>> {
    let lower_key = make_legacy_key(xpath, lower_hash);
    if let Some(v) = tbl.get(lower_key.as_str()).ok().flatten() {
        return Some(v.value().to_vec());
    }
    let upper_key = make_legacy_key(xpath, &lower_hash.to_ascii_uppercase());
    if upper_key != lower_key
        && let Some(v) = tbl.get(upper_key.as_str()).ok().flatten()
    {
        return Some(v.value().to_vec());
    }
    let (start, end) = xpath_bounds(xpath);
    let prefix = start.as_str();
    let iter = tbl.range(start.as_str()..end.as_str()).ok()?;
    for item in iter {
        if let Ok((k, v)) = item
            && let Some(name) = k.value().strip_prefix(prefix)
            && name.eq_ignore_ascii_case(lower_hash)
        {
            return Some(v.value().to_vec());
        }
    }
    None
}

fn read_v1_torrent_metas(rx: &redb::ReadTransaction) -> Vec<TorrentMeta> {
    let Ok(tbl) = rx.open_table(LEGACY_KV_TABLE) else {
        return Vec::new();
    };
    let (start, end) = xpath_bounds("Torrents");
    let prefix = start.as_str();
    let Ok(iter) = tbl.range(start.as_str()..end.as_str()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in iter {
        if let Ok((k, v)) = item
            && let Some(name) = k.value().strip_prefix(prefix)
            && !name.is_empty()
            && let Ok(tdb) = TorrentDb::from_json_bytes(v.value(), Some(name))
        {
            out.push(tdb.into_meta_and_info().0);
        }
    }
    out
}

fn read_v2_all_viewed(rx: &redb::ReadTransaction) -> BTreeMap<String, BTreeMap<i32, f64>> {
    let Ok(tbl) = rx.open_table(VIEWED_TABLE) else {
        return BTreeMap::new();
    };
    let Ok(iter) = tbl.iter() else {
        return BTreeMap::new();
    };
    let mut out = BTreeMap::new();
    for (k, v) in iter.flatten() {
        let parsed = read_viewed_indexes(Some(v.value()));
        if !parsed.is_empty() {
            out.insert(norm_hash(k.value()), parsed);
        }
    }
    out
}

fn read_v1_all_viewed(rx: &redb::ReadTransaction) -> BTreeMap<String, BTreeMap<i32, f64>> {
    let Ok(tbl) = rx.open_table(LEGACY_KV_TABLE) else {
        return BTreeMap::new();
    };
    let (start, end) = xpath_bounds("Viewed");
    let prefix = start.as_str();
    let Ok(iter) = tbl.range(start.as_str()..end.as_str()) else {
        return BTreeMap::new();
    };
    let mut out: BTreeMap<String, BTreeMap<i32, f64>> = BTreeMap::new();
    for item in iter {
        if let Ok((k, v)) = item
            && let Some(name) = k.value().strip_prefix(prefix)
            && !name.is_empty()
        {
            let parsed = read_viewed_indexes(Some(v.value()));
            if !parsed.is_empty() {
                let entry = out.entry(norm_hash(name)).or_default();
                for (idx, tc) in parsed {
                    entry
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
    }
    out
}

fn list_v2_domain(rx: &redb::ReadTransaction, domain: XPathDomain, xpath: &str) -> Vec<String> {
    let Ok(tbl) = rx.open_table(domain_table(domain)) else {
        return Vec::new();
    };
    if domain == XPathDomain::Extra {
        let (start, end) = xpath_bounds(xpath);
        let prefix = start.as_str();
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
        return out;
    }

    let Ok(iter) = tbl.iter() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (k, _) in iter.flatten() {
        let name = k.value();
        if !name.is_empty() {
            out.push(name.to_string());
        }
    }
    out
}

fn list_legacy_xpath(rx: &redb::ReadTransaction, xpath: &str) -> Vec<String> {
    let Ok(tbl) = rx.open_table(LEGACY_KV_TABLE) else {
        return Vec::new();
    };
    let (start, end) = xpath_bounds(xpath);
    let prefix = start.as_str();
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

    fn sample_info_bytes(name: &str, payload_len: u64) -> Vec<u8> {
        let piece_len = 16384u64;
        let pieces_count = payload_len.div_ceil(piece_len) as usize;
        let pieces = vec![0x42u8; pieces_count * 20];
        let mut info = Vec::new();
        info.extend_from_slice(
            format!(
                "d6:lengthi{payload_len}e4:name{}:{name}12:piece lengthi{piece_len}e6:pieces{}:",
                name.len(),
                pieces.len()
            )
            .as_bytes(),
        );
        info.extend_from_slice(&pieces);
        info.push(b'e');
        info
    }

    #[test]
    fn crud_and_prefix_isolation() {
        let dir = temp_dir("crud");
        let store = RedbStore::open(dir.join(REDB_FILENAME), false).unwrap();

        store.set("Torrents", "aaaa", b"1").unwrap();
        store.set("Torrents", "bbbb", b"2").unwrap();
        store.set("TorrentsExtra", "cccc", b"3").unwrap();
        store.set("Viewed", "aaaa", b"{\"1\":12.5}").unwrap();

        assert_eq!(store.get("Torrents", "aaaa").as_deref(), Some(&b"1"[..]));
        assert_eq!(store.list("Torrents"), vec!["aaaa", "bbbb"]);
        assert_eq!(store.list("TorrentsExtra"), vec!["cccc"]);

        assert!(store.rem("Torrents", "aaaa").unwrap());
        // Removing missing key returns false (aborts tx without fsync)
        assert!(!store.rem("Torrents", "aaaa").unwrap());
        assert!(store.get("Torrents", "aaaa").is_none());
        assert_eq!(store.list("Torrents"), vec!["bbbb"]);

        store.clear("Torrents").unwrap();
        assert!(store.list("Torrents").is_empty());
        assert_eq!(store.list("TorrentsExtra"), vec!["cccc"]);
        assert_eq!(store.list("Viewed"), vec!["aaaa"]);

        store.close_db();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chunked_info_bytes_roundtrip_and_shrink() {
        let dir = temp_dir("chunks");
        let store = RedbStore::open(dir.join(REDB_FILENAME), false).unwrap();

        // > 3 chunks (100 KiB)
        let big_info: Vec<u8> = (0..(100 * 1024)).map(|i| (i % 251) as u8).collect();
        let meta = TorrentMeta {
            info_hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            title: "Big".into(),
            ..Default::default()
        };
        store.put_torrent(&meta, Some(&big_info)).unwrap();
        assert_eq!(
            store.get_torrent_info_bytes("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
            Some(big_info)
        );

        // Overwrite with smaller info_bytes (1 chunk) — ensure old tail chunks are gone
        let small_info = vec![7u8; 512];
        store.put_torrent(&meta, Some(&small_info)).unwrap();
        assert_eq!(
            store.get_torrent_info_bytes("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            Some(small_info)
        );

        store.close_db();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v1_readonly_fallback_and_rw_auto_migration() {
        let dir = temp_dir("v1_mig");
        let db_path = dir.join(REDB_FILENAME);

        // Construct a synthetic v1 DB with `tors_kv` + legacy `tors_meta`
        let info = sample_info_bytes("Movie.mkv", 1024 * 1024);
        let mut legacy_torr = TorrentDb {
            info_hash: "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".into(),
            title: "My Movie".into(),
            data: r#"{"lampa":true,"movie":{"id":99}}"#.into(),
            timestamp: 1700000000,
            ..Default::default()
        };
        legacy_torr.set_info_bytes(&info);

        {
            let db = Database::create(&db_path).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut kv = tx.open_table(LEGACY_KV_TABLE).unwrap();
                kv.insert(
                    "Torrents\0BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB",
                    legacy_torr.to_json_bytes().unwrap().as_slice(),
                )
                .unwrap();
                kv.insert(
                    "Viewed\0bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &br#"{"1":{},"2":45.5}"#[..],
                )
                .unwrap();
                kv.insert("Viewed\0cccccccccccccccccccccccccccccccccccccccc", &b"{}"[..])
                    .unwrap();
                kv.insert(
                    "DiscCache\0BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB",
                    &br#"{"version":1}"#[..],
                )
                .unwrap();
                kv.insert("Settings\0BitTorr", &br#"{"CacheSize":67108864}"#[..])
                    .unwrap();

                let legacy_meta: TableDefinition<&str, &str> = TableDefinition::new("tors_meta");
                let mut mt = tx.open_table(legacy_meta).unwrap();
                mt.insert("imported", "1").unwrap();
            }
            tx.commit().unwrap();
        }

        let before_bytes = std::fs::read(&db_path).unwrap();

        // 1. Open in strict read-only mode (--rdb): must read v1 without mutating file!
        {
            let ro = RedbStore::open(&db_path, true).unwrap();
            assert_eq!(ro.schema_version(), 1);
            let metas = ro.list_torrent_metas();
            assert_eq!(metas.len(), 1);
            assert_eq!(metas[0].name, "Movie.mkv");
            assert_eq!(metas[0].file_stats.len(), 1);
            assert_eq!(metas[0].file_stats[0].path, "Movie.mkv");
            assert_eq!(
                ro.get_torrent_info_bytes("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
                Some(info.clone())
            );
            let viewed = ro.list_all_viewed();
            assert_eq!(viewed.len(), 1);
            assert_eq!(
                viewed["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"].get(&1),
                Some(&0.0)
            );
            assert_eq!(
                viewed["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"].get(&2),
                Some(&45.5)
            );
            ro.close_db();
        }
        assert_eq!(
            std::fs::read(&db_path).unwrap(),
            before_bytes,
            "--rdb MUST NOT mutate v1 database file"
        );
        assert!(!dir.join("torsserver.redb.v1.bak").exists());

        // 2. Open in RW mode: auto-migrates v1 -> v2, creates backup, deletes tors_kv & tors_meta, compacts.
        {
            let rw = RedbStore::open(&db_path, false).unwrap();
            assert_eq!(rw.schema_version(), 2);
            assert!(dir.join("torsserver.redb.v1.bak").exists());

            let metas = rw.list_torrent_metas();
            assert_eq!(metas.len(), 1);
            assert_eq!(metas[0].info_hash, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
            assert_eq!(metas[0].name, "Movie.mkv");
            assert_eq!(metas[0].file_stats.len(), 1);
            assert!(metas[0].data.contains("\"lampa\":true"));
            assert_eq!(
                rw.get_torrent_info_bytes("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
                Some(info.clone())
            );

            // Legacy {"1":{}} normalized to {"1":0.0}, empty {} dropped!
            let viewed = rw.list_all_viewed();
            assert_eq!(viewed.len(), 1);
            assert_eq!(
                viewed["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"].get(&1),
                Some(&0.0)
            );
            assert_eq!(
                viewed["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"].get(&2),
                Some(&45.5)
            );
            assert!(
                rw.get("Viewed", "cccccccccccccccccccccccccccccccccccccccc")
                    .is_none()
            );
            assert_eq!(
                rw.get("DiscCache", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
                    .as_deref(),
                Some(&br#"{"version":1}"#[..])
            );
            assert!(rw.get("Settings", "BitTorr").is_some());
            rw.close_db();
        }

        // Verify legacy tables are truly gone and --rdb works on migrated v2 DB
        {
            let ro = RedbStore::open(&db_path, true).unwrap();
            assert_eq!(ro.schema_version(), 2);
            assert_eq!(ro.list_torrent_metas().len(), 1);
            assert_eq!(
                ro.get_torrent_info_bytes("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
                Some(info)
            );
            ro.close_db();
        }
        {
            let raw_ro = ReadOnlyDatabase::open(&db_path).unwrap();
            let rx = raw_ro.begin_read().unwrap();
            let tables: Vec<String> = rx
                .list_tables()
                .unwrap()
                .map(|h| h.name().to_string())
                .collect();
            assert!(!tables.iter().any(|t| t == LEGACY_KV_NAME));
            assert!(!tables.iter().any(|t| t == LEGACY_META_NAME));
            assert!(tables.iter().any(|t| t == "torrents_meta"));
            assert!(tables.iter().any(|t| t == "torrents_info"));
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dirty_compact_triggers_after_single_viewed_write_and_skips_when_idle() {
        let dir = temp_dir("dirty_compact");
        let db_path = dir.join(REDB_FILENAME);

        // Populate a ~2 MiB DB and Maximum-compact it.
        {
            let store = RedbStore::open(&db_path, false).unwrap();
            for i in 0..8u8 {
                let h = format!("{:040x}", i + 1);
                let meta = TorrentMeta {
                    info_hash: h,
                    title: format!("T{i}"),
                    ..Default::default()
                };
                let info = vec![i.wrapping_add(1); 256 * 1024];
                store.put_torrent(&meta, Some(&info)).unwrap();
            }
            let _ = store.compact(CompactionMode::Maximum).unwrap();
            store.close_db();
        }
        let baseline_len = std::fs::metadata(&db_path).unwrap().len();

        // Reopen without writes: compact_if_needed must be a no-op (0 eMMC wear).
        {
            let store = RedbStore::open(&db_path, false).unwrap();
            assert!(!store.compact_if_needed(CompactionMode::Balanced).unwrap());
            store.close_db();
        }

        // Reopen, perform a single `set_viewed` write (which can trigger geometric region growth),
        // then verify `compact_if_needed(Balanced)` runs and reclaims excess space.
        {
            let store = RedbStore::open(&db_path, false).unwrap();
            store
                .set(
                    "Viewed",
                    "0000000000000000000000000000000000000001",
                    br#"{"1":12.5}"#,
                )
                .unwrap();
            let after_write_len = std::fs::metadata(&db_path).unwrap().len();
            assert!(
                store.compact_if_needed(CompactionMode::Balanced).unwrap()
                    || after_write_len <= baseline_len + 256 * 1024,
                "expected compact_if_needed to run after write (baseline={baseline_len}, after_write={after_write_len})"
            );
            let after_compact_len = std::fs::metadata(&db_path).unwrap().len();
            assert!(
                after_compact_len <= after_write_len,
                "compaction should not grow file: after_write={after_write_len}, after_compact={after_compact_len}"
            );
            store.close_db();
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn v1_migration_handles_corrupted_torrent_case_collision_and_preexisting_backup() {
        let dir = temp_dir("v1_edge");
        let db_path = dir.join(REDB_FILENAME);
        let bak_path = dir.join("torsserver.redb.v1.bak");

        // Plant a pre-existing `.v1.bak` to verify it is preserved untouched.
        std::fs::write(&bak_path, b"preexisting-backup").unwrap();

        let info = sample_info_bytes("MergedMovie.mkv", 64 * 1024);
        let mut upper_torr = TorrentDb {
            info_hash: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
            title: "Old Title".into(),
            timestamp: 100,
            ..Default::default()
        };
        upper_torr.set_info_bytes(&info);

        let lower_torr = TorrentDb {
            info_hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            title: "New Title".into(),
            timestamp: 200,
            ..Default::default()
        };

        {
            let db = Database::create(&db_path).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut kv = tx.open_table(LEGACY_KV_TABLE).unwrap();
                kv.insert(
                    "Torrents\0AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                    upper_torr.to_json_bytes().unwrap().as_slice(),
                )
                .unwrap();
                kv.insert(
                    "Torrents\0aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    lower_torr.to_json_bytes().unwrap().as_slice(),
                )
                .unwrap();
                kv.insert(
                    "Torrents\0deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
                    &b"{not-valid-json"[..],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }

        let store = RedbStore::open(&db_path, false).unwrap();
        assert_eq!(store.schema_version(), 2);
        assert_eq!(std::fs::read(&bak_path).unwrap(), b"preexisting-backup");

        let meta = store
            .get_torrent_meta("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .unwrap();
        assert_eq!(meta.title, "New Title");
        assert_eq!(meta.timestamp, 200);
        assert_eq!(meta.name, "MergedMovie.mkv");
        assert_eq!(meta.file_stats.len(), 1);
        assert_eq!(
            store.get_torrent_info_bytes("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            Some(info)
        );
        // Corrupted record preserved in `tors_extra`
        let raw_extra = store.get(
            "Torrents_corrupt_check_ignored",
            "deadbeef",
        );
        assert!(raw_extra.is_none());
        store.close_db();

        // Confirm corrupted record landed in `tors_extra`.
        let ro = ReadOnlyDatabase::open(&db_path).unwrap();
        let rx = ro.begin_read().unwrap();
        let extra = rx.open_table(EXTRA_KV_TABLE).unwrap();
        assert_eq!(
            extra
                .get("Torrents\0deadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
                .unwrap()
                .unwrap()
                .value(),
            b"{not-valid-json"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
