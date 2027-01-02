//! High-level `SettingsStore` coordinating `RedbStore` (v2), `JsonDb`, `XPathDbRouter`,
//! lightweight typed RAM indexes (`btsets`, `torrents_meta`, `viewed`), `AuthStore`,
//! `DiscCache`, and debounced `TrackTimecode` persistence.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use parking_lot::{Mutex, RwLock};
use redb::CompactionMode;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::args::{ExecArgs, DEFAULT_PORT, DEFAULT_SSL_PORT};
use crate::auth::AuthStore;
use crate::btsets::BtSets;
use crate::disc_cache::{get_disc_cache, rem_disc_cache, set_disc_cache};
use crate::json_store::JsonDb;
use crate::migrate::{is_json_equal, migrate_all, migrate_single, smart_migrate};
use crate::redb_store::RedbStore;
use crate::router::XPathDbRouter;
use crate::torrent_db::{TorrentDb, TorrentMeta};
use crate::torrserver_db::TorrServerDb;
use crate::viewed::{read_viewed_indexes, serialize_viewed_indexes, Viewed};

/// Debounce window for coalescing repeated `TrackTimecode` updates to eMMC.
const TIMECODE_DEBOUNCE_WINDOW: Duration = Duration::from_secs(5);

/// Storage preference response/request matching Go `/storage/settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoragePreferences {
    pub settings: String,
    pub viewed: String,
    #[serde(rename = "viewedCount", default)]
    pub viewed_count: usize,
}

#[derive(Default)]
struct PendingTimecodes {
    /// `(lowercase_hash, file_index) -> latest timecode` waiting to be flushed.
    entries: HashMap<(String, i32), f64>,
    /// Last disk flush timestamp per `(lowercase_hash, file_index)`.
    last_flush: HashMap<(String, i32), Instant>,
}

/// Complete settings and persistence container for a running TorrServer instance.
pub struct SettingsStore {
    pub path: PathBuf,
    read_only: AtomicBool,
    pub http_auth: AtomicBool,
    pub ssl: AtomicBool,
    pub port: RwLock<String>,
    pub ssl_port: RwLock<String>,
    pub ips: RwLock<Vec<String>>,
    pub internal_port: Arc<RwLock<Option<u16>>>,
    pub pub_ipv4: RwLock<String>,
    pub pub_ipv6: RwLock<String>,
    pub tor_addr: RwLock<String>,
    pub max_size: RwLock<i64>,
    pub args: RwLock<ExecArgs>,

    redb: Arc<RedbStore>,
    json: Arc<JsonDb>,
    router: Arc<XPathDbRouter>,

    btsets: RwLock<BtSets>,
    /// Lightweight RAM index of saved torrents (metadata + pre-computed `file_stats`; NO `info_bytes`).
    torrents_meta: RwLock<HashMap<String, TorrentMeta>>,
    /// Lightweight RAM index of viewed entries (`lowercase_hash -> {file_index -> timecode}`).
    viewed_index: RwLock<BTreeMap<String, BTreeMap<i32, f64>>>,
    /// Coalesced `TrackTimecode` updates awaiting periodic or shutdown flush.
    pending_tc: Mutex<PendingTimecodes>,

    torrent_mu: Mutex<()>,
    viewed_mu: Mutex<()>,
    migration_lock: RwLock<()>,
    flusher_cancel: Mutex<Option<CancellationToken>>,
    pub auth: RwLock<Option<AuthStore>>,
}

impl SettingsStore {
    /// Initializes storage and populates lightweight typed RAM indexes.
    pub fn init(dir: impl Into<PathBuf>, read_only: bool) -> Result<Arc<Self>> {
        let dir = dir.into();
        let redb = Arc::new(
            RedbStore::open_in_dir(&dir, read_only)
                .with_context(|| format!("open redb in {}", dir.display()))?,
        );
        let json = Arc::new(JsonDb::new_with_read_only(&dir, read_only));

        if !read_only
            && let Ok(mode) = std::env::var("TS_MIGRATION_MODE")
            && !mode.is_empty()
        {
            tracing::info!("Executing forced migration: {mode}");
            if let Err(e) = smart_migrate(redb.as_ref(), json.as_ref(), &mode) {
                tracing::warn!("Migration warning: {e}");
            }
        }

        let (settings_in_json, viewed_in_json) =
            determine_storage_preferences(redb.as_ref(), json.as_ref());

        if !read_only {
            apply_clean_migrations(
                redb.as_ref(),
                json.as_ref(),
                settings_in_json,
                viewed_in_json,
            );
        }

        let router = Arc::new(XPathDbRouter::new());
        if settings_in_json {
            let _ = router.register_route(json.clone(), "Settings");
        } else {
            let _ = router.register_route(redb.clone(), "Settings");
        }
        if viewed_in_json {
            let _ = router.register_route(json.clone(), "Viewed");
        } else {
            let _ = router.register_route(redb.clone(), "Viewed");
        }
        let _ = router.register_route(redb.clone(), "Torrents");
        let _ = router.register_route(redb.clone(), "DiscCache");

        let mut btsets = load_btsets(router.as_ref(), read_only);
        if btsets.store_settings_in_json != settings_in_json
            || btsets.store_viewed_in_json != viewed_in_json
        {
            btsets.store_settings_in_json = settings_in_json;
            btsets.store_viewed_in_json = viewed_in_json;
            if !read_only
                && let Ok(buf) = btsets.to_json_bytes()
                && let Err(e) = router.set("Settings", "BitTorr", &buf)
            {
                tracing::warn!("Failed to persist storage preference flags: {e}");
            }
        }

        // Load lightweight typed RAM indexes (no cold `torrents_info` loaded into RAM).
        let mut torrents_meta = HashMap::new();
        for meta in redb.list_torrent_metas() {
            let key = meta.hash_hex();
            if !key.is_empty() {
                torrents_meta.insert(key, meta);
            }
        }

        let viewed_index = load_viewed_index(redb.as_ref(), json.as_ref(), viewed_in_json);

        let auth = AuthStore::load_from_dir(&dir);

        tracing::info!(
            "Storage: Settings->{}, Viewed->{}, Torrents->redb(v{}, {}), DiscCache->redb (indexed: {} torrents, {} viewed hashes)",
            if settings_in_json { "JSON" } else { "redb" },
            if viewed_in_json { "JSON" } else { "redb" },
            redb.schema_version(),
            if read_only { "ro" } else { "rw" },
            torrents_meta.len(),
            viewed_index.len(),
        );

        let store = Arc::new(Self {
            path: dir,
            read_only: AtomicBool::new(read_only),
            http_auth: AtomicBool::new(false),
            ssl: AtomicBool::new(false),
            port: RwLock::new(DEFAULT_PORT.to_string()),
            ssl_port: RwLock::new(DEFAULT_SSL_PORT.to_string()),
            ips: RwLock::new(Vec::new()),
            internal_port: Arc::new(RwLock::new(None)),
            pub_ipv4: RwLock::new(String::new()),
            pub_ipv6: RwLock::new(String::new()),
            tor_addr: RwLock::new(String::new()),
            max_size: RwLock::new(0),
            args: RwLock::new(ExecArgs::default()),
            redb,
            json,
            router,
            btsets: RwLock::new(btsets),
            torrents_meta: RwLock::new(torrents_meta),
            viewed_index: RwLock::new(viewed_index),
            pending_tc: Mutex::new(PendingTimecodes::default()),
            torrent_mu: Mutex::new(()),
            viewed_mu: Mutex::new(()),
            migration_lock: RwLock::new(()),
            flusher_cancel: Mutex::new(None),
            auth: RwLock::new(auth),
        });

        if !read_only
            && std::env::var("TS_PRUNE_ORPHAN_VIEWED")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false)
        {
            match store.prune_orphan_viewed() {
                Ok(pruned) if pruned > 0 => {
                    let compacted = store.compact(CompactionMode::Maximum).unwrap_or(false);
                    tracing::info!(
                        "TS_PRUNE_ORPHAN_VIEWED: pruned {pruned} orphan viewed hashes (compacted={compacted})"
                    );
                }
                Ok(_) => {
                    tracing::info!("TS_PRUNE_ORPHAN_VIEWED: 0 orphan viewed hashes found");
                }
                Err(e) => {
                    tracing::warn!("TS_PRUNE_ORPHAN_VIEWED failed: {e}");
                }
            }
        }

        Ok(store)
    }

    /// Starts the periodic background flusher for coalesced `TrackTimecode` updates.
    /// Safe to call inside a Tokio runtime; stopped automatically by `close()`.
    pub fn start_background_flusher(self: &Arc<Self>) {
        if self.is_read_only() {
            return;
        }
        let mut slot = self.flusher_cancel.lock();
        if slot.is_some() {
            return;
        }
        let cancel = CancellationToken::new();
        let child = cancel.clone();
        *slot = Some(cancel);
        drop(slot);

        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(TIMECODE_DEBOUNCE_WINDOW);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await; // skip immediate tick
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    _ = interval.tick() => {
                        let Some(store) = weak.upgrade() else {
                            break;
                        };
                        let store_bg = Arc::clone(&store);
                        let _ = tokio::task::spawn_blocking(move || {
                            if let Err(e) = store_bg.flush_pending_viewed() {
                                tracing::warn!("Periodic timecode flush failed: {e}");
                            }
                        }).await;
                    }
                }
            }
        });
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Relaxed)
    }

    pub fn btsets(&self) -> BtSets {
        self.btsets.read().clone()
    }

    pub fn is_debug(&self) -> bool {
        self.btsets.read().enable_debug
    }

    /// Persists `BtSets` first, updating the in-memory copy strictly AFTER commit succeeds.
    ///
    /// Always preserves the active `store_settings_in_json` and `store_viewed_in_json` routing
    /// flags (backend switches are managed exclusively by `set_storage_preferences()` so
    /// `POST /settings` cannot cause split-brain routing against `XPathDbRouter`).
    pub fn set_btsets(&self, mut sets: BtSets) -> Result<()> {
        if self.is_read_only() {
            return Ok(());
        }
        let _mig = self.migration_lock.read();
        {
            let cur = self.btsets.read();
            sets.store_settings_in_json = cur.store_settings_in_json;
            sets.store_viewed_in_json = cur.store_viewed_in_json;
        }
        sets.normalize();
        let buf = sets.to_json_bytes()?;
        self.router.set("Settings", "BitTorr", &buf)?;
        *self.btsets.write() = sets;
        Ok(())
    }

    /// Resets `BtSets` to defaults, preserving active storage backend routing flags and
    /// persisting first before updating in-memory state.
    pub fn reset_default_btsets(&self) -> Result<BtSets> {
        let _mig = self.migration_lock.read();
        let mut defaults = BtSets::default();
        {
            let cur = self.btsets.read();
            defaults.store_settings_in_json = cur.store_settings_in_json;
            defaults.store_viewed_in_json = cur.store_viewed_in_json;
        }
        if !self.is_read_only() {
            let buf = defaults.to_json_bytes()?;
            self.router.set("Settings", "BitTorr", &buf)?;
        }
        *self.btsets.write() = defaults.clone();
        Ok(defaults)
    }

    pub fn db(&self) -> Arc<dyn TorrServerDb> {
        self.router.clone()
    }

    pub fn redb(&self) -> Arc<RedbStore> {
        self.redb.clone()
    }

    pub fn json_db(&self) -> Arc<JsonDb> {
        self.json.clone()
    }

    pub fn dir(&self) -> &Path {
        &self.path
    }

    pub fn reload_auth(&self) {
        *self.auth.write() = AuthStore::load_from_dir(&self.path);
    }

    pub fn set_auth_accounts(&self, accounts: &HashMap<String, String>) {
        *self.auth.write() = Some(AuthStore::from_accounts(accounts));
    }

    // --- Torrents (v2 split: lightweight RAM `torrents_meta` + on-demand cold `torrents_info`) ---

    /// Saves normalized `TorrentMeta` + optional raw `info_bytes` atomically, updating the
    /// in-memory `torrents_meta` index strictly AFTER `redb` commit succeeds.
    pub fn save_torrent_meta_and_info(
        &self,
        mut meta: TorrentMeta,
        info_bytes: Option<&[u8]>,
    ) -> Result<()> {
        if self.is_read_only() {
            return Ok(());
        }
        let _mig = self.migration_lock.read();
        let _g = self.torrent_mu.lock();
        let key = meta.hash_hex();
        if key.is_empty() {
            return Ok(());
        }
        meta.info_hash = key.clone();
        meta.hydrate_from_info_bytes(info_bytes);
        self.redb.put_torrent(&meta, info_bytes)?;
        self.torrents_meta.write().insert(key, meta);
        Ok(())
    }

    /// Updates ONLY `torrents_meta` (e.g. title/poster/category/data) without rewriting cold
    /// `torrents_info` chunks. Updates RAM index strictly AFTER commit succeeds.
    pub fn update_torrent_meta(&self, mut meta: TorrentMeta) -> Result<()> {
        if self.is_read_only() {
            return Ok(());
        }
        let _mig = self.migration_lock.read();
        let _g = self.torrent_mu.lock();
        let key = meta.hash_hex();
        if key.is_empty() {
            return Ok(());
        }
        meta.info_hash = key.clone();
        self.redb.put_torrent_meta_only(&meta)?;
        self.torrents_meta.write().insert(key, meta);
        Ok(())
    }

    /// Compatibility helper accepting a `TorrentDb` (splits into `TorrentMeta` + raw `info_bytes`).
    pub fn add_torrent(&self, torr: TorrentDb) -> Result<()> {
        let (meta, info_bytes) = torr.into_meta_and_info();
        self.save_torrent_meta_and_info(meta, info_bytes.as_deref())
    }

    /// Returns lightweight `TorrentMeta` from the RAM index (O(1), zero disk I/O).
    pub fn get_torrent_meta(&self, hash: &str) -> Option<TorrentMeta> {
        let key = hash.trim().to_ascii_lowercase();
        self.torrents_meta.read().get(&key).cloned()
    }

    /// Reads cold raw bencoded `info_bytes` directly from `redb` (not cached in RAM index).
    pub fn get_torrent_info_bytes(&self, hash: &str) -> Option<Vec<u8>> {
        let _mig = self.migration_lock.read();
        self.redb.get_torrent_info_bytes(hash)
    }

    /// Returns all saved `TorrentMeta` entries from the RAM index, sorted by `timestamp` desc.
    pub fn list_torrent_metas(&self) -> Vec<TorrentMeta> {
        let mut list: Vec<TorrentMeta> = self.torrents_meta.read().values().cloned().collect();
        list.sort_by_key(|a| std::cmp::Reverse(a.timestamp));
        list
    }

    /// Compatibility helper returning full `TorrentDb` (fetches cold `info_bytes` from `redb`).
    pub fn get_torrent(&self, hash: &str) -> Option<TorrentDb> {
        let meta = self.get_torrent_meta(hash)?;
        let info = self.get_torrent_info_bytes(&meta.info_hash);
        Some(TorrentDb::from_meta_and_info(meta, info.as_deref()))
    }

    /// Compatibility helper returning `TorrentDb` list sorted by `timestamp` descending.
    pub fn list_torrents(&self) -> Vec<TorrentDb> {
        self.list_torrent_metas()
            .into_iter()
            .map(|meta| {
                let info = self.get_torrent_info_bytes(&meta.info_hash);
                TorrentDb::from_meta_and_info(meta, info.as_deref())
            })
            .collect()
    }

    /// Removes a torrent along with its `torrents_info`, `DiscCache`, AND associated `Viewed`
    /// records atomically. Updates in-memory indexes strictly AFTER commit succeeds.
    pub fn rem_torrent(&self, hash: &str) -> Result<bool> {
        if self.is_read_only() {
            return Ok(false);
        }
        let _mig = self.migration_lock.read();
        let _tg = self.torrent_mu.lock();
        let _vg = self.viewed_mu.lock();

        let key = hash.trim().to_ascii_lowercase();
        if key.is_empty() {
            return Ok(false);
        }

        let viewed_in_json = self.btsets.read().store_viewed_in_json;
        let removed = self.redb.remove_torrent_cascade(&key, !viewed_in_json)?;
        if viewed_in_json {
            let _ = self.json.rem("Viewed", &key)?;
        }

        // Update RAM indexes strictly AFTER persistent commit succeeded.
        self.torrents_meta.write().remove(&key);
        self.viewed_index.write().remove(&key);
        {
            let mut pending = self.pending_tc.lock();
            pending.entries.retain(|(h, _), _| h != &key);
            pending.last_flush.retain(|(h, _), _| h != &key);
        }
        Ok(removed)
    }

    /// Removes all saved torrents (plus `torrents_info`, `DiscCache`, and associated `Viewed`)
    /// in a single atomic batch transaction, then compacts `redb` (`CompactionMode::Balanced`).
    pub fn wipe_torrents(&self) -> Result<usize> {
        if self.is_read_only() {
            return Ok(0);
        }
        let _mig = self.migration_lock.read();
        let _tg = self.torrent_mu.lock();
        let _vg = self.viewed_mu.lock();

        let hashes: Vec<String> = self.torrents_meta.read().keys().cloned().collect();
        if hashes.is_empty() {
            return Ok(0);
        }

        let viewed_in_json = self.btsets.read().store_viewed_in_json;
        let removed = self.redb.remove_torrents_batch(&hashes, !viewed_in_json)?;
        if viewed_in_json {
            let refs: Vec<&str> = hashes.iter().map(String::as_str).collect();
            let _ = self.json.rem_many("Viewed", &refs)?;
        }

        // Update RAM indexes strictly AFTER persistent commit succeeded.
        let hash_set: HashSet<&str> = hashes.iter().map(String::as_str).collect();
        self.torrents_meta.write().clear();
        {
            let mut vi = self.viewed_index.write();
            for h in &hashes {
                vi.remove(h);
            }
        }
        {
            let mut pending = self.pending_tc.lock();
            pending.entries.retain(|(h, _), _| !hash_set.contains(h.as_str()));
            pending.last_flush.retain(|(h, _), _| !hash_set.contains(h.as_str()));
        }

        drop(_vg);
        drop(_tg);
        drop(_mig);
        let _ = self.compact(CompactionMode::Balanced);
        Ok(removed)
    }

    // --- Viewed (serialized RMW + TrackTimecode coalescing + shutdown flush) ---

    /// Records a file as viewed.
    ///
    /// - Serializes RMW via `viewed_mu` (no lost-update race).
    /// - First-time viewed entries (or `track_timecode == false`) persist synchronously and
    ///   update `viewed_index` strictly after commit.
    /// - Repeated timecode updates (`track_timecode == true && timecode > 0.0`) within
    ///   `TIMECODE_DEBOUNCE_WINDOW` coalesce in memory (immediately visible to `list_viewed`)
    ///   and flush on the periodic timer or `flush_pending_viewed()` / `close()`.
    pub fn set_viewed(&self, vv: &Viewed) -> Result<()> {
        if self.is_read_only() {
            return Ok(());
        }
        let key = vv.hash.trim().to_ascii_lowercase();
        if key.is_empty() {
            return Ok(());
        }
        let _mig = self.migration_lock.read();
        let _vg = self.viewed_mu.lock();

        let track_tc = self.btsets.read().track_timecode;
        let sanitized_tc = if vv.timecode.is_finite() && vv.timecode >= 0.0 {
            vv.timecode
        } else {
            0.0
        };
        let val = if track_tc { sanitized_tc } else { 0.0 };

        let already_exists = self
            .viewed_index
            .read()
            .get(&key)
            .is_some_and(|m| m.contains_key(&vv.file_index));

        // Coalesce repeated timecode heartbeats for already-tracked files.
        let now = Instant::now();
        if track_tc && already_exists && val > 0.0 {
            let mut pending = self.pending_tc.lock();
            if let Some(prev) = pending.last_flush.get(&(key.clone(), vv.file_index)).copied()
                && now.duration_since(prev) < TIMECODE_DEBOUNCE_WINDOW
            {
                pending.entries.insert((key, vv.file_index), val);
                return Ok(());
            }
        }

        let mut next_map = self
            .viewed_index
            .read()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        if next_map.get(&vv.file_index) == Some(&val) {
            let mut pending = self.pending_tc.lock();
            pending.entries.remove(&(key.clone(), vv.file_index));
            if track_tc && val > 0.0 {
                pending.last_flush.insert((key, vv.file_index), now);
            }
            return Ok(());
        }
        next_map.insert(vv.file_index, val);

        let buf = serialize_viewed_indexes(&next_map)?;
        self.router.set("Viewed", &key, &buf)?;

        // Update RAM index & pending debounce metadata strictly AFTER commit succeeded.
        self.viewed_index.write().insert(key.clone(), next_map);
        {
            let mut pending = self.pending_tc.lock();
            pending.entries.remove(&(key.clone(), vv.file_index));
            if track_tc && val > 0.0 {
                pending.last_flush.insert((key, vv.file_index), now);
            }
        }
        Ok(())
    }

    /// Flushes all coalesced `TrackTimecode` updates in a single atomic batch transaction,
    /// updating `viewed_index` strictly AFTER commit succeeds.
    pub fn flush_pending_viewed(&self) -> Result<usize> {
        if self.is_read_only() {
            return Ok(0);
        }
        let _mig = self.migration_lock.read();
        let _vg = self.viewed_mu.lock();
        self.flush_pending_viewed_locked()
    }

    fn flush_pending_viewed_locked(&self) -> Result<usize> {
        let drained: Vec<((String, i32), f64)> = {
            let pending = self.pending_tc.lock();
            if pending.entries.is_empty() {
                return Ok(0);
            }
            pending.entries.iter().map(|(k, v)| (k.clone(), *v)).collect()
        };

        // Group updates by hash and build updated maps without mutating `viewed_index` yet.
        let mut by_hash: BTreeMap<String, BTreeMap<i32, f64>> = BTreeMap::new();
        {
            let vi = self.viewed_index.read();
            for ((hash, idx), tc) in &drained {
                let entry = by_hash
                    .entry(hash.clone())
                    .or_insert_with(|| vi.get(hash).cloned().unwrap_or_default());
                entry.insert(*idx, *tc);
            }
        }

        let viewed_in_json = self.btsets.read().store_viewed_in_json;
        if viewed_in_json {
            let mut serialized: Vec<(String, Vec<u8>)> = Vec::with_capacity(by_hash.len());
            for (h, map) in &by_hash {
                serialized.push((h.clone(), serialize_viewed_indexes(map)?));
            }
            let refs: Vec<(&str, &[u8])> = serialized
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_slice()))
                .collect();
            self.json.set_many("Viewed", &refs)?;
        } else {
            let batch: Vec<(String, BTreeMap<i32, f64>)> = by_hash
                .iter()
                .map(|(h, m)| (h.clone(), m.clone()))
                .collect();
            self.redb.set_viewed_batch(&batch)?;
        }

        // Update RAM index & clear pending queue strictly AFTER commit succeeded.
        {
            let mut vi = self.viewed_index.write();
            for (h, map) in by_hash {
                vi.insert(h, map);
            }
        }
        {
            let now = Instant::now();
            let mut pending = self.pending_tc.lock();
            for (k, _) in &drained {
                pending.entries.remove(k);
                pending.last_flush.insert(k.clone(), now);
            }
        }
        Ok(drained.len())
    }

    /// Removes a single file index (or all entries for `vv.hash` when `file_index == -1`).
    /// Deletes the key completely when the map becomes empty (no `{}` tombstone).
    pub fn rem_viewed(&self, vv: &Viewed) -> Result<()> {
        if self.is_read_only() {
            return Ok(());
        }
        let key = vv.hash.trim().to_ascii_lowercase();
        if key.is_empty() {
            return Ok(());
        }
        let _mig = self.migration_lock.read();
        let _vg = self.viewed_mu.lock();

        if vv.file_index == -1 {
            let _ = self.router.rem("Viewed", &key)?;
            self.viewed_index.write().remove(&key);
            let mut pending = self.pending_tc.lock();
            pending.entries.retain(|(h, _), _| h != &key);
            pending.last_flush.retain(|(h, _), _| h != &key);
            return Ok(());
        }

        let mut next_map = self
            .viewed_index
            .read()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        if next_map.remove(&vv.file_index).is_none() {
            let mut pending = self.pending_tc.lock();
            pending.entries.remove(&(key.clone(), vv.file_index));
            pending.last_flush.remove(&(key, vv.file_index));
            return Ok(());
        }

        if next_map.is_empty() {
            let _ = self.router.rem("Viewed", &key)?;
            self.viewed_index.write().remove(&key);
        } else {
            let buf = serialize_viewed_indexes(&next_map)?;
            self.router.set("Viewed", &key, &buf)?;
            self.viewed_index.write().insert(key.clone(), next_map);
        }
        // Clear pending coalesced timecode strictly AFTER persistent commit succeeded.
        {
            let mut pending = self.pending_tc.lock();
            pending.entries.remove(&(key.clone(), vv.file_index));
            pending.last_flush.remove(&(key, vv.file_index));
        }
        Ok(())
    }

    /// Lists viewed entries for `hash` (or all hashes if empty) directly from the RAM index
    /// overlaid with any pending debounced timecode updates (0ms, zero disk I/O).
    pub fn list_viewed(&self, hash: &str) -> Vec<Viewed> {
        let norm = hash.trim().to_ascii_lowercase();
        let vi = self.viewed_index.read();
        let pending = self.pending_tc.lock();

        let mut ret = Vec::new();
        if !norm.is_empty() {
            if let Some(map) = vi.get(&norm) {
                for (&idx, &tc) in map {
                    let effective_tc = pending
                        .entries
                        .get(&(norm.clone(), idx))
                        .copied()
                        .unwrap_or(tc);
                    ret.push(Viewed {
                        hash: norm.clone(),
                        file_index: idx,
                        timecode: effective_tc,
                    });
                }
            }
            return ret;
        }

        for (h, map) in vi.iter() {
            for (&idx, &tc) in map {
                let effective_tc = pending
                    .entries
                    .get(&(h.clone(), idx))
                    .copied()
                    .unwrap_or(tc);
                ret.push(Viewed {
                    hash: h.clone(),
                    file_index: idx,
                    timecode: effective_tc,
                });
            }
        }
        ret
    }

    /// Removes all `Viewed` hashes that do not correspond to any saved torrent in `torrents_meta`,
    /// in a single atomic batch write transaction. Returns the number of orphan hashes removed.
    pub fn prune_orphan_viewed(&self) -> Result<usize> {
        if self.is_read_only() {
            return Ok(0);
        }
        let _mig = self.migration_lock.read();
        let _tg = self.torrent_mu.lock();
        let _vg = self.viewed_mu.lock();

        let orphans: Vec<String> = {
            let tm = self.torrents_meta.read();
            let vi = self.viewed_index.read();
            vi.keys()
                .filter(|h| !tm.contains_key(*h))
                .cloned()
                .collect()
        };
        if orphans.is_empty() {
            return Ok(0);
        }

        let refs: Vec<&str> = orphans.iter().map(String::as_str).collect();
        let removed = self.router.rem_many("Viewed", &refs)?;

        // Update RAM index strictly AFTER commit succeeded.
        {
            let mut vi = self.viewed_index.write();
            for h in &orphans {
                vi.remove(h);
            }
        }
        {
            let orphan_set: HashSet<&str> = orphans.iter().map(String::as_str).collect();
            let mut pending = self.pending_tc.lock();
            pending.entries.retain(|(h, _), _| !orphan_set.contains(h.as_str()));
            pending.last_flush.retain(|(h, _), _| !orphan_set.contains(h.as_str()));
        }
        Ok(removed)
    }

    // --- DiscCache ---

    pub fn get_disc_cache(&self, hash: &str) -> Option<Vec<u8>> {
        let _mig = self.migration_lock.read();
        get_disc_cache(self.router.as_ref(), hash)
    }

    pub fn set_disc_cache(&self, hash: &str, data: &[u8]) -> Result<()> {
        let _mig = self.migration_lock.read();
        set_disc_cache(self.router.as_ref(), hash, data, self.is_read_only())
    }

    pub fn rem_disc_cache(&self, hash: &str) -> Result<bool> {
        let _mig = self.migration_lock.read();
        rem_disc_cache(self.router.as_ref(), hash, self.is_read_only())
    }

    // --- Storage Preferences ---

    pub fn get_storage_preferences(&self) -> StoragePreferences {
        let sets = self.btsets.read();
        StoragePreferences {
            settings: if sets.store_settings_in_json {
                "json"
            } else {
                "redb"
            }
            .to_string(),
            viewed: if sets.store_viewed_in_json {
                "json"
            } else {
                "redb"
            }
            .to_string(),
            viewed_count: self.viewed_index.read().len(),
        }
    }

    /// Switches storage backends live (`Settings` and/or `Viewed`), migrating data atomically,
    /// updating live `XPathDbRouter` routes, cleaning up the old backend, and refreshing indexes.
    pub fn set_storage_preferences(
        &self,
        settings_pref: Option<&str>,
        viewed_pref: Option<&str>,
    ) -> Result<(), String> {
        if self.is_read_only() {
            return Err("cannot change storage preferences. Read-only mode".to_string());
        }
        let _mig = self.migration_lock.write();
        let _vg = self.viewed_mu.lock();

        // Flush any coalesced timecodes to the current backend before switching.
        self.flush_pending_viewed_locked()
            .map_err(|e| format!("failed to flush pending viewed timecodes: {e}"))?;

        if let Some(pref) = settings_pref
            && !pref.is_empty()
        {
            if !matches!(pref, "json" | "redb" | "bbolt") {
                return Err(format!("invalid settings storage value: {pref}"));
            }
            let use_json = pref == "json";
            if self.btsets.read().store_settings_in_json != use_json {
                let mut sets = self.btsets.read().clone();
                sets.store_settings_in_json = use_json;
                sets.normalize();
                let buf = sets
                    .to_json_bytes()
                    .map_err(|e| format!("serialize btsets: {e}"))?;

                let (src, dst): (&dyn TorrServerDb, Arc<dyn TorrServerDb>) = if use_json {
                    (self.redb.as_ref(), self.json.clone())
                } else {
                    (self.json.as_ref(), self.redb.clone())
                };

                dst.set("Settings", "BitTorr", &buf)
                    .map_err(|e| format!("write settings to new backend: {e}"))?;
                self.router.replace_route(dst, "Settings");
                *self.btsets.write() = sets;
                if let Err(e) = src.rem("Settings", "BitTorr") {
                    tracing::warn!("Failed to remove old Settings entry after switch: {e}");
                }
            }
        }

        if let Some(pref) = viewed_pref
            && !pref.is_empty()
        {
            if !matches!(pref, "json" | "redb" | "bbolt") {
                return Err(format!("invalid viewed storage value: {pref}"));
            }
            let use_json = pref == "json";
            if self.btsets.read().store_viewed_in_json != use_json {
                let (src, dst_ref, dst_arc): (
                    &dyn TorrServerDb,
                    &dyn TorrServerDb,
                    Arc<dyn TorrServerDb>,
                ) = if use_json {
                    (self.redb.as_ref(), self.json.as_ref(), self.json.clone())
                } else {
                    (self.json.as_ref(), self.redb.as_ref(), self.redb.clone())
                };

                let source_count = src.list("Viewed").len();
                let (migrated, skipped, first_error) = migrate_all(src, dst_ref, "Viewed");
                if let Some(e) = first_error {
                    return Err(e);
                }

                // Persist the updated `StoreViewedInJson` flag BEFORE deleting the old source
                // so a settings write failure can never lose the previous backend's data.
                let mut sets = self.btsets.read().clone();
                sets.store_viewed_in_json = use_json;
                sets.normalize();
                let buf = sets
                    .to_json_bytes()
                    .map_err(|e| format!("serialize btsets: {e}"))?;
                self.router
                    .set("Settings", "BitTorr", &buf)
                    .map_err(|e| format!("persist StoreViewedInJson flag: {e}"))?;

                self.router.replace_route(dst_arc, "Viewed");
                *self.btsets.write() = sets;
                let reloaded = load_viewed_index(self.redb.as_ref(), self.json.as_ref(), use_json);
                *self.viewed_index.write() = reloaded;

                if (source_count == 0 || (migrated + skipped) >= source_count)
                    && let Err(e) = src.clear("Viewed")
                {
                    tracing::warn!("Failed to clear old Viewed storage after switch: {e}");
                }
            }
        }

        Ok(())
    }

    /// Compacts the underlying `redb` database with the specified mode.
    pub fn compact(&self, mode: CompactionMode) -> Result<bool> {
        let _mig = self.migration_lock.write();
        self.redb.compact(mode)
    }

    /// Gracefully flushes pending timecodes, compacts `redb` if deletions occurred,
    /// and closes all database handles.
    pub fn close(&self) {
        if let Some(cancel) = self.flusher_cancel.lock().take() {
            cancel.cancel();
        }
        if !self.is_read_only() {
            if let Err(e) = self.flush_pending_viewed() {
                tracing::warn!("Shutdown timecode flush error: {e}");
            }
            if let Err(e) = self.redb.compact_if_needed(CompactionMode::Balanced) {
                tracing::warn!("Shutdown redb compaction error: {e}");
            }
        }
        self.router.close_db();
        self.redb.close_db();
    }
}

fn load_viewed_index(
    redb: &RedbStore,
    json: &JsonDb,
    viewed_in_json: bool,
) -> BTreeMap<String, BTreeMap<i32, f64>> {
    if !viewed_in_json {
        return redb.list_all_viewed();
    }
    let mut out: BTreeMap<String, BTreeMap<i32, f64>> = BTreeMap::new();
    for key in json.list("Viewed") {
        if let Some(bytes) = json.get("Viewed", &key) {
            let parsed = read_viewed_indexes(Some(&bytes));
            if !parsed.is_empty() {
                let norm = key.trim().to_ascii_lowercase();
                let entry = out.entry(norm).or_default();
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

fn determine_storage_preferences(
    redb: &dyn TorrServerDb,
    json: &dyn TorrServerDb,
) -> (bool, bool) {
    if let Some(existing) = load_existing_settings(redb, json) {
        return (existing.store_settings_in_json, existing.store_viewed_in_json);
    }

    let mut settings_in_json = true;
    let mut viewed_in_json = false;

    if let Ok(env) = std::env::var("TS_SETTINGS_STORAGE")
        && !env.is_empty()
    {
        settings_in_json = env == "json";
    }
    if let Ok(env) = std::env::var("TS_VIEWED_STORAGE")
        && !env.is_empty()
    {
        viewed_in_json = env == "json";
    }

    (settings_in_json, viewed_in_json)
}

fn load_existing_settings(redb: &dyn TorrServerDb, json: &dyn TorrServerDb) -> Option<BtSets> {
    if let Some(buf) = json.get("Settings", "BitTorr")
        && let Ok(sets) = BtSets::from_json_bytes_migrated(&buf)
    {
        return Some(sets);
    }
    if let Some(buf) = redb.get("Settings", "BitTorr")
        && let Ok(sets) = BtSets::from_json_bytes_migrated(&buf)
    {
        return Some(sets);
    }
    None
}

fn apply_clean_migrations(
    redb: &dyn TorrServerDb,
    json: &dyn TorrServerDb,
    settings_in_json: bool,
    viewed_in_json: bool,
) {
    let (src, dst) = if settings_in_json {
        (redb, json)
    } else {
        (json, redb)
    };
    match migrate_single(src, dst, "Settings", "BitTorr") {
        Ok(true) => {
            let _ = src.rem("Settings", "BitTorr");
        }
        Ok(false) => {
            // Also clean up identical stale duplicate in source (e.g. leftover settings.json).
            if let (Some(s_buf), Some(d_buf)) =
                (src.get("Settings", "BitTorr"), dst.get("Settings", "BitTorr"))
                && is_json_equal(&s_buf, &d_buf).unwrap_or(false)
            {
                let _ = src.rem("Settings", "BitTorr");
            } else if src.list("Settings").is_empty() {
                // Remove empty `{}` stub file if present.
                let _ = src.clear("Settings");
            }
        }
        Err(e) => tracing::warn!("Clean migration Settings failed: {e}"),
    }

    let (vsrc, vdst) = if viewed_in_json {
        (redb, json)
    } else {
        (json, redb)
    };
    let source_count = vsrc.list("Viewed").len();
    if source_count > 0 {
        let (migrated, skipped, first_error) = migrate_all(vsrc, vdst, "Viewed");
        if first_error.is_none() && (migrated + skipped) >= source_count {
            let _ = vsrc.clear("Viewed");
        }
    } else {
        // Remove empty `{}` stub file if present.
        let _ = vsrc.clear("Viewed");
    }
}

fn load_btsets(tdb: &dyn TorrServerDb, read_only: bool) -> BtSets {
    if let Some(buf) = tdb.get("Settings", "BitTorr")
        && !buf.is_empty()
    {
        match BtSets::from_json_bytes_migrated(&buf) {
            Ok(sets) => return sets,
            Err(e) => tracing::warn!("Error unmarshal btsets: {e}"),
        }
    }
    let defaults = BtSets::default();
    if !read_only
        && let Ok(buf) = defaults.to_json_bytes()
    {
        let _ = tdb.set("Settings", "BitTorr", &buf);
    }
    defaults
}
