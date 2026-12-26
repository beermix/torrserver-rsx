//! High-level `SettingsStore` coordinating `redb`, `JsonDb`, `XPathDbRouter`, `DbReadCache`,
//! `BtSets`, `WafStore`, `AuthStore`, `Torrents`, `Viewed`, and `DiscCache`.
//!
//! Mirrors Go `settings/settings.go` `InitSets()` without relying on mutable global statics.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};

use crate::args::{ExecArgs, DEFAULT_PORT, DEFAULT_SSL_PORT};
use crate::auth::AuthStore;
use crate::btsets::BtSets;
use crate::disc_cache::{get_disc_cache, rem_disc_cache, set_disc_cache};
use crate::json_store::JsonDb;
use crate::migrate::{migrate_all, migrate_single, smart_migrate};
use crate::read_cache::DbReadCache;
use crate::redb_store::RedbStore;
use crate::router::XPathDbRouter;
use crate::torrent_db::TorrentDb;
use crate::torrserver_db::TorrServerDb;
use crate::viewed::{list_viewed, rem_viewed, set_viewed, Viewed};
use crate::waf::{migrate_waf_lists, WafStore};

/// Storage preference response/request matching Go `/storage/settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoragePreferences {
    pub settings: String,
    pub viewed: String,
    #[serde(rename = "viewedCount", default)]
    pub viewed_count: usize,
}

/// Complete settings and persistence container for a running TorrServer instance.
pub struct SettingsStore {
    pub path: PathBuf,
    read_only: AtomicBool,
    search_wa: AtomicBool,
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
    tdb: Arc<DbReadCache>,
    btsets: RwLock<BtSets>,
    torrent_mu: Mutex<()>,
    migration_lock: RwLock<()>,
    pub waf: Arc<WafStore>,
    pub auth: RwLock<Option<AuthStore>>,
}

impl SettingsStore {
    /// Initializes storage matching Go `settings.InitSets(readOnly, searchWA)`.
    ///
    /// Automatically imports from Go `config.db` once if `torsserver.redb` is absent or empty,
    /// leaving `config.db` strictly untouched.
    pub fn init(dir: impl Into<PathBuf>, read_only: bool, search_wa: bool) -> Result<Arc<Self>> {
        let dir = dir.into();
        let redb = Arc::new(
            RedbStore::open_or_import(&dir, read_only)
                .with_context(|| format!("open/import redb in {}", dir.display()))?,
        );
        let json = Arc::new(JsonDb::new(&dir));

        if let Ok(mode) = std::env::var("TS_MIGRATION_MODE")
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
            apply_clean_migrations(redb.as_ref(), json.as_ref(), settings_in_json, viewed_in_json);
            migrate_waf_lists(&dir, read_only);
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

        let tdb = Arc::new(DbReadCache::new(router, read_only));

        let mut btsets = load_btsets(tdb.as_ref(), read_only);
        if btsets.store_settings_in_json != settings_in_json
            || btsets.store_viewed_in_json != viewed_in_json
        {
            btsets.store_settings_in_json = settings_in_json;
            btsets.store_viewed_in_json = viewed_in_json;
            if !read_only
                && let Ok(buf) = btsets.to_json_bytes()
            {
                tdb.set("Settings", "BitTorr", &buf);
            }
        }

        let waf = Arc::new(WafStore::new(&dir, read_only));
        let auth = AuthStore::load_from_dir(&dir);

        tracing::info!(
            "Storage: Settings->{}, Viewed->{}, Torrents->redb, DiscCache->redb",
            if settings_in_json { "JSON" } else { "redb" },
            if viewed_in_json { "JSON" } else { "redb" }
        );

        Ok(Arc::new(Self {
            path: dir,
            read_only: AtomicBool::new(read_only),
            search_wa: AtomicBool::new(search_wa),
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
            tdb,
            btsets: RwLock::new(btsets),
            torrent_mu: Mutex::new(()),
            migration_lock: RwLock::new(()),
            waf,
            auth: RwLock::new(auth),
        }))
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Relaxed)
    }

    pub fn search_wa(&self) -> bool {
        self.search_wa.load(Ordering::Relaxed)
    }

    pub fn btsets(&self) -> BtSets {
        self.btsets.read().clone()
    }

    pub fn is_debug(&self) -> bool {
        self.btsets.read().enable_debug
    }

    pub fn set_btsets(&self, mut sets: BtSets) {
        if self.is_read_only() {
            return;
        }
        sets.normalize();
        if let Ok(buf) = sets.to_json_bytes() {
            self.tdb.set("Settings", "BitTorr", &buf);
        }
        *self.btsets.write() = sets;
    }

    pub fn reset_default_btsets(&self) -> BtSets {
        let defaults = BtSets::default();
        if !self.is_read_only()
            && let Ok(buf) = defaults.to_json_bytes()
        {
            self.tdb.set("Settings", "BitTorr", &buf);
        }
        *self.btsets.write() = defaults.clone();
        defaults
    }

    pub fn db(&self) -> Arc<dyn TorrServerDb> {
        self.tdb.clone()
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

    // --- Torrents ---

    pub fn add_torrent(&self, torr: TorrentDb) {
        let _g = self.torrent_mu.lock();
        let hash = torr.hash_hex();
        if hash.is_empty() {
            return;
        }
        if let Ok(buf) = torr.to_json_bytes() {
            self.tdb.set("Torrents", &hash, &buf);
        }
    }

    pub fn get_torrent(&self, hash: &str) -> Option<TorrentDb> {
        let _mig = self.migration_lock.read();
        let key = hash.to_lowercase();
        let buf = self.tdb.get("Torrents", &key)?;
        TorrentDb::from_json_bytes(&buf, Some(&key)).ok()
    }

    pub fn list_torrents(&self) -> Vec<TorrentDb> {
        let _mig = self.migration_lock.read();
        let _g = self.torrent_mu.lock();
        let mut list = Vec::new();
        for key in self.tdb.list("Torrents") {
            if let Some(buf) = self.tdb.get("Torrents", &key)
                && !buf.is_empty()
                && let Ok(torr) = TorrentDb::from_json_bytes(&buf, Some(&key))
            {
                list.push(torr);
            }
        }
        list.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));
        list
    }

    pub fn rem_torrent(&self, hash: &str) {
        let _g = self.torrent_mu.lock();
        self.tdb.rem("Torrents", &hash.to_lowercase());
    }

    // --- Viewed ---

    pub fn set_viewed(&self, vv: &Viewed) {
        let track_tc = self.btsets.read().track_timecode;
        set_viewed(self.tdb.as_ref(), vv, track_tc);
    }

    pub fn rem_viewed(&self, vv: &Viewed) {
        rem_viewed(self.tdb.as_ref(), vv);
    }

    pub fn list_viewed(&self, hash: &str) -> Vec<Viewed> {
        list_viewed(self.tdb.as_ref(), hash)
    }

    // --- DiscCache ---

    pub fn get_disc_cache(&self, hash: &str) -> Option<Vec<u8>> {
        get_disc_cache(self.tdb.as_ref(), hash)
    }

    pub fn set_disc_cache(&self, hash: &str, data: &[u8]) {
        set_disc_cache(self.tdb.as_ref(), hash, data, self.is_read_only());
    }

    pub fn rem_disc_cache(&self, hash: &str) {
        rem_disc_cache(self.tdb.as_ref(), hash, self.is_read_only());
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
            viewed_count: self.tdb.list("Viewed").len(),
        }
    }

    pub fn set_storage_preferences(
        &self,
        settings_pref: Option<&str>,
        viewed_pref: Option<&str>,
    ) -> Result<(), String> {
        if self.is_read_only() {
            return Err("cannot change storage preferences. Read-only mode".to_string());
        }
        let _mig = self.migration_lock.write();

        if let Some(pref) = settings_pref
            && !pref.is_empty()
        {
            let use_json = pref == "json";
            if self.btsets.read().store_settings_in_json != use_json {
                let mut sets = self.btsets.read().clone();
                sets.store_settings_in_json = use_json;
                self.set_btsets(sets);
                if use_json {
                    migrate_single(self.redb.as_ref(), self.json.as_ref(), "Settings", "BitTorr")?;
                } else {
                    migrate_single(self.json.as_ref(), self.redb.as_ref(), "Settings", "BitTorr")?;
                }
            }
        }

        if let Some(pref) = viewed_pref
            && !pref.is_empty()
        {
            let use_json = pref == "json";
            if self.btsets.read().store_viewed_in_json != use_json {
                let err = if use_json {
                    let (m, _, e) = migrate_all(self.redb.as_ref(), self.json.as_ref(), "Viewed");
                    if m > 0 && e.is_none() {
                        self.redb.clear("Viewed");
                    }
                    e
                } else {
                    let (m, _, e) = migrate_all(self.json.as_ref(), self.redb.as_ref(), "Viewed");
                    if m > 0 && e.is_none() {
                        self.json.clear("Viewed");
                    }
                    e
                };
                if let Some(e) = err {
                    return Err(e);
                }
                let mut sets = self.btsets.read().clone();
                sets.store_viewed_in_json = use_json;
                self.set_btsets(sets);
            }
        }

        Ok(())
    }

    pub fn close(&self) {
        self.tdb.close_db();
    }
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
    if let Ok(true) = migrate_single(src, dst, "Settings", "BitTorr") {
        src.rem("Settings", "BitTorr");
    }

    let (vsrc, vdst) = if viewed_in_json {
        (redb, json)
    } else {
        (json, redb)
    };
    let source_count = vsrc.list("Viewed").len();
    let (migrated, _, _) = migrate_all(vsrc, vdst, "Viewed");
    if migrated > 0 && migrated >= source_count {
        vsrc.clear("Viewed");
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
        tdb.set("Settings", "BitTorr", &buf);
    }
    defaults
}
