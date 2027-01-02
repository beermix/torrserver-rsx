//! BitTorrent engine configuration, proxy modes, persistence traits, and
//! decoupled virtual-disc resolver hook.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tors_settings::{BtSets, ExecArgs, FileStatEntry, SettingsStore, TorrentMeta};
use url::Url;

use crate::link::{InfoHash, TorrentSpec};
use crate::state::TorrentFileStat;

/// Default half-open connections per torrent (TCP-first; outbound uTP is separately capped by `utp_dial_sem`).
pub const DEFAULT_HALF_OPEN_CONNS_PER_TORRENT: usize = 80;
/// Default global half-open connections limit.
pub const DEFAULT_TOTAL_HALF_OPEN_CONNS: usize = 300;

/// Proxy routing mode (`--proxymode tracker|peers|full`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyMode {
    /// Route HTTP/HTTPS tracker announces through proxy; peer TCP/uTP/DHT stay direct.
    #[default]
    Tracker,
    /// Route peer TCP connections through proxy; HTTP/HTTPS tracker announces stay direct.
    Peers,
    /// Route both HTTP/HTTPS tracker announces and peer TCP connections through proxy.
    Full,
}

impl FromStr for ProxyMode {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "tracker" => Ok(Self::Tracker),
            "peers" => Ok(Self::Peers),
            "full" => Ok(Self::Full),
            other => anyhow::bail!(
                "unsupported proxy mode {other:?} (supported: tracker, peers, full)"
            ),
        }
    }
}

impl std::fmt::Display for ProxyMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tracker => f.write_str("tracker"),
            Self::Peers => f.write_str("peers"),
            Self::Full => f.write_str("full"),
        }
    }
}

/// Supported proxy protocol schemes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyScheme {
    Http,
    Https,
    Socks4,
    Socks4a,
    Socks5,
    Socks5h,
}

/// Validated proxy configuration (`--proxyurl` + `--proxymode`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    pub raw_url: String,
    pub scheme: ProxyScheme,
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub mode: ProxyMode,
}

impl ProxyConfig {
    pub fn parse(proxy_url: &str, mode: ProxyMode) -> anyhow::Result<Self> {
        let parsed = Url::parse(proxy_url.trim())
            .map_err(|e| anyhow::anyhow!("invalid proxy URL: {e}"))?;
        let scheme = match parsed.scheme().to_ascii_lowercase().as_str() {
            "http" => ProxyScheme::Http,
            "https" => ProxyScheme::Https,
            "socks4" => ProxyScheme::Socks4,
            "socks4a" => ProxyScheme::Socks4a,
            "socks5" => ProxyScheme::Socks5,
            "socks5h" => ProxyScheme::Socks5h,
            other => anyhow::bail!(
                "unsupported proxy protocol: {other} (supported: http, https, socks4, socks4a, socks5, socks5h)"
            ),
        };
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| anyhow::anyhow!("proxy URL missing host"))?
            .to_string();
        let default_port = match scheme {
            ProxyScheme::Http => 80,
            ProxyScheme::Https => 443,
            ProxyScheme::Socks4
            | ProxyScheme::Socks4a
            | ProxyScheme::Socks5
            | ProxyScheme::Socks5h => 1080,
        };
        let port = parsed.port().unwrap_or(default_port);
        let username = if parsed.username().is_empty() {
            None
        } else {
            Some(parsed.username().to_string())
        };
        let password = parsed.password().map(|p| p.to_string());
        Ok(Self {
            raw_url: proxy_url.trim().to_string(),
            scheme,
            host,
            port,
            username,
            password,
            mode,
        })
    }

    pub fn proxies_http_trackers(&self) -> bool {
        matches!(self.mode, ProxyMode::Tracker | ProxyMode::Full)
    }

    pub fn proxies_peers(&self) -> bool {
        matches!(self.mode, ProxyMode::Peers | ProxyMode::Full)
    }
}

/// Complete configuration for `BtServer` and `torrstor` cache.
#[derive(Debug, Clone)]
pub struct BtConfig {
    // Cache
    pub cache_size: i64,
    pub reader_read_ahead: i32,
    pub preload_cache: i32,

    // Torrent & trackers
    pub force_encrypt: bool,
    /// 0 = don't add, 1 = add retrackers (default), 2 = remove trackers, 3 = replace trackers
    pub retrackers_mode: i32,
    pub trackers_list_url: String,
    pub default_trackers: String,
    pub torrent_disconnect_timeout: i32,
    /// Retained for API/WebUI compatibility (no-op inside `BtServer`).
    pub enable_debug: bool,

    // Networking
    pub enable_ipv6: bool,
    pub disable_tcp: bool,
    pub disable_utp: bool,
    /// Retained for API/WebUI compatibility (UPnP is not active in torrserver-rsx).
    pub disable_upnp: bool,
    pub disable_dht: bool,
    pub disable_pex: bool,
    pub disable_upload: bool,
    /// KB/s, 0 = unlimited
    pub download_rate_limit: i32,
    /// KB/s, 0 = unlimited
    pub upload_rate_limit: i32,
    pub connections_limit: usize,
    pub half_open_conns_per_torrent: usize,
    pub total_half_open_conns: usize,
    pub peers_listen_port: u16,
    pub tor_addr: Option<String>,
    pub pub_ipv4: Option<String>,
    pub pub_ipv6: Option<String>,

    // Reader
    /// Automatically prefetch the head/tail of the next playlist file near EOF.
    pub preload_next_file: bool,

    // Proxy
    pub proxy: Option<ProxyConfig>,

    // Server / runtime context
    pub data_path: PathBuf,
    pub read_only: bool,
    pub max_file_size: u64,
    pub enable_virtual_discs: bool,
    pub show_raw_disc_files: bool,
    /// Optional custom DHT bootstrap addresses (used in tests or private networks).
    pub dht_bootstrap_addrs: Option<Vec<String>>,
}

impl Default for BtConfig {
    fn default() -> Self {
        Self {
            cache_size: 64 * 1024 * 1024,
            reader_read_ahead: 95,
            preload_cache: 50,
            force_encrypt: false,
            retrackers_mode: 1,
            trackers_list_url: String::new(),
            default_trackers: crate::utils::DEFAULT_TRACKERS_TEXT.to_string(),
            torrent_disconnect_timeout: 30,
            enable_debug: false,
            enable_ipv6: false,
            disable_tcp: false,
            disable_utp: false,
            disable_upnp: false,
            disable_dht: false,
            disable_pex: false,
            disable_upload: false,
            download_rate_limit: 0,
            upload_rate_limit: 0,
            connections_limit: 25,
            half_open_conns_per_torrent: DEFAULT_HALF_OPEN_CONNS_PER_TORRENT,
            total_half_open_conns: DEFAULT_TOTAL_HALF_OPEN_CONNS,
            peers_listen_port: 0,
            tor_addr: None,
            pub_ipv4: None,
            pub_ipv6: None,
            preload_next_file: true,
            proxy: None,
            data_path: PathBuf::from("."),
            read_only: false,
            max_file_size: 0,
            enable_virtual_discs: true,
            show_raw_disc_files: false,
            dht_bootstrap_addrs: None,
        }
    }
}

impl BtConfig {
    /// Apply Go TorrServer failsafe clamping rules.
    pub fn clamp(&mut self) {
        if self.cache_size <= 0 {
            self.cache_size = 64 * 1024 * 1024;
        }
        if self.connections_limit == 0 {
            self.connections_limit = 25;
        }
        if self.half_open_conns_per_torrent == 0 {
            self.half_open_conns_per_torrent = DEFAULT_HALF_OPEN_CONNS_PER_TORRENT;
        }
        if self.total_half_open_conns == 0 {
            self.total_half_open_conns = DEFAULT_TOTAL_HALF_OPEN_CONNS;
        }
        if self.torrent_disconnect_timeout <= 0 {
            self.torrent_disconnect_timeout = 30;
        }
        self.reader_read_ahead = self.reader_read_ahead.clamp(5, 100);
        self.preload_cache = self.preload_cache.clamp(0, 100);
    }

    /// Builds a `BtConfig` directly from `tors_settings::{BtSets, ExecArgs}` and `data_path`.
    pub fn from_settings(sets: &BtSets, args: &ExecArgs, data_path: &Path) -> Self {
        let proxy = if !args.proxy_url.trim().is_empty() {
            let mode = ProxyMode::from_str(&args.proxy_mode).unwrap_or(ProxyMode::Tracker);
            ProxyConfig::parse(&args.proxy_url, mode).ok()
        } else {
            None
        };
        let mut cfg = Self {
            cache_size: sets.cache_size,
            reader_read_ahead: sets.reader_read_ahead,
            preload_cache: sets.preload_cache,
            force_encrypt: sets.force_encrypt,
            retrackers_mode: sets.retrackers_mode,
            trackers_list_url: sets.trackers_list_url.clone(),
            default_trackers: sets.default_trackers.clone(),
            torrent_disconnect_timeout: sets.torrent_disconnect_timeout,
            enable_debug: sets.enable_debug,
            enable_ipv6: sets.enable_ipv6,
            disable_tcp: sets.disable_tcp,
            disable_utp: sets.disable_utp,
            disable_upnp: sets.disable_upnp,
            disable_dht: sets.disable_dht,
            disable_pex: sets.disable_pex,
            disable_upload: sets.disable_upload,
            download_rate_limit: sets.download_rate_limit,
            upload_rate_limit: sets.upload_rate_limit,
            connections_limit: sets.connections_limit.max(1) as usize,
            half_open_conns_per_torrent: DEFAULT_HALF_OPEN_CONNS_PER_TORRENT,
            total_half_open_conns: DEFAULT_TOTAL_HALF_OPEN_CONNS,
            peers_listen_port: u16::try_from(sets.peers_listen_port).unwrap_or(0),
            tor_addr: if args.torrent_addr.is_empty() {
                None
            } else {
                Some(args.torrent_addr.clone())
            },
            pub_ipv4: if args.pub_ipv4.is_empty() {
                None
            } else {
                Some(args.pub_ipv4.clone())
            },
            pub_ipv6: if args.pub_ipv6.is_empty() {
                None
            } else {
                Some(args.pub_ipv6.clone())
            },
            preload_next_file: true,
            proxy,
            data_path: data_path.to_path_buf(),
            read_only: args.rdb,
            max_file_size: args.max_size.parse::<u64>().unwrap_or(0),
            enable_virtual_discs: sets.enable_virtual_discs,
            show_raw_disc_files: sets.show_raw_disc_files,
            dht_bootstrap_addrs: None,
        };
        cfg.clamp();
        cfg
    }
}

/// Lightweight persistent torrent metadata (NO `info_bytes`, pre-computed `name` & `file_stats`).
#[derive(Debug, Clone, Default)]
pub struct TorrentMetaRecord {
    pub info_hash: InfoHash,
    pub trackers: Vec<Vec<String>>,
    pub display_name: String,
    pub name: String,
    pub title: String,
    pub category: String,
    pub poster: String,
    pub data: String,
    pub timestamp: i64,
    pub size: i64,
    pub file_stats: Vec<TorrentFileStat>,
}

/// Persistent torrent database entry (metadata + optional cold `info_bytes`).
#[derive(Debug, Clone, Default)]
pub struct TorrentDbRecord {
    pub info_hash: InfoHash,
    pub trackers: Vec<Vec<String>>,
    pub info_bytes: Option<Arc<[u8]>>,
    pub display_name: String,
    pub name: String,
    pub title: String,
    pub category: String,
    pub poster: String,
    pub data: String,
    pub timestamp: i64,
    pub size: i64,
    pub file_stats: Vec<TorrentFileStat>,
}

impl TorrentDbRecord {
    pub fn to_spec(&self) -> TorrentSpec {
        TorrentSpec {
            info_hash: self.info_hash,
            info_bytes: self.info_bytes.clone(),
            trackers: self.trackers.clone(),
            display_name: self.display_name.clone(),
            web_seeds: Vec::new(),
            peer_addrs: Vec::new(),
        }
    }

    pub fn to_meta_record(&self) -> TorrentMetaRecord {
        TorrentMetaRecord {
            info_hash: self.info_hash,
            trackers: self.trackers.clone(),
            display_name: self.display_name.clone(),
            name: self.name.clone(),
            title: self.title.clone(),
            category: self.category.clone(),
            poster: self.poster.clone(),
            data: self.data.clone(),
            timestamp: self.timestamp,
            size: self.size,
            file_stats: self.file_stats.clone(),
        }
    }
}

/// Storage abstraction for saved torrents (implemented over `tors-settings` by `tors-web`/`tors-cli`,
/// or in-memory for standalone/unit tests).
pub trait TorrentStore: Send + Sync {
    /// Returns the full record including cold `info_bytes` (used when activating a torrent).
    fn get_torrent(&self, hash: InfoHash) -> Option<TorrentDbRecord>;

    /// Returns lightweight metadata WITHOUT loading cold `info_bytes`.
    fn get_torrent_meta(&self, hash: InfoHash) -> Option<TorrentMetaRecord> {
        self.get_torrent(hash).map(|r| r.to_meta_record())
    }

    /// Lists lightweight metadata for all saved torrents WITHOUT loading cold `info_bytes`.
    fn list_torrent_metas(&self) -> Vec<TorrentMetaRecord> {
        self.list_torrents()
            .into_iter()
            .map(|r| r.to_meta_record())
            .collect()
    }

    /// Saves full torrent metadata + optional `info_bytes`.
    fn save_torrent(&self, record: TorrentDbRecord);

    /// Updates only lightweight metadata without rewriting cold `info_bytes`.
    fn update_torrent_meta(&self, meta: TorrentMetaRecord) {
        if let Some(mut existing) = self.get_torrent(meta.info_hash) {
            existing.title = meta.title;
            existing.poster = meta.poster;
            existing.category = meta.category;
            existing.data = meta.data;
            existing.timestamp = meta.timestamp;
            existing.size = meta.size;
            if !meta.name.is_empty() {
                existing.name = meta.name;
            }
            if !meta.file_stats.is_empty() {
                existing.file_stats = meta.file_stats;
            }
            self.save_torrent(existing);
        }
    }

    /// Removes a torrent (and associated metadata/info/cache/viewed in persistent stores).
    fn remove_torrent(&self, hash: InfoHash);

    /// Removes all saved torrents in a single batch when supported.
    fn wipe_torrents(&self) -> usize {
        let hashes: Vec<InfoHash> = self
            .list_torrent_metas()
            .into_iter()
            .map(|m| m.info_hash)
            .collect();
        let n = hashes.len();
        for h in hashes {
            self.remove_torrent(h);
        }
        n
    }

    /// Lists full torrent records (compatibility helper; hot paths should use `list_torrent_metas`).
    fn list_torrents(&self) -> Vec<TorrentDbRecord>;
}

/// Default in-memory `TorrentStore`.
#[derive(Default)]
pub struct InMemoryTorrentStore {
    inner: RwLock<HashMap<InfoHash, TorrentDbRecord>>,
}

impl InMemoryTorrentStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl TorrentStore for InMemoryTorrentStore {
    fn get_torrent(&self, hash: InfoHash) -> Option<TorrentDbRecord> {
        self.inner.read().get(&hash).cloned()
    }

    fn save_torrent(&self, record: TorrentDbRecord) {
        self.inner.write().insert(record.info_hash, record);
    }

    fn remove_torrent(&self, hash: InfoHash) {
        self.inner.write().remove(&hash);
    }

    fn wipe_torrents(&self) -> usize {
        let mut map = self.inner.write();
        let n = map.len();
        map.clear();
        n
    }

    fn list_torrents(&self) -> Vec<TorrentDbRecord> {
        self.inner.read().values().cloned().collect()
    }
}

/// Persistent `TorrentStore` backed directly by `tors_settings::SettingsStore` (v2 split schema).
pub struct SettingsTorrentStore {
    store: Arc<SettingsStore>,
}

impl SettingsTorrentStore {
    pub fn new(store: Arc<SettingsStore>) -> Self {
        Self { store }
    }

    fn meta_from_settings(meta: TorrentMeta) -> Option<TorrentMetaRecord> {
        let info_hash = InfoHash::from_hex_or_base32(&meta.info_hash)?;
        Some(TorrentMetaRecord {
            info_hash,
            trackers: meta.trackers,
            display_name: meta.display_name,
            name: meta.name,
            title: meta.title,
            category: meta.category,
            poster: meta.poster,
            data: meta.data,
            timestamp: meta.timestamp,
            size: meta.size,
            file_stats: meta
                .file_stats
                .into_iter()
                .map(|f| TorrentFileStat {
                    id: f.id,
                    path: f.path,
                    length: f.length,
                })
                .collect(),
        })
    }

    fn meta_to_settings(rec: &TorrentMetaRecord) -> TorrentMeta {
        TorrentMeta {
            info_hash: rec.info_hash.to_hex(),
            trackers: rec.trackers.clone(),
            display_name: rec.display_name.clone(),
            name: rec.name.clone(),
            title: rec.title.clone(),
            category: rec.category.clone(),
            poster: rec.poster.clone(),
            data: rec.data.clone(),
            timestamp: rec.timestamp,
            size: rec.size,
            file_stats: rec
                .file_stats
                .iter()
                .map(|f| FileStatEntry {
                    id: f.id,
                    path: f.path.clone(),
                    length: f.length,
                })
                .collect(),
        }
    }
}

impl TorrentStore for SettingsTorrentStore {
    fn get_torrent(&self, hash: InfoHash) -> Option<TorrentDbRecord> {
        let hex = hash.to_hex();
        let meta = self.store.get_torrent_meta(&hex)?;
        let rec = Self::meta_from_settings(meta)?;
        let info_bytes = self.store.get_torrent_info_bytes(&hex).map(Arc::<[u8]>::from);
        Some(TorrentDbRecord {
            info_hash: rec.info_hash,
            trackers: rec.trackers,
            info_bytes,
            display_name: rec.display_name,
            name: rec.name,
            title: rec.title,
            category: rec.category,
            poster: rec.poster,
            data: rec.data,
            timestamp: rec.timestamp,
            size: rec.size,
            file_stats: rec.file_stats,
        })
    }

    fn get_torrent_meta(&self, hash: InfoHash) -> Option<TorrentMetaRecord> {
        self.store
            .get_torrent_meta(&hash.to_hex())
            .and_then(Self::meta_from_settings)
    }

    fn list_torrent_metas(&self) -> Vec<TorrentMetaRecord> {
        self.store
            .list_torrent_metas()
            .into_iter()
            .filter_map(Self::meta_from_settings)
            .collect()
    }

    fn save_torrent(&self, record: TorrentDbRecord) {
        let meta = Self::meta_to_settings(&record.to_meta_record());
        if let Err(e) = self
            .store
            .save_torrent_meta_and_info(meta, record.info_bytes.as_deref())
        {
            tracing::warn!("SettingsTorrentStore.save_torrent({}) failed: {e}", record.info_hash);
        }
    }

    fn update_torrent_meta(&self, meta: TorrentMetaRecord) {
        let s_meta = Self::meta_to_settings(&meta);
        if let Err(e) = self.store.update_torrent_meta(s_meta) {
            tracing::warn!(
                "SettingsTorrentStore.update_torrent_meta({}) failed: {e}",
                meta.info_hash
            );
        }
    }

    fn remove_torrent(&self, hash: InfoHash) {
        if let Err(e) = self.store.rem_torrent(&hash.to_hex()) {
            tracing::warn!("SettingsTorrentStore.remove_torrent({hash}) failed: {e}");
        }
    }

    fn wipe_torrents(&self) -> usize {
        match self.store.wipe_torrents() {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!("SettingsTorrentStore.wipe_torrents failed: {e}");
                0
            }
        }
    }

    fn list_torrents(&self) -> Vec<TorrentDbRecord> {
        self.store
            .list_torrent_metas()
            .into_iter()
            .filter_map(|meta| {
                let rec = Self::meta_from_settings(meta)?;
                let info_bytes = self
                    .store
                    .get_torrent_info_bytes(&rec.info_hash.to_hex())
                    .map(Arc::<[u8]>::from);
                Some(TorrentDbRecord {
                    info_hash: rec.info_hash,
                    trackers: rec.trackers,
                    info_bytes,
                    display_name: rec.display_name,
                    name: rec.name,
                    title: rec.title,
                    category: rec.category,
                    poster: rec.poster,
                    data: rec.data,
                    timestamp: rec.timestamp,
                    size: rec.size,
                    file_stats: rec.file_stats,
                })
            })
            .collect()
    }
}

/// Decoupled virtual-disc resolver hook so `tors-bt` has NO circular dependency on `tors-disc`.
///
/// - `cached_file_stats` is synchronous and 0ms, called by `Torrent::status()`.
/// - `resolve_file_stats` is asynchronous and may inspect torrent data (BDMV/DVD/ISO),
///   called by `Torrent::status_wait(timeout)`.
#[async_trait]
pub trait DiscResolver: Send + Sync {
    fn cached_file_stats(
        &self,
        hash: &str,
        raw_files: &[TorrentFileStat],
        show_raw: bool,
    ) -> Option<Vec<TorrentFileStat>>;

    async fn resolve_file_stats(
        &self,
        hash: &str,
        raw_files: &[TorrentFileStat],
        show_raw: bool,
    ) -> Option<Vec<TorrentFileStat>>;
}
