//! BitTorrent engine configuration, proxy modes, persistence traits, and
//! decoupled virtual-disc resolver hook.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tors_settings::{BtSets, ExecArgs, SettingsStore, TorrentDb};
use url::Url;

use crate::link::{InfoHash, TorrentSpec};
use crate::state::TorrentFileStat;

/// Default half-open connections per torrent (matches Go TorrServer `ho=50` for CGNAT/TPROXY safety).
pub const DEFAULT_HALF_OPEN_CONNS_PER_TORRENT: usize = 50;
/// Default global half-open connections limit.
pub const DEFAULT_TOTAL_HALF_OPEN_CONNS: usize = 200;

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

    // Disk cache
    pub use_disk: bool,
    pub torrents_save_path: PathBuf,
    pub remove_cache_on_drop: bool,

    // Torrent & trackers
    pub force_encrypt: bool,
    /// 0 = don't add, 1 = add retrackers (default), 2 = remove trackers, 3 = replace trackers
    pub retrackers_mode: i32,
    pub trackers_list_url: String,
    pub default_trackers: String,
    pub torrent_disconnect_timeout: i32,
    pub enable_debug: bool,

    // Networking
    pub enable_ipv6: bool,
    pub disable_tcp: bool,
    pub disable_utp: bool,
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

    // LPD
    pub enable_lpd: bool,
    pub lpd_ipv6: bool,

    // Reader
    pub responsive_mode: bool,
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
            use_disk: false,
            torrents_save_path: PathBuf::new(),
            remove_cache_on_drop: false,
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
            enable_lpd: true,
            lpd_ipv6: false,
            responsive_mode: true,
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
        if self.torrents_save_path.as_os_str().is_empty() {
            self.use_disk = false;
        }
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
            use_disk: sets.use_disk,
            torrents_save_path: PathBuf::from(&sets.torrents_save_path),
            remove_cache_on_drop: sets.remove_cache_on_drop,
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
            enable_lpd: sets.enable_lpd,
            lpd_ipv6: sets.lpd_ipv6,
            responsive_mode: sets.responsive_mode,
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

/// Persistent torrent database entry (mirrors `settings.TorrentDB`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentDbRecord {
    pub info_hash: InfoHash,
    pub trackers: Vec<Vec<String>>,
    pub info_bytes: Option<Vec<u8>>,
    pub display_name: String,
    pub title: String,
    pub category: String,
    pub poster: String,
    pub data: String,
    pub timestamp: i64,
    pub size: i64,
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
}

/// Storage abstraction for saved torrents (implemented over `tors-settings` by `tors-web`/`tors-cli`,
/// or in-memory for standalone/unit tests).
pub trait TorrentStore: Send + Sync {
    fn get_torrent(&self, hash: InfoHash) -> Option<TorrentDbRecord>;
    fn save_torrent(&self, record: TorrentDbRecord);
    fn remove_torrent(&self, hash: InfoHash);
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

    fn list_torrents(&self) -> Vec<TorrentDbRecord> {
        self.inner.read().values().cloned().collect()
    }
}

/// Persistent `TorrentStore` backed directly by `tors_settings::SettingsStore`.
pub struct SettingsTorrentStore {
    store: Arc<SettingsStore>,
}

impl SettingsTorrentStore {
    pub fn new(store: Arc<SettingsStore>) -> Self {
        Self { store }
    }

    fn from_db(db: TorrentDb) -> Option<TorrentDbRecord> {
        let info_hash = InfoHash::from_hex_or_base32(&db.info_hash)?;
        let info_bytes = db.decode_info_bytes();
        Some(TorrentDbRecord {
            info_hash,
            trackers: db.trackers.unwrap_or_default(),
            info_bytes,
            display_name: db.display_name,
            title: db.title,
            category: db.category,
            poster: db.poster,
            data: db.data,
            timestamp: db.timestamp,
            size: db.size,
        })
    }

    fn to_db(rec: &TorrentDbRecord) -> TorrentDb {
        let mut db = TorrentDb {
            trackers: if rec.trackers.is_empty() {
                None
            } else {
                Some(rec.trackers.clone())
            },
            info_hash: rec.info_hash.to_hex(),
            info_bytes: None,
            display_name: rec.display_name.clone(),
            title: rec.title.clone(),
            category: rec.category.clone(),
            poster: rec.poster.clone(),
            data: rec.data.clone(),
            timestamp: rec.timestamp,
            size: rec.size,
            ..Default::default()
        };
        if let Some(ref bytes) = rec.info_bytes {
            db.set_info_bytes(bytes);
        }
        db
    }
}

impl TorrentStore for SettingsTorrentStore {
    fn get_torrent(&self, hash: InfoHash) -> Option<TorrentDbRecord> {
        self.store
            .get_torrent(&hash.to_hex())
            .and_then(Self::from_db)
    }

    fn save_torrent(&self, record: TorrentDbRecord) {
        self.store.add_torrent(Self::to_db(&record));
    }

    fn remove_torrent(&self, hash: InfoHash) {
        self.store.rem_torrent(&hash.to_hex());
    }

    fn list_torrents(&self) -> Vec<TorrentDbRecord> {
        self.store
            .list_torrents()
            .into_iter()
            .filter_map(Self::from_db)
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
