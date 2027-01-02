//! BitTorrent and server configuration matching Go `settings.BTSets` (PascalCase JSON).

use serde::{Deserialize, Serialize};

/// Built-in remote trackers list mirrors, tried in order.
pub const DEFAULT_TRACKERS_LIST_URLS: &[&str] = &[
    "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best_ip.txt",
    "https://ngosang.github.io/trackerslist/trackers_best_ip.txt",
    "https://cdn.jsdelivr.net/gh/ngosang/trackerslist@master/trackers_best_ip.txt",
    "https://raw.githack.com/ngosang/trackerslist/master/trackers_best_ip.txt",
];

/// Built-in fallback trackers list (verified live HTTP + UDP endpoints, no dead/WSS stubs).
pub const DEFAULT_TRACKERS_TEXT: &str = "http://tracker.opentrackr.org:1337/announce\n\
http://43.250.54.126:6969/announce\n\
http://135.125.236.64:6969/announce\n\
http://211.75.205.188:6969/announce\n\
http://tracker2.itzmx.com:6961/announce\n\
http://tracker.internetwarriors.net:1337/announce\n\
udp://open.stealth.si:80/announce\n\
udp://tracker.torrent.eu.org:451/announce\n\
udp://tracker-udp.gbitt.info:80/announce\n\
udp://opentor.net:6969/announce\n\
udp://exodus.desync.com:6969/announce\n\
udp://explodie.org:6969/announce\n\
udp://209.141.59.16:6969/announce\n\
udp://185.121.168.96:1337/announce";

pub const DEFAULT_TMDB_API_URL: &str = "https://api.themoviedb.org";
pub const DEFAULT_TMDB_IMAGE_URL: &str = "https://image.tmdb.org";
pub const DEFAULT_TMDB_IMAGE_URL_RU: &str = "https://imagetmdb.com";

pub const DEFAULT_CACHE_SIZE: i64 = 64 * 1024 * 1024;
pub const DEFAULT_CONNECTIONS_LIMIT: i32 = 25;
pub const DEFAULT_DISCONNECT_TIMEOUT: i32 = 30;
pub const DEFAULT_READER_READ_AHEAD: i32 = 95;
pub const DEFAULT_PRELOAD_CACHE: i32 = 50;

fn default_true() -> bool {
    true
}

fn default_retrackers_mode() -> i32 {
    0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TmdbConfig {
    #[serde(rename = "APIKey")]
    pub api_key: String,
    #[serde(rename = "APIURL")]
    pub api_url: String,
    #[serde(rename = "ImageURL")]
    pub image_url: String,
    #[serde(rename = "ImageURLRu")]
    pub image_url_ru: String,
}

impl Default for TmdbConfig {
    fn default() -> Self {
        Self {
            api_key: String::new(),
            api_url: DEFAULT_TMDB_API_URL.to_string(),
            image_url: DEFAULT_TMDB_IMAGE_URL.to_string(),
            image_url_ru: DEFAULT_TMDB_IMAGE_URL_RU.to_string(),
        }
    }
}

/// Complete TorrServer BitTorrent and runtime configuration.
///
/// Field serialization uses PascalCase JSON keys. Unknown legacy keys in
/// existing config files are silently ignored during deserialization.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BtSets {
    // Cache
    #[serde(rename = "CacheSize", default)]
    pub cache_size: i64,
    #[serde(rename = "ReaderReadAHead", default)]
    pub reader_read_ahead: i32,
    #[serde(rename = "PreloadCache", default)]
    pub preload_cache: i32,

    // Torrent
    #[serde(rename = "ForceEncrypt", default)]
    pub force_encrypt: bool,
    #[serde(rename = "RetrackersMode", default = "default_retrackers_mode")]
    pub retrackers_mode: i32,
    #[serde(rename = "TrackersListURL", default)]
    pub trackers_list_url: String,
    #[serde(rename = "DefaultTrackers", default)]
    pub default_trackers: String,
    #[serde(rename = "TorrentDisconnectTimeout", default)]
    pub torrent_disconnect_timeout: i32,
    /// Retained for WebUI/API JSON compatibility (tracing verbosity is controlled via `RUST_LOG`).
    #[serde(rename = "EnableDebug", default)]
    pub enable_debug: bool,

    // TMDB
    #[serde(rename = "TMDBSettings", default)]
    pub tmdb_settings: TmdbConfig,

    // BT Config
    #[serde(rename = "EnableIPv6", default)]
    pub enable_ipv6: bool,
    #[serde(rename = "DisableTCP", default)]
    pub disable_tcp: bool,
    #[serde(rename = "DisableUTP", default)]
    pub disable_utp: bool,
    /// Retained for WebUI/API JSON compatibility (UPnP port mapping is not active in torrserver-rsx).
    #[serde(rename = "DisableUPNP", default)]
    pub disable_upnp: bool,
    #[serde(rename = "DisableDHT", default)]
    pub disable_dht: bool,
    #[serde(rename = "DisablePEX", default)]
    pub disable_pex: bool,
    #[serde(rename = "DisableUpload", default)]
    pub disable_upload: bool,
    #[serde(rename = "DownloadRateLimit", default)]
    pub download_rate_limit: i32,
    #[serde(rename = "UploadRateLimit", default)]
    pub upload_rate_limit: i32,
    #[serde(rename = "ConnectionsLimit", default)]
    pub connections_limit: i32,
    #[serde(rename = "PeersListenPort", default)]
    pub peers_listen_port: i32,

    // HTTPS
    #[serde(rename = "SslPort", default)]
    pub ssl_port: i32,
    #[serde(rename = "SslCert", default)]
    pub ssl_cert: String,
    #[serde(rename = "SslKey", default)]
    pub ssl_key: String,

    // Storage preferences
    #[serde(rename = "StoreSettingsInJson", default)]
    pub store_settings_in_json: bool,
    #[serde(rename = "StoreViewedInJson", default)]
    pub store_viewed_in_json: bool,

    // Viewed timecodes
    #[serde(rename = "TrackTimecode", default)]
    pub track_timecode: bool,

    // M3U
    #[serde(rename = "MergeAllM3U", default)]
    pub merge_all_m3u: bool,

    // Virtual Discs
    #[serde(rename = "EnableVirtualDiscs", default = "default_true")]
    pub enable_virtual_discs: bool,
    #[serde(rename = "ShowRawDiscFiles", default)]
    pub show_raw_disc_files: bool,
}

impl Default for BtSets {
    fn default() -> Self {
        Self {
            cache_size: DEFAULT_CACHE_SIZE,
            reader_read_ahead: DEFAULT_READER_READ_AHEAD,
            preload_cache: DEFAULT_PRELOAD_CACHE,
            force_encrypt: false,
            retrackers_mode: 1,
            trackers_list_url: String::new(),
            default_trackers: DEFAULT_TRACKERS_TEXT.to_string(),
            torrent_disconnect_timeout: DEFAULT_DISCONNECT_TIMEOUT,
            enable_debug: false,
            tmdb_settings: TmdbConfig::default(),
            enable_ipv6: false,
            disable_tcp: false,
            disable_utp: false,
            disable_upnp: false,
            disable_dht: false,
            disable_pex: false,
            disable_upload: false,
            download_rate_limit: 0,
            upload_rate_limit: 0,
            connections_limit: DEFAULT_CONNECTIONS_LIMIT,
            peers_listen_port: 0,
            ssl_port: 0,
            ssl_cert: String::new(),
            ssl_key: String::new(),
            store_settings_in_json: true,
            store_viewed_in_json: false,
            track_timecode: false,
            merge_all_m3u: false,
            enable_virtual_discs: true,
            show_raw_disc_files: false,
        }
    }
}

impl BtSets {
    /// Applies failsafe defaults and clamping.
    pub fn normalize(&mut self) {
        if self.cache_size == 0 {
            self.cache_size = DEFAULT_CACHE_SIZE;
        }
        if self.connections_limit == 0 {
            self.connections_limit = DEFAULT_CONNECTIONS_LIMIT;
        }
        if self.torrent_disconnect_timeout == 0 {
            self.torrent_disconnect_timeout = DEFAULT_DISCONNECT_TIMEOUT;
        }
        self.reader_read_ahead = self.reader_read_ahead.clamp(5, 100);
        self.preload_cache = self.preload_cache.clamp(0, 100);

        if self.tmdb_settings.api_url.is_empty() {
            self.tmdb_settings = TmdbConfig::default();
        }
    }

    /// Parses `BTSets` from JSON bytes and runs migrations:
    /// - Clamps `ReaderReadAHead` lower bound to 5.
    /// - Populates default `TMDBSettings` when `APIURL` is empty.
    /// - Defaults `EnableVirtualDiscs` to `true` when the key is absent.
    /// - Populates `DefaultTrackers` when both tracker list fields are empty.
    pub fn from_json_bytes_migrated(buf: &[u8]) -> Result<Self, serde_json::Error> {
        // `EnableVirtualDiscs` already uses `default = "default_true"`, so missing keys default
        // to `true` while explicit `false` is preserved in a single deserialize pass.
        let mut sets: BtSets = serde_json::from_slice(buf)?;
        if sets.reader_read_ahead < 5 {
            sets.reader_read_ahead = 5;
        }
        if sets.tmdb_settings.api_url.is_empty() {
            sets.tmdb_settings = TmdbConfig::default();
        }
        if sets.trackers_list_url.is_empty() && sets.default_trackers.is_empty() {
            sets.default_trackers = DEFAULT_TRACKERS_TEXT.to_string();
        }
        Ok(sets)
    }

    /// Serializes to compact JSON.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_sane() {
        let s = BtSets::default();
        assert_eq!(s.cache_size, 64 * 1024 * 1024);
        assert_eq!(s.preload_cache, 50);
        assert_eq!(s.connections_limit, 25);
        assert_eq!(s.retrackers_mode, 1);
        assert_eq!(s.default_trackers, DEFAULT_TRACKERS_TEXT);
        assert_eq!(s.torrent_disconnect_timeout, 30);
        assert_eq!(s.reader_read_ahead, 95);
        assert!(s.store_settings_in_json);
        assert!(!s.store_viewed_in_json);
        assert!(!s.merge_all_m3u);
        assert!(s.enable_virtual_discs);
        assert!(!s.show_raw_disc_files);
        assert_eq!(s.tmdb_settings.api_url, DEFAULT_TMDB_API_URL);
        assert_eq!(s.tmdb_settings.image_url, DEFAULT_TMDB_IMAGE_URL);
        assert_eq!(s.tmdb_settings.image_url_ru, DEFAULT_TMDB_IMAGE_URL_RU);
    }

    #[test]
    fn migrate_legacy_config_ignores_removed_fields_and_enables_virtual_discs() {
        let raw = br#"{"CacheSize":524288000,"ConnectionsLimit":180,"PeersListenPort":2022,"ReaderReadAHead":2,"EnableDLNA":true,"EnableRutorSearch":true,"ResponsiveMode":false,"UseDisk":true,"EnableLPD":true,"ShowFSActiveTorr":true}"#;
        let sets = BtSets::from_json_bytes_migrated(raw).unwrap();
        assert_eq!(sets.cache_size, 524288000);
        assert_eq!(sets.connections_limit, 180);
        assert_eq!(sets.peers_listen_port, 2022);
        assert_eq!(sets.reader_read_ahead, 5);
        assert!(sets.enable_virtual_discs);
        assert!(!sets.show_raw_disc_files);
        assert_eq!(sets.default_trackers, DEFAULT_TRACKERS_TEXT);
        assert_eq!(sets.tmdb_settings.api_url, DEFAULT_TMDB_API_URL);
    }

    #[test]
    fn explicit_false_preserved_on_migration() {
        let raw = br#"{"EnableVirtualDiscs":false,"ShowRawDiscFiles":true,"TrackersListURL":"https://example.com/t.txt"}"#;
        let sets = BtSets::from_json_bytes_migrated(raw).unwrap();
        assert!(!sets.enable_virtual_discs);
        assert!(sets.show_raw_disc_files);
        assert!(sets.default_trackers.is_empty());
    }

    #[test]
    fn normalize_clamps_values() {
        let mut s = BtSets {
            cache_size: 0,
            connections_limit: 0,
            torrent_disconnect_timeout: 0,
            reader_read_ahead: 150,
            preload_cache: -5,
            tmdb_settings: TmdbConfig {
                api_key: String::new(),
                api_url: String::new(),
                image_url: String::new(),
                image_url_ru: String::new(),
            },
            ..Default::default()
        };
        s.normalize();
        assert_eq!(s.cache_size, DEFAULT_CACHE_SIZE);
        assert_eq!(s.connections_limit, DEFAULT_CONNECTIONS_LIMIT);
        assert_eq!(s.torrent_disconnect_timeout, DEFAULT_DISCONNECT_TIMEOUT);
        assert_eq!(s.reader_read_ahead, 100);
        assert_eq!(s.preload_cache, 0);
        assert_eq!(s.tmdb_settings.api_url, DEFAULT_TMDB_API_URL);

        s.reader_read_ahead = 1;
        s.preload_cache = 200;
        s.normalize();
        assert_eq!(s.reader_read_ahead, 5);
        assert_eq!(s.preload_cache, 100);
    }
}
