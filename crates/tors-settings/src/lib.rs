//! Settings, CLI args, `redb` v5 storage, Go `bbolt` v2 read-only importer, JSON DB,
//! router, read cache, Viewed, WAF, DiscCache, Auth, `netbind`, and log helpers.

pub mod args;
pub mod auth;
pub mod bbolt_reader;
pub mod btsets;
pub mod disc_cache;
pub mod json_store;
pub mod log;
pub mod migrate;
pub mod netbind;
pub mod read_cache;
pub mod redb_store;
pub mod router;
pub mod store;
pub mod torrent_db;
pub mod torrserver_db;
pub mod viewed;
pub mod waf;

pub use args::{ExecArgs, DEFAULT_PORT, DEFAULT_SSL_PORT};
pub use auth::{authorization_header, AuthStore, ACCS_FILENAME};
pub use bbolt_reader::{read_bbolt_bytes, read_bbolt_file, read_bbolt_from_reader, BboltBucket, BboltError};
pub use btsets::{
    BtSets, CategoryType, TmdbConfig, TorznabConfig, DEFAULT_CACHE_SIZE,
    DEFAULT_CONNECTIONS_LIMIT, DEFAULT_DISCONNECT_TIMEOUT, DEFAULT_PRELOAD_CACHE,
    DEFAULT_READER_READ_AHEAD, DEFAULT_TMDB_API_URL, DEFAULT_TMDB_IMAGE_URL,
    DEFAULT_TMDB_IMAGE_URL_RU, DEFAULT_TRACKERS_LIST_URLS, DEFAULT_TRACKERS_TEXT,
};
pub use disc_cache::{get_disc_cache, rem_disc_cache, set_disc_cache, DISC_CACHE_BUCKET};
pub use json_store::JsonDb;
pub use log::LogHandles;
pub use migrate::{is_json_equal, merge_viewed_data_simple, migrate_all, migrate_single, smart_migrate};
pub use netbind::{bind_addr, bind_listeners, check_port, format_addr, normalize_hosts};
pub use read_cache::DbReadCache;
pub use redb_store::{RedbStore, BBOLT_FILENAME, REDB_FILENAME};
pub use router::XPathDbRouter;
pub use store::{SettingsStore, StoragePreferences};
pub use torrent_db::{FileEntry, TorrentDb};
pub use torrserver_db::TorrServerDb;
pub use viewed::{list_viewed, read_viewed_indexes, rem_viewed, serialize_viewed_indexes, set_viewed, Viewed};
pub use waf::{
    blocked_by_headers, get_waf_config, host_from_header, host_matches_blocked, list_to_text,
    merge_referers, migrate_waf_lists, minify_ip, normalize_referer_rule, parse_client_ip,
    parse_ip_line, scan_referer_text, set_waf_config, text_to_list, IpList, IpRange,
    WafBlockReason, WafConfig, WafListsUpdate, WafParseWarning, WafSnapshot, WafStore, WafWarning,
    DEFAULT_BLOCKED_REFERERS, LEGACY_BIP_FILE, LEGACY_WIP_FILE, WAF_CONFIG_KEY, WAF_CONFIG_VERSION,
};
