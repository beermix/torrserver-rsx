//! Settings, CLI args, `redb` v5 normalized storage, JSON DB,
//! router, Viewed, DiscCache, Auth, `netbind`, and log helpers.

pub mod args;
pub mod auth;
pub mod btsets;
pub mod disc_cache;
pub mod json_store;
pub mod log;
pub mod migrate;
pub mod netbind;
pub mod redb_store;
pub mod router;
pub mod store;
pub mod torrent_db;
pub mod torrserver_db;
pub mod viewed;

pub use args::{ExecArgs, DEFAULT_PORT, DEFAULT_SSL_PORT};
pub use auth::{authorization_header, AuthStore, ACCS_FILENAME};
pub use btsets::{
    BtSets, TmdbConfig, DEFAULT_CACHE_SIZE, DEFAULT_CONNECTIONS_LIMIT, DEFAULT_DISCONNECT_TIMEOUT,
    DEFAULT_PRELOAD_CACHE, DEFAULT_READER_READ_AHEAD, DEFAULT_TMDB_API_URL,
    DEFAULT_TMDB_IMAGE_URL, DEFAULT_TMDB_IMAGE_URL_RU, DEFAULT_TRACKERS_LIST_URLS,
    DEFAULT_TRACKERS_TEXT,
};
pub use disc_cache::{get_disc_cache, rem_disc_cache, set_disc_cache, DISC_CACHE_BUCKET};
pub use json_store::JsonDb;
pub use log::LogHandles;
pub use migrate::{
    is_json_equal, merge_viewed_data_simple, migrate_all, migrate_single, smart_migrate,
};
pub use netbind::{bind_addr, bind_listeners, check_port, format_addr, normalize_hosts};
pub use redb::CompactionMode;
pub use redb_store::{RedbStore, DEFAULT_REDB_CACHE_SIZE, REDB_FILENAME, SCHEMA_VERSION};
pub use router::XPathDbRouter;
pub use store::{SettingsStore, StoragePreferences};
pub use torrent_db::{
    compare_strings, extract_files_from_data, extract_info_summary, FileEntry, FileStatEntry,
    TorrentDb, TorrentMeta,
};
pub use torrserver_db::TorrServerDb;
pub use viewed::{
    list_viewed, read_viewed_indexes, rem_viewed, serialize_viewed_indexes, set_viewed, Viewed,
};
