//! Pure-Rust BitTorrent streaming engine + `torrstor` sliding-window RAM/disk cache
//! matching Go TorrServer `MatriX.153`.

pub mod cache;
pub mod config;
pub mod engine;
pub mod link;
pub mod state;
pub mod torrshash;
pub mod utils;

pub use cache::{
    BLOCK_SIZE, BufferedStreamReader, Cache, CacheStorage, Piece, SyncTorrReader, TorrReader,
};
pub use config::{
    BtConfig, DEFAULT_HALF_OPEN_CONNS_PER_TORRENT, DEFAULT_TOTAL_HALF_OPEN_CONNS, DiscResolver,
    InMemoryTorrentStore, ProxyConfig, ProxyMode, ProxyScheme, SettingsTorrentStore,
    TorrentDbRecord, TorrentMetaRecord, TorrentStore,
};
pub use engine::{
    AnnounceEvent, AnnounceParams, AnnounceResponse, BtServer, PreloadGuard, StreamGuard, Torrent,
    TorrentListEntry, TorrentManager, TrackerClient, active_streams,
};
pub use link::{
    InfoHash, TorrentFileInfo, TorrentMetaInfo, TorrentSpec, build_single_file_torrent_bytes,
    find_next_playlist_file, is_playable_media_path, open_torrent_file, parse_from_bytes,
    parse_link, parse_magnet, parse_torrs_hash,
};
pub use state::{
    CacheState, ItemState, PiecePriority, ReaderState, TorrentFileStat, TorrentStat, TorrentStatus,
};
pub use torrshash::{Field as TorrsField, Tag as TorrsTag, TorrsHash};
pub use utils::{
    DEFAULT_TRACKERS_LIST_URLS, DEFAULT_TRACKERS_TEXT, IpBlocklist, TokenBucket, TrackersManager,
    build_http_client, check_img_url, compare_strings, format_bytes, get_trackers_from_file,
    peer_id_random,
};
