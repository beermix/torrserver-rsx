//! Decoupled backend trait and exact Go MatriX.153 wire DTOs.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::link::TorrentLinkSpec;
use crate::range::AsyncSeekRead;

/// Exact Go `settings.TMDBConfig` JSON struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase", default)]
pub struct TmdbConfigDto {
    #[serde(rename = "APIKey")]
    pub api_key: String,
    #[serde(rename = "APIURL")]
    pub api_url: String,
    #[serde(rename = "ImageURL")]
    pub image_url: String,
    #[serde(rename = "ImageURLRu")]
    pub image_url_ru: String,
}

/// Exact Go `settings.TorznabConfig` JSON struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase", default)]
pub struct TorznabConfigDto {
    pub host: String,
    pub key: String,
    pub name: String,
}

/// Exact Go `settings.BTSets` JSON struct (PascalCase) including virtual disc settings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase", default)]
pub struct BtSetsDto {
    // Cache
    pub cache_size: i64,
    #[serde(rename = "ReaderReadAHead")]
    pub reader_read_ahead: i32,
    pub preload_cache: i32,
    pub use_disk: bool,
    pub torrents_save_path: String,
    pub remove_cache_on_drop: bool,

    // Torrent
    pub force_encrypt: bool,
    pub retrackers_mode: i32,
    pub default_trackers: String,
    #[serde(rename = "TrackersListURL")]
    pub trackers_list_url: String,
    pub torrent_disconnect_timeout: i32,
    pub enable_debug: bool,

    // BT Config
    #[serde(rename = "EnableIPv6")]
    pub enable_ipv6: bool,
    #[serde(rename = "DisableTCP")]
    pub disable_tcp: bool,
    #[serde(rename = "DisableUTP")]
    pub disable_utp: bool,
    #[serde(rename = "DisableUPNP")]
    pub disable_upnp: bool,
    #[serde(rename = "DisableDHT")]
    pub disable_dht: bool,
    #[serde(rename = "DisablePEX")]
    pub disable_pex: bool,
    pub disable_upload: bool,
    pub download_rate_limit: i32,
    pub upload_rate_limit: i32,
    pub connections_limit: i32,
    pub peers_listen_port: i32,

    // LPD
    #[serde(rename = "EnableLPD")]
    pub enable_lpd: bool,
    #[serde(rename = "LPDIPv6")]
    pub lpd_ipv6: bool,

    // HTTPS
    pub ssl_port: i32,
    pub ssl_cert: String,
    pub ssl_key: String,

    // Reader
    pub responsive_mode: bool,

    // FS / Storage / Viewed
    #[serde(rename = "ShowFSActiveTorr")]
    pub show_fs_active_torr: bool,
    #[serde(rename = "StoreSettingsInJson")]
    pub store_settings_in_json: bool,
    #[serde(rename = "StoreViewedInJson")]
    pub store_viewed_in_json: bool,
    #[serde(rename = "TrackTimecode")]
    pub track_timecode: bool,

    // Virtual discs (ToRSServer / MatriX.153-rs)
    pub enable_virtual_discs: bool,
    pub show_raw_disc_files: bool,

    // Integrations
    #[serde(rename = "EnableDLNA")]
    pub enable_dlna: bool,
    pub friendly_name: String,
    pub enable_bonjour: bool,
    pub enable_rutor_search: bool,
    pub enable_torznab_search: bool,
    pub torznab_urls: Option<Vec<TorznabConfigDto>>,
    #[serde(rename = "TMDBSettings")]
    pub tmdb_settings: TmdbConfigDto,
    #[serde(rename = "MergeAllM3U")]
    pub merge_all_m3u: bool,

    // Extra Go fields preserved transparently if sent by WebUI
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

impl Default for BtSetsDto {
    fn default() -> Self {
        Self {
            cache_size: 64 * 1024 * 1024,
            reader_read_ahead: 95,
            preload_cache: 50,
            use_disk: false,
            torrents_save_path: String::new(),
            remove_cache_on_drop: false,
            force_encrypt: false,
            retrackers_mode: 1,
            default_trackers: String::new(),
            trackers_list_url: String::new(),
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
            peers_listen_port: 0,
            enable_lpd: true,
            lpd_ipv6: false,
            ssl_port: 0,
            ssl_cert: String::new(),
            ssl_key: String::new(),
            responsive_mode: true,
            show_fs_active_torr: true,
            store_settings_in_json: true,
            store_viewed_in_json: false,
            track_timecode: false,
            enable_virtual_discs: true,
            show_raw_disc_files: false,
            enable_dlna: false,
            friendly_name: String::new(),
            enable_bonjour: false,
            enable_rutor_search: false,
            enable_torznab_search: false,
            torznab_urls: None,
            tmdb_settings: TmdbConfigDto::default(),
            merge_all_m3u: false,
            extra: HashMap::new(),
        }
    }
}

/// Exact Go `state.TorrentFileStat` JSON struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TorrentFileStatDto {
    pub id: i32,
    pub path: String,
    pub length: i64,
}

/// Exact Go `state.TorrentStatus` JSON struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TorrentStatusDto {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub poster: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub data: String,
    #[serde(default)]
    pub timestamp: i64,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub name: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub hash: String,
    #[serde(default)]
    pub stat: i32,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub stat_string: String,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub loaded_size: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub torrent_size: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub preloaded_bytes: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub preload_size: i64,
    #[serde(skip_serializing_if = "is_zero_f64", default)]
    pub download_speed: f64,
    #[serde(skip_serializing_if = "is_zero_f64", default)]
    pub upload_speed: f64,
    #[serde(skip_serializing_if = "is_zero_i32", default)]
    pub total_peers: i32,
    #[serde(skip_serializing_if = "is_zero_i32", default)]
    pub pending_peers: i32,
    #[serde(skip_serializing_if = "is_zero_i32", default)]
    pub active_peers: i32,
    #[serde(skip_serializing_if = "is_zero_i32", default)]
    pub connected_seeders: i32,
    #[serde(skip_serializing_if = "is_zero_i32", default)]
    pub half_open_peers: i32,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub bytes_written: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub bytes_written_data: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub bytes_read: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub bytes_read_data: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub bytes_read_useful_data: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub chunks_written: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub chunks_read: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub chunks_read_useful: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub chunks_read_wasted: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub pieces_dirtied_good: i64,
    #[serde(skip_serializing_if = "is_zero_i64", default)]
    pub pieces_dirtied_bad: i64,
    #[serde(skip_serializing_if = "is_zero_f64", default)]
    pub duration_seconds: f64,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub bit_rate: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub file_stats: Option<Vec<TorrentFileStatDto>>,
    /// Number of raw BitTorrent files (used internally by `resolve_file_index`, not serialized).
    #[serde(skip)]
    pub raw_file_count: usize,
    /// Optional tracker list (used by `/magnets`).
    #[serde(skip)]
    pub trackers: Vec<String>,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}
fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}
fn is_zero_f64(v: &f64) -> bool {
    *v == 0.0
}

/// Exact Go `state.CacheState` JSON struct (PascalCase).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CacheStateDto {
    pub hash: String,
    pub capacity: i64,
    pub filled: i64,
    pub pieces_length: i64,
    pub pieces_count: i32,
    pub torrent: Option<TorrentStatusDto>,
    pub pieces: HashMap<i32, ItemStateDto>,
    pub readers: Vec<ReaderStateDto>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct ItemStateDto {
    pub id: i32,
    pub length: i64,
    pub size: i64,
    pub completed: bool,
    pub priority: i32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct ReaderStateDto {
    pub start: i32,
    pub end: i32,
    pub reader: i32,
}

/// Exact Go `settings.Viewed` JSON struct.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ViewedEntryDto {
    pub hash: String,
    pub file_index: i32,
    #[serde(default)]
    pub timecode: f64,
}

/// Search result matching Go `rutor/models.TorrentDetails`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct TorrentSearchResultDto {
    pub title: String,
    pub name: String,
    pub names: Vec<String>,
    pub categories: String,
    pub size: String,
    pub create_date: String,
    pub tracker: String,
    pub link: String,
    pub year: i32,
    pub peer: i32,
    pub seed: i32,
    pub magnet: String,
    pub hash: String,
    #[serde(rename = "IMDBID")]
    pub imdb_id: String,
    pub video_quality: i32,
    pub audio_quality: i32,
}

/// Subtitle track entry matching Go `api.subTrackJS`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SubTrackDto {
    pub file_index: i32,
    pub name: String,
    pub format: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub lang: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub label: String,
    pub url: String,
}

/// An opened media stream returned by `WebBackend::open_stream`.
pub struct OpenedStream {
    pub reader: Box<dyn AsyncSeekRead>,
    pub size: u64,
    pub file_path: String,
    pub file_name: String,
    pub content_type: Option<String>,
    pub on_drop: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
}

/// Decoupled backend trait implemented by the full ToRSServer runtime (and mocks in tests).
pub trait WebBackend: Send + Sync + 'static {
    // --- Settings ---
    fn get_settings(&self) -> BtSetsDto;
    fn set_settings(&self, sets: BtSetsDto) -> anyhow::Result<()>;
    fn set_default_settings(&self) -> anyhow::Result<()>;
    fn get_storage_preferences(&self) -> serde_json::Value;
    fn set_storage_preferences(&self, prefs: serde_json::Value) -> anyhow::Result<()>;

    // --- Torrents ---
    fn add_torrent(
        &self,
        spec: TorrentLinkSpec,
        title: String,
        poster: String,
        data: String,
        category: String,
        save_to_db: bool,
    ) -> BoxFuture<'_, anyhow::Result<TorrentStatusDto>>;

    /// Fast 0ms status lookup (used by `POST /torrents` `action: "list"`).
    fn list_torrents(&self) -> Vec<TorrentStatusDto>;

    /// Fast 0ms single torrent lookup (or `None` if absent).
    fn get_torrent(&self, hash: &str) -> Option<TorrentStatusDto>;

    /// Wait up to `timeout` for metadata/virtual disc plan (used by `POST /torrents` `action: "get"`).
    fn get_torrent_wait(
        &self,
        hash: &str,
        _timeout: Duration,
    ) -> BoxFuture<'_, Option<TorrentStatusDto>> {
        let res = self.get_torrent(hash);
        Box::pin(async move { res })
    }

    fn set_torrent(&self, hash: &str, title: String, poster: String, category: String, data: String);
    fn rem_torrent(&self, hash: &str);
    fn drop_torrent(&self, hash: &str);
    fn save_torrent_to_db(&self, hash: &str);
    fn preload(&self, hash: &str, file_id: i32) -> BoxFuture<'_, anyhow::Result<()>>;
    fn cache_state(&self, hash: &str) -> Option<CacheStateDto>;

    /// Wait until torrent has metadata ready (returns `false` on timeout).
    fn wait_got_info(&self, hash: &str, _timeout: Duration) -> BoxFuture<'_, bool> {
        let exists = self.get_torrent(hash).is_some();
        Box::pin(async move { exists })
    }

    /// Open a seekable async reader for `file_id` (real file or virtual disc entry).
    fn open_stream(
        &self,
        hash: &str,
        file_id: i32,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<OpenedStream>>;

    /// Read a small file (such as an external subtitle) up to `max_bytes`.
    fn read_file(
        &self,
        hash: &str,
        file_id: i32,
        max_bytes: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<Vec<u8>>>;

    // --- Viewed ---
    fn set_viewed(&self, entry: ViewedEntryDto);
    fn rem_viewed(&self, entry: ViewedEntryDto);
    fn list_viewed(&self, hash: &str) -> Vec<ViewedEntryDto>;

    // --- Subtitles ---
    fn list_subtitles(
        &self,
        hash: &str,
        video_id: i32,
        files: &[TorrentFileStatDto],
    ) -> Vec<SubTrackDto> {
        let _ = (hash, video_id, files);
        Vec::new()
    }

    fn convert_subtitle(
        &self,
        raw: &[u8],
        format: &str,
        output_format: &str,
        encoding: &str,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        let _ = (format, output_format);
        let charset = match encoding.to_ascii_lowercase().as_str() {
            "" | "utf8" | "utf-8" => "utf-8",
            "windows-1251" | "cp1251" => "windows-1251",
            other => anyhow::bail!("unsupported encoding: {other}"),
        };
        Ok((raw.to_vec(), charset.to_string()))
    }

    // --- Search ---
    fn rutor_search(&self, query: &str) -> BoxFuture<'_, Vec<TorrentSearchResultDto>> {
        let _ = query;
        Box::pin(async { Vec::new() })
    }

    fn torznab_search(
        &self,
        query: &str,
        index: i32,
    ) -> BoxFuture<'_, Vec<TorrentSearchResultDto>> {
        let _ = (query, index);
        Box::pin(async { Vec::new() })
    }

    fn torznab_test(&self, host: &str, key: &str) -> BoxFuture<'_, anyhow::Result<()>> {
        let _ = (host, key);
        Box::pin(async { Err(anyhow::anyhow!("torznab not configured")) })
    }

    // --- FFProbe ---
    fn ffprobe_available(&self) -> bool {
        false
    }

    fn ffprobe_url(&self, url: &str) -> BoxFuture<'_, anyhow::Result<serde_json::Value>> {
        let _ = url;
        Box::pin(async { Err(anyhow::anyhow!("ffprobe binary not found")) })
    }

    // --- GStreamer ---
    fn gst_settings_get(&self) -> serde_json::Value {
        serde_json::json!({ "built_in": false })
    }

    fn gst_settings_update(&self, _req: serde_json::Value) -> Result<serde_json::Value, (u16, String)> {
        Err((404, "gstreamer is not built in".to_string()))
    }

    // --- Lifecycle / Stats / Hooks ---
    fn restart_services(&self) {}
    fn write_status_text(&self) -> String {
        let list = self.list_torrents();
        format!("TorrServer {}\nTorrents: {}\n", crate::VERSION, list.len())
    }
    fn request_shutdown(&self) {}
    fn data_dir(&self) -> PathBuf;
}

/// Default standalone in-memory backend (settings/viewed/torrents stub) allowing
/// `tors-web` to run and pass tests independently of sibling crates.
pub struct InMemoryBackend {
    dir: PathBuf,
    settings: RwLock<BtSetsDto>,
    viewed: RwLock<Vec<ViewedEntryDto>>,
    storage_prefs: RwLock<serde_json::Value>,
    torrents: RwLock<HashMap<String, (TorrentStatusDto, HashMap<i32, Vec<u8>>)>>,
}

impl InMemoryBackend {
    pub fn new(dir: impl AsRef<Path>) -> Self {
        Self {
            dir: dir.as_ref().to_path_buf(),
            settings: RwLock::new(BtSetsDto::default()),
            viewed: RwLock::new(Vec::new()),
            storage_prefs: RwLock::new(serde_json::json!({
                "settings": "bbolt",
                "viewed": "bbolt"
            })),
            torrents: RwLock::new(HashMap::new()),
        }
    }

    /// Insert a synthetic torrent with in-memory file payloads (used by tests).
    pub fn insert_mock_torrent(&self, status: TorrentStatusDto, files: HashMap<i32, Vec<u8>>) {
        let hash = status.hash.to_ascii_lowercase();
        self.torrents.write().insert(hash, (status, files));
    }
}

impl WebBackend for InMemoryBackend {
    fn get_settings(&self) -> BtSetsDto {
        self.settings.read().clone()
    }

    fn set_settings(&self, sets: BtSetsDto) -> anyhow::Result<()> {
        *self.settings.write() = sets;
        Ok(())
    }

    fn set_default_settings(&self) -> anyhow::Result<()> {
        *self.settings.write() = BtSetsDto::default();
        Ok(())
    }

    fn get_storage_preferences(&self) -> serde_json::Value {
        self.storage_prefs.read().clone()
    }

    fn set_storage_preferences(&self, prefs: serde_json::Value) -> anyhow::Result<()> {
        let mut current = self.storage_prefs.write();
        if let (Some(dst), Some(src)) = (current.as_object_mut(), prefs.as_object()) {
            for (k, v) in src {
                dst.insert(k.clone(), v.clone());
            }
        }
        Ok(())
    }

    fn add_torrent(
        &self,
        spec: TorrentLinkSpec,
        title: String,
        poster: String,
        data: String,
        category: String,
        _save_to_db: bool,
    ) -> BoxFuture<'_, anyhow::Result<TorrentStatusDto>> {
        let hash = if !spec.info_hash.is_empty() {
            spec.info_hash.to_ascii_lowercase()
        } else {
            "0000000000000000000000000000000000000000".to_string()
        };
        let mut map = self.torrents.write();
        let entry = map.entry(hash.clone()).or_insert_with(|| {
            let st = TorrentStatusDto {
                title: if !title.is_empty() {
                    title.clone()
                } else {
                    spec.display_name.clone()
                },
                category: category.clone(),
                poster: poster.clone(),
                data: data.clone(),
                name: spec.display_name.clone(),
                hash: hash.clone(),
                stat: 3,
                stat_string: "Torrent working".to_string(),
                file_stats: Some(Vec::new()),
                trackers: spec.trackers.clone(),
                ..Default::default()
            };
            (st, HashMap::new())
        });
        if !title.is_empty() {
            entry.0.title = title;
        }
        if !poster.is_empty() {
            entry.0.poster = poster;
        }
        if !category.is_empty() {
            entry.0.category = category;
        }
        if !data.is_empty() {
            entry.0.data = data;
        }
        let st = entry.0.clone();
        Box::pin(async move { Ok(st) })
    }

    fn list_torrents(&self) -> Vec<TorrentStatusDto> {
        self.torrents.read().values().map(|(st, _)| st.clone()).collect()
    }

    fn get_torrent(&self, hash: &str) -> Option<TorrentStatusDto> {
        self.torrents
            .read()
            .get(&hash.to_ascii_lowercase())
            .map(|(st, _)| st.clone())
    }

    fn set_torrent(&self, hash: &str, title: String, poster: String, category: String, data: String) {
        if let Some((st, _)) = self.torrents.write().get_mut(&hash.to_ascii_lowercase()) {
            st.title = title;
            st.poster = poster;
            st.category = category;
            st.data = data;
        }
    }

    fn rem_torrent(&self, hash: &str) {
        self.torrents.write().remove(&hash.to_ascii_lowercase());
    }

    fn drop_torrent(&self, hash: &str) {
        if let Some((st, _)) = self.torrents.write().get_mut(&hash.to_ascii_lowercase()) {
            st.stat = 5;
            st.stat_string = "Torrent in db".to_string();
        }
    }

    fn save_torrent_to_db(&self, _hash: &str) {}

    fn preload(&self, _hash: &str, _file_id: i32) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn cache_state(&self, hash: &str) -> Option<CacheStateDto> {
        let st = self.get_torrent(hash)?;
        Some(CacheStateDto {
            hash: st.hash.clone(),
            capacity: self.settings.read().cache_size,
            filled: 0,
            pieces_length: 0,
            pieces_count: 0,
            torrent: Some(st),
            pieces: HashMap::new(),
            readers: Vec::new(),
        })
    }

    fn open_stream(
        &self,
        hash: &str,
        file_id: i32,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<OpenedStream>> {
        let res = (|| {
            let map = self.torrents.read();
            let (st, files) = map
                .get(&hash.to_ascii_lowercase())
                .ok_or_else(|| anyhow::anyhow!("torrent not found"))?;
            let fstat = st
                .file_stats
                .as_ref()
                .and_then(|fs| fs.iter().find(|f| f.id == file_id))
                .ok_or_else(|| anyhow::anyhow!("file with id {file_id} not found"))?;
            let data = files
                .get(&file_id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("file data missing for id {file_id}"))?;
            let size = data.len() as u64;
            let file_path = fstat.path.clone();
            let file_name = file_path
                .rsplit(['/', '\\'])
                .next()
                .unwrap_or(&file_path)
                .to_string();
            Ok(OpenedStream {
                reader: Box::new(std::io::Cursor::new(data)),
                size,
                file_path,
                file_name,
                content_type: None,
                on_drop: None,
            })
        })();
        Box::pin(async move { res })
    }

    fn read_file(
        &self,
        hash: &str,
        file_id: i32,
        max_bytes: usize,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<Vec<u8>>> {
        let res = (|| {
            let map = self.torrents.read();
            let (_, files) = map
                .get(&hash.to_ascii_lowercase())
                .ok_or_else(|| anyhow::anyhow!("torrent not found"))?;
            let data = files
                .get(&file_id)
                .ok_or_else(|| anyhow::anyhow!("file not found"))?;
            if data.len() > max_bytes {
                anyhow::bail!("file exceeds max size");
            }
            Ok(data.clone())
        })();
        Box::pin(async move { res })
    }

    fn set_viewed(&self, entry: ViewedEntryDto) {
        let mut list = self.viewed.write();
        if let Some(existing) = list
            .iter_mut()
            .find(|v| v.hash == entry.hash && v.file_index == entry.file_index)
        {
            if entry.timecode > 0.0 {
                existing.timecode = entry.timecode;
            }
        } else {
            list.push(entry);
        }
    }

    fn rem_viewed(&self, entry: ViewedEntryDto) {
        let mut list = self.viewed.write();
        if entry.file_index == -1 || entry.file_index == 0 {
            list.retain(|v| v.hash != entry.hash);
        } else {
            list.retain(|v| !(v.hash == entry.hash && v.file_index == entry.file_index));
        }
    }

    fn list_viewed(&self, hash: &str) -> Vec<ViewedEntryDto> {
        let list = self.viewed.read();
        if hash.is_empty() {
            list.clone()
        } else {
            list.iter()
                .filter(|v| v.hash == hash)
                .cloned()
                .collect()
        }
    }

    fn data_dir(&self) -> PathBuf {
        self.dir.clone()
    }
}
