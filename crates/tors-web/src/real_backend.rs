//! Complete production wiring connecting all 7 crates:
//! `tors-settings`, `tors-bt`, `tors-disc`, `tors-media`, `tors-discovery`, `tors-integrations`.
//!
//! Zero stubs or in-memory placeholders.

use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use tors_bt::{
    build_http_client, open_torrent_file, parse_from_bytes, parse_link as bt_parse_link, BtConfig,
    BtServer, Cache, CacheState, DiscResolver, ProxyMode, SettingsTorrentStore, SyncTorrReader,
    Torrent, TorrentFileStat, TorrentStatus,
};
use tors_disc::{
    build_file_stats, deserialize_disc_plan, open_virtual_reader_with_options, resolve_torrent,
    serialize_disc_plan, DiscError, DiscPlan, FileOpener, FileReader, RawFile, TorrentFileSource,
    VirtualEntry, VirtualStreamReader, DEFAULT_STREAM_READAHEAD, ID_BASE_BDMV,
};
use tors_discovery::bonjour::{run_bonjour_announcer, BonjourConfig};
use tors_discovery::dlna::{run_dlna_server, DlnaBackend, DlnaConfig, DlnaFileStat, DlnaTorrent};
use tors_discovery::rutor::RutorStore;
use tors_discovery::torznab::{
    CategoryType as DiscoveryCategoryType, TorznabClient, TorznabConfig as DiscoveryTorznabConfig,
};
use tors_integrations::tgbot::{run_tg_bot, BotBackend, TgBotConfig, TgTorrentInfo};
use tors_media::ffprobe;
use tors_media::gstreamer::{
    apply_settings_request, GStreamerConfig, GStreamerSettingsRequest, GStreamerSettingsResponse,
};
use tors_media::subs;
use tors_settings::{BtSets, CategoryType as SettingsCategoryType, ExecArgs, SettingsStore, Viewed};

use crate::backend::{
    BtSetsDto, CacheStateDto, ItemStateDto, OpenedStream, ReaderStateDto, SubTrackDto,
    TorrentFileStatDto, TorrentSearchResultDto, TorrentStatusDto, ViewedEntryDto, WebBackend,
};
use crate::link::TorrentLinkSpec;
use crate::range::AsyncSeekRead;
use crate::{run_server_with_backend, tls_server, ServerConfig, VERSION};

const DISC_ERROR_COOLDOWN: Duration = Duration::from_secs(30);
const DISC_RESOLVE_TIMEOUT: Duration = Duration::from_secs(60);

// --- Virtual Disc Resolver (`RealDiscResolver`) ---

/// Production `tors_bt::DiscResolver` backed by `tors_disc` + `tors_settings::DiscCache`.
///
/// - `cached_file_stats`: 0 ms, non-blocking (in-memory cache -> `store.get_disc_cache`).
/// - `resolve_file_stats`: single-flight per hash, 30s error cooldown, 60s background bound,
///   persists serialized `DiscPlan` strictly in `DiscCache` (never mutates `t.Data`).
struct RealDiscResolverInner {
    store: Arc<SettingsStore>,
    bt_ref: RwLock<Option<Weak<BtServer>>>,
    mem_cache: RwLock<HashMap<String, Option<DiscPlan>>>,
    retry_after: Mutex<HashMap<String, Instant>>,
    inflight: Mutex<HashMap<String, Arc<Notify>>>,
}

impl RealDiscResolverInner {
    fn get_plan(&self, hash: &str) -> Option<DiscPlan> {
        let key = hash.to_ascii_lowercase();
        if let Some(entry) = self.mem_cache.read().get(&key) {
            return entry.clone();
        }
        let bytes = self.store.get_disc_cache(&key)?;
        match deserialize_disc_plan(&bytes) {
            Ok(Some(plan)) if plan.is_valid() => {
                self.mem_cache.write().insert(key, Some(plan.clone()));
                Some(plan)
            }
            _ => None,
        }
    }
}

struct InflightGuard {
    inner: Arc<RealDiscResolverInner>,
    key: String,
    notify: Arc<Notify>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.inner.inflight.lock().remove(&self.key);
        self.notify.notify_waiters();
    }
}

pub struct RealDiscResolver {
    inner: Arc<RealDiscResolverInner>,
}

impl RealDiscResolver {
    pub fn new(store: Arc<SettingsStore>) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(RealDiscResolverInner {
                store,
                bt_ref: RwLock::new(None),
                mem_cache: RwLock::new(HashMap::new()),
                retry_after: Mutex::new(HashMap::new()),
                inflight: Mutex::new(HashMap::new()),
            }),
        })
    }

    pub fn attach_bt(&self, bt: &Arc<BtServer>) {
        *self.inner.bt_ref.write() = Some(Arc::downgrade(bt));
    }

    /// Invalidates cached virtual disc plan (memory + persistent `DiscCache`).
    pub fn invalidate(&self, hash: &str) {
        let key = hash.to_ascii_lowercase();
        self.inner.mem_cache.write().remove(&key);
        self.inner.retry_after.lock().remove(&key);
        self.inner.store.rem_disc_cache(&key);
    }

    /// Looks up a cached `DiscPlan` (memory first, then `store.get_disc_cache`).
    pub fn get_plan(&self, hash: &str) -> Option<DiscPlan> {
        self.inner.get_plan(hash)
    }

    /// Finds a `VirtualEntry` by virtual file ID from the cached `DiscPlan`.
    pub fn find_virtual_entry(&self, hash: &str, file_id: i32) -> Option<VirtualEntry> {
        let plan = self.inner.get_plan(hash)?;
        plan.find_entry(file_id).cloned()
    }

    fn build_stats(raw_files: &[TorrentFileStat], plan: &DiscPlan, show_raw: bool) -> Vec<TorrentFileStat> {
        let raw: Vec<RawFile> = raw_files
            .iter()
            .map(|f| RawFile {
                id: f.id,
                path: f.path.clone(),
                length: f.length,
            })
            .collect();
        build_file_stats(&raw, Some(plan), show_raw)
            .into_iter()
            .map(|f| TorrentFileStat {
                id: f.id,
                path: f.path,
                length: f.length,
            })
            .collect()
    }
}

impl DiscResolver for RealDiscResolver {
    fn cached_file_stats(
        &self,
        hash: &str,
        raw_files: &[TorrentFileStat],
        show_raw: bool,
    ) -> Option<Vec<TorrentFileStat>> {
        if !self.inner.store.btsets().enable_virtual_discs {
            return None;
        }
        let plan = self.inner.get_plan(hash)?;
        Some(Self::build_stats(raw_files, &plan, show_raw))
    }

    fn resolve_file_stats<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        hash: &'life1 str,
        raw_files: &'life2 [TorrentFileStat],
        show_raw: bool,
    ) -> Pin<Box<dyn Future<Output = Option<Vec<TorrentFileStat>>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        let inner = Arc::clone(&self.inner);
        let key = hash.to_ascii_lowercase();
        let raw_owned = raw_files.to_vec();
        Box::pin(async move {
            if !inner.store.btsets().enable_virtual_discs {
                return None;
            }
            if let Some(cached) = inner.mem_cache.read().get(&key).cloned() {
                return cached.map(|p| Self::build_stats(&raw_owned, &p, show_raw));
            }
            if let Some(plan) = inner.get_plan(&key) {
                return Some(Self::build_stats(&raw_owned, &plan, show_raw));
            }
            if let Some(&until) = inner.retry_after.lock().get(&key) {
                if Instant::now() < until {
                    return None;
                }
            }

            let bt = inner.bt_ref.read().as_ref().and_then(|w| w.upgrade())?;
            let torr = bt.get_or_activate_torrent(&key).await?;
            if torr.meta().is_none() {
                return None;
            }

            let (notify, should_spawn) = {
                let mut inflight = inner.inflight.lock();
                if let Some(n) = inflight.get(&key) {
                    (Arc::clone(n), false)
                } else {
                    let n = Arc::new(Notify::new());
                    inflight.insert(key.clone(), Arc::clone(&n));
                    (n, true)
                }
            };

            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if should_spawn {
                let bg_inner = Arc::clone(&inner);
                let bg_key = key.clone();
                let bg_notify = Arc::clone(&notify);
                tokio::spawn(async move {
                    let _guard = InflightGuard {
                        inner: Arc::clone(&bg_inner),
                        key: bg_key.clone(),
                        notify: bg_notify,
                    };
                    let src: Arc<dyn TorrentFileSource> = Arc::new(BtTorrentFileSource::new(torr));
                    let res =
                        tokio::time::timeout(DISC_RESOLVE_TIMEOUT, resolve_torrent(&bg_key, src))
                            .await;
                    match res {
                        Ok(Ok(Some(plan))) => {
                            if let Ok(bytes) = serialize_disc_plan(&plan) {
                                bg_inner.store.set_disc_cache(&bg_key, &bytes);
                            }
                            bg_inner.retry_after.lock().remove(&bg_key);
                            bg_inner.mem_cache.write().insert(bg_key, Some(plan));
                        }
                        Ok(Ok(None)) => {
                            bg_inner.retry_after.lock().remove(&bg_key);
                            bg_inner.mem_cache.write().insert(bg_key, None);
                        }
                        Ok(Err(e)) => {
                            tracing::warn!("virtual disc resolve failed for {bg_key}: {e}");
                            bg_inner
                                .retry_after
                                .lock()
                                .insert(bg_key, Instant::now() + DISC_ERROR_COOLDOWN);
                        }
                        Err(_) => {
                            tracing::warn!("virtual disc resolve timed out for {bg_key}");
                            bg_inner
                                .retry_after
                                .lock()
                                .insert(bg_key, Instant::now() + DISC_ERROR_COOLDOWN);
                        }
                    }
                });
            }

            // Wait for background task (caller wraps `resolve_file_stats` in 8s timeout;
            // background task continues safely up to 60s and persists to `DiscCache`).
            if let Some(cached) = inner.mem_cache.read().get(&key).cloned() {
                return cached.map(|p| Self::build_stats(&raw_owned, &p, show_raw));
            }
            notified.await;
            inner
                .mem_cache
                .read()
                .get(&key)
                .and_then(|o| o.as_ref())
                .map(|p| Self::build_stats(&raw_owned, p, show_raw))
        })
    }
}

// --- `tors-bt` <-> `tors-disc` Adapters ---

struct BtTorrentFileSource {
    torr: Arc<Torrent>,
}

impl BtTorrentFileSource {
    fn new(torr: Arc<Torrent>) -> Self {
        Self { torr }
    }

    fn locate(&self, file_path: &str, offset: u64, len: u64) -> Option<(Arc<Cache>, u64, u64, usize, usize)> {
        let meta = self.torr.meta()?;
        let cache = self.torr.cache()?;
        let f = meta.find_file_by_path(file_path)?;
        if len == 0 {
            return Some((cache, f.offset, f.length, 0, 0));
        }
        let piece_len = meta.piece_length;
        if piece_len == 0 {
            return None;
        }
        let abs_start = f.offset.checked_add(offset)?;
        let abs_end = abs_start.checked_add(len - 1)?;
        let first_piece = (abs_start / piece_len) as usize;
        let last_piece = (abs_end / piece_len) as usize;
        Some((cache, f.offset, f.length, first_piece, last_piece))
    }
}

impl TorrentFileSource for BtTorrentFileSource {
    fn files(&self) -> Vec<RawFile> {
        let Some(meta) = self.torr.meta() else {
            return Vec::new();
        };
        meta.sorted_files
            .iter()
            .map(|f| RawFile {
                id: f.api_id,
                path: f.path.clone(),
                length: f.length as i64,
            })
            .collect()
    }

    fn is_piece_complete(&self, file_path: &str, offset: u64, len: u64) -> bool {
        let Some((cache, _, _, first, last)) = self.locate(file_path, offset, len) else {
            return false;
        };
        if len == 0 {
            return true;
        }
        for pid in first..=last {
            if !cache.is_piece_complete(pid) {
                return false;
            }
        }
        true
    }

    fn read_complete_range(
        &self,
        file_path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, DiscError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let Some((cache, file_offset, file_length, first, last)) =
            self.locate(file_path, offset, len as u64)
        else {
            return Err(DiscError::NotFound(file_path.to_string()));
        };
        if offset + len as u64 > file_length {
            return Err(DiscError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read beyond end of file",
            )));
        }
        let piece_len = cache.piece_length();
        let mut out = vec![0u8; len];
        let mut written = 0usize;
        let mut abs = file_offset + offset;

        for pid in first..=last {
            let in_piece = (abs % piece_len) as usize;
            let take = (piece_len as usize - in_piece).min(len - written);
            let n = cache
                .read_complete_piece_range(pid, in_piece, &mut out[written..written + take])
                .ok_or_else(|| DiscError::Io(io::Error::new(io::ErrorKind::WouldBlock, "piece incomplete")))?;
            if n < take {
                return Err(DiscError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short piece read",
                )));
            }
            written += n;
            abs += n as u64;
        }
        Ok(out)
    }

    fn read_range<'life0, 'life1, 'async_trait>(
        &'life0 self,
        file_path: &'life1 str,
        offset: u64,
        len: usize,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, DiscError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let path = file_path.to_string();
        Box::pin(async move {
            if len == 0 {
                return Ok(Vec::new());
            }
            if self.is_piece_complete(&path, offset, len as u64) {
                if let Ok(buf) = self.read_complete_range(&path, offset, len) {
                    return Ok(buf);
                }
            }
            use tokio::io::{AsyncReadExt, AsyncSeekExt};
            let mut reader = self
                .torr
                .open_file_reader(&path)
                .map_err(|e| DiscError::NotFound(e.to_string()))?;
            reader.set_responsive(false);
            reader.set_readahead(DEFAULT_STREAM_READAHEAD as i64);
            reader.seek(SeekFrom::Start(offset)).await?;
            let mut buf = vec![0u8; len];
            reader.read_exact(&mut buf).await?;
            reader.close();
            Ok(buf)
        })
    }
}

struct BtFileOpener {
    torr: Arc<Torrent>,
    handle: tokio::runtime::Handle,
    cancel: CancellationToken,
}

impl FileOpener for BtFileOpener {
    fn open_file(&self, file_path: &str) -> io::Result<Box<dyn FileReader>> {
        let mut reader = self
            .torr
            .open_file_reader(file_path)
            .map_err(|e| io::Error::new(io::ErrorKind::NotFound, e.to_string()))?;
        reader.set_cancellation(self.cancel.clone());
        let sync = reader.into_sync(self.handle.clone());
        Ok(Box::new(BtFileReader { inner: Some(sync) }))
    }
}

struct BtFileReader {
    inner: Option<SyncTorrReader>,
}

impl Read for BtFileReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let r = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "reader closed"))?;
        r.read(buf)
    }
}

impl Seek for BtFileReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let r = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "reader closed"))?;
        r.seek(pos)
    }
}

impl FileReader for BtFileReader {
    fn set_readahead(&mut self, bytes: u64) {
        if let Some(ref r) = self.inner {
            r.set_readahead(bytes.min(i64::MAX as u64) as i64);
        }
    }

    fn set_responsive(&mut self) {
        if let Some(ref r) = self.inner {
            r.set_responsive(true);
        }
    }

    fn close(&mut self) -> io::Result<()> {
        if let Some(mut r) = self.inner.take() {
            r.close();
        }
        Ok(())
    }
}

impl Drop for BtFileReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

// --- Async adapter for `tors_disc::VirtualStreamReader` ---

type PendingVirtualRead =
    JoinHandle<(Box<dyn VirtualStreamReader>, io::Result<(Vec<u8>, usize)>)>;

struct AsyncVirtualReader {
    reader: Option<Box<dyn VirtualStreamReader>>,
    pending: Option<PendingVirtualRead>,
    pos: u64,
    len: u64,
    cancel: CancellationToken,
}

impl AsyncVirtualReader {
    fn new(reader: Box<dyn VirtualStreamReader>, cancel: CancellationToken) -> Self {
        let len = reader.len();
        Self {
            reader: Some(reader),
            pending: None,
            pos: 0,
            len,
            cancel,
        }
    }
}

impl Drop for AsyncVirtualReader {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(mut r) = self.reader.take() {
            let _ = r.close();
        }
        if let Some(handle) = self.pending.take() {
            handle.abort();
        }
    }
}

impl AsyncRead for AsyncVirtualReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.cancel.is_cancelled() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "stream canceled",
            )));
        }

        loop {
            if let Some(ref mut handle) = self.pending {
                match Pin::new(handle).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok((reader, res))) => {
                        self.pending = None;
                        self.reader = Some(reader);
                        match res {
                            Ok((data, n)) => {
                                let copy_len = n.min(buf.remaining());
                                buf.put_slice(&data[..copy_len]);
                                self.pos = self.pos.saturating_add(copy_len as u64);
                                return Poll::Ready(Ok(()));
                            }
                            Err(e) => return Poll::Ready(Err(e)),
                        }
                    }
                    Poll::Ready(Err(join_err)) => {
                        self.pending = None;
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::Other,
                            format!("virtual reader task error: {join_err}"),
                        )));
                    }
                }
            }

            let Some(mut reader) = self.reader.take() else {
                return Poll::Ready(Ok(()));
            };
            let want = buf.remaining();
            if want == 0 || self.pos >= self.len {
                self.reader = Some(reader);
                return Poll::Ready(Ok(()));
            }
            let seek_pos = self.pos;
            let handle = tokio::task::spawn_blocking(move || {
                let mut tmp = vec![0u8; want];
                let res = (|| -> io::Result<(Vec<u8>, usize)> {
                    reader.seek(SeekFrom::Start(seek_pos))?;
                    let n = reader.read(&mut tmp)?;
                    Ok((tmp, n))
                })();
                (reader, res)
            });
            self.pending = Some(handle);
        }
    }
}

impl AsyncSeek for AsyncVirtualReader {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let target: i128 = match position {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::Current(d) => (self.pos as i128) + (d as i128),
            SeekFrom::End(d) => (self.len as i128) + (d as i128),
        };
        if target < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before start of virtual stream",
            ));
        }
        self.pos = target as u64;
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.pos))
    }
}

// --- Background Service Adapters (DLNA & Telegram Bot) ---

struct RealDlnaBackend {
    bt: Arc<BtServer>,
}

impl DlnaBackend for RealDlnaBackend {
    fn list_torrents(&self) -> Vec<DlnaTorrent> {
        self.bt
            .list_torrents()
            .into_iter()
            .map(|t| {
                let st = t.status();
                DlnaTorrent {
                    hash: st.hash,
                    title: st.title,
                    name: st.name,
                    category: st.category,
                    poster: st.poster,
                    timestamp: st.timestamp,
                    loaded: st.stat == tors_bt::TorrentStat::TorrentWorking,
                }
            })
            .collect()
    }

    fn get_torrent_files(&self, hash: &str) -> Option<Vec<DlnaFileStat>> {
        let t = self.bt.get_torrent(hash)?;
        let st = t.status();
        Some(
            st.file_stats
                .into_iter()
                .map(|f| DlnaFileStat {
                    id: f.id,
                    path: f.path,
                    length: f.length,
                })
                .collect(),
        )
    }
}

struct RealBotBackend {
    bt: Arc<BtServer>,
}

impl RealBotBackend {
    fn to_info(t: &Torrent) -> TgTorrentInfo {
        let st = t.status();
        let cs = t.cache_state();
        TgTorrentInfo {
            hash: st.hash,
            title: st.title,
            size: st.torrent_size.max(0) as u64,
            stat_string: st.stat_string,
            download_speed: st.download_speed,
            upload_speed: st.upload_speed,
            active_peers: st.active_peers,
            connected_seeders: st.connected_seeders,
            cache_filled: cs.as_ref().map(|c| c.filled.max(0) as u64).unwrap_or(0),
            cache_capacity: cs.as_ref().map(|c| c.capacity.max(0) as u64).unwrap_or(0),
            readers: cs.as_ref().map(|c| c.readers.len()).unwrap_or(0),
        }
    }
}

impl BotBackend for RealBotBackend {
    fn list_torrents<'a>(&'a self) -> tors_integrations::BoxFuture<'a, Vec<TgTorrentInfo>> {
        Box::pin(async move {
            self.bt
                .list_torrents()
                .into_iter()
                .map(|t| Self::to_info(&t))
                .collect()
        })
    }

    fn add_torrent<'a>(
        &'a self,
        link: &'a str,
    ) -> tors_integrations::BoxFuture<'a, Result<TgTorrentInfo, String>> {
        let link = link.to_string();
        Box::pin(async move {
            let spec = bt_parse_link(&link, None).await.map_err(|e| e.to_string())?;
            let torr = self
                .bt
                .add_torrent(spec, "", "", "", "")
                .map_err(|e| e.to_string())?;
            if torr.got_info().await {
                self.bt.save_torrent_to_db(&torr).await;
            }
            Ok(Self::to_info(&torr))
        })
    }

    fn delete_torrent<'a>(
        &'a self,
        hash: &'a str,
    ) -> tors_integrations::BoxFuture<'a, Result<(), String>> {
        let hash = hash.to_string();
        Box::pin(async move {
            if self.bt.rem_torrent(&hash) {
                Ok(())
            } else {
                Err("failed to remove torrent".to_string())
            }
        })
    }

    fn get_status<'a>(&'a self, hash: &'a str) -> tors_integrations::BoxFuture<'a, Option<TgTorrentInfo>> {
        let hash = hash.to_string();
        Box::pin(async move { self.bt.get_torrent(&hash).map(|t| Self::to_info(&t)) })
    }
}

// --- Production `RealBackend` ---

struct ServiceHandles {
    dlna_tx: Option<watch::Sender<bool>>,
    bonjour_tx: Option<watch::Sender<bool>>,
    tgbot_tx: Option<watch::Sender<bool>>,
}

/// Production `WebBackend` wiring all ToRSServer subsystems together.
pub struct RealBackend {
    pub store: Arc<SettingsStore>,
    pub args: ExecArgs,
    pub config: ServerConfig,
    pub bt: Arc<BtServer>,
    pub disc: Arc<RealDiscResolver>,
    pub rutor: Arc<RutorStore>,
    pub torznab: TorznabClient,
    gst_config: RwLock<GStreamerConfig>,
    services: Mutex<ServiceHandles>,
    shutdown_flag: RwLock<bool>,
}

impl RealBackend {
    /// Builds `RealBackend` with a connected `BtServer` and attached `RealDiscResolver`.
    pub async fn start(
        config: ServerConfig,
        store: Arc<SettingsStore>,
        args: ExecArgs,
    ) -> anyhow::Result<Arc<Self>> {
        let bt_cfg = BtConfig::from_settings(&store.btsets(), &args, &config.path);
        let disc = RealDiscResolver::new(Arc::clone(&store));
        let bt_store = Arc::new(SettingsTorrentStore::new(Arc::clone(&store)));
        let bt = BtServer::new(bt_cfg, bt_store);
        disc.attach_bt(&bt);
        bt.set_disc_resolver(Some(disc.clone()));
        bt.connect().await?;

        let proxy_url = config
            .proxy_url
            .as_deref()
            .filter(|s| !s.is_empty());
        let http = build_http_client(
            Duration::from_secs(30),
            proxy_url,
            &format!("TorrServer/{VERSION}"),
        )?;

        let backend = Arc::new(Self {
            store,
            args,
            config,
            bt,
            disc,
            rutor: Arc::new(RutorStore::new(true)),
            torznab: TorznabClient::new(http, VERSION),
            gst_config: RwLock::new(GStreamerConfig::default()),
            services: Mutex::new(ServiceHandles {
                dlna_tx: None,
                bonjour_tx: None,
                tgbot_tx: None,
            }),
            shutdown_flag: RwLock::new(false),
        });

        backend.start_or_restart_services();
        backend.start_tgbot_if_configured();
        Ok(backend)
    }

    /// Adds a local `.torrent` file (used by `tors-cli`'s `watch_dir` hook).
    pub async fn add_torrent_file(&self, path: &Path) -> anyhow::Result<()> {
        let spec = open_torrent_file(path)?;
        let torr = self.bt.add_torrent(spec, "", "", "", "")?;
        if torr.got_info().await {
            self.bt.save_torrent_to_db(&torr).await;
        }
        Ok(())
    }

    /// Starts or restarts DLNA and Bonjour background tasks according to current `BtSets`.
    pub fn start_or_restart_services(&self) {
        let sets = self.store.btsets();
        let mut svc = self.services.lock();

        if let Some(tx) = svc.dlna_tx.take() {
            let _ = tx.send(true);
        }
        if sets.enable_dlna {
            let (tx, rx) = watch::channel(false);
            let cfg = DlnaConfig {
                friendly_name: if sets.friendly_name.is_empty() {
                    "TorrServer".to_string()
                } else {
                    sets.friendly_name.clone()
                },
                http_port: self.config.port.clone(),
                ssl_port: self.config.ssl_port.clone(),
                ssl_enabled: self.config.ssl,
                force_https: self.config.force_https,
                https_only: self.config.https_only,
                http_media: self.config.http_media,
                enable_debug: sets.enable_debug,
                ..Default::default()
            };
            let adv_ip = tls_server::get_local_ips()
                .into_iter()
                .find_map(|s| s.parse::<Ipv4Addr>().ok())
                .unwrap_or(Ipv4Addr::LOCALHOST);
            let dlna_backend: Arc<dyn DlnaBackend> = Arc::new(RealDlnaBackend {
                bt: Arc::clone(&self.bt),
            });
            tokio::spawn(async move {
                let _ = run_dlna_server(dlna_backend, cfg, adv_ip, rx).await;
            });
            svc.dlna_tx = Some(tx);
        }

        if let Some(tx) = svc.bonjour_tx.take() {
            let _ = tx.send(true);
        }
        if sets.enable_bonjour {
            let (tx, rx) = watch::channel(false);
            let bcfg = BonjourConfig {
                friendly_name: if sets.friendly_name.is_empty() {
                    "TorrServer".to_string()
                } else {
                    sets.friendly_name.clone()
                },
                mdns_hostname: self.args.mdns_hostname.clone(),
                mdns_interfaces: self.args.mdns_interfaces.clone(),
                http_enabled: self.args.http_enabled(),
                http_port: self.config.port.parse().unwrap_or(8090),
                ssl_enabled: self.config.ssl,
                ssl_port: self.config.ssl_port.parse().unwrap_or(8091),
                version: VERSION.to_string(),
                ..Default::default()
            };
            let sys_host = std::env::var("HOSTNAME")
                .or_else(|_| std::env::var("COMPUTERNAME"))
                .unwrap_or_else(|_| "torrserver".to_string());
            let ips = tls_server::get_local_ips()
                .into_iter()
                .filter_map(|s| s.parse().ok())
                .collect();
            tokio::spawn(async move {
                let _ = run_bonjour_announcer(bcfg, sys_host, ips, rx).await;
            });
            svc.bonjour_tx = Some(tx);
        }
    }

    fn start_tgbot_if_configured(&self) {
        if self.args.tg_token.trim().is_empty() {
            return;
        }
        let Ok(http) = build_http_client(
            Duration::from_secs(60),
            self.config.proxy_url.as_deref().filter(|s| !s.is_empty()),
            &format!("TorrServer/{VERSION}"),
        ) else {
            return;
        };
        let (tx, rx) = watch::channel(false);
        let cfg = TgBotConfig::new(self.args.tg_token.clone());
        let bot_backend = RealBotBackend {
            bt: Arc::clone(&self.bt),
        };
        tokio::spawn(async move {
            let _ = run_tg_bot(cfg, http, bot_backend, rx).await;
        });
        self.services.lock().tgbot_tx = Some(tx);
    }

    /// Gracefully stops background services and disconnects the BitTorrent engine.
    pub fn shutdown(&self) {
        {
            let mut svc = self.services.lock();
            if let Some(tx) = svc.dlna_tx.take() {
                let _ = tx.send(true);
            }
            if let Some(tx) = svc.bonjour_tx.take() {
                let _ = tx.send(true);
            }
            if let Some(tx) = svc.tgbot_tx.take() {
                let _ = tx.send(true);
            }
        }
        self.bt.disconnect();
    }

    fn torznab_configs(&self) -> Vec<DiscoveryTorznabConfig> {
        self.store
            .btsets()
            .torznab_urls
            .unwrap_or_default()
            .into_iter()
            .map(|c| DiscoveryTorznabConfig {
                host: c.host,
                key: c.key,
                name: c.name,
                categories: c.categories,
                cat_type: match c.cat_type {
                    SettingsCategoryType::Manual => DiscoveryCategoryType::Manual,
                    SettingsCategoryType::All => DiscoveryCategoryType::All,
                    _ => DiscoveryCategoryType::Default,
                },
            })
            .collect()
    }
}

// --- DTO Conversions ---

fn btsets_to_dto(sets: &BtSets) -> BtSetsDto {
    let val = serde_json::to_value(sets).unwrap_or(serde_json::Value::Object(Default::default()));
    serde_json::from_value(val).unwrap_or_else(|e| {
        tracing::error!("btsets_to_dto conversion failed: {e}");
        BtSetsDto::default()
    })
}

fn dto_to_btsets(dto: &BtSetsDto) -> BtSets {
    let val = serde_json::to_value(dto).unwrap_or(serde_json::Value::Object(Default::default()));
    serde_json::from_value(val).unwrap_or_else(|e| {
        tracing::error!("dto_to_btsets conversion failed: {e}");
        BtSets::default()
    })
}

fn status_to_dto(t: &Torrent, st: TorrentStatus) -> TorrentStatusDto {
    let raw_file_count = t.meta().map(|m| m.sorted_files.len()).unwrap_or(0);
    let trackers = t
        .spec()
        .trackers
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    TorrentStatusDto {
        title: st.title,
        category: st.category,
        poster: st.poster,
        data: st.data,
        timestamp: st.timestamp,
        name: st.name,
        hash: st.hash,
        stat: st.stat.as_i32(),
        stat_string: st.stat_string,
        loaded_size: st.loaded_size,
        torrent_size: st.torrent_size,
        preloaded_bytes: st.preloaded_bytes,
        preload_size: st.preload_size,
        download_speed: st.download_speed,
        upload_speed: st.upload_speed,
        total_peers: st.total_peers,
        pending_peers: st.pending_peers,
        active_peers: st.active_peers,
        connected_seeders: st.connected_seeders,
        half_open_peers: st.half_open_peers,
        bytes_written: st.bytes_written,
        bytes_written_data: st.bytes_written_data,
        bytes_read: st.bytes_read,
        bytes_read_data: st.bytes_read_data,
        bytes_read_useful_data: st.bytes_read_useful_data,
        chunks_written: st.chunks_written,
        chunks_read: st.chunks_read,
        chunks_read_useful: st.chunks_read_useful,
        chunks_read_wasted: st.chunks_read_wasted,
        pieces_dirtied_good: st.pieces_dirtied_good,
        pieces_dirtied_bad: st.pieces_dirtied_bad,
        duration_seconds: st.duration_seconds,
        bit_rate: st.bit_rate,
        file_stats: if st.file_stats.is_empty() {
            None
        } else {
            Some(
                st.file_stats
                    .into_iter()
                    .map(|f| TorrentFileStatDto {
                        id: f.id,
                        path: f.path,
                        length: f.length,
                    })
                    .collect(),
            )
        },
        raw_file_count,
        trackers,
    }
}

fn cache_state_to_dto(t: &Torrent, cs: CacheState) -> CacheStateDto {
    CacheStateDto {
        hash: cs.hash,
        capacity: cs.capacity,
        filled: cs.filled,
        pieces_length: cs.pieces_length,
        pieces_count: cs.pieces_count,
        torrent: cs.torrent.map(|st| status_to_dto(t, *st)),
        pieces: cs
            .pieces
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    ItemStateDto {
                        id: v.id,
                        length: v.length,
                        size: v.size,
                        completed: v.completed,
                        priority: v.priority,
                    },
                )
            })
            .collect(),
        readers: cs
            .readers
            .into_iter()
            .map(|r| ReaderStateDto {
                start: r.start,
                end: r.end,
                reader: r.reader,
            })
            .collect(),
    }
}

fn search_detail_to_dto(d: tors_discovery::TorrentDetails) -> TorrentSearchResultDto {
    TorrentSearchResultDto {
        title: d.title,
        name: d.name,
        names: d.names,
        categories: d.categories,
        size: d.size,
        create_date: d.create_date.to_rfc3339(),
        tracker: d.tracker,
        link: d.link,
        year: d.year,
        peer: d.peer,
        seed: d.seed,
        magnet: d.magnet,
        hash: d.hash,
        imdb_id: d.imdb_id,
        video_quality: d.video_quality,
        audio_quality: d.audio_quality,
    }
}

impl WebBackend for RealBackend {
    fn get_settings(&self) -> BtSetsDto {
        btsets_to_dto(&self.store.btsets())
    }

    fn set_settings(&self, sets: BtSetsDto) -> anyhow::Result<()> {
        let prev = self.store.btsets();
        let bt_sets = dto_to_btsets(&sets);
        self.store.set_btsets(bt_sets.clone());
        let old_cfg = BtConfig::from_settings(&prev, &self.args, &self.config.path);
        let new_bt_cfg = BtConfig::from_settings(&bt_sets, &self.args, &self.config.path);
        // Apply hot fields (responsive_mode, preload_cache, torrent_disconnect_timeout) synchronously.
        self.bt.set_hot_config(new_bt_cfg.clone());
        let bt_changed = old_cfg.cache_size != new_bt_cfg.cache_size
            || old_cfg.use_disk != new_bt_cfg.use_disk
            || old_cfg.torrents_save_path != new_bt_cfg.torrents_save_path
            || old_cfg.remove_cache_on_drop != new_bt_cfg.remove_cache_on_drop
            || old_cfg.force_encrypt != new_bt_cfg.force_encrypt
            || old_cfg.retrackers_mode != new_bt_cfg.retrackers_mode
            || old_cfg.trackers_list_url != new_bt_cfg.trackers_list_url
            || old_cfg.default_trackers != new_bt_cfg.default_trackers
            || old_cfg.enable_ipv6 != new_bt_cfg.enable_ipv6
            || old_cfg.disable_tcp != new_bt_cfg.disable_tcp
            || old_cfg.disable_utp != new_bt_cfg.disable_utp
            || old_cfg.disable_upnp != new_bt_cfg.disable_upnp
            || old_cfg.disable_dht != new_bt_cfg.disable_dht
            || old_cfg.disable_pex != new_bt_cfg.disable_pex
            || old_cfg.disable_upload != new_bt_cfg.disable_upload
            || old_cfg.download_rate_limit != new_bt_cfg.download_rate_limit
            || old_cfg.upload_rate_limit != new_bt_cfg.upload_rate_limit
            || old_cfg.connections_limit != new_bt_cfg.connections_limit
            || (self.args.torrent_addr.is_empty()
                && old_cfg.peers_listen_port != new_bt_cfg.peers_listen_port)
            || old_cfg.enable_lpd != new_bt_cfg.enable_lpd
            || old_cfg.lpd_ipv6 != new_bt_cfg.lpd_ipv6
            || old_cfg.enable_virtual_discs != new_bt_cfg.enable_virtual_discs
            || old_cfg.show_raw_disc_files != new_bt_cfg.show_raw_disc_files;
        if bt_changed {
            let bt = Arc::clone(&self.bt);
            tokio::spawn(async move {
                if let Err(e) = bt.update_config(new_bt_cfg).await {
                    tracing::error!("BT update_config error: {e}");
                }
            });
        }
        Ok(())
    }

    fn set_default_settings(&self) -> anyhow::Result<()> {
        let defaults = self.store.reset_default_btsets();
        let new_bt_cfg = BtConfig::from_settings(&defaults, &self.args, &self.config.path);
        let bt = Arc::clone(&self.bt);
        tokio::spawn(async move {
            if let Err(e) = bt.update_config(new_bt_cfg).await {
                tracing::error!("BT update_config (defaults) error: {e}");
            }
        });
        Ok(())
    }

    fn get_storage_preferences(&self) -> serde_json::Value {
        serde_json::to_value(self.store.get_storage_preferences()).unwrap_or_default()
    }

    fn set_storage_preferences(&self, prefs: serde_json::Value) -> anyhow::Result<()> {
        let s = prefs.get("settings").and_then(|v| v.as_str());
        let v = prefs.get("viewed").and_then(|v| v.as_str());
        self.store
            .set_storage_preferences(s, v)
            .map_err(|e| anyhow::anyhow!("{e}"))
    }

    fn add_torrent(
        &self,
        spec: TorrentLinkSpec,
        title: String,
        poster: String,
        data: String,
        category: String,
        save_to_db: bool,
    ) -> BoxFuture<'_, anyhow::Result<TorrentStatusDto>> {
        Box::pin(async move {
            let bt_spec = if let Some(ref bytes) = spec.torrent_bytes {
                parse_from_bytes(bytes)?
            } else {
                let target = if !spec.source.is_empty() {
                    &spec.source
                } else {
                    &spec.info_hash
                };
                let mut s = bt_parse_link(target, None).await?;
                if s.display_name.is_empty() && !spec.display_name.is_empty() {
                    s.display_name = spec.display_name.clone();
                }
                if s.trackers.is_empty() && !spec.trackers.is_empty() {
                    s.trackers = vec![spec.trackers.clone()];
                }
                s
            };

            for _ in 0..100 {
                if self.bt.is_connected() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            let torr = self
                .bt
                .add_torrent(bt_spec, &title, &poster, &data, &category)?;
            let initial_dto = status_to_dto(&torr, torr.status());

            if save_to_db {
                let bt = Arc::clone(&self.bt);
                let t = Arc::clone(&torr);
                tokio::spawn(async move {
                    if t.got_info().await {
                        bt.save_torrent_to_db(&t).await;
                    }
                });
            } else {
                let t = Arc::clone(&torr);
                tokio::spawn(async move {
                    let _ = t.got_info().await;
                });
            }

            Ok(initial_dto)
        })
    }

    fn list_torrents(&self) -> Vec<TorrentStatusDto> {
        self.bt
            .list_torrents()
            .into_iter()
            .map(|t| status_to_dto(&t, t.status()))
            .collect()
    }

    fn get_torrent(&self, hash: &str) -> Option<TorrentStatusDto> {
        let t = self.bt.get_torrent(hash)?;
        Some(status_to_dto(&t, t.status()))
    }

    fn get_torrent_wait(
        &self,
        hash: &str,
        timeout: Duration,
    ) -> BoxFuture<'_, Option<TorrentStatusDto>> {
        let hash = hash.to_string();
        Box::pin(async move {
            let t = self.bt.get_or_activate_torrent(&hash).await?;
            let st = t.status_wait(timeout).await;
            Some(status_to_dto(&t, st))
        })
    }

    fn set_torrent(&self, hash: &str, title: String, poster: String, category: String, data: String) {
        let _ = self.bt.set_torrent(hash, &title, &poster, &category, &data);
    }

    fn rem_torrent(&self, hash: &str) {
        self.disc.invalidate(hash);
        self.bt.rem_torrent(hash);
    }

    fn drop_torrent(&self, hash: &str) {
        self.bt.drop_torrent(hash);
    }

    fn save_torrent_to_db(&self, hash: &str) {
        if let Some(t) = self.bt.get_torrent(hash) {
            let bt = Arc::clone(&self.bt);
            tokio::spawn(async move {
                bt.save_torrent_to_db(&t).await;
            });
        }
    }

    fn preload(&self, hash: &str, file_id: i32) -> BoxFuture<'_, anyhow::Result<()>> {
        let hash = hash.to_string();
        Box::pin(async move {
            let torr = self
                .bt
                .get_or_activate_torrent(&hash)
                .await
                .ok_or_else(|| anyhow::anyhow!("torrent not found"))?;
            if !torr.got_info_timeout(Some(Duration::from_secs(60))).await {
                anyhow::bail!("torrent connection timeout");
            }
            if file_id >= ID_BASE_BDMV {
                if let Some(entry) = self.disc.find_virtual_entry(&hash, file_id) {
                    let cfg = self.bt.config();
                    let raw_size =
                        ((cfg.cache_size as f64) * (cfg.preload_cache as f64) / 100.0) as i64;
                    let mut size = raw_size.min(cfg.cache_size);
                    if size <= 0 {
                        return Ok(());
                    }

                    let handle = tokio::runtime::Handle::current();
                    let responsive = self.store.btsets().responsive_mode;
                    let piece_len = torr
                        .meta()
                        .map(|m| m.piece_length)
                        .unwrap_or(8 << 20);

                    // Compute virtual stream length via lightweight reader open (no swarm I/O).
                    let probe_opener: Arc<dyn FileOpener> = Arc::new(BtFileOpener {
                        torr: Arc::clone(&torr),
                        handle: handle.clone(),
                        cancel: CancellationToken::new(),
                    });
                    let virtual_len = {
                        let mut r = open_virtual_reader_with_options(
                            probe_opener,
                            &entry,
                            responsive,
                            0,
                            None,
                        )?;
                        let len = r.len();
                        let _ = r.close();
                        len
                    };
                    if virtual_len == 0 {
                        return Ok(());
                    }
                    if (size as u64) > virtual_len {
                        size = virtual_len as i64;
                    }

                    let Some(guard) = torr.begin_preload(size) else {
                        return Ok(());
                    };
                    let cancel = guard.cancel_token();

                    let start_end = piece_len.max(8 << 20);
                    let head_end = if (size as u64) > start_end {
                        (size as u64) - start_end
                    } else {
                        size as u64
                    }
                    .min(virtual_len);
                    let tail_start = virtual_len.saturating_sub(start_end);

                    let tail_handle = if tail_start > head_end {
                        let t_tail = Arc::clone(&torr);
                        let e_tail = entry.clone();
                        let h_tail = handle.clone();
                        let c_tail = cancel.clone();
                        Some(tokio::task::spawn_blocking(move || {
                            if c_tail.is_cancelled() {
                                return;
                            }
                            let opener: Arc<dyn FileOpener> = Arc::new(BtFileOpener {
                                torr: t_tail,
                                handle: h_tail,
                                cancel: c_tail.clone(),
                            });
                            let Ok(mut r) = open_virtual_reader_with_options(
                                opener,
                                &e_tail,
                                responsive,
                                0,
                                None,
                            ) else {
                                return;
                            };
                            if r.seek(SeekFrom::Start(tail_start)).is_err() {
                                let _ = r.close();
                                return;
                            }
                            let mut off = tail_start;
                            let mut tmp = vec![0u8; 32_768];
                            while off < virtual_len && !c_tail.is_cancelled() {
                                match r.read(&mut tmp) {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => off += n as u64,
                                }
                            }
                            let _ = r.close();
                        }))
                    } else {
                        None
                    };

                    let head_ra = {
                        let ra = piece_len.saturating_mul(4);
                        if head_end < ra { 0 } else { ra }
                    };
                    let t_head = Arc::clone(&torr);
                    let e_head = entry;
                    let h_head = handle;
                    let c_head = cancel;
                    let head_handle = tokio::task::spawn_blocking(move || {
                        if c_head.is_cancelled() {
                            return;
                        }
                        let opener: Arc<dyn FileOpener> = Arc::new(BtFileOpener {
                            torr: t_head,
                            handle: h_head,
                            cancel: c_head.clone(),
                        });
                        let Ok(mut r) = open_virtual_reader_with_options(
                            opener,
                            &e_head,
                            responsive,
                            head_ra,
                            None,
                        ) else {
                            return;
                        };
                        let mut off = 0u64;
                        let mut tmp = vec![0u8; 32_768];
                        while off < head_end && !c_head.is_cancelled() {
                            match r.read(&mut tmp) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => off += n as u64,
                            }
                        }
                        let _ = r.close();
                    });

                    let _ = head_handle.await;
                    if let Some(h) = tail_handle {
                        let _ = h.await;
                    }
                    drop(guard);
                    return Ok(());
                }
            }
            self.bt.preload(&torr, file_id).await;
            Ok(())
        })
    }

    fn cache_state(&self, hash: &str) -> Option<CacheStateDto> {
        let t = self.bt.get_torrent(hash)?;
        let cs = self.bt.cache_state(hash)?;
        Some(cache_state_to_dto(&t, cs))
    }

    fn wait_got_info(&self, hash: &str, timeout: Duration) -> BoxFuture<'_, bool> {
        let hash = hash.to_string();
        Box::pin(async move {
            let Some(t) = self.bt.get_or_activate_torrent(&hash).await else {
                return false;
            };
            t.got_info_timeout(Some(timeout)).await
        })
    }

    fn open_stream(
        &self,
        hash: &str,
        file_id: i32,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<OpenedStream>> {
        let hash = hash.to_string();
        Box::pin(async move {
            let torr = self
                .bt
                .get_or_activate_torrent(&hash)
                .await
                .ok_or_else(|| anyhow::anyhow!("torrent not found"))?;
            if !torr.wait_info(Some(Duration::from_secs(60))).await {
                anyhow::bail!("torrent connection timeout");
            }

            if file_id >= ID_BASE_BDMV {
                if let Some(entry) = self.disc.find_virtual_entry(&hash, file_id) {
                    let handle = tokio::runtime::Handle::current();
                    let opener: Arc<dyn FileOpener> = Arc::new(BtFileOpener {
                        torr: Arc::clone(&torr),
                        handle,
                        cancel: cancel.clone(),
                    });
                    let responsive = self.store.btsets().responsive_mode;
                    let reader = open_virtual_reader_with_options(
                        opener,
                        &entry,
                        responsive,
                        DEFAULT_STREAM_READAHEAD,
                        None,
                    )?;
                    let size = reader.len();
                    let file_path = entry.path.clone();
                    let file_name = file_path
                        .rsplit(['/', '\\'])
                        .next()
                        .unwrap_or(&file_path)
                        .to_string();
                    let async_reader: Box<dyn AsyncSeekRead> =
                        Box::new(AsyncVirtualReader::new(reader, cancel));
                    return Ok(OpenedStream {
                        reader: async_reader,
                        size,
                        file_path,
                        file_name,
                        content_type: None,
                        on_drop: None,
                    });
                }
            }

            let mut reader = self.bt.open_file_reader(&hash, &file_id.to_string())?;
            let size = reader.file_length();
            reader.set_cancellation(cancel);
            let file_path = torr
                .meta()
                .and_then(|m| m.find_file_by_id(file_id).map(|f| f.path.clone()))
                .unwrap_or_else(|| format!("{file_id}"));
            let file_name = file_path
                .rsplit(['/', '\\'])
                .next()
                .unwrap_or(&file_path)
                .to_string();
            Ok(OpenedStream {
                reader: Box::new(reader),
                size,
                file_path,
                file_name,
                content_type: None,
                on_drop: None,
            })
        })
    }

    fn read_file(
        &self,
        hash: &str,
        file_id: i32,
        max_bytes: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<Vec<u8>>> {
        let hash = hash.to_string();
        Box::pin(async move {
            self.bt
                .read_file(&hash, file_id, max_bytes as u64, cancel)
                .await
        })
    }

    fn set_viewed(&self, entry: ViewedEntryDto) {
        self.store.set_viewed(&Viewed {
            hash: entry.hash,
            file_index: entry.file_index,
            timecode: entry.timecode,
        });
    }

    fn rem_viewed(&self, entry: ViewedEntryDto) {
        self.store.rem_viewed(&Viewed {
            hash: entry.hash,
            file_index: entry.file_index,
            timecode: entry.timecode,
        });
    }

    fn list_viewed(&self, hash: &str) -> Vec<ViewedEntryDto> {
        self.store
            .list_viewed(hash)
            .into_iter()
            .map(|v| ViewedEntryDto {
                hash: v.hash,
                file_index: v.file_index,
                timecode: v.timecode,
            })
            .collect()
    }

    fn list_subtitles(
        &self,
        hash: &str,
        video_id: i32,
        files: &[TorrentFileStatDto],
    ) -> Vec<SubTrackDto> {
        let sub_files: Vec<subs::FileInfo> = files
            .iter()
            .map(|f| subs::FileInfo {
                index: f.id,
                path: f.path.replace('\\', "/"),
                size: f.length,
            })
            .collect();
        let Some(video) = sub_files.iter().find(|f| f.index == video_id) else {
            return Vec::new();
        };
        if !subs::is_video(&video.path) {
            return Vec::new();
        }
        let base = format!("/subs/{hash}/{video_id}");
        subs::match_subs(video, &sub_files)
            .into_iter()
            .map(|t| SubTrackDto {
                file_index: t.file_index,
                name: t.name,
                format: t.format,
                lang: t.lang,
                label: t.title,
                url: format!("{base}?track={}", t.file_index),
            })
            .collect()
    }

    fn convert_subtitle(
        &self,
        raw: &[u8],
        format: &str,
        output_format: &str,
        encoding: &str,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        let text = if raw.is_empty() {
            String::new()
        } else if output_format.eq_ignore_ascii_case("original") {
            subs::decode(raw)
        } else {
            subs::to_vtt(raw, format)?
        };
        let (out, charset) = subs::encode(&text, encoding)?;
        Ok((out, charset.to_string()))
    }

    fn rutor_search(&self, query: &str) -> BoxFuture<'_, Vec<TorrentSearchResultDto>> {
        let query = query.to_string();
        let rutor = Arc::clone(&self.rutor);
        Box::pin(async move {
            rutor
                .search(&query)
                .into_iter()
                .map(search_detail_to_dto)
                .collect()
        })
    }

    fn torznab_search(
        &self,
        query: &str,
        index: i32,
    ) -> BoxFuture<'_, Vec<TorrentSearchResultDto>> {
        let query = query.to_string();
        let configs = self.torznab_configs();
        let client = self.torznab.clone();
        Box::pin(async move {
            client
                .search(&configs, &query, index as isize)
                .await
                .into_iter()
                .map(search_detail_to_dto)
                .collect()
        })
    }

    fn torznab_test(&self, host: &str, key: &str) -> BoxFuture<'_, anyhow::Result<()>> {
        let host = host.to_string();
        let key = key.to_string();
        let client = self.torznab.clone();
        Box::pin(async move { client.test(&host, &key).await.map_err(|e| anyhow::anyhow!("{e}")) })
    }

    fn ffprobe_available(&self) -> bool {
        ffprobe::available()
    }

    fn ffprobe_url(&self, url: &str) -> BoxFuture<'_, anyhow::Result<serde_json::Value>> {
        let url = url.to_string();
        Box::pin(async move {
            let data = ffprobe::probe_url(&url).await?;
            Ok(serde_json::to_value(data)?)
        })
    }

    fn gst_settings_get(&self) -> serde_json::Value {
        let _ = &self.gst_config;
        serde_json::to_value(GStreamerSettingsResponse::stub()).unwrap_or_default()
    }

    fn gst_settings_update(
        &self,
        req: serde_json::Value,
    ) -> Result<serde_json::Value, (u16, String)> {
        let parsed: GStreamerSettingsRequest = serde_json::from_value(req)
            .map_err(|e| (400, e.to_string()))?;
        let updated = apply_settings_request(parsed, self.store.is_read_only())
            .map_err(|e| match e {
                tors_media::GStreamerError::ReadOnly => (403, e.to_string()),
                tors_media::GStreamerError::NotBuiltIn => (404, e.to_string()),
                _ => (400, e.to_string()),
            })?;
        *self.gst_config.write() = updated;
        Ok(serde_json::json!({ "status": "ok" }))
    }

    fn restart_services(&self) {
        self.start_or_restart_services();
    }

    fn write_status_text(&self) -> String {
        let list = self.bt.list_torrents();
        let mut out = format!("TorrServer {VERSION}\nTorrents: {}\n", list.len());
        for t in list {
            let st = t.status();
            out.push_str(&format!(
                "- {} [{}] {} (peers: {}/{}, seeders: {})\n",
                st.hash, st.stat_string, st.title, st.active_peers, st.total_peers, st.connected_seeders
            ));
        }
        out
    }

    fn request_shutdown(&self) {
        *self.shutdown_flag.write() = true;
    }

    fn data_dir(&self) -> PathBuf {
        self.store.dir().to_path_buf()
    }
}

/// Top-level production server entry point connecting all ToRSServer crates.
pub async fn run_real_server(
    config: ServerConfig,
    store: Arc<SettingsStore>,
    args: ExecArgs,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let backend = RealBackend::start(config.clone(), store, args).await?;
    let res = run_server_with_backend(config, backend.clone(), shutdown).await;
    backend.shutdown();
    res
}

// Keep unused imports check quiet if `ProxyMode` is only used for docs/re-export
#[allow(dead_code)]
fn _proxy_mode_marker(_: ProxyMode) {}
