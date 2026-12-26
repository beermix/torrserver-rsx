//! Active `Torrent` lifecycle: metadata resolution (`wait_info`/`got_info`),
//! tracker/DHT/PEX/LPD peer management, streaming readers, preload, read_file,
//! status (`status()` 0ms and `status_wait(timeout)`), and expiration watchdog.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::SeekFrom;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use futures::StreamExt;
use librqbit_dht::Dht;
use librqbit_peer_protocol::Handshake;
use librqbit_utp::UtpSocketUdp;
use parking_lot::{Mutex, RwLock};
use tokio::io::AsyncReadExt;
use tokio::sync::{Notify, Semaphore, broadcast, mpsc};
use tokio_util::sync::CancellationToken;

use crate::cache::{Cache, CacheStorage, PieceRange, TorrReader};
use crate::config::{BtConfig, DiscResolver};
use crate::engine::lpd::LpdService;
use crate::engine::peer::{PeerContext, PeerStream, run_peer_session};
use crate::engine::proxy::dial_peer_tcp;
use crate::engine::scheduler::{MetadataAssembler, PieceScheduler, TorrentStats};
use crate::engine::tracker::{AnnounceEvent, AnnounceParams, TrackerClient};
use crate::link::{InfoHash, TorrentFileInfo, TorrentMetaInfo, TorrentSpec};
use crate::state::{CacheState, TorrentFileStat, TorrentStat, TorrentStatus};
use crate::torrshash::{self, Tag, TorrsHash};
use crate::utils::{IpBlocklist, TokenBucket};

/// Global monotonic counter distinguishing active `Torrent` instances for safe `DashMap` removal.
static NEXT_TORRENT_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Shared runtime services owned by `BtServer` and passed into each `Torrent`.
pub(crate) struct EngineShared {
    pub config: BtConfig,
    pub peer_id: [u8; 20],
    pub listen_port: u16,
    pub storage: Arc<CacheStorage>,
    pub blocklist: Arc<IpBlocklist>,
    pub tracker_client: Arc<TrackerClient>,
    pub total_half_open: Arc<Semaphore>,
    pub dl_limiter: Option<Arc<TokenBucket>>,
    pub ul_limiter: Option<Arc<TokenBucket>>,
    pub dht: Option<Dht>,
    pub utp: Option<Arc<UtpSocketUdp>>,
    pub lpd: Option<Arc<LpdService>>,
    pub disc_resolver: Option<Arc<dyn DiscResolver>>,
    pub responsive_mode: AtomicBool,
    pub disconnect_timeout_secs: AtomicI32,
    pub on_remove: Arc<dyn Fn(InfoHash, u64) + Send + Sync>,
}

struct MutableMeta {
    title: String,
    category: String,
    poster: String,
    data: String,
    stat: TorrentStat,
    timestamp: i64,
    size: i64,
    download_speed: f64,
    upload_speed: f64,
    last_speed_time: Instant,
    last_bytes_read: i64,
    last_bytes_written: i64,
    preload_size: i64,
    preloaded_bytes: i64,
    duration_seconds: f64,
    bit_rate: String,
    expired_at: Instant,
}

/// Grace window kept after a player finishes reading the current episode to EOF (e.g. Vimu
/// buffering the final 1-2 minutes locally on TV) while the next episode is already cached.
const NEXT_EPISODE_EOF_GRACE_SECS: u64 = 180;

struct NextPrefetchState {
    source_file_id: i32,
    target_file_id: i32,
    target_budget: Arc<AtomicU64>,
    applied_budget: u64,
    wake: Arc<Notify>,
    cancel: CancellationToken,
}

/// Splits a dynamic next-episode RAM budget into `(head_end, tail_start, tail_end)`.
/// Once `total_budget` exceeds the tail index window (`max(piece_length, 8 MiB)`),
/// the tail index is reserved first and the remaining budget grows the head sequentially.
fn compute_next_episode_window(
    total_budget: u64,
    next_file_len: u64,
    piece_length: u64,
) -> (u64, u64, u64) {
    if next_file_len == 0 || total_budget == 0 {
        return (0, next_file_len, next_file_len);
    }
    let tail_window = piece_length.max(8 << 20);
    if next_file_len > tail_window && total_budget > tail_window {
        let tail_start = next_file_len - tail_window;
        let head_end = (total_budget - tail_window).min(tail_start);
        (head_end, tail_start, next_file_len)
    } else {
        let head_end = total_budget.min(next_file_len);
        (head_end, next_file_len, next_file_len)
    }
}

fn build_prefetch_protected_ranges(
    next_file: &TorrentFileInfo,
    head_end: u64,
    tail_start: u64,
    tail_end: u64,
    plen: u64,
) -> Vec<PieceRange> {
    if plen == 0 || next_file.length == 0 {
        return Vec::new();
    }
    let mut protected = Vec::new();
    if head_end > 0 {
        let p_start = (next_file.offset / plen) as usize;
        let p_end = (next_file.offset.saturating_add(head_end - 1) / plen) as usize;
        protected.push(PieceRange {
            start: p_start,
            end: p_end,
            file_offset: next_file.offset,
            file_length: next_file.length,
        });
    }
    if tail_start > head_end && tail_end > tail_start {
        let p_start = (next_file.offset.saturating_add(tail_start) / plen) as usize;
        let p_end = (next_file.offset.saturating_add(tail_end - 1) / plen) as usize;
        protected.push(PieceRange {
            start: p_start,
            end: p_end,
            file_offset: next_file.offset,
            file_length: next_file.length,
        });
    }
    protected
}

/// An active or DB-backed torrent managed by `BtServer`.
pub struct Torrent {
    instance_id: u64,
    info_hash: InfoHash,
    spec: RwLock<TorrentSpec>,
    fields: Mutex<MutableMeta>,
    meta: RwLock<Option<Arc<TorrentMetaInfo>>>,
    cache: RwLock<Option<Arc<Cache>>>,
    scheduler: RwLock<Option<Arc<PieceScheduler>>>,
    stats: Arc<TorrentStats>,
    metadata_assembler: Arc<MetadataAssembler>,
    got_info_notify: Arc<Notify>,
    closed: CancellationToken,
    peer_tx: mpsc::UnboundedSender<SocketAddr>,
    have_tx: broadcast::Sender<u32>,
    half_open_sem: Arc<Semaphore>,
    next_peer_id: AtomicU64,
    active_conns: Arc<Mutex<HashSet<SocketAddr>>>,
    banned_ips: Arc<Mutex<HashMap<IpAddr, Instant>>>,
    next_prefetch: Mutex<Option<NextPrefetchState>>,
    shared: Option<Arc<EngineShared>>,
}

impl Torrent {
    /// Creates an inactive DB-only `Torrent` snapshot (`TorrentStat::TorrentInDb`).
    pub fn from_db_record(record: &crate::config::TorrentDbRecord) -> Arc<Self> {
        let (peer_tx, _rx) = mpsc::unbounded_channel();
        let (have_tx, _) = broadcast::channel(64);
        Arc::new(Self {
            instance_id: NEXT_TORRENT_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            info_hash: record.info_hash,
            spec: RwLock::new(record.to_spec()),
            fields: Mutex::new(MutableMeta {
                title: record.title.clone(),
                category: record.category.clone(),
                poster: record.poster.clone(),
                data: record.data.clone(),
                stat: TorrentStat::TorrentInDb,
                timestamp: record.timestamp,
                size: record.size,
                download_speed: 0.0,
                upload_speed: 0.0,
                last_speed_time: Instant::now(),
                last_bytes_read: 0,
                last_bytes_written: 0,
                preload_size: 0,
                preloaded_bytes: 0,
                duration_seconds: 0.0,
                bit_rate: String::new(),
                expired_at: Instant::now() + Duration::from_secs(60),
            }),
            meta: RwLock::new(None),
            cache: RwLock::new(None),
            scheduler: RwLock::new(None),
            stats: Arc::new(TorrentStats::default()),
            metadata_assembler: Arc::new(MetadataAssembler::new(record.info_hash)),
            got_info_notify: Arc::new(Notify::new()),
            closed: CancellationToken::new(),
            peer_tx,
            have_tx,
            half_open_sem: Arc::new(Semaphore::new(1)),
            next_peer_id: AtomicU64::new(1),
            active_conns: Arc::new(Mutex::new(HashSet::new())),
            banned_ips: Arc::new(Mutex::new(HashMap::new())),
            next_prefetch: Mutex::new(None),
            shared: None,
        })
    }

    /// Creates and starts an active `Torrent` attached to `EngineShared`.
    pub(crate) fn start(spec: TorrentSpec, shared: Arc<EngineShared>) -> Result<Arc<Self>> {
        let info_hash = spec.info_hash;
        let timeout_secs = shared.config.torrent_disconnect_timeout.clamp(1, 60) as u64;
        let (peer_tx, peer_rx) = mpsc::unbounded_channel();
        let (have_tx, _) = broadcast::channel(256);

        let initial_peers = spec.peer_addrs.clone();
        let initial_info = spec.info_bytes.clone();
        let display_name = spec.display_name.clone();

        let torr = Arc::new(Self {
            instance_id: NEXT_TORRENT_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            info_hash,
            spec: RwLock::new(spec),
            fields: Mutex::new(MutableMeta {
                title: display_name,
                category: String::new(),
                poster: String::new(),
                data: String::new(),
                stat: TorrentStat::TorrentAdded,
                timestamp: now_unix(),
                size: 0,
                download_speed: 0.0,
                upload_speed: 0.0,
                last_speed_time: Instant::now(),
                last_bytes_read: 0,
                last_bytes_written: 0,
                preload_size: 0,
                preloaded_bytes: 0,
                duration_seconds: 0.0,
                bit_rate: String::new(),
                expired_at: Instant::now() + Duration::from_secs(timeout_secs),
            }),
            meta: RwLock::new(None),
            cache: RwLock::new(None),
            scheduler: RwLock::new(None),
            stats: Arc::new(TorrentStats::default()),
            metadata_assembler: Arc::new(MetadataAssembler::new(info_hash)),
            got_info_notify: Arc::new(Notify::new()),
            closed: CancellationToken::new(),
            peer_tx,
            have_tx,
            half_open_sem: Arc::new(Semaphore::new(
                shared.config.half_open_conns_per_torrent.max(1),
            )),
            next_peer_id: AtomicU64::new(1),
            active_conns: Arc::new(Mutex::new(HashSet::new())),
            banned_ips: Arc::new(Mutex::new(HashMap::new())),
            next_prefetch: Mutex::new(None),
            shared: Some(Arc::clone(&shared)),
        });

        // If `info_bytes` was already provided (.torrent file or DB cache), initialize metadata immediately.
        if let Some(info_bytes) = initial_info {
            torr.apply_metadata(info_bytes);
        }

        // Spawn peer dialer, tracker announcer, DHT lookup, LPD announcer, and watchdog loops.
        torr.spawn_peer_dialer(peer_rx);
        torr.spawn_trackers();
        torr.spawn_dht();
        torr.spawn_lpd();
        torr.spawn_watchdog();

        if !initial_peers.is_empty() {
            torr.add_peers(initial_peers);
        }

        Ok(torr)
    }

    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub fn hash(&self) -> InfoHash {
        self.info_hash
    }

    pub fn spec(&self) -> TorrentSpec {
        self.spec.read().clone()
    }

    pub fn stat(&self) -> TorrentStat {
        self.fields.lock().stat
    }

    pub fn is_closed(&self) -> bool {
        self.closed.is_cancelled() || self.fields.lock().stat == TorrentStat::TorrentClosed
    }

    pub fn meta(&self) -> Option<Arc<TorrentMetaInfo>> {
        self.meta.read().clone()
    }

    pub fn cache(&self) -> Option<Arc<Cache>> {
        self.cache.read().clone()
    }

    pub fn length(&self) -> i64 {
        if let Some(m) = self.meta.read().as_ref() {
            m.total_length as i64
        } else {
            self.fields.lock().size
        }
    }

    pub fn title(&self) -> String {
        self.fields.lock().title.clone()
    }

    pub fn set_metadata_fields(
        &self,
        title: Option<String>,
        poster: Option<String>,
        category: Option<String>,
        data: Option<String>,
    ) {
        let mut f = self.fields.lock();
        if let Some(t) = title {
            f.title = t;
        }
        if let Some(p) = poster {
            f.poster = p;
        }
        if let Some(c) = category {
            f.category = c;
        }
        if let Some(d) = data {
            f.data = d;
        }
    }

    pub fn set_timestamp(&self, ts: i64) {
        self.fields.lock().timestamp = ts;
    }

    pub fn set_size(&self, size: i64) {
        self.fields.lock().size = size;
    }

    pub fn add_expired_time(&self, duration: Duration) {
        let candidate = Instant::now() + duration;
        let mut f = self.fields.lock();
        if f.expired_at < candidate {
            f.expired_at = candidate;
        }
    }

    /// Injects discovered peers into the dialer queue.
    pub fn add_peers(&self, peers: impl IntoIterator<Item = SocketAddr>) {
        if self.is_closed() {
            return;
        }
        for addr in peers {
            if let Some(ref shared) = self.shared {
                if !shared.config.enable_ipv6 && addr.is_ipv6() {
                    continue;
                }
                if shared.blocklist.is_blocked(addr.ip()) {
                    continue;
                }
            }
            let _ = self.peer_tx.send(addr);
        }
    }

    pub fn ban_ip(&self, ip: IpAddr, dur: Duration) {
        self.banned_ips.lock().insert(ip, Instant::now() + dur);
    }

    pub fn is_ip_banned(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let mut guard = self.banned_ips.lock();
        if let Some(&until) = guard.get(&ip) {
            if until > now {
                return true;
            }
            guard.remove(&ip);
        }
        false
    }

    /// Accepts an already-handshaken incoming peer stream from `BtServer`.
    pub(crate) fn handle_incoming_peer(
        self: &Arc<Self>,
        stream: PeerStream,
        remote_addr: SocketAddr,
        peer_hs: Handshake,
    ) {
        if self.is_closed() || self.is_ip_banned(remote_addr.ip()) {
            return;
        }
        let Some(ref shared) = self.shared else {
            return;
        };
        if self.stats.active_peers.load(Ordering::Relaxed) as usize
            >= shared.config.connections_limit
        {
            return;
        }
        let peer_ctx = self.make_peer_context(shared);
        let active_conns = Arc::clone(&self.active_conns);
        active_conns.lock().insert(remote_addr);
        tokio::spawn(async move {
            let _ = run_peer_session(stream, remote_addr, Some(peer_hs), peer_ctx).await;
            active_conns.lock().remove(&remote_addr);
        });
    }

    /// Applies resolved bencoded `info` bytes, initializing `TorrentMetaInfo`, `Cache`, and `PieceScheduler`.
    pub(crate) fn apply_metadata(self: &Arc<Self>, info_bytes: Vec<u8>) {
        if self.meta.read().is_some() || self.is_closed() {
            return;
        }
        let Ok(parsed) = TorrentMetaInfo::from_info_bytes(info_bytes.clone(), Some(self.info_hash))
        else {
            return;
        };
        let parsed = Arc::new(parsed);

        {
            let mut spec = self.spec.write();
            if spec.info_bytes.is_none() {
                spec.info_bytes = Some(info_bytes);
            }
            if spec.display_name.is_empty() {
                spec.display_name = parsed.name.clone();
            }
        }
        {
            let mut f = self.fields.lock();
            if f.title.is_empty() {
                f.title = parsed.name.clone();
            }
            f.size = parsed.total_length as i64;
        }

        if let Some(ref shared) = self.shared {
            let cache = shared.storage.open_torrent(
                self.info_hash,
                parsed.piece_length,
                parsed.total_length,
                &shared.config,
            );
            let sched = PieceScheduler::new(
                Arc::clone(&parsed),
                Arc::clone(&cache),
                Arc::clone(&self.stats),
            );
            let weak_self = Arc::downgrade(self);
            sched.set_ban_hook(Arc::new(move |ip| {
                if let Some(t) = weak_self.upgrade() {
                    t.ban_ip(ip, Duration::from_secs(1800));
                }
            }));
            *self.cache.write() = Some(cache);
            *self.scheduler.write() = Some(sched);
        }

        *self.meta.write() = Some(parsed);
        self.got_info_notify.notify_waiters();
    }

    /// Waits up to `timeout` (or `60s + disconnect_timeout` if `None`) for torrent metadata.
    pub async fn wait_info(&self, timeout: Option<Duration>) -> bool {
        if self.meta.read().is_some() {
            return true;
        }
        if self.is_closed() || self.shared.is_none() {
            return false;
        }
        let dur = timeout.unwrap_or_else(|| {
            let extra = self
                .shared
                .as_ref()
                .map(|s| s.disconnect_timeout_secs.load(Ordering::Relaxed).max(0) as u64)
                .unwrap_or(30);
            Duration::from_secs(60 + extra)
        });

        let notified = self.got_info_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.meta.read().is_some() {
            return true;
        }

        tokio::select! {
            _ = &mut notified => self.meta.read().is_some(),
            _ = self.closed.cancelled() => false,
            _ = tokio::time::sleep(dur) => false,
        }
    }

    /// Mirrors Go `Torrent.GotInfo()`: transitions through `TorrentGettingInfo` -> `TorrentWorking`.
    pub async fn got_info(self: &Arc<Self>) -> bool {
        self.got_info_timeout(None).await
    }

    /// Transitions through `TorrentGettingInfo` -> `TorrentWorking` with an optional custom timeout.
    pub async fn got_info_timeout(self: &Arc<Self>, timeout: Option<Duration>) -> bool {
        let disconnect_secs = self
            .shared
            .as_ref()
            .map(|s| s.disconnect_timeout_secs.load(Ordering::Relaxed).max(1) as u64)
            .unwrap_or(30);

        {
            let mut f = self.fields.lock();
            match f.stat {
                TorrentStat::TorrentClosed => return false,
                TorrentStat::TorrentPreload => return true,
                TorrentStat::TorrentWorking if self.meta.read().is_some() => {
                    drop(f);
                    self.add_expired_time(Duration::from_secs(disconnect_secs));
                    return true;
                }
                _ => {
                    f.stat = TorrentStat::TorrentGettingInfo;
                }
            }
        }

        if self.wait_info(timeout).await {
            let is_closed = {
                let mut f = self.fields.lock();
                if f.stat == TorrentStat::TorrentGettingInfo {
                    f.stat = TorrentStat::TorrentWorking;
                }
                f.stat == TorrentStat::TorrentClosed
            };
            if is_closed {
                return false;
            }
            self.add_expired_time(Duration::from_secs(disconnect_secs));
            true
        } else {
            if timeout.is_none() {
                self.close();
            } else {
                let mut f = self.fields.lock();
                if f.stat == TorrentStat::TorrentGettingInfo {
                    f.stat = TorrentStat::TorrentAdded;
                }
            }
            false
        }
    }

    /// Returns 0ms non-blocking `TorrentStatus` (matching Go `Torrent.Status()`).
    pub fn status(&self) -> TorrentStatus {
        self.build_status(None)
    }

    /// Returns `TorrentStatus`, waiting up to `timeout` for virtual-disc resolution if enabled.
    /// During `TorrentPreload`, returns immediately so Lampa polling is never blocked.
    pub async fn status_wait(&self, timeout: Duration) -> TorrentStatus {
        if self.stat() == TorrentStat::TorrentPreload {
            return self.build_status(None);
        }
        let lookup = self.shared.as_ref().and_then(|shared| {
            if !shared.config.enable_virtual_discs {
                return None;
            }
            let resolver = shared.disc_resolver.clone()?;
            let meta = self.meta.read().clone()?;
            Some((resolver, meta, shared.config.show_raw_disc_files))
        });
        let resolved = if let Some((resolver, meta, show_raw)) = lookup {
            let raw_stats = raw_file_stats(&meta);
            let hash_hex = self.info_hash.to_hex();
            tokio::time::timeout(
                timeout,
                resolver.resolve_file_stats(&hash_hex, &raw_stats, show_raw),
            )
            .await
            .ok()
            .flatten()
        } else {
            None
        };
        self.build_status(resolved)
    }

    fn build_status(&self, override_file_stats: Option<Vec<TorrentFileStat>>) -> TorrentStatus {
        let f = self.fields.lock();
        let meta = self.meta.read().clone();
        let cache = self.cache.read().clone();
        let spec = self.spec.read().clone();

        let mut st = TorrentStatus {
            title: f.title.clone(),
            category: f.category.clone(),
            poster: f.poster.clone(),
            data: f.data.clone(),
            timestamp: f.timestamp,
            hash: self.info_hash.to_hex(),
            stat: f.stat,
            stat_string: f.stat.to_string(),
            torrent_size: f.size,
            preloaded_bytes: f.preloaded_bytes,
            preload_size: f.preload_size,
            download_speed: f.download_speed,
            upload_speed: f.upload_speed,
            duration_seconds: f.duration_seconds,
            bit_rate: f.bit_rate.clone(),
            ..Default::default()
        };
        drop(f);

        if self.shared.is_some() {
            st.total_peers = self.stats.total_peers.load(Ordering::Relaxed);
            st.pending_peers = self.stats.pending_peers.load(Ordering::Relaxed);
            st.active_peers = self.stats.active_peers.load(Ordering::Relaxed);
            st.connected_seeders = self.stats.connected_seeders.load(Ordering::Relaxed);
            st.half_open_peers = self.stats.half_open_peers.load(Ordering::Relaxed);
            st.bytes_written = self.stats.bytes_written.load(Ordering::Relaxed);
            st.bytes_written_data = self.stats.bytes_written_data.load(Ordering::Relaxed);
            st.bytes_read = self.stats.bytes_read.load(Ordering::Relaxed);
            st.bytes_read_data = self.stats.bytes_read_data.load(Ordering::Relaxed);
            st.bytes_read_useful_data = self.stats.bytes_read_useful_data.load(Ordering::Relaxed);
            st.chunks_written = self.stats.chunks_written.load(Ordering::Relaxed);
            st.chunks_read = self.stats.chunks_read.load(Ordering::Relaxed);
            st.chunks_read_useful = self.stats.chunks_read_useful.load(Ordering::Relaxed);
            st.chunks_read_wasted = self.stats.chunks_read_wasted.load(Ordering::Relaxed);
            st.pieces_dirtied_good = self.stats.pieces_dirtied_good.load(Ordering::Relaxed);
            st.pieces_dirtied_bad = self.stats.pieces_dirtied_bad.load(Ordering::Relaxed);
        }

        if let Some(ref c) = cache {
            st.loaded_size = c.bytes_completed();
        }

        if let Some(ref m) = meta {
            st.name = m.name.clone();
            st.torrent_size = m.total_length as i64;
            let raw = raw_file_stats(m);
            st.file_stats = if let Some(over) = override_file_stats {
                over
            } else if let Some(ref shared) = self.shared
                && shared.config.enable_virtual_discs
                && let Some(ref resolver) = shared.disc_resolver
            {
                resolver
                    .cached_file_stats(&st.hash, &raw, shared.config.show_raw_disc_files)
                    .unwrap_or(raw)
            } else {
                raw
            };

            let mut th = TorrsHash::new(&st.hash);
            th.add_field(Tag::Title, &st.title);
            th.add_field(Tag::Poster, &st.poster);
            th.add_field(Tag::Category, &st.category);
            th.add_field(Tag::Size, st.torrent_size.to_string());
            if let Some(first_tier) = spec.trackers.first() {
                for tr in first_tier {
                    th.add_field(Tag::Tracker, tr);
                }
            }
            if let Ok(token) = torrshash::pack(&th) {
                st.torrs_hash = token;
            }
        } else if let Some(ref info_bytes) = spec.info_bytes
            && let Ok(m) = TorrentMetaInfo::from_info_bytes(info_bytes.clone(), Some(self.info_hash))
        {
            // Match Go `api/m3u.go::statusFromSpec`: expose file_stats from cached info_bytes
            // for DB-only torrents (needed for `MergeAllM3U=true` without waking torrents).
            st.name = m.name.clone();
            if st.torrent_size == 0 {
                st.torrent_size = m.total_length as i64;
            }
            let raw = raw_file_stats(&m);
            st.file_stats = if let Some(over) = override_file_stats {
                over
            } else if let Some(ref shared) = self.shared
                && shared.config.enable_virtual_discs
                && let Some(ref resolver) = shared.disc_resolver
            {
                resolver
                    .cached_file_stats(&st.hash, &raw, shared.config.show_raw_disc_files)
                    .unwrap_or(raw)
            } else {
                raw
            };
        }

        st
    }

    pub fn cache_state(&self) -> Option<CacheState> {
        let cache = self.cache.read().clone()?;
        let mut cs = cache.get_state();
        cs.torrent = Some(Box::new(self.status()));
        Some(cs)
    }

    /// Opens a streaming `TorrReader` by 1-based `api_id` or file path.
    pub fn open_file_reader(self: &Arc<Self>, file_id_or_path: &str) -> Result<TorrReader> {
        if self.is_closed() {
            bail!("torrent is closed");
        }
        let meta = self
            .meta
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("torrent doesn't have info yet"))?;
        let file = if let Ok(id) = file_id_or_path.parse::<i32>() {
            meta.find_file_by_id(id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("file with id {id} not found"))?
        } else {
            meta.find_file_by_path(file_id_or_path)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("file {file_id_or_path:?} not found"))?
        };
        self.new_reader_for_file(&file)
    }

    pub fn new_reader_by_id(self: &Arc<Self>, file_id: i32) -> Result<TorrReader> {
        let meta = self
            .meta
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("torrent doesn't have info yet"))?;
        let file = meta
            .find_file_by_id(file_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("file with id {file_id} not found"))?;
        self.new_reader_for_file(&file)
    }

    pub fn new_reader_for_file(self: &Arc<Self>, file: &TorrentFileInfo) -> Result<TorrReader> {
        if self.is_closed() {
            bail!("torrent is closed");
        }
        let cache = self
            .cache
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("torrent cache unavailable"))?;
        let responsive = self
            .shared
            .as_ref()
            .map(|s| s.responsive_mode.load(Ordering::Relaxed))
            .unwrap_or(true);
        let timeout_secs = self
            .shared
            .as_ref()
            .map(|s| s.disconnect_timeout_secs.load(Ordering::Relaxed).max(1) as u64)
            .unwrap_or(30);
        let weak = Arc::downgrade(self);
        let file_id = file.api_id;
        let file_len = file.length;

        let mut reader = cache
            .new_reader(file.offset, file.length, responsive, None)
            .ok_or_else(|| anyhow::anyhow!("cannot create torrent reader"))?;
        reader.set_file_id(file_id);
        reader.set_readahead(16 << 20);
        reader.set_on_close_with_progress(Arc::new(move |final_off, bytes_read| {
            let Some(t) = weak.upgrade() else {
                return;
            };
            let min_read = (file_len / 20).min(1 << 20).max(1);
            let reached_eof = file_len > 0
                && final_off >= (file_len.saturating_mul(98)) / 100
                && bytes_read >= min_read;
            let cached_target = if reached_eof {
                t.next_prefetch
                    .lock()
                    .as_ref()
                    .filter(|st| st.source_file_id == file_id)
                    .map(|st| st.target_file_id)
            } else {
                None
            };
            if let Some(target_id) = cached_target {
                let grace = timeout_secs.max(NEXT_EPISODE_EOF_GRACE_SECS);
                t.add_expired_time(Duration::from_secs(grace));
                tracing::info!(
                    "Extending disconnect timeout to {}s after EOF of file {} (next episode {} cached)",
                    grace,
                    file_id,
                    target_id
                );
            } else {
                t.add_expired_time(Duration::from_secs(timeout_secs));
            }
        }));

        // Cancel/clear stale next-episode prefetch when switching to the target episode
        // or jumping to an unrelated playable media file (ignoring external subtitles/nfo/images).
        // Done after the new reader is registered so pieces stay protected across the switch.
        let is_media = crate::link::is_playable_media_path(&file.path);
        let cancel_old = {
            let mut pf = self.next_prefetch.lock();
            if let Some(st) = pf.as_ref()
                && (st.target_file_id == file_id || (st.source_file_id != file_id && is_media))
            {
                let old = pf.take();
                old.map(|o| o.cancel)
            } else {
                None
            }
        };
        if let Some(old_cancel) = cancel_old {
            old_cancel.cancel();
            cache.clear_prefetch_protected();
            // Reset any extended EOF grace back to normal disconnect timeout now that the user switched.
            let mut f = self.fields.lock();
            f.expired_at = Instant::now() + Duration::from_secs(timeout_secs);
        }
        Ok(reader)
    }

    /// Reads an entire small file (e.g. subtitles) with verified pieces (non-responsive),
    /// respecting `max_size` and `cancel` (1:1 port of Go `server/torr/readfile.go`).
    pub async fn read_file(
        self: &Arc<Self>,
        file_id: i32,
        max_size: u64,
        cancel: CancellationToken,
    ) -> Result<Vec<u8>> {
        if !self.got_info().await {
            bail!("torrent doesn't have info yet");
        }
        let meta = self
            .meta
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("torrent doesn't have info yet"))?;
        let file = meta
            .find_file_by_id(file_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("file with id {file_id} not found"))?;
        if file.length > max_size {
            bail!(
                "file too large: {} bytes (max {} bytes)",
                file.length,
                max_size
            );
        }

        let mut reader = self.new_reader_for_file(&file)?;
        // ReadFile MUST wait for verified complete pieces (not responsive).
        reader.set_responsive(false);
        reader.set_cancellation(cancel);

        let mut buf = vec![0u8; file.length as usize];
        reader
            .read_exact(&mut buf)
            .await
            .context("failed to read full torrent file")?;
        Ok(buf)
    }

    /// Enters `TorrentPreload` state for the lifetime of the returned guard.
    /// Keeps `expired_at` fresh every second and cancels readers / restores `TorrentWorking` on drop.
    pub fn begin_preload(self: &Arc<Self>, size: i64) -> Option<PreloadGuard> {
        if size <= 0 {
            return None;
        }
        let disconnect_secs = self
            .shared
            .as_ref()
            .map(|s| s.disconnect_timeout_secs.load(Ordering::Relaxed).clamp(1, 60) as u64)
            .unwrap_or(30);
        {
            let mut f = self.fields.lock();
            let has_meta = self.meta.read().is_some();
            if f.stat == TorrentStat::TorrentAdded && has_meta {
                f.stat = TorrentStat::TorrentWorking;
            }
            if f.stat != TorrentStat::TorrentWorking || !has_meta {
                return None;
            }
            f.preload_size = size;
            f.preloaded_bytes = self
                .cache
                .read()
                .as_ref()
                .map(|c| c.live_filled())
                .unwrap_or(0);
            f.stat = TorrentStat::TorrentPreload;
        }

        let cancel = self.closed.child_token();
        let hb_cancel = cancel.clone();
        let hb_torr = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.tick().await;
            loop {
                tokio::select! {
                    _ = hb_cancel.cancelled() => return,
                    _ = tick.tick() => {
                        if hb_torr.stat() != TorrentStat::TorrentPreload {
                            return;
                        }
                        let st = hb_torr.status();
                        tracing::debug!(
                            "Preload: {} {} / {} Speed: {} B/s Peers: {}/{} [Seeds: {}]",
                            st.hash,
                            st.preloaded_bytes,
                            st.preload_size,
                            st.download_speed as i64,
                            st.active_peers,
                            st.total_peers,
                            st.connected_seeders,
                        );
                        hb_torr.add_expired_time(Duration::from_secs(disconnect_secs));
                    }
                }
            }
        });

        Some(PreloadGuard {
            torr: Arc::clone(self),
            cancel,
            disconnect_secs,
        })
    }

    /// Preloads the head and tail (8/16 MiB) of `file_id` (port of Go `server/torr/preload.go`).
    pub async fn preload(self: &Arc<Self>, file_id: i32, mut size: i64) {
        if size <= 0 {
            return;
        }

        if matches!(
            self.stat(),
            TorrentStat::TorrentAdded | TorrentStat::TorrentGettingInfo
        ) && !self.got_info().await
        {
            return;
        }

        let Some(meta) = self.meta.read().clone() else {
            return;
        };
        let file = meta
            .find_file_by_id(file_id)
            .or_else(|| meta.sorted_files.first())
            .cloned();
        let Some(file) = file else {
            return;
        };
        if (size as u64) > file.length {
            size = file.length as i64;
        }

        let Some(guard) = self.begin_preload(size) else {
            return;
        };
        let cancel = guard.cancel_token();

        let start_end = meta.piece_length.max(8 << 20);
        let reader_start_end = if (size as u64) > start_end {
            (size as u64) - start_end
        } else {
            size as u64
        }
        .min(file.length);
        let reader_end_start = file.length.saturating_sub(start_end);
        let reader_end_end = file.length;

        let tail_handle = if reader_end_start > reader_start_end {
            let this = Arc::clone(self);
            let f_clone = file.clone();
            let c_tail = cancel.clone();
            Some(tokio::spawn(async move {
                if c_tail.is_cancelled() || this.stat() != TorrentStat::TorrentPreload {
                    return;
                }
                let Ok(mut r_end) = this.new_reader_for_file(&f_clone) else {
                    return;
                };
                r_end.set_responsive(true);
                r_end.set_readahead(0);
                r_end.set_cancellation(c_tail.clone());
                if r_end.seek_sync(SeekFrom::Start(reader_end_start)).is_err() {
                    return;
                }
                r_end.set_max_end_offset(reader_end_end);
                let mut off = reader_end_start;
                let mut tmp = vec![0u8; 32_768];
                while off < reader_end_end
                    && !c_tail.is_cancelled()
                    && this.stat() == TorrentStat::TorrentPreload
                {
                    match r_end.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => off += n as u64,
                    }
                }
            }))
        } else {
            None
        };

        if let Ok(mut r_start) = self.new_reader_for_file(&file) {
            r_start.set_responsive(true);
            r_start.set_cancellation(cancel.clone());
            let mut readahead = (meta.piece_length * 4) as i64;
            if reader_start_end < (readahead as u64) {
                readahead = 0;
            }
            r_start.set_readahead(readahead);
            r_start.set_max_end_offset(reader_start_end);

            let mut off = 0u64;
            let mut tmp = vec![0u8; 32_768];
            while off < reader_start_end
                && !cancel.is_cancelled()
                && self.stat() == TorrentStat::TorrentPreload
            {
                match r_start.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        off += n as u64;
                        if readahead > 0
                            && reader_start_end.saturating_sub(off) < (readahead as u64)
                        {
                            readahead = 0;
                            r_start.set_readahead(0);
                        }
                    }
                }
            }
        }

        if let Some(h) = tail_handle {
            let _ = h.await;
        }
    }

    /// Closes this torrent, stops all background tasks/peers, and releases its cache.
    pub fn close(&self) -> bool {
        {
            let mut f = self.fields.lock();
            if f.stat == TorrentStat::TorrentClosed {
                return true;
            }
            if let Some(ref shared) = self.shared
                && shared.config.read_only
                && let Some(ref cache) = *self.cache.read()
                && cache.get_use_readers() > 0
            {
                return false;
            }
            f.stat = TorrentStat::TorrentClosed;
        }

        if let Some(pf) = self.next_prefetch.lock().take() {
            pf.cancel.cancel();
        }
        self.closed.cancel();
        self.got_info_notify.notify_waiters();

        if let Some(ref shared) = self.shared {
            (shared.on_remove)(self.info_hash, self.instance_id);
            if let Some(cache) = self.cache.write().take() {
                shared.storage.close_if_same(self.info_hash, &cache);
            }
        } else if let Some(cache) = self.cache.write().take() {
            cache.close();
        }
        *self.scheduler.write() = None;
        true
    }

    fn make_peer_context(self: &Arc<Self>, shared: &Arc<EngineShared>) -> PeerContext {
        let peer_id_num = self.next_peer_id.fetch_add(1, Ordering::Relaxed);
        let weak_sched = Arc::downgrade(self);
        let weak_info = Arc::downgrade(self);
        let weak_meta = Arc::downgrade(self);
        PeerContext {
            peer_id_num,
            info_hash: self.info_hash,
            our_peer_id: shared.peer_id,
            listen_port: shared.listen_port,
            connections_limit: shared.config.connections_limit,
            disable_upload: shared.config.disable_upload,
            disable_pex: shared.config.disable_pex,
            dl_limiter: shared.dl_limiter.clone(),
            ul_limiter: shared.ul_limiter.clone(),
            stats: Arc::clone(&self.stats),
            metadata_assembler: Arc::clone(&self.metadata_assembler),
            get_scheduler: Arc::new(move || {
                weak_sched
                    .upgrade()
                    .and_then(|t| t.scheduler.read().clone())
            }),
            get_info_bytes: Arc::new(move || {
                weak_info
                    .upgrade()
                    .and_then(|t| t.spec.read().info_bytes.clone())
            }),
            on_metadata_resolved: Arc::new(move |bytes| {
                if let Some(t) = weak_meta.upgrade() {
                    t.apply_metadata(bytes);
                }
            }),
            on_pex_peers: self.peer_tx.clone(),
            got_info_notify: Arc::clone(&self.got_info_notify),
            have_tx: self.have_tx.clone(),
            cancel: self.closed.clone(),
        }
    }

    fn spawn_peer_dialer(self: &Arc<Self>, mut peer_rx: mpsc::UnboundedReceiver<SocketAddr>) {
        let Some(ref shared) = self.shared else {
            return;
        };
        let this = Arc::clone(self);
        let shared = Arc::clone(shared);
        let cancel = self.closed.clone();

        tokio::spawn(async move {
            const MAX_PENDING_PEERS: usize = 1000;
            let failed_until: Arc<Mutex<HashMap<SocketAddr, Instant>>> =
                Arc::new(Mutex::new(HashMap::new()));
            let dial_notify = Arc::new(Notify::new());
            let mut seen_recent: HashSet<SocketAddr> = HashSet::new();
            let mut pending_queue: VecDeque<SocketAddr> = VecDeque::new();
            let mut clear_timer = tokio::time::interval(Duration::from_secs(60));
            clear_timer.tick().await;
            let mut drain_timer = tokio::time::interval(Duration::from_millis(50));
            drain_timer.tick().await;

            let spawn_dial = |addr: SocketAddr,
                              t2: Arc<Torrent>,
                              s2: Arc<EngineShared>,
                              fu: Arc<Mutex<HashMap<SocketAddr, Instant>>>,
                              dn: Arc<Notify>,
                              tor_permit: tokio::sync::OwnedSemaphorePermit,
                              global_permit: tokio::sync::OwnedSemaphorePermit| {
                t2.active_conns.lock().insert(addr);
                t2.stats.half_open_peers.fetch_add(1, Ordering::Relaxed);

                tokio::spawn(async move {
                    let force_enc = s2.config.force_encrypt;
                    let stream_res = connect_peer_transport(addr, &s2).await;
                    let stream_res = match stream_res {
                        Ok(raw) if force_enc => {
                            match crate::engine::mse::handshake_initiator(
                                raw,
                                t2.info_hash,
                                crate::engine::mse::CRYPTO_RC4,
                            )
                            .await
                            {
                                Ok(mse) => Ok(PeerStream::Mse(Box::new(mse))),
                                Err(e) => Err(e),
                            }
                        }
                        other => other,
                    };
                    t2.stats.half_open_peers.fetch_sub(1, Ordering::Relaxed);
                    drop(tor_permit);
                    drop(global_permit);
                    dn.notify_one();

                    match stream_res {
                        Ok(stream) => {
                            let bytes_before = t2.stats.bytes_read.load(Ordering::Relaxed);
                            let ctx = t2.make_peer_context(&s2);
                            if let Err(e) = run_peer_session(stream, addr, None, ctx).await {
                                let msg = e.to_string();
                                let bytes_after = t2.stats.bytes_read.load(Ordering::Relaxed);
                                let eof_before_data = bytes_after == bytes_before
                                    && (msg.contains("early eof")
                                        || msg.contains("reset")
                                        || msg.contains("broken pipe"));
                                if !force_enc && eof_before_data && !t2.is_ip_banned(addr.ip()) {
                                    // Retry once with BEP 8 MSE/PE for seeders requiring encryption.
                                    let mut mse_ok = false;
                                    if let Ok(raw2) = connect_peer_transport(addr, &s2).await
                                        && let Ok(mse) = crate::engine::mse::handshake_initiator(
                                            raw2,
                                            t2.info_hash,
                                            crate::engine::mse::CRYPTO_PLAINTEXT
                                                | crate::engine::mse::CRYPTO_RC4,
                                        )
                                        .await
                                    {
                                        mse_ok = true;
                                        let ctx2 = t2.make_peer_context(&s2);
                                        if let Err(e2) = run_peer_session(
                                            PeerStream::Mse(Box::new(mse)),
                                            addr,
                                            None,
                                            ctx2,
                                        )
                                        .await
                                        {
                                            tracing::debug!("peer {addr} MSE session ended: {e2}");
                                        }
                                    }
                                    if !mse_ok {
                                        fu.lock()
                                            .insert(addr, Instant::now() + Duration::from_secs(90));
                                    }
                                } else {
                                    tracing::debug!("peer {addr} session ended: {msg}");
                                }
                            }
                        }
                        Err(e) => {
                            tracing::trace!("dial {addr} failed: {e}");
                            fu.lock()
                                .insert(addr, Instant::now() + Duration::from_secs(90));
                        }
                    }
                    t2.active_conns.lock().remove(&addr);
                    dn.notify_one();
                });
            };

            let try_drain = |pq: &mut VecDeque<SocketAddr>| {
                while !pq.is_empty()
                    && (this.stats.active_peers.load(Ordering::Relaxed) as usize)
                        < shared.config.connections_limit
                {
                    let Ok(tor_permit) = Arc::clone(&this.half_open_sem).try_acquire_owned() else {
                        break;
                    };
                    let Ok(global_permit) =
                        Arc::clone(&shared.total_half_open).try_acquire_owned()
                    else {
                        drop(tor_permit);
                        break;
                    };
                    let Some(addr) = pq.pop_front() else {
                        drop(tor_permit);
                        drop(global_permit);
                        break;
                    };
                    if this.active_conns.lock().contains(&addr) || this.is_ip_banned(addr.ip()) {
                        drop(tor_permit);
                        drop(global_permit);
                        continue;
                    }
                    spawn_dial(
                        addr,
                        Arc::clone(&this),
                        Arc::clone(&shared),
                        Arc::clone(&failed_until),
                        Arc::clone(&dial_notify),
                        tor_permit,
                        global_permit,
                    );
                }
                this.stats
                    .pending_peers
                    .store(pq.len() as i32, Ordering::Relaxed);
            };

            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = clear_timer.tick() => {
                        let now = Instant::now();
                        seen_recent.clear();
                        failed_until.lock().retain(|_, exp| *exp > now);
                        this.banned_ips.lock().retain(|_, exp| *exp > now);
                    }
                    _ = dial_notify.notified(), if !pending_queue.is_empty() => {
                        try_drain(&mut pending_queue);
                    }
                    _ = drain_timer.tick(), if !pending_queue.is_empty() => {
                        try_drain(&mut pending_queue);
                    }
                    maybe_addr = peer_rx.recv() => {
                        let Some(addr) = maybe_addr else { return };
                        if addr.port() == 0 {
                            continue;
                        }
                        if !shared.config.enable_ipv6 && addr.is_ipv6() {
                            continue;
                        }
                        if shared.blocklist.is_blocked(addr.ip())
                            || this.is_ip_banned(addr.ip())
                        {
                            continue;
                        }
                        if let Some(exp) = failed_until.lock().get(&addr)
                            && *exp > Instant::now()
                        {
                            continue;
                        }
                        if this.active_conns.lock().contains(&addr) || !seen_recent.insert(addr) {
                            continue;
                        }
                        this.stats.total_peers.fetch_add(1, Ordering::Relaxed);

                        if pending_queue.len() < MAX_PENDING_PEERS {
                            pending_queue.push_back(addr);
                        }
                        try_drain(&mut pending_queue);
                    }
                }
            }
        });
    }

    fn spawn_trackers(self: &Arc<Self>) {
        let Some(ref shared) = self.shared else {
            return;
        };
        let tracker_urls: Vec<String> = {
            let spec = self.spec.read();
            let mut urls = Vec::new();
            let mut seen = HashSet::new();
            for tier in &spec.trackers {
                for u in tier {
                    if seen.insert(u.clone()) {
                        urls.push(u.clone());
                    }
                }
            }
            urls
        };

        for url in tracker_urls {
            let this = Arc::clone(self);
            let shared = Arc::clone(shared);
            let cancel = self.closed.clone();

            tokio::spawn(async move {
                let mut event = AnnounceEvent::Started;
                loop {
                    if cancel.is_cancelled() {
                        return;
                    }
                    let left = this.length().max(0) as u64;
                    let downloaded = this
                        .stats
                        .bytes_read_useful_data
                        .load(Ordering::Relaxed)
                        .max(0) as u64;
                    let uploaded = this
                        .stats
                        .bytes_written_data
                        .load(Ordering::Relaxed)
                        .max(0) as u64;
                    let params = AnnounceParams {
                        info_hash: this.info_hash,
                        peer_id: shared.peer_id,
                        port: shared.listen_port,
                        uploaded,
                        downloaded,
                        left,
                        event,
                        numwant: 200,
                    };
                    event = AnnounceEvent::None;

                    let sleep_secs = match shared.tracker_client.announce(&url, &params).await {
                        Ok(resp) => {
                            tracing::debug!(
                                "tracker {url} OK: peers={} complete={} incomplete={}",
                                resp.peers.len(),
                                resp.complete,
                                resp.incomplete
                            );
                            if !resp.peers.is_empty() {
                                this.add_peers(resp.peers);
                            }
                            resp.interval.clamp(15, 600) as u64
                        }
                        Err(e) => {
                            tracing::debug!("tracker {url} announce failed: {e}");
                            60
                        }
                    };

                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = tokio::time::sleep(Duration::from_secs(sleep_secs)) => {}
                    }
                }
            });
        }
    }

    fn spawn_dht(self: &Arc<Self>) {
        let Some(ref shared) = self.shared else {
            return;
        };
        let Some(ref dht) = shared.dht else {
            return;
        };
        if self.meta.read().as_ref().is_some_and(|m| m.private) {
            return;
        }
        let dht = Arc::clone(dht);
        let this = Arc::clone(self);
        let cancel = self.closed.clone();
        let port = if shared.listen_port > 0 {
            Some(shared.listen_port)
        } else {
            None
        };

        tokio::spawn(async move {
            let mut stream = dht.get_peers(this.info_hash.to_id20(), port);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    maybe_peer = stream.next() => {
                        match maybe_peer {
                            Some(addr) => this.add_peers([addr]),
                            None => return,
                        }
                    }
                }
            }
        });
    }

    fn spawn_lpd(self: &Arc<Self>) {
        let Some(ref shared) = self.shared else {
            return;
        };
        let Some(ref lpd) = shared.lpd else {
            return;
        };
        let lpd = Arc::clone(lpd);
        let hash = self.info_hash;
        let cancel = self.closed.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = interval.tick() => {
                        lpd.announce(hash).await;
                    }
                }
            }
        });
    }

    fn spawn_watchdog(self: &Arc<Self>) {
        let this = Arc::clone(self);
        let cancel = self.closed.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = interval.tick() => {
                        this.progress_tick();
                    }
                }
            }
        });
    }

    fn progress_tick(self: &Arc<Self>) {
        let cache = self.cache.read().clone();
        if let Some(ref c) = cache {
            let expired = {
                let f = self.fields.lock();
                c.foreground_readers_count() == 0
                    && f.expired_at <= Instant::now()
                    && matches!(
                        f.stat,
                        TorrentStat::TorrentWorking | TorrentStat::TorrentClosed
                    )
            };
            if expired {
                tracing::info!("Torrent close by timeout {}", self.info_hash);
                self.close();
                return;
            }
        }

        let cur_stat = {
            let mut f = self.fields.lock();
            if self.meta.read().is_some() {
                let now = Instant::now();
                let dt = now.duration_since(f.last_speed_time).as_secs_f64().max(0.001);
                let br = self.stats.bytes_read.load(Ordering::Relaxed);
                let bw = self.stats.bytes_written.load(Ordering::Relaxed);
                let inst_dl = (br - f.last_bytes_read).max(0) as f64 / dt;
                let inst_ul = (bw - f.last_bytes_written).max(0) as f64 / dt;
                f.download_speed = if f.download_speed <= 0.0 {
                    inst_dl
                } else if inst_dl == 0.0 && f.download_speed < 1024.0 {
                    0.0
                } else {
                    0.5 * f.download_speed + 0.5 * inst_dl
                };
                f.upload_speed = if f.upload_speed <= 0.0 {
                    inst_ul
                } else if inst_ul == 0.0 && f.upload_speed < 1024.0 {
                    0.0
                } else {
                    0.5 * f.upload_speed + 0.5 * inst_ul
                };
                f.last_bytes_read = br;
                f.last_bytes_written = bw;
                f.last_speed_time = now;
                if let Some(ref c) = cache {
                    f.preloaded_bytes = c.live_filled();
                }
            } else {
                f.download_speed = 0.0;
                f.upload_speed = 0.0;
            }
            f.stat
        };

        if let Some(ref c) = cache
            && cur_stat != TorrentStat::TorrentPreload
        {
            c.adjust_ra(16 << 20);
            if cur_stat == TorrentStat::TorrentWorking
                && self
                    .shared
                    .as_ref()
                    .is_some_and(|s| s.config.preload_next_file)
            {
                self.maybe_trigger_next_episode_prefetch(c);
            }
        }
    }

    /// Returns the file ID currently being prefetched (or kept protected) for the next episode.
    pub fn prefetch_target_file_id(&self) -> Option<i32> {
        self.next_prefetch.lock().as_ref().map(|p| p.target_file_id)
    }

    /// Returns the current dynamic RAM budget assigned to next-episode prefetching.
    pub fn prefetch_budget_bytes(&self) -> u64 {
        self.next_prefetch
            .lock()
            .as_ref()
            .map(|p| p.target_budget.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    fn maybe_trigger_next_episode_prefetch(self: &Arc<Self>, cache: &Arc<Cache>) {
        if self.shared.is_none() {
            return;
        }
        let Some(meta) = self.meta.read().clone() else {
            return;
        };
        let cap = cache.capacity().max(0) as u64;
        let plen = meta.piece_length;
        if plen == 0 || cap < plen.saturating_mul(2) {
            return;
        }

        let progress = cache.active_foreground_readers_progress();
        if progress.is_empty() {
            // Keep existing prefetch protected during short gaps between episodes.
            return;
        }

        let rah_pct = cache.reader_read_ahead_pct().clamp(5, 100) as u64;
        let ahead_window = cap.saturating_mul(rah_pct) / 100;
        let be_each = plen.max(8 << 20).min((cap / 8).max(plen));
        // Reserve head file_be window of the current episode + 2 in-flight pieces so Ep1 + Ep2 stay <= CacheSize.
        let reserve = be_each.saturating_add(plen.saturating_mul(2)).min(cap / 2);

        let mut best: Option<(i32, u64)> = None;
        let mut active_source_low_budget = false;
        let current_source_id = self.next_prefetch.lock().as_ref().map(|s| s.source_file_id);

        for (file_id, off, file_len, bytes_read) in progress {
            if file_len == 0 {
                continue;
            }
            // Ignore small tail metadata probes (e.g. MKV/MP4 Cues read right after open at 0:00).
            let min_read = (file_len / 20).min(1 << 20).max(1);
            if bytes_read < min_read {
                continue;
            }
            let remaining = file_len.saturating_sub(off);
            let spare = ahead_window.saturating_sub(remaining);
            let budget = spare.saturating_sub(reserve);

            if current_source_id == Some(file_id) && budget < plen {
                active_source_low_budget = true;
            }
            if budget >= plen
                && best.is_none_or(|(_, best_b)| budget > best_b)
            {
                best = Some((file_id, budget));
            }
        }

        let Some((source_file_id, raw_budget)) = best else {
            // User rewound the current episode back where it needs the full cache: reclaim RAM!
            if active_source_low_budget {
                let cancelled = self.next_prefetch.lock().take();
                if let Some(old) = cancelled {
                    tracing::info!(
                        "Reclaiming next-episode prefetch for {} (file {} -> {}) after rewind",
                        self.info_hash,
                        old.source_file_id,
                        old.target_file_id
                    );
                    old.cancel.cancel();
                    cache.clear_prefetch_protected();
                    cache.trigger_clean_async();
                }
            }
            return;
        };

        let Some(next_file) = meta.find_next_playlist_file(source_file_id).cloned() else {
            return;
        };
        if next_file.length == 0 {
            return;
        }
        let clamped_budget = raw_budget.min(next_file.length);

        let existing_action = {
            let mut pf = self.next_prefetch.lock();
            if let Some(st) = pf.as_mut()
                && st.source_file_id == source_file_id
                && st.target_file_id == next_file.api_id
            {
                let grew = clamped_budget >= st.applied_budget.saturating_add(plen)
                    || (clamped_budget == next_file.length && st.applied_budget < next_file.length);
                let shrank = clamped_budget.saturating_add(plen) <= st.applied_budget;
                if grew || shrank {
                    st.applied_budget = clamped_budget;
                    st.target_budget.store(clamped_budget, Ordering::Release);
                    let (h_end, t_start, t_end) =
                        compute_next_episode_window(clamped_budget, next_file.length, plen);
                    cache.set_prefetch_protected(build_prefetch_protected_ranges(
                        &next_file, h_end, t_start, t_end, plen,
                    ));
                    if shrank {
                        cache.trigger_clean_async();
                    }
                    st.wake.notify_one();
                }
                true
            } else {
                if let Some(old) = pf.take() {
                    old.cancel.cancel();
                    cache.clear_prefetch_protected();
                }
                false
            }
        };
        if existing_action {
            return;
        }

        let target_budget = Arc::new(AtomicU64::new(clamped_budget));
        let wake = Arc::new(Notify::new());
        let child_cancel = self.closed.child_token();
        let (init_head, init_tail_start, init_tail_end) =
            compute_next_episode_window(clamped_budget, next_file.length, plen);
        cache.set_prefetch_protected(build_prefetch_protected_ranges(
            &next_file,
            init_head,
            init_tail_start,
            init_tail_end,
            plen,
        ));
        *self.next_prefetch.lock() = Some(NextPrefetchState {
            source_file_id,
            target_file_id: next_file.api_id,
            target_budget: Arc::clone(&target_budget),
            applied_budget: clamped_budget,
            wake: Arc::clone(&wake),
            cancel: child_cancel.clone(),
        });

        tracing::info!(
            "Next-episode rolling prefetch started for {} (file {} -> {}, budget={} bytes, head={} bytes, tail={} bytes)",
            self.info_hash,
            source_file_id,
            next_file.api_id,
            clamped_budget,
            init_head,
            init_tail_end.saturating_sub(init_tail_start)
        );

        let hash = self.info_hash;
        let cache_bg = Arc::clone(cache);
        let target_id = next_file.api_id;
        tokio::spawn(async move {
            let mut head_cursor: u64 = 0;
            let mut tail_done = false;
            let mut tmp = vec![0u8; 32_768];

            while !child_cancel.is_cancelled() && !cache_bg.is_closed() {
                let cur_budget = target_budget.load(Ordering::Acquire);
                let (mut desired_head, tail_start, tail_end) =
                    compute_next_episode_window(cur_budget, next_file.length, plen);

                // Reconcile cursors with actual cache state so evicted pieces after a rewind/shrink
                // are re-fetched when the budget grows again.
                if head_cursor > desired_head {
                    head_cursor = desired_head;
                }
                if head_cursor > 0 {
                    let max_p = (next_file.offset.saturating_add(head_cursor - 1) / plen) as usize;
                    let first_p = (next_file.offset / plen) as usize;
                    for pid in first_p..=max_p {
                        if !cache_bg.is_piece_complete(pid) {
                            let piece_rel = ((pid as u64) * plen).saturating_sub(next_file.offset);
                            head_cursor = piece_rel.min(head_cursor);
                            break;
                        }
                    }
                }
                if tail_done && tail_end > tail_start {
                    let t_first = (next_file.offset.saturating_add(tail_start) / plen) as usize;
                    let t_last = (next_file.offset.saturating_add(tail_end - 1) / plen) as usize;
                    if (t_first..=t_last).any(|pid| !cache_bg.is_piece_complete(pid)) {
                        tail_done = false;
                    }
                }

                // Step A: fetch tail index window first once budget exceeds tail_window.
                if !tail_done && tail_end > tail_start {
                    if let Some(mut r_tail) = cache_bg.new_prefetch_reader(
                        target_id,
                        next_file.offset,
                        next_file.length,
                        tail_start,
                        tail_end,
                        true,
                    ) {
                        r_tail.set_cancellation(child_cancel.clone());
                        let mut off = tail_start;
                        let mut tail_ok = true;
                        while off < tail_end && !child_cancel.is_cancelled() {
                            // If budget shrank below tail threshold mid-flight, stop fetching tail.
                            let latest_b = target_budget.load(Ordering::Acquire);
                            let (_, l_ts, l_te) =
                                compute_next_episode_window(latest_b, next_file.length, plen);
                            if l_te <= l_ts {
                                tail_ok = false;
                                break;
                            }
                            match r_tail.read(&mut tmp).await {
                                Ok(0) | Err(_) => {
                                    tail_ok = false;
                                    break;
                                }
                                Ok(n) => off += n as u64,
                            }
                        }
                        if tail_ok && off >= tail_end {
                            tail_done = true;
                            tracing::debug!(
                                "Next-episode tail index prefetched for {} (file {}, {} bytes)",
                                hash,
                                target_id,
                                tail_end - tail_start
                            );
                        }
                    }
                    continue;
                }

                // Step B: progressively fill the head of the next episode up to desired_head.
                if head_cursor < desired_head {
                    if let Some(mut r_head) = cache_bg.new_prefetch_reader(
                        target_id,
                        next_file.offset,
                        next_file.length,
                        head_cursor,
                        desired_head,
                        true,
                    ) {
                        r_head.set_cancellation(child_cancel.clone());
                        while head_cursor < desired_head && !child_cancel.is_cancelled() {
                            match r_head.read(&mut tmp).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    head_cursor += n as u64;
                                    let latest_b = target_budget.load(Ordering::Acquire);
                                    let (l_head, l_ts, l_te) = compute_next_episode_window(
                                        latest_b,
                                        next_file.length,
                                        plen,
                                    );
                                    if !tail_done && l_te > l_ts {
                                        // Budget just crossed tail threshold: grab tail Cues first!
                                        break;
                                    }
                                    if l_head != desired_head {
                                        desired_head = l_head;
                                        r_head.set_max_end_offset(desired_head);
                                    }
                                    if head_cursor >= desired_head {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }

                // Step C: if entire file is prefetched, exit; otherwise wait for budget growth or cancel.
                let full_done = head_cursor >= next_file.length
                    || (tail_done && head_cursor >= tail_start);
                if full_done {
                    tracing::info!(
                        "Next-episode rolling prefetch completed full file for {} (file {} -> {}, {} bytes)",
                        hash,
                        source_file_id,
                        target_id,
                        next_file.length
                    );
                    break;
                }

                let notified = wake.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if target_budget.load(Ordering::Acquire) != cur_budget {
                    continue;
                }
                tokio::select! {
                    _ = child_cancel.cancelled() => break,
                    _ = &mut notified => continue,
                }
            }

            if child_cancel.is_cancelled() {
                tracing::debug!(
                    "Next-episode rolling prefetch cancelled for {} (file {} -> {})",
                    hash,
                    source_file_id,
                    target_id
                );
            }
        });
    }
}

async fn connect_peer_transport(addr: SocketAddr, shared: &EngineShared) -> Result<PeerStream> {
    let dial_timeout = Duration::from_millis(3500);
    // If peer proxy is configured, always route peer traffic over proxied TCP.
    let use_proxy = shared
        .config
        .proxy
        .as_ref()
        .is_some_and(|p| p.proxies_peers());

    if !shared.config.disable_tcp || use_proxy {
        match dial_peer_tcp(addr, shared.config.proxy.as_ref(), dial_timeout).await {
            Ok(tcp) => {
                let _ = tcp.set_nodelay(true);
                return Ok(PeerStream::Tcp(tcp));
            }
            Err(tcp_err) => {
                if use_proxy || shared.config.disable_utp {
                    return Err(tcp_err);
                }
            }
        }
    }

    if !shared.config.disable_utp
        && let Some(ref utp) = shared.utp
    {
        let stream = tokio::time::timeout(dial_timeout, utp.connect(addr))
            .await
            .map_err(|_| anyhow::anyhow!("uTP connect to {addr} timed out"))?
            .map_err(|e| anyhow::anyhow!("uTP connect to {addr} failed: {e}"))?;
        return Ok(PeerStream::Utp(stream));
    }

    bail!("all peer transports disabled or failed for {addr}")
}

fn raw_file_stats(meta: &TorrentMetaInfo) -> Vec<TorrentFileStat> {
    meta.sorted_files
        .iter()
        .map(|f| TorrentFileStat {
            id: f.api_id,
            path: f.path.clone(),
            length: f.length as i64,
        })
        .collect()
}

/// RAII guard for `TorrentStat::TorrentPreload` lifecycle.
///
/// Cancels preload readers and restores `TorrentWorking` on drop (including HTTP disconnects).
pub struct PreloadGuard {
    torr: Arc<Torrent>,
    cancel: CancellationToken,
    disconnect_secs: u64,
}

impl PreloadGuard {
    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub fn set_preload_size(&self, size: i64) {
        self.torr.fields.lock().preload_size = size;
    }
}

impl Drop for PreloadGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
        {
            let mut f = self.torr.fields.lock();
            if let Some(ref c) = *self.torr.cache.read() {
                f.preloaded_bytes = c.live_filled();
            }
            if f.stat == TorrentStat::TorrentPreload {
                f.stat = TorrentStat::TorrentWorking;
            }
            f.bit_rate.clear();
            f.duration_seconds = 0.0;
        }
        self.torr
            .add_expired_time(Duration::from_secs(self.disconnect_secs));
    }
}

/// Global counter for active streams (matching Go `GetActiveStreams`).
static ACTIVE_STREAMS: AtomicI64 = AtomicI64::new(0);

pub fn active_streams() -> i64 {
    ACTIVE_STREAMS.load(Ordering::Relaxed)
}

pub struct StreamGuard;

impl StreamGuard {
    pub fn enter() -> Self {
        ACTIVE_STREAMS.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        ACTIVE_STREAMS.fetch_sub(1, Ordering::Relaxed);
    }
}
