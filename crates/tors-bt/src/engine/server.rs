//! `BtServer` / `TorrentManager`: top-level BitTorrent engine coordinating TCP/uTP listeners,
//! DHT (`librqbit-dht`), LPD (BEP 14), trackers, proxy modes, `torrstor` cache storage,
//! and Go `apihelper.go`-compatible torrent lifecycle operations.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use anyhow::Result;
use dashmap::DashMap;
use librqbit_dht::{Dht, DhtConfig, DhtState};
use librqbit_peer_protocol::Handshake;
use librqbit_utp::{SocketOpts, UtpSocketUdp};
use parking_lot::RwLock;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::cache::{CacheStorage, TorrReader};
use crate::config::{BtConfig, DiscResolver, InMemoryTorrentStore, TorrentDbRecord, TorrentStore};
use crate::engine::dht_crawler::DhtCrawlerMux;
use crate::engine::peer::PeerStream;
use crate::engine::torrent::{EngineShared, Torrent};
use crate::engine::tracker::TrackerClient;
use crate::link::{InfoHash, TorrentSpec};
use crate::state::{CacheState, TorrentStat, TorrentStatus};
use crate::utils::{
    IpBlocklist, TokenBucket, TrackersManager, check_img_url, get_trackers_from_file,
    peer_id_random,
};

pub(crate) const DEFAULT_DHT_BOOTSTRAP_ADDRS: &[&str] = &[
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
];

/// Max concurrent outbound uTP dial attempts across the server (bounds CGNAT UDP 5-tuple bursts).
const MAX_CONCURRENT_UTP_DIALS: usize = 24;

struct RuntimeState {
    shared: Arc<EngineShared>,
    cancel: CancellationToken,
    listen_port: u16,
}

/// High-performance pure-Rust BitTorrent streaming server matching Go `torr.BTServer` + `apihelper.go`.
pub struct BtServer {
    config: RwLock<BtConfig>,
    store: Arc<dyn TorrentStore>,
    disc_resolver: RwLock<Option<Arc<dyn DiscResolver>>>,
    trackers_mgr: Arc<TrackersManager>,
    torrents: Arc<DashMap<InfoHash, Arc<Torrent>>>,
    runtime: RwLock<Option<RuntimeState>>,
    update_lock: tokio::sync::Mutex<()>,
}

/// Fast-path status entry returned by `BtServer::list_torrent_entries` without instantiating
/// inactive `Torrent` handles or parsing bencoded `info_bytes`.
#[derive(Debug, Clone)]
pub struct TorrentListEntry {
    pub status: TorrentStatus,
    pub raw_file_count: usize,
    pub trackers: Vec<String>,
}

/// Alias for `BtServer`.
pub type TorrentManager = BtServer;

impl BtServer {
    pub fn new(mut config: BtConfig, store: Arc<dyn TorrentStore>) -> Arc<Self> {
        config.clamp();
        let proxy_for_list = config
            .proxy
            .as_ref()
            .filter(|p| p.proxies_http_trackers())
            .map(|p| p.raw_url.clone());
        let trackers_mgr = TrackersManager::new(
            config.trackers_list_url.clone(),
            config.default_trackers.clone(),
            proxy_for_list,
        );
        Arc::new(Self {
            config: RwLock::new(config),
            store,
            disc_resolver: RwLock::new(None),
            trackers_mgr,
            torrents: Arc::new(DashMap::new()),
            runtime: RwLock::new(None),
            update_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn with_in_memory_store(config: BtConfig) -> Arc<Self> {
        Self::new(config, Arc::new(InMemoryTorrentStore::new()))
    }

    pub fn set_disc_resolver(&self, resolver: Option<Arc<dyn DiscResolver>>) {
        *self.disc_resolver.write() = resolver;
    }

    pub fn config(&self) -> BtConfig {
        self.config.read().clone()
    }

    pub fn trackers_manager(&self) -> &Arc<TrackersManager> {
        &self.trackers_mgr
    }

    pub fn listen_port(&self) -> u16 {
        self.runtime
            .read()
            .as_ref()
            .map(|r| r.listen_port)
            .unwrap_or(0)
    }

    pub fn is_connected(&self) -> bool {
        self.runtime.read().is_some()
    }

    /// Starts listeners (TCP, uTP, DHT, LPD) and brings the BitTorrent client online.
    pub async fn connect(self: &Arc<Self>) -> Result<()> {
        let cfg = self.config.read().clone();
        let retrackers_mode = cfg.retrackers_mode;
        if retrackers_mode == 1 || retrackers_mode == 3 {
            self.trackers_mgr.prefetch();
        }

        let cancel = CancellationToken::new();
        let peer_id = peer_id_random("-qB4390-");
        let storage = Arc::new(CacheStorage::new());
        let blocklist = Arc::new(IpBlocklist::load_from_dir(&cfg.data_path));
        let tracker_client = Arc::new(TrackerClient::new(cfg.proxy.as_ref(), cfg.enable_ipv6)?);
        let total_half_open = Arc::new(Semaphore::new(cfg.total_half_open_conns.max(1)));
        let utp_dial_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_UTP_DIALS));
        let dl_limiter = TokenBucket::from_kb_per_sec(cfg.download_rate_limit);
        let ul_limiter = TokenBucket::from_kb_per_sec(cfg.upload_rate_limit);

        let bind_addr = resolve_bind_addr(&cfg);
        let tcp_listener = if !cfg.disable_tcp {
            let mut last_err = None;
            let mut bound = None;
            for attempt in 0..12 {
                match TcpListener::bind(bind_addr).await {
                    Ok(l) => {
                        bound = Some(l);
                        break;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && attempt < 11 => {
                        last_err = Some(e);
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(e) => {
                        last_err = Some(e);
                        break;
                    }
                }
            }
            Some(
                bound.ok_or_else(|| {
                    anyhow::anyhow!(
                        "failed to bind BT TCP listener on {bind_addr}: {}",
                        last_err.map(|e| e.to_string()).unwrap_or_default()
                    )
                })?,
            )
        } else {
            None
        };
        let listen_port = tcp_listener
            .as_ref()
            .and_then(|l| l.local_addr().ok())
            .map(|a| a.port())
            .unwrap_or(cfg.peers_listen_port);

        let utp: Option<Arc<UtpSocketUdp>> = if !cfg.disable_utp {
            let utp_bind = SocketAddr::new(bind_addr.ip(), listen_port);
            let opts = SocketOpts {
                cancellation_token: cancel.child_token(),
                disable_nagle: true,
                dont_wait_for_lastack: true,
                max_retransmissions: NonZeroUsize::new(3),
                mtu_probe_max_retransmissions: Some(0),
                ..Default::default()
            };
            match UtpSocketUdp::new_udp_with_opts(utp_bind, opts, Default::default()).await {
                Ok(sock) => Some(sock),
                Err(e) => {
                    tracing::warn!("uTP socket bind failed on {utp_bind} (continuing TCP-only): {e}");
                    None
                }
            }
        } else {
            None
        };

        let dht: Option<Dht> = if !cfg.disable_dht {
            let dht_bind = SocketAddr::new(
                if cfg.enable_ipv6 {
                    IpAddr::V6(Ipv6Addr::UNSPECIFIED)
                } else {
                    IpAddr::V4(Ipv4Addr::UNSPECIFIED)
                },
                0,
            );
            let bootstrap_addrs = cfg.dht_bootstrap_addrs.clone().unwrap_or_else(|| {
                DEFAULT_DHT_BOOTSTRAP_ADDRS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect()
            });
            let dht_cfg = DhtConfig {
                peer_id: Some(librqbit_core::hash_id::Id20::new(peer_id)),
                bootstrap_addrs: Some(bootstrap_addrs),
                listen_addr: Some(dht_bind),
                cancellation_token: Some(cancel.child_token()),
                ..Default::default()
            };
            match DhtState::with_config(dht_cfg).await {
                Ok(d) => Some(d),
                Err(e) => {
                    tracing::warn!("DHT startup failed (continuing without DHT): {e}");
                    None
                }
            }
        } else {
            None
        };

        let dht_crawler_mux: Option<Arc<DhtCrawlerMux>> = if dht.is_some() {
            match DhtCrawlerMux::bind(cancel.child_token()).await {
                Ok(m) => Some(m),
                Err(e) => {
                    tracing::warn!("DHT crawler shared UDP bind failed: {e}");
                    None
                }
            }
        } else {
            None
        };

        let torrents_ref = Arc::clone(&self.torrents);
        let on_remove = Arc::new(move |hash: InfoHash, inst_id: u64| {
            torrents_ref.remove_if(&hash, |_, v| v.instance_id() == inst_id);
        });

        let disconnect_timeout_secs = cfg.torrent_disconnect_timeout;
        let shared = Arc::new(EngineShared {
            config: cfg,
            peer_id,
            listen_port,
            storage,
            blocklist,
            tracker_client,
            total_half_open,
            utp_dial_sem,
            dl_limiter,
            ul_limiter,
            dht,
            dht_crawler_mux,
            utp: utp.clone(),
            disc_resolver: self.disc_resolver.read().clone(),
            disconnect_timeout_secs: AtomicI32::new(disconnect_timeout_secs),
            on_remove,
        });

        let force_encrypt = shared.config.force_encrypt;
        // Spawn TCP accept loop
        if let Some(listener) = tcp_listener {
            let torrents = Arc::clone(&self.torrents);
            let c = cancel.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = c.cancelled() => return,
                        res = listener.accept() => {
                            let Ok((stream, addr)) = res else { continue };
                            let _ = stream.set_nodelay(true);
                            let tmap = Arc::clone(&torrents);
                            tokio::spawn(async move {
                                handle_incoming_stream(
                                    PeerStream::Tcp(stream),
                                    addr,
                                    tmap,
                                    force_encrypt,
                                )
                                .await;
                            });
                        }
                    }
                }
            });
        }

        // Spawn uTP accept loop
        if let Some(utp_sock) = utp {
            let torrents = Arc::clone(&self.torrents);
            let c = cancel.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = c.cancelled() => return,
                        res = utp_sock.accept() => {
                            let Ok(stream) = res else { return };
                            let addr = stream.remote_addr();
                            let tmap = Arc::clone(&torrents);
                            tokio::spawn(async move {
                                handle_incoming_stream(
                                    PeerStream::Utp(stream),
                                    addr,
                                    tmap,
                                    force_encrypt,
                                )
                                .await;
                            });
                        }
                    }
                }
            });
        }

        // Spawn periodic remote trackerslist refresh (matches Go trackersRefreshLoop: 12h)
        if retrackers_mode == 1 || retrackers_mode == 3 {
            let tm = Arc::clone(&self.trackers_mgr);
            let c = cancel.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(12 * 3600));
                tick.tick().await;
                loop {
                    tokio::select! {
                        _ = c.cancelled() => return,
                        _ = tick.tick() => {
                            tm.refresh_once().await;
                        }
                    }
                }
            });
        }

        *self.runtime.write() = Some(RuntimeState {
            shared,
            cancel,
            listen_port,
        });

        Ok(())
    }

    /// Stops all active torrents, listeners, DHT, uTP, and releases caches.
    pub fn disconnect(&self) {
        let active: Vec<Arc<Torrent>> = self.torrents.iter().map(|e| Arc::clone(e.value())).collect();
        for t in active {
            t.close();
        }
        self.torrents.clear();

        if let Some(rt) = self.runtime.write().take() {
            rt.cancel.cancel();
            rt.shared.storage.close_all();
        }
    }

    /// Updates hot config fields synchronously without reconnecting the BitTorrent client.
    pub fn set_hot_config(&self, mut new_config: BtConfig) {
        new_config.clamp();
        let timeout = new_config.torrent_disconnect_timeout;
        let rah = new_config.reader_read_ahead;
        *self.config.write() = new_config;
        if let Some(rt) = self.runtime.read().as_ref() {
            rt.shared
                .disconnect_timeout_secs
                .store(timeout, Ordering::Relaxed);
        }
        for entry in self.torrents.iter() {
            if let Some(c) = entry.value().cache() {
                c.set_reader_read_ahead(rah);
            }
        }
    }

    /// Reconfigures settings, drops all active torrents, and reconnects cleanly.
    /// Serialized by `update_lock` so rapid concurrent settings updates cannot race on port binds.
    pub async fn update_config(self: &Arc<Self>, mut new_config: BtConfig) -> Result<()> {
        let _guard = self.update_lock.lock().await;
        new_config.clamp();
        let proxy_for_list = new_config
            .proxy
            .as_ref()
            .filter(|p| p.proxies_http_trackers())
            .map(|p| p.raw_url.clone());
        let custom_url = new_config.trackers_list_url.clone();
        let def_trackers = new_config.default_trackers.clone();
        let should_prefetch =
            new_config.retrackers_mode == 1 || new_config.retrackers_mode == 3;
        *self.config.write() = new_config;
        self.trackers_mgr
            .reconfigure_with_prefetch(custom_url, def_trackers, proxy_for_list, should_prefetch);
        self.disconnect();
        self.connect().await
    }

    fn resolve_runtime_trackers(&self, base_trackers: &[Vec<String>], cfg: &BtConfig) -> Vec<String> {
        let defs = if cfg.retrackers_mode == 1 || cfg.retrackers_mode == 3 {
            self.trackers_mgr.get_def_trackers()
        } else {
            Vec::new()
        };
        let file_trackers = get_trackers_from_file(&cfg.data_path);
        compute_effective_trackers(base_trackers, cfg.retrackers_mode, &defs, &file_trackers)
    }

    /// Atomically returns the existing live `Torrent` for `hash` or starts and inserts a single
    /// new instance under the `DashMap` shard lock.
    fn get_or_insert_active(
        &self,
        spec: TorrentSpec,
        shared: Arc<EngineShared>,
        db_meta: Option<&TorrentDbRecord>,
    ) -> Result<(Arc<Torrent>, bool)> {
        let hash = spec.info_hash;
        match self.torrents.entry(hash) {
            dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                if !occ.get().is_closed() {
                    return Ok((Arc::clone(occ.get()), false));
                }
                let runtime_trackers = self.resolve_runtime_trackers(&spec.trackers, &shared.config);
                let t = Torrent::start(spec, runtime_trackers, shared)?;
                if let Some(db) = db_meta {
                    t.set_metadata_fields(
                        Some(db.title.clone()),
                        Some(db.poster.clone()),
                        Some(db.category.clone()),
                        Some(db.data.clone()),
                    );
                    t.set_timestamp(db.timestamp);
                    t.set_size(db.size);
                }
                occ.insert(Arc::clone(&t));
                Ok((t, true))
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                let runtime_trackers = self.resolve_runtime_trackers(&spec.trackers, &shared.config);
                let t = Torrent::start(spec, runtime_trackers, shared)?;
                if let Some(db) = db_meta {
                    t.set_metadata_fields(
                        Some(db.title.clone()),
                        Some(db.poster.clone()),
                        Some(db.category.clone()),
                        Some(db.data.clone()),
                    );
                    t.set_timestamp(db.timestamp);
                    t.set_size(db.size);
                }
                vac.insert(Arc::clone(&t));
                Ok((t, true))
            }
        }
    }

    /// Adds or retrieves an active torrent (matching Go `apihelper.go::AddTorrent`).
    pub fn add_torrent(
        &self,
        mut spec: TorrentSpec,
        title: &str,
        poster: &str,
        data: &str,
        category: &str,
    ) -> Result<Arc<Torrent>> {
        let shared = self
            .runtime
            .read()
            .as_ref()
            .map(|r| Arc::clone(&r.shared))
            .ok_or_else(|| anyhow::anyhow!("BT client not connected"))?;

        let db_meta = self.store.get_torrent_meta(spec.info_hash);
        if spec.info_bytes.is_none()
            && db_meta.is_some()
            && let Some(db) = self.store.get_torrent(spec.info_hash)
        {
            spec.info_bytes = db.info_bytes;
        }

        let (torr, _) = self.get_or_insert_active(spec, shared, None)?;

        // Populate metadata fields: explicit non-empty request fields take precedence over
        // auto-populated torrent info name (matching Go `apihelper.go`).
        let cur_status = torr.status();
        let new_title = if !title.is_empty() {
            Some(title.to_string())
        } else if cur_status.title.is_empty() {
            db_meta
                .as_ref()
                .filter(|db| !db.title.is_empty())
                .map(|db| db.title.clone())
        } else {
            None
        };
        let new_cat = if !category.is_empty() {
            Some(category.to_string())
        } else if cur_status.category.is_empty() {
            db_meta.as_ref().map(|d| d.category.clone())
        } else {
            None
        };
        let new_poster = if !poster.is_empty() {
            Some(poster.to_string())
        } else if cur_status.poster.is_empty() {
            db_meta.as_ref().map(|d| d.poster.clone())
        } else {
            None
        };
        let new_data = if !data.is_empty() {
            Some(data.to_string())
        } else if cur_status.data.is_empty() {
            db_meta.as_ref().map(|d| d.data.clone())
        } else {
            None
        };
        torr.set_metadata_fields(new_title, new_poster, new_cat, new_data);

        Ok(torr)
    }

    /// Gets a torrent by 40-hex or 32-base32 hash. If only in DB, atomically activates a single
    /// instance and starts `got_info()` in the background.
    pub fn get_torrent(&self, hash_str: &str) -> Option<Arc<Torrent>> {
        let hash = InfoHash::from_hex_or_base32(hash_str)?;
        let timeout_secs = self.config.read().torrent_disconnect_timeout.clamp(1, 60) as u64;
        if let Some(active) = self.torrents.get(&hash)
            && !active.is_closed()
        {
            active.add_expired_time(Duration::from_secs(timeout_secs));
            return Some(Arc::clone(active.value()));
        }

        let db_rec = self.store.get_torrent(hash)?;
        if let Some(shared) = self.runtime.read().as_ref().map(|r| Arc::clone(&r.shared))
            && let Ok((active, created)) =
                self.get_or_insert_active(db_rec.to_spec(), shared, Some(&db_rec))
        {
            active.add_expired_time(Duration::from_secs(timeout_secs));
            if created {
                let bg = Arc::clone(&active);
                tokio::spawn(async move {
                    let _ = bg.got_info().await;
                });
            }
            return Some(active);
        }

        Some(Torrent::from_db_record(&db_rec))
    }

    /// Returns an active torrent (atomically activating from DB if necessary).
    pub async fn get_or_activate_torrent(&self, hash_str: &str) -> Option<Arc<Torrent>> {
        let hash = InfoHash::from_hex_or_base32(hash_str)?;
        if let Some(active) = self.torrents.get(&hash)
            && !active.is_closed()
        {
            return Some(Arc::clone(active.value()));
        }
        let db_rec = self.store.get_torrent(hash)?;
        let shared = self.runtime.read().as_ref().map(|r| Arc::clone(&r.shared))?;
        let (active, created) = self
            .get_or_insert_active(db_rec.to_spec(), shared, Some(&db_rec))
            .ok()?;
        if created {
            if active.meta().is_some() {
                let _ = active.got_info().await;
            } else {
                let bg = Arc::clone(&active);
                tokio::spawn(async move {
                    let _ = bg.got_info().await;
                });
            }
        }
        Some(active)
    }

    /// Updates torrent metadata both in memory and in persistent DB (updates only `torrents_meta`,
    /// never reading or rewriting cold `torrents_info`).
    pub fn set_torrent(
        &self,
        hash_str: &str,
        title: &str,
        poster: &str,
        category: &str,
        data: &str,
    ) -> Option<Arc<Torrent>> {
        let hash = InfoHash::from_hex_or_base32(hash_str)?;
        let active = self.torrents.get(&hash).map(|e| Arc::clone(e.value()));
        let mut db_meta = self.store.get_torrent_meta(hash);

        let resolved_title = if title.is_empty() {
            active
                .as_ref()
                .and_then(|t| t.meta().map(|m| m.name.clone()))
                .or_else(|| db_meta.as_ref().map(|m| m.name.clone()).filter(|n| !n.is_empty()))
                .unwrap_or_default()
        } else {
            title.to_string()
        };

        if let Some(ref t) = active {
            t.set_metadata_fields(
                Some(resolved_title.clone()),
                Some(poster.to_string()),
                Some(category.to_string()),
                if data.is_empty() {
                    None
                } else {
                    Some(data.to_string())
                },
            );
        }

        if let Some(ref mut db) = db_meta {
            db.title = resolved_title;
            db.poster = poster.to_string();
            db.category = category.to_string();
            if !data.is_empty() {
                db.data = data.to_string();
            }
            self.store.update_torrent_meta(db.clone());
        }

        active.or_else(|| {
            db_meta.map(|m| {
                let rec = TorrentDbRecord {
                    info_hash: m.info_hash,
                    trackers: m.trackers,
                    info_bytes: None,
                    display_name: m.display_name,
                    name: m.name,
                    title: m.title,
                    category: m.category,
                    poster: m.poster,
                    data: m.data,
                    timestamp: m.timestamp,
                    size: m.size,
                    file_stats: m.file_stats,
                };
                Torrent::from_db_record(&rec)
            })
        })
    }

    /// Drops a torrent from memory (keeps DB entry intact).
    pub fn drop_torrent(&self, hash_str: &str) -> bool {
        let Some(hash) = InfoHash::from_hex_or_base32(hash_str) else {
            return false;
        };
        if let Some(t) = self.torrents.get(&hash).map(|e| Arc::clone(e.value())) {
            t.close()
        } else {
            false
        }
    }

    /// Removes a torrent from memory and persistent DB.
    pub fn rem_torrent(&self, hash_str: &str) -> bool {
        let cfg = self.config.read().clone();
        if cfg.read_only {
            return false;
        }
        let Some(hash) = InfoHash::from_hex_or_base32(hash_str) else {
            return false;
        };

        let closed = if let Some(t) = self.torrents.get(&hash).map(|e| Arc::clone(e.value())) {
            t.close()
        } else {
            true
        };

        if closed {
            self.store.remove_torrent(hash);
        }
        closed
    }

    /// Closes all active torrents and removes all persisted torrents in a single batch.
    pub fn wipe_torrents(&self) -> usize {
        if self.config.read().read_only {
            return 0;
        }
        let active: Vec<Arc<Torrent>> = self
            .torrents
            .iter()
            .map(|e| Arc::clone(e.value()))
            .collect();
        for t in active {
            t.close();
        }
        self.store.wipe_torrents()
    }

    /// Fast hot-path listing directly from active `self.torrents` + lightweight `torrents_meta`
    /// RAM index — zero `Torrent::from_db_record()` allocations, zero `info_bytes` reads, zero
    /// SHA-1/bencode parsing, and single `status()` call per active torrent.
    pub fn list_torrent_entries(&self) -> Vec<TorrentListEntry> {
        let (enable_virtual_discs, show_raw_disc_files) = {
            let cfg = self.config.read();
            (cfg.enable_virtual_discs, cfg.show_raw_disc_files)
        };
        let disc_resolver = self.disc_resolver.read().clone();

        let mut entries: HashMap<InfoHash, TorrentListEntry> = HashMap::new();

        for active in self.torrents.iter() {
            let hash = *active.key();
            let t = active.value();
            if t.is_closed() {
                continue;
            }
            let status = t.status();
            let raw_file_count = t.meta().map(|m| m.sorted_files.len()).unwrap_or(0);
            let trackers = t.flat_trackers();
            entries.insert(
                hash,
                TorrentListEntry {
                    status,
                    raw_file_count,
                    trackers,
                },
            );
        }

        for meta in self.store.list_torrent_metas() {
            entries.entry(meta.info_hash).or_insert_with(|| {
                let hash_hex = meta.info_hash.to_hex();
                let raw_file_count = meta.file_stats.len();
                let file_stats = if enable_virtual_discs
                    && let Some(ref resolver) = disc_resolver
                    && !meta.file_stats.is_empty()
                {
                    resolver
                        .cached_file_stats(&hash_hex, &meta.file_stats, show_raw_disc_files)
                        .unwrap_or(meta.file_stats)
                } else {
                    meta.file_stats
                };
                let trackers = meta.trackers.into_iter().flatten().collect();
                let status = TorrentStatus {
                    title: meta.title,
                    category: meta.category,
                    poster: meta.poster,
                    data: meta.data,
                    timestamp: meta.timestamp,
                    name: meta.name,
                    hash: hash_hex,
                    stat: TorrentStat::TorrentInDb,
                    stat_string: TorrentStat::TorrentInDb.to_string(),
                    torrent_size: meta.size,
                    file_stats,
                    ..Default::default()
                };
                TorrentListEntry {
                    status,
                    raw_file_count,
                    trackers,
                }
            });
        }

        let mut list: Vec<TorrentListEntry> = entries.into_values().collect();
        list.sort_unstable_by(|a, b| {
            b.status
                .timestamp
                .cmp(&a.status.timestamp)
                .then_with(|| b.status.title.cmp(&a.status.title))
        });
        list
    }

    /// Lists all active + DB torrents, sorted by `timestamp` descending then `title` descending.
    /// Prefer `list_torrent_entries()` on HTTP/API hot paths.
    pub fn list_torrents(&self) -> Vec<Arc<Torrent>> {
        let mut merged: HashMap<InfoHash, Arc<Torrent>> = HashMap::new();
        for entry in self.torrents.iter() {
            merged.insert(*entry.key(), Arc::clone(entry.value()));
        }
        for meta in self.store.list_torrent_metas() {
            merged.entry(meta.info_hash).or_insert_with(|| {
                let rec = TorrentDbRecord {
                    info_hash: meta.info_hash,
                    trackers: meta.trackers,
                    info_bytes: None,
                    display_name: meta.display_name,
                    name: meta.name,
                    title: meta.title,
                    category: meta.category,
                    poster: meta.poster,
                    data: meta.data,
                    timestamp: meta.timestamp,
                    size: meta.size,
                    file_stats: meta.file_stats,
                };
                Torrent::from_db_record(&rec)
            });
        }

        let mut keyed: Vec<(i64, String, Arc<Torrent>)> = merged
            .into_values()
            .map(|t| {
                let st = t.status();
                (st.timestamp, st.title, t)
            })
            .collect();
        keyed.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        keyed.into_iter().map(|(_, _, t)| t).collect()
    }

    /// Persists a torrent record to `TorrentStore` (validating poster URL when changed),
    /// storing canonical raw `name` + `file_stats` and offloading disk I/O to `spawn_blocking`.
    pub async fn save_torrent_to_db(&self, torr: &Torrent) {
        if self.config.read().read_only {
            return;
        }
        let st = torr.status();
        let mut poster = st.poster.clone();
        if !poster.is_empty() {
            let existing = self
                .store
                .get_torrent_meta(torr.hash())
                .map(|r| r.poster)
                .unwrap_or_default();
            if existing != poster {
                let (ok, verified) = check_img_url(&poster).await;
                if !ok || (!existing.is_empty() && !verified) {
                    poster = existing;
                }
            }
        }

        let raw_files = torr.raw_file_stats_vec();
        let canonical_files = if !raw_files.is_empty() {
            raw_files
        } else {
            st.file_stats.clone()
        };

        let data = if st.data.is_empty() {
            serde_json::json!({
                "TorrServer": {
                    "Files": st.file_stats
                }
            })
            .to_string()
        } else {
            st.data.clone()
        };

        let record = TorrentDbRecord {
            info_hash: torr.hash(),
            trackers: torr.trackers(),
            info_bytes: torr.info_bytes(),
            display_name: torr.display_name(),
            name: st.name,
            title: st.title,
            category: st.category,
            poster,
            data,
            timestamp: st.timestamp,
            size: if st.torrent_size > 0 {
                st.torrent_size
            } else {
                torr.length()
            },
            file_stats: canonical_files,
        };

        let store = Arc::clone(&self.store);
        let _ = tokio::task::spawn_blocking(move || {
            store.save_torrent(record);
        })
        .await;
    }

    /// Runs preload on `torr` for `file_id` using configured `cache_size * preload_cache / 100`.
    pub async fn preload(&self, torr: &Arc<Torrent>, file_id: i32) {
        let cfg = self.config.read().clone();
        let size = ((cfg.cache_size as f64) * (cfg.preload_cache as f64) / 100.0) as i64;
        let size = size.min(cfg.cache_size);
        if size > 0 {
            torr.preload(file_id, size).await;
        }
    }

    /// Reads an entire small file from a torrent (verified pieces, max_size guard, cancellation).
    pub async fn read_file(
        &self,
        hash_str: &str,
        file_id: i32,
        max_size: u64,
        cancel: CancellationToken,
    ) -> Result<Vec<u8>> {
        let torr = self
            .get_or_activate_torrent(hash_str)
            .await
            .ok_or_else(|| anyhow::anyhow!("torrent {hash_str:?} not found"))?;
        torr.read_file(file_id, max_size, cancel).await
    }

    pub fn cache_state(&self, hash_str: &str) -> Option<CacheState> {
        let hash = InfoHash::from_hex_or_base32(hash_str)?;
        let torr = self.torrents.get(&hash)?;
        torr.cache_state()
    }

    pub fn open_file_reader(&self, hash_str: &str, file_id_or_path: &str) -> Result<TorrReader> {
        let hash = InfoHash::from_hex_or_base32(hash_str)
            .ok_or_else(|| anyhow::anyhow!("invalid info hash: {hash_str:?}"))?;
        let torr = self
            .torrents
            .get(&hash)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| anyhow::anyhow!("torrent {hash_str:?} not active"))?;
        torr.open_file_reader(file_id_or_path)
    }
}

pub(crate) fn compute_effective_trackers(
    base_trackers: &[Vec<String>],
    retrackers_mode: i32,
    def_trackers: &[String],
    file_trackers: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut push_unique = |raw: &str| {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            out.push(trimmed.to_string());
        }
    };

    match retrackers_mode {
        1 => {
            for tier in base_trackers {
                for u in tier {
                    push_unique(u);
                }
            }
            for u in def_trackers {
                push_unique(u);
            }
        }
        2 => {
            // Remove torrent trackers; trackers.txt below still applies if present.
        }
        3 => {
            for u in def_trackers {
                push_unique(u);
            }
        }
        _ => {
            for tier in base_trackers {
                for u in tier {
                    push_unique(u);
                }
            }
        }
    }

    for u in file_trackers {
        push_unique(u);
    }

    out
}

fn resolve_bind_addr(cfg: &BtConfig) -> SocketAddr {
    if let Some(ref addr_str) = cfg.tor_addr
        && let Ok(addr) = addr_str.parse::<SocketAddr>()
    {
        return addr;
    }
    let ip = if cfg.enable_ipv6 {
        IpAddr::V6(Ipv6Addr::UNSPECIFIED)
    } else {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    };
    SocketAddr::new(ip, cfg.peers_listen_port)
}

async fn handle_incoming_stream(
    mut stream: PeerStream,
    addr: SocketAddr,
    torrents: Arc<DashMap<InfoHash, Arc<Torrent>>>,
    force_encrypt: bool,
) {
    const BT_PROTOCOL_HEADER: &[u8; 20] = b"\x13BitTorrent protocol";
    let mut first20 = [0u8; 20];
    let ok = tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut first20)).await;
    if !matches!(ok, Ok(Ok(_))) {
        return;
    }

    if &first20 == BT_PROTOCOL_HEADER {
        if force_encrypt {
            return;
        }
        let mut hs_buf = [0u8; 68];
        hs_buf[..20].copy_from_slice(&first20);
        let ok2 =
            tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut hs_buf[20..]))
                .await;
        if !matches!(ok2, Ok(Ok(_))) {
            return;
        }
        let Ok((hs, _)) = Handshake::deserialize(&hs_buf) else {
            return;
        };
        let ih = InfoHash(hs.info_hash.0);
        if let Some(entry) = torrents.get(&ih) {
            let torr = Arc::clone(entry.value());
            drop(entry);
            torr.handle_incoming_peer(stream, addr, hs);
        }
        return;
    }

    let active_hashes: Vec<InfoHash> = torrents
        .iter()
        .filter(|e| !e.value().is_closed())
        .map(|e| *e.key())
        .collect();
    if active_hashes.is_empty() {
        return;
    }
    let Ok((matched_ih, mse)) =
        crate::engine::mse::handshake_responder(stream, &first20, &active_hashes, force_encrypt)
            .await
    else {
        return;
    };
    let mut mse_stream = PeerStream::Mse(Box::new(mse));
    let mut hs_buf = [0u8; 68];
    let ok_hs =
        tokio::time::timeout(Duration::from_secs(10), mse_stream.read_exact(&mut hs_buf)).await;
    if !matches!(ok_hs, Ok(Ok(_))) {
        return;
    }
    let Ok((hs, _)) = Handshake::deserialize(&hs_buf) else {
        return;
    };
    if hs.info_hash.0 != matched_ih.0 {
        return;
    }
    if let Some(entry) = torrents.get(&matched_ih) {
        let torr = Arc::clone(entry.value());
        drop(entry);
        torr.handle_incoming_peer(mse_stream, addr, hs);
    }
}
