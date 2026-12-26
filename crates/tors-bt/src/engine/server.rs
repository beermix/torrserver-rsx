//! `BtServer` / `TorrentManager`: top-level BitTorrent engine coordinating TCP/uTP listeners,
//! DHT (`librqbit-dht`), LPD (BEP 14), trackers, proxy modes, `torrstor` cache storage,
//! and Go `apihelper.go`-compatible torrent lifecycle operations.

use std::collections::HashMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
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
use crate::engine::lpd::LpdService;
use crate::engine::peer::PeerStream;
use crate::engine::torrent::{EngineShared, Torrent};
use crate::engine::tracker::TrackerClient;
use crate::link::{InfoHash, TorrentSpec};
use crate::state::CacheState;
use crate::utils::{
    IpBlocklist, TokenBucket, TrackersManager, check_img_url, get_trackers_from_file,
    peer_id_random,
};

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
        if cfg.retrackers_mode == 1 || cfg.retrackers_mode == 3 {
            self.trackers_mgr.prefetch();
        }

        let cancel = CancellationToken::new();
        let peer_id = peer_id_random("-qB4390-");
        let storage = Arc::new(CacheStorage::new());
        let blocklist = Arc::new(IpBlocklist::load_from_dir(&cfg.data_path));
        let tracker_client = Arc::new(TrackerClient::new(cfg.proxy.as_ref(), cfg.enable_ipv6)?);
        let total_half_open = Arc::new(Semaphore::new(cfg.total_half_open_conns.max(1)));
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
            let dht_cfg = DhtConfig {
                peer_id: Some(librqbit_core::hash_id::Id20::new(peer_id)),
                bootstrap_addrs: cfg.dht_bootstrap_addrs.clone(),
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

        let (lpd, lpd_rx) = if cfg.enable_lpd {
            match LpdService::start(listen_port, cancel.child_token()) {
                Ok((svc, rx)) => (Some(svc), Some(rx)),
                Err(e) => {
                    tracing::debug!("LPD startup skipped: {e}");
                    (None, None)
                }
            }
        } else {
            (None, None)
        };

        let torrents_ref = Arc::clone(&self.torrents);
        let on_remove = Arc::new(move |hash: InfoHash, inst_id: u64| {
            torrents_ref.remove_if(&hash, |_, v| v.instance_id() == inst_id);
        });

        let responsive_mode = cfg.responsive_mode;
        let disconnect_timeout_secs = cfg.torrent_disconnect_timeout;
        let shared = Arc::new(EngineShared {
            config: cfg,
            peer_id,
            listen_port,
            storage,
            blocklist,
            tracker_client,
            total_half_open,
            dl_limiter,
            ul_limiter,
            dht,
            utp: utp.clone(),
            lpd,
            disc_resolver: self.disc_resolver.read().clone(),
            responsive_mode: AtomicBool::new(responsive_mode),
            disconnect_timeout_secs: AtomicI32::new(disconnect_timeout_secs),
            on_remove,
        });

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
                                handle_incoming_stream(PeerStream::Tcp(stream), addr, tmap).await;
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
                                handle_incoming_stream(PeerStream::Utp(stream), addr, tmap).await;
                            });
                        }
                    }
                }
            });
        }

        // Spawn LPD peer dispatch loop
        if let Some(mut rx) = lpd_rx {
            let torrents = Arc::clone(&self.torrents);
            let c = cancel.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = c.cancelled() => return,
                        Some((ih, peer)) = rx.recv() => {
                            if let Some(t) = torrents.get(&ih) {
                                t.add_peers([peer]);
                            }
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
        let responsive = new_config.responsive_mode;
        let timeout = new_config.torrent_disconnect_timeout;
        *self.config.write() = new_config;
        if let Some(rt) = self.runtime.read().as_ref() {
            rt.shared
                .responsive_mode
                .store(responsive, Ordering::Relaxed);
            rt.shared
                .disconnect_timeout_secs
                .store(timeout, Ordering::Relaxed);
        }
    }

    /// Reconfigures settings, drops all active torrents, and reconnects cleanly.
    pub async fn update_config(self: &Arc<Self>, mut new_config: BtConfig) -> Result<()> {
        new_config.clamp();
        let proxy_for_list = new_config
            .proxy
            .as_ref()
            .filter(|p| p.proxies_http_trackers())
            .map(|p| p.raw_url.clone());
        let custom_url = new_config.trackers_list_url.clone();
        let def_trackers = new_config.default_trackers.clone();
        *self.config.write() = new_config;
        self.trackers_mgr
            .reconfigure(custom_url, def_trackers, proxy_for_list);
        self.disconnect();
        self.connect().await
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
                let t = Torrent::start(spec, shared)?;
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
                let t = Torrent::start(spec, shared)?;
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

        // Apply RetrackersMode (0=none, 1=add, 2=remove, 3=replace)
        match shared.config.retrackers_mode {
            1 => {
                let defs = self.trackers_mgr.get_def_trackers();
                if !defs.is_empty() {
                    spec.trackers.push(defs);
                }
            }
            2 => {
                spec.trackers.clear();
            }
            3 => {
                let defs = self.trackers_mgr.get_def_trackers();
                spec.trackers = if defs.is_empty() {
                    Vec::new()
                } else {
                    vec![defs]
                };
            }
            _ => {}
        }

        let file_trackers = get_trackers_from_file(&shared.config.data_path);
        if !file_trackers.is_empty() {
            spec.trackers.push(file_trackers);
        }

        let db_rec = self.store.get_torrent(spec.info_hash);
        if spec.info_bytes.is_none()
            && let Some(ref db) = db_rec
        {
            spec.info_bytes = db.info_bytes.clone();
        }

        let (torr, _) = self.get_or_insert_active(spec.clone(), shared, None)?;

        // Populate metadata fields: explicit non-empty request fields take precedence over
        // auto-populated torrent info name (matching Go `apihelper.go`).
        let cur_status = torr.status();
        let new_title = if !title.is_empty() {
            Some(title.to_string())
        } else if cur_status.title.is_empty() {
            db_rec
                .as_ref()
                .filter(|db| !db.title.is_empty())
                .map(|db| db.title.clone())
        } else {
            None
        };
        let new_cat = if !category.is_empty() {
            Some(category.to_string())
        } else if cur_status.category.is_empty() {
            db_rec.as_ref().map(|d| d.category.clone())
        } else {
            None
        };
        let new_poster = if !poster.is_empty() {
            Some(poster.to_string())
        } else if cur_status.poster.is_empty() {
            db_rec.as_ref().map(|d| d.poster.clone())
        } else {
            None
        };
        let new_data = if !data.is_empty() {
            Some(data.to_string())
        } else if cur_status.data.is_empty() {
            db_rec.as_ref().map(|d| d.data.clone())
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

    /// Updates torrent metadata both in memory and in persistent DB.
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
        let mut db_rec = self.store.get_torrent(hash);

        let resolved_title = if title.is_empty() {
            active
                .as_ref()
                .and_then(|t| t.meta().map(|m| m.name.clone()))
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

        if let Some(ref mut db) = db_rec {
            db.title = resolved_title;
            db.poster = poster.to_string();
            db.category = category.to_string();
            if !data.is_empty() {
                db.data = data.to_string();
            }
            self.store.save_torrent(db.clone());
        }

        active.or_else(|| db_rec.as_ref().map(Torrent::from_db_record))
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

    /// Removes a torrent from memory, disk cache (if `use_disk`), and persistent DB.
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
            if cfg.use_disk && !cfg.torrents_save_path.as_os_str().is_empty() {
                let dir = cfg.torrents_save_path.join(hash.to_hex());
                let _ = fs::remove_dir_all(dir);
            }
            self.store.remove_torrent(hash);
        }
        closed
    }

    /// Lists all active + DB torrents, sorted by `timestamp` descending then `title` descending.
    pub fn list_torrents(&self) -> Vec<Arc<Torrent>> {
        let mut merged: HashMap<InfoHash, Arc<Torrent>> = HashMap::new();
        for entry in self.torrents.iter() {
            merged.insert(*entry.key(), Arc::clone(entry.value()));
        }
        for db_rec in self.store.list_torrents() {
            merged
                .entry(db_rec.info_hash)
                .or_insert_with(|| Torrent::from_db_record(&db_rec));
        }

        let mut list: Vec<Arc<Torrent>> = merged.into_values().collect();
        list.sort_by(|a, b| {
            let sa = a.status();
            let sb = b.status();
            sb.timestamp
                .cmp(&sa.timestamp)
                .then_with(|| sb.title.cmp(&sa.title))
        });
        list
    }

    /// Persists a torrent record to `TorrentStore` (validating poster URL when changed).
    pub async fn save_torrent_to_db(&self, torr: &Torrent) {
        if self.config.read().read_only {
            return;
        }
        let st = torr.status();
        let spec = torr.spec();
        let mut poster = st.poster.clone();
        if !poster.is_empty() {
            let existing = self
                .store
                .get_torrent(torr.hash())
                .map(|r| r.poster)
                .unwrap_or_default();
            if existing != poster {
                let (ok, verified) = check_img_url(&poster).await;
                if !ok || (!existing.is_empty() && !verified) {
                    poster = existing;
                }
            }
        }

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
            trackers: spec.trackers,
            info_bytes: spec.info_bytes,
            display_name: spec.display_name,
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
        };
        self.store.save_torrent(record);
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
) {
    let mut hs_buf = [0u8; 68];
    let ok = tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut hs_buf)).await;
    if !matches!(ok, Ok(Ok(_))) {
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
}
