//! Piece scheduler (streaming priority + pipelining + endgame + SHA-1 verification),
//! BEP 9 `ut_metadata` assembler, and atomic `TorrentStats`.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio::sync::Notify;

use crate::cache::{BLOCK_SIZE, Cache};
use crate::link::{InfoHash, TorrentMetaInfo};
use crate::state::PiecePriority;

/// Atomic per-torrent transfer & peer telemetry matching Go `torrent.Stats()`.
#[derive(Debug, Default)]
pub struct TorrentStats {
    pub bytes_written: AtomicI64,
    pub bytes_written_data: AtomicI64,
    pub bytes_read: AtomicI64,
    pub bytes_read_data: AtomicI64,
    pub bytes_read_useful_data: AtomicI64,
    pub chunks_written: AtomicI64,
    pub chunks_read: AtomicI64,
    pub chunks_read_useful: AtomicI64,
    pub chunks_read_wasted: AtomicI64,
    pub pieces_dirtied_good: AtomicI64,
    pub pieces_dirtied_bad: AtomicI64,

    pub total_peers: AtomicI32,
    pub pending_peers: AtomicI32,
    pub active_peers: AtomicI32,
    pub connected_seeders: AtomicI32,
    pub half_open_peers: AtomicI32,
}

/// Identifies a 16 KiB block inside a piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockRequest {
    pub piece: u32,
    pub begin: u32,
    pub length: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockState {
    Missing,
    InFlight { peer_id: u64, since: Instant },
    Received,
}

struct PieceDownloadState {
    priority: PiecePriority,
    complete: bool,
    verifying: bool,
    generation: u64,
    first_block: usize,
    contributors: HashSet<u64>,
    exclusive_peer: Option<u64>,
    exclusive_last_progress: Option<Instant>,
    exclusive_since: Option<Instant>,
    blocks: Vec<BlockState>,
}

struct ParanoidState {
    active: bool,
    good_since_fail: u32,
    last_fail_at: Option<Instant>,
}

type BanHook = Arc<dyn Fn(IpAddr) + Send + Sync>;

const PARANOID_EXIT_GOOD_PIECES: u32 = 6;
const PARANOID_EXIT_QUIET_SECS: u64 = 15;
const PARANOID_OWNER_STALL_SECS: u64 = 3;

/// Coordinates piece downloads across all connected peers for a single torrent.
pub struct PieceScheduler {
    meta: Arc<TorrentMetaInfo>,
    cache: Arc<Cache>,
    stats: Arc<TorrentStats>,
    state: Mutex<Vec<PieceDownloadState>>,
    peer_addrs: Mutex<HashMap<u64, SocketAddr>>,
    banned_peers: Mutex<HashSet<u64>>,
    ban_hook: RwLock<Option<BanHook>>,
    paranoid_state: Mutex<ParanoidState>,
    work_notify: Arc<Notify>,
    work_version: AtomicU64,
    peer_speeds: Mutex<HashMap<u64, f64>>,
    request_timeout: Duration,
    now_request_timeout: Duration,
    now_hedge_after: Duration,
    fast_hedge_after: Duration,
}

impl PieceScheduler {
    pub fn new(
        meta: Arc<TorrentMetaInfo>,
        cache: Arc<Cache>,
        stats: Arc<TorrentStats>,
    ) -> Arc<Self> {
        let piece_count = meta.piece_count();
        let mut pieces = Vec::with_capacity(piece_count);
        for id in 0..piece_count {
            let p_len = meta.piece_len(id);
            let num_blocks = p_len.div_ceil(BLOCK_SIZE).max(1);
            let complete = cache.is_piece_complete(id);
            let initial_block = if complete {
                BlockState::Received
            } else {
                BlockState::Missing
            };
            pieces.push(PieceDownloadState {
                priority: PiecePriority::None,
                complete,
                verifying: false,
                generation: 0,
                first_block: 0,
                contributors: HashSet::new(),
                exclusive_peer: None,
                exclusive_last_progress: None,
                exclusive_since: None,
                blocks: vec![initial_block; num_blocks],
            });
        }

        let sched = Arc::new(Self {
            meta,
            cache,
            stats,
            state: Mutex::new(pieces),
            peer_addrs: Mutex::new(HashMap::new()),
            banned_peers: Mutex::new(HashSet::new()),
            ban_hook: RwLock::new(None),
            paranoid_state: Mutex::new(ParanoidState {
                active: false,
                good_since_fail: 0,
                last_fail_at: None,
            }),
            work_notify: Arc::new(Notify::new()),
            work_version: AtomicU64::new(0),
            peer_speeds: Mutex::new(HashMap::new()),
            request_timeout: Duration::from_secs(6),
            now_request_timeout: Duration::from_millis(1500),
            now_hedge_after: Duration::from_millis(400),
            fast_hedge_after: Duration::from_millis(200),
        });

        // Hook cache priority & eviction callbacks directly into scheduler.
        let s_prio = Arc::downgrade(&sched);
        sched
            .cache
            .set_priority_hook(Arc::new(move |piece_id, prio, start_block| {
                if let Some(s) = s_prio.upgrade() {
                    s.set_piece_priority_with_start(piece_id, prio, start_block);
                }
            }));
        let s_evict = Arc::downgrade(&sched);
        sched.cache.set_evict_hook(Arc::new(move |piece_id| {
            if let Some(s) = s_evict.upgrade() {
                s.on_piece_evicted(piece_id);
            }
        }));

        sched
    }

    pub fn meta(&self) -> &Arc<TorrentMetaInfo> {
        &self.meta
    }

    pub fn cache(&self) -> &Arc<Cache> {
        &self.cache
    }

    pub fn stats(&self) -> &Arc<TorrentStats> {
        &self.stats
    }

    pub fn work_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.work_notify)
    }

    pub fn work_version(&self) -> u64 {
        self.work_version.load(Ordering::Acquire)
    }

    pub fn report_peer_speed(&self, peer_id: u64, ewma_bps: f64) {
        self.peer_speeds.lock().insert(peer_id, ewma_bps);
    }

    pub fn remove_peer_speed(&self, peer_id: u64) {
        self.peer_speeds.lock().remove(&peer_id);
    }

    pub fn register_peer(&self, peer_id: u64, addr: SocketAddr) {
        self.peer_addrs.lock().insert(peer_id, addr);
    }

    pub fn unregister_peer(&self, peer_id: u64) {
        self.peer_addrs.lock().remove(&peer_id);
    }

    pub fn set_ban_hook(&self, hook: BanHook) {
        *self.ban_hook.write() = Some(hook);
    }

    pub fn is_peer_banned(&self, peer_id: u64) -> bool {
        self.banned_peers.lock().contains(&peer_id)
    }

    pub fn is_paranoid(&self) -> bool {
        self.paranoid_state.lock().active
    }

    fn clear_pieces_safely(&self, piece_ids: Vec<usize>) {
        if piece_ids.is_empty() {
            return;
        }
        for pid in &piece_ids {
            self.cache.release_piece_keep_priority(*pid);
        }
        {
            let mut guard = self.state.lock();
            for pid in piece_ids {
                if let Some(p) = guard.get_mut(pid) {
                    p.verifying = false;
                }
            }
        }
        self.bump_work();
    }

    fn bump_work(&self) {
        self.work_version.fetch_add(1, Ordering::Release);
        self.work_notify.notify_waiters();
    }

    pub fn set_piece_priority(&self, piece_id: usize, prio: PiecePriority) {
        self.set_piece_priority_with_start(piece_id, prio, 0);
    }

    pub fn set_piece_priority_with_start(
        &self,
        piece_id: usize,
        prio: PiecePriority,
        start_block: usize,
    ) {
        let mut wake = false;
        {
            let mut guard = self.state.lock();
            if let Some(p) = guard.get_mut(piece_id) {
                let old_prio = p.priority;
                let old_first = p.first_block;
                p.priority = prio;

                if prio == PiecePriority::Now {
                    let max_blk = p.blocks.len().saturating_sub(1);
                    p.first_block = start_block.min(max_blk);
                    if !p.complete && (prio > old_prio || p.first_block != old_first) {
                        wake = true;
                    }
                } else if prio == PiecePriority::None {
                    p.first_block = 0;
                    if !p.complete {
                        for b in &mut p.blocks {
                            if matches!(*b, BlockState::InFlight { .. }) {
                                *b = BlockState::Missing;
                                wake = true;
                            }
                        }
                    }
                    if old_prio != PiecePriority::None {
                        wake = true;
                    }
                } else {
                    p.first_block = 0;
                    if !p.complete && prio > old_prio {
                        wake = true;
                    }
                }
            }
        }
        if wake {
            self.bump_work();
        }
    }

    pub fn on_piece_evicted(&self, piece_id: usize) {
        let mut guard = self.state.lock();
        if let Some(p) = guard.get_mut(piece_id) {
            p.generation = p.generation.wrapping_add(1);
            p.complete = false;
            p.verifying = false;
            p.first_block = 0;
            p.contributors.clear();
            p.exclusive_peer = None;
            p.exclusive_last_progress = None;
            p.exclusive_since = None;
            for b in &mut p.blocks {
                *b = BlockState::Missing;
            }
            drop(guard);
            self.bump_work();
        }
    }

    /// Returns true if an in-flight block should be cancelled (piece completed, deprioritized,
    /// owned by another peer in paranoid mode, or block already received).
    pub fn should_cancel_block(&self, req: &BlockRequest) -> bool {
        let guard = self.state.lock();
        let Some(p) = guard.get(req.piece as usize) else {
            return true;
        };
        if p.complete || p.verifying || p.priority == PiecePriority::None {
            return true;
        }
        let blk_idx = (req.begin as usize) / BLOCK_SIZE;
        p.blocks
            .get(blk_idx)
            .is_some_and(|b| *b == BlockState::Received)
    }

    /// Releases a single block assigned to `peer_id` without disturbing other peers or received data.
    pub fn release_single_block(&self, peer_id: u64, req: &BlockRequest) {
        let mut released = false;
        {
            let mut guard = self.state.lock();
            if let Some(p) = guard.get_mut(req.piece as usize)
                && !p.complete
            {
                let blk_idx = (req.begin as usize) / BLOCK_SIZE;
                if let Some(b) = p.blocks.get_mut(blk_idx)
                    && matches!(*b, BlockState::InFlight { peer_id: holder, .. } if holder == peer_id)
                {
                    *b = BlockState::Missing;
                    released = true;
                }
            }
        }
        if released {
            self.bump_work();
        }
    }

    /// Returns true if a peer with `peer_has` bitfield has at least one wanted piece.
    pub fn is_interested_in(&self, peer_has: &[bool]) -> bool {
        let guard = self.state.lock();
        guard.iter().enumerate().any(|(idx, p)| {
            !p.complete
                && p.priority > PiecePriority::None
                && peer_has.get(idx).copied().unwrap_or(false)
        })
    }

    /// Builds our current bitfield bytes for sending to newly connected peers.
    pub fn our_bitfield(&self) -> Vec<u8> {
        let guard = self.state.lock();
        let num_bytes = guard.len().div_ceil(8);
        let mut bf = vec![0u8; num_bytes];
        for (idx, p) in guard.iter().enumerate() {
            if p.complete {
                bf[idx / 8] |= 1 << (7 - (idx % 8));
            }
        }
        bf
    }

    /// Picks up to `max_requests` blocks to pipeline to `peer_id` given its available pieces
    /// and its already in-flight requests.
    pub fn pick_blocks(
        &self,
        peer_id: u64,
        peer_has: &[bool],
        peer_inflight: &HashMap<BlockRequest, Instant>,
        max_requests: usize,
    ) -> Vec<BlockRequest> {
        if max_requests == 0 || self.is_peer_banned(peer_id) {
            return Vec::new();
        }
        let paranoid = self.paranoid_state.lock().active;
        let now = Instant::now();
        let mut to_clear: Vec<usize> = Vec::new();
        let mut picked = Vec::with_capacity(max_requests);

        {
            let mut guard = self.state.lock();

            // Collect candidate pieces with priority > None, not complete/verifying, and available at this peer.
            let mut candidates: Vec<(PiecePriority, usize)> = guard
                .iter()
                .enumerate()
                .filter(|(idx, p)| {
                    !p.complete
                        && !p.verifying
                        && p.priority > PiecePriority::None
                        && peer_has.get(*idx).copied().unwrap_or(false)
                })
                .map(|(idx, p)| (p.priority, idx))
                .collect();

            // Highest priority first, then lowest piece index (sequential streaming order!).
            candidates.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

            // Pass 1: pick Missing or timed-out InFlight blocks (cycling from `first_block`).
            for &(prio, piece_idx) in &candidates {
                if picked.len() >= max_requests {
                    break;
                }
                let p_len = self.meta.piece_len(piece_idx);
                let p_state = &mut guard[piece_idx];

                if paranoid {
                    if let Some(owner) = p_state.exclusive_peer {
                        if owner != peer_id {
                            let stalled = p_state.exclusive_last_progress.is_some_and(|t| {
                                now.duration_since(t)
                                    >= Duration::from_secs(PARANOID_OWNER_STALL_SECS)
                            });
                            let slow_now = if !stalled
                                && prio == PiecePriority::Now
                                && p_state.exclusive_since.is_some_and(|t| {
                                    now.duration_since(t) >= Duration::from_secs(4)
                                })
                            {
                                let speeds = self.peer_speeds.lock();
                                let peer_bps = speeds.get(&peer_id).copied().unwrap_or(0.0);
                                let owner_bps = speeds.get(&owner).copied().unwrap_or(0.0);
                                peer_bps > 512_000.0 && owner_bps < peer_bps * 0.20
                            } else {
                                false
                            };
                            if stalled || slow_now {
                                // Owner stalled or too slow on Now piece: cleanly reset before switching.
                                p_state.generation = p_state.generation.wrapping_add(1);
                                p_state.verifying = true;
                                p_state.exclusive_peer = None;
                                p_state.exclusive_last_progress = None;
                                p_state.exclusive_since = None;
                                p_state.contributors.clear();
                                for b in &mut p_state.blocks {
                                    *b = BlockState::Missing;
                                }
                                to_clear.push(piece_idx);
                            }
                            continue;
                        }
                    } else {
                        let mixed = !p_state.contributors.is_empty()
                            && !(p_state.contributors.len() == 1
                                && p_state.contributors.contains(&peer_id));
                        if mixed {
                            // Never mix blocks from multiple peers in paranoid mode: reset first.
                            p_state.generation = p_state.generation.wrapping_add(1);
                            p_state.verifying = true;
                            p_state.contributors.clear();
                            for b in &mut p_state.blocks {
                                *b = BlockState::Missing;
                            }
                            to_clear.push(piece_idx);
                            continue;
                        }
                        p_state.exclusive_peer = Some(peer_id);
                        p_state.exclusive_last_progress = Some(now);
                        p_state.exclusive_since = Some(now);
                    }
                }

                let timeout = if prio == PiecePriority::Now {
                    self.now_request_timeout
                } else {
                    self.request_timeout
                };
                let num_blocks = p_state.blocks.len();
                let start_blk = p_state.first_block.min(num_blocks.saturating_sub(1));
                for step in 0..num_blocks {
                    if picked.len() >= max_requests {
                        break;
                    }
                    let blk_idx = (start_blk + step) % num_blocks;
                    let bstate = &mut p_state.blocks[blk_idx];
                    let can_assign = match *bstate {
                        BlockState::Missing => true,
                        BlockState::InFlight {
                            peer_id: holder,
                            since,
                        } => !paranoid && holder != peer_id && now.duration_since(since) >= timeout,
                        BlockState::Received => false,
                    };
                    if can_assign {
                        let begin = (blk_idx * BLOCK_SIZE) as u32;
                        let length = (p_len - blk_idx * BLOCK_SIZE).min(BLOCK_SIZE) as u32;
                        let req = BlockRequest {
                            piece: piece_idx as u32,
                            begin,
                            length,
                        };
                        if !peer_inflight.contains_key(&req) {
                            *bstate = BlockState::InFlight {
                                peer_id,
                                since: now,
                            };
                            picked.push(req);
                        }
                    }
                }
            }

            // Pass 2 (Endgame / hedging): disabled in paranoid mode so each piece stays single-peer.
            if !paranoid && picked.len() < max_requests {
                let peer_bps = self
                    .peer_speeds
                    .lock()
                    .get(&peer_id)
                    .copied()
                    .unwrap_or(0.0);
                for &(prio, piece_idx) in candidates.iter().take(2) {
                    if picked.len() >= max_requests {
                        break;
                    }
                    let p_len = self.meta.piece_len(piece_idx);
                    let p_state = &guard[piece_idx];
                    if p_state.exclusive_peer.is_some() {
                        continue;
                    }
                    let num_blocks = p_state.blocks.len();
                    let start_blk = p_state.first_block.min(num_blocks.saturating_sub(1));
                    let hedge_pass = if prio == PiecePriority::Now { 2 } else { 1 };
                    for pass in 0..hedge_pass {
                        for step in 0..num_blocks {
                            if picked.len() >= max_requests {
                                break;
                            }
                            let blk_idx = (start_blk + step) % num_blocks;
                            if let BlockState::InFlight {
                                peer_id: holder,
                                since,
                            } = p_state.blocks[blk_idx]
                                && holder != peer_id
                            {
                                let holder_bps =
                                    if prio == PiecePriority::Now && peer_bps > 256_000.0 {
                                        self.peer_speeds
                                            .lock()
                                            .get(&holder)
                                            .copied()
                                            .unwrap_or(0.0)
                                    } else {
                                        f64::MAX
                                    };
                                let threshold = if prio == PiecePriority::Now
                                    && peer_bps > 256_000.0
                                    && holder_bps < peer_bps * 0.35
                                {
                                    self.fast_hedge_after
                                } else {
                                    self.now_hedge_after
                                };
                                let old_enough = now.duration_since(since) >= threshold;
                                if prio == PiecePriority::Now && pass == 0 && !old_enough {
                                    continue;
                                }
                                if prio == PiecePriority::Now && pass == 1 && old_enough {
                                    continue;
                                }
                                let begin = (blk_idx * BLOCK_SIZE) as u32;
                                let length = (p_len - blk_idx * BLOCK_SIZE).min(BLOCK_SIZE) as u32;
                                let req = BlockRequest {
                                    piece: piece_idx as u32,
                                    begin,
                                    length,
                                };
                                if !peer_inflight.contains_key(&req) && !picked.contains(&req) {
                                    picked.push(req);
                                }
                            }
                        }
                    }
                }
            }
        }

        self.clear_pieces_safely(to_clear);
        picked
    }

    /// Releases any blocks currently assigned to a disconnected, choked, or banned peer.
    pub fn release_peer_inflight(&self, peer_id: u64) {
        self.remove_peer_speed(peer_id);
        let paranoid = self.paranoid_state.lock().active;
        let mut to_clear: Vec<usize> = Vec::new();
        let mut released = false;
        {
            let mut guard = self.state.lock();
            for (pid, p) in guard.iter_mut().enumerate() {
                if p.complete || p.verifying {
                    continue;
                }
                if p.exclusive_peer == Some(peer_id) {
                    p.exclusive_peer = None;
                    p.exclusive_last_progress = None;
                    p.exclusive_since = None;
                    released = true;
                    if paranoid {
                        p.generation = p.generation.wrapping_add(1);
                        p.verifying = true;
                        p.contributors.clear();
                        for b in &mut p.blocks {
                            *b = BlockState::Missing;
                        }
                        to_clear.push(pid);
                        continue;
                    }
                }
                for b in &mut p.blocks {
                    if let BlockState::InFlight {
                        peer_id: holder, ..
                    } = *b
                        && holder == peer_id
                    {
                        *b = BlockState::Missing;
                        released = true;
                    }
                }
            }
        }
        self.clear_pieces_safely(to_clear);
        if released {
            self.bump_work();
        }
    }

    /// Processes a received block from `peer_id`, writes to `Cache`, and verifies SHA-1
    /// once all blocks of the piece have arrived.
    ///
    /// Returns `Some(piece_idx)` if the piece just completed and passed SHA-1 verification.
    pub fn on_block_received(
        &self,
        peer_id: u64,
        piece_idx: u32,
        begin: u32,
        data: &[u8],
    ) -> Option<u32> {
        if self.cache.is_closed() || self.is_peer_banned(peer_id) {
            return None;
        }
        let idx = piece_idx as usize;
        let off = begin as usize;
        let p_len = self.meta.piece_len(idx);
        if idx >= self.meta.piece_count() || off >= p_len || off % BLOCK_SIZE != 0 {
            self.stats.chunks_read_wasted.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let expected_len = (p_len - off).min(BLOCK_SIZE);
        if data.len() != expected_len {
            self.stats.chunks_read_wasted.fetch_add(1, Ordering::Relaxed);
            return None;
        }

        self.stats
            .bytes_read
            .fetch_add(data.len() as i64, Ordering::Relaxed);
        self.stats
            .bytes_read_data
            .fetch_add(data.len() as i64, Ordering::Relaxed);
        self.stats.chunks_read.fetch_add(1, Ordering::Relaxed);

        let block_idx = off / BLOCK_SIZE;
        let piece_gen = {
            let guard = self.state.lock();
            let Some(p) = guard.get(idx) else {
                return None;
            };
            if p.complete
                || p.verifying
                || p.exclusive_peer.is_some_and(|owner| owner != peer_id)
                || p.blocks
                    .get(block_idx)
                    .is_some_and(|b| *b == BlockState::Received)
            {
                self.stats.chunks_read_wasted.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            p.generation
        };

        if self.cache.write_block(idx, off, data).is_err() {
            return None;
        }

        let all_received = {
            let mut guard = self.state.lock();
            let Some(p) = guard.get_mut(idx) else {
                return None;
            };
            if p.generation != piece_gen
                || p.complete
                || p.verifying
                || p.exclusive_peer.is_some_and(|owner| owner != peer_id)
            {
                self.stats.chunks_read_wasted.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            self.stats
                .bytes_read_useful_data
                .fetch_add(data.len() as i64, Ordering::Relaxed);
            self.stats.chunks_read_useful.fetch_add(1, Ordering::Relaxed);
            if let Some(slot) = p.blocks.get_mut(block_idx) {
                *slot = BlockState::Received;
            }
            p.contributors.insert(peer_id);
            if p.exclusive_peer == Some(peer_id) {
                p.exclusive_last_progress = Some(Instant::now());
            }
            if !p.complete && !p.verifying && p.blocks.iter().all(|b| *b == BlockState::Received) {
                p.verifying = true;
                true
            } else {
                false
            }
        };

        if !all_received {
            return None;
        }

        // Verify SHA-1 hash of the full piece while `verifying == true` blocks concurrent writes/resets.
        let piece_data = self.cache.get_piece(idx).and_then(|p| p.read_full());
        let valid = piece_data
            .as_deref()
            .is_some_and(|buf| self.meta.verify_piece(idx, buf));

        if valid {
            self.stats.pieces_dirtied_good.fetch_add(1, Ordering::Relaxed);
            {
                let mut guard = self.state.lock();
                if let Some(p) = guard.get_mut(idx) {
                    p.complete = true;
                    p.verifying = false;
                    p.exclusive_peer = None;
                    p.exclusive_last_progress = None;
                    p.exclusive_since = None;
                    p.contributors.clear();
                }
            }
            let exited_paranoid = {
                let mut ps = self.paranoid_state.lock();
                if ps.active {
                    ps.good_since_fail += 1;
                    let quiet_enough = ps.last_fail_at.is_some_and(|t| {
                        t.elapsed() >= Duration::from_secs(PARANOID_EXIT_QUIET_SECS)
                    });
                    if ps.good_since_fail >= PARANOID_EXIT_GOOD_PIECES && quiet_enough {
                        ps.active = false;
                        ps.good_since_fail = 0;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            };
            if exited_paranoid {
                tracing::info!(
                    "exiting paranoid mode for {} after clean piece streak",
                    self.meta.info_hash
                );
                let mut guard = self.state.lock();
                for p in guard.iter_mut() {
                    p.exclusive_peer = None;
                    p.exclusive_last_progress = None;
                    p.exclusive_since = None;
                }
            }
            self.cache.mark_piece_complete(idx);
            self.bump_work();
            Some(piece_idx)
        } else {
            tracing::warn!(
                "piece {idx} failed SHA-1 verification for {}; re-downloading",
                self.meta.info_hash
            );
            self.stats.pieces_dirtied_bad.fetch_add(1, Ordering::Relaxed);
            {
                let mut guard = self.state.lock();
                if let Some(p) = guard.get_mut(idx) {
                    p.generation = p.generation.wrapping_add(1);
                }
            }
            self.cache.release_piece_keep_priority(idx);
            let contribs: Vec<u64> = {
                let mut guard = self.state.lock();
                let Some(p) = guard.get_mut(idx) else {
                    return None;
                };
                p.generation = p.generation.wrapping_add(1);
                p.complete = false;
                p.verifying = false;
                p.exclusive_peer = None;
                p.exclusive_last_progress = None;
                p.exclusive_since = None;
                for b in &mut p.blocks {
                    *b = BlockState::Missing;
                }
                p.contributors.drain().collect()
            };

            {
                let mut ps = self.paranoid_state.lock();
                if !ps.active {
                    tracing::warn!(
                        "entering paranoid single-peer mode for {} after SHA-1 mismatch on piece {idx}",
                        self.meta.info_hash
                    );
                }
                ps.active = true;
                ps.good_since_fail = 0;
                ps.last_fail_at = Some(Instant::now());
            }

            if contribs.len() == 1 {
                let bad_id = contribs[0];
                let newly_banned = self.banned_peers.lock().insert(bad_id);
                if newly_banned {
                    let addr = self.peer_addrs.lock().get(&bad_id).copied();
                    match addr {
                        Some(a) => {
                            tracing::warn!(
                                "banning corrupt peer {a} (piece {idx} failed SHA-1 solo for {})",
                                self.meta.info_hash
                            );
                            if let Some(hook) = self.ban_hook.read().clone() {
                                hook(a.ip());
                            }
                        }
                        None => {
                            tracing::warn!(
                                "banning corrupt peer_id={bad_id} (piece {idx} failed SHA-1 solo for {})",
                                self.meta.info_hash
                            );
                        }
                    }
                    self.release_peer_inflight(bad_id);
                }
            }

            self.bump_work();
            None
        }
    }
}

/// Collaborative BEP 9 `ut_metadata` piece assembler for magnet links.
pub struct MetadataAssembler {
    expected_hash: InfoHash,
    inner: Mutex<MetadataAssemblerState>,
}

struct MetadataAssemblerState {
    total_size: Option<usize>,
    pieces: HashMap<u32, Vec<u8>>,
    requested: HashMap<u32, Instant>,
    completed: Option<Vec<u8>>,
}

impl MetadataAssembler {
    pub fn new(expected_hash: InfoHash) -> Self {
        Self {
            expected_hash,
            inner: Mutex::new(MetadataAssemblerState {
                total_size: None,
                pieces: HashMap::new(),
                requested: HashMap::new(),
                completed: None,
            }),
        }
    }

    pub fn set_total_size(&self, total_size: usize) {
        if total_size == 0 || total_size > 32 * 1024 * 1024 {
            return;
        }
        let mut st = self.inner.lock();
        if st.total_size.is_none() {
            st.total_size = Some(total_size);
        }
    }

    pub fn is_complete(&self) -> bool {
        self.inner.lock().completed.is_some()
    }

    pub fn next_piece_to_request(&self) -> Option<u32> {
        let mut st = self.inner.lock();
        if st.completed.is_some() {
            return None;
        }
        let total_size = st.total_size?;
        let total_pieces = total_size.div_ceil(BLOCK_SIZE) as u32;
        let now = Instant::now();
        for piece in 0..total_pieces {
            if st.pieces.contains_key(&piece) {
                continue;
            }
            if let Some(ts) = st.requested.get(&piece)
                && now.duration_since(*ts) < Duration::from_secs(5)
            {
                continue;
            }
            st.requested.insert(piece, now);
            return Some(piece);
        }
        None
    }

    /// Stores a received metadata piece. Returns `Some(info_bytes)` when all pieces
    /// are assembled and match `expected_hash`.
    pub fn on_piece(&self, piece: u32, total_size: usize, data: Vec<u8>) -> Option<Vec<u8>> {
        if total_size == 0 || total_size > 32 * 1024 * 1024 {
            return None;
        }
        let mut st = self.inner.lock();
        if let Some(ref done) = st.completed {
            return Some(done.clone());
        }
        if st.total_size.is_none() {
            st.total_size = Some(total_size);
        }
        let expected_total = st.total_size?;
        if expected_total != total_size {
            return None;
        }
        let total_pieces = expected_total.div_ceil(BLOCK_SIZE) as u32;
        if piece >= total_pieces {
            return None;
        }
        st.pieces.insert(piece, data);
        if st.pieces.len() as u32 != total_pieces {
            return None;
        }

        let mut assembled = Vec::with_capacity(expected_total);
        for i in 0..total_pieces {
            assembled.extend_from_slice(st.pieces.get(&i)?);
        }
        if assembled.len() != expected_total {
            st.pieces.clear();
            st.requested.clear();
            return None;
        }

        if InfoHash::from_info_bytes(&assembled) == self.expected_hash {
            st.completed = Some(assembled.clone());
            Some(assembled)
        } else {
            // Hash mismatch — reset and retry from another peer
            st.pieces.clear();
            st.requested.clear();
            st.total_size = None;
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::build_single_file_torrent_bytes;
    use crate::config::BtConfig;
    use crate::link::parse_from_bytes;

    #[test]
    fn paranoid_exit_clears_exclusive_peer_and_unblocks_piece() {
        let piece_len = 2 * BLOCK_SIZE;
        let num_pieces = 8;
        let mut payload = vec![0u8; piece_len * num_pieces];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = ((i * 37 + 13) & 0xFF) as u8;
        }
        let tbytes =
            build_single_file_torrent_bytes("paranoid_exit.mkv", &payload, piece_len as u32, None);
        let spec = parse_from_bytes(&tbytes).unwrap();
        let meta = Arc::new(
            TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
                .unwrap(),
        );
        let cfg = BtConfig {
            cache_size: 4 << 20,
            ..Default::default()
        };
        let cache = Cache::new(spec.info_hash, piece_len as u64, payload.len() as u64, &cfg);
        let stats = Arc::new(TorrentStats::default());
        let sched = PieceScheduler::new(meta, Arc::clone(&cache), Arc::clone(&stats));

        for pid in 0..num_pieces {
            sched.set_piece_priority(pid, PiecePriority::Normal);
        }
        // Trigger paranoid mode with a bad solo piece 0.
        let zeros = vec![0u8; BLOCK_SIZE];
        assert_eq!(sched.on_block_received(1, 0, 0, &zeros), None);
        assert_eq!(sched.on_block_received(1, 0, BLOCK_SIZE as u32, &zeros), None);
        assert!(sched.is_paranoid());

        // Assign exclusive ownership of piece 7 to peer 10 (simulating a stalled/slow peer).
        let mut has_only_7 = vec![false; num_pieces];
        has_only_7[7] = true;
        let picked = sched.pick_blocks(10, &has_only_7, &HashMap::new(), 2);
        assert_eq!(picked.len(), 2);
        assert_eq!(sched.state.lock()[7].exclusive_peer, Some(10));

        // Age `last_fail_at` past the quiet window so completing 6 clean pieces exits paranoid mode.
        sched.paranoid_state.lock().last_fail_at =
            Some(Instant::now() - Duration::from_secs(PARANOID_EXIT_QUIET_SECS + 1));

        for pid in 1..=6 {
            let base = pid * piece_len;
            assert_eq!(
                sched.on_block_received(20, pid as u32, 0, &payload[base..base + BLOCK_SIZE]),
                None
            );
            assert_eq!(
                sched.on_block_received(
                    20,
                    pid as u32,
                    BLOCK_SIZE as u32,
                    &payload[base + BLOCK_SIZE..base + piece_len]
                ),
                Some(pid as u32)
            );
        }

        assert!(!sched.is_paranoid(), "should have exited paranoid mode");
        assert_eq!(
            sched.state.lock()[7].exclusive_peer,
            None,
            "exiting paranoid mode must clear exclusive_peer on incomplete pieces"
        );

        // Another peer (20) must now be able to complete piece 7 without wasted blocks!
        let wasted_before = stats.chunks_read_wasted.load(Ordering::Relaxed);
        let base7 = 7 * piece_len;
        assert_eq!(
            sched.on_block_received(20, 7, 0, &payload[base7..base7 + BLOCK_SIZE]),
            None
        );
        assert_eq!(
            sched.on_block_received(
                20,
                7,
                BLOCK_SIZE as u32,
                &payload[base7 + BLOCK_SIZE..base7 + piece_len]
            ),
            Some(7)
        );
        assert_eq!(
            stats.chunks_read_wasted.load(Ordering::Relaxed),
            wasted_before,
            "blocks for piece 7 must not be rejected as wasted after paranoid exit"
        );
    }
}
