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
    pub unchoked_peers: AtomicI32,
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
    InFlight {
        peer_id: u64,
        since: Instant,
        hedges: u8,
        last_hedged: Option<Instant>,
    },
    Received,
}

const MAX_BLOCK_HEDGES: u8 = 1;
/// Hedge `Now` blocks once the piece is near completion (avoids duplicating healthy WAN pipelines).
const NOW_ENDGAME_REMAINING_BLOCKS: usize = 24;
/// Delay before hedging a `Now` block held by a brand-new peer with no measured throughput yet.
const UNPROVEN_HOLDER_HEDGE_AFTER: Duration = Duration::from_millis(700);

struct PieceDownloadState {
    priority: PiecePriority,
    complete: bool,
    verifying: bool,
    generation: u64,
    first_block: usize,
    num_blocks: usize,
    received_blocks: usize,
    contributors: HashSet<u64>,
    exclusive_peer: Option<u64>,
    exclusive_last_progress: Option<Instant>,
    exclusive_since: Option<Instant>,
    /// Lazily allocated only while a piece is actively downloading (0 bytes when idle/complete).
    blocks: Vec<BlockState>,
}

impl PieceDownloadState {
    fn ensure_blocks(&mut self) -> &mut [BlockState] {
        if self.blocks.is_empty() && self.num_blocks > 0 {
            let init = if self.complete {
                BlockState::Received
            } else {
                BlockState::Missing
            };
            self.blocks = vec![init; self.num_blocks];
        }
        &mut self.blocks
    }

    fn reset_blocks_and_free(&mut self) {
        self.blocks = Vec::new();
    }
}

struct SchedulerState {
    pieces: Vec<PieceDownloadState>,
    /// Sorted list of active `(priority, piece_idx)` (highest priority first, then lowest idx).
    /// Avoids scanning all pieces (e.g. 10,000+ in 4K remuxes) on every block arrival.
    active_pieces: Vec<(PiecePriority, usize)>,
}

impl SchedulerState {
    fn sync_active_piece(&mut self, idx: usize) {
        let Some(p) = self.pieces.get(idx) else {
            return;
        };
        let want = !p.complete && !p.verifying && p.priority > PiecePriority::None;
        if let Some(pos) = self.active_pieces.iter().position(|&(_, i)| i == idx) {
            if !want {
                self.active_pieces.swap_remove(pos);
                self.active_pieces
                    .sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                return;
            }
            if self.active_pieces[pos].0 == p.priority {
                return;
            }
            self.active_pieces[pos].0 = p.priority;
            self.active_pieces
                .sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        } else if want {
            self.active_pieces.push((p.priority, idx));
            self.active_pieces
                .sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        }
    }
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
    state: Mutex<SchedulerState>,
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
            pieces.push(PieceDownloadState {
                priority: PiecePriority::None,
                complete,
                verifying: false,
                generation: 0,
                first_block: 0,
                num_blocks,
                received_blocks: if complete { num_blocks } else { 0 },
                contributors: HashSet::new(),
                exclusive_peer: None,
                exclusive_last_progress: None,
                exclusive_since: None,
                blocks: Vec::new(),
            });
        }

        let sched = Arc::new(Self {
            meta,
            cache,
            stats,
            state: Mutex::new(SchedulerState {
                pieces,
                active_pieces: Vec::with_capacity(32),
            }),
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
            now_hedge_after: Duration::from_millis(500),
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
            let mut st = self.state.lock();
            for pid in piece_ids {
                if let Some(p) = st.pieces.get_mut(pid) {
                    p.verifying = false;
                }
                st.sync_active_piece(pid);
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
            let mut st = self.state.lock();
            if let Some(p) = st.pieces.get_mut(piece_id) {
                let old_prio = p.priority;
                let old_first = p.first_block;
                p.priority = prio;

                if prio == PiecePriority::Now {
                    let max_blk = p.num_blocks.saturating_sub(1);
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
                        if p.received_blocks == 0 {
                            p.reset_blocks_and_free();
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
                st.sync_active_piece(piece_id);
            }
        }
        if wake {
            self.bump_work();
        }
    }

    pub fn on_piece_evicted(&self, piece_id: usize) {
        let mut st = self.state.lock();
        if let Some(p) = st.pieces.get_mut(piece_id) {
            p.generation = p.generation.wrapping_add(1);
            p.complete = false;
            p.verifying = false;
            p.first_block = 0;
            p.received_blocks = 0;
            p.contributors.clear();
            p.exclusive_peer = None;
            p.exclusive_last_progress = None;
            p.exclusive_since = None;
            p.reset_blocks_and_free();
            st.sync_active_piece(piece_id);
            drop(st);
            self.bump_work();
        }
    }

    /// Returns true if an in-flight block should be cancelled (piece completed, deprioritized,
    /// owned by another peer in paranoid mode, or block already received).
    pub fn should_cancel_block(&self, req: &BlockRequest) -> bool {
        let st = self.state.lock();
        Self::is_block_stale_locked(&st.pieces, req)
    }

    /// Batched version of `should_cancel_block` + timeout scan + in-flight release under a single
    /// lock acquisition (at most one `bump_work()` call instead of one per cancelled block).
    /// Returns `(req, was_timeout)` pairs that should be cancelled on the wire.
    pub fn collect_and_release_stale_blocks(
        &self,
        peer_id: u64,
        inflight: &HashMap<BlockRequest, Instant>,
        now: Instant,
        timeout: Duration,
    ) -> Vec<(BlockRequest, bool)> {
        if inflight.is_empty() {
            return Vec::new();
        }
        let mut to_cancel = Vec::new();
        let mut released_any = false;
        {
            let mut st = self.state.lock();
            for (&req, &sent_at) in inflight {
                let stale = Self::is_block_stale_locked(&st.pieces, &req);
                let timed_out = now.duration_since(sent_at) >= timeout;
                if stale || timed_out {
                    let was_timeout = timed_out && !stale;
                    if was_timeout
                        && let Some(p) = st.pieces.get_mut(req.piece as usize)
                        && !p.complete
                    {
                        let blk_idx = (req.begin as usize) / BLOCK_SIZE;
                        if let Some(b) = p.blocks.get_mut(blk_idx)
                            && matches!(*b, BlockState::InFlight { peer_id: holder, .. } if holder == peer_id)
                        {
                            *b = BlockState::Missing;
                            released_any = true;
                        }
                    }
                    to_cancel.push((req, was_timeout));
                }
            }
        }
        if released_any {
            self.bump_work();
        }
        to_cancel
    }

    #[inline]
    fn is_block_stale_locked(pieces: &[PieceDownloadState], req: &BlockRequest) -> bool {
        let Some(p) = pieces.get(req.piece as usize) else {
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
            let mut st = self.state.lock();
            if let Some(p) = st.pieces.get_mut(req.piece as usize)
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
        let st = self.state.lock();
        st.active_pieces
            .iter()
            .any(|&(_, idx)| peer_has.get(idx).copied().unwrap_or(false))
    }

    /// Builds our current bitfield bytes for sending to newly connected peers.
    pub fn our_bitfield(&self) -> Vec<u8> {
        let st = self.state.lock();
        let num_bytes = st.pieces.len().div_ceil(8);
        let mut bf = vec![0u8; num_bytes];
        for (idx, p) in st.pieces.iter().enumerate() {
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
            let mut st = self.state.lock();
            if st.active_pieces.is_empty() {
                return picked;
            }
            let speeds = self.peer_speeds.lock();
            let peer_bps = speeds.get(&peer_id).copied().unwrap_or(0.0);

            // Split active pieces into Now vs non-Now (already sorted by priority desc, idx asc).
            let now_end = st
                .active_pieces
                .iter()
                .position(|&(prio, _)| prio != PiecePriority::Now)
                .unwrap_or(st.active_pieces.len());

            let assign_from_range = |st: &mut SchedulerState,
                                     range: std::ops::Range<usize>,
                                     picked: &mut Vec<BlockRequest>,
                                     to_clear: &mut Vec<usize>| {
                for pos in range {
                    if picked.len() >= max_requests {
                        break;
                    }
                    let (prio, piece_idx) = st.active_pieces[pos];
                    if !peer_has.get(piece_idx).copied().unwrap_or(false) {
                        continue;
                    }
                    let p_len = self.meta.piece_len(piece_idx);
                    let p_state = &mut st.pieces[piece_idx];
                    if p_state.complete || p_state.verifying {
                        continue;
                    }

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
                                    let owner_bps = speeds.get(&owner).copied().unwrap_or(0.0);
                                    peer_bps > 512_000.0 && owner_bps < peer_bps * 0.20
                                } else {
                                    false
                                };
                                if stalled || slow_now {
                                    p_state.generation = p_state.generation.wrapping_add(1);
                                    p_state.verifying = true;
                                    p_state.received_blocks = 0;
                                    p_state.exclusive_peer = None;
                                    p_state.exclusive_last_progress = None;
                                    p_state.exclusive_since = None;
                                    p_state.contributors.clear();
                                    p_state.reset_blocks_and_free();
                                    to_clear.push(piece_idx);
                                }
                                continue;
                            }
                        } else {
                            let mixed = !p_state.contributors.is_empty()
                                && !(p_state.contributors.len() == 1
                                    && p_state.contributors.contains(&peer_id));
                            if mixed {
                                p_state.generation = p_state.generation.wrapping_add(1);
                                p_state.verifying = true;
                                p_state.received_blocks = 0;
                                p_state.contributors.clear();
                                p_state.reset_blocks_and_free();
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
                    let num_blocks = p_state.num_blocks;
                    let start_blk = p_state.first_block.min(num_blocks.saturating_sub(1));
                    let blocks = p_state.ensure_blocks();
                    for step in 0..num_blocks {
                        if picked.len() >= max_requests {
                            break;
                        }
                        let blk_idx = (start_blk + step) % num_blocks;
                        let bstate = &mut blocks[blk_idx];
                        let can_assign = match *bstate {
                            BlockState::Missing => true,
                            BlockState::InFlight {
                                peer_id: holder,
                                since,
                                ..
                            } => {
                                !paranoid
                                    && holder != peer_id
                                    && now.duration_since(since) >= timeout
                            }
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
                                    hedges: 0,
                                    last_hedged: None,
                                };
                                picked.push(req);
                            }
                        }
                    }
                }
            };

            // Phase 1A: Missing / timed-out blocks of PiecePriority::Now pieces.
            assign_from_range(&mut st, 0..now_end, &mut picked, &mut to_clear);

            // Phase 1B: Targeted straggler hedging on PiecePriority::Now pieces BEFORE moving
            // to Next/Readahead. Strictly bounded to MAX_BLOCK_HEDGES=1 per block (and only for
            // proven-slow holders or aged/endgame blocks) so 50+ peers never flood duplicate blocks.
            if !paranoid && picked.len() < max_requests && now_end > 0 {
                for pos in 0..now_end {
                    if picked.len() >= max_requests {
                        break;
                    }
                    let (_, piece_idx) = st.active_pieces[pos];
                    if !peer_has.get(piece_idx).copied().unwrap_or(false) {
                        continue;
                    }
                    let p_len = self.meta.piece_len(piece_idx);
                    let p_state = &mut st.pieces[piece_idx];
                    if p_state.complete
                        || p_state.verifying
                        || p_state.exclusive_peer.is_some()
                        || p_state.blocks.is_empty()
                    {
                        continue;
                    }
                    let remaining_blocks = p_state.num_blocks.saturating_sub(p_state.received_blocks);
                    let in_endgame_tail = remaining_blocks <= NOW_ENDGAME_REMAINING_BLOCKS;
                    let num_blocks = p_state.blocks.len();
                    let start_blk = p_state.first_block.min(num_blocks.saturating_sub(1));
                    for step in 0..num_blocks {
                        if picked.len() >= max_requests {
                            break;
                        }
                        let blk_idx = (start_blk + step) % num_blocks;
                        if let BlockState::InFlight {
                            peer_id: holder,
                            since,
                            hedges,
                            last_hedged,
                        } = &mut p_state.blocks[blk_idx]
                            && *holder != peer_id
                        {
                            let holder_bps = speeds.get(holder).copied().unwrap_or(0.0);
                            let proven_slow_holder = peer_bps > 256_000.0
                                && holder_bps > 0.0
                                && holder_bps < peer_bps * 0.35;
                            let unproven_holder = peer_bps > 256_000.0 && holder_bps == 0.0;
                            let threshold = if proven_slow_holder {
                                self.fast_hedge_after
                            } else if in_endgame_tail {
                                self.now_hedge_after
                            } else if unproven_holder {
                                UNPROVEN_HOLDER_HEDGE_AFTER
                            } else {
                                self.now_request_timeout
                            };
                            let eligible_age = now.duration_since(*since) >= threshold;
                            let eligible_cap = *hedges < MAX_BLOCK_HEDGES
                                || last_hedged.is_some_and(|t| {
                                    now.duration_since(t) >= self.now_request_timeout
                                });
                            if !eligible_age || !eligible_cap {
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
                                *hedges = hedges.saturating_add(1);
                                *last_hedged = Some(now);
                                picked.push(req);
                            }
                        }
                    }
                }
            }

            // Phase 1C: Missing / timed-out blocks of Next / Readahead / High / Normal pieces.
            let total_active = st.active_pieces.len();
            assign_from_range(&mut st, now_end..total_active, &mut picked, &mut to_clear);

            // Phase 2 (Endgame): when no Missing blocks remain in the active window, hedge
            // remaining InFlight blocks of the top 2 active pieces (bounded by MAX_BLOCK_HEDGES).
            if !paranoid && picked.len() < max_requests {
                let top_n = total_active.min(2);
                for pos in 0..top_n {
                    if picked.len() >= max_requests {
                        break;
                    }
                    let (_, piece_idx) = st.active_pieces[pos];
                    if !peer_has.get(piece_idx).copied().unwrap_or(false) {
                        continue;
                    }
                    let p_len = self.meta.piece_len(piece_idx);
                    let p_state = &mut st.pieces[piece_idx];
                    if p_state.complete
                        || p_state.verifying
                        || p_state.exclusive_peer.is_some()
                        || p_state.blocks.is_empty()
                    {
                        continue;
                    }
                    let num_blocks = p_state.blocks.len();
                    let start_blk = p_state.first_block.min(num_blocks.saturating_sub(1));
                    for step in 0..num_blocks {
                        if picked.len() >= max_requests {
                            break;
                        }
                        let blk_idx = (start_blk + step) % num_blocks;
                        if let BlockState::InFlight {
                            peer_id: holder,
                            since,
                            hedges,
                            last_hedged,
                        } = &mut p_state.blocks[blk_idx]
                            && *holder != peer_id
                        {
                            if now.duration_since(*since) < self.now_hedge_after {
                                continue;
                            }
                            let eligible_cap = *hedges < MAX_BLOCK_HEDGES
                                || last_hedged.is_some_and(|t| {
                                    now.duration_since(t) >= self.now_request_timeout
                                });
                            if !eligible_cap {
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
                                *hedges = hedges.saturating_add(1);
                                *last_hedged = Some(now);
                                picked.push(req);
                            }
                        }
                    }
                }
            }

            for &pid in &to_clear {
                st.sync_active_piece(pid);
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
            let mut st = self.state.lock();
            if paranoid {
                for (pid, p) in st.pieces.iter_mut().enumerate() {
                    if p.complete || p.verifying {
                        continue;
                    }
                    if p.exclusive_peer == Some(peer_id) {
                        p.exclusive_peer = None;
                        p.exclusive_last_progress = None;
                        p.exclusive_since = None;
                        released = true;
                        p.generation = p.generation.wrapping_add(1);
                        p.verifying = true;
                        p.received_blocks = 0;
                        p.contributors.clear();
                        p.reset_blocks_and_free();
                        to_clear.push(pid);
                        continue;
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
            } else {
                // Fast path: non-active pieces already have all InFlight blocks cleared on priority=None.
                let active_ids: Vec<usize> = st.active_pieces.iter().map(|&(_, pid)| pid).collect();
                for pid in active_ids {
                    let p = &mut st.pieces[pid];
                    if p.complete || p.verifying {
                        continue;
                    }
                    if p.exclusive_peer == Some(peer_id) {
                        p.exclusive_peer = None;
                        p.exclusive_last_progress = None;
                        p.exclusive_since = None;
                        released = true;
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
            for &pid in &to_clear {
                st.sync_active_piece(pid);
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
            let st = self.state.lock();
            let Some(p) = st.pieces.get(idx) else {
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
            let mut st = self.state.lock();
            let Some(p) = st.pieces.get_mut(idx) else {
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
            let blocks = p.ensure_blocks();
            if let Some(slot) = blocks.get_mut(block_idx)
                && *slot != BlockState::Received
            {
                *slot = BlockState::Received;
                p.received_blocks += 1;
            }
            p.contributors.insert(peer_id);
            if p.exclusive_peer == Some(peer_id) {
                p.exclusive_last_progress = Some(Instant::now());
            }
            if !p.complete && !p.verifying && p.received_blocks == p.num_blocks {
                p.verifying = true;
                st.sync_active_piece(idx);
                true
            } else {
                false
            }
        };

        if !all_received {
            return None;
        }

        // Verify SHA-1 hash in-place (zero 4-16 MiB copy in RAM mode) while `verifying == true`.
        let valid = self
            .cache
            .get_piece(idx)
            .is_some_and(|p| p.verify_with(|buf| self.meta.verify_piece(idx, buf)));

        if valid {
            self.stats.pieces_dirtied_good.fetch_add(1, Ordering::Relaxed);
            {
                let mut st = self.state.lock();
                if let Some(p) = st.pieces.get_mut(idx) {
                    p.complete = true;
                    p.verifying = false;
                    p.exclusive_peer = None;
                    p.exclusive_last_progress = None;
                    p.exclusive_since = None;
                    p.contributors.clear();
                    p.reset_blocks_and_free();
                }
                st.sync_active_piece(idx);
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
                let mut st = self.state.lock();
                for p in st.pieces.iter_mut() {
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
                let mut st = self.state.lock();
                if let Some(p) = st.pieces.get_mut(idx) {
                    p.generation = p.generation.wrapping_add(1);
                }
            }
            self.cache.release_piece_keep_priority(idx);
            let contribs: Vec<u64> = {
                let mut st = self.state.lock();
                let Some(p) = st.pieces.get_mut(idx) else {
                    return None;
                };
                p.generation = p.generation.wrapping_add(1);
                p.complete = false;
                p.verifying = false;
                p.received_blocks = 0;
                p.exclusive_peer = None;
                p.exclusive_last_progress = None;
                p.exclusive_since = None;
                p.reset_blocks_and_free();
                let out = p.contributors.drain().collect();
                st.sync_active_piece(idx);
                out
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

    /// Releases an in-flight metadata piece request (e.g. on BEP 9 `Reject`) so another peer can retry immediately.
    pub fn release_piece(&self, piece: u32) {
        self.inner.lock().requested.remove(&piece);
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
    fn metadata_assembler_release_piece_allows_immediate_retry() {
        let asm = MetadataAssembler::new(InfoHash([0xAB; 20]));
        asm.set_total_size(BLOCK_SIZE * 2);
        assert_eq!(asm.next_piece_to_request(), Some(0));
        assert_eq!(asm.next_piece_to_request(), Some(1));
        assert_eq!(asm.next_piece_to_request(), None);
        asm.release_piece(0);
        assert_eq!(asm.next_piece_to_request(), Some(0));
    }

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
        assert_eq!(sched.state.lock().pieces[7].exclusive_peer, Some(10));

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
            sched.state.lock().pieces[7].exclusive_peer,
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

    #[test]
    fn now_straggler_hedges_before_readahead_and_caps_concurrent_hedges() {
        let piece_len = 2 * BLOCK_SIZE;
        let num_pieces = 4;
        let payload = vec![0x7Au8; piece_len * num_pieces];
        let tbytes =
            build_single_file_torrent_bytes("hedge_now.mkv", &payload, piece_len as u32, None);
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
        let sched = PieceScheduler::new(meta, cache, stats);

        sched.set_piece_priority(0, PiecePriority::Now);
        sched.set_piece_priority(1, PiecePriority::Next);
        sched.set_piece_priority(2, PiecePriority::Readahead);
        let has_all = vec![true; num_pieces];

        // Slow peer 1 grabs both blocks of Now piece 0.
        sched.report_peer_speed(1, 50_000.0);
        let slow_picked = sched.pick_blocks(1, &has_all, &HashMap::new(), 2);
        assert_eq!(slow_picked.len(), 2);
        assert!(slow_picked.iter().all(|b| b.piece == 0));

        // Age piece 0 blocks past fast_hedge_after (200ms) but below now_request_timeout (1500ms).
        {
            let mut st = sched.state.lock();
            let old = Instant::now() - Duration::from_millis(250);
            for b in &mut st.pieces[0].blocks {
                if let BlockState::InFlight { since, .. } = b {
                    *since = old;
                }
            }
        }

        // Fast peer 2 MUST hedge piece 0 BEFORE touching Next/Readahead piece 1/2!
        sched.report_peer_speed(2, 2_000_000.0);
        let fast2_picked = sched.pick_blocks(2, &has_all, &HashMap::new(), 2);
        assert_eq!(fast2_picked.len(), 2);
        assert!(
            fast2_picked.iter().all(|b| b.piece == 0),
            "fast peer should hedge Now stragglers before Readahead, got {fast2_picked:?}"
        );

        // Fast peer 3 must NOT pile a 2nd hedge on piece 0 (MAX_BLOCK_HEDGES = 1);
        // it should move on to piece 1 (Next) to prevent duplicate-block storms across 50+ peers.
        sched.report_peer_speed(3, 2_000_000.0);
        let fast3_picked = sched.pick_blocks(3, &has_all, &HashMap::new(), 2);
        assert_eq!(fast3_picked.len(), 2);
        assert!(
            fast3_picked.iter().all(|b| b.piece == 1),
            "3rd peer should respect MAX_BLOCK_HEDGES=1 and move to Next piece 1, got {fast3_picked:?}"
        );
    }

    #[test]
    fn unproven_zero_speed_holder_hedges_before_now_timeout() {
        // Large piece (> NOW_ENDGAME_REMAINING_BLOCKS) where an unproven peer (ewma_bps == 0)
        // grabs blocks and stalls; a proven fast peer must NOT hedge at 350ms (normal WAN RTT)
        // but MUST hedge at 750ms (>= 700ms UNPROVEN_HOLDER_HEDGE_AFTER, << 1500ms timeout).
        let piece_len = 64 * BLOCK_SIZE;
        let payload = vec![0x55u8; piece_len * 2];
        let tbytes = build_single_file_torrent_bytes("unproven.mkv", &payload, piece_len as u32, None);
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
        let sched = PieceScheduler::new(meta, cache, stats);

        sched.set_piece_priority(0, PiecePriority::Now);
        sched.set_piece_priority(1, PiecePriority::Readahead);
        let has_all = vec![true; 2];

        // Peer 1 has NOT reported any speed yet (holder_bps == 0.0) and grabs all 64 blocks.
        let picked1 = sched.pick_blocks(1, &has_all, &HashMap::new(), 64);
        assert_eq!(picked1.len(), 64);

        // At 350ms (normal WAN RTT), fast peer 2 must NOT wastefully duplicate peer 1's blocks.
        {
            let mut st = sched.state.lock();
            let recent = Instant::now() - Duration::from_millis(350);
            for b in &mut st.pieces[0].blocks {
                if let BlockState::InFlight { since, .. } = b {
                    *since = recent;
                }
            }
        }
        sched.report_peer_speed(2, 2_000_000.0);
        let picked_early = sched.pick_blocks(2, &has_all, &HashMap::new(), 16);
        assert!(picked_early.iter().all(|b| b.piece == 1));

        // At 750ms (>= 700ms UNPROVEN_HOLDER_HEDGE_AFTER, << 1500ms timeout), fast peer 2 hedges Now piece 0.
        {
            let mut st = sched.state.lock();
            let stale = Instant::now() - Duration::from_millis(750);
            for b in &mut st.pieces[0].blocks {
                if let BlockState::InFlight { since, .. } = b {
                    *since = stale;
                }
            }
        }
        let picked2 = sched.pick_blocks(2, &has_all, &HashMap::new(), 16);
        assert_eq!(picked2.len(), 16);
        assert!(picked2.iter().all(|b| b.piece == 0));
    }

    #[test]
    fn collect_and_release_stale_blocks_batches_completed_and_timed_out() {
        let piece_len = 2 * BLOCK_SIZE;
        let payload = vec![0x33u8; piece_len * 2];
        let tbytes =
            build_single_file_torrent_bytes("stale_batch.mkv", &payload, piece_len as u32, None);
        let spec = parse_from_bytes(&tbytes).unwrap();
        let meta = Arc::new(
            TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
                .unwrap(),
        );
        let cfg = BtConfig::default();
        let cache = Cache::new(spec.info_hash, piece_len as u64, payload.len() as u64, &cfg);
        let stats = Arc::new(TorrentStats::default());
        let sched = PieceScheduler::new(meta, cache, stats);

        sched.set_piece_priority(0, PiecePriority::Now);
        sched.set_piece_priority(1, PiecePriority::Next);

        // Assign piece 1 block 0 to peer 1 so timeout release restores it to Missing.
        let has_only_1 = vec![false, true];
        let assigned = sched.pick_blocks(1, &has_only_1, &HashMap::new(), 1);
        assert_eq!(assigned.len(), 1);

        let now = Instant::now();
        let mut inflight = HashMap::new();
        let r_done = BlockRequest {
            piece: 0,
            begin: 0,
            length: BLOCK_SIZE as u32,
        };
        let r_timeout = assigned[0];
        let r_fresh = BlockRequest {
            piece: 1,
            begin: BLOCK_SIZE as u32,
            length: BLOCK_SIZE as u32,
        };
        inflight.insert(r_done, now);
        inflight.insert(r_timeout, now - Duration::from_secs(10));
        inflight.insert(r_fresh, now);

        // Complete r_done block so it becomes stale.
        assert_eq!(
            sched.on_block_received(1, 0, 0, &payload[..BLOCK_SIZE]),
            None
        );

        let stale = sched.collect_and_release_stale_blocks(1, &inflight, now, Duration::from_secs(6));
        assert_eq!(stale.len(), 2);
        assert!(stale.contains(&(r_done, false)));
        assert!(stale.contains(&(r_timeout, true)));
        assert_eq!(sched.state.lock().pieces[1].blocks[0], BlockState::Missing);
    }

    #[test]
    fn lazy_scheduler_blocks_zero_upfront_and_freed_on_complete_or_evict() {
        let piece_len = 2 * BLOCK_SIZE;
        let payload = vec![0x77u8; piece_len * 8];
        let tbytes =
            build_single_file_torrent_bytes("lazy_blocks.mkv", &payload, piece_len as u32, None);
        let spec = parse_from_bytes(&tbytes).unwrap();
        let meta = Arc::new(
            TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
                .unwrap(),
        );
        let cfg = BtConfig::default();
        let cache = Cache::new(spec.info_hash, piece_len as u64, payload.len() as u64, &cfg);
        let stats = Arc::new(TorrentStats::default());
        let sched = PieceScheduler::new(meta, cache, stats);

        // Zero upfront BlockState allocation for all pieces.
        {
            let st = sched.state.lock();
            assert!(st.pieces.iter().all(|p| p.blocks.capacity() == 0));
        }

        // Prioritizing alone does not allocate; pick_blocks allocates only for the picked piece.
        sched.set_piece_priority(2, PiecePriority::Now);
        {
            let st = sched.state.lock();
            assert!(st.pieces.iter().all(|p| p.blocks.capacity() == 0));
        }
        let has_all = vec![true; 8];
        let picked = sched.pick_blocks(1, &has_all, &HashMap::new(), 4);
        assert_eq!(picked.len(), 2);
        {
            let st = sched.state.lock();
            assert!(st.pieces[2].blocks.capacity() > 0);
            for (i, p) in st.pieces.iter().enumerate() {
                if i != 2 {
                    assert_eq!(p.blocks.capacity(), 0);
                }
            }
        }

        // Completing SHA-1 verification frees `blocks` back to 0 capacity.
        assert_eq!(
            sched.on_block_received(1, 2, 0, &payload[..BLOCK_SIZE]),
            None
        );
        assert_eq!(
            sched.on_block_received(1, 2, BLOCK_SIZE as u32, &payload[BLOCK_SIZE..piece_len]),
            Some(2)
        );
        {
            let st = sched.state.lock();
            assert_eq!(st.pieces[2].blocks.capacity(), 0);
            assert!(st.pieces[2].complete);
        }

        // Eviction keeps `blocks` freed.
        sched.on_piece_evicted(2);
        {
            let st = sched.state.lock();
            assert_eq!(st.pieces[2].blocks.capacity(), 0);
            assert!(!st.pieces[2].complete);
        }

        // Deprioritizing a piece with 0 received blocks also frees `blocks`.
        sched.set_piece_priority(2, PiecePriority::None);
        sched.set_piece_priority(4, PiecePriority::Next);
        let picked4 = sched.pick_blocks(1, &has_all, &HashMap::new(), 1);
        assert_eq!(picked4[0].piece, 4);
        assert!(sched.state.lock().pieces[4].blocks.capacity() > 0);
        sched.set_piece_priority(4, PiecePriority::None);
        assert_eq!(sched.state.lock().pieces[4].blocks.capacity(), 0);
    }
}
