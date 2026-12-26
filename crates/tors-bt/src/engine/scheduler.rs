//! Piece scheduler (streaming priority + pipelining + endgame + SHA-1 verification),
//! BEP 9 `ut_metadata` assembler, and atomic `TorrentStats`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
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
    blocks: Vec<BlockState>,
}

/// Coordinates piece downloads across all connected peers for a single torrent.
pub struct PieceScheduler {
    meta: Arc<TorrentMetaInfo>,
    cache: Arc<Cache>,
    stats: Arc<TorrentStats>,
    state: Mutex<Vec<PieceDownloadState>>,
    work_notify: Arc<Notify>,
    request_timeout: Duration,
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
                blocks: vec![initial_block; num_blocks],
            });
        }

        let sched = Arc::new(Self {
            meta,
            cache,
            stats,
            state: Mutex::new(pieces),
            work_notify: Arc::new(Notify::new()),
            request_timeout: Duration::from_secs(8),
        });

        // Hook cache priority & eviction callbacks directly into scheduler.
        let s_prio = Arc::downgrade(&sched);
        sched.cache.set_priority_hook(Arc::new(move |piece_id, prio| {
            if let Some(s) = s_prio.upgrade() {
                s.set_piece_priority(piece_id, prio);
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

    pub fn set_piece_priority(&self, piece_id: usize, prio: PiecePriority) {
        let mut guard = self.state.lock();
        if let Some(p) = guard.get_mut(piece_id) {
            let wake = prio > p.priority && !p.complete;
            p.priority = prio;
            drop(guard);
            if wake {
                self.work_notify.notify_waiters();
            }
        }
    }

    pub fn on_piece_evicted(&self, piece_id: usize) {
        let mut guard = self.state.lock();
        if let Some(p) = guard.get_mut(piece_id) {
            p.complete = false;
            for b in &mut p.blocks {
                *b = BlockState::Missing;
            }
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
        peer_inflight: &HashSet<BlockRequest>,
        max_requests: usize,
    ) -> Vec<BlockRequest> {
        if max_requests == 0 {
            return Vec::new();
        }
        let now = Instant::now();
        let mut guard = self.state.lock();

        // Collect candidate pieces with priority > None, not complete, and available at this peer.
        let mut candidates: Vec<(PiecePriority, usize)> = guard
            .iter()
            .enumerate()
            .filter(|(idx, p)| {
                !p.complete
                    && p.priority > PiecePriority::None
                    && peer_has.get(*idx).copied().unwrap_or(false)
            })
            .map(|(idx, p)| (p.priority, idx))
            .collect();

        // Highest priority first, then lowest piece index (sequential streaming order!).
        candidates.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

        let mut picked = Vec::with_capacity(max_requests);

        // Pass 1: pick Missing or timed-out InFlight blocks.
        for &(_, piece_idx) in &candidates {
            if picked.len() >= max_requests {
                break;
            }
            let p_len = self.meta.piece_len(piece_idx);
            let p_state = &mut guard[piece_idx];
            for (blk_idx, bstate) in p_state.blocks.iter_mut().enumerate() {
                if picked.len() >= max_requests {
                    break;
                }
                let can_assign = match *bstate {
                    BlockState::Missing => true,
                    BlockState::InFlight {
                        peer_id: holder,
                        since,
                    } => holder != peer_id && now.duration_since(since) >= self.request_timeout,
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
                    if !peer_inflight.contains(&req) {
                        *bstate = BlockState::InFlight {
                            peer_id,
                            since: now,
                        };
                        picked.push(req);
                    }
                }
            }
        }

        // Pass 2 (Endgame mode): if we still have capacity and there are in-flight blocks
        // on highest-priority pieces owned by other peers, duplicate-request them.
        if picked.len() < max_requests {
            for &(_, piece_idx) in candidates.iter().take(2) {
                if picked.len() >= max_requests {
                    break;
                }
                let p_len = self.meta.piece_len(piece_idx);
                let p_state = &guard[piece_idx];
                for (blk_idx, bstate) in p_state.blocks.iter().enumerate() {
                    if picked.len() >= max_requests {
                        break;
                    }
                    if let BlockState::InFlight { peer_id: holder, .. } = *bstate
                        && holder != peer_id
                    {
                        let begin = (blk_idx * BLOCK_SIZE) as u32;
                        let length = (p_len - blk_idx * BLOCK_SIZE).min(BLOCK_SIZE) as u32;
                        let req = BlockRequest {
                            piece: piece_idx as u32,
                            begin,
                            length,
                        };
                        if !peer_inflight.contains(&req) {
                            picked.push(req);
                        }
                    }
                }
            }
        }

        picked
    }

    /// Releases any blocks currently assigned to a disconnected or choked peer.
    pub fn release_peer_inflight(&self, peer_id: u64) {
        let mut guard = self.state.lock();
        let mut released = false;
        for p in guard.iter_mut() {
            if p.complete {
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
        drop(guard);
        if released {
            self.work_notify.notify_waiters();
        }
    }

    /// Processes a received block from a peer, writes to `Cache`, and verifies SHA-1
    /// once all blocks of the piece have arrived.
    ///
    /// Returns `Some(piece_idx)` if the piece just completed and passed SHA-1 verification.
    pub fn on_block_received(&self, piece_idx: u32, begin: u32, data: &[u8]) -> Option<u32> {
        let idx = piece_idx as usize;
        let off = begin as usize;
        let p_len = self.meta.piece_len(idx);
        if idx >= self.meta.piece_count() || off + data.len() > p_len {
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
        let already_done = {
            let guard = self.state.lock();
            guard.get(idx).is_some_and(|p| {
                p.complete
                    || p.blocks
                        .get(block_idx)
                        .is_some_and(|b| *b == BlockState::Received)
            })
        };
        if already_done {
            self.stats.chunks_read_wasted.fetch_add(1, Ordering::Relaxed);
            return None;
        }

        if self.cache.write_block(idx, off, data).is_err() {
            return None;
        }

        self.stats
            .bytes_read_useful_data
            .fetch_add(data.len() as i64, Ordering::Relaxed);
        self.stats.chunks_read_useful.fetch_add(1, Ordering::Relaxed);

        let all_received = {
            let mut guard = self.state.lock();
            let Some(p) = guard.get_mut(idx) else {
                return None;
            };
            if let Some(slot) = p.blocks.get_mut(block_idx) {
                *slot = BlockState::Received;
            }
            !p.complete && p.blocks.iter().all(|b| *b == BlockState::Received)
        };

        if !all_received {
            return None;
        }

        // Verify SHA-1 hash of the full piece.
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
                }
            }
            self.cache.mark_piece_complete(idx);
            self.work_notify.notify_waiters();
            Some(piece_idx)
        } else {
            tracing::warn!(
                "piece {idx} failed SHA-1 verification for {}; re-downloading",
                self.meta.info_hash
            );
            self.stats.pieces_dirtied_bad.fetch_add(1, Ordering::Relaxed);
            self.cache.mark_piece_not_complete(idx);
            if let Some(p) = self.cache.get_piece(idx) {
                p.release();
            }
            {
                let mut guard = self.state.lock();
                if let Some(p) = guard.get_mut(idx) {
                    p.complete = false;
                    for b in &mut p.blocks {
                        *b = BlockState::Missing;
                    }
                }
            }
            self.work_notify.notify_waiters();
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
