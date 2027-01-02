//! `torrstor` sliding-window RAM/disk streaming cache.
//!
//! 1:1 port of Go `server/torr/storage/torrstor/{cache,diskpiece,mempiece,piece,ranges,reader,storage}.go`,
//! plus zero-reader fast-path `is_piece_complete` / `read_complete_piece_range` for `tors-disc`
//! and atomic `max_concurrent_readers` telemetry.

pub mod piece;
pub mod ranges;
pub mod reader;
pub mod stream_buffer;

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, AtomicUsize, Ordering};

use parking_lot::{Mutex, RwLock};
use tokio::sync::Notify;

use crate::config::BtConfig;
use crate::link::InfoHash;
use crate::state::{CacheState, ItemState, PiecePriority, ReaderState};

pub use piece::{BLOCK_SIZE, MemPiece, Piece};
pub use ranges::{PieceRange, in_ranges, is_id_in_file_be, is_id_in_file_be_capped, merge_ranges};
pub use reader::{SyncTorrReader, TorrReader};
pub use stream_buffer::BufferedStreamReader;

use reader::{ReaderShared, update_max_atomic};

type PriorityCallback = Arc<dyn Fn(usize, PiecePriority, usize) + Send + Sync>;
type EvictCallback = Arc<dyn Fn(usize) + Send + Sync>;

/// Per-torrent sliding-window RAM/disk cache.
pub struct Cache {
    hash: InfoHash,
    capacity: AtomicI64,
    /// Eviction accounting: sum of piece `mem_cost()` (allocated RAM buffers in RAM mode).
    filled: AtomicI64,
    /// Live logical bytes currently stored across all pieces (matches Go `CacheState.Filled`).
    live_filled: AtomicI64,
    piece_length: u64,
    piece_count: usize,
    total_length: u64,

    reader_read_ahead: AtomicI32,
    connections_limit: AtomicUsize,

    pieces: RwLock<Option<Arc<Vec<Arc<Piece>>>>>,
    readers: RwLock<Option<HashMap<u64, Arc<ReaderShared>>>>,
    prefetch_protected: RwLock<Vec<PieceRange>>,
    next_reader_id: AtomicU64,
    active_readers: AtomicUsize,
    max_concurrent_readers: AtomicUsize,

    is_remove: AtomicBool,
    is_closed: AtomicBool,
    mu_remove: Mutex<()>,
    mu_prio: Mutex<()>,

    close_notify: Arc<Notify>,
    priority_hook: RwLock<Option<PriorityCallback>>,
    evict_hook: RwLock<Option<EvictCallback>>,
}

impl Cache {
    pub fn new(
        hash: InfoHash,
        piece_length: u64,
        total_length: u64,
        config: &BtConfig,
    ) -> Arc<Self> {
        let piece_count = if total_length == 0 || piece_length == 0 {
            0
        } else {
            total_length.div_ceil(piece_length) as usize
        };
        let capacity = if config.cache_size <= 0 {
            (piece_length as i64).saturating_mul(4)
        } else {
            config.cache_size
        };

        let mut pieces = Vec::with_capacity(piece_count);
        for id in 0..piece_count {
            let p_len = if id + 1 == piece_count {
                let rem = total_length % piece_length;
                if rem == 0 {
                    piece_length as usize
                } else {
                    rem as usize
                }
            } else {
                piece_length as usize
            };

            pieces.push(Arc::new(Piece::new_mem(id, p_len)));
        }

        let cache = Arc::new(Self {
            hash,
            capacity: AtomicI64::new(capacity),
            filled: AtomicI64::new(0),
            live_filled: AtomicI64::new(0),
            piece_length,
            piece_count,
            total_length,
            reader_read_ahead: AtomicI32::new(config.reader_read_ahead.clamp(5, 100)),
            connections_limit: AtomicUsize::new(config.connections_limit.max(1)),
            pieces: RwLock::new(Some(Arc::new(pieces))),
            readers: RwLock::new(Some(HashMap::new())),
            prefetch_protected: RwLock::new(Vec::new()),
            next_reader_id: AtomicU64::new(1),
            active_readers: AtomicUsize::new(0),
            max_concurrent_readers: AtomicUsize::new(0),
            is_remove: AtomicBool::new(false),
            is_closed: AtomicBool::new(false),
            mu_remove: Mutex::new(()),
            mu_prio: Mutex::new(()),
            close_notify: Arc::new(Notify::new()),
            priority_hook: RwLock::new(None),
            evict_hook: RwLock::new(None),
        });

        // Start priority watchdog if inside a Tokio runtime (matches Go `priorityWatchdog`).
        if tokio::runtime::Handle::try_current().is_ok() {
            let weak = Arc::downgrade(&cache);
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let Some(c) = weak.upgrade() else {
                        return;
                    };
                    if c.is_closed() {
                        return;
                    }
                    if c.get_use_readers() > 0 {
                        c.get_rem_pieces();
                    }
                    if c.filled() > c.capacity() {
                        c.clean_pieces();
                    }
                }
            });
        }

        cache
    }

    pub fn set_priority_hook(&self, cb: PriorityCallback) {
        *self.priority_hook.write() = Some(cb);
    }

    pub fn set_evict_hook(&self, cb: EvictCallback) {
        *self.evict_hook.write() = Some(cb);
    }

    pub fn hash(&self) -> InfoHash {
        self.hash
    }

    pub fn capacity(&self) -> i64 {
        self.capacity.load(Ordering::Acquire)
    }

    pub fn filled(&self) -> i64 {
        self.filled.load(Ordering::Acquire)
    }

    pub fn live_filled(&self) -> i64 {
        self.live_filled.load(Ordering::Acquire).max(0)
    }

    pub fn piece_length(&self) -> u64 {
        self.piece_length
    }

    pub fn piece_count(&self) -> usize {
        self.piece_count
    }

    pub fn total_length(&self) -> u64 {
        self.total_length
    }

    pub fn is_closed(&self) -> bool {
        self.is_closed.load(Ordering::Acquire)
    }

    pub(crate) fn close_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.close_notify)
    }

    pub fn active_readers(&self) -> usize {
        self.active_readers.load(Ordering::Acquire)
    }

    pub fn max_concurrent_readers(&self) -> usize {
        self.max_concurrent_readers.load(Ordering::Acquire)
    }

    pub fn pieces_snapshot(&self) -> Option<Arc<Vec<Arc<Piece>>>> {
        self.pieces.read().clone()
    }

    pub fn get_piece(&self, piece_id: usize) -> Option<Arc<Piece>> {
        self.pieces.read().as_ref()?.get(piece_id).cloned()
    }

    /// Zero-reader fast-path for `tors-disc` `TorrentDirFS`: returns true if `piece_id`
    /// is complete and verified in cache without creating a `TorrReader`.
    pub fn is_piece_complete(&self, piece_id: usize) -> bool {
        self.get_piece(piece_id)
            .is_some_and(|p| p.is_complete())
    }

    /// Zero-reader fast-path for `tors-disc` `TorrentDirFS`: reads a byte slice directly
    /// from an already-complete piece in cache without creating a `TorrReader`.
    pub fn read_complete_piece_range(
        &self,
        piece_id: usize,
        offset: usize,
        buf: &mut [u8],
    ) -> Option<usize> {
        let piece = self.get_piece(piece_id)?;
        if !piece.is_complete() {
            return None;
        }
        piece.read_at(buf, offset).ok()
    }

    /// Writes a downloaded block into `piece_id` at `offset`, triggering eviction if needed.
    pub fn write_block(self: &Arc<Self>, piece_id: usize, offset: usize, data: &[u8]) -> io::Result<usize> {
        if self.is_closed() {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "cache closed"));
        }
        let Some(piece) = self.get_piece(piece_id) else {
            return Ok(0);
        };
        let (n, newly_allocated, delta_size) = piece.write_at(data, offset)?;
        if delta_size > 0 {
            self.live_filled.fetch_add(delta_size, Ordering::AcqRel);
        }
        if newly_allocated {
            self.trigger_clean_async();
        }
        Ok(n)
    }

    pub fn mark_piece_complete(&self, piece_id: usize) {
        if let Some(piece) = self.get_piece(piece_id) {
            let delta = piece.mark_complete();
            if delta > 0 {
                self.live_filled.fetch_add(delta, Ordering::AcqRel);
            }
        }
    }

    pub fn mark_piece_not_complete(&self, piece_id: usize) {
        if let Some(piece) = self.get_piece(piece_id) {
            piece.mark_not_complete();
        }
    }

    pub fn release_piece(&self, piece_id: usize) {
        if let Some(piece) = self.get_piece(piece_id) {
            let released = piece.release();
            if released > 0 {
                let _ = self
                    .live_filled
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        Some((cur - released).max(0))
                    });
            }
        }
    }

    /// Releases a piece's backing buffer while keeping its current scheduling priority.
    pub fn release_piece_keep_priority(&self, piece_id: usize) {
        if let Some(piece) = self.get_piece(piece_id) {
            let released = piece.release_keep_priority();
            if released > 0 {
                let _ = self
                    .live_filled
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        Some((cur - released).max(0))
                    });
            }
        }
    }

    pub fn bytes_completed(&self) -> i64 {
        let Some(pieces) = self.pieces_snapshot() else {
            return 0;
        };
        pieces
            .iter()
            .filter(|p| p.is_complete())
            .map(|p| p.piece_len as i64)
            .sum()
    }

    /// Opens a new `TorrReader` for a file byte slice `(file_offset, file_length)`.
    pub fn new_reader(
        self: &Arc<Self>,
        file_offset: u64,
        file_length: u64,
        responsive: bool,
        on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Option<TorrReader> {
        self.new_reader_inner(file_offset, file_length, responsive, on_close, false, 0, u64::MAX, 0)
    }

    /// Opens a background prefetch `TorrReader` with `is_prefetch = true`, `readahead = 0`,
    /// initial `offset`, and `max_end_offset` already set before priorities are computed.
    #[allow(clippy::too_many_arguments)]
    pub fn new_prefetch_reader(
        self: &Arc<Self>,
        file_id: i32,
        file_offset: u64,
        file_length: u64,
        initial_offset: u64,
        max_end_offset: u64,
        responsive: bool,
    ) -> Option<TorrReader> {
        self.new_reader_inner(
            file_offset,
            file_length,
            responsive,
            None,
            true,
            initial_offset,
            max_end_offset,
            file_id,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_reader_inner(
        self: &Arc<Self>,
        file_offset: u64,
        file_length: u64,
        responsive: bool,
        on_close: Option<Arc<dyn Fn() + Send + Sync>>,
        is_prefetch: bool,
        initial_offset: u64,
        max_end_offset: u64,
        file_id: i32,
    ) -> Option<TorrReader> {
        if self.is_closed() {
            return None;
        }
        let id = self.next_reader_id.fetch_add(1, Ordering::Relaxed);
        let shared = Arc::new(ReaderShared::new(file_offset, file_length, responsive));
        if is_prefetch {
            shared.is_prefetch.store(true, Ordering::Release);
            shared.file_id.store(file_id, Ordering::Release);
            shared.offset.store(initial_offset, Ordering::Release);
            shared.max_end_offset.store(max_end_offset, Ordering::Release);
            shared.park_state.lock().backend_pos = initial_offset;
        }

        {
            let mut guard = self.readers.write();
            if self.is_closed() {
                return None;
            }
            let map = guard.as_mut()?;
            map.insert(id, Arc::clone(&shared));
        }

        let current = self.active_readers.fetch_add(1, Ordering::AcqRel) + 1;
        update_max_atomic(&self.max_concurrent_readers, current);

        self.recompute_priorities();
        Some(TorrReader::new(id, Arc::clone(self), shared, on_close))
    }

    pub(crate) fn unregister_reader(&self, reader_id: u64) {
        let removed = {
            let mut guard = self.readers.write();
            guard.as_mut().and_then(|m| m.remove(&reader_id)).is_some()
        };
        if removed {
            self.active_readers.fetch_sub(1, Ordering::AcqRel);
            self.get_rem_pieces();
        }
    }

    fn readers_snapshot(&self) -> Vec<Arc<ReaderShared>> {
        let guard = self.readers.read();
        match guard.as_ref() {
            Some(map) => map.values().cloned().collect(),
            None => Vec::new(),
        }
    }

    pub fn readers_count(&self) -> usize {
        self.readers.read().as_ref().map(|m| m.len()).unwrap_or(0)
    }

    pub fn get_use_readers(&self) -> usize {
        self.readers_snapshot()
            .into_iter()
            .filter(|r| r.is_use())
            .count()
    }

    pub fn foreground_readers_count(&self) -> usize {
        self.readers_snapshot()
            .into_iter()
            .filter(|r| !r.is_prefetch.load(Ordering::Acquire))
            .count()
    }

    /// Returns `(file_id, offset, file_length, bytes_read)` for active non-prefetch readers.
    pub fn active_foreground_readers_progress(&self) -> Vec<(i32, u64, u64, u64)> {
        self.readers_snapshot()
            .into_iter()
            .filter(|r| r.is_use() && !r.is_prefetch.load(Ordering::Acquire))
            .filter_map(|r| {
                let file_id = r.file_id.load(Ordering::Acquire);
                if file_id <= 0 {
                    return None;
                }
                Some((
                    file_id,
                    r.offset.load(Ordering::Acquire),
                    r.file_length,
                    r.bytes_read.load(Ordering::Relaxed),
                ))
            })
            .collect()
    }

    pub fn set_prefetch_protected(&self, ranges: Vec<PieceRange>) {
        *self.prefetch_protected.write() = ranges;
    }

    pub fn clear_prefetch_protected(&self) {
        self.prefetch_protected.write().clear();
    }

    pub fn prefetch_protected_ranges(&self) -> Vec<PieceRange> {
        self.prefetch_protected.read().clone()
    }

    pub fn reader_read_ahead_pct(&self) -> i32 {
        self.reader_read_ahead.load(Ordering::Acquire)
    }

    pub fn set_reader_read_ahead(&self, pct: i32) {
        let clamped = pct.clamp(5, 100);
        if self.reader_read_ahead.swap(clamped, Ordering::AcqRel) != clamped {
            self.recompute_priorities();
        }
    }

    pub fn adjust_ra(&self, readahead: i64) {
        for r in self.readers_snapshot() {
            if r.is_prefetch.load(Ordering::Acquire) {
                continue;
            }
            let cap = self.capacity();
            let clamped = if cap > 0 { readahead.min(cap) } else { readahead };
            r.readahead.store(clamped.max(0), Ordering::Release);
        }
        self.recompute_priorities();
    }

    pub fn recompute_priorities(&self) {
        if self.is_closed() {
            return;
        }
        let ranges = self.collect_active_ranges();
        self.clear_priority_with_ranges(&ranges);
        self.set_load_priority(&ranges);
    }

    fn collect_active_ranges(&self) -> Vec<PieceRange> {
        self.collect_active_ranges_split().0
    }

    fn collect_active_ranges_split(&self) -> (Vec<PieceRange>, Vec<PieceRange>) {
        let readers = self.readers_snapshot();
        let total = readers.len();
        let use_count = readers
            .iter()
            .filter(|r| r.is_use() && !r.is_prefetch.load(Ordering::Acquire))
            .count()
            .max(1);
        let cap = self.capacity();
        let rah_pct = self.reader_read_ahead.load(Ordering::Acquire);
        let mut all_ranges = Vec::new();
        let mut fg_ranges = Vec::new();
        for r in &readers {
            r.check_reader(total);
            if r.is_use() {
                let rng = r.get_pieces_range(cap, rah_pct, use_count, self.piece_length);
                all_ranges.push(rng);
                if !r.is_prefetch.load(Ordering::Acquire) {
                    fg_ranges.push(rng);
                }
            }
        }
        (merge_ranges(&all_ranges), merge_ranges(&fg_ranges))
    }

    pub fn trigger_clean_async(self: &Arc<Self>) {
        if self.is_remove.load(Ordering::Relaxed) || self.is_closed() {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let this = Arc::clone(self);
            handle.spawn(async move {
                this.clean_pieces();
            });
        } else {
            self.clean_pieces();
        }
    }

    /// Runs the cache eviction pass if `filled > capacity`.
    pub fn clean_pieces(&self) {
        if self.is_remove.load(Ordering::Acquire) || self.is_closed() {
            return;
        }
        let Some(_lock) = self.mu_remove.try_lock() else {
            return;
        };
        self.is_remove.store(true, Ordering::Release);
        struct ResetFlag<'a>(&'a AtomicBool);
        impl Drop for ResetFlag<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _reset = ResetFlag(&self.is_remove);

        // Run up to 2 passes inside the lock so allocations that raced in while `is_remove`
        // was set are evicted immediately instead of staying above capacity while paused.
        for _ in 0..2 {
            let rem_pieces = self.get_rem_pieces();
            let filled = self.filled.load(Ordering::Acquire);
            let capacity = self.capacity.load(Ordering::Acquire);
            if filled <= capacity || self.piece_length == 0 || rem_pieces.is_empty() {
                return;
            }
            let mut rems = (filled - capacity) / (self.piece_length as i64) + 1;
            let mut removed_any = false;
            for p in rem_pieces {
                if self.is_closed() {
                    return;
                }
                self.remove_piece(&p);
                removed_any = true;
                rems -= 1;
                if rems <= 0 {
                    break;
                }
            }
            if !removed_any {
                return;
            }
        }
    }

    fn remove_piece(&self, piece: &Piece) {
        if !self.is_closed() {
            let released = piece.release();
            if released > 0 {
                let _ = self
                    .live_filled
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        Some((cur - released).max(0))
                    });
            }
            if let Some(cb) = self.priority_hook.read().as_ref() {
                cb(piece.id, PiecePriority::None, 0);
            }
            if let Some(cb) = self.evict_hook.read().as_ref() {
                cb(piece.id);
            }
        }
    }

    /// Computes eviction candidates (complete pieces first, oldest accessed first;
    /// downloading pieces last) and updates `filled` + piece priorities.
    pub fn get_rem_pieces(&self) -> Vec<Arc<Piece>> {
        let Some(pieces) = self.pieces_snapshot() else {
            return Vec::new();
        };
        let (ranges, fg_ranges) = self.collect_active_ranges_split();
        let protected = self.prefetch_protected.read().clone();
        let cap = self.capacity().max(0) as u64;
        // On normal caches (>= 64 MiB), keep the full 8 MiB head/tail protection matching Go;
        // on tiny caches, cap each edge to cap/8 so head+tail cannot consume 100% of RAM.
        let keep_bytes = self
            .piece_length
            .max(8 << 20)
            .min((cap / 8).max(self.piece_length));

        let mut candidates: Vec<(bool, i64, usize, Arc<Piece>)> = Vec::new();
        let mut fill = 0i64;
        let mut logical_fill = 0i64;

        for p in pieces.iter() {
            let sz = p.size();
            if sz > 0 {
                fill += p.mem_cost();
                logical_fill += sz;
            }
            let protect_prefetch = !protected.is_empty() && in_ranges(&protected, p.id);
            let protect = protect_prefetch
                || (!ranges.is_empty() && in_ranges(&ranges, p.id))
                || (!fg_ranges.is_empty()
                    && is_id_in_file_be_capped(&fg_ranges, p.id, self.piece_length, keep_bytes));
            if sz > 0 && !protect {
                candidates.push((p.is_complete(), p.accessed(), p.id, Arc::clone(p)));
            }
        }

        self.clear_priority_with_ranges(&ranges);
        self.set_load_priority(&ranges);

        // Complete pieces first, oldest first; downloading pieces last.
        // Keys are snapshotted above so concurrent atomic updates cannot violate total order.
        candidates.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
        });

        self.filled.store(fill, Ordering::Release);
        self.live_filled.store(logical_fill, Ordering::Release);
        candidates.into_iter().map(|(_, _, _, p)| p).collect()
    }

    fn clear_priority_with_ranges(&self, ranges: &[PieceRange]) {
        let _prio_lock = self.mu_prio.lock();
        let Some(pieces) = self.pieces_snapshot() else {
            return;
        };
        let hook = self.priority_hook.read().clone();

        for p in pieces.iter() {
            let keep = !ranges.is_empty() && in_ranges(ranges, p.id);
            if !keep && p.priority() != PiecePriority::None.as_i32() {
                p.set_priority(PiecePriority::None);
                if let Some(ref cb) = hook {
                    cb(p.id, PiecePriority::None, 0);
                }
            }
        }
    }

    fn set_load_priority(&self, ranges: &[PieceRange]) {
        let readers = self.readers_snapshot();
        let Some(pieces) = self.pieces_snapshot() else {
            return;
        };
        if readers.is_empty() {
            return;
        }
        let _prio_lock = self.mu_prio.lock();
        let hook = self.priority_hook.read().clone();
        let cap = self.capacity();
        let rah_pct = self.reader_read_ahead.load(Ordering::Acquire);
        let use_readers = readers
            .iter()
            .filter(|r| r.is_use() && !r.is_prefetch.load(Ordering::Acquire))
            .count()
            .max(1);
        let conn_limit = self.connections_limit.load(Ordering::Acquire).max(1);
        // Cap simultaneous open incomplete pieces to ~64 MiB (clamped to 8..=64 pieces)
        // so peer bandwidth stays concentrated on sequential streaming pieces across all piece sizes.
        let by_bytes = ((64u64 << 20)
            .checked_div(self.piece_length)
            .unwrap_or(16) as usize)
            .clamp(8, 64);
        let count = (conn_limit / use_readers).min(by_bytes).max(4);
        let _ = ranges; // priorities always armed for reader's current window

        // Pass 1: background prefetch readers always receive lowest active priority (Normal).
        for r in &readers {
            if !r.is_use() || !r.is_prefetch.load(Ordering::Acquire) {
                continue;
            }
            let reader_pos = r.get_reader_piece(self.piece_length);
            let rng = r.get_pieces_range(cap, rah_pct, use_readers, self.piece_length);
            let end = rng.end.min(pieces.len().saturating_sub(1));

            let mut limit = 0usize;
            for i in reader_pos..=end {
                if limit >= count {
                    break;
                }
                if !pieces[i].is_complete() {
                    let prio = PiecePriority::Normal;
                    if pieces[i].priority() != prio.as_i32() {
                        pieces[i].set_priority(prio);
                        if let Some(ref cb) = hook {
                            cb(i, prio, 0);
                        }
                    }
                    limit += 1;
                }
            }
        }

        // Pass 2: foreground readers always win overlapping boundary pieces with higher priorities.
        for r in &readers {
            if !r.is_use() || r.is_prefetch.load(Ordering::Acquire) {
                continue;
            }
            let reader_pos = r.get_reader_piece(self.piece_length);
            let reader_rah_pos = r.get_reader_rah_piece(self.piece_length);
            let rng = r.get_pieces_range(cap, rah_pct, use_readers, self.piece_length);
            let end = rng.end.min(pieces.len().saturating_sub(1));

            let mut limit = 0usize;
            for i in reader_pos..=end {
                if limit >= count {
                    break;
                }
                if !pieces[i].is_complete() {
                    let prio = if i == reader_pos {
                        PiecePriority::Now
                    } else if i == reader_pos + 1 {
                        PiecePriority::Next
                    } else if i <= reader_rah_pos {
                        PiecePriority::Readahead
                    } else if i <= reader_rah_pos + 5 {
                        PiecePriority::High
                    } else {
                        PiecePriority::Normal
                    };
                    let start_block = if i == reader_pos && self.piece_length > 0 {
                        let abs_off = r
                            .offset
                            .load(Ordering::Acquire)
                            .saturating_add(r.file_offset);
                        ((abs_off % self.piece_length) as usize) / BLOCK_SIZE
                    } else {
                        0
                    };
                    if i == reader_pos || pieces[i].priority() != prio.as_i32() {
                        pieces[i].set_priority(prio);
                        if let Some(ref cb) = hook {
                            cb(i, prio, start_block);
                        }
                    }
                    limit += 1;
                }
            }
        }
    }

    /// Returns exact PascalCase Go `CacheState`.
    pub fn get_state(&self) -> CacheState {
        let mut pieces_state = HashMap::new();
        let mut fill = 0i64;

        if let Some(pieces) = self.pieces_snapshot() {
            for p in pieces.iter() {
                let sz = p.size();
                if sz > 0 {
                    fill += sz;
                    pieces_state.insert(
                        p.id as i32,
                        ItemState {
                            id: p.id as i32,
                            length: self.piece_length as i64,
                            size: sz,
                            completed: p.is_complete(),
                            priority: p.priority(),
                        },
                    );
                }
            }
        }

        let readers = self.readers_snapshot();
        let use_readers = readers
            .iter()
            .filter(|r| r.is_use() && !r.is_prefetch.load(Ordering::Acquire))
            .count()
            .max(1);
        let cap = self.capacity();
        let rah_pct = self.reader_read_ahead.load(Ordering::Acquire);
        let readers_state = readers
            .iter()
            .map(|r| {
                let rng = r.get_pieces_range(cap, rah_pct, use_readers, self.piece_length);
                let pc = r.get_reader_piece(self.piece_length);
                ReaderState {
                    start: rng.start as i32,
                    end: rng.end as i32,
                    reader: pc as i32,
                }
            })
            .collect();

        CacheState {
            hash: self.hash.to_hex(),
            capacity: self.capacity(),
            filled: fill,
            pieces_length: self.piece_length as i64,
            pieces_count: self.piece_count as i32,
            torrent: None,
            pieces: pieces_state,
            readers: readers_state,
        }
    }

    /// Closes this cache and wakes all readers.
    pub fn close(&self) {
        if self.is_closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.close_notify.notify_waiters();

        if let Some(pieces) = self.pieces.write().take() {
            for p in pieces.iter() {
                p.notify_waiters();
            }
        }

        *self.readers.write() = None;
    }
}

/// Thread-safe registry of active torrent `Cache` instances (matches Go `torrstor.Storage`).
pub struct CacheStorage {
    caches: Mutex<HashMap<InfoHash, Arc<Cache>>>,
}

impl Default for CacheStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheStorage {
    pub fn new() -> Self {
        Self {
            caches: Mutex::new(HashMap::new()),
        }
    }

    pub fn open_torrent(
        &self,
        hash: InfoHash,
        piece_length: u64,
        total_length: u64,
        config: &BtConfig,
    ) -> Arc<Cache> {
        let mut guard = self.caches.lock();
        if let Some(existing) = guard.get(&hash)
            && !existing.is_closed()
        {
            return Arc::clone(existing);
        }
        let cache = Cache::new(hash, piece_length, total_length, config);
        guard.insert(hash, Arc::clone(&cache));
        cache
    }

    pub fn get_cache(&self, hash: InfoHash) -> Option<Arc<Cache>> {
        self.caches.lock().get(&hash).cloned()
    }

    pub fn close_hash(&self, hash: InfoHash) {
        let removed = self.caches.lock().remove(&hash);
        if let Some(cache) = removed {
            cache.close();
        }
    }

    /// Removes `hash` only if it still points to `target`, then always closes `target`.
    /// Prevents an expiring duplicate `Torrent` instance from closing a newer instance's cache.
    pub fn close_if_same(&self, hash: InfoHash, target: &Arc<Cache>) {
        {
            let mut guard = self.caches.lock();
            if let Some(existing) = guard.get(&hash)
                && Arc::ptr_eq(existing, target)
            {
                guard.remove(&hash);
            }
        }
        target.close();
    }

    pub fn close_all(&self) {
        let all: Vec<Arc<Cache>> = {
            let mut guard = self.caches.lock();
            guard.drain().map(|(_, v)| v).collect()
        };
        for cache in all {
            cache.close();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio_util::sync::CancellationToken;

    /// Port of Go `eviction_test.go::TestGetRemPiecesEvictsDownloadingPiecesLast`.
    #[test]
    fn get_rem_pieces_evicts_downloading_pieces_last() {
        let cfg = BtConfig {
            cache_size: 64 << 20,
            ..Default::default()
        };
        let cache = Cache::new(InfoHash([1u8; 20]), 16_384, 6 * 16_384, &cfg);
        let pieces = cache.pieces_snapshot().unwrap();
        for id in 0..6 {
            pieces[id].set_test_state(1024, id >= 2, id as i64);
        }

        let order = cache.get_rem_pieces();
        assert_eq!(order.len(), 6);
        let complete_count = order.len() - 2;
        for (i, p) in order.iter().enumerate() {
            assert_eq!(i < complete_count, p.is_complete());
            if i > 0 && order[i - 1].is_complete() == p.is_complete() {
                assert!(order[i - 1].accessed() <= p.accessed());
            }
        }
    }

    /// Port of Go `partial_piece_ram_test.go::TestPartialPieceRAMAccounting`.
    #[test]
    fn partial_piece_ram_accounting() {
        let cfg = BtConfig {
            cache_size: 96 << 20,
            ..Default::default()
        };
        let piece_len: u64 = 1 << 20; // 1 MiB x 128 = 128 MiB (> 96 MiB)
        let piece_count = 128u64;
        let cache = Cache::new(InfoHash([2u8; 20]), piece_len, piece_len * piece_count, &cfg);

        // Lock mu_remove to prevent async cleanup during the probe (matching Go test).
        let _guard = cache.mu_remove.lock();
        let pieces = cache.pieces_snapshot().unwrap();
        let block = vec![0x5au8; 16 << 10];
        for p in pieces.iter() {
            p.write_at(&block, 0).unwrap();
        }
        cache.get_rem_pieces();

        let allocated: i64 = pieces.iter().map(|p| p.allocated_ram()).sum();
        assert!(
            cache.filled() >= allocated,
            "eviction accounts for {} bytes, but RAM buffers hold {} bytes",
            cache.filled(),
            allocated
        );
    }

    #[test]
    fn storage_and_cache_concurrent_open_state_close() {
        let cfg = BtConfig {
            cache_size: 1 << 20,
            ..Default::default()
        };
        let stor = Arc::new(CacheStorage::new());

        let s1 = Arc::clone(&stor);
        let c1 = cfg.clone();
        let t1 = std::thread::spawn(move || {
            for i in 0..200u8 {
                let mut h = [0u8; 20];
                h[0] = i;
                let ih = InfoHash(h);
                let cache = s1.open_torrent(ih, 16_384, 65_536, &c1);
                let _ = cache.get_state();
                cache.close();
            }
        });

        let s2 = Arc::clone(&stor);
        let c2 = cfg.clone();
        let t2 = std::thread::spawn(move || {
            for i in 0..200u8 {
                let mut h = [0u8; 20];
                h[0] = i;
                let _ = s2.get_cache(InfoHash(h));
                h[1] = 1;
                let ih2 = InfoHash(h);
                let cache = s2.open_torrent(ih2, 16_384, 65_536, &c2);
                cache.clean_pieces();
                s2.close_hash(ih2);
            }
        });

        t1.join().unwrap();
        t2.join().unwrap();
    }

    /// Port of Go `reader_park_test.go::TestReaderOffDoesNotParkAReaderWithIOInFlight`.
    #[test]
    fn reader_off_does_not_park_reader_with_io_in_flight() {
        const AT: u64 = 900 << 20;
        let shared = ReaderShared::new(0, AT + 1024, true);
        shared.offset.store(AT, Ordering::Release);
        shared.park_state.lock().backend_pos = AT;

        shared.begin_io();
        shared.reader_off();
        {
            let st = shared.park_state.lock();
            assert!(st.is_use);
            assert_eq!(st.backend_pos, AT);
        }
        shared.end_io();

        shared.reader_off();
        {
            let st = shared.park_state.lock();
            assert!(!st.is_use);
            assert_eq!(st.backend_pos, 0);
        }

        shared.begin_io();
        {
            let st = shared.park_state.lock();
            assert!(st.is_use);
            assert_eq!(st.backend_pos, AT);
        }
        shared.end_io();
    }

    /// Port of Go `reader_ctx_test.go::TestReaderReadStopsWhenContextIsCanceled`.
    #[tokio::test]
    async fn reader_read_stops_when_context_canceled() {
        let cfg = BtConfig {
            cache_size: 1 << 20,
            ..Default::default()
        };
        let cache = Cache::new(InfoHash([9u8; 20]), 16_384, 65_536, &cfg);
        let mut r = cache.new_reader(0, 65_536, true, None).unwrap();
        assert_eq!(cache.active_readers(), 1);
        assert_eq!(cache.max_concurrent_readers(), 1);

        let token = CancellationToken::new();
        r.set_cancellation(token.clone());

        let read_task = tokio::spawn(async move {
            let mut buf = vec![0u8; 1024];
            r.read(&mut buf).await
        });

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!read_task.is_finished(), "read returned without data");

        token.cancel();
        let res = tokio::time::timeout(std::time::Duration::from_secs(2), read_task)
            .await
            .expect("read did not cancel promptly")
            .unwrap();
        assert!(res.is_err());
        assert_eq!(res.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(cache.active_readers(), 0);
    }

    #[test]
    fn fast_path_complete_piece_range_does_not_create_reader() {
        let cfg = BtConfig {
            cache_size: 1 << 20,
            ..Default::default()
        };
        let cache = Cache::new(InfoHash([7u8; 20]), 16_384, 32_768, &cfg);
        assert!(!cache.is_piece_complete(0));
        assert!(cache.read_complete_piece_range(0, 0, &mut [0u8; 4]).is_none());

        let payload = vec![0xCDu8; 16_384];
        cache.write_block(0, 0, &payload).unwrap();
        cache.mark_piece_complete(0);

        assert!(cache.is_piece_complete(0));
        let mut out = [0u8; 128];
        let n = cache.read_complete_piece_range(0, 100, &mut out).unwrap();
        assert_eq!(n, 128);
        assert_eq!(&out[..], &payload[100..228]);
        assert_eq!(cache.max_concurrent_readers(), 0);
    }

    #[test]
    fn get_rem_pieces_concurrent_completion_never_panics() {
        let cfg = BtConfig {
            cache_size: 4 << 20,
            ..Default::default()
        };
        let cache = Cache::new(InfoHash([8u8; 20]), 16_384, 64 * 16_384, &cfg);
        let pieces = cache.pieces_snapshot().unwrap();
        for p in pieces.iter() {
            p.set_test_state(1024, false, 1);
        }

        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let pieces_bg = Arc::clone(&pieces);
        let mutator = std::thread::spawn(move || {
            let mut tick = 0i64;
            while !stop_bg.load(Ordering::Relaxed) {
                tick = tick.wrapping_add(1);
                for (i, p) in pieces_bg.iter().enumerate() {
                    let complete = ((tick as usize + i) & 1) == 0;
                    p.set_test_state(1024, complete, tick.wrapping_add(i as i64));
                }
            }
        });

        for _ in 0..400 {
            let rem = cache.get_rem_pieces();
            assert_eq!(rem.len(), 64);
        }
        stop.store(true, Ordering::Relaxed);
        mutator.join().unwrap();
    }

    #[test]
    fn lazy_u64_block_bitmap_handles_boundaries_and_frees_on_complete() {
        for num_blocks in [1usize, 63, 64, 65, 1024] {
            let piece_len = num_blocks * crate::cache::piece::BLOCK_SIZE;
            let p = Piece::new_mem(0, piece_len);
            assert_eq!(p.bitmap_allocated_bytes(), 0, "untouched piece must use 0 bitmap bytes");
            assert!(!p.all_blocks_received());

            let blk = vec![0x5Au8; crate::cache::piece::BLOCK_SIZE];
            for i in 0..num_blocks {
                assert!(!p.all_blocks_received());
                p.write_at(&blk, i * crate::cache::piece::BLOCK_SIZE).unwrap();
            }
            assert!(p.all_blocks_received(), "num_blocks={num_blocks}");
            assert!(p.bitmap_allocated_bytes() <= num_blocks.div_ceil(64) * 8);

            p.mark_complete();
            assert_eq!(p.bitmap_allocated_bytes(), 0, "complete piece must free bitmap");
            assert!(p.all_blocks_received());

            p.release_keep_priority();
            assert_eq!(p.bitmap_allocated_bytes(), 0);
            assert!(!p.all_blocks_received());
        }
    }

    #[test]
    fn clean_pieces_and_hot_read_ahead_update() {
        let cfg = BtConfig {
            cache_size: 4 * 16_384,
            reader_read_ahead: 95,
            ..Default::default()
        };
        let cache = Cache::new(InfoHash([9u8; 20]), 16_384, 8 * 16_384, &cfg);
        let payload = vec![0xABu8; 16_384];
        for i in 0..6 {
            cache.write_block(i, 0, &payload).unwrap();
            cache.mark_piece_complete(i);
        }
        cache.clean_pieces();
        assert!(cache.filled() <= cache.capacity(), "filled={} cap={}", cache.filled(), cache.capacity());

        cache.set_reader_read_ahead(55);
        assert_eq!(cache.reader_read_ahead_pct(), 55);
        cache.set_reader_read_ahead(1);
        assert_eq!(cache.reader_read_ahead_pct(), 5);
        cache.set_reader_read_ahead(200);
        assert_eq!(cache.reader_read_ahead_pct(), 100);
    }
}
