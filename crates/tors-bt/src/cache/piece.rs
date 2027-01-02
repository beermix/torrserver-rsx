//! In-memory (`MemPiece`) backing storage for `torrstor` cache pieces.
//!
//! RAM accounting tracks full allocated buffer capacity from the first byte written.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;
use tokio::sync::Notify;

use crate::state::PiecePriority;

/// Standard BitTorrent block size (16 KiB).
pub const BLOCK_SIZE: usize = 16 * 1024;

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// In-memory piece buffer allocated lazily on first write.
pub struct MemPiece {
    piece_len: usize,
    buffer: RwLock<Option<Vec<u8>>>,
}

impl MemPiece {
    pub fn new(piece_len: usize) -> Self {
        Self {
            piece_len,
            buffer: RwLock::new(None),
        }
    }

    /// Writes `data` at `off`, returning `(bytes_written, newly_allocated)`.
    pub fn write_at(&self, data: &[u8], off: usize) -> io::Result<(usize, bool)> {
        if off >= self.piece_len {
            return Ok((0, false));
        }
        let mut guard = self.buffer.write();
        let mut newly_allocated = false;
        let buf = guard.get_or_insert_with(|| {
            newly_allocated = true;
            vec![0u8; self.piece_len]
        });
        let avail = buf.len().saturating_sub(off);
        let n = avail.min(data.len());
        buf[off..off + n].copy_from_slice(&data[..n]);
        Ok((n, newly_allocated))
    }

    pub fn read_at(&self, out: &mut [u8], off: usize) -> io::Result<usize> {
        let guard = self.buffer.read();
        let Some(buf) = guard.as_ref() else {
            return Ok(0);
        };
        if off >= buf.len() {
            return Ok(0);
        }
        let avail = buf.len() - off;
        let n = avail.min(out.len());
        out[..n].copy_from_slice(&buf[off..off + n]);
        Ok(n)
    }

    pub fn read_full(&self) -> Option<Vec<u8>> {
        self.buffer.read().clone()
    }

    /// Borrows the backing buffer in-place without allocating a full-piece copy (e.g. SHA-1 check).
    pub fn with_full_slice<R>(&self, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        let guard = self.buffer.read();
        guard.as_deref().map(f)
    }

    /// Total allocated RAM held by this piece's backing buffer.
    pub fn allocated(&self) -> i64 {
        self.buffer
            .read()
            .as_ref()
            .map(|b| b.capacity() as i64)
            .unwrap_or(0)
    }

    pub fn release(&self) {
        *self.buffer.write() = None;
    }
}

/// A single cached torrent piece with partial-block tracking and reader wakeup notifications.
pub struct Piece {
    pub id: usize,
    pub piece_len: usize,
    size: AtomicI64,
    complete: AtomicBool,
    accessed: AtomicI64,
    priority: AtomicI32,
    backend: MemPiece,
    /// Total number of 16 KiB blocks in this piece.
    num_blocks: usize,
    /// Lazy compact per-16KiB block bitmap (`None` when untouched, complete, or released).
    blocks_received: RwLock<Option<Vec<u64>>>,
    notify: Arc<Notify>,
}

impl Piece {
    pub fn new_mem(id: usize, piece_len: usize) -> Self {
        let num_blocks = piece_len.div_ceil(BLOCK_SIZE).max(1);
        Self {
            id,
            piece_len,
            size: AtomicI64::new(0),
            complete: AtomicBool::new(false),
            accessed: AtomicI64::new(0),
            priority: AtomicI32::new(PiecePriority::None.as_i32()),
            backend: MemPiece::new(piece_len),
            num_blocks,
            blocks_received: RwLock::new(None),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn is_mem(&self) -> bool {
        true
    }

    pub fn size(&self) -> i64 {
        self.size.load(Ordering::Acquire)
    }

    pub fn is_complete(&self) -> bool {
        self.complete.load(Ordering::Acquire)
    }

    pub fn accessed(&self) -> i64 {
        self.accessed.load(Ordering::Acquire)
    }

    pub fn set_accessed(&self, ts: i64) {
        self.accessed.store(ts, Ordering::Release);
    }

    pub fn priority(&self) -> i32 {
        self.priority.load(Ordering::Acquire)
    }

    pub fn set_priority(&self, prio: PiecePriority) {
        self.priority.store(prio.as_i32(), Ordering::Release);
    }

    /// Cost of this piece in cache eviction budget: full allocated buffer in RAM.
    pub fn mem_cost(&self) -> i64 {
        self.backend.allocated()
    }

    pub fn allocated_ram(&self) -> i64 {
        self.backend.allocated()
    }

    pub fn notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    pub fn notify_waiters(&self) {
        self.notify.notify_waiters();
    }

    /// Writes `data` at `off`, returning `(bytes_written, newly_allocated, delta_size)`.
    pub fn write_at(&self, data: &[u8], off: usize) -> io::Result<(usize, bool, i64)> {
        let (n, newly_allocated) = self.backend.write_at(data, off)?;
        let mut delta_size = 0i64;
        if n > 0 {
            let old_size = self.size.load(Ordering::Acquire);
            self.accessed.store(now_unix(), Ordering::Release);

            // Mark fully covered 16 KiB blocks as received in lazy u64 bitmap and track exact new bytes.
            let mut guard = self.blocks_received.write();
            let words = guard.get_or_insert_with(|| vec![0u64; self.num_blocks.div_ceil(64)]);
            let start_block = off / BLOCK_SIZE;
            let end_byte = (off + n).min(self.piece_len);
            let mut added_block_bytes = 0i64;
            let mut blk = start_block;
            while blk < self.num_blocks {
                let blk_start = blk * BLOCK_SIZE;
                let blk_end = ((blk + 1) * BLOCK_SIZE).min(self.piece_len);
                let word_idx = blk / 64;
                let bit_mask = 1u64 << (blk % 64);
                if blk_start >= off && blk_end <= end_byte && (words[word_idx] & bit_mask) == 0 {
                    words[word_idx] |= bit_mask;
                    added_block_bytes += (blk_end - blk_start) as i64;
                }
                if blk_end >= end_byte {
                    break;
                }
                blk += 1;
            }
            drop(guard);

            let new_size = if added_block_bytes > 0 {
                (old_size + added_block_bytes).min(self.piece_len as i64)
            } else {
                // Keep sub-block writes visible while avoiding double-counting duplicate blocks.
                let partial_len = if n < BLOCK_SIZE {
                    (end_byte as i64).min(self.piece_len as i64)
                } else {
                    old_size
                };
                old_size.max(partial_len)
            };
            if new_size > old_size {
                self.size.store(new_size, Ordering::Release);
                delta_size = new_size - old_size;
            }
            // Do NOT wake readers on partial blocks: `available_bytes_at` strictly requires
            // SHA-1 completion (`complete == true`), which wakes waiters in `mark_complete()`.
        }
        Ok((n, newly_allocated, delta_size))
    }

    /// Reads bytes from this piece without checking completion (caller checks availability).
    pub fn read_at(&self, out: &mut [u8], off: usize) -> io::Result<usize> {
        let n = self.backend.read_at(out, off)?;
        if n > 0 {
            self.accessed.store(now_unix(), Ordering::Release);
        }
        Ok(n)
    }

    /// Reads the entire piece buffer for SHA-1 verification or seeding.
    pub fn read_full(&self) -> Option<Vec<u8>> {
        self.backend.read_full()
    }

    /// Evaluates `f` over the full piece bytes without copying the RAM buffer (zero-copy SHA-1).
    pub fn verify_with(&self, f: impl FnOnce(&[u8]) -> bool) -> bool {
        self.backend.with_full_slice(f).unwrap_or(false)
    }

    /// Returns how many contiguous bytes starting at `off` are ready to be read.
    ///
    /// Always requires `complete == true` (SHA-1 verified) so streaming players and
    /// `preload()` never receive corrupt/zero blocks from bad peers before verification.
    pub fn available_bytes_at(&self, off: usize, _responsive: bool) -> usize {
        if off >= self.piece_len {
            return 0;
        }
        if self.complete.load(Ordering::Acquire) {
            self.piece_len - off
        } else {
            0
        }
    }

    pub fn all_blocks_received(&self) -> bool {
        if self.complete.load(Ordering::Acquire) {
            return true;
        }
        let guard = self.blocks_received.read();
        let Some(words) = guard.as_ref() else {
            return false;
        };
        let expected_words = self.num_blocks.div_ceil(64);
        if words.len() < expected_words || expected_words == 0 {
            return false;
        }
        let full_words = self.num_blocks / 64;
        for &w in &words[..full_words] {
            if w != u64::MAX {
                return false;
            }
        }
        let rem = self.num_blocks % 64;
        if rem > 0 {
            let mask = (1u64 << rem) - 1;
            if (words[full_words] & mask) != mask {
                return false;
            }
        }
        true
    }

    pub fn mark_complete(&self) -> i64 {
        let old_size = self.size.swap(self.piece_len as i64, Ordering::AcqRel);
        self.complete.store(true, Ordering::Release);
        *self.blocks_received.write() = None;
        self.accessed.store(now_unix(), Ordering::Release);
        self.notify.notify_waiters();
        (self.piece_len as i64 - old_size).max(0)
    }

    pub fn mark_not_complete(&self) {
        self.complete.store(false, Ordering::Release);
    }

    pub fn release(&self) -> i64 {
        let old_size = self.release_keep_priority();
        self.priority
            .store(PiecePriority::None.as_i32(), Ordering::Release);
        old_size
    }

    /// Releases piece data and block flags without clearing its scheduling priority
    /// (used when re-downloading a piece after a SHA-1 mismatch or paranoid reset).
    pub fn release_keep_priority(&self) -> i64 {
        self.backend.release();
        let old_size = self.size.swap(0, Ordering::AcqRel);
        self.complete.store(false, Ordering::Release);
        *self.blocks_received.write() = None;
        old_size
    }

    #[cfg(test)]
    pub(crate) fn bitmap_allocated_bytes(&self) -> usize {
        self.blocks_received
            .read()
            .as_ref()
            .map(|v| v.capacity() * std::mem::size_of::<u64>())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn set_test_state(&self, size: i64, complete: bool, accessed: i64) {
        self.size.store(size, Ordering::Release);
        self.complete.store(complete, Ordering::Release);
        self.accessed.store(accessed, Ordering::Release);
    }
}
