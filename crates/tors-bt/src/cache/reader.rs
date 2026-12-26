//! Streaming `TorrReader` supporting `AsyncRead + AsyncSeek`, sync `Read + Seek` adapter,
//! cancellation (`CancellationToken`), `ResponsiveMode`, readahead, and idle reader parking.

use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};
use tokio_util::sync::CancellationToken;

use super::Cache;
use super::ranges::PieceRange;

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Shared reader metadata stored in `Cache::readers` for eviction window protection
/// and piece priority calculation.
pub(crate) struct ReaderShared {
    pub file_offset: u64,
    pub file_length: u64,
    pub file_id: AtomicI32,
    pub offset: AtomicU64,
    pub bytes_read: AtomicU64,
    pub readahead: AtomicI64,
    pub max_end_offset: AtomicU64,
    pub responsive: AtomicBool,
    pub is_prefetch: AtomicBool,
    pub last_access: AtomicI64,
    pub is_closed: AtomicBool,
    /// Guards `is_use`, `in_flight`, and `parked_pos` (matching Go `Reader.mu`).
    pub park_state: Mutex<ParkState>,
}

pub(crate) struct ParkState {
    pub is_use: bool,
    pub in_flight: usize,
    /// Mirrors the parked backend position (0 when parked, `offset` when active).
    pub backend_pos: u64,
}

impl ReaderShared {
    pub fn new(file_offset: u64, file_length: u64, responsive: bool) -> Self {
        Self {
            file_offset,
            file_length,
            file_id: AtomicI32::new(0),
            offset: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            readahead: AtomicI64::new(0),
            max_end_offset: AtomicU64::new(u64::MAX),
            responsive: AtomicBool::new(responsive),
            is_prefetch: AtomicBool::new(false),
            last_access: AtomicI64::new(now_unix()),
            is_closed: AtomicBool::new(false),
            park_state: Mutex::new(ParkState {
                is_use: true,
                in_flight: 0,
                backend_pos: 0,
            }),
        }
    }

    pub fn is_use(&self) -> bool {
        self.park_state.lock().is_use
    }

    pub fn begin_io(&self) {
        let mut st = self.park_state.lock();
        st.in_flight += 1;
        if !st.is_use {
            st.backend_pos = self.offset.load(Ordering::Acquire);
            st.is_use = true;
        }
    }

    pub fn end_io(&self) {
        let mut st = self.park_state.lock();
        st.in_flight = st.in_flight.saturating_sub(1);
    }

    pub fn reader_on(&self) {
        let mut st = self.park_state.lock();
        if !st.is_use {
            st.backend_pos = self.offset.load(Ordering::Acquire);
            st.is_use = true;
        }
    }

    /// Parks an idle reader only when NO I/O is in flight (matches Go `Reader.readerOff`
    /// and `TestReaderOffDoesNotParkAReaderWithIOInFlight`).
    pub fn reader_off(&self) {
        let mut st = self.park_state.lock();
        if st.in_flight > 0 {
            return;
        }
        if st.is_use {
            st.is_use = false;
            if self.offset.load(Ordering::Acquire) > 0 {
                st.backend_pos = 0;
            }
        }
    }

    pub fn check_reader(&self, total_readers: usize) {
        let last = self.last_access.load(Ordering::Acquire);
        if now_unix() > last + 60 && total_readers > 1 {
            self.reader_off();
        } else {
            self.reader_on();
        }
    }

    pub fn get_piece_num(&self, rel_offset: u64, piece_length: u64) -> usize {
        if piece_length == 0 {
            return 0;
        }
        ((rel_offset.saturating_add(self.file_offset)) / piece_length) as usize
    }

    pub fn get_reader_piece(&self, piece_length: u64) -> usize {
        self.get_piece_num(self.offset.load(Ordering::Acquire), piece_length)
    }

    pub fn get_reader_rah_piece(&self, piece_length: u64) -> usize {
        let off = self.offset.load(Ordering::Acquire);
        let rah = self.readahead.load(Ordering::Acquire).max(0) as u64;
        let max_file_byte = self.file_length.saturating_sub(1);
        let max_end = self.max_end_offset.load(Ordering::Acquire);
        let mut target = off.saturating_add(rah).min(max_file_byte);
        if max_end < self.file_length {
            let capped = max_end.saturating_sub(1);
            target = target.min(capped).max(off.min(capped));
        }
        self.get_piece_num(target, piece_length)
    }

    pub fn get_pieces_range(
        &self,
        capacity: i64,
        readahead_pct: i32,
        use_readers: usize,
        piece_length: u64,
    ) -> PieceRange {
        let prc = (readahead_pct.clamp(5, 100)) as u64;
        let readers = use_readers.max(1) as u64;
        let cap = capacity.max(0) as u64;
        let per_reader = cap / readers;
        let off = self.offset.load(Ordering::Acquire);

        let behind = per_reader.saturating_mul(100 - prc) / 100;
        let ahead = per_reader.saturating_mul(prc) / 100;

        let begin_offset = off.saturating_sub(behind);
        let max_file_byte = self.file_length.saturating_sub(1);
        let max_end = self.max_end_offset.load(Ordering::Acquire);
        let mut end_offset = off.saturating_add(ahead).min(max_file_byte);
        if max_end < self.file_length {
            let capped = max_end.saturating_sub(1);
            end_offset = end_offset.min(capped).max(off.min(capped));
        }

        PieceRange {
            start: self.get_piece_num(begin_offset, piece_length),
            end: self.get_piece_num(end_offset, piece_length),
            file_offset: self.file_offset,
            file_length: self.file_length,
        }
    }
}

type WaitFuture = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

type CloseProgressCallback = Arc<dyn Fn(u64, u64) + Send + Sync>;

/// Streaming torrent file reader backed by `torrstor::Cache`.
pub struct TorrReader {
    id: u64,
    cache: Arc<Cache>,
    shared: Arc<ReaderShared>,
    cancel: CancellationToken,
    on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    on_close_progress: Option<CloseProgressCallback>,
    pending_wait: Option<WaitFuture>,
    closed: bool,
    /// Tracks whether `begin_io()` is currently held across a pending `poll_read`.
    in_flight_poll: bool,
}

impl TorrReader {
    pub(crate) fn new(
        id: u64,
        cache: Arc<Cache>,
        shared: Arc<ReaderShared>,
        on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self {
        Self {
            id,
            cache,
            shared,
            cancel: CancellationToken::new(),
            on_close,
            on_close_progress: None,
            pending_wait: None,
            closed: false,
            in_flight_poll: false,
        }
    }

    /// Registers a close callback receiving `(final_offset, bytes_read)` for this reader.
    pub fn set_on_close_with_progress(&mut self, cb: CloseProgressCallback) {
        self.on_close_progress = Some(cb);
    }

    pub fn file_offset(&self) -> u64 {
        self.shared.file_offset
    }

    pub fn file_length(&self) -> u64 {
        self.shared.file_length
    }

    pub fn offset(&self) -> u64 {
        self.shared.offset.load(Ordering::Acquire)
    }

    pub fn readahead(&self) -> i64 {
        self.shared.readahead.load(Ordering::Acquire)
    }

    pub fn set_readahead(&self, mut length: i64) {
        let cap = self.cache.capacity();
        if cap > 0 && length > cap {
            length = cap;
        }
        self.shared.readahead.store(length.max(0), Ordering::Release);
        self.cache.recompute_priorities();
    }

    pub fn set_responsive(&self, enabled: bool) {
        self.shared.responsive.store(enabled, Ordering::Release);
    }

    pub fn set_file_id(&self, file_id: i32) {
        self.shared.file_id.store(file_id, Ordering::Release);
    }

    pub fn set_prefetch(&self, enabled: bool) {
        self.shared.is_prefetch.store(enabled, Ordering::Release);
        self.cache.recompute_priorities();
    }

    pub fn is_prefetch(&self) -> bool {
        self.shared.is_prefetch.load(Ordering::Acquire)
    }

    pub fn bytes_read(&self) -> u64 {
        self.shared.bytes_read.load(Ordering::Acquire)
    }

    /// Caps the maximum file offset that this reader will prioritize for readahead/download.
    /// Pass `u64::MAX` to restore unlimited readahead up to `file_length`.
    pub fn set_max_end_offset(&self, end_offset: u64) {
        self.shared
            .max_end_offset
            .store(end_offset, Ordering::Release);
        self.cache.recompute_priorities();
    }

    pub fn set_cancellation(&mut self, token: CancellationToken) {
        self.cancel = token;
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Explicitly closes this reader early (also called automatically on `Drop`).
    pub fn close(&mut self) {
        if !self.closed {
            self.closed = true;
            self.pending_wait = None;
            if self.in_flight_poll {
                self.shared.end_io();
                self.in_flight_poll = false;
            }
            self.shared.is_closed.store(true, Ordering::Release);
            self.cache.unregister_reader(self.id);
            if let Some(cb) = self.on_close.take() {
                cb();
            }
            if let Some(cb) = self.on_close_progress.take() {
                cb(
                    self.shared.offset.load(Ordering::Acquire),
                    self.shared.bytes_read.load(Ordering::Relaxed),
                );
            }
        }
    }

    /// Seeks relative to the file start/current/end.
    pub fn seek_sync(&mut self, pos: SeekFrom) -> io::Result<u64> {
        if self.closed || self.shared.is_closed.load(Ordering::Acquire) || self.cache.is_closed() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "reader closed"));
        }
        let len = self.shared.file_length;
        let cur = self.shared.offset.load(Ordering::Acquire);
        let target: i128 = match pos {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::Current(d) => (cur as i128) + (d as i128),
            SeekFrom::End(d) => (len as i128) + (d as i128),
        };
        if target < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before start of file",
            ));
        }
        let new_off = target as u64;
        if new_off == cur && self.pending_wait.is_none() && !self.in_flight_poll {
            self.shared.last_access.store(now_unix(), Ordering::Release);
            return Ok(new_off);
        }
        self.pending_wait = None;
        if self.in_flight_poll {
            self.shared.end_io();
            self.in_flight_poll = false;
        }
        self.shared.begin_io();
        self.shared.offset.store(new_off, Ordering::Release);
        {
            let mut st = self.shared.park_state.lock();
            st.backend_pos = new_off;
        }
        self.shared.last_access.store(now_unix(), Ordering::Release);
        self.shared.end_io();
        self.cache.recompute_priorities();
        Ok(new_off)
    }

    /// Async convenience read at current cursor.
    pub async fn read_chunk(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        use tokio::io::AsyncReadExt;
        self.read(buf).await
    }

    /// Converts this async reader into a sync `std::io::Read + std::io::Seek` adapter
    /// suitable for `tokio::task::spawn_blocking` and `tors-disc` `FileReader`.
    pub fn into_sync(self, handle: tokio::runtime::Handle) -> SyncTorrReader {
        SyncTorrReader {
            inner: self,
            handle,
        }
    }

    fn try_read_available(&self, buf: &mut [u8]) -> io::Result<Option<usize>> {
        if self.closed || self.shared.is_closed.load(Ordering::Acquire) || self.cache.is_closed() {
            return Ok(Some(0));
        }
        if buf.is_empty() {
            return Ok(Some(0));
        }
        let off = self.shared.offset.load(Ordering::Acquire);
        if off >= self.shared.file_length {
            return Ok(Some(0));
        }

        let piece_len = self.cache.piece_length();
        if piece_len == 0 {
            return Ok(Some(0));
        }

        let abs_off = self.shared.file_offset.saturating_add(off);
        let piece_id = (abs_off / piece_len) as usize;
        let in_piece_off = (abs_off % piece_len) as usize;
        let remaining_in_file = (self.shared.file_length - off) as usize;

        let Some(piece) = self.cache.get_piece(piece_id) else {
            return Ok(Some(0));
        };

        let responsive = self.shared.responsive.load(Ordering::Acquire);
        let avail = piece.available_bytes_at(in_piece_off, responsive);
        if avail == 0 {
            return Ok(None);
        }

        let to_read = buf.len().min(avail).min(remaining_in_file);
        let n = piece.read_at(&mut buf[..to_read], in_piece_off)?;
        if n == 0 {
            return Ok(None);
        }

        let new_off = off + (n as u64);
        self.shared.offset.store(new_off, Ordering::Release);
        self.shared.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
        {
            let mut st = self.shared.park_state.lock();
            st.backend_pos = new_off;
        }
        self.shared.last_access.store(now_unix(), Ordering::Release);

        // Trigger background eviction sweep when crossing the end of downloaded piece data.
        if (in_piece_off + n) as i64 >= piece.size() {
            self.cache.trigger_clean_async();
        }
        Ok(Some(n))
    }
}

impl Drop for TorrReader {
    fn drop(&mut self) {
        self.close();
    }
}

impl AsyncRead for TorrReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            if this.closed || this.cache.is_closed() {
                if this.in_flight_poll {
                    this.shared.end_io();
                    this.in_flight_poll = false;
                }
                return Poll::Ready(Ok(()));
            }
            if this.cancel.is_cancelled() {
                if this.in_flight_poll {
                    this.shared.end_io();
                    this.in_flight_poll = false;
                }
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "context canceled",
                )));
            }

            if !this.in_flight_poll {
                this.shared.begin_io();
                this.in_flight_poll = true;
            }

            if let Some(wait_fut) = this.pending_wait.as_mut() {
                match wait_fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(())) => {
                        this.pending_wait = None;
                    }
                    Poll::Ready(Err(e)) => {
                        this.pending_wait = None;
                        this.shared.end_io();
                        this.in_flight_poll = false;
                        return Poll::Ready(Err(e));
                    }
                }
            }

            let dst = buf.initialize_unfilled();
            match this.try_read_available(dst) {
                Ok(Some(n)) => {
                    buf.advance(n);
                    this.shared.end_io();
                    this.in_flight_poll = false;
                    return Poll::Ready(Ok(()));
                }
                Ok(None) => {
                    // Ensure priorities are armed for the piece we are about to wait on.
                    this.cache.recompute_priorities();
                    let off = this.shared.offset.load(Ordering::Acquire);
                    let piece_len = this.cache.piece_length().max(1);
                    let abs_off = this.shared.file_offset.saturating_add(off);
                    let piece_id = (abs_off / piece_len) as usize;
                    let in_piece_off = (abs_off % piece_len) as usize;
                    let responsive = this.shared.responsive.load(Ordering::Acquire);

                    let Some(piece) = this.cache.get_piece(piece_id) else {
                        this.shared.end_io();
                        this.in_flight_poll = false;
                        return Poll::Ready(Ok(()));
                    };

                    let cache = Arc::clone(&this.cache);
                    let cancel = this.cancel.clone();
                    let close_notify = cache.close_notifier();
                    let piece_notify = piece.notifier();

                    this.pending_wait = Some(Box::pin(async move {
                        let piece_fut = piece_notify.notified();
                        let close_fut = close_notify.notified();
                        tokio::pin!(piece_fut);
                        tokio::pin!(close_fut);
                        // Register interest BEFORE re-checking availability to prevent lost wakeups.
                        piece_fut.as_mut().enable();
                        close_fut.as_mut().enable();

                        if cache.is_closed() {
                            return Ok(());
                        }
                        if cancel.is_cancelled() {
                            return Err(io::Error::new(
                                io::ErrorKind::Interrupted,
                                "context canceled",
                            ));
                        }
                        if piece.available_bytes_at(in_piece_off, responsive) > 0 {
                            return Ok(());
                        }

                        tokio::select! {
                            _ = &mut piece_fut => Ok(()),
                            _ = &mut close_fut => Ok(()),
                            _ = cancel.cancelled() => Err(io::Error::new(
                                io::ErrorKind::Interrupted,
                                "context canceled",
                            )),
                        }
                    }));
                }
                Err(e) => {
                    this.shared.end_io();
                    this.in_flight_poll = false;
                    return Poll::Ready(Err(e));
                }
            }
        }
    }
}

impl AsyncSeek for TorrReader {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        self.seek_sync(position).map(|_| ())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.offset()))
    }
}

/// Sync `Read + Seek` adapter around `TorrReader` (for `spawn_blocking` / `tors-disc`).
pub struct SyncTorrReader {
    inner: TorrReader,
    handle: tokio::runtime::Handle,
}

impl SyncTorrReader {
    pub fn set_readahead(&self, length: i64) {
        self.inner.set_readahead(length);
    }

    pub fn set_responsive(&self, enabled: bool) {
        self.inner.set_responsive(enabled);
    }

    pub fn set_cancellation(&mut self, token: CancellationToken) {
        self.inner.set_cancellation(token);
    }

    pub fn close(&mut self) {
        self.inner.close();
    }
}

impl Read for SyncTorrReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.handle.block_on(self.inner.read_chunk(buf))
    }
}

impl Seek for SyncTorrReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.inner.seek_sync(pos)
    }
}

/// Helper counter used by `Cache` to track concurrent reader peak atomically.
pub(crate) fn update_max_atomic(max: &AtomicUsize, current: usize) {
    let mut prev = max.load(Ordering::Relaxed);
    while current > prev {
        match max.compare_exchange_weak(prev, current, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => prev = actual,
        }
    }
}
