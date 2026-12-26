use std::io::{self, Read, Seek, SeekFrom};
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;

use crate::error::DiscError;
use crate::types::ByteExtent;

/// Default readahead applied immediately when opening a physical torrent file reader
/// (16 MiB — matches the TorrServer virtual disc spec).
pub const DEFAULT_STREAM_READAHEAD: u64 = 16 << 20;

/// Abstracts an optical disc filesystem (a directory tree inside a torrent or an `.iso` image).
#[async_trait]
pub trait DiscFs: Send + Sync {
    /// Returns the relative prefix of the disc root (`""` or `"MovieDir/"`).
    fn root_prefix(&self) -> &str;

    /// Returns deterministically sorted child entry names inside `rel_path` (case-insensitive).
    async fn list_dir(&self, rel_path: &str) -> Result<Vec<String>, DiscError>;

    /// Returns all file paths under this disc root (relative to `root_prefix`).
    async fn list_files(&self) -> Result<Vec<String>, DiscError>;

    /// Returns the logical size of the file at `rel_path` in bytes.
    async fn file_size(&self, rel_path: &str) -> Result<u64, DiscError>;

    /// Reads a metadata file (`<= max_size`) completely.
    async fn read_file(&self, rel_path: &str, max_size: u64) -> Result<Vec<u8>, DiscError>;

    /// Returns the physical byte extents backing `rel_path` inside torrent files.
    async fn extents(&self, rel_path: &str) -> Result<Vec<ByteExtent>, DiscError>;
}

/// Seekable, closeable reader over a single physical torrent file.
pub trait FileReader: Read + Seek + Send {
    /// Hints the cache readahead window size in bytes.
    fn set_readahead(&mut self, _bytes: u64) {}

    /// Enables responsive wakeup mode on the underlying cache reader.
    fn set_responsive(&mut self) {}

    /// Reads starting at absolute byte offset `offset`.
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.seek(SeekFrom::Start(offset))?;
        self.read(buf)
    }

    /// Explicitly releases the underlying reader resources.
    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Opens physical torrent files for streaming virtual readers.
pub trait FileOpener: Send + Sync {
    fn open_file(&self, file_path: &str) -> io::Result<Box<dyn FileReader>>;
}

/// Unified streaming interface returned for any `VirtualEntry` (`Direct`, `TsRebase`, `RawConcat`).
pub trait VirtualStreamReader: Read + Seek + Send {
    /// Exact deterministic stream length in bytes (for HTTP `Content-Length` and `Range`).
    fn len(&self) -> u64;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Explicitly closes any active underlying `FileReader`.
    fn close(&mut self) -> io::Result<()>;
}

/// Atomic concurrency and lifecycle counters for verifying the strict
/// `max_concurrent_readers <= 1` invariant in tests and diagnostics.
#[derive(Debug, Default)]
pub struct ReaderMetrics {
    active: AtomicUsize,
    max_concurrent: AtomicUsize,
    total_opens: AtomicUsize,
    total_closes: AtomicUsize,
}

impl ReaderMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_open(&self) {
        self.total_opens.fetch_add(1, Ordering::SeqCst);
        let cur = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        let mut prev = self.max_concurrent.load(Ordering::SeqCst);
        while cur > prev {
            match self.max_concurrent.compare_exchange(
                prev,
                cur,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }

    pub fn record_close(&self) {
        self.total_closes.fetch_add(1, Ordering::SeqCst);
        self.active.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn active(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    pub fn max_concurrent(&self) -> usize {
        self.max_concurrent.load(Ordering::SeqCst)
    }

    pub fn total_opens(&self) -> usize {
        self.total_opens.load(Ordering::SeqCst)
    }

    pub fn total_closes(&self) -> usize {
        self.total_closes.load(Ordering::SeqCst)
    }
}
