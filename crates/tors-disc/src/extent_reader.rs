use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Arc;

use crate::error::DiscError;
use crate::fs::{
    FileOpener, FileReader, ReaderMetrics, VirtualStreamReader, DEFAULT_STREAM_READAHEAD,
};
use crate::types::ByteExtent;

/// Presents a logical slice `[slice_start, slice_start + slice_len)` over an ordered
/// list of `ByteExtent`s as a `Read + Seek` stream.
///
/// # Invariant
/// Strictly **<= 1** underlying `FileReader` is active at any instant. Moving to a
/// different `file_path` ALWAYS closes and drops the previous `FileReader` BEFORE
/// opening the next file, and immediately configures `set_responsive()` and
/// `set_readahead(16 MiB)` on open.
pub struct ExtentSliceReader {
    opener: Arc<dyn FileOpener>,
    extents: Vec<ByteExtent>,
    ext_starts: Vec<u64>,
    slice_start: u64,
    slice_len: u64,

    pos: u64,
    cur_path: String,
    cur_reader: Option<Box<dyn FileReader>>,
    closed: bool,

    responsive: bool,
    readahead_bytes: u64,
    metrics: Option<Arc<ReaderMetrics>>,
}

impl ExtentSliceReader {
    /// Creates a new `ExtentSliceReader` over `extents` restricted to
    /// `[slice_start, slice_start + slice_len)`.
    pub fn new(
        opener: Arc<dyn FileOpener>,
        extents: Vec<ByteExtent>,
        slice_start: u64,
        slice_len: u64,
    ) -> Result<Self, DiscError> {
        let mut ext_starts = Vec::with_capacity(extents.len());
        let mut total: u64 = 0;
        for (i, ext) in extents.iter().enumerate() {
            ext_starts.push(total);
            total = total.checked_add(ext.length).ok_or_else(|| {
                DiscError::InvalidFormat(format!("extent {i} length overflow"))
            })?;
        }
        let slice_end = slice_start
            .checked_add(slice_len)
            .ok_or_else(|| DiscError::InvalidFormat("slice bounds overflow".into()))?;
        if slice_end > total {
            return Err(DiscError::InvalidFormat(format!(
                "slice [{slice_start}, {slice_end}) exceeds total extent length {total}"
            )));
        }

        Ok(Self {
            opener,
            extents,
            ext_starts,
            slice_start,
            slice_len,
            pos: 0,
            cur_path: String::new(),
            cur_reader: None,
            closed: false,
            responsive: true,
            readahead_bytes: DEFAULT_STREAM_READAHEAD,
            metrics: None,
        })
    }

    pub fn with_responsive(mut self, responsive: bool) -> Self {
        self.responsive = responsive;
        self
    }

    pub fn with_readahead(mut self, readahead_bytes: u64) -> Self {
        self.readahead_bytes = readahead_bytes;
        self
    }

    pub fn with_metrics(mut self, metrics: Arc<ReaderMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn len(&self) -> u64 {
        self.slice_len
    }

    pub fn is_empty(&self) -> bool {
        self.slice_len == 0
    }

    fn close_current(&mut self) -> io::Result<()> {
        if let Some(mut reader) = self.cur_reader.take() {
            self.cur_path.clear();
            let res = reader.close();
            drop(reader);
            if let Some(m) = &self.metrics {
                m.record_close();
            }
            return res;
        }
        Ok(())
    }

    fn ensure_file_reader(&mut self, file_path: &str) -> io::Result<&mut Box<dyn FileReader>> {
        if self.cur_reader.is_some() && self.cur_path == file_path {
            return Ok(self.cur_reader.as_mut().expect("checked is_some"));
        }

        // Strict invariant: ALWAYS close and drop the previous reader BEFORE opening next.
        let _ = self.close_current();

        let mut nr = self.opener.open_file(file_path)?;
        if let Some(m) = &self.metrics {
            m.record_open();
        }
        if self.responsive {
            nr.set_responsive();
        }
        if self.readahead_bytes > 0 {
            nr.set_readahead(self.readahead_bytes);
        }

        self.cur_path.clear();
        self.cur_path.push_str(file_path);
        self.cur_reader = Some(nr);
        Ok(self.cur_reader.as_mut().expect("just inserted"))
    }

    fn find_extent(&self, abs_pos: u64) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.extents.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let end = self.ext_starts[mid].saturating_add(self.extents[mid].length);
            if end <= abs_pos {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo >= self.extents.len() {
            None
        } else {
            Some(lo)
        }
    }
}

impl Read for ExtentSliceReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.closed {
            return Err(DiscError::ReaderClosed.into_io());
        }
        if buf.is_empty() || self.pos >= self.slice_len {
            return Ok(0);
        }

        let remaining = self.slice_len - self.pos;
        let abs_pos = self.slice_start + self.pos;
        let Some(ext_idx) = self.find_extent(abs_pos) else {
            return Ok(0);
        };

        let ext_start = self.ext_starts[ext_idx];
        let ext_off = abs_pos - ext_start;
        let avail = self.extents[ext_idx].length - ext_off;
        let phys_off = self.extents[ext_idx].offset + ext_off;
        let file_path = self.extents[ext_idx].file_path.clone();

        let to_read = (buf.len() as u64).min(remaining).min(avail) as usize;
        let target_buf = &mut buf[..to_read];

        let reader = self.ensure_file_reader(&file_path)?;
        let n = reader.read_at(phys_off, target_buf)?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for ExtentSliceReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        if self.closed {
            return Err(DiscError::ReaderClosed.into_io());
        }
        let target: i128 = match pos {
            SeekFrom::Start(off) => off as i128,
            SeekFrom::Current(off) => self.pos as i128 + off as i128,
            SeekFrom::End(off) => self.slice_len as i128 + off as i128,
        };
        if target < 0 {
            return Err(DiscError::NegativeOffset.into_io());
        }
        let target_u64 = u64::try_from(target)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "seek offset overflow"))?;
        self.pos = target_u64;
        Ok(self.pos)
    }
}

impl VirtualStreamReader for ExtentSliceReader {
    fn len(&self) -> u64 {
        self.slice_len
    }

    fn close(&mut self) -> io::Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.close_current()
    }
}

impl Drop for ExtentSliceReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
