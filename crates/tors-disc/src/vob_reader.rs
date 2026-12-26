use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Arc;

use crate::error::DiscError;
use crate::extent_reader::ExtentSliceReader;
use crate::fs::{FileOpener, ReaderMetrics, VirtualStreamReader, DEFAULT_STREAM_READAHEAD};
use crate::types::ClipSegment;

/// Concatenates one or more raw `ClipSegment`s (`StreamMode::RawConcat`: DVD VOB cells
/// or ISO-backed clips) into a linear `Read + Seek` stream while maintaining strictly
/// **<= 1** active underlying `FileReader` at any instant.
pub struct MultiVOBReadSeeker {
    opener: Arc<dyn FileOpener>,
    segs: Vec<ClipSegment>,
    seg_starts: Vec<u64>,
    total_len: u64,

    pos: u64,
    cur_seg: Option<usize>,
    cur_sr: Option<ExtentSliceReader>,
    closed: bool,

    responsive: bool,
    readahead_bytes: u64,
    metrics: Option<Arc<ReaderMetrics>>,
}

impl MultiVOBReadSeeker {
    pub fn new(opener: Arc<dyn FileOpener>, segs: Vec<ClipSegment>) -> Result<Self, DiscError> {
        if segs.is_empty() {
            return Err(DiscError::InvalidFormat("no segments".into()));
        }
        let mut starts = Vec::with_capacity(segs.len());
        let mut total: u64 = 0;
        for (i, s) in segs.iter().enumerate() {
            starts.push(total);
            total = total.checked_add(s.clip_byte_len).ok_or_else(|| {
                DiscError::InvalidFormat(format!("segment {i} length overflow"))
            })?;
        }
        Ok(Self {
            opener,
            segs,
            seg_starts: starts,
            total_len: total,
            pos: 0,
            cur_seg: None,
            cur_sr: None,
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
        self.total_len
    }

    pub fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    fn close_cur(&mut self) -> io::Result<()> {
        self.cur_seg = None;
        if let Some(mut sr) = self.cur_sr.take() {
            return sr.close();
        }
        Ok(())
    }

    fn ensure_seg(&mut self, idx: usize) -> io::Result<&mut ExtentSliceReader> {
        if self.cur_seg == Some(idx) && self.cur_sr.is_some() {
            return Ok(self.cur_sr.as_mut().expect("checked is_some"));
        }

        // Strict invariant: close previous segment reader BEFORE opening next.
        let _ = self.close_cur();

        let seg = &self.segs[idx];
        let mut sr = ExtentSliceReader::new(
            Arc::clone(&self.opener),
            seg.extents.clone(),
            seg.clip_start_byte,
            seg.clip_byte_len,
        )
        .map_err(DiscError::into_io)?
        .with_responsive(self.responsive)
        .with_readahead(self.readahead_bytes);

        if let Some(m) = &self.metrics {
            sr = sr.with_metrics(Arc::clone(m));
        }

        self.cur_sr = Some(sr);
        self.cur_seg = Some(idx);
        Ok(self.cur_sr.as_mut().expect("just inserted"))
    }

    fn find_seg(&self, pos: u64) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.segs.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let end = self.seg_starts[mid].saturating_add(self.segs[mid].clip_byte_len);
            if end <= pos {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo >= self.segs.len() {
            None
        } else {
            Some(lo)
        }
    }
}

impl Read for MultiVOBReadSeeker {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.closed {
            return Err(DiscError::ReaderClosed.into_io());
        }
        if buf.is_empty() || self.pos >= self.total_len {
            return Ok(0);
        }
        let Some(idx) = self.find_seg(self.pos) else {
            return Ok(0);
        };
        let local_off = self.pos - self.seg_starts[idx];
        let rem = self.segs[idx].clip_byte_len - local_off;
        let to_read = (buf.len() as u64).min(rem) as usize;

        let sr = self.ensure_seg(idx)?;
        sr.seek(SeekFrom::Start(local_off))?;
        let n = sr.read(&mut buf[..to_read])?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for MultiVOBReadSeeker {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        if self.closed {
            return Err(DiscError::ReaderClosed.into_io());
        }
        let target: i128 = match pos {
            SeekFrom::Start(off) => off as i128,
            SeekFrom::Current(off) => self.pos as i128 + off as i128,
            SeekFrom::End(off) => self.total_len as i128 + off as i128,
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

impl VirtualStreamReader for MultiVOBReadSeeker {
    fn len(&self) -> u64 {
        self.total_len
    }

    fn close(&mut self) -> io::Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.close_cur()
    }
}

impl Drop for MultiVOBReadSeeker {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
