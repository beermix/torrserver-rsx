//! Buffered `Read + Seek` wrapper amortizing small HTTP reads while preserving unread
//! buffer contents on failed seeks (1:1 port of Go `server/torr/stream_buffer.go`).

use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};

pub struct BufferedStreamReader<R: Read + Seek> {
    inner: BufReader<R>,
}

impl<R: Read + Seek> BufferedStreamReader<R> {
    pub fn new(source: R, capacity: usize) -> Self {
        Self {
            inner: BufReader::with_capacity(capacity.max(1), source),
        }
    }

    pub fn into_inner(self) -> R {
        self.inner.into_inner()
    }
}

impl<R: Read + Seek> Read for BufferedStreamReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.read(buf)
    }
}

impl<R: Read + Seek> BufRead for BufferedStreamReader<R> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        self.inner.fill_buf()
    }

    fn consume(&mut self, amt: usize) {
        self.inner.consume(amt);
    }
}

impl<R: Read + Seek> Seek for BufferedStreamReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let buffered = self.inner.buffer().len() as i64;
        let adjusted = match pos {
            SeekFrom::Current(off) => SeekFrom::Current(off - buffered),
            other => other,
        };
        // Seek the underlying source BEFORE discarding the buffer so a failed seek
        // (e.g. negative offset) preserves unread buffered bytes.
        let new_pos = self.inner.get_mut().seek(adjusted)?;
        // Only reset buffer after the underlying seek succeeded.
        self.inner.consume(buffered as usize);
        Ok(new_pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    struct CountingReader {
        inner: Cursor<Vec<u8>>,
        reads: usize,
    }

    impl Read for CountingReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.reads += 1;
            self.inner.read(buf)
        }
    }

    impl Seek for CountingReader {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }

    /// Port of Go `TestStreamBufferReadAndSeek`.
    #[test]
    fn stream_buffer_read_and_seek() {
        let data: Vec<u8> = b"abcdefghijklmnopqrstuvwxyz".repeat(1000);
        let mut r = BufferedStreamReader::new(Cursor::new(data.clone()), 4096);
        let mut p = [0u8; 17];
        r.read_exact(&mut p).unwrap();
        assert_eq!(&p[..], &data[..17]);
        assert_eq!(r.stream_position().unwrap(), 17);

        r.read_exact(&mut p).unwrap();
        assert_eq!(&p[..], &data[17..34]);

        let pos = r.seek(SeekFrom::Current(-10)).unwrap();
        assert_eq!(pos, 24);
        r.read_exact(&mut p).unwrap();
        assert_eq!(&p[..], &data[24..41]);

        r.seek(SeekFrom::End(-19)).unwrap();
        let mut tail = Vec::new();
        r.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, data[data.len() - 19..]);
    }

    /// Port of Go `TestStreamBufferFailedSeekKeepsUnreadData`.
    #[test]
    fn stream_buffer_failed_seek_keeps_unread_data() {
        let data: Vec<u8> = b"abcdefghijklmnopqrstuvwxyz".repeat(100);
        let mut r = BufferedStreamReader::new(Cursor::new(data.clone()), 4096);
        let mut p = [0u8; 17];
        r.read_exact(&mut p).unwrap();
        // Seeking before byte 0 fails
        assert!(r.seek(SeekFrom::Current(-100)).is_err());
        // Unread buffered bytes remain intact
        r.read_exact(&mut p).unwrap();
        assert_eq!(&p[..], &data[17..34]);
    }

    /// Port of Go `TestStreamBufferAmortizesHTTPReads`.
    #[test]
    fn stream_buffer_amortizes_small_reads() {
        let data: Vec<u8> = b"abcdefghijklmnopqrstuvwxyz".repeat(4000);
        let run = |buffered: bool| -> usize {
            let src = CountingReader {
                inner: Cursor::new(data.clone()),
                reads: 0,
            };
            let mut out = Vec::with_capacity(data.len());
            let mut chunk = [0u8; 256];
            if buffered {
                let mut r = BufferedStreamReader::new(src, 1 << 20);
                loop {
                    let n = r.read(&mut chunk).unwrap();
                    if n == 0 {
                        break;
                    }
                    out.extend_from_slice(&chunk[..n]);
                }
                assert_eq!(out, data);
                r.into_inner().reads
            } else {
                let mut r = src;
                loop {
                    let n = r.read(&mut chunk).unwrap();
                    if n == 0 {
                        break;
                    }
                    out.extend_from_slice(&chunk[..n]);
                }
                assert_eq!(out, data);
                r.reads
            }
        };
        let unbuffered = run(false);
        let buffered = run(true);
        assert!(
            buffered * 8 < unbuffered,
            "small reads were not amortized: unbuffered={unbuffered}, buffered={buffered}"
        );
    }
}
