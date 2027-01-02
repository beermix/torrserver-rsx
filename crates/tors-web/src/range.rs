//! RFC 7233 HTTP Range streaming, MIME types, and speed-test zero stream.

use std::io::SeekFrom;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::body::Body;
use axum::http::header::{self, HeaderName, HeaderValue};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures::Stream;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt};
use tokio_util::sync::CancellationToken;

/// Default streaming chunk size (128 KiB, within the 64-256 KiB sweet spot).
pub const STREAM_CHUNK_SIZE: usize = 128 * 1024;

static TRANSFER_MODE_DLNA: HeaderName = HeaderName::from_static("transfermode.dlna.org");
static CONTENT_FEATURES_DLNA: HeaderName = HeaderName::from_static("contentfeatures.dlna.org");
static GET_CONTENT_FEATURES_DLNA: HeaderName =
    HeaderName::from_static("getcontentfeatures.dlna.org");
static X_STREAM_TIMEOUT: HeaderName = HeaderName::from_static("x-stream-timeout");

/// Parsed HTTP `Range` request against a known total file length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// Serve the entire file (`200 OK`).
    Full,
    /// Serve inclusive byte range `[start, end]` (`206 Partial Content`).
    Partial { start: u64, end: u64 },
    /// Range cannot be satisfied (`416 Range Not Satisfiable`).
    Unsatisfiable,
}

/// Parse an RFC 7233 single byte range header value (e.g. `bytes=0-1023`, `bytes=100-`, `bytes=-500`).
pub fn parse_range_header(header_val: Option<&str>, size: u64) -> ByteRange {
    let Some(raw) = header_val else {
        return ByteRange::Full;
    };
    let raw = raw.trim();
    if raw.is_empty() {
        return ByteRange::Full;
    }
    let Some(spec) = raw.strip_prefix("bytes=") else {
        // Non-bytes range units are ignored per RFC 7233.
        return ByteRange::Full;
    };
    let spec = spec.trim();
    // Multi-range requests fall back to full content for media players.
    if spec.contains(',') {
        return ByteRange::Full;
    }
    let Some((start_str, end_str)) = spec.split_once('-') else {
        return ByteRange::Full;
    };
    let start_str = start_str.trim();
    let end_str = end_str.trim();

    if size == 0 {
        return ByteRange::Unsatisfiable;
    }

    if start_str.is_empty() {
        // Suffix byte range: bytes=-N
        if end_str.is_empty() {
            return ByteRange::Full;
        }
        let Ok(suffix) = end_str.parse::<u64>() else {
            return ByteRange::Full;
        };
        if suffix == 0 {
            return ByteRange::Unsatisfiable;
        }
        let start = size.saturating_sub(suffix);
        return ByteRange::Partial {
            start,
            end: size - 1,
        };
    }

    let Ok(start) = start_str.parse::<u64>() else {
        return ByteRange::Full;
    };
    if start >= size {
        return ByteRange::Unsatisfiable;
    }

    if end_str.is_empty() {
        return ByteRange::Partial {
            start,
            end: size - 1,
        };
    }

    let Ok(end) = end_str.parse::<u64>() else {
        return ByteRange::Full;
    };
    if start > end {
        // Invalid syntax per RFC 7233 §2.1: ignore Range header.
        return ByteRange::Full;
    }
    let clamped_end = end.min(size - 1);
    ByteRange::Partial {
        start,
        end: clamped_end,
    }
}

/// Media-aware MIME type lookup (matching TorrServer expectations for TV players & DLNA).
pub fn mime_type_for_path(path: &str) -> &'static str {
    let ext = path
        .rsplit('.')
        .next()
        .map(|e| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        // Video containers (critical for TV players)
        "ts" | "m2ts" | "mts" => "video/mp2t",
        "mkv" => "video/x-matroska",
        "mp4" | "m4v" => "video/mp4",
        "mov" => "video/quicktime",
        "avi" => "video/x-msvideo",
        "webm" => "video/webm",
        "vob" => "video/mpeg",
        "mpg" | "mpeg" => "video/mpeg",
        "wmv" => "video/x-ms-wmv",
        "flv" => "video/x-flv",
        "asf" => "video/x-ms-asf",
        "ogv" => "video/ogg",
        "3gp" => "video/3gpp",
        "divx" => "video/divx",
        // Disc images
        "iso" => "application/x-iso9660-image",
        // Audio
        "mp3" => "audio/mpeg",
        "flac" => "audio/flac",
        "aac" => "audio/aac",
        "m4a" => "audio/mp4",
        "mka" => "audio/x-matroska",
        "ogg" | "oga" => "audio/ogg",
        "opus" => "audio/opus",
        "wav" => "audio/wav",
        "ac3" => "audio/ac3",
        "eac3" => "audio/eac3",
        "dts" => "audio/vnd.dts",
        "wma" => "audio/x-ms-wma",
        // Subtitles / playlists
        "vtt" => "text/vtt; charset=utf-8",
        "srt" => "application/x-subrip",
        "ass" | "ssa" => "text/x-ssa; charset=utf-8",
        "m3u" | "m3u8" => "audio/x-mpegurl",
        _ => mime_guess::from_path(path)
            .first_raw()
            .unwrap_or("application/octet-stream"),
    }
}

/// Async read+seek stream trait used by the HTTP Range responder.
pub trait AsyncSeekRead: AsyncRead + AsyncSeek + Send + Unpin + 'static {}
impl<T: AsyncRead + AsyncSeek + Send + Unpin + 'static> AsyncSeekRead for T {}

/// Options for HTTP Range streaming headers.
#[derive(Debug, Clone)]
pub struct StreamHeaders {
    pub file_name: String,
    pub content_type: String,
    pub etag: Option<String>,
    pub content_disposition: Option<String>,
    pub stream_timeout_secs: Option<i64>,
    pub dlna: bool,
}

fn is_rfc5987_attr_char(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#' | b'$' | b'&' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
        )
}

/// Formats an RFC 6266 / RFC 5987 `inline` `Content-Disposition` header value that always
/// satisfies HTTP ASCII header rules (`HeaderValue::from_str`), preserving Unicode filenames
/// via `filename*=UTF-8''...`.
pub fn format_inline_content_disposition(file_name: &str) -> String {
    let is_safe_ascii = !file_name.is_empty()
        && file_name
            .bytes()
            .all(|b| (0x20..=0x7E).contains(&b) && b != b'"' && b != b'\\');
    if is_safe_ascii {
        return format!("inline; filename=\"{file_name}\"");
    }

    let mut fallback = String::with_capacity(file_name.len());
    for ch in file_name.chars() {
        if ch.is_ascii() && (0x20..=0x7E).contains(&(ch as u8)) && ch != '"' && ch != '\\' {
            fallback.push(ch);
        } else {
            fallback.push('_');
        }
    }
    if fallback.is_empty() {
        fallback.push_str("file");
    }

    let mut encoded = String::with_capacity(file_name.len() * 2);
    for b in file_name.bytes() {
        if is_rfc5987_attr_char(b) {
            encoded.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut encoded, "%{b:02X}");
        }
    }
    format!("inline; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}

impl StreamHeaders {
    pub fn for_torrent_file(hash: &str, file_path: &str, timeout_secs: Option<i64>) -> Self {
        let etag_raw = format!("{hash}/{file_path}");
        let file_name = file_path
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or(file_path)
            .to_string();
        Self {
            content_type: mime_type_for_path(file_path).to_string(),
            etag: Some(format!("\"{}\"", hex::encode(etag_raw.as_bytes()))),
            content_disposition: Some(format_inline_content_disposition(&file_name)),
            file_name,
            stream_timeout_secs: timeout_secs,
            dlna: true,
        }
    }
}

/// Async byte-range stream yielding chunks and cancelling the underlying reader on drop.
struct RangeBodyStream {
    reader: Box<dyn AsyncSeekRead>,
    remaining: u64,
    buf: Vec<u8>,
    cancel: CancellationToken,
    on_drop: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Drop for RangeBodyStream {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(cb) = self.on_drop.take() {
            cb();
        }
    }
}

impl Stream for RangeBodyStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.remaining == 0 || this.cancel.is_cancelled() {
            return Poll::Ready(None);
        }
        let max_read = this.remaining.min(this.buf.len() as u64) as usize;
        let mut read_buf = tokio::io::ReadBuf::new(&mut this.buf[..max_read]);
        match Pin::new(&mut *this.reader).poll_read(cx, &mut read_buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => {
                let n = read_buf.filled().len();
                if n == 0 {
                    this.remaining = 0;
                    Poll::Ready(None)
                } else {
                    this.remaining -= n as u64;
                    Poll::Ready(Some(Ok(Bytes::copy_from_slice(read_buf.filled()))))
                }
            }
            Poll::Ready(Err(e)) => {
                this.remaining = 0;
                Poll::Ready(Some(Err(e)))
            }
        }
    }
}

/// Zero-byte stream for `/download/{size}` speed-test endpoint.
struct ZeroBodyStream {
    remaining: u64,
    chunk: Bytes,
}

impl Stream for ZeroBodyStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.remaining == 0 {
            return Poll::Ready(None);
        }
        let n = this.remaining.min(this.chunk.len() as u64) as usize;
        this.remaining -= n as u64;
        if n == this.chunk.len() {
            Poll::Ready(Some(Ok(this.chunk.clone())))
        } else {
            Poll::Ready(Some(Ok(this.chunk.slice(..n))))
        }
    }
}

fn apply_common_headers(
    resp: &mut Response,
    req_headers: &HeaderMap,
    meta: &StreamHeaders,
) {
    let h = resp.headers_mut();
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(header::CONNECTION, HeaderValue::from_static("close"));
    h.insert(
        header::SERVER,
        HeaderValue::from_static("TorrServer (Portable SDK for UPnP devices)"),
    );
    if let Ok(v) = HeaderValue::from_str(&meta.content_type) {
        h.insert(header::CONTENT_TYPE, v);
    }
    if let Some(ref etag) = meta.etag {
        if let Ok(v) = HeaderValue::from_str(etag) {
            h.insert(header::ETAG, v);
        }
    }
    if let Some(ref cd) = meta.content_disposition {
        if let Ok(v) = HeaderValue::from_str(cd) {
            h.insert(header::CONTENT_DISPOSITION, v);
        }
    }
    if let Some(timeout) = meta.stream_timeout_secs {
        if timeout > 0 {
            if let Ok(v) = HeaderValue::from_str(&timeout.to_string()) {
                h.insert(X_STREAM_TIMEOUT.clone(), v);
            }
        }
    }
    if meta.dlna {
        h.insert(
            TRANSFER_MODE_DLNA.clone(),
            HeaderValue::from_static("Streaming"),
        );
        if req_headers.contains_key(&GET_CONTENT_FEATURES_DLNA) {
            h.insert(
                CONTENT_FEATURES_DLNA.clone(),
                HeaderValue::from_static("DLNA.ORG_OP=11;DLNA.ORG_FLAGS=01700000000000000000000000000000"),
            );
        }
    }
}

/// Serve a seekable async reader with full RFC 7233 HTTP Range and `HEAD` support.
pub async fn serve_range_stream(
    method: &Method,
    req_headers: &HeaderMap,
    mut reader: Box<dyn AsyncSeekRead>,
    size: u64,
    meta: StreamHeaders,
    cancel: CancellationToken,
    on_drop: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Response {
    let range_hdr = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let range = parse_range_header(range_hdr, size);

    let (status, start, length, content_range) = match range {
        ByteRange::Full => (StatusCode::OK, 0, size, None),
        ByteRange::Partial { start, end } => (
            StatusCode::PARTIAL_CONTENT,
            start,
            end - start + 1,
            Some(format!("bytes {start}-{end}/{size}")),
        ),
        ByteRange::Unsatisfiable => {
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
            apply_common_headers(&mut resp, req_headers, &meta);
            if let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}")) {
                resp.headers_mut().insert(header::CONTENT_RANGE, v);
            }
            resp.headers_mut()
                .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
            if let Some(cb) = on_drop {
                cb();
            }
            return resp;
        }
    };

    if *method == Method::HEAD || length == 0 {
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = status;
        apply_common_headers(&mut resp, req_headers, &meta);
        if let Some(cr) = content_range {
            if let Ok(v) = HeaderValue::from_str(&cr) {
                resp.headers_mut().insert(header::CONTENT_RANGE, v);
            }
        }
        if let Ok(v) = HeaderValue::from_str(&length.to_string()) {
            resp.headers_mut().insert(header::CONTENT_LENGTH, v);
        }
        if let Some(cb) = on_drop {
            cb();
        }
        return resp;
    }

    if start > 0 {
        if let Err(e) = reader.seek(SeekFrom::Start(start)).await {
            if let Some(cb) = on_drop {
                cb();
            }
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("seek error: {e}"),
            )
                .into_response_plain();
        }
    }

    let stream = RangeBodyStream {
        reader,
        remaining: length,
        buf: vec![0u8; STREAM_CHUNK_SIZE],
        cancel,
        on_drop,
    };

    let mut resp = Response::new(Body::from_stream(stream));
    *resp.status_mut() = status;
    apply_common_headers(&mut resp, req_headers, &meta);
    if let Some(cr) = content_range {
        if let Ok(v) = HeaderValue::from_str(&cr) {
            resp.headers_mut().insert(header::CONTENT_RANGE, v);
        }
    }
    if let Ok(v) = HeaderValue::from_str(&length.to_string()) {
        resp.headers_mut().insert(header::CONTENT_LENGTH, v);
    }
    resp
}

/// Serve a zero-filled response of `size_bytes` for `/download/{size}` speed testing.
pub fn serve_zero_download(
    method: &Method,
    req_headers: &HeaderMap,
    size_mb: u64,
) -> Response {
    let size = size_mb.saturating_mul(1024 * 1024);
    let range_hdr = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let range = parse_range_header(range_hdr, size);

    let meta = StreamHeaders {
        file_name: format!("{size_mb}mb.bin"),
        content_type: "application/octet-stream".to_string(),
        etag: None,
        content_disposition: Some(format!("attachment; filename=\"{size_mb}mb.bin\"")),
        stream_timeout_secs: None,
        dlna: false,
    };

    let (status, length, content_range) = match range {
        ByteRange::Full => (StatusCode::OK, size, None),
        ByteRange::Partial { start, end } => (
            StatusCode::PARTIAL_CONTENT,
            end - start + 1,
            Some(format!("bytes {start}-{end}/{size}")),
        ),
        ByteRange::Unsatisfiable => {
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
            apply_common_headers(&mut resp, req_headers, &meta);
            if let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}")) {
                resp.headers_mut().insert(header::CONTENT_RANGE, v);
            }
            resp.headers_mut()
                .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
            return resp;
        }
    };

    let body = if *method == Method::HEAD || length == 0 {
        Body::empty()
    } else {
        let chunk = Bytes::from(vec![0u8; STREAM_CHUNK_SIZE]);
        Body::from_stream(ZeroBodyStream {
            remaining: length,
            chunk,
        })
    };

    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    apply_common_headers(&mut resp, req_headers, &meta);
    if let Some(cr) = content_range {
        if let Ok(v) = HeaderValue::from_str(&cr) {
            resp.headers_mut().insert(header::CONTENT_RANGE, v);
        }
    }
    if let Ok(v) = HeaderValue::from_str(&length.to_string()) {
        resp.headers_mut().insert(header::CONTENT_LENGTH, v);
    }
    resp
}

/// Helper to read all bytes from an `AsyncRead` up to `max_bytes`.
pub async fn read_all_limited(
    mut reader: Box<dyn AsyncSeekRead>,
    max_bytes: usize,
) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 32 * 1024];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if out.len() + n > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "file exceeds maximum allowed size",
            ));
        }
        out.extend_from_slice(&buf[..n]);
    }
    Ok(out)
}

trait PlainResp {
    fn into_response_plain(self) -> Response;
}

impl PlainResp for (StatusCode, String) {
    fn into_response_plain(self) -> Response {
        let mut resp = Response::new(Body::from(self.1));
        *resp.status_mut() = self.0;
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_disposition_supports_ascii_and_rfc5987_unicode() {
        let ascii = format_inline_content_disposition("Movie.2026.mkv");
        assert_eq!(ascii, "inline; filename=\"Movie.2026.mkv\"");
        assert!(HeaderValue::from_str(&ascii).is_ok());

        let cyr = format_inline_content_disposition("Серия 01 \"Пилот\".mkv");
        assert!(cyr.contains("filename*=UTF-8''"), "got: {cyr}");
        assert!(cyr.ends_with(".mkv"), "got: {cyr}");
        assert!(HeaderValue::from_str(&cyr).is_ok(), "invalid header: {cyr}");

        let emoji = format_inline_content_disposition("🎬 Фильм.mp4");
        assert!(emoji.contains("filename*=UTF-8''"), "got: {emoji}");
        assert!(HeaderValue::from_str(&emoji).is_ok(), "invalid header: {emoji}");
    }
}
