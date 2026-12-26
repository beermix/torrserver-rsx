//! Read-only WebDAV axum handler matching TorrServer `server/torrfs/webdav/webdav.go`.
//!
//! Supports `OPTIONS`, `PROPFIND` (Depth 0 / 1), `GET`, and `HEAD` (including RFC 7233
//! single byte-range requests) backed by a decoupled [`FsProvider`] trait so `tors-web`
//! can wire it to `tors-bt` + `tors-disc`.

use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, Response, StatusCode, Uri, header};
use axum::routing::any;
use bytes::Bytes;
use quick_xml::escape::escape as xml_escape;

/// Dyn-compatible boxed future alias (avoids requiring the `async-trait` crate).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Metadata for a virtual directory or file exposed over WebDAV.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsEntry {
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub mod_time_unix: i64,
    pub content_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsError {
    NotFound,
    PermissionDenied,
    InvalidPath,
    Internal(String),
}

/// Decoupled read-only filesystem provider implemented by `tors-web`.
pub trait FsProvider: Send + Sync + 'static {
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<FsEntry, FsError>>;
    fn list_dir<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Vec<FsEntry>, FsError>>;
    fn read_range<'a>(
        &'a self,
        path: &'a str,
        start: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes, FsError>>;
}

#[derive(Clone)]
struct WebDavState {
    prefix: String,
    provider: Arc<dyn FsProvider>,
}

/// Builds an axum [`Router`] serving read-only WebDAV under `prefix` (e.g. `"/dav"`).
pub fn webdav_router(prefix: &str, provider: Arc<dyn FsProvider>) -> Router {
    let norm_prefix = format!("/{}", prefix.trim_matches('/'));
    let state = WebDavState {
        prefix: norm_prefix.clone(),
        provider,
    };

    let wildcard = if norm_prefix == "/" {
        "/{*path}".to_string()
    } else {
        format!("{norm_prefix}/{{*path}}")
    };

    Router::new()
        .route(&norm_prefix, any(handle_webdav))
        .route(&wildcard, any(handle_webdav))
        .with_state(state)
}

async fn handle_webdav(
    State(state): State<WebDavState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response<Body> {
    let rel_path = strip_prefix_and_clean(uri.path(), &state.prefix);

    match method.as_str() {
        "OPTIONS" => options_response(),
        "PROPFIND" => handle_propfind(&state, &rel_path, &headers).await,
        "GET" | "HEAD" => {
            handle_get_or_head(&state, &rel_path, method == Method::HEAD, &headers).await
        }
        "PUT" | "DELETE" | "MKCOL" | "COPY" | "MOVE" | "PROPPATCH" => {
            Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Body::from("read-only WebDAV"))
                .unwrap()
        }
        "LOCK" | "UNLOCK" => Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header(header::ALLOW, "OPTIONS, PROPFIND, GET, HEAD")
            .body(Body::empty())
            .unwrap(),
        _ => Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header(header::ALLOW, "OPTIONS, PROPFIND, GET, HEAD")
            .body(Body::empty())
            .unwrap(),
    }
}

fn options_response() -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::ALLOW, "OPTIONS, PROPFIND, GET, HEAD")
        .header("DAV", "1")
        .header("MS-Author-Via", "DAV")
        .body(Body::empty())
        .unwrap()
}

async fn handle_propfind(
    state: &WebDavState,
    rel_path: &str,
    headers: &HeaderMap,
) -> Response<Body> {
    let depth = headers
        .get("depth")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("1");

    let entry = match state.provider.stat(rel_path).await {
        Ok(e) => e,
        Err(err) => return fs_error_response(err),
    };

    let mut responses = vec![(make_href(&state.prefix, rel_path, entry.is_dir), entry.clone())];
    if entry.is_dir && depth != "0" {
        match state.provider.list_dir(rel_path).await {
            Ok(children) => {
                for child in children {
                    let child_rel = if rel_path.is_empty() {
                        child.name.clone()
                    } else {
                        format!("{rel_path}/{}", child.name)
                    };
                    responses.push((make_href(&state.prefix, &child_rel, child.is_dir), child));
                }
            }
            Err(err) => return fs_error_response(err),
        }
    }

    let xml = render_multistatus_xml(&responses);
    Response::builder()
        .status(StatusCode::MULTI_STATUS)
        .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
        .body(Body::from(xml))
        .unwrap()
}

async fn handle_get_or_head(
    state: &WebDavState,
    rel_path: &str,
    is_head: bool,
    headers: &HeaderMap,
) -> Response<Body> {
    let entry = match state.provider.stat(rel_path).await {
        Ok(e) => e,
        Err(err) => return fs_error_response(err),
    };
    if entry.is_dir {
        return Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .body(Body::from("cannot GET directory"))
            .unwrap();
    }

    let total = entry.size;
    let content_type = if entry.content_type.is_empty() {
        "application/octet-stream"
    } else {
        entry.content_type.as_str()
    };

    let (status, start, len, content_range) = match headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
    {
        None => (StatusCode::OK, 0, total, None),
        Some(range_hdr) => match parse_single_range(range_hdr, total) {
            Some((s, e)) => (
                StatusCode::PARTIAL_CONTENT,
                s,
                e - s + 1,
                Some(format!("bytes {s}-{e}/{total}")),
            ),
            None => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                    .body(Body::empty())
                    .unwrap();
            }
        },
    };

    let mut builder = Response::builder()
        .status(status)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, len.to_string());

    if let Ok(ct) = HeaderValue::from_str(content_type) {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    if let Some(cr) = content_range {
        builder = builder.header(header::CONTENT_RANGE, cr);
    }

    if is_head || len == 0 {
        return builder.body(Body::empty()).unwrap();
    }

    match state.provider.read_range(rel_path, start, len).await {
        Ok(data) => builder.body(Body::from(data)).unwrap(),
        Err(err) => fs_error_response(err),
    }
}

fn fs_error_response(err: FsError) -> Response<Body> {
    let (status, msg) = match err {
        FsError::NotFound => (StatusCode::NOT_FOUND, "not found"),
        FsError::PermissionDenied => (StatusCode::FORBIDDEN, "forbidden"),
        FsError::InvalidPath => (StatusCode::BAD_REQUEST, "invalid path"),
        FsError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal error"),
    };
    Response::builder()
        .status(status)
        .body(Body::from(msg))
        .unwrap()
}

/// Normalizes a WebDAV request path relative to `prefix`, rejecting `..` traversal.
pub fn strip_prefix_and_clean(uri_path: &str, prefix: &str) -> String {
    let decoded = percent_encoding::percent_decode_str(uri_path)
        .decode_utf8_lossy()
        .into_owned();
    let norm_prefix = prefix.trim_end_matches('/');
    let rest = decoded
        .strip_prefix(norm_prefix)
        .unwrap_or(&decoded)
        .trim_start_matches('/');
    clean_webdav_path(rest)
}

/// Cleans a WebDAV path mirroring Go `cleanWebDAVPath` (returns `""` for root).
pub fn clean_webdav_path(name: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for seg in name.split('/') {
        match seg {
            "" | "." => continue,
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    parts.join("/")
}

fn make_href(prefix: &str, rel_path: &str, is_dir: bool) -> String {
    let base = prefix.trim_end_matches('/');
    if rel_path.is_empty() {
        return format!("{base}/");
    }
    let encoded: Vec<String> = rel_path
        .split('/')
        .map(|seg| {
            percent_encoding::utf8_percent_encode(
                seg,
                percent_encoding::NON_ALPHANUMERIC,
            )
            .to_string()
        })
        .collect();
    if is_dir {
        format!("{base}/{}/", encoded.join("/"))
    } else {
        format!("{base}/{}", encoded.join("/"))
    }
}

/// Renders a WebDAV `207 Multi-Status` XML body for `PROPFIND`.
pub fn render_multistatus_xml(items: &[(String, FsEntry)]) -> String {
    let mut out = String::from(
        r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#,
    );
    for (href, entry) in items {
        let _ = write!(
            out,
            "<D:response><D:href>{}</D:href><D:propstat><D:prop><D:displayname>{}</D:displayname>",
            xml_escape(href),
            xml_escape(&entry.name),
        );
        if entry.is_dir {
            out.push_str("<D:resourcetype><D:collection/></D:resourcetype>");
        } else {
            let ct = if entry.content_type.is_empty() {
                "application/octet-stream"
            } else {
                entry.content_type.as_str()
            };
            let _ = write!(
                out,
                "<D:resourcetype/><D:getcontentlength>{}</D:getcontentlength><D:getcontenttype>{}</D:getcontenttype>",
                entry.size,
                xml_escape(ct),
            );
        }
        out.push_str("</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>");
    }
    out.push_str("</D:multistatus>");
    out
}

/// Parses a single RFC 7233 `bytes=...` range header into inclusive `(start, end)`.
pub fn parse_single_range(header_val: &str, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    let spec = header_val.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (start_s, end_s) = spec.split_once('-')?;
    let start_s = start_s.trim();
    let end_s = end_s.trim();
    if start_s.is_empty() {
        let suffix: u64 = end_s.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        Some((start, total - 1))
    } else {
        let start: u64 = start_s.parse().ok()?;
        if start >= total {
            return None;
        }
        let end = if end_s.is_empty() {
            total - 1
        } else {
            end_s.parse::<u64>().ok()?.min(total - 1)
        };
        if end < start {
            return None;
        }
        Some((start, end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clean_webdav_path() {
        assert_eq!(clean_webdav_path(""), "");
        assert_eq!(clean_webdav_path("/"), "");
        assert_eq!(clean_webdav_path("movie/../tv/show.mkv"), "tv/show.mkv");
        assert_eq!(clean_webdav_path("../../etc/passwd"), "etc/passwd");
        assert_eq!(strip_prefix_and_clean("/dav/movie/a%20b.mkv", "/dav"), "movie/a b.mkv");
    }

    #[test]
    fn test_parse_single_range() {
        assert_eq!(parse_single_range("bytes=0-9", 100), Some((0, 9)));
        assert_eq!(parse_single_range("bytes=50-", 100), Some((50, 99)));
        assert_eq!(parse_single_range("bytes=-10", 100), Some((90, 99)));
        assert_eq!(parse_single_range("bytes=100-120", 100), None);
        assert_eq!(parse_single_range("bytes=20-10", 100), None);
        assert_eq!(parse_single_range("bytes=0-1", 0), None);
    }

    #[test]
    fn test_render_multistatus_xml() {
        let xml = render_multistatus_xml(&[
            (
                "/dav/".into(),
                FsEntry {
                    name: "/".into(),
                    is_dir: true,
                    size: 0,
                    mod_time_unix: 0,
                    content_type: String::new(),
                },
            ),
            (
                "/dav/a.mkv".into(),
                FsEntry {
                    name: "a.mkv".into(),
                    is_dir: false,
                    size: 4096,
                    mod_time_unix: 0,
                    content_type: "video/x-matroska".into(),
                },
            ),
        ]);
        assert!(xml.contains("<D:collection/>"));
        assert!(xml.contains("<D:getcontentlength>4096</D:getcontentlength>"));
        assert!(xml.contains("video/x-matroska"));
    }
}
