//! Embedded WebUI assets (`rust-embed` over `assets/`) with ETag and Cache-Control.
//!
//! Direct port of `server/web/pages/template/serve.go` and `route.go`.

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use rust_embed::Embed;

#[derive(Embed)]
#[folder = "assets/"]
pub struct WebAssets;

/// Serve an embedded asset by request path (without leading slash, empty = `index.html`).
pub fn serve_asset(path: &str, headers: &HeaderMap) -> Option<Response> {
    let clean = path.trim_start_matches('/');
    let asset_path = if clean.is_empty() {
        "index.html"
    } else {
        clean
    };

    let file = WebAssets::get(asset_path)?;
    let immutable = asset_path.starts_with("static/");
    let cache_control = if immutable {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };

    let etag = format!("\"{}\"", hex::encode(&file.metadata.sha256_hash()[..16]));
    let mime = asset_mime_type(asset_path);

    let inm = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if etag_matches(inm, &etag) {
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = StatusCode::NOT_MODIFIED;
        let h = resp.headers_mut();
        if let Ok(v) = HeaderValue::from_str(cache_control) {
            h.insert(header::CACHE_CONTROL, v);
        }
        if let Ok(v) = HeaderValue::from_str(&etag) {
            h.insert(header::ETAG, v);
        }
        return Some(resp);
    }

    let mut resp = (StatusCode::OK, file.data.into_owned()).into_response();
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(mime) {
        h.insert(header::CONTENT_TYPE, v);
    }
    if let Ok(v) = HeaderValue::from_str(cache_control) {
        h.insert(header::CACHE_CONTROL, v);
    }
    if let Ok(v) = HeaderValue::from_str(&etag) {
        h.insert(header::ETAG, v);
    }
    Some(resp)
}

/// Serve `index.html` for SPA fallback routes.
pub fn serve_index(headers: &HeaderMap) -> Response {
    serve_asset("index.html", headers)
        .unwrap_or_else(|| (StatusCode::NOT_FOUND, "WebUI index.html not found").into_response())
}

/// Exact port of Go `etagMatches`: supports quoted exact match, weak `W/` prefix,
/// comma-separated list, and wildcard `*`.
pub fn etag_matches(header: &str, etag: &str) -> bool {
    for tag in header.split(',') {
        let tag = tag.trim();
        if tag == "*" || tag.strip_prefix("W/").unwrap_or(tag) == etag {
            return true;
        }
    }
    false
}

/// MIME type matching `server/web/pages/template/route.go`.
pub fn asset_mime_type(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".html") || lower.ends_with(".htm") {
        "text/html; charset=utf-8"
    } else if lower.ends_with(".js") {
        "application/javascript; charset=utf-8"
    } else if lower.ends_with(".css") {
        "text/css; charset=utf-8"
    } else if lower.ends_with(".json") || lower.ends_with(".map") {
        "application/json"
    } else if lower.ends_with(".webmanifest") {
        "application/manifest+json"
    } else if lower.ends_with(".xml") {
        "text/xml; charset=utf-8"
    } else if lower.ends_with(".txt") {
        "text/plain; charset=utf-8"
    } else if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".ico") {
        "image/vnd.microsoft.icon"
    } else if lower.ends_with(".svg") {
        "image/svg+xml"
    } else if lower.ends_with(".woff2") {
        "font/woff2"
    } else if lower.ends_with(".woff") {
        "font/woff"
    } else {
        mime_guess::from_path(path).first_raw().unwrap_or("application/octet-stream")
    }
}
