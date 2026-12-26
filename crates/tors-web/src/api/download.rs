//! `GET/HEAD /download/{size}` speed-test endpoint returning `size` MB of zeros.

use axum::extract::Path;
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::range::serve_zero_download;

/// `GET/HEAD /download/{size}`
pub async fn download(
    method: Method,
    headers: HeaderMap,
    Path(sz_str): Path<String>,
) -> Response {
    let Ok(sz_mb) = sz_str.parse::<u64>() else {
        return (StatusCode::BAD_REQUEST, "invalid size").into_response();
    };
    serve_zero_download(&method, &headers, sz_mb)
}
