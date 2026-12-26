//! `/ssl/*` certificate management API routes.
//!
//! Full 1:1 port of `server/web/ssl_api.go`.

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Multipart, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::error::ApiError;
use crate::sslcerts::{
    self, CertInfo, MAX_PEM_SIZE,
};
use crate::tls_server::cert_ips;
use crate::AppState;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SslStatus {
    pub enabled: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub port: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub http_port: String,
    pub http_enabled: bool,
    pub force_https: bool,
    pub http_media: bool,
    pub read_only: bool,
    pub cert_from_flags: bool,
    pub cert: CertInfo,
}

fn current_ssl_status(state: &AppState) -> SslStatus {
    let sets = state.backend.get_settings();
    let mut st = SslStatus {
        enabled: state.config.ssl,
        port: String::new(),
        http_port: state.config.port.clone(),
        http_enabled: state.http_enabled(),
        force_https: false,
        http_media: false,
        read_only: state.config.read_only,
        cert_from_flags: state.cert_from_flags(),
        cert: sslcerts::inspect(&state.config.path, &sets.ssl_cert, &sets.ssl_key),
    };
    if state.config.ssl {
        st.port = state.config.ssl_port.clone();
        st.force_https = state.config.force_https;
        st.http_media = state.config.force_https && state.config.http_media;
    }
    st
}

fn deny_cert_change(state: &AppState) -> Option<Response> {
    if !state.config.ssl {
        return Some(
            ApiError::conflict("HTTPS is not enabled (start TorrServer with --ssl)")
                .into_response(),
        );
    }
    if state.config.read_only {
        return Some(ApiError::forbidden("Read-only mode").into_response());
    }
    if state.cert_from_flags() {
        return Some(
            ApiError::conflict("the certificate is set by --sslcert/--sslkey").into_response(),
        );
    }
    None
}

fn set_ssl_cert_paths(state: &AppState, cert: &str, key: &str) {
    let mut sets = state.backend.get_settings();
    let old_cert = sets.ssl_cert.clone();
    let old_key = sets.ssl_key.clone();
    if old_cert == cert && old_key == key {
        return;
    }
    sets.ssl_cert = cert.to_string();
    sets.ssl_key = key.to_string();
    let _ = state.backend.set_settings(sets);

    if sslcerts::is_uploaded(&state.config.path, &old_cert, &old_key)
        && !sslcerts::is_uploaded(&state.config.path, cert, key)
    {
        if let Err(e) = sslcerts::remove_uploaded(&state.config.path) {
            tracing::warn!("Error removing uploaded certificate: {e}");
        }
    }
}

/// `GET /ssl/status`
pub async fn ssl_status(State(state): State<Arc<AppState>>) -> Json<SslStatus> {
    Json(current_ssl_status(&state))
}

/// `GET /ssl/cert` — serves certificate chain PEM (never private key).
pub async fn ssl_cert_download(State(state): State<Arc<AppState>>) -> Response {
    let sets = state.backend.get_settings();
    if !state.config.ssl || sets.ssl_cert.is_empty() || sets.ssl_key.is_empty() {
        return ApiError::not_found("no certificate configured").into_response();
    }
    let data = match std::fs::read(&sets.ssl_cert) {
        Ok(d) => d,
        Err(e) => return ApiError::not_found(e.to_string()).into_response(),
    };
    let name = if sslcerts::is_generated(&state.config.path, &sets.ssl_cert, &sets.ssl_key) {
        "torrserver.crt".to_string()
    } else {
        PathBuf::from(&sets.ssl_cert)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("cert.pem")
            .to_string()
    };

    let mut resp = Response::new(Body::from(data));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-x509-ca-cert"),
    );
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{name}\"")) {
        resp.headers_mut().insert(header::CONTENT_DISPOSITION, v);
    }
    resp
}

/// `POST /ssl/upload`
pub async fn ssl_upload(
    State(state): State<Arc<AppState>>,
    mut multipart: Multipart,
) -> Response {
    if let Some(resp) = deny_cert_change(&state) {
        return resp;
    }

    let mut cert_pem: Option<Vec<u8>> = None;
    let mut key_pem: Option<Vec<u8>> = None;

    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        match field.bytes().await {
            Ok(bytes) => {
                if bytes.len() > MAX_PEM_SIZE {
                    return ApiError::bad_request(format!("{name}: file is too large"))
                        .into_response();
                }
                match name.as_str() {
                    "cert" => cert_pem = Some(bytes.to_vec()),
                    "key" => key_pem = Some(bytes.to_vec()),
                    _ => {}
                }
            }
            Err(e) => return ApiError::bad_request(e.to_string()).into_response(),
        }
    }

    let Some(cert_bytes) = cert_pem else {
        return ApiError::bad_request("cert: file is required").into_response();
    };
    let Some(key_bytes) = key_pem else {
        return ApiError::bad_request("key: file is required").into_response();
    };

    let _guard = state.ssl_mu.lock();
    match sslcerts::save_uploaded(&state.config.path, &cert_bytes, &key_bytes) {
        Ok((cert, key)) => {
            tracing::info!("Uploaded HTTPS certificate saved: {cert}");
            set_ssl_cert_paths(&state, &cert, &key);
            (StatusCode::OK, Json(current_ssl_status(&state))).into_response()
        }
        Err(e) => ApiError::bad_request(e.to_string()).into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct SslPathsReq {
    #[serde(default)]
    pub cert: String,
    #[serde(default)]
    pub key: String,
}

/// `POST /ssl/paths`
pub async fn ssl_set_paths(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Response {
    if let Some(resp) = deny_cert_change(&state) {
        return resp;
    }
    let req: SslPathsReq = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(_) => {
            return ApiError::bad_request("cert and key paths are required").into_response();
        }
    };
    if req.cert.is_empty() || req.key.is_empty() {
        return ApiError::bad_request("cert and key paths are required").into_response();
    }
    let cert = std::fs::canonicalize(&req.cert).unwrap_or_else(|_| PathBuf::from(&req.cert));
    let key = std::fs::canonicalize(&req.key).unwrap_or_else(|_| PathBuf::from(&req.key));
    if let Err(e) = sslcerts::verify_cert_key_files(&cert, &key) {
        return ApiError::bad_request(e.to_string()).into_response();
    }

    let _guard = state.ssl_mu.lock();
    set_ssl_cert_paths(
        &state,
        &cert.to_string_lossy(),
        &key.to_string_lossy(),
    );
    (StatusCode::OK, Json(current_ssl_status(&state))).into_response()
}

/// `POST /ssl/selfsigned`
pub async fn ssl_use_self_signed(State(state): State<Arc<AppState>>) -> Response {
    if let Some(resp) = deny_cert_change(&state) {
        return resp;
    }
    let _guard = state.ssl_mu.lock();
    let (c0, k0) = sslcerts::generated_paths(&state.config.path);
    let ips = cert_ips(&state.config.ips);
    match sslcerts::ensure_cert(
        &state.config.path,
        &c0.to_string_lossy(),
        &k0.to_string_lossy(),
        &ips,
    ) {
        Ok((cert, key, _)) => {
            set_ssl_cert_paths(&state, &cert, &key);
            (StatusCode::OK, Json(current_ssl_status(&state))).into_response()
        }
        Err(e) => ApiError::internal(e.to_string()).into_response(),
    }
}

/// `POST /ssl/regenerate`
pub async fn ssl_regenerate(State(state): State<Arc<AppState>>) -> Response {
    if let Some(resp) = deny_cert_change(&state) {
        return resp;
    }
    let _guard = state.ssl_mu.lock();
    let sets = state.backend.get_settings();
    if !sslcerts::is_generated(&state.config.path, &sets.ssl_cert, &sets.ssl_key) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "not using the self-signed certificate" })),
        )
            .into_response();
    }
    let ips = cert_ips(&state.config.ips);
    match sslcerts::make_cert_key_files(&state.config.path, &ips) {
        Ok((cert, key)) => {
            set_ssl_cert_paths(&state, &cert, &key);
            (StatusCode::OK, Json(current_ssl_status(&state))).into_response()
        }
        Err(e) => ApiError::internal(e.to_string()).into_response(),
    }
}
