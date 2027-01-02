//! Core API routes: `/echo`, `/shutdown`, `/settings`, `/mediabase`,
//! `/storage/settings`, `/tmdb/settings`, `/ffp/status`, `/ffp/{hash}/{id}`.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::api::playlist::media_base_url;
use crate::backend::BtSetsDto;
use crate::error::ApiError;
use crate::tls_server::IsTlsConnection;
use crate::AppState;

/// `GET /echo` -> `200 text/plain` `torrserver-rsx 1.5.0`
pub async fn echo() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        crate::VERSION,
    )
}

/// `GET /shutdown` and `GET /shutdown/{*reason}`
pub async fn shutdown(
    State(state): State<Arc<AppState>>,
    reason: Option<Path<String>>,
) -> StatusCode {
    let reason_str = reason
        .map(|Path(r)| r.replace('/', ""))
        .unwrap_or_default();
    if state.config.read_only && reason_str.is_empty() {
        return StatusCode::FORBIDDEN;
    }
    let s = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        s.trigger_shutdown();
    });
    StatusCode::OK
}

#[derive(Debug, Deserialize)]
pub struct SettingsReq {
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub sets: Option<BtSetsDto>,
}

/// `POST /settings` (`get`, `set`, `def`)
pub async fn settings(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let req: SettingsReq = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;

    match req.action.as_str() {
        "get" => Ok((StatusCode::OK, Json(state.backend.get_settings())).into_response()),
        "set" => {
            let sets = req
                .sets
                .ok_or_else(|| ApiError::bad_request("sets is empty"))?;
            state
                .backend
                .set_settings(sets)
                .map_err(|e| ApiError::internal(e.to_string()))?;
            state.backend.restart_services();
            Ok(StatusCode::OK.into_response())
        }
        "def" => {
            state
                .backend
                .set_default_settings()
                .map_err(|e| ApiError::internal(e.to_string()))?;
            state.backend.restart_services();
            Ok(StatusCode::OK.into_response())
        }
        _ => Err(ApiError::bad_request("action is empty")),
    }
}

// --- Media Base URL ---

#[derive(Debug, Serialize)]
pub struct MediaBaseResponse {
    pub base: String,
}

/// `GET /mediabase`
pub async fn media_base(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    tls: Option<Extension<IsTlsConnection>>,
) -> Response {
    let is_tls = tls.map(|Extension(t)| t.0).unwrap_or(false);
    let base = media_base_url(&state, &headers, is_tls);
    let mut resp = (StatusCode::OK, Json(MediaBaseResponse { base })).into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

// --- Storage Settings ---

/// `GET /storage/settings`
pub async fn get_storage_settings(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    Json(state.backend.get_storage_preferences())
}

/// `POST /storage/settings`
pub async fn update_storage_settings(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    if state.config.read_only {
        return Err(ApiError::forbidden("Read-only mode"));
    }

    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let mut prefs = serde_json::Map::new();
    if content_type.starts_with("application/x-www-form-urlencoded") {
        let form_str = String::from_utf8_lossy(&body);
        for part in form_str.split('&') {
            if let Some((k, v)) = part.split_once('=') {
                let key = crate::link::unescape_query(k);
                let val = crate::link::unescape_query(v);
                if (key == "settings" || key == "viewed") && !val.is_empty() {
                    prefs.insert(key, serde_json::Value::String(val));
                }
            }
        }
    } else {
        let val: serde_json::Value = serde_json::from_slice(&body)
            .map_err(|e| ApiError::bad_request(e.to_string()))?;
        let obj = val
            .as_object()
            .ok_or_else(|| ApiError::bad_request("expected JSON object"))?;
        for (k, v) in obj {
            prefs.insert(k.clone(), v.clone());
        }
    }

    if let Some(s) = prefs.get("settings").and_then(|v| v.as_str()) {
        if !s.is_empty() && s != "json" && s != "bbolt" && s != "redb" {
            return Err(ApiError::bad_request("Invalid settings storage value"));
        }
    }
    if let Some(v) = prefs.get("viewed").and_then(|v| v.as_str()) {
        if !v.is_empty() && v != "json" && v != "bbolt" && v != "redb" {
            return Err(ApiError::bad_request("Invalid viewed storage value"));
        }
    }
    if prefs.is_empty() {
        return Err(ApiError::bad_request("No preferences provided"));
    }

    state
        .backend
        .set_storage_preferences(serde_json::Value::Object(prefs))
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(Json(json!({ "status": "ok" })))
}

// --- TMDB Settings ---

/// `GET /tmdb/settings`
pub async fn tmdb_settings(State(state): State<Arc<AppState>>) -> Json<crate::backend::TmdbConfigDto> {
    Json(state.backend.get_settings().tmdb_settings)
}

// --- FFProbe ---

#[derive(Debug, Serialize)]
pub struct FfprobeStatusResponse {
    pub available: bool,
}

/// `GET /ffp/status`
pub async fn ffprobe_status(State(state): State<Arc<AppState>>) -> Json<FfprobeStatusResponse> {
    Json(FfprobeStatusResponse {
        available: state.backend.ffprobe_available(),
    })
}

/// `GET /ffp/{hash}/{id}`
pub async fn ffp(
    State(state): State<Arc<AppState>>,
    Path((hash, id)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if hash.is_empty() || id.is_empty() {
        return Err(ApiError::not_found("link should not be empty"));
    }
    if !state.backend.ffprobe_available() {
        return Err(ApiError::not_found("ffprobe binary not found"));
    }
    let base = state.loopback_base_url();
    let link = format!("{base}/play/{hash}/{id}");
    let data = state
        .backend
        .ffprobe_url(&link)
        .await
        .map_err(|e| ApiError::bad_request(format!("error getting data: {e}")))?;
    Ok(Json(data))
}
