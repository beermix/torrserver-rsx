//! Core API routes: `/echo`, `/shutdown`, `/settings`, `/waf`, `/mediabase`,
//! `/storage/settings`, `/tmdb/settings`, `/gst/settings`, `/ffp/status`, `/ffp/{hash}/{id}`.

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
use crate::waf::{ListsUpdate, WafSnapshot, WafWarning};
use crate::AppState;

/// `GET /echo` -> `200 text/plain` `MatriX.153-rs`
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

// --- WAF API ---

#[derive(Debug, Serialize, Deserialize)]
pub struct WafResponse {
    pub whitelist: String,
    pub blacklist: String,
    pub referers: String,
    pub ip_enabled: bool,
    pub referer_enabled: bool,
    pub read_only: bool,
    pub warnings: Vec<WafWarning>,
}

#[derive(Debug, Deserialize)]
pub struct WafUpdateReq {
    pub whitelist: Option<String>,
    pub blacklist: Option<String>,
    pub referers: Option<String>,
}

fn snapshot_to_response(snap: WafSnapshot, read_only: bool) -> WafResponse {
    WafResponse {
        whitelist: snap.whitelist_text,
        blacklist: snap.blacklist_text,
        referers: snap.referers_text,
        ip_enabled: snap.ip_enabled,
        referer_enabled: snap.referer_enabled,
        read_only,
        warnings: snap.warnings,
    }
}

/// `GET /waf`
pub async fn get_waf(State(state): State<Arc<AppState>>) -> Json<WafResponse> {
    Json(snapshot_to_response(
        state.waf.snapshot(),
        state.config.read_only,
    ))
}

/// `POST /waf`
pub async fn update_waf(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Result<Json<WafResponse>, ApiError> {
    if state.config.read_only {
        return Err(ApiError::forbidden("Read-only mode"));
    }
    let req: WafUpdateReq = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    let (Some(whitelist), Some(blacklist), Some(referers)) =
        (req.whitelist, req.blacklist, req.referers)
    else {
        return Err(ApiError::bad_request(
            "whitelist, blacklist, and referers are required",
        ));
    };

    let snap = state
        .waf
        .update(ListsUpdate {
            whitelist,
            blacklist,
            referers,
        })
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(Json(snapshot_to_response(snap, state.config.read_only)))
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

// --- GStreamer Settings ---

/// `GET /gst/settings`
pub async fn get_gst_settings(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    Json(state.backend.gst_settings_get())
}

/// `POST /gst/settings`
pub async fn update_gst_settings(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Response {
    let val: serde_json::Value = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    match state.backend.gst_settings_update(val) {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err((code, msg)) => {
            let status = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (status, Json(json!({ "error": msg }))).into_response()
        }
    }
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
