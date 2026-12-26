//! `POST /torrents`, `POST /torrent/upload`, and `POST /cache`.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Multipart, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::error::ApiError;
use crate::link::{is_torrs_link, parse_link, parse_torrent_bytes, parse_torrs_hash};
use crate::AppState;

/// Timeout for `POST /torrents` `action: "get"` waiting on metadata / virtual disc plan.
const GET_TORRENT_WAIT_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Debug, Deserialize)]
pub struct TorrReq {
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub link: String,
    #[serde(default)]
    pub hash: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub poster: String,
    #[serde(default)]
    pub data: String,
    #[serde(default)]
    pub save_to_db: bool,
}

/// `POST /torrents` (`add`, `get`, `set`, `rem`, `list`, `drop`, `wipe`)
pub async fn torrents(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let req: TorrReq = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;

    match req.action.as_str() {
        "add" => add_torrent(state, req).await,
        "get" => get_torrent(state, req).await,
        "set" => set_torrent(state, req),
        "rem" => rem_torrent(state, req),
        "list" => list_torrents(state),
        "drop" => drop_torrent(state, req),
        "wipe" => wipe_torrents(state),
        other => Err(ApiError::bad_request(format!("unknown action: \"{other}\""))),
    }
}

async fn add_torrent(state: Arc<AppState>, mut req: TorrReq) -> Result<Response, ApiError> {
    if req.link.is_empty() {
        return Err(ApiError::bad_request("link is empty"));
    }
    req.link = req.link.replace("&amp;", "&");

    let spec = if is_torrs_link(&req.link) {
        let s = parse_torrs_hash(&req.link)
            .map_err(|e| ApiError::bad_request(format!("error parse torrshash: {e}")))?;
        if req.title.is_empty() {
            req.title = s.title.clone();
        }
        if req.poster.is_empty() {
            req.poster = s.poster.clone();
        }
        if req.category.is_empty() {
            req.category = s.category.clone();
        }
        s
    } else {
        parse_link(&req.link)
            .map_err(|e| ApiError::bad_request(format!("error parse link: {e}")))?
    };

    let st = state
        .backend
        .add_torrent(
            spec,
            req.title,
            req.poster,
            req.data,
            req.category,
            req.save_to_db,
        )
        .await
        .map_err(|e| ApiError::internal(format!("error adding torrent: {e}")))?;

    if state.backend.get_settings().enable_dlna {
        state.backend.restart_services();
    }
    Ok((StatusCode::OK, Json(st)).into_response())
}

async fn get_torrent(state: Arc<AppState>, req: TorrReq) -> Result<Response, ApiError> {
    if req.hash.is_empty() {
        return Err(ApiError::bad_request("hash is empty"));
    }
    match state
        .backend
        .get_torrent_wait(&req.hash, GET_TORRENT_WAIT_TIMEOUT)
        .await
    {
        Some(st) => Ok((StatusCode::OK, Json(st)).into_response()),
        None => Ok(StatusCode::NOT_FOUND.into_response()),
    }
}

fn set_torrent(state: Arc<AppState>, req: TorrReq) -> Result<Response, ApiError> {
    if req.hash.is_empty() {
        return Err(ApiError::bad_request("hash is empty"));
    }
    state
        .backend
        .set_torrent(&req.hash, req.title, req.poster, req.category, req.data);
    Ok(StatusCode::OK.into_response())
}

fn rem_torrent(state: Arc<AppState>, req: TorrReq) -> Result<Response, ApiError> {
    if req.hash.is_empty() {
        return Err(ApiError::bad_request("hash is empty"));
    }
    state.backend.rem_torrent(&req.hash);
    if state.backend.get_settings().enable_dlna {
        state.backend.restart_services();
    }
    Ok(StatusCode::OK.into_response())
}

/// Fast 0ms `list` using `list_torrents()` (never blocks on virtual disc probing).
fn list_torrents(state: Arc<AppState>) -> Result<Response, ApiError> {
    let list = state.backend.list_torrents();
    Ok((StatusCode::OK, Json(list)).into_response())
}

fn drop_torrent(state: Arc<AppState>, req: TorrReq) -> Result<Response, ApiError> {
    if req.hash.is_empty() {
        return Err(ApiError::bad_request("hash is empty"));
    }
    state.backend.drop_torrent(&req.hash);
    Ok(StatusCode::OK.into_response())
}

fn wipe_torrents(state: Arc<AppState>) -> Result<Response, ApiError> {
    for t in state.backend.list_torrents() {
        state.backend.rem_torrent(&t.hash);
    }
    if state.backend.get_settings().enable_dlna {
        state.backend.restart_services();
    }
    Ok(StatusCode::OK.into_response())
}

/// `POST /torrent/upload` (multipart `.torrent` upload with metadata fields)
pub async fn torrent_upload(
    State(state): State<Arc<AppState>>,
    mut multipart: Multipart,
) -> Result<Response, ApiError> {
    let mut save = false;
    let mut title = String::new();
    let mut category = String::new();
    let mut poster = String::new();
    let mut data = String::new();
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| ApiError::bad_request(e.to_string()))?
    {
        let name = field.name().unwrap_or("").to_string();
        let file_name = field.file_name().map(str::to_string);

        match name.as_str() {
            "save" => {
                save = true;
                let _ = field.bytes().await;
            }
            "title" => {
                if let Ok(t) = field.text().await {
                    title = t;
                }
            }
            "category" => {
                if let Ok(c) = field.text().await {
                    category = c;
                }
            }
            "poster" => {
                if let Ok(p) = field.text().await {
                    poster = p;
                }
            }
            "data" => {
                if let Ok(d) = field.text().await {
                    data = d;
                }
            }
            _ => {
                if let Some(fname) = file_name {
                    let bytes = field
                        .bytes()
                        .await
                        .map_err(|e| ApiError::bad_request(e.to_string()))?;
                    files.push((fname, bytes.to_vec()));
                } else {
                    let _ = field.bytes().await;
                }
            }
        }
    }

    let mut stats = Vec::new();
    for (fname, bytes) in files {
        tracing::info!("add .torrent {fname}");
        let spec = parse_torrent_bytes(&bytes, &fname);
        match state
            .backend
            .add_torrent(
                spec,
                title.clone(),
                poster.clone(),
                data.clone(),
                category.clone(),
                save,
            )
            .await
        {
            Ok(st) => stats.push(st),
            Err(e) => {
                tracing::warn!("error upload torrent {fname}: {e}");
            }
        }
    }

    if stats.len() == 1 {
        return Ok((StatusCode::OK, Json(stats.remove(0))).into_response());
    }
    Ok((StatusCode::OK, Json(stats)).into_response())
}

#[derive(Debug, Deserialize)]
pub struct CacheReq {
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub hash: String,
}

/// `POST /cache` (`action: "get"`)
pub async fn cache(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let req: CacheReq = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    if req.action != "get" {
        return Err(ApiError::bad_request("unknown action"));
    }
    if req.hash.is_empty() {
        return Err(ApiError::bad_request("hash is empty"));
    }
    match state.backend.cache_state(&req.hash) {
        Some(st) => Ok((StatusCode::OK, Json(st)).into_response()),
        None => {
            if state.backend.get_torrent(&req.hash).is_some() {
                Ok((StatusCode::OK, Json(json!({}))).into_response())
            } else {
                Ok(StatusCode::NOT_FOUND.into_response())
            }
        }
    }
}
