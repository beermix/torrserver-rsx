//! RuTor & Torznab search routes (`/search`, `/torznab/search`, `/torznab/test`).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::error::ApiError;
use crate::link::{parse_query_params, unescape_query};
use crate::AppState;

/// `GET /search` and `GET /search/{*query}`
pub async fn rutor_search(
    State(state): State<Arc<AppState>>,
    uri: Uri,
    path_query: Option<Path<String>>,
) -> Response {
    if !state.backend.get_settings().enable_rutor_search {
        return (StatusCode::BAD_REQUEST, Json(Vec::<String>::new())).into_response();
    }
    let params = parse_query_params(uri.query());
    let raw = params
        .get("query")
        .cloned()
        .or_else(|| path_query.map(|Path(q)| q))
        .unwrap_or_default();
    let query = unescape_query(&raw);
    let list = state.backend.rutor_search(&query).await;
    (StatusCode::OK, Json(list)).into_response()
}

/// `GET /torznab/search` and `GET /torznab/search/{*query}`
pub async fn torznab_search(
    State(state): State<Arc<AppState>>,
    uri: Uri,
    path_query: Option<Path<String>>,
) -> Response {
    if !state.backend.get_settings().enable_torznab_search {
        return (StatusCode::BAD_REQUEST, Json(Vec::<String>::new())).into_response();
    }
    let params = parse_query_params(uri.query());
    let raw = params
        .get("query")
        .cloned()
        .or_else(|| path_query.map(|Path(q)| q))
        .unwrap_or_default();
    let index = params
        .get("index")
        .and_then(|s| s.parse::<i32>().ok())
        .unwrap_or(-1);
    let query = unescape_query(&raw);
    let list = state.backend.torznab_search(&query, index).await;
    (StatusCode::OK, Json(list)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct TorznabTestReq {
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub key: String,
}

/// `POST /torznab/test`
pub async fn torznab_test(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    let req: TorznabTestReq = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    match state.backend.torznab_test(&req.host, &req.key).await {
        Ok(()) => Ok(Json(json!({ "success": true }))),
        Err(e) => Ok(Json(json!({ "success": false, "error": e.to_string() }))),
    }
}
