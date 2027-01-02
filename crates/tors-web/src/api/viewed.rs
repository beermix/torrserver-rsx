//! `POST /viewed` (`set`, `rem`, `list` with `timecode`).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;

use crate::backend::ViewedEntryDto;
use crate::error::ApiError;
use crate::AppState;

#[derive(Debug, Deserialize)]
pub struct ViewedReq {
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub hash: String,
    #[serde(default)]
    pub file_index: i32,
    #[serde(default)]
    pub timecode: f64,
}

/// `POST /viewed`
pub async fn viewed(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let req: ViewedReq = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(e.to_string()))?;

    match req.action.as_str() {
        "set" => {
            if req.hash.is_empty() {
                return Err(ApiError::bad_request("hash is required"));
            }
            state
                .backend
                .set_viewed(ViewedEntryDto {
                    hash: req.hash.to_ascii_lowercase(),
                    file_index: req.file_index,
                    timecode: req.timecode,
                })
                .map_err(|e| ApiError::internal(e.to_string()))?;
            Ok(StatusCode::OK.into_response())
        }
        "rem" => {
            if req.hash.is_empty() {
                return Err(ApiError::bad_request("hash is required"));
            }
            state
                .backend
                .rem_viewed(ViewedEntryDto {
                    hash: req.hash.to_ascii_lowercase(),
                    file_index: req.file_index,
                    timecode: req.timecode,
                })
                .map_err(|e| ApiError::internal(e.to_string()))?;
            Ok(StatusCode::OK.into_response())
        }
        "list" => {
            let list = state.backend.list_viewed(&req.hash.to_ascii_lowercase());
            Ok((StatusCode::OK, Json(list)).into_response())
        }
        _ => Ok(StatusCode::OK.into_response()),
    }
}
