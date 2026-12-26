//! Media Station X (`/msx/*`) endpoints matching TorrServer `server/web/msx/msx.go`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Json, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::webdav::BoxFuture;

pub const MSX_BASE: &str = "tsmsx.yourok.ru";
pub const DEFAULT_MSX_PARAM: &str =
    "menu:request:interaction:{SERVER}@{PREFIX}tsmsx.yourok.ru/start.html";

#[derive(Debug, Clone)]
pub struct MsxTorrentStatus {
    pub stat: i32,
    pub active_peers: i32,
    pub total_peers: i32,
    pub connected_seeders: i32,
}

/// Decoupled backend trait for Media Station X endpoints.
pub trait MsxBackend: Send + Sync + 'static {
    fn version(&self) -> String;
    fn default_scheme(&self) -> &str {
        "http"
    }
    fn torrent_exists<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, bool>;
    fn get_torrent_status<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Option<MsxTorrentStatus>>;
}

#[derive(Clone)]
struct MsxState {
    backend: Arc<dyn MsxBackend>,
    param: Arc<RwLock<String>>,
}

/// Formats MSX peer stamp text and color matching Go `msx.trn`.
pub fn format_stamp(st: Option<&MsxTorrentStatus>) -> (String, &'static str) {
    let Some(s) = st else {
        return (String::new(), "");
    };
    if s.stat >= 5 {
        return (String::new(), "");
    }
    let color = match s.stat {
        4 => "msx-red",
        3 => "msx-green",
        _ => "msx-yellow",
    };
    let text = format!(
        "{{ico:north}} {} / {} {{ico:south}} {}",
        s.active_peers, s.total_peers, s.connected_seeders
    );
    (text, color)
}

#[derive(Debug, Serialize)]
struct MsxStartResponse {
    name: &'static str,
    version: String,
    parameter: String,
    launcher: MsxLauncher,
}

#[derive(Debug, Serialize)]
struct MsxLauncher {
    #[serde(rename = "type")]
    kind: &'static str,
    image: String,
}

#[derive(Debug, Deserialize, Default)]
struct MsxTrnBody {
    #[serde(default, rename = "data", alias = "Data")]
    data: String,
}

/// Builds the axum [`Router`] for `/msx/start.json`, `/msx/trn`, and `/msx/imdb/{id}`.
pub fn msx_router(backend: Arc<dyn MsxBackend>) -> Router {
    let state = MsxState {
        backend,
        param: Arc::new(RwLock::new(DEFAULT_MSX_PARAM.to_string())),
    };
    Router::new()
        .route("/msx/start.json", get(get_start).post(post_start))
        .route("/msx/trn", get(get_trn).post(post_trn))
        .route("/msx/torrents.json", get(get_torrents_json))
        .route("/msx/imdb/{id}", get(get_imdb))
        .with_state(state)
}

fn origin_from_headers(headers: &HeaderMap, default_scheme: &str) -> String {
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default_scheme);
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1:8090");
    format!("{scheme}://{host}")
}

async fn get_start(State(state): State<MsxState>, headers: HeaderMap) -> Response {
    let origin = origin_from_headers(&headers, state.backend.default_scheme());
    let param = state.param.read().await.clone();
    Json(MsxStartResponse {
        name: "TorrServer",
        version: state.backend.version(),
        parameter: param,
        launcher: MsxLauncher {
            kind: "start",
            image: format!("{origin}/logo.png"),
        },
    })
    .into_response()
}

async fn post_start(State(state): State<MsxState>, Json(new_param): Json<String>) -> Response {
    *state.param.write().await = new_param;
    StatusCode::OK.into_response()
}

async fn get_trn(
    State(state): State<MsxState>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let exists = match query.get("hash").map(String::as_str) {
        Some(h) if !h.is_empty() => state.backend.torrent_exists(h).await,
        _ => false,
    };
    Json(exists).into_response()
}

async fn post_trn(
    State(state): State<MsxState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    body: Option<Json<MsxTrnBody>>,
) -> Response {
    if let Some(hash) = query.get("hash").filter(|h| !h.is_empty()) {
        let status = state.backend.get_torrent_status(hash).await;
        let (st, sc) = format_stamp(status.as_ref());
        let colored = if sc.is_empty() {
            String::new()
        } else {
            format!("{{col:{sc}}}")
        };
        return Json(json!({
            "response": {
                "status": 200,
                "text": "OK",
                "data": {
                    "action": format!("player:label:position:{{VALUE}}{{tb}}{{tb}}{colored}{st}")
                }
            }
        }))
        .into_response();
    }

    let data = body.map(|b| b.0.data).unwrap_or_default();
    if data.is_empty() {
        return Json(json!({
            "response": {
                "status": 400,
                "text": "Bad Request",
                "message": "data is not set"
            }
        }))
        .into_response();
    }

    let hash = data.rsplit(':').next().unwrap_or(&data);
    let status = state.backend.get_torrent_status(hash).await;
    let (st, sc) = format_stamp(status.as_ref());
    let mut inner = json!({ "stamp": st, "stampColor": sc });
    if !sc.is_empty() {
        let origin = origin_from_headers(&headers, state.backend.default_scheme());
        inner["live"] = json!({
            "type": "airtime",
            "duration": 3000,
            "over": {
                "action": format!("execute:{origin}/msx/trn"),
                "data": data
            }
        });
    }

    Json(json!({
        "response": {
            "status": 200,
            "text": "OK",
            "data": {
                "action": data,
                "data": inner
            }
        }
    }))
    .into_response()
}

async fn get_torrents_json(State(state): State<MsxState>, headers: HeaderMap) -> Response {
    let origin = origin_from_headers(&headers, state.backend.default_scheme());
    Json(json!({
        "type": "list",
        "headline": "TorrServer",
        "extension": state.backend.version(),
        "action": format!("link:{origin}/msx/start.json"),
        "items": Value::Array(Vec::new())
    }))
    .into_response()
}

async fn get_imdb(Path(raw_id): Path<String>) -> Response {
    let id = raw_id.trim_start_matches('/');
    let want_json = id.ends_with(".json");
    let query_id = if want_json {
        id.to_string()
    } else {
        format!("{id}.json")
    };
    let url = format!("https://v2.sg.media-imdb.com/suggestion/h/{query_id}");
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
    else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let Ok(resp) = client.get(&url).send().await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    if !resp.status().is_success() || want_json {
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::OK);
        let body = resp.bytes().await.unwrap_or_default();
        return (status, body).into_response();
    }
    let Ok(val) = resp.json::<Value>().await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let img = val
        .get("d")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|item| item.get("i"))
        .and_then(|i| i.get("imageUrl"))
        .and_then(Value::as_str);
    match img {
        Some(u) if !u.is_empty() => (
            StatusCode::MOVED_PERMANENTLY,
            [("location", u.to_string())],
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_stamp() {
        let (t, c) = format_stamp(Some(&MsxTorrentStatus {
            stat: 3,
            active_peers: 4,
            total_peers: 10,
            connected_seeders: 2,
        }));
        assert_eq!(c, "msx-green");
        assert_eq!(t, "{ico:north} 4 / 10 {ico:south} 2");

        let (_, c4) = format_stamp(Some(&MsxTorrentStatus {
            stat: 4,
            active_peers: 0,
            total_peers: 0,
            connected_seeders: 0,
        }));
        assert_eq!(c4, "msx-red");

        let (t5, c5) = format_stamp(Some(&MsxTorrentStatus {
            stat: 5,
            active_peers: 1,
            total_peers: 1,
            connected_seeders: 1,
        }));
        assert_eq!((t5.as_str(), c5), ("", ""));
    }
}
