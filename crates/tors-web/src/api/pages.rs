//! Additional routes: `/stat`, `/magnets`, `/swagger/*`, `/msx/*`, `/files`, `/webdav/*`, `/mcp`.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde_json::json;

use crate::link::parse_query_params;
use crate::tls_server::IsTlsConnection;
use crate::AppState;

/// `GET /stat`
pub async fn stat_page(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        state.backend.write_status_text(),
    )
}

/// `GET /magnets`
pub async fn magnets_page(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let list = state.backend.list_torrents();
    let mut html = String::from("<div>");
    for t in list {
        let mut mag = format!("magnet:?xt=urn:btih:{}", t.hash);
        if !t.name.is_empty() {
            mag.push_str(&format!(
                "&dn={}",
                percent_encoding::utf8_percent_encode(&t.name, percent_encoding::NON_ALPHANUMERIC)
            ));
        }
        for tr in &t.trackers {
            mag.push_str(&format!(
                "&tr={}",
                percent_encoding::utf8_percent_encode(tr, percent_encoding::NON_ALPHANUMERIC)
            ));
        }
        html.push_str(&format!(
            "<p><a href='{mag}'>magnet:?xt=urn:btih:{}</a></p>",
            t.hash
        ));
    }
    html.push_str("</div>");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        html,
    )
}

/// `GET /swagger/{*any}`
pub async fn swagger(Path(any): Path<String>) -> Response {
    if any.ends_with("doc.json") {
        let doc = json!({
            "swagger": "2.0",
            "info": {
                "title": "Swagger Torrserver API",
                "version": crate::VERSION,
                "description": "Torrent streaming server (pure-Rust port)."
            },
            "basePath": "/",
            "paths": {
                "/echo": { "get": { "summary": "Tests server status" } },
                "/settings": { "post": { "summary": "Get / Set server settings" } },
                "/torrents": { "post": { "summary": "Handle torrents" } },
                "/torrent/upload": { "post": { "summary": "Upload .torrent files" } },
                "/cache": { "post": { "summary": "Return cache stats" } },
                "/stream": { "get": { "summary": "Multi usage streaming endpoint" } },
                "/play/{hash}/{id}": { "get": { "summary": "Play torrent file" } },
                "/subs/{hash}/{id}": { "get": { "summary": "External subtitles" } },
                "/viewed": { "post": { "summary": "Set / List / Remove viewed torrents" } },
                "/playlist": { "get": { "summary": "M3U playlist" } },
                "/playlistall/all.m3u": { "get": { "summary": "All torrents M3U playlist" } },
                "/download/{size}": { "get": { "summary": "Speed test file" } },
                "/waf": { "get": { "summary": "Get WAF lists" }, "post": { "summary": "Update WAF lists" } },
                "/mediabase": { "get": { "summary": "Base URL for external players" } },
                "/ssl/status": { "get": { "summary": "HTTPS status" } },
                "/ffp/status": { "get": { "summary": "ffprobe availability" } },
                "/ffp/{hash}/{id}": { "get": { "summary": "ffprobe metadata" } },
                "/tmdb/settings": { "get": { "summary": "TMDB settings" } },
                "/storage/settings": { "get": { "summary": "Get storage settings" }, "post": { "summary": "Update storage settings" } },
                "/gst/settings": { "get": { "summary": "Get GStreamer settings" }, "post": { "summary": "Update GStreamer settings" } },
                "/search/{query}": { "get": { "summary": "RuTor search" } },
                "/torznab/search/{query}": { "get": { "summary": "Torznab search" } },
                "/torznab/test": { "post": { "summary": "Test Torznab endpoint" } },
                "/shutdown": { "get": { "summary": "Gracefully shuts down server" } }
            }
        });
        return (StatusCode::OK, Json(doc)).into_response();
    }

    let html = format!(
        "<!doctype html><html><head><title>TorrServer API ({})</title></head>\
         <body><h1>TorrServer API {}</h1><p>OpenAPI spec: <a href=\"/swagger/doc.json\">/swagger/doc.json</a></p></body></html>",
        crate::VERSION,
        crate::VERSION
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        html,
    )
        .into_response()
}

// --- Media Station X (`/msx/*`) ---

const MSX_BASE: &str = "tsmsx.yourok.ru";

pub async fn msx_start_get(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    tls: Option<Extension<IsTlsConnection>>,
) -> Json<serde_json::Value> {
    let is_tls = tls.map(|Extension(t)| t.0).unwrap_or(false);
    let scheme = if is_tls { "https" } else { "http" };
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1");
    let param = state.msx_param.read().clone();
    Json(json!({
        "name": "TorrServer",
        "version": crate::VERSION,
        "parameter": param,
        "launcher": {
            "type": "start",
            "image": format!("{scheme}://{host}/logo.png"),
        }
    }))
}

pub async fn msx_start_post(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> StatusCode {
    match serde_json::from_slice::<String>(&body) {
        Ok(p) => {
            *state.msx_param.write() = p;
            StatusCode::OK
        }
        Err(_) => StatusCode::BAD_REQUEST,
    }
}

pub async fn msx_trn_get(State(state): State<Arc<AppState>>, uri: Uri) -> Json<bool> {
    let params = parse_query_params(uri.query());
    let hash = params.get("hash").map(String::as_str).unwrap_or("");
    let found = !hash.is_empty() && state.backend.get_torrent(hash).is_some();
    Json(found)
}

pub async fn msx_trn_post(
    State(state): State<Arc<AppState>>,
    uri: Uri,
    body: axum::body::Bytes,
) -> Json<serde_json::Value> {
    let params = parse_query_params(uri.query());
    let query_hash = params.get("hash").cloned().unwrap_or_default();

    let (status_code, data_val) = if !query_hash.is_empty() {
        let (st, sc) = msx_torrent_badge(&state, &query_hash);
        let color = if sc.is_empty() {
            String::new()
        } else {
            format!("{{col:{sc}}}")
        };
        (
            200,
            Some(json!({ "action": format!("player:label:position:{{VALUE}}{{tb}}{{tb}}{color}{st}") })),
        )
    } else if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body) {
        let raw_data = v
            .get("data")
            .or_else(|| v.get("Data"))
            .and_then(|x| x.as_str())
            .unwrap_or("");
        if raw_data.is_empty() {
            return Json(json!({
                "response": {
                    "status": 400,
                    "text": "Bad Request",
                    "message": "data is not set"
                }
            }));
        }
        let hash = raw_data.rsplit(':').next().unwrap_or(raw_data);
        let (st, sc) = msx_torrent_badge(&state, hash);
        (
            200,
            Some(json!({
                "action": raw_data,
                "data": { "stamp": st, "stampColor": sc }
            })),
        )
    } else {
        return Json(json!({
            "response": {
                "status": 400,
                "text": "Bad Request",
                "message": "invalid json"
            }
        }));
    };

    Json(json!({
        "response": {
            "status": status_code,
            "text": "OK",
            "data": data_val
        }
    }))
}

fn msx_torrent_badge(state: &AppState, hash: &str) -> (String, &'static str) {
    if let Some(t) = state.backend.get_torrent(hash) {
        if t.stat < 5 {
            let color = match t.stat {
                4 => "msx-red",
                3 => "msx-green",
                _ => "msx-yellow",
            };
            let text = format!(
                "{{ico:north}} {} / {} {{ico:south}} {}",
                t.active_peers, t.total_peers, t.connected_seeders
            );
            return (text, color);
        }
    }
    (String::new(), "")
}

pub async fn msx_root() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        format!("MSX endpoint ({MSX_BASE})"),
    )
        .into_response()
}

pub async fn files_get() -> Json<String> {
    Json(String::new())
}

// --- WebDAV (when `--webdav`) ---

pub async fn webdav_handler(
    State(state): State<Arc<AppState>>,
    method: Method,
    path: Option<Path<String>>,
) -> Response {
    if !state.config.webdav {
        return StatusCode::NOT_FOUND.into_response();
    }
    if method == Method::OPTIONS {
        let mut resp = StatusCode::OK.into_response();
        resp.headers_mut()
            .insert(HeaderName_DAV(), HeaderValue::from_static("1, 2"));
        resp.headers_mut().insert(
            header::ALLOW,
            HeaderValue::from_static("OPTIONS, PROPFIND, GET, HEAD"),
        );
        return resp;
    }
    let req_path = path.map(|Path(p)| p).unwrap_or_default();
    if method.as_str() == "PROPFIND" {
        let mut xml = String::from(
            r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#,
        );
        if req_path.is_empty() || req_path == "/" {
            xml.push_str("<D:response><D:href>/webdav/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>");
            for t in state.backend.list_torrents() {
                let enc = percent_encoding::utf8_percent_encode(
                    &t.hash,
                    percent_encoding::NON_ALPHANUMERIC,
                );
                xml.push_str(&format!(
                    "<D:response><D:href>/webdav/{enc}/</D:href><D:propstat><D:prop><D:displayname>{}</D:displayname><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>",
                    xml_escape(&t.title)
                ));
            }
        }
        xml.push_str("</D:multistatus>");
        let mut resp = (StatusCode::MULTI_STATUS, xml).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml; charset=utf-8"),
        );
        return resp;
    }
    StatusCode::NOT_FOUND.into_response()
}

#[allow(non_snake_case)]
fn HeaderName_DAV() -> axum::http::header::HeaderName {
    axum::http::header::HeaderName::from_static("dav")
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

// --- MCP JSON-RPC endpoint (`/mcp`) ---

pub async fn mcp_handler(
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> Json<serde_json::Value> {
    let req: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return Json(json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": e.to_string() }
            }));
        }
    };
    let id = req.get("id").cloned().unwrap_or(serde_json::Value::Null);
    let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");

    match method {
        "initialize" => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2024-11-05",
                "serverInfo": { "name": "TorrServer", "version": crate::VERSION },
                "capabilities": { "tools": {} }
            }
        })),
        "tools/list" => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [
                    { "name": "list_torrents", "description": "List torrents in TorrServer" },
                    { "name": "get_settings", "description": "Get TorrServer settings" }
                ]
            }
        })),
        "tools/call" => {
            let tool = req
                .pointer("/params/name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let content = match tool {
                "list_torrents" => serde_json::to_string(&state.backend.list_torrents()).unwrap_or_default(),
                "get_settings" => serde_json::to_string(&state.backend.get_settings()).unwrap_or_default(),
                other => {
                    return Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": format!("unknown tool: {other}") }
                    }));
                }
            };
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{ "type": "text", "text": content }]
                }
            }))
        }
        other => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("method not found: {other}") }
        })),
    }
}
