//! MCP Streamable HTTP JSON-RPC 2.0 endpoint (`/mcp`), episode parser, and URL builders.
//!
//! Port of TorrServer `server/mcp/{server,tools,episode,urls,helpers}.go`.

use std::collections::HashMap;
use std::sync::LazyLock;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Json, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use std::future::Future;
use std::pin::Pin;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

const PATH_ESCAPE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'/')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'\\')
    .add(b'^')
    .add(b'|')
    .add(b'[')
    .add(b']')
    .add(b'+');

const VIDEO_EXTS: &[&str] = &[
    "3g2", "3gp", "aaf", "asf", "avchd", "avi", "drc", "dv", "flv", "iso", "m2ts", "m2v", "m4p",
    "m4v", "mkv", "mng", "mov", "mp2", "mp4", "mpe", "mpeg", "mpg", "mpv", "mts", "mxf", "nsv",
    "ogv", "qt", "rm", "rmvb", "roq", "svi", "ts", "vob", "webm", "wmv", "yuv",
];

static RE_SXXEXX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:^|[^0-9A-Za-z])s(\d{1,3})[.\-_ ]*e(\d{1,4})(?:[^0-9A-Za-z]|$)").unwrap());
static RE_NXNN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:^|[^0-9A-Za-z])(\d{1,2})x(\d{1,3})(?:[^0-9A-Za-z]|$)").unwrap());
static RE_SEASON: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:season|sezon|сезон)[- .]*(\d{1,3})|(\d{1,3})[- .]*(?:season|sezon|сезон)").unwrap());
static RE_EP_WORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:episode|ep(?:isode)?|серия|серии)[- .]*(\d{1,4})").unwrap());
static RE_E_ONLY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:^|[^0-9A-Za-z])e(\d{1,4})(?:[^0-9A-Za-z]|$)").unwrap());
static RE_SAMPLE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:^|[._\-\s\[(])(?:sample|trailer|preview)(?:[._\-\s\])]|$)").unwrap());

// --- Episode parsing & selection (mcp/episode.go) ------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpFileStat {
    pub id: i32,
    pub path: String,
    pub length: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpisodeRef {
    #[serde(skip_serializing_if = "is_zero_i32")]
    pub season: i32,
    #[serde(skip_serializing_if = "is_zero_i32")]
    pub episode: i32,
    pub parsed: bool,
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

#[derive(Debug, Clone)]
pub struct TorrentSnapshot {
    pub title: String,
    pub category: String,
    pub hash: String,
    pub files: Vec<McpFileStat>,
}

/// Map of `hash -> file_index -> timecode`.
pub type ViewedMap = HashMap<String, HashMap<i32, f64>>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NextUnwatched {
    pub caught_up: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub show_title: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub hash: String,
    #[serde(skip_serializing_if = "is_zero_i32")]
    pub season: i32,
    #[serde(skip_serializing_if = "is_zero_i32")]
    pub episode: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub code: String,
    #[serde(skip_serializing_if = "is_zero_i32")]
    pub file_index: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub file_path: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub play_url: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub short_play_url: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub playlist_url: String,
    pub remaining_unwatched: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_watched: Option<EpisodeRef>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub last_watched_title: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub last_watched_path: String,
    pub matched_torrents: usize,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub message: String,
}

/// Extracts `(season, episode)` from a file path. Matches Go `mcp.ParseEpisode`.
pub fn parse_episode(path: &str) -> Option<(i32, i32)> {
    if path.is_empty() {
        return None;
    }
    let norm = path.replace('\\', "/");

    if let Some(caps) = RE_SXXEXX.captures(&norm) {
        let s = caps.get(1)?.as_str().parse().ok()?;
        let e = caps.get(2)?.as_str().parse().ok()?;
        return Some((s, e));
    }
    if let Some(caps) = RE_NXNN.captures(&norm) {
        let s = caps.get(1)?.as_str().parse().ok()?;
        let e = caps.get(2)?.as_str().parse().ok()?;
        return Some((s, e));
    }

    let season = first_subint(&RE_SEASON, &norm);
    let mut episode = first_subint(&RE_EP_WORD, &norm);
    if episode == 0 && season > 0 {
        episode = first_subint(&RE_E_ONLY, &norm);
    }
    if season > 0 || episode > 0 {
        return Some((season, episode));
    }
    None
}

fn first_subint(re: &Regex, text: &str) -> i32 {
    if let Some(caps) = re.captures(text) {
        for i in 1..caps.len() {
            if let Some(m) = caps.get(i)
                && let Ok(n) = m.as_str().parse::<i32>()
            {
                return n;
            }
        }
    }
    0
}

pub fn is_sample_file(path: &str) -> bool {
    let base = path.rsplit(['/', '\\']).next().unwrap_or(path);
    RE_SAMPLE.is_match(base)
}

fn is_video_file(path: &str) -> bool {
    let base = path.rsplit(['/', '\\']).next().unwrap_or(path);
    match base.rfind('.') {
        Some(dot) if dot + 1 < base.len() => {
            let ext = base[dot + 1..].to_ascii_lowercase();
            VIDEO_EXTS.contains(&ext.as_str())
        }
        _ => false,
    }
}

#[derive(Clone)]
struct EpisodeCandidate<'a> {
    snap: &'a TorrentSnapshot,
    file: &'a McpFileStat,
    season: i32,
    episode: i32,
    parsed: bool,
    viewed: bool,
}

fn cmp_candidate(a: &EpisodeCandidate<'_>, b: &EpisodeCandidate<'_>) -> std::cmp::Ordering {
    let (a_s, a_e) = if a.parsed {
        (a.season, a.episode)
    } else {
        (1 << 30, a.file.id)
    };
    let (b_s, b_e) = if b.parsed {
        (b.season, b.episode)
    } else {
        (1 << 30, b.file.id)
    };
    a_s.cmp(&b_s)
        .then_with(|| a_e.cmp(&b_e))
        .then_with(|| a.file.id.cmp(&b.file.id))
        .then_with(|| a.snap.title.to_lowercase().cmp(&b.snap.title.to_lowercase()))
}

fn filter_snapshots<'a>(
    all: &'a [TorrentSnapshot],
    query: &str,
    category: &str,
    hash: &str,
) -> Vec<&'a TorrentSnapshot> {
    let q = query.trim().to_lowercase();
    let cat_filter = category.trim().to_lowercase();
    let h = hash.trim().to_lowercase();

    all.iter()
        .filter(|s| {
            if !h.is_empty() && !s.hash.eq_ignore_ascii_case(&h) {
                return false;
            }
            if h.is_empty() && !cat_filter.is_empty() && cat_filter != "all" {
                let cat = s.category.trim().to_lowercase();
                if cat_filter == "uncategorized" {
                    if !cat.is_empty() {
                        return false;
                    }
                } else if cat != cat_filter && (!cat.is_empty() || q.is_empty()) {
                    return false;
                }
            }
            if !q.is_empty()
                && !s.title.to_lowercase().contains(&q)
                && !s.hash.to_lowercase().contains(&q)
                && !s.files.iter().any(|f| f.path.to_lowercase().contains(&q))
            {
                return false;
            }
            true
        })
        .collect()
}

/// Picks the next unwatched video file across matching torrent snapshots.
pub fn select_next_unwatched(
    all: &[TorrentSnapshot],
    viewed: &ViewedMap,
    query: &str,
    category: &str,
    hash: &str,
) -> NextUnwatched {
    let snaps = filter_snapshots(all, query, category, hash);
    if snaps.is_empty() {
        return NextUnwatched {
            caught_up: true,
            message: "no matching torrents".to_string(),
            ..Default::default()
        };
    }

    let mut cands: Vec<EpisodeCandidate<'_>> = Vec::new();
    let mut last: Option<EpisodeCandidate<'_>> = None;

    for snap in &snaps {
        let vm = viewed
            .get(&snap.hash.to_lowercase())
            .or_else(|| viewed.get(&snap.hash));
        for f in &snap.files {
            if !is_video_file(&f.path) || is_sample_file(&f.path) {
                continue;
            }
            let (season, episode, parsed) = match parse_episode(&f.path) {
                Some((s, e)) => (s, e, true),
                None => (0, 0, false),
            };
            let is_viewed = vm.is_some_and(|m| m.contains_key(&f.id));
            let c = EpisodeCandidate {
                snap,
                file: f,
                season,
                episode,
                parsed,
                viewed: is_viewed,
            };
            if is_viewed
                && last
                    .as_ref()
                    .is_none_or(|prev| cmp_candidate(&c, prev) == std::cmp::Ordering::Greater)
            {
                last = Some(c.clone());
            }
            cands.push(c);
        }
    }

    let remaining_unwatched = cands.iter().filter(|c| !c.viewed).count();
    cands.sort_by(cmp_candidate);
    let next = cands.iter().find(|c| !c.viewed);

    let mut res = NextUnwatched {
        matched_torrents: snaps.len(),
        remaining_unwatched,
        ..Default::default()
    };
    if let Some(ref l) = last {
        res.last_watched = Some(EpisodeRef {
            season: l.season,
            episode: l.episode,
            parsed: l.parsed,
        });
        res.last_watched_title = l.snap.title.clone();
        res.last_watched_path = l.file.path.clone();
    }

    match next {
        None => {
            res.caught_up = true;
            if let Some(l) = last {
                res.show_title = l.snap.title.clone();
                res.hash = l.snap.hash.clone();
                res.season = l.season;
                res.episode = l.episode;
                res.code = format_episode_code(l.season, l.episode);
                res.file_index = l.file.id;
                res.file_path = l.file.path.clone();
                res.message = "all matching episodes are marked viewed".to_string();
            } else {
                res.message = "no video files found in matching torrents".to_string();
            }
        }
        Some(n) => {
            res.caught_up = false;
            res.show_title = n.snap.title.clone();
            res.hash = n.snap.hash.clone();
            res.season = n.season;
            res.episode = n.episode;
            res.code = format_episode_code(n.season, n.episode);
            res.file_index = n.file.id;
            res.file_path = n.file.path.clone();
            res.message = if n.parsed && n.season > 0 {
                "next unwatched episode".to_string()
            } else {
                "next unwatched video file".to_string()
            };
        }
    }

    res
}

// --- URL builders (mcp/urls.go) ------------------------------------------

pub fn valid_info_hash(h: &str) -> bool {
    h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn base_url_from_headers(headers: &HeaderMap, default_scheme: &str, fallback_base: &str) -> String {
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_scheme.to_string());

    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get("host"))
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    match host {
        Some(h) => format!("{scheme}://{h}"),
        None => fallback_base.to_string(),
    }
}

pub fn play_url(base: &str, hash: &str, path: &str, file_id: i32) -> String {
    let name = path.rsplit(['/', '\\']).next().unwrap_or(path);
    let name = if name.is_empty() || name == "." {
        "file"
    } else {
        name
    };
    let esc_name = utf8_percent_encode(name, PATH_ESCAPE_SET).to_string();
    let esc_hash = url::form_urlencoded::byte_serialize(hash.as_bytes()).collect::<String>();
    format!(
        "{}/stream/{esc_name}?link={esc_hash}&index={file_id}&play",
        base.trim_end_matches('/')
    )
}

pub fn short_play_url(base: &str, hash: &str, file_id: i32) -> String {
    let esc_hash = utf8_percent_encode(hash, PATH_ESCAPE_SET).to_string();
    format!(
        "{}/play/{esc_hash}/{file_id}",
        base.trim_end_matches('/')
    )
}

pub fn playlist_url(base: &str, hash: &str) -> String {
    let b = base.trim_end_matches('/');
    if hash.is_empty() {
        format!("{b}/playlistall/all.m3u")
    } else {
        let esc_hash = url::form_urlencoded::byte_serialize(hash.as_bytes()).collect::<String>();
        format!("{b}/playlist?hash={esc_hash}")
    }
}

pub fn format_episode_code(season: i32, episode: i32) -> String {
    if season <= 0 && episode <= 0 {
        String::new()
    } else if season <= 0 {
        format!("E{episode:02}")
    } else if episode <= 0 {
        format!("S{season:02}")
    } else {
        format!("S{season:02}E{episode:02}")
    }
}

pub fn file_play_urls(base: &str, hash: &str, f: &McpFileStat) -> (String, String) {
    (
        play_url(base, hash, &f.path, f.id),
        short_play_url(base, hash, f.id),
    )
}

// --- MCP JSON-RPC 2.0 server (/mcp) --------------------------------------

/// Decoupled backend trait for the MCP `/mcp` HTTP JSON-RPC endpoint.
pub trait McpBackend: Send + Sync + 'static {
    fn server_version(&self) -> String;
    fn default_scheme(&self) -> &str {
        "http"
    }
    fn fallback_base_url(&self) -> String {
        "http://127.0.0.1:8090".to_string()
    }
    fn call_tool<'a>(
        &'a self,
        tool_name: &'a str,
        args: Value,
        base_url: &'a str,
    ) -> BoxFuture<'a, Result<Value, String>>;
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    #[allow(dead_code)]
    jsonrpc: Option<String>,
    #[serde(default)]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

/// Returns the static MCP tool definitions matching `server/mcp/tools.go`.
pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "get_server_info",
            "description": "Get TorrServer version, base URL, categories, and whether search/auth are enabled.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "list_torrents",
            "description": "List torrents in the TorrServer library. Optionally filter by category and title search.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "category": { "type": "string" },
                    "search": { "type": "string" }
                }
            }
        },
        {
            "name": "get_torrent",
            "description": "Get one torrent by infohash, including files, viewed flags, season/episode codes, and play URLs.",
            "inputSchema": {
                "type": "object",
                "properties": { "hash": { "type": "string" } },
                "required": ["hash"]
            }
        },
        {
            "name": "add_torrent",
            "description": "Add a torrent from a magnet URI, 40-char infohash, http(s) .torrent URL, or torrs:// token.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "link": { "type": "string" },
                    "title": { "type": "string" },
                    "category": { "type": "string" },
                    "poster": { "type": "string" },
                    "save": { "type": "boolean" }
                },
                "required": ["link"]
            }
        },
        {
            "name": "update_torrent",
            "description": "Update a torrent's title, category, or poster.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hash": { "type": "string" },
                    "title": { "type": "string" },
                    "category": { "type": "string" },
                    "poster": { "type": "string" }
                },
                "required": ["hash"]
            }
        },
        {
            "name": "remove_torrent",
            "description": "Permanently remove a torrent from memory, the library DB, and disk cache.",
            "inputSchema": {
                "type": "object",
                "properties": { "hash": { "type": "string" } },
                "required": ["hash"]
            }
        },
        {
            "name": "drop_torrent",
            "description": "Unload a torrent from the BitTorrent client but keep it in the library DB.",
            "inputSchema": {
                "type": "object",
                "properties": { "hash": { "type": "string" } },
                "required": ["hash"]
            }
        },
        {
            "name": "get_play_url",
            "description": "Build HTTP stream URLs for a torrent file.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hash": { "type": "string" },
                    "file_index": { "type": "integer" }
                },
                "required": ["hash", "file_index"]
            }
        },
        {
            "name": "get_playlist_url",
            "description": "Build an M3U playlist URL for one torrent or the whole library.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hash": { "type": "string" },
                    "category": { "type": "string" }
                }
            }
        },
        {
            "name": "list_viewed",
            "description": "List viewed file marks for one torrent or the whole library.",
            "inputSchema": {
                "type": "object",
                "properties": { "hash": { "type": "string" } }
            }
        },
        {
            "name": "mark_viewed",
            "description": "Mark a torrent file as viewed.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hash": { "type": "string" },
                    "file_index": { "type": "integer" },
                    "timecode": { "type": "number" }
                },
                "required": ["hash", "file_index"]
            }
        },
        {
            "name": "unmark_viewed",
            "description": "Clear viewed status for one file or all files in a torrent.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hash": { "type": "string" },
                    "file_index": { "type": "integer" }
                },
                "required": ["hash"]
            }
        },
        {
            "name": "get_next_unwatched",
            "description": "Find the next unwatched TV episode from library torrents.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "hash": { "type": "string" },
                    "category": { "type": "string" }
                }
            }
        },
        {
            "name": "search_torrents",
            "description": "Search RuTor and/or Torznab indexers if enabled.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "source": { "type": "string" },
                    "limit": { "type": "integer" }
                },
                "required": ["query"]
            }
        }
    ])
}

/// Handles a raw JSON-RPC 2.0 request body for `/mcp`, returning `(status, Option<json_body>)`.
/// Returns `400`/`-32700` on invalid JSON and `202 Accepted` (`None`) on notifications without `id`.
pub async fn handle_jsonrpc_bytes(
    backend: &dyn McpBackend,
    body: &[u8],
    headers: &HeaderMap,
) -> (StatusCode, Option<Value>) {
    let req: JsonRpcRequest = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::OK,
                Some(json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32700, "message": e.to_string() }
                })),
            );
        }
    };
    let base = base_url_from_headers(
        headers,
        backend.default_scheme(),
        &backend.fallback_base_url(),
    );
    match dispatch_jsonrpc(backend, req, &base).await {
        Some(resp) => (StatusCode::OK, Some(resp)),
        None => (StatusCode::ACCEPTED, None),
    }
}

/// Builds an axum [`Router`] mounting the MCP JSON-RPC endpoint at `/mcp`.
pub fn mcp_router(backend: Arc<dyn McpBackend>) -> Router {
    Router::new()
        .route("/mcp", post(handle_mcp))
        .with_state(backend)
}

async fn handle_mcp(
    State(backend): State<Arc<dyn McpBackend>>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    let base = base_url_from_headers(
        &headers,
        backend.default_scheme(),
        &backend.fallback_base_url(),
    );
    let resp = dispatch_jsonrpc(backend.as_ref(), req, &base).await;
    match resp {
        Some(body) => (StatusCode::OK, Json(body)).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

async fn dispatch_jsonrpc(
    backend: &dyn McpBackend,
    req: JsonRpcRequest,
    base_url: &str,
) -> Option<Value> {
    let id = req.id?;
    let response = match req.method.as_str() {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": { "tools": { "listChanged": false } },
                "serverInfo": {
                    "name": "torrserver",
                    "title": "TorrServer",
                    "version": backend.server_version(),
                }
            }
        }),
        "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "tools": tool_definitions() }
        }),
        "tools/call" => {
            let name = req
                .params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let args = req
                .params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match backend.call_tool(name, args, base_url).await {
                Ok(val) => {
                    let text = serde_json::to_string(&val).unwrap_or_default();
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": text }],
                            "structuredContent": val,
                            "isError": false
                        }
                    })
                }
                Err(msg) => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": msg }],
                        "isError": true
                    }
                }),
            }
        }
        other => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("method not found: {other}") }
        }),
    };
    Some(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(paths: &[&str]) -> Vec<McpFileStat> {
        paths
            .iter()
            .enumerate()
            .map(|(i, p)| McpFileStat {
                id: (i as i32) + 1,
                path: (*p).to_string(),
                length: 1000,
            })
            .collect()
    }

    #[test]
    fn test_parse_episode() {
        let cases = [
            ("Show.Name.S01E05.1080p.mkv", Some((1, 5))),
            ("show.s1e5.mkv", Some((1, 5))),
            ("Show Name - 1x05.mkv", Some((1, 5))),
            ("Show/Season 1/Episode 05.mkv", Some((1, 5))),
            ("Show/Season 02/Show - Episode 03.mp4", Some((2, 3))),
            ("Show/сезон 1/серия 08.mkv", Some((1, 8))),
            ("Show.S01.E05.mkv", Some((1, 5))),
            ("Movie.Name.2020.1080p.BluRay.mkv", None),
            ("Concert.Live.2160p.webm", None),
            ("Show.Name.s02e10.mkv", Some((2, 10))),
            (r"Show\Season 3\E12.mkv", Some((3, 12))),
            ("", None),
            ("Movie.1920x1080.mkv", None),
        ];
        for (p, want) in cases {
            assert_eq!(parse_episode(p), want, "parse_episode({p:?})");
        }
    }

    #[test]
    fn test_select_next_unwatched_mid_season() {
        let hash = "a".repeat(40);
        let snaps = vec![TorrentSnapshot {
            title: "Some Show".into(),
            category: "tv".into(),
            hash: hash.clone(),
            files: files(&[
                "Some.Show.S01E01.mkv",
                "Some.Show.S01E02.mkv",
                "Some.Show.S01E03.mkv",
                "Some.Show.S01E01.en.srt",
            ]),
        }];
        let mut viewed = ViewedMap::new();
        viewed.insert(hash, HashMap::from([(1, 0.0), (2, 0.0)]));
        let res = select_next_unwatched(&snaps, &viewed, "", "tv", "");
        assert!(!res.caught_up);
        assert_eq!((res.season, res.episode, res.file_index), (1, 3, 3));
        assert_eq!(res.remaining_unwatched, 1);
        assert_eq!(res.code, "S01E03");
    }

    #[test]
    fn test_select_next_unwatched_caught_up_and_sample() {
        let hash = "b".repeat(40);
        let snaps = vec![TorrentSnapshot {
            title: "Show".into(),
            category: "tv".into(),
            hash: hash.clone(),
            files: files(&["Show.S01E01.sample.mkv", "Show.S01E01.mkv"]),
        }];
        let res = select_next_unwatched(&snaps, &ViewedMap::new(), "", "tv", "");
        assert!(!res.caught_up);
        assert_eq!(res.file_index, 2);

        let mut viewed = ViewedMap::new();
        viewed.insert(hash, HashMap::from([(2, 0.0)]));
        let res2 = select_next_unwatched(&snaps, &viewed, "", "tv", "");
        assert!(res2.caught_up);
        assert_eq!(res2.last_watched.unwrap().episode, 1);
    }

    #[test]
    fn test_urls() {
        assert_eq!(
            play_url("http://127.0.0.1:8090", "abc", "Season 1/Show.S01E01.mkv", 3),
            "http://127.0.0.1:8090/stream/Show.S01E01.mkv?link=abc&index=3&play"
        );
        assert_eq!(
            short_play_url("http://192.168.1.10:8090", "deadbeef", 2),
            "http://192.168.1.10:8090/play/deadbeef/2"
        );
        assert_eq!(
            playlist_url("http://host:8090", ""),
            "http://host:8090/playlistall/all.m3u"
        );
        assert_eq!(
            playlist_url("http://host:8090", "abcd"),
            "http://host:8090/playlist?hash=abcd"
        );
        assert_eq!(format_episode_code(1, 5), "S01E05");
        assert_eq!(format_episode_code(0, 3), "E03");
        assert_eq!(format_episode_code(2, 0), "S02");
        assert_eq!(format_episode_code(0, 0), "");

        let mut headers = HeaderMap::new();
        headers.insert("host", "example.local:8090".parse().unwrap());
        headers.insert("x-forwarded-proto", "https".parse().unwrap());
        assert_eq!(
            base_url_from_headers(&headers, "http", "http://127.0.0.1:8090"),
            "https://example.local:8090"
        );
        assert!(valid_info_hash("0123456789abcdef0123456789ABCDEF01234567"));
        assert!(!valid_info_hash("short"));
    }
}
