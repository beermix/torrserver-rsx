//! Additional routes: `/stat` and `/mcp`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use serde_json::{Value, json};
use tors_integrations::mcp::{
    self, BoxFuture, McpBackend, McpFileStat, TorrentSnapshot, ViewedMap, file_play_urls,
    format_episode_code, parse_episode, playlist_url, select_next_unwatched, valid_info_hash,
};

use crate::AppState;
use crate::backend::{TorrentStatusDto, ViewedEntryDto};
use crate::link::{is_torrs_link, parse_link, parse_torrs_hash};

/// `GET /stat`
pub async fn stat_page(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        state.backend.write_status_text(),
    )
}

// --- Full MCP JSON-RPC 2.0 endpoint (`/mcp`) powered by `tors-integrations` ---

struct AppMcpBackend {
    state: Arc<AppState>,
}

fn dto_to_snapshot(t: &TorrentStatusDto) -> TorrentSnapshot {
    let files = t
        .file_stats
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|f| McpFileStat {
            id: f.id,
            path: f.path.clone(),
            length: f.length,
        })
        .collect();
    TorrentSnapshot {
        title: t.title.clone(),
        category: t.category.clone(),
        hash: t.hash.clone(),
        files,
    }
}

fn build_viewed_map(entries: Vec<ViewedEntryDto>) -> ViewedMap {
    let mut map: ViewedMap = HashMap::new();
    for v in entries {
        map.entry(v.hash.to_ascii_lowercase())
            .or_default()
            .insert(v.file_index, v.timecode);
    }
    map
}

fn summarize_torrent(t: &TorrentStatusDto, base_url: &str, viewed: &ViewedMap) -> Value {
    let vm = viewed.get(&t.hash.to_ascii_lowercase());
    let file_count = t.file_stats.as_ref().map_or(0, Vec::len);
    let viewed_count = vm.map_or(0, HashMap::len);
    json!({
        "hash": t.hash,
        "title": t.title,
        "name": t.name,
        "category": t.category,
        "poster": t.poster,
        "stat": t.stat,
        "stat_string": t.stat_string,
        "torrent_size": t.torrent_size,
        "file_count": file_count,
        "viewed_count": viewed_count,
        "playlist_url": playlist_url(base_url, &t.hash),
    })
}

fn arg_str<'a>(args: &'a Value, key: &str) -> &'a str {
    args.get(key).and_then(Value::as_str).unwrap_or("").trim()
}

fn arg_i32(args: &Value, key: &str) -> Option<i32> {
    args.get(key)
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
}

impl McpBackend for AppMcpBackend {
    fn server_version(&self) -> String {
        crate::VERSION.to_string()
    }

    fn default_scheme(&self) -> &str {
        if self.state.config.ssl && self.state.config.https_only {
            "https"
        } else {
            "http"
        }
    }

    fn fallback_base_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.state.config.port)
    }

    fn call_tool<'a>(
        &'a self,
        tool_name: &'a str,
        args: Value,
        base_url: &'a str,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            match tool_name {
                "get_server_info" => {
                    let list = self.state.backend.list_torrents();
                    let mut cats: Vec<String> = list
                        .iter()
                        .map(|t| t.category.trim().to_string())
                        .filter(|c| !c.is_empty())
                        .collect();
                    cats.sort();
                    cats.dedup();
                    Ok(json!({
                        "version": crate::VERSION,
                        "base_url": base_url,
                        "categories": cats,
                        "torrent_count": list.len(),
                        "auth_enabled": self.state.config.http_auth,
                        "read_only": self.state.config.read_only,
                        "search_enabled": false,
                    }))
                }
                "list_torrents" => {
                    let cat_filter = arg_str(&args, "category").to_lowercase();
                    let search = arg_str(&args, "search").to_lowercase();
                    let viewed = build_viewed_map(self.state.backend.list_viewed(""));
                    let items: Vec<Value> = self
                        .state
                        .backend
                        .list_torrents()
                        .iter()
                        .filter(|t| {
                            if !cat_filter.is_empty() && cat_filter != "all" {
                                let c = t.category.trim().to_lowercase();
                                if cat_filter == "uncategorized" {
                                    if !c.is_empty() {
                                        return false;
                                    }
                                } else if c != cat_filter {
                                    return false;
                                }
                            }
                            if !search.is_empty() {
                                let hit = t.title.to_lowercase().contains(&search)
                                    || t.name.to_lowercase().contains(&search)
                                    || t.hash.to_lowercase().contains(&search)
                                    || t.file_stats.as_deref().unwrap_or(&[]).iter().any(|f| {
                                        f.path.to_lowercase().contains(&search)
                                    });
                                if !hit {
                                    return false;
                                }
                            }
                            true
                        })
                        .map(|t| summarize_torrent(t, base_url, &viewed))
                        .collect();
                    Ok(json!({ "count": items.len(), "torrents": items }))
                }
                "get_torrent" => {
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    if !valid_info_hash(&hash) {
                        return Err("invalid info hash (expected 40 hex chars)".to_string());
                    }
                    let tor = self
                        .state
                        .backend
                        .get_torrent(&hash)
                        .ok_or_else(|| format!("torrent not found: {hash}"))?;
                    let viewed = build_viewed_map(self.state.backend.list_viewed(&hash));
                    let vm = viewed.get(&hash);
                    let files: Vec<Value> = tor
                        .file_stats
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .map(|f| {
                            let mf = McpFileStat {
                                id: f.id,
                                path: f.path.clone(),
                                length: f.length,
                            };
                            let (play, short_play) = file_play_urls(base_url, &tor.hash, &mf);
                            let ep = parse_episode(&f.path);
                            let tc = vm.and_then(|m| m.get(&f.id)).copied();
                            json!({
                                "id": f.id,
                                "path": f.path,
                                "length": f.length,
                                "viewed": tc.is_some(),
                                "timecode": tc.unwrap_or(0.0),
                                "season": ep.map_or(0, |(s, _)| s),
                                "episode": ep.map_or(0, |(_, e)| e),
                                "code": ep.map(|(s, e)| format_episode_code(s, e)).unwrap_or_default(),
                                "play_url": play,
                                "short_play_url": short_play,
                            })
                        })
                        .collect();
                    let mut obj = summarize_torrent(&tor, base_url, &viewed);
                    if let Some(map) = obj.as_object_mut() {
                        map.insert("files".to_string(), Value::Array(files));
                    }
                    Ok(obj)
                }
                "add_torrent" => {
                    if self.state.config.read_only {
                        return Err("server is running in read-only DB mode".to_string());
                    }
                    let link = arg_str(&args, "link");
                    if link.is_empty() {
                        return Err("link is required".to_string());
                    }
                    let spec = if is_torrs_link(link) {
                        parse_torrs_hash(link)
                    } else {
                        parse_link(link)
                    }
                    .map_err(|e| format!("invalid link: {e}"))?;
                    let title = arg_str(&args, "title").to_string();
                    let category = arg_str(&args, "category").to_string();
                    let poster = arg_str(&args, "poster").to_string();
                    let save = args.get("save").and_then(Value::as_bool).unwrap_or(true);
                    let tor = self
                        .state
                        .backend
                        .add_torrent(spec, title, poster, String::new(), category, save)
                        .await
                        .map_err(|e| format!("failed to add torrent: {e}"))?;
                    let viewed = build_viewed_map(self.state.backend.list_viewed(&tor.hash));
                    Ok(summarize_torrent(&tor, base_url, &viewed))
                }
                "update_torrent" => {
                    if self.state.config.read_only {
                        return Err("server is running in read-only DB mode".to_string());
                    }
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    if !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    let cur = self
                        .state
                        .backend
                        .get_torrent(&hash)
                        .ok_or_else(|| format!("torrent not found: {hash}"))?;
                    let title = args
                        .get("title")
                        .and_then(Value::as_str)
                        .unwrap_or(&cur.title)
                        .to_string();
                    let category = args
                        .get("category")
                        .and_then(Value::as_str)
                        .unwrap_or(&cur.category)
                        .to_string();
                    let poster = args
                        .get("poster")
                        .and_then(Value::as_str)
                        .unwrap_or(&cur.poster)
                        .to_string();
                    self.state
                        .backend
                        .set_torrent(&hash, title, poster, category, cur.data);
                    let updated = self
                        .state
                        .backend
                        .get_torrent(&hash)
                        .ok_or_else(|| format!("torrent not found: {hash}"))?;
                    let viewed = build_viewed_map(self.state.backend.list_viewed(&hash));
                    Ok(summarize_torrent(&updated, base_url, &viewed))
                }
                "remove_torrent" => {
                    if self.state.config.read_only {
                        return Err("server is running in read-only DB mode".to_string());
                    }
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    if !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    self.state.backend.rem_torrent(&hash);
                    Ok(json!({ "removed": true, "hash": hash }))
                }
                "drop_torrent" => {
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    if !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    self.state.backend.drop_torrent(&hash);
                    Ok(json!({ "dropped": true, "hash": hash }))
                }
                "get_play_url" => {
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    let file_index = arg_i32(&args, "file_index")
                        .ok_or_else(|| "file_index is required".to_string())?;
                    if !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    let tor = self
                        .state
                        .backend
                        .get_torrent(&hash)
                        .ok_or_else(|| format!("torrent not found: {hash}"))?;
                    let f = tor
                        .file_stats
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .find(|f| f.id == file_index)
                        .ok_or_else(|| format!("file_index not found: {file_index}"))?;
                    let mf = McpFileStat {
                        id: f.id,
                        path: f.path.clone(),
                        length: f.length,
                    };
                    let (play, short_play) = file_play_urls(base_url, &tor.hash, &mf);
                    Ok(json!({
                        "hash": tor.hash,
                        "file_index": file_index,
                        "path": f.path,
                        "play_url": play,
                        "short_play_url": short_play,
                    }))
                }
                "get_playlist_url" => {
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    let category = arg_str(&args, "category");
                    if !hash.is_empty() && !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    let url = if !hash.is_empty() {
                        playlist_url(base_url, &hash)
                    } else if !category.is_empty() {
                        let enc = url::form_urlencoded::byte_serialize(category.as_bytes())
                            .collect::<String>();
                        format!("{}/playlistall/all.m3u?category={enc}", base_url.trim_end_matches('/'))
                    } else {
                        playlist_url(base_url, "")
                    };
                    Ok(json!({ "playlist_url": url }))
                }
                "list_viewed" => {
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    if !hash.is_empty() && !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    let entries = self.state.backend.list_viewed(&hash);
                    Ok(json!({ "count": entries.len(), "viewed": entries }))
                }
                "mark_viewed" => {
                    if self.state.config.read_only {
                        return Err("server is running in read-only DB mode".to_string());
                    }
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    let file_index = arg_i32(&args, "file_index")
                        .ok_or_else(|| "file_index is required".to_string())?;
                    if !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    let timecode = args
                        .get("timecode")
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0);
                    self.state
                        .backend
                        .set_viewed(ViewedEntryDto {
                            hash: hash.clone(),
                            file_index,
                            timecode,
                        })
                        .map_err(|e| format!("failed to mark viewed: {e}"))?;
                    Ok(json!({ "marked": true, "hash": hash, "file_index": file_index, "timecode": timecode }))
                }
                "unmark_viewed" => {
                    if self.state.config.read_only {
                        return Err("server is running in read-only DB mode".to_string());
                    }
                    let hash = arg_str(&args, "hash").to_ascii_lowercase();
                    if !valid_info_hash(&hash) {
                        return Err("invalid info hash".to_string());
                    }
                    let file_index = arg_i32(&args, "file_index").unwrap_or(-1);
                    self.state
                        .backend
                        .rem_viewed(ViewedEntryDto {
                            hash: hash.clone(),
                            file_index,
                            timecode: 0.0,
                        })
                        .map_err(|e| format!("failed to unmark viewed: {e}"))?;
                    Ok(json!({ "unmarked": true, "hash": hash, "file_index": file_index }))
                }
                "get_next_unwatched" => {
                    let query = arg_str(&args, "query");
                    let hash = arg_str(&args, "hash");
                    let category = arg_str(&args, "category");
                    let snaps: Vec<TorrentSnapshot> = self
                        .state
                        .backend
                        .list_torrents()
                        .iter()
                        .map(dto_to_snapshot)
                        .collect();
                    let viewed = build_viewed_map(self.state.backend.list_viewed(""));
                    let mut next = select_next_unwatched(&snaps, &viewed, query, category, hash);
                    if !next.caught_up && !next.hash.is_empty() && next.file_index > 0 {
                        let mf = McpFileStat {
                            id: next.file_index,
                            path: next.file_path.clone(),
                            length: 0,
                        };
                        let (p, sp) = file_play_urls(base_url, &next.hash, &mf);
                        next.play_url = p;
                        next.short_play_url = sp;
                        next.playlist_url = playlist_url(base_url, &next.hash);
                    }
                    serde_json::to_value(next).map_err(|e| e.to_string())
                }
                "search_torrents" => {
                    let query = arg_str(&args, "query");
                    Ok(json!({
                        "enabled": false,
                        "query": query,
                        "results": [],
                        "message": format!(
                            "external indexers (RuTor/Torznab) are disabled in {}; use list_torrents with search parameter",
                            crate::VERSION
                        )
                    }))
                }
                // Keep compatibility convenience tool for callers expecting `get_settings`.
                "get_settings" => {
                    serde_json::to_value(self.state.backend.get_settings())
                        .map_err(|e| e.to_string())
                }
                other => Err(format!("unknown tool: {other}")),
            }
        })
    }
}

pub async fn mcp_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let backend = AppMcpBackend { state };
    let (status, resp) = mcp::handle_jsonrpc_bytes(&backend, &body, &headers).await;
    match resp {
        Some(v) => (
            status,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_vec(&v).unwrap_or_default(),
        )
            .into_response(),
        None => status.into_response(),
    }
}
