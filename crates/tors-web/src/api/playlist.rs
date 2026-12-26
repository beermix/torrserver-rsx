//! M3U playlist endpoints (`/playlist`, `/playlist/{*fname}`, `/playlistall/all.m3u`)
//! and `media_base_url` helper.
//!
//! Direct port of `server/web/api/m3u.go`.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Extension;
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};

use crate::backend::{TorrentFileStatDto, TorrentStatusDto, ViewedEntryDto};
use crate::error::ApiError;
use crate::link::parse_query_params;
use crate::sslcerts::is_generated;
use crate::tls_server::{extract_hostname, IsTlsConnection};
use crate::webui::etag_matches;
use crate::AppState;

const TORRENT_IN_DB: i32 = 5;

const EXTERNAL_TRACK_EXTS: &[&str] = &[
    ".srt", ".ass", ".ssa", ".vtt", ".sub", ".idx", ".sup",
    ".mka", ".ac3", ".eac3", ".dts", ".dtshd", ".aac", ".mp3", ".flac", ".ogg", ".opus", ".wav", ".thd",
];

const MEDIA_EXTS: &[&str] = &[
    ".mkv", ".mp4", ".m4v", ".mov", ".avi", ".webm", ".ts", ".m2ts", ".mts", ".vob",
    ".mpg", ".mpeg", ".wmv", ".flv", ".asf", ".ogv", ".3gp", ".divx", ".iso",
    ".mp3", ".flac", ".aac", ".m4a", ".mka", ".ogg", ".oga", ".opus", ".wav",
    ".ac3", ".eac3", ".dts", ".wma",
];

/// Compute scheme + host for links handed to external media players.
/// Exact port of Go `mediaBaseURL`.
pub fn media_base_url(state: &AppState, headers: &HeaderMap, is_tls: bool) -> String {
    let host_hdr = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1");

    let sets = state.backend.get_settings();
    if is_tls
        && state.config.ssl
        && !state.config.port.is_empty()
        && state.plain_http_serves_media()
        && is_generated(&state.config.path, &sets.ssl_cert, &sets.ssl_key)
    {
        let hostname = extract_hostname(host_hdr);
        if hostname.contains(':') {
            return format!("http://[{hostname}]:{}", state.config.port);
        }
        return format!("http://{hostname}:{}", state.config.port);
    }

    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or(if is_tls { "https" } else { "http" });
    let host = headers
        .get("x-forwarded-host")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or(host_hdr);
    format!("{scheme}://{host}")
}

/// `GET /playlistall/all.m3u`
pub async fn all_playlist(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    tls: Option<Extension<IsTlsConnection>>,
) -> Response {
    let params = parse_query_params(uri.query());
    let category = params.get("category").map(String::as_str).unwrap_or("");
    let search = params.get("search").map(|s| s.to_lowercase()).unwrap_or_default();

    let mut torrs = state.backend.list_torrents();
    if !category.is_empty() || !search.is_empty() {
        torrs.retain(|st| {
            if category == "uncategorized" {
                if !st.category.is_empty() {
                    return false;
                }
            } else if !category.is_empty() && st.category != category {
                return false;
            }
            if !search.is_empty() && !st.title.to_lowercase().contains(&search) {
                return false;
            }
            true
        });
    }

    let is_tls = tls.map(|Extension(t)| t.0).unwrap_or(false);
    let host = media_base_url(&state, &headers, is_tls);
    let merge = state.backend.get_settings().merge_all_m3u;

    let mut list = String::from("#EXTM3U\n");
    let mut hash = String::new();

    for tr in &torrs {
        if merge {
            list.push_str(&build_m3u_list(tr, &host, false, "", &[]));
        } else {
            list.push_str("#EXTINF:0");
            if !tr.poster.is_empty() {
                list.push_str(&format!(" tvg-logo=\"{}\"", tr.poster));
            }
            list.push_str(&format!(" type=\"playlist\",{}\n", tr.title));
            let enc_title = utf8_percent_encode(&tr.title, NON_ALPHANUMERIC);
            list.push_str(&format!(
                "{host}/stream/{enc_title}.m3u?link={}&m3u&fn=file.m3u\n",
                tr.hash
            ));
        }
        hash.push_str(&tr.hash);
    }

    send_m3u(&method, &headers, "all.m3u", &hash, &list)
}

/// `GET /playlist` and `/playlist/{*fname}`
pub async fn playlist(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    fname: Option<Path<String>>,
    tls: Option<Extension<IsTlsConnection>>,
) -> Response {
    let params = parse_query_params(uri.query());
    let hash = params.get("hash").map(String::as_str).unwrap_or("");
    let fromlast = params.contains_key("fromlast");
    let index = params.get("index").map(String::as_str).unwrap_or("");

    if hash.is_empty() {
        return ApiError::bad_request("hash is empty").into_response();
    }

    let Some(mut tor) = state.backend.get_torrent(hash) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    if tor.stat == TORRENT_IN_DB {
        let spec = crate::link::TorrentLinkSpec {
            source: tor.hash.clone(),
            info_hash: tor.hash.clone(),
            display_name: tor.name.clone(),
            trackers: tor.trackers.clone(),
            ..Default::default()
        };
        if let Ok(nt) = state
            .backend
            .add_torrent(
                spec,
                tor.title.clone(),
                tor.poster.clone(),
                tor.data.clone(),
                tor.category.clone(),
                false,
            )
            .await
        {
            tor = nt;
        }
    }

    let is_tls = tls.map(|Extension(t)| t.0).unwrap_or(false);
    let host = media_base_url(&state, &headers, is_tls);
    let viewed = state.backend.list_viewed(&tor.hash);
    let body = format!(
        "#EXTM3U\n{}",
        build_m3u_list(&tor, &host, fromlast, index, &viewed)
    );

    let mut name = fname.map(|Path(n)| n.replace('/', "")).unwrap_or_default();
    if name.is_empty() {
        name = format!(
            "{}.m3u",
            if tor.name.is_empty() { &tor.hash } else { &tor.name }
        );
    } else {
        let lower = name.to_ascii_lowercase();
        if !lower.ends_with(".m3u") && !lower.ends_with(".m3u8") {
            name.push_str(".m3u");
        }
    }

    send_m3u(&method, &headers, &name, &tor.hash, &body)
}

/// Write an M3U response with ETag covering body and `304 Not Modified` revalidation.
pub fn send_m3u(
    method: &Method,
    req_headers: &HeaderMap,
    name: &str,
    hash: &str,
    m3u: &str,
) -> Response {
    let fname = if name.is_empty() { "playlist.m3u" } else { name };
    let etag = if !hash.is_empty() {
        let combined = format!("{hash}/{fname}\n{m3u}");
        let mut h = 0xcbf29ce484222325u64;
        for b in combined.bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        let mut h2 = 0x84222325cbf29ce4u64;
        for b in combined.bytes().rev() {
            h2 ^= b as u64;
            h2 = h2.wrapping_mul(0x100000001b3);
        }
        Some(format!("\"{h:016x}{h2:016x}\""))
    } else {
        None
    };

    if let Some(ref tag) = etag {
        let inm = req_headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if etag_matches(inm, tag) {
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::NOT_MODIFIED;
            if let Ok(v) = HeaderValue::from_str(tag) {
                resp.headers_mut().insert(header::ETAG, v);
            }
            return resp;
        }
    }

    let body = if *method == Method::HEAD {
        Body::empty()
    } else {
        Body::from(m3u.as_bytes().to_vec())
    };
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::OK;
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("audio/x-mpegurl"),
    );
    h.insert(header::CONNECTION, HeaderValue::from_static("close"));
    if let Ok(v) = HeaderValue::from_str(&m3u.len().to_string()) {
        h.insert(header::CONTENT_LENGTH, v);
    }
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{fname}\"")) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    if let Some(ref tag) = etag {
        if let Ok(v) = HeaderValue::from_str(tag) {
            h.insert(header::ETAG, v);
        }
    }
    resp
}

/// Build the `#EXTINF` entries of an M3U playlist (exact port of Go `getM3uList`).
pub fn build_m3u_list(
    tor: &TorrentStatusDto,
    host: &str,
    from_last: bool,
    start_index: &str,
    viewed: &[ViewedEntryDto],
) -> String {
    let files = tor.file_stats.as_deref().unwrap_or(&[]);
    let mut from = 0usize;

    if !start_index.is_empty() {
        if let Ok(id) = start_index.parse::<i32>() {
            if let Some(pos) = files.iter().position(|f| f.id == id) {
                from = pos;
            }
        }
    } else if from_last {
        if let Some(pos) = search_last_played(files, viewed) {
            from = pos;
        }
    }

    let mut m3u = String::new();
    for f in files.iter().skip(from) {
        if !is_media_file(&f.path) {
            continue;
        }
        let fn_name = base_name(&f.path);
        m3u.push_str(&format!("#EXTINF:0,{fn_name}\n"));

        let namesakes = find_file_namesakes(files, f);
        if !namesakes.is_empty() {
            m3u.push_str("#EXTVLCOPT:input-slave=");
            for ns in namesakes {
                let sname = utf8_percent_encode(base_name(&ns.path), NON_ALPHANUMERIC);
                m3u.push_str(&format!(
                    "{host}/stream/{sname}?link={}&index={}&play#",
                    tor.hash, ns.id
                ));
            }
            m3u.push('\n');
        }

        let enc_name = utf8_percent_encode(fn_name, NON_ALPHANUMERIC);
        m3u.push_str(&format!(
            "{host}/stream/{enc_name}?link={}&index={}&play\n",
            tor.hash, f.id
        ));
    }

    m3u
}

pub fn find_file_namesakes<'a>(
    files: &'a [TorrentFileStatDto],
    file: &TorrentFileStatDto,
) -> Vec<&'a TorrentFileStatDto> {
    let bn = base_name(&file.path);
    let stem = match bn.rfind('.') {
        Some(idx) => &bn[..idx],
        None => bn,
    };
    let mut out = Vec::new();
    for f in files {
        if !is_external_track(&f.path) {
            continue;
        }
        if f.id == file.id && f.path == file.path {
            continue;
        }
        if contains_name(&f.path, stem) {
            out.push(f);
        }
    }
    out
}

/// Reports whether `name` appears in `path` as a whole word at its end,
/// so `"Show S01E1"` matches `"Show S01E1.rus.mka"` but not `"Show S01E10.mkv"`.
pub fn contains_name(path: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let mut offset = 0;
    while let Some(rel) = path[offset..].find(name) {
        let start = offset + rel;
        let end = start + name.len();
        let next_char = path[end..].chars().next();
        match next_char {
            None => return true,
            Some(c) if !c.is_alphanumeric() => return true,
            _ => {}
        }
        // Advance by one UTF-8 character.
        let step = path[start..].chars().next().map(char::len_utf8).unwrap_or(1);
        offset = start + step;
    }
    false
}

fn search_last_played(files: &[TorrentFileStatDto], viewed: &[ViewedEntryDto]) -> Option<usize> {
    let last_id = viewed.iter().map(|v| v.file_index).max()?;
    files.iter().position(|f| f.id == last_id)
}

fn base_name(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

fn is_external_track(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    EXTERNAL_TRACK_EXTS.iter().any(|ext| lower.ends_with(ext))
}

fn is_media_file(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    MEDIA_EXTS.iter().any(|ext| lower.ends_with(ext))
}
