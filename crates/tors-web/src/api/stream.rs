//! `GET/HEAD /stream`, `/stream/{*fname}`, `/play/{hash}/{id}`, and `GET /subs/{hash}/{id}`.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use tokio_util::sync::CancellationToken;

use crate::api::playlist::{build_m3u_list, media_base_url, send_m3u};
use crate::auth::{is_not_auth, AuthContext};
use crate::backend::{TorrentStatusDto, ViewedEntryDto};
use crate::error::{unauthorized_response, ApiError};
use crate::link::{
    is_torrs_link, parse_link, parse_query_params, parse_torrs_hash, resolve_file_index,
    test_link, unescape_query,
};
use crate::range::{serve_range_stream, StreamHeaders};
use crate::tls_server::IsTlsConnection;
use crate::AppState;

const TORRENT_IN_DB: i32 = 5;
const GOT_INFO_TIMEOUT: Duration = Duration::from_secs(60);
const DISC_WAIT_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_SUB_SIZE: usize = 16 * 1024 * 1024;

/// `GET/HEAD /stream` and `/stream/{*fname}`
pub async fn stream(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    fname: Option<Path<String>>,
    auth: Option<Extension<AuthContext>>,
    tls: Option<Extension<IsTlsConnection>>,
) -> Response {
    let params = parse_query_params(uri.query());
    let link_raw = params.get("link").cloned().unwrap_or_default();
    let index_str = params.get("index").cloned().unwrap_or_default();
    let preload = params.contains_key("preload");
    let stat = params.contains_key("stat");
    let save = params.contains_key("save");
    let m3u = params.contains_key("m3u");
    let fromlast = params.contains_key("fromlast");
    let play = params.contains_key("play");
    let mut title = params.get("title").cloned().unwrap_or_default();
    let mut poster = params.get("poster").cloned().unwrap_or_default();
    let mut category = params.get("category").cloned().unwrap_or_default();

    let not_auth = is_not_auth(auth.as_ref().map(|Extension(a)| a));
    let is_tls = tls.map(|Extension(t)| t.0).unwrap_or(false);

    if not_auth {
        if let Err(e) = test_link(&link_raw, false) {
            tracing::warn!("Wrong link: {e}");
            return ApiError::bad_request("wrong link").into_response();
        }
        if !play && !m3u {
            return unauthorized_response();
        }
    }

    if link_raw.is_empty() {
        return ApiError::bad_request("link should not be empty").into_response();
    }

    let link = unescape_query(&link_raw);
    title = unescape_query(&title);
    poster = unescape_query(&poster);
    category = unescape_query(&category);

    let spec = if is_torrs_link(&link) {
        match parse_torrs_hash(&link) {
            Ok(s) => {
                if title.is_empty() {
                    title = s.title.clone();
                }
                if poster.is_empty() {
                    poster = s.poster.clone();
                }
                if category.is_empty() {
                    category = s.category.clone();
                }
                s
            }
            Err(e) => {
                return ApiError::bad_request(format!("error parse torrshash: {e}")).into_response();
            }
        }
    } else {
        match parse_link(&link) {
            Ok(s) => s,
            Err(e) => {
                return ApiError::bad_request(format!("error parse link: {e}")).into_response();
            }
        }
    };

    let mut data = String::new();
    let existing = if !spec.info_hash.is_empty() {
        state.backend.get_torrent(&spec.info_hash)
    } else {
        None
    };

    if not_auth && existing.is_none() {
        return unauthorized_response();
    }

    let tor = match existing {
        Some(t) => {
            if !not_auth || title.is_empty() {
                title = t.title.clone();
            }
            if !not_auth || poster.is_empty() {
                poster = t.poster.clone();
            }
            if !not_auth || category.is_empty() {
                category = t.category.clone();
            }
            data = t.data.clone();
            if t.stat == TORRENT_IN_DB {
                match state
                    .backend
                    .add_torrent(spec.clone(), title.clone(), poster.clone(), data, category.clone(), false)
                    .await
                {
                    Ok(nt) => nt,
                    Err(e) => {
                        return ApiError::internal(format!("error adding torrent: {e}"))
                            .into_response();
                    }
                }
            } else {
                t
            }
        }
        None => match state
            .backend
            .add_torrent(spec.clone(), title.clone(), poster.clone(), data, category.clone(), false)
            .await
        {
            Ok(nt) => nt,
            Err(e) => {
                return ApiError::internal(format!("error adding torrent: {e}")).into_response();
            }
        },
    };

    if !state.backend.wait_got_info(&tor.hash, GOT_INFO_TIMEOUT).await {
        return ApiError::internal("torrent connection timeout").into_response();
    }

    let tor = state
        .backend
        .get_torrent_wait(&tor.hash, DISC_WAIT_TIMEOUT)
        .await
        .unwrap_or(tor);

    if save && !not_auth {
        state.backend.save_torrent_to_db(&tor.hash);
    }

    let file_stats = tor.file_stats.as_deref().unwrap_or(&[]);
    let index = resolve_file_index(file_stats, tor.raw_file_count, &index_str);

    if index == -1 && play {
        return ApiError::bad_request("\"index\" is empty or wrong").into_response();
    }

    if preload {
        let _ = state.backend.preload(&tor.hash, index).await;
    }

    let tor = if preload {
        state.backend.get_torrent(&tor.hash).unwrap_or(tor)
    } else {
        tor
    };

    if stat && !not_auth {
        return (StatusCode::OK, Json(tor)).into_response();
    }

    if m3u {
        let mut name = fname
            .map(|Path(n)| n.replace('/', ""))
            .unwrap_or_default();
        if name.is_empty() {
            name = format!("{}.m3u", if tor.name.is_empty() { &tor.hash } else { &tor.name });
        } else {
            let lower = name.to_ascii_lowercase();
            if !lower.ends_with(".m3u") && !lower.ends_with(".m3u8") {
                name.push_str(".m3u");
            }
        }
        let host = media_base_url(&state, &headers, is_tls);
        let viewed = state.backend.list_viewed(&tor.hash);
        let body = format!(
            "#EXTM3U\n{}",
            build_m3u_list(&tor, &host, fromlast, &index_str, &viewed)
        );
        return send_m3u(&method, &headers, &name, &tor.hash, &body);
    }

    if play {
        return stream_file(&state, &method, &headers, &tor, index).await;
    }

    if not_auth {
        return unauthorized_response();
    }

    StatusCode::OK.into_response()
}

/// `GET/HEAD /play/{hash}/{id}`
pub async fn play(
    State(state): State<Arc<AppState>>,
    method: Method,
    headers: HeaderMap,
    Path((hash, index_str)): Path<(String, String)>,
    auth: Option<Extension<AuthContext>>,
) -> Response {
    if hash.is_empty() || index_str.is_empty() {
        return ApiError::not_found("no infohash or file index in link").into_response();
    }
    let not_auth = is_not_auth(auth.as_ref().map(|Extension(a)| a));

    let spec = match parse_link(&hash) {
        Ok(s) => s,
        Err(e) => return ApiError::internal(e).into_response(),
    };

    let existing = state.backend.get_torrent(&spec.info_hash);
    if existing.is_none() && not_auth {
        return unauthorized_response();
    }
    let Some(mut tor) = existing else {
        return ApiError::internal("error get torrent").into_response();
    };

    if tor.stat == TORRENT_IN_DB {
        match state
            .backend
            .add_torrent(
                spec.clone(),
                tor.title.clone(),
                tor.poster.clone(),
                tor.data.clone(),
                tor.category.clone(),
                false,
            )
            .await
        {
            Ok(nt) => tor = nt,
            Err(e) => return ApiError::internal(e.to_string()).into_response(),
        }
    }

    if !state.backend.wait_got_info(&tor.hash, GOT_INFO_TIMEOUT).await {
        return ApiError::internal("torrent connection timeout").into_response();
    }

    let tor = state
        .backend
        .get_torrent_wait(&tor.hash, DISC_WAIT_TIMEOUT)
        .await
        .unwrap_or(tor);
    let file_stats = tor.file_stats.as_deref().unwrap_or(&[]);
    let index = resolve_file_index(file_stats, tor.raw_file_count, &index_str);
    if index == -1 {
        return ApiError::bad_request("file \"index\" is wrong").into_response();
    }

    stream_file(&state, &method, &headers, &tor, index).await
}

async fn stream_file(
    state: &Arc<AppState>,
    method: &Method,
    req_headers: &HeaderMap,
    tor: &TorrentStatusDto,
    file_id: i32,
) -> Response {
    let cancel = CancellationToken::new();
    let opened = match state.backend.open_stream(&tor.hash, file_id, cancel.clone()).await {
        Ok(o) => o,
        Err(e) => {
            return ApiError::not_found(format!("file with id {file_id} not found: {e}"))
                .into_response();
        }
    };

    // Enforce `--maxsize` if configured.
    if state.config.max_size > 0 && opened.size > state.config.max_size {
        if let Some(cb) = opened.on_drop {
            cb();
        }
        return ApiError::forbidden(format!(
            "file size exceeded max allowed {} bytes",
            state.config.max_size
        ))
        .into_response();
    }

    // Mark as viewed only if not already present (avoid DB write on every Range seek).
    let already_viewed = state
        .backend
        .list_viewed(&tor.hash)
        .iter()
        .any(|v| v.file_index == file_id);
    if !already_viewed {
        state.backend.set_viewed(ViewedEntryDto {
            hash: tor.hash.clone(),
            file_index: file_id,
            timecode: 0.0,
        });
    }

    let timeout = state.backend.get_settings().torrent_disconnect_timeout;
    let mut meta = StreamHeaders::for_torrent_file(
        &tor.hash,
        &opened.file_path,
        if timeout > 0 {
            Some(timeout as i64)
        } else {
            None
        },
    );
    if let Some(ct) = opened.content_type {
        meta.content_type = ct;
    }

    serve_range_stream(
        method,
        req_headers,
        opened.reader,
        opened.size,
        meta,
        cancel,
        opened.on_drop,
    )
    .await
}

/// `GET /subs/{hash}/{id}`
pub async fn subs_tracks(
    State(state): State<Arc<AppState>>,
    uri: Uri,
    Path((hash, index_str)): Path<(String, String)>,
    auth: Option<Extension<AuthContext>>,
) -> Response {
    if hash.is_empty() || index_str.is_empty() {
        return ApiError::not_found("no infohash or file index in link").into_response();
    }
    let not_auth = is_not_auth(auth.as_ref().map(|Extension(a)| a));

    let spec = match parse_link(&hash) {
        Ok(s) => s,
        Err(e) => return ApiError::internal(e).into_response(),
    };

    let existing = state.backend.get_torrent(&spec.info_hash);
    if existing.is_none() && not_auth {
        return unauthorized_response();
    }
    let Some(mut tor) = existing else {
        return ApiError::not_found("torrent not found").into_response();
    };

    if tor.stat == TORRENT_IN_DB {
        match state
            .backend
            .add_torrent(
                spec.clone(),
                tor.title.clone(),
                tor.poster.clone(),
                tor.data.clone(),
                tor.category.clone(),
                false,
            )
            .await
        {
            Ok(nt) => tor = nt,
            Err(e) => return ApiError::internal(e.to_string()).into_response(),
        }
    }

    if !state.backend.wait_got_info(&tor.hash, GOT_INFO_TIMEOUT).await {
        return ApiError::internal("torrent connection timeout").into_response();
    }

    let tor = state
        .backend
        .get_torrent_wait(&tor.hash, DISC_WAIT_TIMEOUT)
        .await
        .unwrap_or(tor);
    let files = tor.file_stats.as_deref().unwrap_or(&[]);
    let video_id = resolve_file_index(files, tor.raw_file_count, &index_str);
    if video_id == -1 {
        return ApiError::bad_request("file \"index\" is wrong").into_response();
    }

    if !files.iter().any(|f| f.id == video_id) {
        return ApiError::not_found("video file not found").into_response();
    }

    // Use `fs.length` from virtual/raw `file_stats`.
    let tracks = state.backend.list_subtitles(&tor.hash, video_id, files);
    let params = parse_query_params(uri.query());

    // Mode 1: list tracks.
    let Some(track_str) = params.get("track").filter(|s| !s.is_empty()) else {
        return (StatusCode::OK, Json(tracks)).into_response();
    };

    // Mode 2: fetch one subtitle track.
    let Ok(track_id) = track_str.parse::<i32>() else {
        return ApiError::bad_request("\"track\" is wrong").into_response();
    };
    let Some(track) = tracks.iter().find(|t| t.file_index == track_id) else {
        return ApiError::not_found("subtitle track not found").into_response();
    };

    let format = params
        .get("format")
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_else(|| "vtt".to_string());
    if format != "vtt" && format != "original" {
        return ApiError::bad_request("\"format\" must be \"vtt\" or \"original\"").into_response();
    }
    let encoding = params
        .get("encoding")
        .map(String::as_str)
        .unwrap_or("utf8");
    if let Err(e) = state.backend.convert_subtitle(&[], &track.format, &format, encoding) {
        return ApiError::bad_request(e.to_string()).into_response();
    }

    let cancel = CancellationToken::new();
    let raw = match tokio::time::timeout(
        Duration::from_secs(60),
        state.backend.read_file(&tor.hash, track.file_index, MAX_SUB_SIZE, cancel),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(e)) => return ApiError::internal(e.to_string()).into_response(),
        Err(_) => return ApiError::gateway_timeout("subtitle read timeout").into_response(),
    };

    let (out, charset) = match state
        .backend
        .convert_subtitle(&raw, &track.format, &format, encoding)
    {
        Ok(res) => res,
        Err(e) => return ApiError::unprocessable(e.to_string()).into_response(),
    };

    let mime = if format == "original" {
        "text/plain"
    } else {
        "text/vtt"
    };
    let mut resp = (StatusCode::OK, out).into_response();
    if let Ok(v) = HeaderValue::from_str(&format!("{mime}; charset={charset}")) {
        resp.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    resp
}
