//! API, Range streaming, Auth, M3U, `unescape_query`, `resolve_file_index`, and WebUI tests.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use futures::future::BoxFuture;
use http_body_util::BodyExt as _;
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;

use tors_web::api::playlist::{find_file_namesakes, media_base_url};
use tors_web::range::{mime_type_for_path, parse_range_header, ByteRange};
use tors_web::sslcerts;
use tors_web::{
    build_router, resolve_file_index, unescape_query, AppState, BtSetsDto, InMemoryBackend,
    OpenedStream, ServerConfig, TorrentFileStatDto, TorrentStatusDto, WebBackend, VERSION,
};

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let mut rnd = [0u8; 6];
        let _ = getrandom::fill(&mut rnd);
        let p = std::env::temp_dir().join(format!("{prefix}_{}", hex::encode(rnd)));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_app(dir: &TempDir, cfg_mut: impl FnOnce(&mut ServerConfig)) -> (axum::Router, Arc<InMemoryBackend>, Arc<AppState>) {
    let mut cfg = ServerConfig {
        path: dir.0.clone(),
        ..Default::default()
    };
    cfg_mut(&mut cfg);
    let backend = Arc::new(InMemoryBackend::new(&dir.0));
    let state = AppState::new(cfg, backend.clone());
    let router = build_router(state.clone());
    (router, backend, state)
}

async fn body_bytes(resp: axum::response::Response) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
    (status, headers, bytes)
}

#[test]
fn test_unescape_query() {
    for (inp, want) in [
        ("Plain Title", "Plain Title"),
        ("Caf%C3%A9", "Café"),
        ("100% Pure", "100% Pure"),
        ("50%", "50%"),
        ("%zz", "%zz"),
        ("", ""),
    ] {
        assert_eq!(unescape_query(inp), want, "input={inp:?}");
    }
}

#[test]
fn test_resolve_file_index_iso_fix() {
    // Normal single-file torrent
    let single_mkv = vec![TorrentFileStatDto {
        id: 1,
        path: "Movie.mkv".into(),
        length: 1000,
    }];
    assert_eq!(resolve_file_index(&single_mkv, 1, ""), 1);
    assert_eq!(resolve_file_index(&single_mkv, 1, "1"), 1);

    // Single-file .iso torrent with multiple virtual disc entries!
    let iso_virtual = vec![
        TorrentFileStatDto {
            id: 30_000_001,
            path: "Disc.iso/00000.m2ts".into(),
            length: 50_000,
        },
        TorrentFileStatDto {
            id: 30_000_002,
            path: "Disc.iso/00001.m2ts".into(),
            length: 10_000,
        },
    ];
    assert_eq!(resolve_file_index(&iso_virtual, 1, "30000001"), 30_000_001);
    assert_eq!(resolve_file_index(&iso_virtual, 1, "30000002"), 30_000_002);
    assert_eq!(resolve_file_index(&iso_virtual, 1, ""), -1);

    // Single-file .iso torrent with single virtual entry
    let iso_single = vec![TorrentFileStatDto {
        id: 30_000_001,
        path: "Disc.iso/Main.m2ts".into(),
        length: 50_000,
    }];
    assert_eq!(resolve_file_index(&iso_single, 1, ""), 30_000_001);
    assert_eq!(resolve_file_index(&iso_single, 1, "30000001"), 30_000_001);

    // Multi-file torrent
    let multi = vec![
        TorrentFileStatDto { id: 1, path: "a.mkv".into(), length: 10 },
        TorrentFileStatDto { id: 2, path: "b.mkv".into(), length: 20 },
    ];
    assert_eq!(resolve_file_index(&multi, 2, "2"), 2);
    assert_eq!(resolve_file_index(&multi, 2, ""), -1);
}

#[test]
fn test_parse_range_header_rfc7233() {
    assert_eq!(parse_range_header(None, 100), ByteRange::Full);
    assert_eq!(
        parse_range_header(Some("bytes=0-9"), 100),
        ByteRange::Partial { start: 0, end: 9 }
    );
    assert_eq!(
        parse_range_header(Some("bytes=90-"), 100),
        ByteRange::Partial { start: 90, end: 99 }
    );
    assert_eq!(
        parse_range_header(Some("bytes=-10"), 100),
        ByteRange::Partial { start: 90, end: 99 }
    );
    assert_eq!(
        parse_range_header(Some("bytes=-500"), 100),
        ByteRange::Partial { start: 0, end: 99 }
    );
    assert_eq!(
        parse_range_header(Some("bytes=50-500"), 100),
        ByteRange::Partial { start: 50, end: 99 }
    );
    assert_eq!(
        parse_range_header(Some("bytes=100-"), 100),
        ByteRange::Unsatisfiable
    );
    assert_eq!(
        parse_range_header(Some("bytes=-0"), 100),
        ByteRange::Unsatisfiable
    );
    assert_eq!(
        parse_range_header(Some("bytes=0-1"), 0),
        ByteRange::Unsatisfiable
    );
    assert_eq!(parse_range_header(Some("bytes=20-10"), 100), ByteRange::Full);
    assert_eq!(parse_range_header(Some("items=0-5"), 100), ByteRange::Full);
}

#[test]
fn test_mime_types() {
    assert_eq!(mime_type_for_path("a.ts"), "video/mp2t");
    assert_eq!(mime_type_for_path("a.m2ts"), "video/mp2t");
    assert_eq!(mime_type_for_path("a.mkv"), "video/x-matroska");
    assert_eq!(mime_type_for_path("a.mp4"), "video/mp4");
    assert_eq!(mime_type_for_path("VTS_01_1.VOB"), "video/mpeg");
    assert_eq!(mime_type_for_path("disc.iso"), "application/x-iso9660-image");
}

#[tokio::test]
async fn test_echo_version() {
    let dir = TempDir::new("echo");
    let (app, _, _) = make_app(&dir, |_| {});
    let resp = app
        .oneshot(Request::builder().uri("/echo").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (status, headers, bytes) = body_bytes(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(String::from_utf8(bytes).unwrap(), VERSION);
    assert_eq!(VERSION, "torrserver-rsx 1.4.0");
    assert!(headers
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("text/plain"));
}

#[tokio::test]
async fn test_settings_pascal_case_and_virtual_disc_fields() {
    let dir = TempDir::new("settings");
    let (app, _, _) = make_app(&dir, |_| {});

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/settings")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"action":"get"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, _, bytes) = body_bytes(resp).await;
    assert_eq!(status, StatusCode::OK);
    let val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(val["EnableVirtualDiscs"], true);
    assert_eq!(val["ShowRawDiscFiles"], false);

    // Update settings
    let mut updated: BtSetsDto = serde_json::from_slice(&bytes).unwrap();
    updated.enable_virtual_discs = false;
    updated.show_raw_disc_files = true;
    updated.cache_size = 128 * 1024 * 1024;
    let payload = json!({ "action": "set", "sets": updated }).to_string();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/settings")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Verify change
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/settings")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"action":"get"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let (_, _, bytes) = body_bytes(resp).await;
    let val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(val["EnableVirtualDiscs"], false);
    assert_eq!(val["ShowRawDiscFiles"], true);
    assert_eq!(val["CacheSize"], 128 * 1024 * 1024);

    // Reset to defaults
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/settings")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"action":"def"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_torrents_list_vs_get_wait() {
    struct CountingBackend {
        inner: InMemoryBackend,
        list_calls: AtomicUsize,
        get_wait_calls: AtomicUsize,
    }
    impl WebBackend for CountingBackend {
        fn get_settings(&self) -> BtSetsDto { self.inner.get_settings() }
        fn set_settings(&self, s: BtSetsDto) -> anyhow::Result<()> { self.inner.set_settings(s) }
        fn set_default_settings(&self) -> anyhow::Result<()> { self.inner.set_default_settings() }
        fn get_storage_preferences(&self) -> serde_json::Value { self.inner.get_storage_preferences() }
        fn set_storage_preferences(&self, p: serde_json::Value) -> anyhow::Result<()> { self.inner.set_storage_preferences(p) }
        fn add_torrent(&self, sp: tors_web::TorrentLinkSpec, t: String, p: String, d: String, c: String, s: bool) -> BoxFuture<'_, anyhow::Result<TorrentStatusDto>> {
            self.inner.add_torrent(sp, t, p, d, c, s)
        }
        fn list_torrents(&self) -> Vec<TorrentStatusDto> {
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.list_torrents()
        }
        fn get_torrent(&self, h: &str) -> Option<TorrentStatusDto> { self.inner.get_torrent(h) }
        fn get_torrent_wait(&self, h: &str, _timeout: Duration) -> BoxFuture<'_, Option<TorrentStatusDto>> {
            self.get_wait_calls.fetch_add(1, Ordering::SeqCst);
            let res = self.inner.get_torrent(h);
            Box::pin(async move { res })
        }
        fn set_torrent(&self, h: &str, t: String, p: String, c: String, d: String) { self.inner.set_torrent(h, t, p, c, d) }
        fn rem_torrent(&self, h: &str) { self.inner.rem_torrent(h) }
        fn drop_torrent(&self, h: &str) { self.inner.drop_torrent(h) }
        fn save_torrent_to_db(&self, h: &str) { self.inner.save_torrent_to_db(h) }
        fn preload(&self, h: &str, id: i32) -> BoxFuture<'_, anyhow::Result<()>> { self.inner.preload(h, id) }
        fn cache_state(&self, h: &str) -> Option<tors_web::CacheStateDto> { self.inner.cache_state(h) }
        fn open_stream(&self, h: &str, id: i32, c: CancellationToken) -> BoxFuture<'_, anyhow::Result<OpenedStream>> { self.inner.open_stream(h, id, c) }
        fn read_file(&self, h: &str, id: i32, m: usize, c: CancellationToken) -> BoxFuture<'_, anyhow::Result<Vec<u8>>> { self.inner.read_file(h, id, m, c) }
        fn set_viewed(&self, e: tors_web::ViewedEntryDto) -> anyhow::Result<()> { self.inner.set_viewed(e) }
        fn rem_viewed(&self, e: tors_web::ViewedEntryDto) -> anyhow::Result<()> { self.inner.rem_viewed(e) }
        fn list_viewed(&self, h: &str) -> Vec<tors_web::ViewedEntryDto> { self.inner.list_viewed(h) }
        fn data_dir(&self) -> PathBuf { self.inner.data_dir() }
    }

    let dir = TempDir::new("torr_wait");
    let inner = InMemoryBackend::new(&dir.0);
    let hash = "0123456789abcdef0123456789abcdef01234567";
    inner.insert_mock_torrent(
        TorrentStatusDto {
            hash: hash.into(),
            title: "Test".into(),
            stat: 3,
            file_stats: Some(vec![]),
            ..Default::default()
        },
        HashMap::new(),
    );
    let backend = Arc::new(CountingBackend {
        inner,
        list_calls: AtomicUsize::new(0),
        get_wait_calls: AtomicUsize::new(0),
    });
    let state = AppState::new(
        ServerConfig {
            path: dir.0.clone(),
            ..Default::default()
        },
        backend.clone(),
    );
    let app = build_router(state);

    let r1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/torrents")
                .body(Body::from(r#"{"action":"list"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(backend.list_calls.load(Ordering::SeqCst), 1);
    assert_eq!(backend.get_wait_calls.load(Ordering::SeqCst), 0);

    let r2 = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/torrents")
                .body(Body::from(format!(r#"{{"action":"get","hash":"{hash}"}}"#)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(backend.get_wait_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_range_streaming_200_206_416_head_and_iso() {
    let dir = TempDir::new("range");
    let (app, backend, _) = make_app(&dir, |_| {});
    let hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let payload: Vec<u8> = (0u8..100).collect();
    let mut files = HashMap::new();
    files.insert(30_000_001, payload.clone());
    backend.insert_mock_torrent(
        TorrentStatusDto {
            hash: hash.into(),
            title: "BD-ISO".into(),
            stat: 3,
            raw_file_count: 1,
            file_stats: Some(vec![TorrentFileStatDto {
                id: 30_000_001,
                path: "Movie.iso/00000.m2ts".into(),
                length: payload.len() as i64,
            }]),
            ..Default::default()
        },
        files,
    );

    // 200 OK full
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/play/{hash}/30000001"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, headers, bytes) = body_bytes(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, payload);
    assert_eq!(headers.get(header::ACCEPT_RANGES).unwrap(), "bytes");
    assert_eq!(headers.get(header::CONTENT_TYPE).unwrap(), "video/mp2t");
    assert_eq!(headers.get(header::CONTENT_LENGTH).unwrap(), "100");
    assert!(headers.get(header::ETAG).is_some());

    // 206 Partial Content (bytes=10-19)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/play/{hash}/30000001"))
                .header(header::RANGE, "bytes=10-19")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, headers, bytes) = body_bytes(resp).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(bytes, (10u8..20).collect::<Vec<_>>());
    assert_eq!(headers.get(header::CONTENT_RANGE).unwrap(), "bytes 10-19/100");
    assert_eq!(headers.get(header::CONTENT_LENGTH).unwrap(), "10");

    // 206 suffix range (bytes=-5)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/stream/movie.m2ts?link={hash}&index=30000001&play"))
                .header(header::RANGE, "bytes=-5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, headers, bytes) = body_bytes(resp).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(bytes, (95u8..100).collect::<Vec<_>>());
    assert_eq!(headers.get(header::CONTENT_RANGE).unwrap(), "bytes 95-99/100");

    // 416 Range Not Satisfiable
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/play/{hash}/30000001"))
                .header(header::RANGE, "bytes=200-300")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, headers, _) = body_bytes(resp).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers.get(header::CONTENT_RANGE).unwrap(), "bytes */100");

    // HEAD request
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(format!("/play/{hash}/30000001"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, headers, bytes) = body_bytes(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(header::CONTENT_LENGTH).unwrap(), "100");
    assert!(bytes.is_empty());
}

#[tokio::test]
async fn test_viewed_and_download_and_cors() {
    let dir = TempDir::new("viewed");
    let (app, _, _) = make_app(&dir, |_| {});
    let hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    // Viewed set with timecode
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/viewed")
                .body(Body::from(format!(
                    r#"{{"action":"set","hash":"{hash}","file_index":2,"timecode":123.5}}"#
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    // Viewed list
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/viewed")
                .body(Body::from(format!(r#"{{"action":"list","hash":"{hash}"}}"#)))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, _, bytes) = body_bytes(r).await;
    assert_eq!(status, StatusCode::OK);
    let list: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(list[0]["file_index"], 2);
    assert_eq!(list[0]["timecode"], 123.5);

    // Download speed test (1 MB HEAD + partial GET)
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri("/download/1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers().get(header::CONTENT_LENGTH).unwrap(), "1048576");

    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/download/1")
                .header(header::RANGE, "bytes=0-15")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, _, bytes) = body_bytes(r).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(bytes, vec![0u8; 16]);

    // CORS preflight with Private Network Access + Mcp-* headers
    let r = app
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/mcp")
                .header("access-control-request-private-network", "true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NO_CONTENT);
    assert_eq!(r.headers().get("access-control-allow-private-network").unwrap(), "true");
    let allow_hdrs = r.headers().get(header::ACCESS_CONTROL_ALLOW_HEADERS).unwrap().to_str().unwrap();
    assert!(allow_hdrs.contains("Range"));
    assert!(allow_hdrs.contains("Mcp-Protocol-Version"));
}

#[tokio::test]
async fn test_basic_auth_and_stream_no_auth_and_manifest() {
    let dir = TempDir::new("auth");
    std::fs::write(dir.0.join("accs.db"), r#"{"admin":"secret"}"#).unwrap();
    let (app, backend, _) = make_app(&dir, |c| {
        c.http_auth = true;
    });
    let hash = "cccccccccccccccccccccccccccccccccccccccc";
    let mut files = HashMap::new();
    files.insert(1, b"hello".to_vec());
    backend.insert_mock_torrent(
        TorrentStatusDto {
            hash: hash.into(),
            stat: 3,
            raw_file_count: 1,
            file_stats: Some(vec![TorrentFileStatDto {
                id: 1,
                path: "video.mp4".into(),
                length: 5,
            }]),
            ..Default::default()
        },
        files,
    );

    // /settings requires auth
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/settings")
                .body(Body::from(r#"{"action":"get"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    // /settings succeeds with valid Basic Auth
    let creds = format!("Basic {}", STANDARD.encode(b"admin:secret"));
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/settings")
                .header(header::AUTHORIZATION, &creds)
                .body(Body::from(r#"{"action":"get"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    // /site.webmanifest is exempt from auth
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/site.webmanifest")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    // /play/{hash}/1 works without auth for an EXISTING torrent (streamNoAuth)
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/play/{hash}/1"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    // /play/{unknown}/1 returns 401 without auth
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/play/dddddddddddddddddddddddddddddddddddddddd/1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    // /stream?link={hash}&play works without auth for existing torrent
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/stream?link={hash}&play"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    // /stream?link={hash}&stat requires auth
    let r = app
        .oneshot(
            Request::builder()
                .uri(format!("/stream?link={hash}&stat"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn test_webui_assets_cache_control_and_etag() {
    let dir = TempDir::new("webui");
    let (app, _, _) = make_app(&dir, |_| {});

    let manifest_raw = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("assets/asset-manifest.json"),
    )
    .unwrap();
    let manifest: serde_json::Value = serde_json::from_str(&manifest_raw).unwrap();
    let main_js_rel = manifest["entrypoints"][0]
        .as_str()
        .expect("asset-manifest.json must list entrypoints[0]");
    let main_js = format!("/{}", main_js_rel.trim_start_matches("./").trim_start_matches('/'));

    for (path, want_cc) in [
        ("/", "no-cache"),
        ("/index.html", "no-cache"),
        ("/site.webmanifest", "no-cache"),
        (main_js.as_str(), "public, max-age=31536000, immutable"),
    ] {
        let r = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let (status, headers, _) = body_bytes(r).await;
        assert_eq!(status, StatusCode::OK, "path={path}");
        assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), want_cc, "path={path}");
        let etag = headers.get(header::ETAG).unwrap().to_str().unwrap();
        assert!(etag.starts_with('"') && etag.ends_with('"'));
    }

    let r = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let etag = r.headers().get(header::ETAG).unwrap().to_str().unwrap().to_string();

    for inm in [etag.clone(), format!("W/{etag}"), format!("\"other\", {etag}"), "*".into()] {
        let r = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::IF_NONE_MATCH, inm)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let (status, _, bytes) = body_bytes(r).await;
        assert_eq!(status, StatusCode::NOT_MODIFIED);
        assert!(bytes.is_empty());
    }

    let r = app
        .oneshot(
            Request::builder()
                .uri("/")
                .header(header::IF_NONE_MATCH, "\"stale\"")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, _, bytes) = body_bytes(r).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!bytes.is_empty());
}

#[test]
fn test_find_file_namesakes_whole_word_and_external_only() {
    let paths = [
        "Show/Show S01E1.mkv",
        "Show/Show S01E10.mkv",
        "Show/Show S01E1.rus.mka",
        "Show/Sound/Show S01E1 [Studio].mka",
        "Show/Subs/Show S01E1/English.srt",
        "Show/Фильм.mkv",
        "Show/Фильмы.mkv",
        "Show/Фильм.ru.srt",
    ];
    let files: Vec<TorrentFileStatDto> = paths
        .iter()
        .enumerate()
        .map(|(i, p)| TorrentFileStatDto {
            id: (i + 1) as i32,
            path: p.to_string(),
            length: 100,
        })
        .collect();

    let ns0: Vec<&str> = find_file_namesakes(&files, &files[0]).iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        ns0,
        vec![
            "Show/Show S01E1.rus.mka",
            "Show/Sound/Show S01E1 [Studio].mka",
            "Show/Subs/Show S01E1/English.srt"
        ]
    );
    assert!(find_file_namesakes(&files, &files[1]).is_empty());
    let ns5: Vec<&str> = find_file_namesakes(&files, &files[5]).iter().map(|f| f.path.as_str()).collect();
    assert_eq!(ns5, vec!["Show/Фильм.ru.srt"]);
}

#[test]
fn test_media_base_url_self_signed_vs_flags() {
    let dir = TempDir::new("mediabase");
    let (gen_cert, gen_key) = sslcerts::make_cert_key_files(&dir.0, &[]).unwrap();
    let backend = Arc::new(InMemoryBackend::new(&dir.0));
    let mut s = backend.get_settings();
    s.ssl_cert = gen_cert;
    s.ssl_key = gen_key;
    backend.set_settings(s).unwrap();

    let cfg = ServerConfig {
        path: dir.0.clone(),
        port: "8090".into(),
        ssl: true,
        ssl_port: "8091".into(),
        ..Default::default()
    };
    let state = AppState::new(cfg, backend.clone());
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(header::HOST, "192.168.1.2:8091".parse().unwrap());
    assert_eq!(media_base_url(&state, &headers, true), "http://192.168.1.2:8090");

    let cfg_strict = ServerConfig {
        path: dir.0.clone(),
        port: "8090".into(),
        ssl: true,
        ssl_port: "8091".into(),
        force_https: true,
        http_media: false,
        ..Default::default()
    };
    let state_strict = AppState::new(cfg_strict, backend);
    assert_eq!(media_base_url(&state_strict, &headers, true), "https://192.168.1.2:8091");
}

#[tokio::test]
async fn test_unauth_stream_cannot_overwrite_db_torrent_metadata() {
    let dir = TempDir::new("auth_meta_inject");
    std::fs::write(dir.0.join("accs.db"), r#"{"admin":"secret"}"#).unwrap();
    let (app, backend, _) = make_app(&dir, |c| {
        c.http_auth = true;
    });
    let hash = "dddddddddddddddddddddddddddddddddddddddd";
    let mut files = HashMap::new();
    files.insert(1, b"hello".to_vec());
    backend.insert_mock_torrent(
        TorrentStatusDto {
            hash: hash.into(),
            title: "OriginalTitle".into(),
            poster: "https://orig/p.jpg".into(),
            category: "movie".into(),
            stat: 5, // TORRENT_IN_DB
            raw_file_count: 1,
            file_stats: Some(vec![TorrentFileStatDto {
                id: 1,
                path: "Фильм.mp4".into(),
                length: 5,
            }]),
            ..Default::default()
        },
        files,
    );

    let r = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/stream?link={hash}&index=1&play&title=EVIL&poster=http://evil&category=hack"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let cd = r
        .headers()
        .get(header::CONTENT_DISPOSITION)
        .expect("RFC 5987 Content-Disposition must be present for Cyrillic filename")
        .to_str()
        .unwrap();
    assert!(cd.contains("filename*=UTF-8''"), "cd={cd}");
    let after = backend.get_torrent(hash).unwrap();
    assert_eq!(after.title, "OriginalTitle");
    assert_eq!(after.poster, "https://orig/p.jpg");
    assert_eq!(after.category, "movie");
}

#[tokio::test]
async fn test_mcp_full_tools_and_errors() {
    let dir = TempDir::new("mcp_full");
    let (app, backend, _) = make_app(&dir, |_| {});
    let hash = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    backend.insert_mock_torrent(
        TorrentStatusDto {
            hash: hash.into(),
            title: "Тестовый сериал".into(),
            category: "tv".into(),
            stat: 5,
            raw_file_count: 2,
            file_stats: Some(vec![
                TorrentFileStatDto {
                    id: 1,
                    path: "Show.S01E01.mkv".into(),
                    length: 100,
                },
                TorrentFileStatDto {
                    id: 2,
                    path: "Show.S01E02.mkv".into(),
                    length: 100,
                },
            ]),
            ..Default::default()
        },
        HashMap::new(),
    );
    backend
        .set_viewed(tors_web::backend::ViewedEntryDto {
            hash: hash.into(),
            file_index: 1,
            timecode: 120.0,
        })
        .unwrap();

    async fn post_mcp(app: &axum::Router, body: &str) -> serde_json::Value {
        let r = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::HOST, "192.168.1.1:8090")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let (_, _, b) = body_bytes(r).await;
        serde_json::from_slice(&b).unwrap()
    }

    let init = post_mcp(&app, r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#).await;
    assert_eq!(init["result"]["serverInfo"]["name"], "torrserver");

    let list = post_mcp(&app, r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#).await;
    assert!(list["result"]["tools"].as_array().unwrap().len() >= 14);

    let next = post_mcp(
        &app,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_next_unwatched","arguments":{"query":"тестовый"}}}"#,
    )
    .await;
    assert_eq!(next["result"]["isError"], false);
    assert_eq!(next["result"]["structuredContent"]["file_index"], 2);
    assert!(
        next["result"]["structuredContent"]["play_url"]
            .as_str()
            .unwrap()
            .contains("192.168.1.1:8090")
    );

    let bad_json = post_mcp(&app, "{not-json").await;
    assert_eq!(bad_json["error"]["code"], -32700);

    let bad_method = post_mcp(&app, r#"{"jsonrpc":"2.0","id":4,"method":"no_such"}"#).await;
    assert_eq!(bad_method["error"]["code"], -32601);
}
