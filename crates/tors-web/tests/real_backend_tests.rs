//! Integration tests exercising the REAL production backend:
//! `SettingsStore` + `BtServer` + `RealDiscResolver` + `RealBackend` + Axum router.

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt as _;
use serde_json::{json, Value};
use tower::ServiceExt as _;

use tors_bt::{build_single_file_torrent_bytes, BtConfig, BtServer, DiscResolver};
use tors_settings::{ExecArgs, SettingsStore};
use tors_web::{
    build_router, AppState, RealBackend, RealDiscResolver, ReaderStateDto, ServerConfig,
    TorrentStatusDto, ViewedEntryDto, VERSION,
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

async fn read_json(resp: axum::response::Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

#[test]
fn test_dto_exact_go_wire_parity() {
    // TorrentStatusDto always emits title, category, poster (no omitempty)
    let st = TorrentStatusDto::default();
    let v = serde_json::to_value(&st).unwrap();
    let obj = v.as_object().unwrap();
    assert!(obj.contains_key("title") && obj["title"] == "");
    assert!(obj.contains_key("category") && obj["category"] == "");
    assert!(obj.contains_key("poster") && obj["poster"] == "");

    // ViewedEntryDto always emits timecode as float (default 0.0)
    let ve = ViewedEntryDto {
        hash: "abc".into(),
        file_index: 1,
        timecode: 0.0,
    };
    let vv = serde_json::to_value(&ve).unwrap();
    assert_eq!(vv.as_object().unwrap().get("timecode"), Some(&json!(0.0)));

    // ReaderStateDto only has Start, End, Reader (no PCache)
    let rs = ReaderStateDto {
        start: 1,
        end: 5,
        reader: 2,
    };
    let rv = serde_json::to_value(&rs).unwrap();
    let ro = rv.as_object().unwrap();
    assert_eq!(ro.len(), 3);
    assert!(ro.contains_key("Start"));
    assert!(ro.contains_key("End"));
    assert!(ro.contains_key("Reader"));
    assert!(!ro.contains_key("PCache"));
}

#[tokio::test]
async fn test_real_backend_full_api_and_clean_shutdown() {
    let dir = TempDir::new("real_backend");
    let store = SettingsStore::init(&dir.0, false, false).unwrap();
    let mut sets = store.btsets();
    sets.disable_dht = true;
    sets.disable_utp = true;
    sets.disable_upnp = true;
    sets.enable_lpd = false;
    sets.enable_bonjour = false;
    sets.enable_dlna = false;
    sets.retrackers_mode = 2; // remove trackers for isolated offline test
    store.set_btsets(sets);

    let cfg = ServerConfig {
        path: dir.0.clone(),
        port: "0".into(),
        ssl: false,
        ..Default::default()
    };
    let args = ExecArgs {
        path: dir.0.to_string_lossy().into_owned(),
        ..Default::default()
    };

    let backend = RealBackend::start(cfg.clone(), store.clone(), args)
        .await
        .unwrap();
    let state = AppState::new(cfg, backend.clone());
    let app = build_router(state);

    // 1. GET /echo
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/echo").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(std::str::from_utf8(&body).unwrap(), VERSION);

    // 2. POST /settings get
    let (status, val) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/settings")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"action":"get"}"#))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(val["EnableVirtualDiscs"], true);
    assert_eq!(val["ShowRawDiscFiles"], false);

    // 3. Add a real .torrent file via RealBackend::add_torrent_file
    let torrent_bytes =
        build_single_file_torrent_bytes("sample.mkv", &vec![0xAAu8; 64 * 1024], 16 * 1024, None);
    let torrent_path = dir.0.join("sample.torrent");
    std::fs::write(&torrent_path, &torrent_bytes).unwrap();
    backend.add_torrent_file(&torrent_path).await.unwrap();

    // 4. POST /torrents list (0ms)
    let (status, list) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/torrents")
                    .body(Body::from(r#"{"action":"list"}"#))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let arr = list.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    let hash = arr[0]["hash"].as_str().unwrap().to_string();
    assert!(arr[0].get("title").is_some());
    assert!(arr[0].get("category").is_some());
    assert!(arr[0].get("poster").is_some());

    // 5. POST /torrents get (waits up to 8s via status_wait)
    let (status, st) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/torrents")
                    .body(Body::from(format!(r#"{{"action":"get","hash":"{hash}"}}"#)))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(st["hash"], hash);

    // 6. POST /cache get
    let (status, cs) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/cache")
                    .body(Body::from(format!(r#"{{"action":"get","hash":"{hash}"}}"#)))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cs["Hash"], hash);

    // 7. POST /viewed set + list (timecode always emitted)
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/viewed")
                .body(Body::from(format!(
                    r#"{{"action":"set","hash":"{hash}","file_index":1,"timecode":42.25}}"#
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    let (status, vlist) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/viewed")
                    .body(Body::from(format!(r#"{{"action":"list","hash":"{hash}"}}"#)))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(vlist[0]["file_index"], 1);
    assert!(vlist[0].get("timecode").is_some());

    // 8. GET /ffp/status, /waf, /storage/settings, /tmdb/settings, /gst/settings
    for uri in [
        "/ffp/status",
        "/waf",
        "/storage/settings",
        "/tmdb/settings",
        "/gst/settings",
    ] {
        let (s, _) = read_json(
            app.clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "uri={uri}");
    }

    // 9. Clean shutdown
    backend.shutdown();
    store.close();
}

#[test]
fn test_real_disc_resolver_cache_and_invalidate() {
    let dir = TempDir::new("real_disc");
    let store = SettingsStore::init(&dir.0, false, false).unwrap();
    let resolver = RealDiscResolver::new(store.clone());

    let bt_cfg = BtConfig {
        disable_dht: true,
        disable_utp: true,
        enable_lpd: false,
        ..Default::default()
    };
    let bt = BtServer::with_in_memory_store(bt_cfg);
    resolver.attach_bt(&bt);

    let hash = "1111111111111111111111111111111111111111";
    assert!(resolver.cached_file_stats(hash, &[], false).is_none());
    resolver.invalidate(hash);
    assert!(resolver.get_plan(hash).is_none());
    store.close();
}
