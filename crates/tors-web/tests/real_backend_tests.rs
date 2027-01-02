//! Integration tests exercising the REAL production backend:
//! `SettingsStore` + `BtServer` + `RealDiscResolver` + `RealBackend` + Axum router.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
    let store = SettingsStore::init(&dir.0, false).unwrap();
    let mut sets = store.btsets();
    sets.disable_dht = true;
    sets.disable_utp = true;
    sets.disable_upnp = true;
    sets.retrackers_mode = 2; // remove trackers for isolated offline test
    store.set_btsets(sets).unwrap();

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

    // 8. GET /ffp/status, /storage/settings, /tmdb/settings
    for uri in [
        "/ffp/status",
        "/storage/settings",
        "/tmdb/settings",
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
    let store = SettingsStore::init(&dir.0, false).unwrap();
    let resolver = RealDiscResolver::new(store.clone());

    let bt_cfg = BtConfig {
        disable_dht: true,
        disable_utp: true,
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

async fn spawn_simple_seeder(
    info_hash: tors_bt::InfoHash,
    payload: Arc<Vec<u8>>,
    piece_len: usize,
    block_delay: Duration,
    cancel: tokio_util::sync::CancellationToken,
) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                res = listener.accept() => {
                    let Ok((mut s, _)) = res else { return };
                    let pl = Arc::clone(&payload);
                    let c = cancel.clone();
                    tokio::spawn(async move {
                        let mut hs = [0u8; 68];
                        if s.read_exact(&mut hs).await.is_err() { return; }
                        let mut out = [0u8; 68];
                        out[0] = 19;
                        out[1..20].copy_from_slice(b"BitTorrent protocol");
                        out[28..48].copy_from_slice(&info_hash.0);
                        out[48..68].copy_from_slice(b"-TSWEBT-000000000001");
                        let _ = s.write_all(&out).await;

                        // Full bitfield (msg_id = 5)
                        let pc = pl.len().div_ceil(piece_len);
                        let mut bf = vec![0u8; pc.div_ceil(8)];
                        for i in 0..pc { bf[i / 8] |= 1 << (7 - (i % 8)); }
                        let bf_len = (1 + bf.len()) as u32;
                        let _ = s.write_all(&bf_len.to_be_bytes()).await;
                        let _ = s.write_all(&[5u8]).await;
                        let _ = s.write_all(&bf).await;

                        // Unchoke (msg_id = 1)
                        let _ = s.write_all(&1u32.to_be_bytes()).await;
                        let _ = s.write_all(&[1u8]).await;
                        let _ = s.flush().await;

                        let mut fbuf = Vec::new();
                        loop {
                            let mut lb = [0u8; 4];
                            tokio::select! {
                                _ = c.cancelled() => return,
                                r = s.read_exact(&mut lb) => { if r.is_err() { return; } }
                            }
                            let len = u32::from_be_bytes(lb) as usize;
                            if len == 0 { continue; }
                            fbuf.resize(len, 0);
                            if s.read_exact(&mut fbuf).await.is_err() { return; }
                            if fbuf[0] == 6 && fbuf.len() == 13 {
                                let idx = u32::from_be_bytes(fbuf[1..5].try_into().unwrap());
                                let begin = u32::from_be_bytes(fbuf[5..9].try_into().unwrap());
                                let req_len = u32::from_be_bytes(fbuf[9..13].try_into().unwrap());
                                if !block_delay.is_zero() {
                                    tokio::time::sleep(block_delay).await;
                                }
                                let start = (idx as usize) * piece_len + (begin as usize);
                                let end = (start + req_len as usize).min(pl.len());
                                if start < end {
                                    let slice = &pl[start..end];
                                    let msg_len = (9 + slice.len()) as u32;
                                    let _ = s.write_all(&msg_len.to_be_bytes()).await;
                                    let _ = s.write_all(&[7u8]).await;
                                    let _ = s.write_all(&idx.to_be_bytes()).await;
                                    let _ = s.write_all(&begin.to_be_bytes()).await;
                                    let _ = s.write_all(slice).await;
                                    let _ = s.flush().await;
                                }
                            }
                        }
                    });
                }
            }
        }
    });
    addr
}

#[tokio::test]
async fn stream_preload_blocks_and_stat_returns_fresh_telemetry() {
    let cancel = tokio_util::sync::CancellationToken::new();
    let dir = TempDir::new("stream_preload");
    let store = SettingsStore::init(&dir.0, false).unwrap();
    let mut sets = store.btsets();
    sets.cache_size = 512 * 1024;
    sets.preload_cache = 100;
    sets.disable_dht = true;
    sets.disable_utp = true;
    sets.disable_upnp = true;
    sets.retrackers_mode = 2;
    store.set_btsets(sets).unwrap();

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
    let app = build_router(AppState::new(cfg, backend.clone()));

    let piece_len = 64 * 1024usize;
    let payload = Arc::new(vec![0x33u8; 512 * 1024]);
    let tbytes = build_single_file_torrent_bytes("lampa_movie.mkv", &payload, piece_len as u32, None);
    let spec = tors_bt::parse_from_bytes(&tbytes).unwrap();
    let hash = spec.info_hash.to_hex();
    let seeder = spawn_simple_seeder(
        spec.info_hash,
        Arc::clone(&payload),
        piece_len,
        Duration::from_millis(25),
        cancel.clone(),
    )
    .await;

    let tpath = dir.0.join("lampa_movie.torrent");
    std::fs::write(&tpath, &tbytes).unwrap();
    backend.add_torrent_file(&tpath).await.unwrap();
    backend.bt.get_torrent(&hash).unwrap().add_peers([seeder]);

    // Poll POST /torrents {"action":"get"} concurrently while /stream?...&preload&stat runs
    let saw_preload_stat = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&saw_preload_stat);
    let app_poll = app.clone();
    let hash_poll = hash.clone();
    let poll_cancel = cancel.clone();
    let poller = tokio::spawn(async move {
        while !poll_cancel.is_cancelled() {
            let (s, v) = read_json(
                app_poll
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri("/torrents")
                            .body(Body::from(format!(r#"{{"action":"get","hash":"{hash_poll}"}}"#)))
                            .unwrap(),
                    )
                    .await
                    .unwrap(),
            )
            .await;
            if s == StatusCode::OK && v["stat"] == 2 {
                flag.store(true, Ordering::SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });

    let t0 = std::time::Instant::now();
    let (status, st) = read_json(
        app.oneshot(
            Request::builder()
                .uri(format!("/stream/lampa_movie.mkv?link={hash}&index=1&preload&stat"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap(),
    )
    .await;
    let elapsed = t0.elapsed();
    cancel.cancel();
    let _ = poller.await;

    assert_eq!(status, StatusCode::OK);
    assert!(elapsed >= Duration::from_millis(400), "preload returned immediately: {elapsed:?}");
    assert!(saw_preload_stat.load(Ordering::SeqCst), "never observed stat==2 during preload");
    assert!(st["preloaded_bytes"].as_i64().unwrap_or(0) > 0, "fresh stat missing preloaded_bytes: {st}");
    assert!(st["preload_size"].as_i64().unwrap_or(0) > 0, "fresh stat missing preload_size: {st}");
    assert_eq!(st["stat"], 3, "should return to TorrentWorking after preload");

    backend.shutdown();
    store.close();
}

#[tokio::test]
async fn torrent_disconnect_timeout_closes_idle_stream_torrent() {
    let dir = TempDir::new("idle_timeout");
    let store = SettingsStore::init(&dir.0, false).unwrap();
    let mut sets = store.btsets();
    sets.torrent_disconnect_timeout = 2;
    sets.disable_dht = true;
    sets.disable_utp = true;
    sets.disable_upnp = true;
    sets.retrackers_mode = 2;
    store.set_btsets(sets).unwrap();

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
    let app = build_router(AppState::new(cfg, backend.clone()));

    let tbytes = build_single_file_torrent_bytes("idle.mkv", &vec![0x11u8; 32 * 1024], 16 * 1024, None);
    let spec = tors_bt::parse_from_bytes(&tbytes).unwrap();
    let hash = spec.info_hash.to_hex();
    let tpath = dir.0.join("idle.torrent");
    std::fs::write(&tpath, &tbytes).unwrap();
    backend.add_torrent_file(&tpath).await.unwrap();

    // Hit /stream?...&stat (which calls wait_got_info -> got_info_timeout -> TorrentWorking)
    let (status, st) = read_json(
        app.oneshot(
            Request::builder()
                .uri(format!("/stream/idle.mkv?link={hash}&stat"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(st["stat"], 3, "stream?stat must transition torrent to TorrentWorking");

    // Wait past TorrentDisconnectTimeout=2s + watchdog tick
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(
        backend.bt.cache_state(&hash).is_none(),
        "idle torrent cache should be evicted after TorrentDisconnectTimeout"
    );

    backend.shutdown();
    store.close();
}

#[tokio::test]
async fn virtual_disc_preload_sets_preload_stat_and_buffers_head_tail() {
    let cancel = tokio_util::sync::CancellationToken::new();
    let dir = TempDir::new("vdisc_preload");
    let store = SettingsStore::init(&dir.0, false).unwrap();
    let mut sets = store.btsets();
    sets.cache_size = 512 * 1024;
    sets.preload_cache = 100;
    sets.enable_virtual_discs = true;
    sets.show_raw_disc_files = false;
    sets.disable_dht = true;
    sets.disable_utp = true;
    sets.disable_upnp = true;
    sets.retrackers_mode = 2;
    store.set_btsets(sets).unwrap();

    // Build a minimal valid synthetic BDMV torrent (00001.m2ts with 192B packets synced on 0x47)
    let mut m2ts = vec![0u8; 192 * 2500]; // 480 KB
    for i in 0..2500 {
        m2ts[i * 192 + 4] = 0x47;
    }
    let piece_len = 64 * 1024usize;
    let payload = Arc::new(m2ts);
    let tbytes = build_single_file_torrent_bytes("00001.m2ts", &payload, piece_len as u32, None);
    let spec = tors_bt::parse_from_bytes(&tbytes).unwrap();
    let hash = spec.info_hash.to_hex();

    // Seed a valid DiscPlan directly into DiscCache pointing at `00001.m2ts`
    let plan = tors_disc::DiscPlan {
        version: tors_disc::CURRENT_SCHEMA_VERSION,
        info_hash: hash.clone(),
        kind: tors_disc::DiscKind::Bdmv,
        screen_pass: false,
        hidden_prefixes: Vec::new(),
        raw_hidden_count: 0,
        entries: vec![tors_disc::VirtualEntry {
            id: tors_disc::ID_BASE_BDMV + 1,
            path: "[BDMV] 00001 (1m).ts".to_string(),
            length: (2500 * 188) as i64,
            duration_ms: 60_000,
            duration_sec: 60.0,
            mode: tors_disc::StreamMode::TsRebase,
            source_ref: "00001.mpls".to_string(),
            title_hint: None,
            screen_pass: false,
            segs: vec![tors_disc::ClipSegment {
                extents: vec![tors_disc::ByteExtent {
                    file_path: "00001.m2ts".to_string(),
                    offset: 0,
                    length: payload.len() as u64,
                }],
                clip_start_byte: 0,
                clip_byte_len: payload.len() as u64,
                in_time_45k: 0,
                out_time_45k: 45_000 * 60,
                conn_condition: 0,
                timeline_start_90k: 0,
            }],
        }],
    };
    store
        .set_disc_cache(&hash, &tors_disc::serialize_disc_plan(&plan).unwrap())
        .unwrap();

    let seeder = spawn_simple_seeder(
        spec.info_hash,
        Arc::clone(&payload),
        piece_len,
        Duration::from_millis(20),
        cancel.clone(),
    )
    .await;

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
    let tpath = dir.0.join("bdmv.torrent");
    std::fs::write(&tpath, &tbytes).unwrap();
    backend.add_torrent_file(&tpath).await.unwrap();
    backend.bt.get_torrent(&hash).unwrap().add_peers([seeder]);

    let saw_preload = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&saw_preload);
    let bt_poll = Arc::clone(&backend.bt);
    let h_poll = hash.clone();
    let pc = cancel.clone();
    let poller = tokio::spawn(async move {
        while !pc.is_cancelled() {
            if let Some(t) = bt_poll.get_torrent(&h_poll)
                && t.stat() == tors_bt::TorrentStat::TorrentPreload
            {
                flag.store(true, Ordering::SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });

    use tors_web::WebBackend;
    backend.preload(&hash, tors_disc::ID_BASE_BDMV + 1).await.unwrap();
    cancel.cancel();
    let _ = poller.await;

    let st = backend.get_torrent(&hash).unwrap();
    assert!(saw_preload.load(Ordering::SeqCst), "virtual disc preload must enter TorrentPreload");
    assert!(st.preload_size > 0, "virtual disc preload must set preload_size");
    assert!(st.preloaded_bytes > 0, "virtual disc preload must buffer bytes");
    assert_eq!(st.stat, 3);

    backend.shutdown();
    store.close();
}

fn build_multi_file_torrent_bytes_local(
    name: &str,
    files: &[(&str, &[u8])],
    piece_length: u32,
) -> Vec<u8> {
    use sha1::{Digest, Sha1};

    let mut concat = Vec::new();
    for (_, data) in files {
        concat.extend_from_slice(data);
    }
    let mut pieces = Vec::new();
    for chunk in concat.chunks(piece_length as usize) {
        pieces.extend_from_slice(&Sha1::digest(chunk));
    }

    let mut info = Vec::new();
    info.push(b'd');
    info.extend_from_slice(b"5:filesl");
    for (path, data) in files {
        info.push(b'd');
        info.extend_from_slice(format!("6:lengthi{}e", data.len()).as_bytes());
        info.extend_from_slice(b"4:pathl");
        for seg in path.split('/') {
            info.extend_from_slice(format!("{}:{seg}", seg.len()).as_bytes());
        }
        info.extend_from_slice(b"ee");
    }
    info.push(b'e');
    info.extend_from_slice(format!("4:name{}:{name}", name.len()).as_bytes());
    info.extend_from_slice(format!("12:piece lengthi{piece_length}e").as_bytes());
    info.extend_from_slice(format!("6:pieces{}:", pieces.len()).as_bytes());
    info.extend_from_slice(&pieces);
    info.push(b'e');

    let mut torrent = Vec::new();
    torrent.extend_from_slice(b"d4:info");
    torrent.extend_from_slice(&info);
    torrent.push(b'e');
    torrent
}

#[tokio::test]
async fn test_http_next_episode_prefetch_instant_switch() {
    let piece_len = 64 * 1024;
    let ep1 = vec![0x11u8; piece_len * 8];
    let ep2 = (0..piece_len * 6).map(|i| ((i * 29 + 7) & 0xFF) as u8).collect::<Vec<_>>();
    let mut full_payload = Vec::new();
    full_payload.extend_from_slice(&ep1);
    full_payload.extend_from_slice(&ep2);
    let full_payload = Arc::new(full_payload);

    let tbytes = build_multi_file_torrent_bytes_local(
        "Show",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = tors_bt::parse_from_bytes(&tbytes).unwrap();
    let hash = spec.info_hash.to_hex();

    let cancel = tokio_util::sync::CancellationToken::new();
    let seeder_addr = spawn_simple_seeder(
        spec.info_hash,
        Arc::clone(&full_payload),
        piece_len,
        Duration::ZERO,
        cancel.clone(),
    )
    .await;

    let dir = TempDir::new("http_next_ep");
    let store = SettingsStore::init(&dir.0, false).unwrap();
    let mut sets = store.btsets();
    sets.cache_size = 8 * 1024 * 1024;
    sets.preload_cache = 25;
    sets.disable_dht = true;
    sets.disable_utp = true;
    sets.disable_upnp = true;
    sets.retrackers_mode = 2;
    store.set_btsets(sets).unwrap();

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

    let tpath = dir.0.join("show.torrent");
    std::fs::write(&tpath, &tbytes).unwrap();
    backend.add_torrent_file(&tpath).await.unwrap();
    let torr = backend.bt.get_torrent(&hash).unwrap();
    torr.add_peers([seeder_addr]);

    // Stream Ep01 (index=1) and keep response open past 85% so watchdog sees foreground reader.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/stream/Ep01.mkv?link={hash}&index=1&play"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body();
    let target_read = (ep1.len() * 90) / 100;
    let mut read_total = 0usize;
    while read_total < target_read {
        let frame = body.frame().await.unwrap().unwrap();
        if let Ok(data) = frame.into_data() {
            read_total += data.len();
        }
    }

    // Wait for automatic next-episode prefetch of Ep02 (file_id=2) to complete while Ep01 is open.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if torr.prefetch_target_file_id() == Some(2) {
            let cs = torr.cache_state().unwrap();
            let ep2_start_piece = (ep1.len() / piece_len) as i32;
            let ep2_end_piece = ((full_payload.len() - 1) / piece_len) as i32;
            let all_ep2_done = (ep2_start_piece..=ep2_end_piece)
                .all(|pid| cs.pieces.get(&pid).is_some_and(|p| p.completed));
            if all_ep2_done {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for HTTP next-episode prefetch of Ep02"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Check cache bound stays near CacheSize during rolling prefetch.
    let cs = torr.cache_state().unwrap();
    assert!(
        cs.filled <= (8 * 1024 * 1024) + (2 * piece_len as i64),
        "HTTP rolling prefetch exceeded CacheSize: filled={}",
        cs.filled
    );

    drop(body);

    // Switch to Ep02: preload must be instant (< 250ms) and Range 206 (head + forward skip) exact.
    let t0 = tokio::time::Instant::now();
    let preload_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/stream/Ep02.mkv?link={hash}&index=2&preload"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let preload_elapsed = t0.elapsed();
    assert_eq!(preload_resp.status(), StatusCode::OK);
    assert!(
        preload_elapsed < Duration::from_millis(250),
        "Ep02 preload was not instant: {preload_elapsed:?}"
    );

    let r_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/stream/Ep02.mkv?link={hash}&index=2&play"))
                .header(header::RANGE, "bytes=0-4095")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_resp.status(), StatusCode::PARTIAL_CONTENT);
    let r_bytes = r_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&r_bytes[..], &ep2[..4096]);

    // Forward skip ("skip intro") inside prefetched Ep02 must also be instant.
    let skip_start = piece_len * 2;
    let skip_end = skip_start + 4095;
    let t1 = tokio::time::Instant::now();
    let s_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/stream/Ep02.mkv?link={hash}&index=2&play"))
                .header(header::RANGE, format!("bytes={skip_start}-{skip_end}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(s_resp.status(), StatusCode::PARTIAL_CONTENT);
    let s_bytes = s_resp.into_body().collect().await.unwrap().to_bytes();
    assert!(t1.elapsed() < Duration::from_millis(250));
    assert_eq!(&s_bytes[..], &ep2[skip_start..=skip_end]);

    cancel.cancel();
    backend.shutdown();
    store.close();
}

#[tokio::test]
async fn test_rem_torrent_cascades_viewed_and_list_preserves_lampa_file_stats() {
    let dir = TempDir::new("cascade_and_lampa");
    let store = SettingsStore::init(&dir.0, false).unwrap();
    let mut sets = store.btsets();
    sets.disable_dht = true;
    sets.disable_utp = true;
    sets.retrackers_mode = 2;
    store.set_btsets(sets).unwrap();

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
    let app = build_router(AppState::new(cfg, backend.clone()));

    let tbytes =
        build_single_file_torrent_bytes("LampaFilm.mkv", &vec![0x55u8; 32 * 1024], 16 * 1024, None);
    let tpath = dir.0.join("lampa.torrent");
    std::fs::write(&tpath, &tbytes).unwrap();
    backend.add_torrent_file(&tpath).await.unwrap();

    let (_, list) = read_json(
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
    let hash = list[0]["hash"].as_str().unwrap().to_string();

    // Overwrite `data` with LAMPA TMDB JSON (no TorrServer.Files) and drop from memory.
    let lampa_data = r#"{"lampa":true,"movie":{"id":12345,"title":"Lampa Film"}}"#;
    let set_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/torrents")
                .body(Body::from(
                    json!({
                        "action": "set",
                        "hash": hash,
                        "title": "Lampa Film",
                        "data": lampa_data
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(set_resp.status(), StatusCode::OK);

    let drop_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/torrents")
                .body(Body::from(format!(r#"{{"action":"drop","hash":"{hash}"}}"#)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(drop_resp.status(), StatusCode::OK);

    // Listing while torrent is DB-only (stat == 5) must preserve `name` and `file_stats`!
    let (status, list_db) = read_json(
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
    assert_eq!(list_db[0]["stat"], 5);
    assert_eq!(list_db[0]["name"], "LampaFilm.mkv");
    let fstats = list_db[0]["file_stats"].as_array().unwrap();
    assert_eq!(fstats.len(), 1);
    assert_eq!(fstats[0]["path"], "LampaFilm.mkv");

    // Mark viewed, then delete torrent -> Viewed MUST be auto-deleted!
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/viewed")
                .body(Body::from(format!(
                    r#"{{"action":"set","hash":"{hash}","file_index":1,"timecode":0}}"#
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    let (_, v_before) = read_json(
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
    assert_eq!(v_before.as_array().unwrap().len(), 1);

    let rem_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/torrents")
                .body(Body::from(format!(r#"{{"action":"rem","hash":"{hash}"}}"#)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rem_resp.status(), StatusCode::OK);

    let (_, v_after) = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/viewed")
                    .body(Body::from(r#"{"action":"list"}"#))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert!(
        v_after.as_array().unwrap().is_empty(),
        "POST /torrents rem MUST automatically remove Viewed entries"
    );

    backend.shutdown();
    store.close();
}
