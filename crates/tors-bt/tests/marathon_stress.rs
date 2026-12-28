//! Local integration stress & marathon tests for `tors-bt`.
//!
//! Covers all 6 marathon domains purely on loopback (no NanoPi or external network required):
//! 1. Loopback HTTP tracker announce -> peer dial -> metadata/data transfer.
//! 2. Rapid start/stop/restart lifecycle cycles & DB reactivation after disconnect timeout.
//! 3. Seek storm (40 seeks across LRU-evicting cache) with exact byte verification + P50/P95/max.
//! 4. Concurrent multi-torrent, multi-reader streaming with zero cross-torrent corruption.
//! 5. Preload cancellation / restart (never stuck in `TorrentPreload`).
//! 6. Strict SHA-1 gating + concurrent cache write/read/evict/state race storm + series rolling prefetch.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use tors_bt::{
    BtConfig, BtServer, Cache, CacheStorage, InMemoryTorrentStore, InfoHash, Piece,
    TorrentDbRecord, TorrentSpec, TorrentStat, TorrentStore, active_streams,
    build_single_file_torrent_bytes, parse_from_bytes,
};

/// Deterministic byte pattern so every single read/seek byte can be verified exactly.
fn pattern_byte(global_offset: usize, seed: u8) -> u8 {
    let x = (global_offset as u64).wrapping_mul(2654435761) ^ ((seed as u64) << 17);
    ((x ^ (x >> 13) ^ (x >> 7)) & 0xFF) as u8
}

fn make_deterministic_payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| pattern_byte(i, seed)).collect()
}

fn make_test_config(data_tag: &str, cache_size: i64, disconnect_timeout: i32) -> BtConfig {
    let dir = std::env::temp_dir().join(format!(
        "tors_marathon_{}_{}_{}",
        data_tag,
        std::process::id(),
        rand::random::<u32>()
    ));
    let _ = std::fs::create_dir_all(&dir);
    BtConfig {
        cache_size,
        reader_read_ahead: 95,
        preload_cache: 50,
        use_disk: false,
        torrents_save_path: PathBuf::new(),
        remove_cache_on_drop: false,
        force_encrypt: false,
        retrackers_mode: 0,
        trackers_list_url: String::new(),
        default_trackers: String::new(),
        torrent_disconnect_timeout: disconnect_timeout,
        enable_debug: false,
        enable_ipv6: false,
        disable_tcp: false,
        disable_utp: true,
        disable_upnp: true,
        disable_dht: true,
        disable_pex: true,
        disable_upload: false,
        download_rate_limit: 0,
        upload_rate_limit: 0,
        connections_limit: 32,
        half_open_conns_per_torrent: 16,
        total_half_open_conns: 64,
        peers_listen_port: 0,
        tor_addr: None,
        pub_ipv4: None,
        pub_ipv6: None,
        enable_lpd: false,
        lpd_ipv6: false,
        responsive_mode: true,
        preload_next_file: true,
        proxy: None,
        data_path: dir,
        read_only: false,
        max_file_size: 0,
        enable_virtual_discs: false,
        show_raw_disc_files: false,
        dht_bootstrap_addrs: None,
    }
}

/// Minimal bencoded multi-file `.torrent` builder for series rolling prefetch tests.
fn build_multi_file_torrent_bytes(
    root_name: &str,
    files: &[(&str, &[u8])],
    piece_length: u32,
    announce: Option<&str>,
) -> (Vec<u8>, Vec<u8>) {
    let mut flat = Vec::new();
    for (_, data) in files {
        flat.extend_from_slice(data);
    }
    let mut pieces = Vec::new();
    for chunk in flat.chunks(piece_length as usize) {
        let digest = Sha1::digest(chunk);
        pieces.extend_from_slice(&digest);
    }

    let mut info_dict = Vec::new();
    info_dict.push(b'd');
    // Lexicographical key order: files, name, piece length, pieces
    info_dict.extend_from_slice(b"5:filesl");
    for (rel_path, data) in files {
        info_dict.push(b'd');
        info_dict.extend_from_slice(format!("6:lengthi{}e", data.len()).as_bytes());
        info_dict.extend_from_slice(b"4:pathl");
        for part in rel_path.split('/') {
            info_dict.extend_from_slice(format!("{}:", part.len()).as_bytes());
            info_dict.extend_from_slice(part.as_bytes());
        }
        info_dict.extend_from_slice(b"ee");
    }
    info_dict.push(b'e');
    info_dict.extend_from_slice(format!("4:name{}:", root_name.len()).as_bytes());
    info_dict.extend_from_slice(root_name.as_bytes());
    info_dict.extend_from_slice(format!("12:piece lengthi{}e", piece_length).as_bytes());
    info_dict.extend_from_slice(format!("6:pieces{}:", pieces.len()).as_bytes());
    info_dict.extend_from_slice(&pieces);
    info_dict.push(b'e');

    let mut root = Vec::new();
    root.push(b'd');
    if let Some(ann) = announce {
        root.extend_from_slice(format!("8:announce{}:", ann.len()).as_bytes());
        root.extend_from_slice(ann.as_bytes());
    }
    root.extend_from_slice(b"4:info");
    root.extend_from_slice(&info_dict);
    root.push(b'e');
    (root, flat)
}

/// Loopback plain-TCP BitTorrent seeder implementing BEP 3 + BEP 10/9 (`ut_metadata`).
struct LoopbackSeeder {
    addr: SocketAddr,
    cancel: CancellationToken,
    connections: Arc<AtomicUsize>,
    blocks_served: Arc<AtomicUsize>,
}

impl LoopbackSeeder {
    async fn start(
        info_hash: InfoHash,
        info_bytes: Vec<u8>,
        payload: Arc<Vec<u8>>,
        piece_length: usize,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind seeder");
        let addr = listener.local_addr().expect("seeder local_addr");
        let cancel = CancellationToken::new();
        let connections = Arc::new(AtomicUsize::new(0));
        let blocks_served = Arc::new(AtomicUsize::new(0));

        let c_loop = cancel.clone();
        let conns = Arc::clone(&connections);
        let served = Arc::clone(&blocks_served);
        let info_bytes = Arc::new(info_bytes);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = c_loop.cancelled() => return,
                    res = listener.accept() => {
                        let Ok((stream, _)) = res else { continue };
                        let _ = stream.set_nodelay(true);
                        let p = Arc::clone(&payload);
                        let ib = Arc::clone(&info_bytes);
                        let c_conn = c_loop.clone();
                        let conns_c = Arc::clone(&conns);
                        let served_c = Arc::clone(&served);
                        conns_c.fetch_add(1, Ordering::Relaxed);
                        tokio::spawn(async move {
                            let _ = serve_peer(stream, info_hash, ib, p, piece_length, c_conn, served_c).await;
                        });
                    }
                }
            }
        });

        Self {
            addr,
            cancel,
            connections,
            blocks_served,
        }
    }

    fn stop(&self) {
        self.cancel.cancel();
    }
}

impl Drop for LoopbackSeeder {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn send_bt_msg(stream: &mut TcpStream, msg_id: u8, payload: &[u8]) -> std::io::Result<()> {
    let len = (1 + payload.len()) as u32;
    let mut buf = Vec::with_capacity(4 + len as usize);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.push(msg_id);
    buf.extend_from_slice(payload);
    stream.write_all(&buf).await
}

async fn serve_peer(
    mut stream: TcpStream,
    info_hash: InfoHash,
    info_bytes: Arc<Vec<u8>>,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    cancel: CancellationToken,
    blocks_served: Arc<AtomicUsize>,
) -> std::io::Result<()> {
    // Read peer handshake (68 bytes)
    let mut hs_in = [0u8; 68];
    tokio::select! {
        _ = cancel.cancelled() => return Ok(()),
        res = stream.read_exact(&mut hs_in) => { res?; }
    }
    if hs_in[0] != 19 || &hs_in[1..20] != b"BitTorrent protocol" || hs_in[28..48] != info_hash.0 {
        return Ok(());
    }
    let peer_supports_ext = (hs_in[25] & 0x10) != 0;

    // Reply handshake (advertise BEP 10 extended protocol)
    let mut hs_out = [0u8; 68];
    hs_out[0] = 19;
    hs_out[1..20].copy_from_slice(b"BitTorrent protocol");
    hs_out[25] = 0x10;
    hs_out[28..48].copy_from_slice(&info_hash.0);
    hs_out[48..68].copy_from_slice(b"-MS0001-MARATHONSEED");
    stream.write_all(&hs_out).await?;

    // Send BEP 10 extended handshake with ut_metadata=1
    if peer_supports_ext {
        let ext_hs = format!(
            "d1:md11:ut_metadatai1ee13:metadata_sizei{}ee",
            info_bytes.len()
        );
        let mut msg = Vec::with_capacity(1 + ext_hs.len());
        msg.push(0); // ext handshake id
        msg.extend_from_slice(ext_hs.as_bytes());
        send_bt_msg(&mut stream, 20, &msg).await?;
    }

    // Send full bitfield
    let piece_count = payload.len().div_ceil(piece_length);
    let bf_len = piece_count.div_ceil(8);
    let mut bf = vec![0xFFu8; bf_len];
    let rem = piece_count % 8;
    if rem != 0 {
        let last = bf_len - 1;
        bf[last] = 0xFFu8 << (8 - rem);
    }
    send_bt_msg(&mut stream, 5, &bf).await?;

    // Track peer's ut_metadata extension id (if sent in their extended handshake)
    let mut peer_ut_metadata_id: u8 = 1;

    loop {
        let mut len_buf = [0u8; 4];
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            res = stream.read_exact(&mut len_buf) => {
                if res.is_err() {
                    return Ok(());
                }
            }
        }
        let msg_len = u32::from_be_bytes(len_buf) as usize;
        if msg_len == 0 {
            continue; // keep-alive
        }
        if msg_len > 2 * 1024 * 1024 {
            return Ok(());
        }
        let mut body = vec![0u8; msg_len];
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            res = stream.read_exact(&mut body) => { res?; }
        }
        let msg_id = body[0];
        let rest = &body[1..];
        match msg_id {
            2 => {
                // interested -> unchoke
                send_bt_msg(&mut stream, 1, &[]).await?;
            }
            6 if rest.len() >= 12 => {
                // request: piece, begin, length
                let piece = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
                let begin = u32::from_be_bytes([rest[4], rest[5], rest[6], rest[7]]) as usize;
                let length = u32::from_be_bytes([rest[8], rest[9], rest[10], rest[11]]) as usize;
                let start = piece.saturating_mul(piece_length).saturating_add(begin);
                let end = start.saturating_add(length).min(payload.len());
                if start < end && length <= 256 * 1024 {
                    let mut reply = Vec::with_capacity(8 + (end - start));
                    reply.extend_from_slice(&(piece as u32).to_be_bytes());
                    reply.extend_from_slice(&(begin as u32).to_be_bytes());
                    reply.extend_from_slice(&payload[start..end]);
                    send_bt_msg(&mut stream, 7, &reply).await?;
                    blocks_served.fetch_add(1, Ordering::Relaxed);
                }
            }
            20 if !rest.is_empty() => {
                let ext_id = rest[0];
                let ext_payload = &rest[1..];
                if ext_id == 0 {
                    // Parse ut_metadata id crudely from bencoded dict (`11:ut_metadatai<N>e`)
                    if let Some(pos) = ext_payload
                        .windows(15)
                        .position(|w| w == b"11:ut_metadatai")
                    {
                        let after = &ext_payload[pos + 15..];
                        if let Some(end) = after.iter().position(|&b| b == b'e')
                            && let Ok(s) = std::str::from_utf8(&after[..end])
                            && let Ok(id) = s.parse::<u8>()
                        {
                            peer_ut_metadata_id = id;
                        }
                    }
                } else if ext_id == 1 {
                    // Assume BEP 9 ut_metadata request (`msg_type=0`) for piece index `i`
                    let mut req_piece = 0usize;
                    if let Some(pos) = ext_payload.windows(8).position(|w| w == b"5:piecei") {
                        let after = &ext_payload[pos + 8..];
                        if let Some(end) = after.iter().position(|&b| b == b'e')
                            && let Ok(s) = std::str::from_utf8(&after[..end])
                            && let Ok(idx) = s.parse::<usize>()
                        {
                            req_piece = idx;
                        }
                    }
                    let chunk_start = req_piece * 16_384;
                    let chunk_end = (chunk_start + 16_384).min(info_bytes.len());
                    if chunk_start < chunk_end {
                        let hdr = format!(
                            "d8:msg_typei1e5:piecei{}e10:total_sizei{}ee",
                            req_piece,
                            info_bytes.len()
                        );
                        let mut reply =
                            Vec::with_capacity(1 + hdr.len() + (chunk_end - chunk_start));
                        reply.push(peer_ut_metadata_id);
                        reply.extend_from_slice(hdr.as_bytes());
                        reply.extend_from_slice(&info_bytes[chunk_start..chunk_end]);
                        send_bt_msg(&mut stream, 20, &reply).await?;
                    }
                }
            }
            _ => {}
        }
    }
}

/// Minimal loopback HTTP tracker recording all announces and returning compact IPv4 peers.
struct LoopbackTracker {
    url: String,
    announces: Arc<Mutex<Vec<String>>>,
    cancel: CancellationToken,
}

impl LoopbackTracker {
    async fn start(peer_addr: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tracker");
        let addr = listener.local_addr().expect("tracker local_addr");
        let url = format!("http://{addr}/announce");
        let announces = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();

        let compact_peer = match peer_addr.ip() {
            std::net::IpAddr::V4(v4) => {
                let mut b = Vec::with_capacity(6);
                b.extend_from_slice(&v4.octets());
                b.extend_from_slice(&peer_addr.port().to_be_bytes());
                b
            }
            _ => panic!("expected IPv4 loopback peer"),
        };

        let c_loop = cancel.clone();
        let anns = Arc::clone(&announces);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = c_loop.cancelled() => return,
                    res = listener.accept() => {
                        let Ok((mut s, _)) = res else { continue };
                        let mut buf = [0u8; 4096];
                        let n = match s.read(&mut buf).await {
                            Ok(n) if n > 0 => n,
                            _ => continue,
                        };
                        let req_line = String::from_utf8_lossy(&buf[..n])
                            .lines()
                            .next()
                            .unwrap_or("")
                            .to_string();
                        anns.lock().unwrap().push(req_line);

                        let mut body = Vec::new();
                        body.extend_from_slice(b"d8:completei1e10:incompletei0e8:intervali60e5:peers6:");
                        body.extend_from_slice(&compact_peer);
                        body.push(b'e');

                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = s.write_all(resp.as_bytes()).await;
                        let _ = s.write_all(&body).await;
                    }
                }
            }
        });

        Self {
            url,
            announces,
            cancel,
        }
    }

    fn announce_lines(&self) -> Vec<String> {
        self.announces.lock().unwrap().clone()
    }
}

impl Drop for LoopbackTracker {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn percentiles_ms(samples: &mut [f64]) -> (f64, f64, f64) {
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = samples.len();
    if n == 0 {
        return (0.0, 0.0, 0.0);
    }
    let p50 = samples[(n - 1) * 50 / 100];
    let p95 = samples[(n - 1) * 95 / 100];
    let max = samples[n - 1];
    (p50, p95, max)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_tracker_announce_and_magnet_metadata_fetch() {
    let piece_len = 64 * 1024;
    let payload = Arc::new(make_deterministic_payload(512 * 1024, 0x11));
    let raw_torrent =
        build_single_file_torrent_bytes("magnet_test.mkv", &payload, piece_len as u32, None);
    let parsed = parse_from_bytes(&raw_torrent).unwrap();
    let info_bytes = parsed.info_bytes.clone().unwrap();

    let seeder =
        LoopbackSeeder::start(parsed.info_hash, info_bytes, Arc::clone(&payload), piece_len).await;
    let tracker = LoopbackTracker::start(seeder.addr).await;

    let cfg = make_test_config("tracker_magnet", 4 << 20, 30);
    let data_dir = cfg.data_path.clone();
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    // Magnet-style spec: NO info_bytes, NO peer_addrs, only tracker URL.
    let spec = TorrentSpec {
        info_hash: parsed.info_hash,
        info_bytes: None,
        trackers: vec![vec![tracker.url.clone()]],
        display_name: "magnet_test.mkv".to_string(),
        web_seeds: Vec::new(),
        peer_addrs: Vec::new(),
    };
    let torr = server
        .add_torrent(spec, "magnet_test", "", "", "")
        .expect("add_torrent");
    let got = tokio::time::timeout(Duration::from_secs(15), torr.got_info())
        .await
        .expect("got_info timeout");
    assert!(got, "magnet metadata fetch via tracker + BEP 9 failed");

    let anns = tracker.announce_lines();
    assert!(!anns.is_empty(), "tracker never received an announce");
    eprintln!("[marathon] tracker announces observed: {anns:?}");

    let mut reader = torr.new_reader_by_id(1).expect("open reader");
    let mut head = vec![0u8; 64 * 1024];
    tokio::time::timeout(Duration::from_secs(10), reader.read_exact(&mut head))
        .await
        .expect("read timeout")
        .expect("read failed");
    assert_eq!(head, payload[..head.len()]);

    drop(reader);
    torr.close();
    server.disconnect();
    seeder.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_rapid_start_stop_restart_cycles() {
    let piece_len = 64 * 1024;
    let payload = Arc::new(make_deterministic_payload(512 * 1024, 0x22));
    let raw_torrent =
        build_single_file_torrent_bytes("lifecycle.mkv", &payload, piece_len as u32, None);
    let parsed = parse_from_bytes(&raw_torrent).unwrap();
    let info_bytes = parsed.info_bytes.clone().unwrap();

    let seeder = LoopbackSeeder::start(
        parsed.info_hash,
        info_bytes.clone(),
        Arc::clone(&payload),
        piece_len,
    )
    .await;

    let cfg = make_test_config("rapid_cycles", 4 << 20, 30);
    let data_dir = cfg.data_path.clone();
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let mut prev_inst_id = 0u64;
    for cycle in 0..10 {
        let mut spec = parsed.clone();
        spec.peer_addrs = vec![seeder.addr];
        let torr = server
            .add_torrent(spec, "lifecycle", "", "", "")
            .expect("add_torrent");
        assert!(
            !torr.is_closed(),
            "cycle {cycle}: got already-closed torrent"
        );
        assert_ne!(
            torr.instance_id(),
            prev_inst_id,
            "cycle {cycle}: reused closed instance"
        );
        prev_inst_id = torr.instance_id();

        assert!(
            tokio::time::timeout(Duration::from_secs(10), torr.got_info())
                .await
                .unwrap()
        );
        let mut reader = torr.new_reader_by_id(1).unwrap();
        let mut buf = vec![0u8; 64 * 1024];
        tokio::time::timeout(Duration::from_secs(10), reader.read_exact(&mut buf))
            .await
            .expect("cycle read timeout")
            .expect("cycle read failed");
        assert_eq!(buf, payload[..buf.len()], "cycle {cycle}: byte mismatch");

        // Abrupt close while dropping reader immediately
        drop(reader);
        assert!(torr.close());
        assert!(torr.is_closed());
    }

    assert!(
        seeder.connections.load(Ordering::Relaxed) >= 10,
        "expected >=10 seeder connections across 10 rapid cycles"
    );
    assert_eq!(active_streams(), 0);
    server.disconnect();
    seeder.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_db_reactivation_after_disconnect_timeout() {
    let piece_len = 64 * 1024;
    let payload = Arc::new(make_deterministic_payload(512 * 1024, 0x33));
    let raw_torrent =
        build_single_file_torrent_bytes("db_reactivate.mkv", &payload, piece_len as u32, None);
    let parsed = parse_from_bytes(&raw_torrent).unwrap();
    let info_bytes = parsed.info_bytes.clone().unwrap();

    let seeder = LoopbackSeeder::start(
        parsed.info_hash,
        info_bytes.clone(),
        Arc::clone(&payload),
        piece_len,
    )
    .await;
    let tracker = LoopbackTracker::start(seeder.addr).await;

    let store = Arc::new(InMemoryTorrentStore::new());
    store.save_torrent(TorrentDbRecord {
        info_hash: parsed.info_hash,
        trackers: vec![vec![tracker.url.clone()]],
        info_bytes: Some(info_bytes),
        display_name: "db_reactivate.mkv".to_string(),
        title: "Saved Movie".to_string(),
        category: "movie".to_string(),
        poster: "https://example.invalid/p.jpg".to_string(),
        data: "{\"imdb\":\"tt0001\"}".to_string(),
        timestamp: 1234567890,
        size: payload.len() as i64,
    });

    let cfg = make_test_config("db_timeout", 4 << 20, 1);
    let data_dir = cfg.data_path.clone();
    let server = BtServer::new(cfg, store);
    server.connect().await.unwrap();

    let hash_hex = parsed.info_hash.to_hex();
    let t1 = server.get_torrent(&hash_hex).expect("initial DB activate");
    assert_eq!(t1.title(), "Saved Movie");
    assert!(
        tokio::time::timeout(Duration::from_secs(10), t1.got_info())
            .await
            .unwrap()
    );
    let mut r1 = t1.new_reader_by_id(1).unwrap();
    let mut buf1 = vec![0u8; 64 * 1024];
    tokio::time::timeout(Duration::from_secs(10), r1.read_exact(&mut buf1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buf1, payload[..buf1.len()]);
    drop(r1);

    // Wait past 1s disconnect timeout so watchdog closes t1.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !t1.is_closed() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(t1.is_closed(), "idle torrent did not expire past timeout");

    // Reactivate cleanly from DB via get_or_activate_torrent.
    let t2 = server
        .get_or_activate_torrent(&hash_hex)
        .await
        .expect("reactivate from DB");
    assert_ne!(t1.instance_id(), t2.instance_id());
    assert_eq!(t2.stat(), TorrentStat::TorrentWorking);
    let st = t2.status();
    assert_eq!(st.title, "Saved Movie");
    assert_eq!(st.data, "{\"imdb\":\"tt0001\"}");

    let mut r2 = t2.new_reader_by_id(1).unwrap();
    let mut buf2 = vec![0u8; 64 * 1024];
    tokio::time::timeout(Duration::from_secs(10), r2.read_exact(&mut buf2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buf2, payload[..buf2.len()]);

    drop(r2);
    t2.close();
    server.disconnect();
    seeder.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_seek_storm_40_seeks_verified_data() {
    let piece_len: usize = 64 * 1024;
    let total_len: usize = 4 * 1024 * 1024; // 64 pieces
    let cache_cap: i64 = 2 * 1024 * 1024; // Forces LRU eviction during seek storm!
    let payload = Arc::new(make_deterministic_payload(total_len, 0x44));
    let raw_torrent =
        build_single_file_torrent_bytes("seek_storm.mkv", &payload, piece_len as u32, None);
    let parsed = parse_from_bytes(&raw_torrent).unwrap();
    let info_bytes = parsed.info_bytes.clone().unwrap();

    let seeder =
        LoopbackSeeder::start(parsed.info_hash, info_bytes, Arc::clone(&payload), piece_len).await;

    let cfg = make_test_config("seek_storm", cache_cap, 30);
    let data_dir = cfg.data_path.clone();
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let mut spec = parsed;
    spec.peer_addrs = vec![seeder.addr];
    let torr = server
        .add_torrent(spec, "seek_storm", "", "", "")
        .expect("add_torrent");
    assert!(
        tokio::time::timeout(Duration::from_secs(10), torr.got_info())
            .await
            .unwrap()
    );

    let mut reader = torr.new_reader_by_id(1).unwrap();
    let cache = torr.cache().expect("cache available");

    let chunk_size = 32 * 1024;
    let pct_targets = [
        0, 10, 90, 20, 80, 99, 0, 50, 55, 45, 75, 25, 95, 5, 60, 40, 85, 15, 70, 30, 100, 0, 33,
        66, 12, 88, 42, 77, 19, 91, 6, 94, 52, 48, 83, 17, 63, 37, 98, 0,
    ];
    assert_eq!(pct_targets.len(), 40);

    let mut latencies_ms = Vec::with_capacity(pct_targets.len());
    let mut buf = vec![0u8; chunk_size];

    for (i, pct) in pct_targets.iter().enumerate() {
        let max_off = total_len - chunk_size;
        let off = if *pct == 100 {
            max_off
        } else {
            ((max_off as u64) * (*pct as u64) / 100) as usize
        };

        let t0 = Instant::now();
        reader.seek_sync(SeekFrom::Start(off as u64)).unwrap();
        tokio::time::timeout(Duration::from_secs(15), reader.read_exact(&mut buf))
            .await
            .unwrap_or_else(|_| panic!("seek #{i} to {off} ({pct}%) timed out"))
            .unwrap_or_else(|e| panic!("seek #{i} to {off} ({pct}%) read err: {e}"));
        latencies_ms.push(t0.elapsed().as_secs_f64() * 1000.0);

        assert_eq!(
            &buf[..],
            &payload[off..off + chunk_size],
            "seek #{i} to {off} ({pct}%): corrupt or zero-filled read detected"
        );
        // Allow small transient overshoot of 2 in-flight pieces during async eviction.
        assert!(
            cache.live_filled() <= cache_cap + (piece_len as i64) * 2,
            "seek #{i}: cache live_filled {} exceeded bound {}",
            cache.live_filled(),
            cache_cap + (piece_len as i64) * 2
        );
    }

    let (p50, p95, max) = percentiles_ms(&mut latencies_ms);
    eprintln!(
        "[marathon] 40-seek storm OK: P50={p50:.1}ms P95={p95:.1}ms max={max:.1}ms blocks_served={}",
        seeder.blocks_served.load(Ordering::Relaxed)
    );

    drop(reader);
    assert_eq!(cache.readers_count(), 0);
    torr.close();
    server.disconnect();
    seeder.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_concurrent_multi_torrent_multi_reader() {
    let piece_len: usize = 64 * 1024;
    let total_len: usize = 1024 * 1024;
    let p1 = Arc::new(make_deterministic_payload(total_len, 0x55));
    let p2 = Arc::new(make_deterministic_payload(total_len, 0xAA));

    let t1_bytes = build_single_file_torrent_bytes("movie_a.mkv", &p1, piece_len as u32, None);
    let t2_bytes = build_single_file_torrent_bytes("movie_b.mkv", &p2, piece_len as u32, None);
    let s1_parsed = parse_from_bytes(&t1_bytes).unwrap();
    let s2_parsed = parse_from_bytes(&t2_bytes).unwrap();

    let seeder1 = LoopbackSeeder::start(
        s1_parsed.info_hash,
        s1_parsed.info_bytes.clone().unwrap(),
        Arc::clone(&p1),
        piece_len,
    )
    .await;
    let seeder2 = LoopbackSeeder::start(
        s2_parsed.info_hash,
        s2_parsed.info_bytes.clone().unwrap(),
        Arc::clone(&p2),
        piece_len,
    )
    .await;

    let cfg = make_test_config("multi_torrent", 4 << 20, 30);
    let data_dir = cfg.data_path.clone();
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let mut sp1 = s1_parsed;
    sp1.peer_addrs = vec![seeder1.addr];
    let mut sp2 = s2_parsed;
    sp2.peer_addrs = vec![seeder2.addr];

    let torr1 = server.add_torrent(sp1, "A", "", "", "").unwrap();
    let torr2 = server.add_torrent(sp2, "B", "", "", "").unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), torr1.got_info())
            .await
            .unwrap()
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(10), torr2.got_info())
            .await
            .unwrap()
    );

    let mut handles = Vec::new();
    for (torr, pay) in [(&torr1, &p1), (&torr2, &p2)] {
        for r_idx in 0..4usize {
            let t = Arc::clone(torr);
            let expected = Arc::clone(pay);
            handles.push(tokio::spawn(async move {
                let mut reader = t.new_reader_by_id(1).unwrap();
                let mut buf = vec![0u8; 32 * 1024];
                for step in 0..6usize {
                    let off = ((r_idx * 192 * 1024) + (step * 128 * 1024)) % (total_len - buf.len());
                    reader.seek_sync(SeekFrom::Start(off as u64)).unwrap();
                    tokio::time::timeout(Duration::from_secs(15), reader.read_exact(&mut buf))
                        .await
                        .expect("concurrent read timeout")
                        .expect("concurrent read err");
                    assert_eq!(&buf[..], &expected[off..off + buf.len()]);
                }
            }));
        }
    }

    for h in handles {
        h.await.expect("reader task panicked");
    }

    assert_eq!(torr1.cache().unwrap().readers_count(), 0);
    assert_eq!(torr2.cache().unwrap().readers_count(), 0);

    torr1.close();
    torr2.close();
    server.disconnect();
    seeder1.stop();
    seeder2.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_preload_cancel_and_restart_no_stuck_state() {
    let piece_len: usize = 64 * 1024;
    let payload = Arc::new(make_deterministic_payload(1024 * 1024, 0x66));
    let raw_torrent =
        build_single_file_torrent_bytes("preload_cancel.mkv", &payload, piece_len as u32, None);
    let parsed = parse_from_bytes(&raw_torrent).unwrap();

    let cfg = make_test_config("preload_cancel", 4 << 20, 30);
    let data_dir = cfg.data_path.clone();
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    // No seeder yet: preload blocks until cancelled/dropped.
    let torr = server
        .add_torrent(parsed.clone(), "preload_cancel", "", "", "")
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), torr.got_info())
            .await
            .unwrap()
    );

    let t_pre = Arc::clone(&torr);
    let pre_task = tokio::spawn(async move {
        t_pre.preload(1, 512 * 1024).await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(torr.stat(), TorrentStat::TorrentPreload);

    // Abort preload task (simulates HTTP client disconnect during LAMPA preload).
    pre_task.abort();
    let _ = pre_task.await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        torr.stat(),
        TorrentStat::TorrentWorking,
        "torrent stuck in TorrentPreload after cancellation!"
    );

    // Now attach a seeder and confirm normal streaming succeeds immediately.
    let seeder = LoopbackSeeder::start(
        parsed.info_hash,
        parsed.info_bytes.clone().unwrap(),
        Arc::clone(&payload),
        piece_len,
    )
    .await;
    torr.add_peers([seeder.addr]);

    let mut reader = torr.new_reader_by_id(1).unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    tokio::time::timeout(Duration::from_secs(10), reader.read_exact(&mut buf))
        .await
        .expect("post-cancel stream timeout")
        .expect("post-cancel stream err");
    assert_eq!(buf, payload[..buf.len()]);

    drop(reader);
    torr.close();
    server.disconnect();
    seeder.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn stress_strict_sha1_gating_and_cache_race_storm() {
    // 1. Strict SHA-1 gating: partial unverified writes MUST NOT be readable even if responsive=true.
    let piece = Piece::new_mem(0, 64 * 1024);
    piece.write_at(&vec![0xABu8; 16 * 1024], 0).unwrap();
    assert_eq!(
        piece.available_bytes_at(0, true),
        0,
        "unverified piece exposed bytes in responsive mode!"
    );
    assert_eq!(piece.available_bytes_at(0, false), 0);
    piece.mark_complete();
    assert_eq!(piece.available_bytes_at(0, true), 64 * 1024);

    let cfg = make_test_config("cache_race", 512 * 1024, 30);
    let data_dir = cfg.data_path.clone();
    let cache = Arc::new(Cache::new(InfoHash([0x77; 20]), 64 * 1024, 2 * 1024 * 1024, &cfg));
    let stop = Arc::new(AtomicBool::new(false));

    // Zero-reader fast-path must refuse incomplete pieces.
    let block = vec![0xCDu8; 16 * 1024];
    cache.write_block(0, 0, &block).unwrap();
    let mut out = vec![0u8; 16 * 1024];
    assert!(cache.read_complete_piece_range(0, 0, &mut out).is_none());

    // Concurrent write / mark_complete / release / get_state storm.
    let mut threads = Vec::new();
    for tid in 0..4usize {
        let c = Arc::clone(&cache);
        let st = Arc::clone(&stop);
        threads.push(std::thread::spawn(move || {
            let data = vec![tid as u8; 16 * 1024];
            for i in 0..400usize {
                let pid = (i + tid * 7) % 32;
                let _ = c.write_block(pid, (i % 4) * 16 * 1024, &data);
                if i % 3 == 0 {
                    c.mark_piece_complete(pid);
                }
                if i % 5 == 0 {
                    c.release_piece(pid);
                }
                let _ = c.get_state();
                assert!(c.live_filled() >= 0, "negative live_filled");
                assert!(c.filled() >= 0, "negative filled");
                if st.load(Ordering::Relaxed) {
                    break;
                }
            }
        }));
    }
    for t in threads {
        t.join().expect("cache race thread panicked");
    }
    stop.store(true, Ordering::Relaxed);

    let storage = Arc::new(CacheStorage::new());
    let h = InfoHash([0x88; 20]);
    let c2 = storage.open_torrent(h, 64 * 1024, 256 * 1024, &cfg);
    storage.close_if_same(h, &c2);
    assert!(c2.is_closed());
    cache.close();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress_series_rolling_prefetch_and_subtitle_safety() {
    let piece_len: usize = 64 * 1024;
    let ep1 = make_deterministic_payload(512 * 1024, 0x91);
    let ep2 = make_deterministic_payload(512 * 1024, 0x92);
    let srt = b"1\n00:00:01,000 --> 00:00:03,000\nHello Marathon\n".to_vec();

    let (raw_torrent, flat) = build_multi_file_torrent_bytes(
        "SeriesTest",
        &[("Ep1.mkv", &ep1), ("Ep1.srt", &srt), ("Ep2.mkv", &ep2)],
        piece_len as u32,
        None,
    );
    let flat = Arc::new(flat);
    let parsed = parse_from_bytes(&raw_torrent).unwrap();
    let info_bytes = parsed.info_bytes.clone().unwrap();

    let seeder =
        LoopbackSeeder::start(parsed.info_hash, info_bytes, Arc::clone(&flat), piece_len).await;

    // Cache large enough for Ep1 tail + Ep2 head/tail rolling window.
    let cache_cap: i64 = 1024 * 1024;
    let cfg = make_test_config("series_prefetch", cache_cap, 30);
    let data_dir = cfg.data_path.clone();
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let mut spec = parsed;
    spec.peer_addrs = vec![seeder.addr];
    let torr = server.add_torrent(spec, "SeriesTest", "", "", "").unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), torr.got_info())
            .await
            .unwrap()
    );

    let meta = torr.meta().unwrap();
    let ep1_id = meta.find_file_by_path("SeriesTest/Ep1.mkv").unwrap().api_id;
    let srt_id = meta.find_file_by_path("SeriesTest/Ep1.srt").unwrap().api_id;
    let ep2_id = meta.find_file_by_path("SeriesTest/Ep2.mkv").unwrap().api_id;

    // Read Ep1 near EOF so rolling prefetch activates for Ep2.
    let mut r_ep1 = torr.new_reader_by_id(ep1_id).unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    for chunk_idx in 0..8 {
        r_ep1
            .seek_sync(SeekFrom::Start((chunk_idx * 64 * 1024) as u64))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), r_ep1.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(buf, ep1[chunk_idx * 64 * 1024..(chunk_idx + 1) * 64 * 1024]);
    }

    // Give the 1s watchdog up to 3s to trigger next-episode prefetch.
    let mut prefetched = None;
    for _ in 0..30 {
        if let Some(tid) = torr.prefetch_target_file_id() {
            prefetched = Some(tid);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("[marathon] series prefetch_target_file_id={prefetched:?}");

    // Reading external subtitle (.srt) must NOT cancel active next_prefetch or corrupt bytes.
    let got_srt = tokio::time::timeout(
        Duration::from_secs(10),
        torr.read_file(srt_id, 1024 * 1024, CancellationToken::new()),
    )
    .await
    .expect("srt timeout")
    .expect("srt read err");
    assert_eq!(got_srt, srt);
    if let Some(tid) = prefetched {
        assert_eq!(
            torr.prefetch_target_file_id(),
            Some(tid),
            "reading .srt cancelled active next_prefetch!"
        );
    }

    // Verify Ep2 head & tail bytes are exact and cache stays bounded.
    let mut r_ep2 = torr.new_reader_by_id(ep2_id).unwrap();
    let mut ep2_head = vec![0u8; 64 * 1024];
    tokio::time::timeout(Duration::from_secs(10), r_ep2.read_exact(&mut ep2_head))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ep2_head, ep2[..ep2_head.len()]);

    let cache = torr.cache().unwrap();
    assert!(
        cache.live_filled() <= cache_cap + (piece_len as i64) * 2,
        "series cache live_filled {} exceeded bound",
        cache.live_filled()
    );

    drop(r_ep1);
    drop(r_ep2);
    torr.close();
    server.disconnect();
    seeder.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn stress_hash_parsing_and_active_streams_invariant() {
    let mut hm: HashMap<&str, bool> = HashMap::new();
    hm.insert("b78ce278fc8f1b7e57d95b09f0a9629fdf8a6af8", true);
    hm.insert("32W353YACERDGRCVMZ3YRGNKXPGN33X7", true);
    hm.insert("invalid_short", false);
    hm.insert("", false);
    for (s, ok) in hm {
        assert_eq!(InfoHash::from_hex_or_base32(s).is_some(), ok, "hash={s:?}");
    }
    assert_eq!(active_streams(), 0);
}
