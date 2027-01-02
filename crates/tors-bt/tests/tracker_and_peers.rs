//! Regression tests for tracker protocol hygiene, retracker activation on all paths,
//! non-zero `left` before metadata arrives, fast retry with `event=started`, gzip decoding,
//! UDP announce retry/error handling, and `TrackersManager` redirects.

use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use flate2::Compression;
use flate2::write::GzEncoder;
use librqbit_buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use librqbit_peer_protocol::extended::handshake::ExtendedHandshake;
use librqbit_peer_protocol::extended::ut_metadata::{UtMetadata, UtMetadataData};
use librqbit_peer_protocol::extended::{ExtendedMessage, PeerExtendedMessageIds};
use librqbit_peer_protocol::{Handshake, MAX_MSG_LEN, Message};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use tors_bt::{
    AnnounceEvent, AnnounceParams, BLOCK_SIZE, BtConfig, BtServer, InMemoryTorrentStore, InfoHash,
    ProxyConfig, ProxyMode, TorrentStore, TrackerClient, TrackersManager,
    build_single_file_torrent_bytes, parse_from_bytes, parse_magnet,
};

fn compact_peer_bencode(peer: SocketAddr) -> Vec<u8> {
    let mut compact = Vec::with_capacity(6);
    if let SocketAddr::V4(v4) = peer {
        compact.extend_from_slice(&v4.ip().octets());
        compact.extend_from_slice(&v4.port().to_be_bytes());
    }
    let mut out = Vec::new();
    out.extend_from_slice(b"d8:completei1e10:incompletei1e8:intervali60e5:peers6:");
    out.extend_from_slice(&compact);
    out.push(b'e');
    out
}

async fn read_http_request_line(stream: &mut TcpStream) -> String {
    let mut buf = Vec::with_capacity(1024);
    let mut byte = [0u8; 1];
    while buf.len() < 8192 {
        if stream.read(&mut byte).await.unwrap_or(0) == 0 {
            break;
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let text = String::from_utf8_lossy(&buf);
    text.lines().next().unwrap_or("").to_string()
}

fn query_param<'a>(request_line: &'a str, key: &str) -> Option<&'a str> {
    let target = request_line.split_whitespace().nth(1)?;
    let q = target.split_once('?')?.1;
    for part in q.split('&') {
        if let Some((k, v)) = part.split_once('=')
            && k == key
        {
            return Some(v);
        }
    }
    None
}

async fn spawn_metadata_only_seeder(
    info_hash: InfoHash,
    info_bytes: impl Into<Arc<[u8]>>,
    cancel: CancellationToken,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let info_bytes: Arc<[u8]> = info_bytes.into();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                res = listener.accept() => {
                    let Ok((mut stream, _)) = res else { return };
                    let ib = Arc::clone(&info_bytes);
                    let c = cancel.clone();
                    tokio::spawn(async move {
                        let mut hs_in = [0u8; 68];
                        if stream.read_exact(&mut hs_in).await.is_err() {
                            return;
                        }
                        let Ok((peer_hs, _)) = Handshake::deserialize(&hs_in) else {
                            return;
                        };
                        if peer_hs.info_hash.0 != info_hash.0 {
                            return;
                        }
                        let our_hs =
                            Handshake::new(info_hash.to_id20(), Id20::new(*b"-MDSEED-000000000001"));
                        let mut hs_out = [0u8; 68];
                        let _ = our_hs.serialize_unchecked_len(&mut hs_out);
                        if stream.write_all(&hs_out).await.is_err() {
                            return;
                        }

                        let mut out_buf = vec![0u8; MAX_MSG_LEN + 64];
                        let mut peer_ext_ids = PeerExtendedMessageIds::my();
                        let mut ehs = ExtendedHandshake::<ByteBuf<'_>>::new();
                        ehs.metadata_size = Some(ib.len() as u32);
                        if let Ok(sz) = Message::Extended(ExtendedMessage::Handshake(ehs))
                            .serialize(&mut out_buf, &|| peer_ext_ids)
                        {
                            let _ = stream.write_all(&out_buf[..sz]).await;
                            let _ = stream.flush().await;
                        }

                        let mut frame = Vec::new();
                        loop {
                            let mut len_b = [0u8; 4];
                            tokio::select! {
                                _ = c.cancelled() => return,
                                res = stream.read_exact(&mut len_b) => {
                                    if res.is_err() {
                                        return;
                                    }
                                }
                            }
                            let len = u32::from_be_bytes(len_b) as usize;
                            if len == 0 {
                                continue;
                            }
                            frame.resize(4 + len, 0);
                            frame[0..4].copy_from_slice(&len_b);
                            if stream.read_exact(&mut frame[4..4 + len]).await.is_err() {
                                return;
                            }
                            if let Ok((msg, _)) = Message::deserialize(&frame, &[]) {
                                match msg {
                                    Message::Extended(ExtendedMessage::Handshake(h)) => {
                                        peer_ext_ids = h.m;
                                    }
                                    Message::Extended(ExtendedMessage::UtMetadata(
                                        UtMetadata::Request(piece),
                                    )) => {
                                        let start = (piece as usize) * BLOCK_SIZE;
                                        if start < ib.len() {
                                            let end = (start + BLOCK_SIZE).min(ib.len());
                                            let data = UtMetadataData::from_bytes(
                                                piece,
                                                ib.len() as u32,
                                                ByteBuf(&ib[start..end]),
                                            );
                                            let reply = Message::Extended(
                                                ExtendedMessage::UtMetadata(UtMetadata::Data(data)),
                                            );
                                            if let Ok(sz) =
                                                reply.serialize(&mut out_buf, &|| peer_ext_ids)
                                            {
                                                let _ = stream.write_all(&out_buf[..sz]).await;
                                                let _ = stream.flush().await;
                                            }
                                        }
                                    }
                                    _ => {}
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
async fn retrackers_applied_on_all_activation_paths_without_polluting_db() {
    let tmp_dir = std::env::temp_dir().join(format!("tors_retracker_test_{}", rand::random::<u64>()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    std::fs::write(
        tmp_dir.join("trackers.txt"),
        "http://127.0.0.1:9/file-tracker\n# comment\n",
    )
    .unwrap();

    let payload = vec![0x42u8; 32_768];
    let tbytes = build_single_file_torrent_bytes("retracker.mkv", &payload, 16_384, None);
    let mut spec = parse_from_bytes(&tbytes).unwrap();
    spec.trackers = vec![vec!["http://127.0.0.1:9/orig".to_string()]];
    let ih = spec.info_hash;
    let hex_hash = ih.to_hex();

    let store = Arc::new(InMemoryTorrentStore::new());
    let cfg = BtConfig {
        retrackers_mode: 1, // add
        default_trackers: "http://127.0.0.1:9/def1\nhttp://127.0.0.1:9/def2\n".to_string(),
        data_path: tmp_dir.clone(),
        disable_dht: true,
        disable_utp: true,
        ..Default::default()
    };
    let server = BtServer::new(cfg.clone(), store.clone());
    server.connect().await.unwrap();

    // 1. add_torrent (mode 1: add)
    let t1 = server.add_torrent(spec.clone(), "Retracker Test", "", "", "").unwrap();
    let eff1 = t1.effective_trackers();
    assert_eq!(
        eff1,
        vec![
            "http://127.0.0.1:9/orig",
            "http://127.0.0.1:9/def1",
            "http://127.0.0.1:9/def2",
            "http://127.0.0.1:9/file-tracker",
        ]
    );
    server.save_torrent_to_db(&t1).await;
    // DB must keep ONLY original tracker (no duplicate/injected retrackers persisted).
    let saved = store.get_torrent(ih).unwrap();
    assert_eq!(saved.trackers, vec![vec!["http://127.0.0.1:9/orig".to_string()]]);

    // 2. Cold DB activation via get_torrent (mode 1)
    assert!(server.drop_torrent(&hex_hash));
    assert!(t1.is_closed());
    let t2 = server.get_torrent(&hex_hash).unwrap();
    assert_eq!(t2.effective_trackers(), eff1);

    // 3. Cold DB activation via get_or_activate_torrent (mode 1)
    assert!(server.drop_torrent(&hex_hash));
    let t3 = server.get_or_activate_torrent(&hex_hash).await.unwrap();
    assert_eq!(t3.effective_trackers(), eff1);

    // 4. Mode 3 (replace) on get_or_activate_torrent
    let mut cfg3 = cfg.clone();
    cfg3.retrackers_mode = 3;
    server.update_config(cfg3).await.unwrap();
    let t4 = server.get_or_activate_torrent(&hex_hash).await.unwrap();
    assert_eq!(
        t4.effective_trackers(),
        vec![
            "http://127.0.0.1:9/def1",
            "http://127.0.0.1:9/def2",
            "http://127.0.0.1:9/file-tracker",
        ]
    );

    // 5. Mode 2 (remove) on get_torrent (trackers.txt still appended)
    let mut cfg2 = cfg;
    cfg2.retrackers_mode = 2;
    server.update_config(cfg2).await.unwrap();
    let t5 = server.get_torrent(&hex_hash).unwrap();
    assert_eq!(t5.effective_trackers(), vec!["http://127.0.0.1:9/file-tracker"]);
    // DB record must still retain original tracker intact.
    assert_eq!(
        store.get_torrent(ih).unwrap().trackers,
        vec![vec!["http://127.0.0.1:9/orig".to_string()]]
    );

    server.disconnect();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn http_tracker_magnet_sends_nonzero_left_params_and_reannounces_on_metadata() {
    let cancel = CancellationToken::new();
    let payload = vec![0x55u8; 64 * 1024];
    let tbytes = build_single_file_torrent_bytes("magnet_left.mkv", &payload, 32 * 1024, None);
    let full_spec = parse_from_bytes(&tbytes).unwrap();
    let ih = full_spec.info_hash;
    let info_bytes = full_spec.info_bytes.unwrap();

    let seeder_addr = spawn_metadata_only_seeder(ih, info_bytes, cancel.clone()).await;
    let requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let reqs_bg = Arc::clone(&requests);
    let tr_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tr_addr = tr_listener.local_addr().unwrap();
    let body = compact_peer_bencode(seeder_addr);
    let c_tr = cancel.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = c_tr.cancelled() => return,
                res = tr_listener.accept() => {
                    let Ok((mut s, _)) = res else { return };
                    let reqs = Arc::clone(&reqs_bg);
                    let b = body.clone();
                    tokio::spawn(async move {
                        let line = read_http_request_line(&mut s).await;
                        reqs.lock().await.push(line);
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            b.len()
                        );
                        let _ = s.write_all(resp.as_bytes()).await;
                        let _ = s.write_all(&b).await;
                    });
                }
            }
        }
    });

    let cfg = BtConfig {
        retrackers_mode: 0,
        disable_dht: true,
        disable_utp: true,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let magnet = format!(
        "magnet:?xt=urn:btih:{}&dn=LeftTest&tr=http%3A%2F%2F{}%2Fannounce",
        ih.to_hex(),
        tr_addr
    );
    let spec = parse_magnet(&magnet).unwrap();
    let torr = server.add_torrent(spec, "LeftTest", "", "", "").unwrap();

    assert!(
        tokio::time::timeout(Duration::from_secs(10), torr.got_info())
            .await
            .unwrap()
    );

    // Wait briefly for the post-metadata re-announce (must NOT wait 60s interval).
    let deadline = Instant::now() + Duration::from_secs(5);
    while requests.lock().await.len() < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let captured = requests.lock().await.clone();
    assert!(
        captured.len() >= 2,
        "expected initial announce + immediate post-metadata re-announce, got: {captured:?}"
    );
    let first = &captured[0];
    assert_eq!(query_param(first, "left"), Some("16384"));
    assert_eq!(query_param(first, "compact"), Some("1"));
    assert_eq!(query_param(first, "no_peer_id"), Some("1"));
    assert_eq!(query_param(first, "supportcrypto"), Some("1"));
    assert_eq!(query_param(first, "event"), Some("started"));
    let key = query_param(first, "key").expect("missing key query param");
    assert_eq!(key.len(), 8);
    assert!(key.bytes().all(|b| b.is_ascii_hexdigit()));

    let second = &captured[1];
    let expected_len = payload.len().to_string();
    assert_eq!(query_param(second, "left"), Some(expected_len.as_str()));
    assert_eq!(query_param(second, "event"), None);
    assert_eq!(query_param(second, "key"), Some(key));

    server.disconnect();
    cancel.cancel();
}

#[tokio::test]
async fn http_tracker_decodes_gzip_and_reports_error_body() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hit = Arc::new(AtomicUsize::new(0));
    let hit2 = Arc::clone(&hit);
    let peer: SocketAddr = "127.0.0.1:54321".parse().unwrap();
    let raw_bencode = compact_peer_bencode(peer);

    tokio::spawn(async move {
        // 1st hit returns gzip 200; 2nd and 3rd return 503 (covering the 1x transient retry).
        for _ in 0..3 {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let _ = read_http_request_line(&mut s).await;
            let idx = hit2.fetch_add(1, Ordering::SeqCst);
            if idx == 0 {
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(&raw_bencode).unwrap();
                let gz = enc.finish().unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    gz.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.write_all(&gz).await;
            } else {
                let body = b"tracker overloaded";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.write_all(body).await;
            }
        }
    });

    let client = TrackerClient::new(None, false).unwrap();
    let params = AnnounceParams {
        info_hash: InfoHash([1u8; 20]),
        peer_id: *b"-qB4390-TESTPEER0001",
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: 16_384,
        event: AnnounceEvent::Started,
        numwant: 50,
    };
    let url = format!("http://{addr}/announce");
    let ok = client.announce(&url, &params).await.unwrap();
    assert_eq!(ok.peers, vec![peer]);

    let err = client.announce(&url, &params).await.unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("503"), "expected 503 in error: {msg}");
    assert!(
        msg.contains("tracker overloaded"),
        "expected error snippet in error: {msg}"
    );
}

#[tokio::test]
async fn http_tracker_preserves_started_event_and_retries_fast_on_failure() {
    let cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let events: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let events_bg = Arc::clone(&events);
    let ok_body = compact_peer_bencode("127.0.0.1:9".parse().unwrap());
    let c = cancel.clone();

    tokio::spawn(async move {
        let mut count = 0usize;
        loop {
            tokio::select! {
                _ = c.cancelled() => return,
                res = listener.accept() => {
                    let Ok((mut s, _)) = res else { return };
                    let line = read_http_request_line(&mut s).await;
                    let ev = query_param(&line, "event").map(ToOwned::to_owned);
                    events_bg.lock().await.push(ev);
                    count += 1;
                    if count == 1 {
                        let _ = s
                            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy")
                            .await;
                    } else {
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            ok_body.len()
                        );
                        let _ = s.write_all(resp.as_bytes()).await;
                        let _ = s.write_all(&ok_body).await;
                    }
                }
            }
        }
    });

    let cfg = BtConfig {
        retrackers_mode: 0,
        disable_dht: true,
        disable_utp: true,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2F{}%2Fannounce",
        InfoHash([0x22; 20]).to_hex(),
        addr
    );
    let _torr = server
        .add_torrent(parse_magnet(&magnet).unwrap(), "RetryTest", "", "", "")
        .unwrap();

    // First failure backoff is 5s (much faster than the old flat 60s).
    let deadline = Instant::now() + Duration::from_secs(9);
    while events.lock().await.len() < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let got = events.lock().await.clone();
    assert!(got.len() >= 2, "expected fast retry after 503, got: {got:?}");
    assert_eq!(got[0].as_deref(), Some("started"));
    assert_eq!(
        got[1].as_deref(),
        Some("started"),
        "event=started must be preserved until first successful announce"
    );

    server.disconnect();
    cancel.cancel();
}

#[tokio::test]
async fn udp_tracker_retries_lost_announce_and_fails_fast_on_error() {
    let params = AnnounceParams {
        info_hash: InfoHash([0x33; 20]),
        peer_id: *b"-qB4390-UDPPEER00001",
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: 16_384,
        event: AnnounceEvent::Started,
        numwant: 50,
    };
    let client = TrackerClient::new(None, false).unwrap();

    // Case 1: drop 1st announce datagram, answer 2nd -> must succeed.
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = sock.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = [0u8; 256];
        let mut announce_seen = 0u32;
        loop {
            let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                return;
            };
            if n < 16 {
                continue;
            }
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            let tx_id = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            if action == 0 {
                let mut reply = [0u8; 16];
                reply[0..4].copy_from_slice(&0u32.to_be_bytes());
                reply[4..8].copy_from_slice(&tx_id.to_be_bytes());
                reply[8..16].copy_from_slice(&0x0102_0304_0506_0708u64.to_be_bytes());
                let _ = sock.send_to(&reply, from).await;
            } else if action == 1 && n >= 98 {
                announce_seen += 1;
                if announce_seen == 1 {
                    continue; // simulate lost UDP reply
                }
                let mut reply = vec![0u8; 26];
                reply[0..4].copy_from_slice(&1u32.to_be_bytes());
                reply[4..8].copy_from_slice(&tx_id.to_be_bytes());
                reply[8..12].copy_from_slice(&60u32.to_be_bytes());
                reply[12..16].copy_from_slice(&2u32.to_be_bytes());
                reply[16..20].copy_from_slice(&5u32.to_be_bytes());
                reply[20..24].copy_from_slice(&[127, 0, 0, 1]);
                reply[24..26].copy_from_slice(&50000u16.to_be_bytes());
                let _ = sock.send_to(&reply, from).await;
                return;
            }
        }
    });

    let url = format!("udp://{addr}/announce");
    let resp = client.announce(&url, &params).await.unwrap();
    assert_eq!(resp.complete, 5);
    assert_eq!(resp.incomplete, 2);
    assert_eq!(resp.peers, vec!["127.0.0.1:50000".parse().unwrap()]);

    // Case 2: UDP_ACTION_ERROR on connect -> fail immediately with message.
    let err_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let err_addr = err_sock.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = [0u8; 128];
        if let Ok((n, from)) = err_sock.recv_from(&mut buf).await
            && n >= 16
        {
            let tx_id = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut reply = Vec::new();
            reply.extend_from_slice(&3u32.to_be_bytes());
            reply.extend_from_slice(&tx_id.to_be_bytes());
            reply.extend_from_slice(b"banned client");
            let _ = err_sock.send_to(&reply, from).await;
        }
    });

    let start = Instant::now();
    let err = client
        .announce(&format!("udp://{err_addr}/announce"), &params)
        .await
        .unwrap_err();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "UDP error should fail immediately, took {:?}",
        start.elapsed()
    );
    assert!(err.to_string().contains("banned client"));
}

#[tokio::test]
async fn trackers_manager_follows_http_redirects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let target_url = format!("http://{addr}/final.txt");
    let redir_url = format!("http://{addr}/redir.txt");

    tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let line = read_http_request_line(&mut s).await;
            if line.contains("/redir.txt") {
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = s.write_all(resp.as_bytes()).await;
            } else {
                let body = b"http://127.0.0.1:9/from-redirect\n";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.write_all(body).await;
            }
        }
    });

    let mgr = TrackersManager::with_mirrors_and_timeout(
        redir_url,
        Vec::new(),
        "http://127.0.0.1:9/local-fallback\n".to_string(),
        Duration::from_secs(3),
    );
    mgr.refresh_once().await;
    let defs = mgr.get_def_trackers();
    assert!(
        defs.iter().any(|u| u == "http://127.0.0.1:9/from-redirect"),
        "expected redirected trackerslist entry, got: {defs:?}"
    );
}

#[tokio::test]
async fn http_tracker_retries_once_on_502_and_closed_socket() {
    let peer: SocketAddr = "127.0.0.1:51234".parse().unwrap();
    let ok_body = compact_peer_bencode(peer);

    // 1. 502 Bad Gateway once -> retry -> 200 OK
    let l502 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr502 = l502.local_addr().unwrap();
    let body502 = ok_body.clone();
    let hits502 = Arc::new(AtomicUsize::new(0));
    let hits502_bg = Arc::clone(&hits502);
    tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((mut s, _)) = l502.accept().await else {
                return;
            };
            let _ = read_http_request_line(&mut s).await;
            let idx = hits502_bg.fetch_add(1, Ordering::SeqCst);
            if idx == 0 {
                let _ = s
                    .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 7\r\nConnection: close\r\n\r\ngateway")
                    .await;
            } else {
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body502.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.write_all(&body502).await;
            }
        }
    });

    let client = TrackerClient::new(None, false).unwrap();
    let params = AnnounceParams {
        info_hash: InfoHash([0x44; 20]),
        peer_id: *b"-qB4390-RETRY5020001",
        port: 6881,
        uploaded: 0,
        downloaded: 0,
        left: 16_384,
        event: AnnounceEvent::Started,
        numwant: 50,
    };
    let resp502 = client
        .announce(&format!("http://{addr502}/announce"), &params)
        .await
        .unwrap();
    assert_eq!(resp502.peers, vec![peer]);
    assert_eq!(hits502.load(Ordering::SeqCst), 2);

    // 2. Abrupt EOF (closed socket) once -> retry -> 200 OK
    let leof = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addreof = leof.local_addr().unwrap();
    let hits_eof = Arc::new(AtomicUsize::new(0));
    let hits_eof_bg = Arc::clone(&hits_eof);
    tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((mut s, _)) = leof.accept().await else {
                return;
            };
            let _ = read_http_request_line(&mut s).await;
            let idx = hits_eof_bg.fetch_add(1, Ordering::SeqCst);
            if idx == 0 {
                // Close immediately without sending HTTP response
                drop(s);
            } else {
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    ok_body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.write_all(&ok_body).await;
            }
        }
    });

    let resp_eof = client
        .announce(&format!("http://{addreof}/announce"), &params)
        .await
        .unwrap();
    assert_eq!(resp_eof.peers, vec![peer]);
    assert_eq!(hits_eof.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn proxied_tracker_client_caps_concurrency_and_sets_connection_close() {
    let peer: SocketAddr = "127.0.0.1:52345".parse().unwrap();
    let ok_body = compact_peer_bencode(peer);

    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let inflight = Arc::new(AtomicUsize::new(0));
    let max_inflight = Arc::new(AtomicUsize::new(0));
    let missing_conn_close = Arc::new(AtomicUsize::new(0));
    let total_reqs = Arc::new(AtomicUsize::new(0));

    let inf_bg = Arc::clone(&inflight);
    let max_bg = Arc::clone(&max_inflight);
    let miss_bg = Arc::clone(&missing_conn_close);
    let tot_bg = Arc::clone(&total_reqs);
    let cancel = CancellationToken::new();
    let c = cancel.clone();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = c.cancelled() => return,
                res = proxy_listener.accept() => {
                    let Ok((mut s, _)) = res else { return };
                    let inf = Arc::clone(&inf_bg);
                    let max_i = Arc::clone(&max_bg);
                    let miss = Arc::clone(&miss_bg);
                    let tot = Arc::clone(&tot_bg);
                    let body = ok_body.clone();
                    tokio::spawn(async move {
                        let cur = inf.fetch_add(1, Ordering::SeqCst) + 1;
                        let mut prev = max_i.load(Ordering::SeqCst);
                        while cur > prev {
                            match max_i.compare_exchange_weak(
                                prev,
                                cur,
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            ) {
                                Ok(_) => break,
                                Err(p) => prev = p,
                            }
                        }

                        let mut buf = Vec::with_capacity(1024);
                        let mut b = [0u8; 1];
                        while buf.len() < 8192 {
                            if s.read(&mut b).await.unwrap_or(0) == 0 {
                                break;
                            }
                            buf.push(b[0]);
                            if buf.ends_with(b"\r\n\r\n") {
                                break;
                            }
                        }
                        let headers = String::from_utf8_lossy(&buf).to_ascii_lowercase();
                        let has_conn_close = headers.lines().any(|l| {
                            l.starts_with("connection:") && l.contains("close")
                        });
                        if !has_conn_close {
                            miss.fetch_add(1, Ordering::SeqCst);
                        }
                        tot.fetch_add(1, Ordering::SeqCst);

                        tokio::time::sleep(Duration::from_millis(60)).await;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = s.write_all(resp.as_bytes()).await;
                        let _ = s.write_all(&body).await;
                        inf.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            }
        }
    });

    let pcfg = ProxyConfig::parse(&format!("http://{proxy_addr}"), ProxyMode::Tracker).unwrap();
    let client = Arc::new(TrackerClient::new(Some(&pcfg), false).unwrap());
    assert!(client.is_proxied());

    let mut handles = Vec::new();
    for i in 0..24u8 {
        let cl = Arc::clone(&client);
        handles.push(tokio::spawn(async move {
            let params = AnnounceParams {
                info_hash: InfoHash([i; 20]),
                peer_id: *b"-qB4390-PROXYCAP0001",
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 16_384,
                event: AnnounceEvent::Started,
                numwant: 50,
            };
            cl.announce(&format!("http://tracker{i}.example/announce"), &params)
                .await
                .unwrap()
        }));
    }

    for h in handles {
        let r = h.await.unwrap();
        assert_eq!(r.peers, vec![peer]);
    }
    cancel.cancel();

    assert_eq!(total_reqs.load(Ordering::SeqCst), 24);
    assert_eq!(
        missing_conn_close.load(Ordering::SeqCst),
        0,
        "every proxied HTTP tracker request must send Connection: close"
    );
    let peak = max_inflight.load(Ordering::SeqCst);
    assert!(
        peak <= 12,
        "expected proxied HTTP tracker concurrency <= 12, observed peak {peak}"
    );
}

#[tokio::test]
async fn udp_tracker_reuses_single_local_port_across_concurrent_announces() {
    use std::collections::HashSet;

    async fn spawn_mock_udp_tracker(
        peer_port: u16,
        seen: Arc<Mutex<HashSet<SocketAddr>>>,
        cancel: CancellationToken,
    ) -> SocketAddr {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = sock.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = [0u8; 256];
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    res = sock.recv_from(&mut buf) => {
                        let Ok((n, from)) = res else { return };
                        seen.lock().await.insert(from);
                        if n < 16 { continue; }
                        let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
                        let tx_id = u32::from_be_bytes(buf[12..16].try_into().unwrap());
                        if action == 0 {
                            let mut reply = [0u8; 16];
                            reply[0..4].copy_from_slice(&0u32.to_be_bytes());
                            reply[4..8].copy_from_slice(&tx_id.to_be_bytes());
                            reply[8..16].copy_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
                            let _ = sock.send_to(&reply, from).await;
                        } else if action == 1 && n >= 98 {
                            let mut reply = vec![0u8; 26];
                            reply[0..4].copy_from_slice(&1u32.to_be_bytes());
                            reply[4..8].copy_from_slice(&tx_id.to_be_bytes());
                            reply[8..12].copy_from_slice(&60u32.to_be_bytes());
                            reply[12..16].copy_from_slice(&1u32.to_be_bytes());
                            reply[16..20].copy_from_slice(&3u32.to_be_bytes());
                            reply[20..24].copy_from_slice(&[127, 0, 0, 1]);
                            reply[24..26].copy_from_slice(&peer_port.to_be_bytes());
                            let _ = sock.send_to(&reply, from).await;
                        }
                    }
                }
            }
        });
        addr
    }

    let cancel = CancellationToken::new();
    let seen: Arc<Mutex<HashSet<SocketAddr>>> = Arc::new(Mutex::new(HashSet::new()));
    let tr1 = spawn_mock_udp_tracker(51001, Arc::clone(&seen), cancel.clone()).await;
    let tr2 = spawn_mock_udp_tracker(51002, Arc::clone(&seen), cancel.clone()).await;

    let client = Arc::new(TrackerClient::new(None, false).unwrap());
    let mut handles = Vec::new();
    for i in 0..8u8 {
        let cl = Arc::clone(&client);
        let target = if i % 2 == 0 { tr1 } else { tr2 };
        let expected_port = if i % 2 == 0 { 51001 } else { 51002 };
        handles.push(tokio::spawn(async move {
            let params = AnnounceParams {
                info_hash: InfoHash([i; 20]),
                peer_id: *b"-qB4390-UDPMUX000001",
                port: 6881,
                uploaded: 0,
                downloaded: 0,
                left: 16_384,
                event: AnnounceEvent::Started,
                numwant: 50,
            };
            let resp = cl
                .announce(&format!("udp://{target}/announce"), &params)
                .await
                .unwrap();
            assert_eq!(
                resp.peers,
                vec![format!("127.0.0.1:{expected_port}").parse().unwrap()]
            );
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    cancel.cancel();

    let sources = seen.lock().await;
    assert_eq!(
        sources.len(),
        1,
        "all UDP tracker announces must share one local ephemeral port, observed: {sources:?}"
    );
}
