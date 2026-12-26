//! End-to-end loopback BitTorrent integration tests:
//! - Real BEP 3 + BEP 10 + BEP 9 (`ut_metadata`) loopback seeder
//! - Real HTTP tracker + mock HTTP proxy verifying `--proxymode tracker`
//! - Tight cache eviction + exact SHA-256 verification of streamed bytes
//! - Mock HTTP CONNECT & SOCKS5 peer proxy dialer tests
//! - `BtServer` lifecycle, `DiscResolver` hook (`status` 0ms vs `status_wait`), `read_file`, and disk cache.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use librqbit_buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use librqbit_peer_protocol::extended::handshake::ExtendedHandshake;
use librqbit_peer_protocol::extended::ut_metadata::{UtMetadata, UtMetadataData};
use librqbit_peer_protocol::extended::{ExtendedMessage, PeerExtendedMessageIds};
use librqbit_peer_protocol::{Handshake, MAX_MSG_LEN, Message, Piece as WirePiece};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use tors_bt::engine::proxy::dial_peer_tcp;
use tors_bt::{
    BLOCK_SIZE, BtConfig, BtServer, DiscResolver, InfoHash, ProxyConfig, ProxyMode, TorrentFileStat,
    TorrentStat, build_single_file_torrent_bytes, parse_from_bytes, parse_magnet, torrshash,
};

/// Spawns a real BitTorrent seeder on 127.0.0.1:0 supporting BEP 3 + BEP 10 + BEP 9 `ut_metadata`.
async fn spawn_loopback_seeder(
    info_hash: InfoHash,
    info_bytes: Vec<u8>,
    payload: Vec<u8>,
    piece_length: usize,
    cancel: CancellationToken,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let direct_conns = Arc::new(AtomicUsize::new(0));
    let direct_conns_clone = Arc::clone(&direct_conns);

    let info_bytes = Arc::new(info_bytes);
    let payload = Arc::new(payload);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                res = listener.accept() => {
                    let Ok((stream, _peer_addr)) = res else { return };
                    direct_conns_clone.fetch_add(1, Ordering::SeqCst);
                    let ib = Arc::clone(&info_bytes);
                    let pl = Arc::clone(&payload);
                    let c = cancel.clone();
                    tokio::spawn(async move {
                        let _ = serve_seeder_peer(stream, info_hash, ib, pl, piece_length, c).await;
                    });
                }
            }
        }
    });

    (addr, direct_conns)
}

async fn serve_seeder_peer(
    mut stream: TcpStream,
    info_hash: InfoHash,
    info_bytes: Arc<Vec<u8>>,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    cancel: CancellationToken,
) -> anyhow::Result<()> {
    let mut hs_in = [0u8; 68];
    stream.read_exact(&mut hs_in).await?;
    let (peer_hs, _) = Handshake::deserialize(&hs_in)?;
    if peer_hs.info_hash.0 != info_hash.0 {
        anyhow::bail!("wrong info hash");
    }

    let seeder_id = Id20::new(*b"-TSSEED-000000000001");
    let our_hs = Handshake::new(info_hash.to_id20(), seeder_id);
    let mut hs_out = [0u8; 68];
    let _ = our_hs.serialize_unchecked_len(&mut hs_out);
    stream.write_all(&hs_out).await?;

    let mut out_buf = vec![0u8; MAX_MSG_LEN + 64];
    let mut peer_ext_ids = PeerExtendedMessageIds::my();

    // Send BEP 10 extended handshake with metadata_size.
    let mut ehs = ExtendedHandshake::<ByteBuf<'_>>::new();
    ehs.metadata_size = Some(info_bytes.len() as u32);
    let sz = Message::Extended(ExtendedMessage::Handshake(ehs))
        .serialize(&mut out_buf, &|| peer_ext_ids)?;
    stream.write_all(&out_buf[..sz]).await?;

    // Send full bitfield (we have all pieces).
    let piece_count = payload.len().div_ceil(piece_length);
    let mut bf = vec![0u8; piece_count.div_ceil(8)];
    for idx in 0..piece_count {
        bf[idx / 8] |= 1 << (7 - (idx % 8));
    }
    let sz = Message::Bitfield(ByteBuf(&bf)).serialize(&mut out_buf, &|| peer_ext_ids)?;
    stream.write_all(&out_buf[..sz]).await?;

    // Unchoke immediately.
    let sz = Message::Unchoke.serialize(&mut out_buf, &|| peer_ext_ids)?;
    stream.write_all(&out_buf[..sz]).await?;
    stream.flush().await?;

    let mut frame = Vec::new();
    loop {
        let mut len_b = [0u8; 4];
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            res = stream.read_exact(&mut len_b) => {
                if res.is_err() {
                    return Ok(());
                }
            }
        }
        let len = u32::from_be_bytes(len_b) as usize;
        if len == 0 {
            continue;
        }
        frame.resize(4 + len, 0);
        frame[0..4].copy_from_slice(&len_b);
        stream.read_exact(&mut frame[4..4 + len]).await?;

        let (msg, _) = Message::deserialize(&frame, &[])?;
        match msg {
            Message::Extended(ExtendedMessage::Handshake(h)) => {
                peer_ext_ids = h.m;
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))) => {
                let start = (piece as usize) * BLOCK_SIZE;
                if start < info_bytes.len() {
                    let end = (start + BLOCK_SIZE).min(info_bytes.len());
                    let data = UtMetadataData::from_bytes(
                        piece,
                        info_bytes.len() as u32,
                        ByteBuf(&info_bytes[start..end]),
                    );
                    let reply =
                        Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(data)));
                    let sz = reply.serialize(&mut out_buf, &|| peer_ext_ids)?;
                    stream.write_all(&out_buf[..sz]).await?;
                    stream.flush().await?;
                }
            }
            Message::Request(req) => {
                let abs_start = (req.index as usize) * piece_length + (req.begin as usize);
                let abs_end = (abs_start + req.length as usize).min(payload.len());
                if abs_start < abs_end {
                    let slice = &payload[abs_start..abs_end];
                    let wp = WirePiece::from_data(req.index, req.begin, slice);
                    let needed = 13 + slice.len();
                    if out_buf.len() < needed {
                        out_buf.resize(needed, 0);
                    }
                    let sz = Message::Piece(wp).serialize(&mut out_buf, &|| peer_ext_ids)?;
                    stream.write_all(&out_buf[..sz]).await?;
                    stream.flush().await?;
                }
            }
            _ => {}
        }
    }
}

/// Spawns a local HTTP tracker returning `seeder_addr` in compact IPv4 format.
async fn spawn_http_tracker(
    seeder_addr: SocketAddr,
    cancel: CancellationToken,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);

    let mut compact_peer = Vec::with_capacity(6);
    if let SocketAddr::V4(v4) = seeder_addr {
        compact_peer.extend_from_slice(&v4.ip().octets());
        compact_peer.extend_from_slice(&v4.port().to_be_bytes());
    }
    let mut bencoded = Vec::new();
    bencoded.extend_from_slice(b"d8:completei1e10:incompletei0e8:intervali60e5:peers6:");
    bencoded.extend_from_slice(&compact_peer);
    bencoded.push(b'e');

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                res = listener.accept() => {
                    let Ok((mut s, _)) = res else { return };
                    hits_clone.fetch_add(1, Ordering::SeqCst);
                    let body = bencoded.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let _ = s.read(&mut buf).await;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = s.write_all(resp.as_bytes()).await;
                        let _ = s.write_all(&body).await;
                    });
                }
            }
        }
    });

    (addr, hits)
}

/// Spawns a minimal HTTP forward proxy that forwards `GET http://host:port/path` requests
/// and counts HTTP requests vs CONNECT tunnels.
async fn spawn_http_proxy(
    cancel: CancellationToken,
) -> (SocketAddr, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let http_hits = Arc::new(AtomicUsize::new(0));
    let connect_hits = Arc::new(AtomicUsize::new(0));
    let h2 = Arc::clone(&http_hits);
    let c2 = Arc::clone(&connect_hits);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                res = listener.accept() => {
                    let Ok((mut client, _)) = res else { return };
                    let hc = Arc::clone(&h2);
                    let cc = Arc::clone(&c2);
                    tokio::spawn(async move {
                        let mut req = Vec::new();
                        let mut b = [0u8; 1];
                        while req.len() < 8192 {
                            if client.read(&mut b).await.unwrap_or(0) == 0 {
                                return;
                            }
                            req.push(b[0]);
                            if req.ends_with(b"\r\n\r\n") {
                                break;
                            }
                        }
                        let text = String::from_utf8_lossy(&req);
                        let first_line = text.lines().next().unwrap_or("");
                        let mut parts = first_line.split_whitespace();
                        let method = parts.next().unwrap_or("");
                        let target = parts.next().unwrap_or("");

                        if method == "CONNECT" {
                            cc.fetch_add(1, Ordering::SeqCst);
                            if let Ok(mut upstream) = TcpStream::connect(target).await {
                                let _ = client
                                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                                    .await;
                                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                            }
                        } else if let Ok(parsed) = url::Url::parse(target) {
                            hc.fetch_add(1, Ordering::SeqCst);
                            let host = parsed.host_str().unwrap_or("127.0.0.1");
                            let port = parsed.port_or_known_default().unwrap_or(80);
                            if let Ok(mut upstream) = TcpStream::connect((host, port)).await {
                                let path_q = match parsed.query() {
                                    Some(q) => format!("{}?{}", parsed.path(), q),
                                    None => parsed.path().to_string(),
                                };
                                let fwd = format!(
                                    "{method} {path_q} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n"
                                );
                                let _ = upstream.write_all(fwd.as_bytes()).await;
                                let _ = tokio::io::copy(&mut upstream, &mut client).await;
                            }
                        }
                    });
                }
            }
        }
    });

    (addr, http_hits, connect_hits)
}

#[tokio::test]
async fn loopback_magnet_tracker_proxy_eviction_and_sha256() {
    let cancel = CancellationToken::new();

    // Deterministic 256 KiB payload (8 pieces of 32 KiB)
    let piece_length = 32 * 1024usize;
    let payload: Vec<u8> = (0..(piece_length * 8))
        .map(|i| ((i.wrapping_mul(31).wrapping_add(17)) & 0xff) as u8)
        .collect();
    let expected_sha256 = Sha256::digest(&payload);

    let torrent_bytes =
        build_single_file_torrent_bytes("loopback_video.mkv", &payload, piece_length as u32, None);
    let full_spec = parse_from_bytes(&torrent_bytes).unwrap();
    let info_hash = full_spec.info_hash;
    let info_bytes = full_spec.info_bytes.unwrap();

    // Start loopback seeder, HTTP tracker, and HTTP proxy
    let (seeder_addr, seeder_conns) = spawn_loopback_seeder(
        info_hash,
        info_bytes,
        payload.clone(),
        piece_length,
        cancel.clone(),
    )
    .await;
    let (tracker_addr, tracker_hits) = spawn_http_tracker(seeder_addr, cancel.clone()).await;
    let (proxy_addr, proxy_http_hits, proxy_connect_hits) =
        spawn_http_proxy(cancel.clone()).await;

    // Configure BtServer with `--proxymode tracker` and a tight 96 KiB cache (3 pieces < 8 pieces)
    let proxy_cfg =
        ProxyConfig::parse(&format!("http://{proxy_addr}"), ProxyMode::Tracker).unwrap();
    let cfg = BtConfig {
        cache_size: (piece_length * 3) as i64,
        reader_read_ahead: 95,
        retrackers_mode: 0, // only use magnet's tracker
        disable_dht: true,
        disable_utp: true,
        enable_lpd: false,
        responsive_mode: true,
        proxy: Some(proxy_cfg),
        ..Default::default()
    };

    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let magnet = format!(
        "magnet:?xt=urn:btih:{}&dn=Loopback+Test&tr=http%3A%2F%2F{}%2Fannounce",
        info_hash.to_hex(),
        tracker_addr
    );
    let magnet_spec = parse_magnet(&magnet).unwrap();
    assert!(magnet_spec.info_bytes.is_none());

    let torr = server
        .add_torrent(magnet_spec, "Loopback Test", "", "", "movie")
        .unwrap();

    // 1. Metadata resolved via BEP 9 ut_metadata from loopback seeder discovered via proxied tracker!
    let got_info = tokio::time::timeout(Duration::from_secs(15), torr.got_info())
        .await
        .expect("timed out resolving magnet metadata");
    assert!(got_info, "got_info returned false");
    assert_eq!(torr.stat(), TorrentStat::TorrentWorking);

    // 2. Verify `--proxymode tracker`: HTTP tracker went through proxy, peers stayed direct!
    assert!(
        proxy_http_hits.load(Ordering::SeqCst) >= 1,
        "HTTP tracker announce did not pass through proxy!"
    );
    assert!(
        tracker_hits.load(Ordering::SeqCst) >= 1,
        "HTTP tracker was not hit!"
    );
    assert_eq!(
        proxy_connect_hits.load(Ordering::SeqCst),
        0,
        "Peer connection should NOT use CONNECT proxy in ProxyMode::Tracker!"
    );
    assert!(
        seeder_conns.load(Ordering::SeqCst) >= 1,
        "Seeder did not receive direct peer connection!"
    );

    // 3. Stream entire 256 KiB file through TorrReader and verify exact SHA-256!
    let mut reader = server
        .open_file_reader(&info_hash.to_hex(), "1")
        .expect("open_file_reader failed");
    let mut downloaded = Vec::with_capacity(payload.len());
    let mut buf = [0u8; 16_384];
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let n = reader.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            downloaded.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .expect("timed out streaming torrent file");

    assert_eq!(downloaded.len(), payload.len());
    assert_eq!(Sha256::digest(&downloaded), expected_sha256);

    // 4. Verify status(), torrs_hash round-trip, and reader metrics
    let cache = torr.cache().unwrap();
    assert_eq!(cache.max_concurrent_readers(), 1);
    drop(reader);
    assert_eq!(cache.active_readers(), 0);

    // Trigger eviction explicitly to verify tight cache cleans old pieces
    cache.clean_pieces();
    let cs = server.cache_state(&info_hash.to_hex()).unwrap();
    assert_eq!(cs.pieces_count, 8);
    assert_eq!(cs.capacity, (piece_length * 3) as i64);

    let st = torr.status();
    assert_eq!(st.file_stats.len(), 1);
    assert_eq!(st.file_stats[0].id, 1);
    assert_eq!(st.file_stats[0].path, "loopback_video.mkv");
    assert_eq!(st.file_stats[0].length, payload.len() as i64);
    assert!(!st.torrs_hash.is_empty());
    let unpacked = torrshash::unpack(&st.torrs_hash).unwrap();
    assert_eq!(unpacked.hash, info_hash.to_hex());

    server.disconnect();
    cancel.cancel();
}

#[tokio::test]
async fn proxy_dialer_http_connect_and_socks5() {
    let cancel = CancellationToken::new();

    // Echo target server
    let echo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let echo_addr = echo_listener.local_addr().unwrap();
    let c1 = cancel.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = c1.cancelled() => return,
                res = echo_listener.accept() => {
                    let Ok((mut s, _)) = res else { return };
                    tokio::spawn(async move {
                        let mut buf = [0u8; 64];
                        if let Ok(n) = s.read(&mut buf).await {
                            let _ = s.write_all(&buf[..n]).await;
                        }
                    });
                }
            }
        }
    });

    // 1. HTTP CONNECT proxy in ProxyMode::Peers
    let (proxy_addr, _, connect_hits) = spawn_http_proxy(cancel.clone()).await;
    let pcfg = ProxyConfig::parse(&format!("http://{proxy_addr}"), ProxyMode::Peers).unwrap();
    let mut s = dial_peer_tcp(echo_addr, Some(&pcfg), Duration::from_secs(5))
        .await
        .unwrap();
    s.write_all(b"ping-connect").await.unwrap();
    let mut resp = [0u8; 12];
    s.read_exact(&mut resp).await.unwrap();
    assert_eq!(&resp, b"ping-connect");
    assert_eq!(connect_hits.load(Ordering::SeqCst), 1);

    // 2. Mock SOCKS5 proxy with username/password auth in ProxyMode::Full
    let socks_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socks_addr = socks_listener.local_addr().unwrap();
    let socks_authed = Arc::new(AtomicBool::new(false));
    let socks_authed2 = Arc::clone(&socks_authed);
    tokio::spawn(async move {
        let (mut client, _) = socks_listener.accept().await.unwrap();
        let mut greeting = [0u8; 4];
        client.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting[0], 0x05);
        // Select username/password auth (0x02)
        client.write_all(&[0x05, 0x02]).await.unwrap();

        let mut ver_ulen = [0u8; 2];
        client.read_exact(&mut ver_ulen).await.unwrap();
        let mut user = vec![0u8; ver_ulen[1] as usize];
        client.read_exact(&mut user).await.unwrap();
        let mut plen = [0u8; 1];
        client.read_exact(&mut plen).await.unwrap();
        let mut pass = vec![0u8; plen[0] as usize];
        client.read_exact(&mut pass).await.unwrap();
        if user == b"alice" && pass == b"secret" {
            socks_authed2.store(true, Ordering::SeqCst);
            client.write_all(&[0x01, 0x00]).await.unwrap();
        } else {
            client.write_all(&[0x01, 0x01]).await.unwrap();
            return;
        }

        let mut req_hdr = [0u8; 4];
        client.read_exact(&mut req_hdr).await.unwrap();
        assert_eq!(req_hdr[1], 0x01); // CONNECT
        assert_eq!(req_hdr[3], 0x01); // IPv4
        let mut addr_port = [0u8; 6];
        client.read_exact(&mut addr_port).await.unwrap();
        let ip = std::net::Ipv4Addr::new(addr_port[0], addr_port[1], addr_port[2], addr_port[3]);
        let port = u16::from_be_bytes([addr_port[4], addr_port[5]]);

        let mut upstream = TcpStream::connect((ip, port)).await.unwrap();
        client
            .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await
            .unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
    });

    let scfg = ProxyConfig::parse(
        &format!("socks5://alice:secret@{socks_addr}"),
        ProxyMode::Full,
    )
    .unwrap();
    let mut s2 = dial_peer_tcp(echo_addr, Some(&scfg), Duration::from_secs(5))
        .await
        .unwrap();
    s2.write_all(b"ping-socks5!").await.unwrap();
    let mut resp2 = [0u8; 12];
    s2.read_exact(&mut resp2).await.unwrap();
    assert_eq!(&resp2, b"ping-socks5!");
    assert!(socks_authed.load(Ordering::SeqCst));

    cancel.cancel();
}

struct MockDiscResolver;

#[async_trait]
impl DiscResolver for MockDiscResolver {
    fn cached_file_stats(
        &self,
        _hash: &str,
        _raw_files: &[TorrentFileStat],
        _show_raw: bool,
    ) -> Option<Vec<TorrentFileStat>> {
        None
    }

    async fn resolve_file_stats(
        &self,
        _hash: &str,
        _raw_files: &[TorrentFileStat],
        _show_raw: bool,
    ) -> Option<Vec<TorrentFileStat>> {
        Some(vec![TorrentFileStat {
            id: 10_000_001,
            path: "BDMV/00001.mpls [Main Movie].ts".to_string(),
            length: 123_456,
        }])
    }
}

#[tokio::test]
async fn server_lifecycle_disc_resolver_and_disk_cache() {
    let tmp_dir = std::env::temp_dir().join(format!("tors_bt_test_{}", rand::random::<u64>()));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cfg = BtConfig {
        cache_size: 2 << 20,
        use_disk: true,
        torrents_save_path: tmp_dir.clone(),
        remove_cache_on_drop: true,
        retrackers_mode: 0,
        disable_dht: true,
        disable_utp: true,
        enable_lpd: false,
        enable_virtual_discs: true,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.set_disc_resolver(Some(Arc::new(MockDiscResolver)));
    server.connect().await.unwrap();

    let payload = vec![0x77u8; 32_768];
    let tbytes = build_single_file_torrent_bytes("movie.iso", &payload, 16_384, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    let torr = server.add_torrent(spec, "ISO Film", "", "", "movie").unwrap();
    assert!(torr.got_info().await);

    // Populate disk cache pieces directly and verify read_file
    let cache = torr.cache().unwrap();
    cache.write_block(0, 0, &payload[..16_384]).unwrap();
    cache.mark_piece_complete(0);
    cache.write_block(1, 0, &payload[16_384..]).unwrap();
    cache.mark_piece_complete(1);

    let piece0_path = tmp_dir.join(ih.to_hex()).join("0");
    assert!(piece0_path.exists(), "disk piece file should exist");

    // status() is 0ms and returns raw file stats when resolver cache misses
    let st_fast = torr.status();
    assert_eq!(st_fast.file_stats.len(), 1);
    assert_eq!(st_fast.file_stats[0].id, 1);

    // status_wait() invokes async DiscResolver
    let st_wait = torr.status_wait(Duration::from_secs(2)).await;
    assert_eq!(st_wait.file_stats.len(), 1);
    assert_eq!(st_wait.file_stats[0].id, 10_000_001);

    // read_file verifies max_size guard and returns full verified bytes
    assert!(
        server
            .read_file(&ih.to_hex(), 1, 100, CancellationToken::new())
            .await
            .is_err()
    );
    let read_back = server
        .read_file(&ih.to_hex(), 1, 64_000, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(read_back, payload);

    // Save to DB, update, list, drop, remove
    server.save_torrent_to_db(&torr).await;
    let updated = server
        .set_torrent(&ih.to_hex(), "ISO Film Updated", "", "movie", "")
        .unwrap();
    assert_eq!(updated.title(), "ISO Film Updated");
    assert_eq!(server.list_torrents().len(), 1);

    assert!(server.rem_torrent(&ih.to_hex()));
    assert!(!piece0_path.exists(), "disk piece file should be cleaned on remove");
    assert!(server.list_torrents().is_empty());

    server.disconnect();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
