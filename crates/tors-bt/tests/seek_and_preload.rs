//! Integration tests for preload state/telemetry, seek cancellation (`Message::Cancel`),
//! silent-drop recovery, mid-piece seeking, slow-peer hedging, and pending peer queue.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use librqbit_buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use librqbit_peer_protocol::extended::handshake::ExtendedHandshake;
use librqbit_peer_protocol::extended::{ExtendedMessage, PeerExtendedMessageIds};
use librqbit_peer_protocol::{Handshake, MAX_MSG_LEN, Message, Piece as WirePiece};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use tors_bt::cache::Cache;
use tors_bt::engine::scheduler::{PieceScheduler, TorrentStats};
use tors_bt::{
    BLOCK_SIZE, BtConfig, BtServer, InfoHash, PiecePriority, TorrentStat,
    build_single_file_torrent_bytes, parse_from_bytes,
};

struct SeederBehavior {
    peer_id: [u8; 20],
    /// Optional delay before sending each requested block.
    block_delay: Duration,
    /// Optional delay before unchoking.
    unchoke_delay: Duration,
    /// If non-zero, silently drop the first `drop_first_n` `Request` messages (simulate silent drop).
    drop_first_n: AtomicUsize,
    /// If set, drop requests for this piece index (hang forever unless hedged).
    hang_piece: Option<u32>,
    /// Counts received `Message::Cancel` frames.
    cancel_count: Arc<AtomicUsize>,
    /// Counts received `Message::Request` frames.
    request_count: Arc<AtomicUsize>,
}

async fn spawn_configurable_seeder(
    info_hash: InfoHash,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    behavior: Arc<SeederBehavior>,
    cancel: CancellationToken,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                res = listener.accept() => {
                    let Ok((stream, _)) = res else { return };
                    let pl = Arc::clone(&payload);
                    let beh = Arc::clone(&behavior);
                    let c = cancel.clone();
                    tokio::spawn(async move {
                        let _ = serve_peer(stream, info_hash, pl, piece_length, beh, c).await;
                    });
                }
            }
        }
    });
    addr
}

async fn serve_peer(
    mut stream: TcpStream,
    info_hash: InfoHash,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    beh: Arc<SeederBehavior>,
    cancel: CancellationToken,
) -> anyhow::Result<()> {
    let mut hs_in = [0u8; 68];
    stream.read_exact(&mut hs_in).await?;
    let (peer_hs, _) = Handshake::deserialize(&hs_in)?;
    if peer_hs.info_hash.0 != info_hash.0 {
        anyhow::bail!("wrong info hash");
    }

    let our_hs = Handshake::new(info_hash.to_id20(), Id20::new(beh.peer_id));
    let mut hs_out = [0u8; 68];
    let _ = our_hs.serialize_unchecked_len(&mut hs_out);
    stream.write_all(&hs_out).await?;

    let mut out_buf = vec![0u8; MAX_MSG_LEN + 64];
    let mut peer_ext_ids = PeerExtendedMessageIds::my();

    let ehs = ExtendedHandshake::<ByteBuf<'_>>::new();
    let sz = Message::Extended(ExtendedMessage::Handshake(ehs))
        .serialize(&mut out_buf, &|| peer_ext_ids)?;
    stream.write_all(&out_buf[..sz]).await?;

    let piece_count = payload.len().div_ceil(piece_length);
    let mut bf = vec![0u8; piece_count.div_ceil(8)];
    for idx in 0..piece_count {
        bf[idx / 8] |= 1 << (7 - (idx % 8));
    }
    let sz = Message::Bitfield(ByteBuf(&bf)).serialize(&mut out_buf, &|| peer_ext_ids)?;
    stream.write_all(&out_buf[..sz]).await?;
    stream.flush().await?;

    if !beh.unchoke_delay.is_zero() {
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            _ = tokio::time::sleep(beh.unchoke_delay) => {}
        }
    }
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

        let (msg, _) = match Message::deserialize(&frame, &[]) {
            Ok(m) => m,
            Err(_) => continue,
        };
        match msg {
            Message::Extended(ExtendedMessage::Handshake(h)) => {
                peer_ext_ids = h.m;
            }
            Message::Cancel(_) => {
                beh.cancel_count.fetch_add(1, Ordering::SeqCst);
            }
            Message::Request(req) => {
                beh.request_count.fetch_add(1, Ordering::SeqCst);
                let prev = beh.drop_first_n.load(Ordering::SeqCst);
                if prev > 0
                    && beh
                        .drop_first_n
                        .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    continue;
                }
                if beh.hang_piece == Some(req.index) {
                    continue;
                }
                if !beh.block_delay.is_zero() {
                    tokio::select! {
                        _ = cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(beh.block_delay) => {}
                    }
                }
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

fn make_payload(piece_length: usize, num_pieces: usize) -> Vec<u8> {
    (0..(piece_length * num_pieces))
        .map(|i| ((i.wrapping_mul(37).wrapping_add(13)) & 0xFF) as u8)
        .collect()
}

fn make_server(cache_size: i64, preload_cache: i32) -> Arc<BtServer> {
    let cfg = BtConfig {
        cache_size,
        preload_cache,
        reader_read_ahead: 95,
        retrackers_mode: 0,
        disable_dht: true,
        disable_utp: true,
        enable_lpd: false,
        responsive_mode: true,
        ..Default::default()
    };
    BtServer::with_in_memory_store(cfg)
}

#[tokio::test]
async fn preload_transitions_stat_and_populates_telemetry() {
    let cancel = CancellationToken::new();
    let piece_len = 64 * 1024usize;
    let payload = Arc::new(make_payload(piece_len, 16)); // 1 MiB
    let tbytes = build_single_file_torrent_bytes("preload_test.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    let beh = Arc::new(SeederBehavior {
        peer_id: *b"-TSPREL-000000000001",
        block_delay: Duration::from_millis(25), // ~640 KB/s so preload lasts > 1s
        unchoke_delay: Duration::ZERO,
        drop_first_n: AtomicUsize::new(0),
        hang_piece: None,
        cancel_count: Arc::new(AtomicUsize::new(0)),
        request_count: Arc::new(AtomicUsize::new(0)),
    });
    let seeder = spawn_configurable_seeder(ih, Arc::clone(&payload), piece_len, beh, cancel.clone()).await;

    let server = make_server(1 << 20, 100);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "Preload Test", "", "", "movie").unwrap();
    torr.add_peers([seeder]);

    // Simulate /stream?...&preload: call got_info_timeout then preload (WITHOUT pre-calling got_info)
    assert!(torr.got_info_timeout(Some(Duration::from_secs(5))).await);
    assert_eq!(torr.stat(), TorrentStat::TorrentWorking);

    let saw_preload = Arc::new(AtomicBool::new(false));
    let saw_speed = Arc::new(AtomicBool::new(false));
    let saw_seeders = Arc::new(AtomicBool::new(false));
    let max_preloaded = Arc::new(AtomicUsize::new(0));
    let sp = Arc::clone(&saw_preload);
    let ss = Arc::clone(&saw_speed);
    let ssd = Arc::clone(&saw_seeders);
    let mp = Arc::clone(&max_preloaded);
    let t_poll = Arc::clone(&torr);
    let poll_cancel = cancel.clone();

    let poller = tokio::spawn(async move {
        while !poll_cancel.is_cancelled() {
            let st = t_poll.status();
            if st.stat == TorrentStat::TorrentPreload {
                sp.store(true, Ordering::SeqCst);
                assert!(st.preload_size > 0);
            }
            if st.download_speed > 0.0 {
                ss.store(true, Ordering::SeqCst);
            }
            if st.active_peers >= 1 && st.connected_seeders >= 1 {
                ssd.store(true, Ordering::SeqCst);
            }
            mp.fetch_max(st.preloaded_bytes.max(0) as usize, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });

    server.preload(&torr, 1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    cancel.cancel();
    let _ = poller.await;

    assert!(saw_preload.load(Ordering::SeqCst), "never observed TorrentPreload");
    assert!(saw_seeders.load(Ordering::SeqCst), "never observed active_peers/connected_seeders");
    assert!(saw_speed.load(Ordering::SeqCst), "never observed download_speed > 0");
    assert!(max_preloaded.load(Ordering::SeqCst) > 64 * 1024, "preloaded_bytes did not grow");
    assert_eq!(torr.stat(), TorrentStat::TorrentWorking);
    assert_eq!(torr.cache().unwrap().active_readers(), 0);

    server.disconnect();
}

#[tokio::test]
async fn preload_cancellation_cleans_up_readers_and_stat() {
    let cancel = CancellationToken::new();
    let piece_len = 64 * 1024usize;
    let payload = Arc::new(make_payload(piece_len, 16));
    let tbytes = build_single_file_torrent_bytes("cancel_preload.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    let beh = Arc::new(SeederBehavior {
        peer_id: *b"-TSPCAN-000000000001",
        block_delay: Duration::from_millis(200), // very slow
        unchoke_delay: Duration::ZERO,
        drop_first_n: AtomicUsize::new(0),
        hang_piece: None,
        cancel_count: Arc::new(AtomicUsize::new(0)),
        request_count: Arc::new(AtomicUsize::new(0)),
    });
    let seeder = spawn_configurable_seeder(ih, Arc::clone(&payload), piece_len, beh, cancel.clone()).await;

    let server = make_server(1 << 20, 100);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "Cancel Preload", "", "", "movie").unwrap();
    torr.add_peers([seeder]);
    assert!(torr.got_info().await);

    let t2 = Arc::clone(&torr);
    let s2 = Arc::clone(&server);
    let preload_task = tokio::spawn(async move {
        s2.preload(&t2, 1).await;
    });

    // Wait until preload starts
    for _ in 0..30 {
        if torr.stat() == TorrentStat::TorrentPreload {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(torr.stat(), TorrentStat::TorrentPreload);

    // Abort preload (simulating HTTP client disconnect / Back button in Lampa)
    preload_task.abort();
    let _ = preload_task.await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert_eq!(torr.stat(), TorrentStat::TorrentWorking);
    assert_eq!(torr.cache().unwrap().active_readers(), 0);

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn seek_cancels_stale_inflight_blocks_via_cancel_msg() {
    let cancel = CancellationToken::new();
    let piece_len = 256 * 1024usize;
    let payload = Arc::new(make_payload(piece_len, 24)); // 6 MiB
    let tbytes = build_single_file_torrent_bytes("seek_cancel.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    let cancel_count = Arc::new(AtomicUsize::new(0));
    let beh = Arc::new(SeederBehavior {
        peer_id: *b"-TSSEEK-000000000001",
        block_delay: Duration::from_millis(80),
        unchoke_delay: Duration::ZERO,
        drop_first_n: AtomicUsize::new(0),
        hang_piece: None,
        cancel_count: Arc::clone(&cancel_count),
        request_count: Arc::new(AtomicUsize::new(0)),
    });
    let seeder = spawn_configurable_seeder(ih, Arc::clone(&payload), piece_len, beh, cancel.clone()).await;

    // Tight cache so jumping from piece 0 to piece 20 drops priority on piece 0..
    let server = make_server((piece_len * 2) as i64, 100);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "Seek Cancel", "", "", "movie").unwrap();
    torr.add_peers([seeder]);
    assert!(torr.got_info().await);

    let mut reader = server.open_file_reader(&ih.to_hex(), "1").unwrap();
    reader.set_readahead(piece_len as i64);
    let mut small = [0u8; 16_384];
    let n = tokio::time::timeout(Duration::from_secs(5), reader.read(&mut small))
        .await
        .unwrap()
        .unwrap();
    assert!(n > 0);

    // Jump straight to piece 20 (well outside the 2-piece window)
    let target_off = (20 * piece_len) as u64;
    reader.seek(std::io::SeekFrom::Start(target_off)).await.unwrap();
    let mut check = [0u8; 16_384];
    tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut check))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Sha256::digest(&check),
        Sha256::digest(&payload[target_off as usize..target_off as usize + 16_384])
    );

    assert!(
        cancel_count.load(Ordering::SeqCst) >= 1,
        "expected Message::Cancel to be sent after seek"
    );

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn peer_recovers_from_silently_dropped_requests() {
    let cancel = CancellationToken::new();
    let piece_len = 64 * 1024usize;
    let payload = Arc::new(make_payload(piece_len, 4));
    let tbytes = build_single_file_torrent_bytes("drop_recover.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    let cancel_count = Arc::new(AtomicUsize::new(0));
    let beh = Arc::new(SeederBehavior {
        peer_id: *b"-TSDROP-000000000001",
        block_delay: Duration::ZERO,
        unchoke_delay: Duration::ZERO,
        drop_first_n: AtomicUsize::new(4), // drop first entire piece silently!
        hang_piece: None,
        cancel_count: Arc::clone(&cancel_count),
        request_count: Arc::new(AtomicUsize::new(0)),
    });
    let seeder = spawn_configurable_seeder(ih, Arc::clone(&payload), piece_len, beh, cancel.clone()).await;

    let server = make_server(1 << 20, 100);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "Drop Recover", "", "", "movie").unwrap();
    torr.add_peers([seeder]);
    assert!(torr.got_info().await);

    let mut reader = server.open_file_reader(&ih.to_hex(), "1").unwrap();
    let mut got = vec![0u8; payload.len()];
    // Must recover automatically after INFLIGHT_CANCEL_TIMEOUT (6s) without deadlocking!
    tokio::time::timeout(Duration::from_secs(12), reader.read_exact(&mut got))
        .await
        .expect("deadlocked after silently dropped requests")
        .unwrap();
    assert_eq!(Sha256::digest(&got), Sha256::digest(&*payload));
    assert!(
        cancel_count.load(Ordering::SeqCst) >= 1,
        "expected timed-out requests to send Message::Cancel"
    );

    cancel.cancel();
    server.disconnect();
}

#[test]
fn seek_mid_piece_requests_target_block_first() {
    let piece_len = 2 * 1024 * 1024usize; // 2 MiB = 128 blocks of 16 KiB
    let payload = make_payload(piece_len, 2);
    let tbytes = build_single_file_torrent_bytes("mid_piece.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let meta = Arc::new(
        tors_bt::TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
            .unwrap(),
    );
    let cfg = BtConfig {
        cache_size: 4 << 20,
        use_disk: false,
        ..Default::default()
    };
    let cache = Cache::new(spec.info_hash, piece_len as u64, payload.len() as u64, &cfg);
    let stats = Arc::new(TorrentStats::default());
    let sched = PieceScheduler::new(meta, cache, stats);

    sched.set_piece_priority_with_start(0, PiecePriority::Now, 100);
    let inflight = HashMap::new();
    let picks = sched.pick_blocks(1, &[true, true], &inflight, 4);
    assert_eq!(picks.len(), 4);
    assert_eq!(picks[0].piece, 0);
    assert_eq!(picks[0].begin, (100 * BLOCK_SIZE) as u32);
    assert_eq!(picks[1].begin, (101 * BLOCK_SIZE) as u32);
    assert_eq!(picks[2].begin, (102 * BLOCK_SIZE) as u32);
    assert_eq!(picks[3].begin, (103 * BLOCK_SIZE) as u32);
}

#[tokio::test]
async fn slow_peer_hedging_unblocks_now_piece() {
    let cancel = CancellationToken::new();
    let piece_len = 64 * 1024usize;
    let payload = Arc::new(make_payload(piece_len, 4));
    let tbytes = build_single_file_torrent_bytes("hedge.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    // Peer 1 hangs forever on piece 0!
    let slow_beh = Arc::new(SeederBehavior {
        peer_id: *b"-TSHANG-000000000001",
        block_delay: Duration::ZERO,
        unchoke_delay: Duration::ZERO,
        drop_first_n: AtomicUsize::new(0),
        hang_piece: Some(0),
        cancel_count: Arc::new(AtomicUsize::new(0)),
        request_count: Arc::new(AtomicUsize::new(0)),
    });
    let slow_addr = spawn_configurable_seeder(ih, Arc::clone(&payload), piece_len, slow_beh, cancel.clone()).await;

    // Peer 2 is healthy, joins slightly later after slow peer grabbed piece 0
    let fast_beh = Arc::new(SeederBehavior {
        peer_id: *b"-TSFAST-000000000001",
        block_delay: Duration::ZERO,
        unchoke_delay: Duration::ZERO,
        drop_first_n: AtomicUsize::new(0),
        hang_piece: None,
        cancel_count: Arc::new(AtomicUsize::new(0)),
        request_count: Arc::new(AtomicUsize::new(0)),
    });
    let fast_addr = spawn_configurable_seeder(ih, Arc::clone(&payload), piece_len, fast_beh, cancel.clone()).await;

    let server = make_server(1 << 20, 100);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "Hedge Test", "", "", "movie").unwrap();
    torr.add_peers([slow_addr]);
    assert!(torr.got_info().await);

    let mut reader = server.open_file_reader(&ih.to_hex(), "1").unwrap();
    let t0 = Instant::now();

    // Give slow peer 200ms to claim piece 0 blocks and hang
    tokio::time::sleep(Duration::from_millis(200)).await;
    torr.add_peers([fast_addr]);

    let mut piece0 = vec![0u8; piece_len];
    tokio::time::timeout(Duration::from_secs(4), reader.read_exact(&mut piece0))
        .await
        .expect("hedging failed to rescue Now piece from hung peer in < 4s")
        .unwrap();
    let elapsed = t0.elapsed();
    assert_eq!(Sha256::digest(&piece0), Sha256::digest(&payload[..piece_len]));
    assert!(elapsed < Duration::from_secs(4), "took too long: {elapsed:?}");

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn pending_peer_queue_preserves_peers_above_half_open() {
    let cancel = CancellationToken::new();
    let piece_len = 16_384usize;
    let payload = Arc::new(make_payload(piece_len, 2));
    let tbytes = build_single_file_torrent_bytes("queue.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    // Put a real healthy seeder at index #60 (well beyond half_open_conns_per_torrent = 5).
    let beh = Arc::new(SeederBehavior {
        peer_id: *b"-TSQUEU-000000000001",
        block_delay: Duration::ZERO,
        unchoke_delay: Duration::ZERO,
        drop_first_n: AtomicUsize::new(0),
        hang_piece: None,
        cancel_count: Arc::new(AtomicUsize::new(0)),
        request_count: Arc::new(AtomicUsize::new(0)),
    });
    let real_seeder = spawn_configurable_seeder(ih, Arc::clone(&payload), piece_len, beh, cancel.clone()).await;

    let cfg = BtConfig {
        cache_size: 1 << 20,
        half_open_conns_per_torrent: 5,
        total_half_open_conns: 10,
        connections_limit: 5,
        retrackers_mode: 0,
        disable_dht: true,
        disable_utp: true,
        enable_lpd: false,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let torr = server.add_torrent(spec, "Queue Test", "", "", "movie").unwrap();
    assert!(torr.got_info().await);

    // Inject 59 dead TEST-NET-1 peers followed by our real seeder at position #60.
    let mut peers: Vec<SocketAddr> = (1..=59u16)
        .map(|p| SocketAddr::from(([192, 0, 2, 1], 30_000 + p)))
        .collect();
    peers.push(real_seeder);
    torr.add_peers(peers);

    // Wait until the queued tail peer #60 is reached and downloads the whole torrent!
    let mut reader = server.open_file_reader(&ih.to_hex(), "1").unwrap();
    let mut got = vec![0u8; payload.len()];
    tokio::time::timeout(Duration::from_secs(15), reader.read_exact(&mut got))
        .await
        .expect("tail peer #60 was dropped by half_open limit!")
        .unwrap();
    assert_eq!(Sha256::digest(&got), Sha256::digest(&*payload));
    assert_eq!(torr.status().total_peers, 60);

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn fast_peer_hedges_slower_peer_within_200ms() {
    let piece_len = 256 * 1024usize;
    let payload = make_payload(piece_len, 2);
    let tbytes = build_single_file_torrent_bytes("fast_hedge.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let meta = Arc::new(
        tors_bt::TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
            .unwrap(),
    );
    let cfg = BtConfig {
        cache_size: 4 << 20,
        use_disk: false,
        ..Default::default()
    };
    let cache = Cache::new(spec.info_hash, piece_len as u64, payload.len() as u64, &cfg);
    let stats = Arc::new(TorrentStats::default());
    let sched = PieceScheduler::new(meta, cache, stats);

    sched.set_piece_priority_with_start(0, PiecePriority::Now, 0);
    sched.report_peer_speed(1, 50_000.0); // slow peer: 50 KB/s
    sched.report_peer_speed(2, 2_000_000.0); // fast peer: 2 MB/s

    let inflight_slow = HashMap::new();
    let slow_picks = sched.pick_blocks(1, &[true, true], &inflight_slow, 2);
    assert_eq!(slow_picks.len(), 2);

    // Wait 250ms (> 200ms fast_hedge_after, < 400ms normal now_hedge_after)
    tokio::time::sleep(Duration::from_millis(250)).await;

    let inflight_fast = HashMap::new();
    let fast_picks = sched.pick_blocks(2, &[true, true], &inflight_fast, 16);
    assert!(
        fast_picks.contains(&slow_picks[0]) && fast_picks.contains(&slow_picks[1]),
        "fast peer should hedge slow peer's Now blocks after 200ms"
    );
}

#[tokio::test]
async fn concurrent_get_or_activate_creates_single_torrent_instance() {
    let cfg = BtConfig {
        cache_size: 1 << 20,
        retrackers_mode: 0,
        disable_dht: true,
        disable_utp: true,
        enable_lpd: false,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();

    let payload = make_payload(16_384, 2);
    let tbytes = build_single_file_torrent_bytes("single_inst.mkv", &payload, 16_384, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let hash_hex = spec.info_hash.to_hex();

    // Save to DB and drop from memory so all concurrent callers race to activate it.
    let initial = server.add_torrent(spec, "Single Inst", "", "", "movie").unwrap();
    assert!(initial.got_info().await);
    server.save_torrent_to_db(&initial).await;
    assert!(server.drop_torrent(&hash_hex));
    let old_id = initial.instance_id();

    let mut handles = Vec::new();
    for i in 0..20 {
        let srv = Arc::clone(&server);
        let h = hash_hex.clone();
        handles.push(tokio::spawn(async move {
            if i % 2 == 0 {
                srv.get_or_activate_torrent(&h).await.unwrap()
            } else {
                srv.get_torrent(&h).unwrap()
            }
        }));
    }

    let mut ids = Vec::new();
    let mut first_arc = None;
    for handle in handles {
        let t = handle.await.unwrap();
        ids.push(t.instance_id());
        if let Some(ref f) = first_arc {
            assert!(Arc::ptr_eq(f, &t), "concurrent activate returned distinct Arc<Torrent>");
        } else {
            first_arc = Some(t);
        }
    }
    let first_id = ids[0];
    assert_ne!(first_id, old_id);
    assert!(ids.iter().all(|&id| id == first_id), "multiple instance_ids created: {ids:?}");

    // Closing the old instance again must NOT remove or close the new active instance.
    initial.close();
    let still_there = server.get_torrent(&hash_hex).unwrap();
    assert_eq!(still_there.instance_id(), first_id);
    assert!(!still_there.is_closed());
    assert!(server.cache_state(&hash_hex).is_some());

    server.disconnect();
}
