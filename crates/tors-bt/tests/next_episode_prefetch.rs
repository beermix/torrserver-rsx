//! Comprehensive tests for unified rolling-window next-episode prefetching,
//! eviction/rewind safety, corrupt peers, unaligned boundaries, and rapid-seek stress.

use std::io::SeekFrom;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use librqbit_buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use librqbit_peer_protocol::extended::handshake::ExtendedHandshake;
use librqbit_peer_protocol::extended::{ExtendedMessage, PeerExtendedMessageIds};
use librqbit_peer_protocol::{Handshake, MAX_MSG_LEN, Message, Piece as WirePiece};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use tors_bt::cache::{Cache, PieceRange};
use tors_bt::{
    BtConfig, BtServer, InfoHash, PiecePriority, TorrentFileInfo, TorrentStat,
    find_next_playlist_file, parse_from_bytes,
};

fn build_multi_file_torrent_bytes(
    name: &str,
    files: &[(&str, &[u8])],
    piece_length: u32,
) -> Vec<u8> {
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

fn pattern_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let mut st = seed ^ 0x9E37_79B9_7F4A_7C15;
    for chunk in out.chunks_mut(8) {
        st = st
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let b = st.to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&b[..n]);
    }
    if out.len() >= 4 {
        out[0..4].copy_from_slice(&[0x1A, 0x45, 0xDF, 0xA3]);
    }
    out
}

async fn spawn_seeder_opts(
    info_hash: InfoHash,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    peer_id: [u8; 20],
    corrupt_zeros: bool,
    delay: Duration,
    cancel: CancellationToken,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let reqs = Arc::new(AtomicUsize::new(0));
    let reqs_bg = Arc::clone(&reqs);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                res = listener.accept() => {
                    let Ok((stream, _)) = res else { return };
                    let pl = Arc::clone(&payload);
                    let r = Arc::clone(&reqs_bg);
                    let c = cancel.clone();
                    tokio::spawn(async move {
                        let _ = serve_seeder(
                            stream,
                            info_hash,
                            pl,
                            piece_length,
                            peer_id,
                            corrupt_zeros,
                            delay,
                            r,
                            c,
                        )
                        .await;
                    });
                }
            }
        }
    });
    (addr, reqs)
}

async fn spawn_seeder(
    info_hash: InfoHash,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    cancel: CancellationToken,
) -> (SocketAddr, Arc<AtomicUsize>) {
    spawn_seeder_opts(
        info_hash,
        payload,
        piece_length,
        *b"-qB5100-PREFETCHSEED",
        false,
        Duration::ZERO,
        cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn serve_seeder(
    mut stream: TcpStream,
    info_hash: InfoHash,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    peer_id: [u8; 20],
    corrupt_zeros: bool,
    delay: Duration,
    reqs: Arc<AtomicUsize>,
    cancel: CancellationToken,
) -> anyhow::Result<()> {
    let mut hs_in = [0u8; 68];
    stream.read_exact(&mut hs_in).await?;
    let our_hs = Handshake::new(info_hash.to_id20(), Id20::new(peer_id));
    let mut hs_out = [0u8; 68];
    let _ = our_hs.serialize_unchecked_len(&mut hs_out);
    stream.write_all(&hs_out).await?;

    let mut out_buf = vec![0u8; MAX_MSG_LEN + 64];
    let peer_ext_ids = PeerExtendedMessageIds::my();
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
    let sz = Message::Unchoke.serialize(&mut out_buf, &|| peer_ext_ids)?;
    stream.write_all(&out_buf[..sz]).await?;
    stream.flush().await?;

    let mut frame = Vec::new();
    loop {
        let mut len_buf = [0u8; 4];
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            res = stream.read_exact(&mut len_buf) => {
                res?;
            }
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 {
            continue;
        }
        frame.resize(4 + len, 0);
        frame[..4].copy_from_slice(&len_buf);
        stream.read_exact(&mut frame[4..]).await?;
        if let Ok((Message::Request(req), _)) = Message::deserialize(&frame, &[]) {
            reqs.fetch_add(1, Ordering::Relaxed);
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let abs = (req.index as usize) * piece_length + (req.begin as usize);
            let rlen = req.length as usize;
            if abs + rlen <= payload.len() {
                let zeros;
                let data: &[u8] = if corrupt_zeros {
                    zeros = vec![0u8; rlen];
                    &zeros
                } else {
                    &payload[abs..abs + rlen]
                };
                let wp = WirePiece::from_data(req.index, req.begin, data);
                let sz = Message::Piece(wp).serialize(&mut out_buf, &|| peer_ext_ids)?;
                stream.write_all(&out_buf[..sz]).await?;
                stream.flush().await?;
            }
        }
    }
}

fn fi(api_id: i32, path: &str, length: u64) -> TorrentFileInfo {
    TorrentFileInfo {
        api_id,
        raw_index: (api_id - 1) as usize,
        path: path.to_string(),
        length,
        offset: 0,
        padding: false,
    }
}

fn test_bt_config(cache_size: i64, preload_cache: i32) -> BtConfig {
    BtConfig {
        cache_size,
        reader_read_ahead: 95,
        preload_cache,
        connections_limit: 16,
        disable_dht: true,
        disable_utp: true,
        disable_pex: true,
        enable_lpd: false,
        ..Default::default()
    }
}

fn pieces_complete_range(
    cs: &tors_bt::CacheState,
    file_off: usize,
    rel_start: usize,
    rel_end_excl: usize,
    piece_len: usize,
) -> bool {
    if rel_end_excl <= rel_start {
        return true;
    }
    let first = (file_off + rel_start) / piece_len;
    let last = (file_off + rel_end_excl - 1) / piece_len;
    (first..=last).all(|p| cs.pieces.get(&(p as i32)).is_some_and(|st| st.completed))
}

#[test]
fn find_next_playlist_file_skips_subtitles_and_samples() {
    let ep_len = 500 << 20;
    let show = vec![
        fi(1, "Show/S01E01.mkv", ep_len),
        fi(2, "Show/S01E01.srt", 100_000),
        fi(3, "Show/S01E02.mkv", ep_len),
        fi(4, "Show/S01E10.mkv", ep_len),
        fi(5, "Show/Sample/sample.mkv", 10 << 20),
        fi(6, "Show/cover.jpg", 200_000),
        fi(7, "Show/info.nfo", 2_000),
    ];
    assert_eq!(find_next_playlist_file(&show, 1).map(|f| f.api_id), Some(3));
    assert_eq!(find_next_playlist_file(&show, 3).map(|f| f.api_id), Some(4));
    assert_eq!(find_next_playlist_file(&show, 4).map(|f| f.api_id), None);
    assert_eq!(find_next_playlist_file(&show, 2).map(|f| f.api_id), None);

    let movie = vec![fi(1, "Movie.mkv", 20 << 30)];
    assert_eq!(find_next_playlist_file(&movie, 1).map(|f| f.api_id), None);

    let album = vec![
        fi(1, "Album/01 Track One.flac", 30 << 20),
        fi(2, "Album/01 Track One.lrc", 1_000),
        fi(3, "Album/02 Track Two.flac", 32 << 20),
        fi(4, "Album/cover.png", 500_000),
    ];
    assert_eq!(find_next_playlist_file(&album, 1).map(|f| f.api_id), Some(3));
    assert_eq!(find_next_playlist_file(&album, 3).map(|f| f.api_id), None);
}

#[tokio::test]
async fn tail_metadata_probe_does_not_false_trigger_prefetch() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(piece_len * 16, 1);
    let ep2 = pattern_bytes(piece_len * 16, 2);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "ProbeShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let server = BtServer::with_in_memory_store(test_bt_config(8 << 20, 25));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Simulate MKV Cues probe at 0:00: seek to 95% and read only 16 KiB (< 5% min_read = 51 KiB).
    let mut r = torr.new_reader_by_id(1).unwrap();
    r.seek(SeekFrom::Start(((ep1.len() * 95) / 100) as u64))
        .await
        .unwrap();
    let mut small = vec![0u8; 16 * 1024];
    r.read_exact(&mut small).await.unwrap();

    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(
        torr.prefetch_target_file_id(),
        None,
        "small tail probe must not trigger next-episode prefetch"
    );
    let cs = torr.cache_state().unwrap();
    let ep2_first_piece = (ep1.len() / piece_len) as i32;
    assert!(
        cs.pieces.get(&ep2_first_piece).is_none_or(|p| !p.completed),
        "Ep02 pieces must not be downloaded on tail metadata probe"
    );

    drop(r);
    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn rolling_window_grows_ep2_and_supports_instant_intro_skip() {
    let piece_len = 256 * 1024;
    let ep1 = pattern_bytes(20 << 20, 11);
    let ep2 = pattern_bytes(20 << 20, 22);
    let ep3 = pattern_bytes(8 << 20, 33);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let ep3_off = payload.len();
    payload.extend_from_slice(&ep3);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "RollingShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2), ("Ep03.mkv", &ep3)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, seeder_reqs) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    // 16 MiB cache, 95% readahead = 15.2 MiB, reserve = 512 KiB (2 pieces).
    let cache_size = 16i64 << 20;
    let server = BtServer::with_in_memory_store(test_bt_config(cache_size, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Phase 1: read Ep1 to 10 MiB (remaining = 10 MiB -> spare ~ 5.2 MiB -> budget ~ 4.7 MiB).
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut buf = vec![0u8; 256 * 1024];
    let mut off = 0usize;
    while off < (10 << 20) {
        off += r1.read(&mut buf).await.unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        if torr.prefetch_target_file_id() == Some(2) {
            let b = torr.prefetch_budget_bytes();
            let cs = torr.cache_state().unwrap();
            if b >= (2 << 20) && pieces_complete_range(&cs, ep2_off, 0, b as usize, piece_len) {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "Phase 1 prefetch timed out (target={:?}, budget={})",
            torr.prefetch_target_file_id(),
            torr.prefetch_budget_bytes()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let budget_phase1 = torr.prefetch_budget_bytes();
    assert!(
        (2 << 20..=7 << 20).contains(&budget_phase1),
        "unexpected phase 1 budget: {budget_phase1}"
    );
    assert_eq!(torr.stat(), TorrentStat::TorrentWorking);

    // Phase 2: advance Ep1 to 18 MiB (remaining = 2 MiB -> spare ~ 13.2 MiB, reserve = 2.5 MiB -> budget ~ 10.7 MiB).
    // Budget now exceeds 8 MiB tail window, so Ep2 must prefetch 8 MiB tail + ~2.7 MiB head!
    while off < (18 << 20) {
        off += r1.read(&mut buf).await.unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    let (head_check, tail_start) = loop {
        let b = torr.prefetch_budget_bytes();
        if b > budget_phase1 + (4 << 20) && b > (8 << 20) {
            let tail_win = 8usize << 20;
            let head_need = (b as usize) - tail_win;
            let t_start = ep2.len() - tail_win;
            let cs = torr.cache_state().unwrap();
            let head_ok = pieces_complete_range(&cs, ep2_off, 0, head_need, piece_len);
            let tail_ok = pieces_complete_range(&cs, ep2_off, t_start, ep2.len(), piece_len);
            if head_ok && tail_ok {
                break (head_need, t_start);
            }
        }
        assert!(
            Instant::now() < deadline,
            "Phase 2 rolling growth timed out (budget={})",
            torr.prefetch_budget_bytes()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let cs = torr.cache_state().unwrap();
    // Strict RAM bound check (no huge overshoot past CacheSize).
    assert!(
        cs.filled <= cache_size + (2 * piece_len as i64),
        "cache exceeded budget: filled={} > capacity={} + 2*piece",
        cs.filled,
        cache_size
    );
    // No cascade into Ep3.
    let ep3_mid = ((ep3_off + ep3.len() / 2) / piece_len) as i32;
    assert!(cs.pieces.get(&ep3_mid).is_none_or(|p| !p.completed));

    // Switch to Ep2: verify instant start, instant intro skip (+1.5 MiB), AND instant tail Cues (0 new reqs!).
    drop(r1);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let reqs_before = seeder_reqs.load(Ordering::Relaxed);

    let mut r2 = torr.new_reader_by_id(2).unwrap();
    let mut head_got = vec![0u8; head_check.min(1 << 20)];
    r2.read_exact(&mut head_got).await.unwrap();
    assert_eq!(head_got, ep2[..head_got.len()]);

    // Intro skip inside prefetched head window
    let skip_off = (1536 * 1024usize).min(head_check.saturating_sub(piece_len));
    r2.seek(SeekFrom::Start(skip_off as u64)).await.unwrap();
    let mut skip_got = vec![0u8; piece_len];
    r2.read_exact(&mut skip_got).await.unwrap();
    assert_eq!(skip_got, ep2[skip_off..skip_off + piece_len]);

    // Tail index Cues
    r2.seek(SeekFrom::Start(tail_start as u64)).await.unwrap();
    let mut tail_got = vec![0u8; 512 * 1024];
    r2.read_exact(&mut tail_got).await.unwrap();
    assert_eq!(tail_got, ep2[tail_start..tail_start + tail_got.len()]);

    assert_eq!(
        seeder_reqs.load(Ordering::Relaxed),
        reqs_before,
        "switching + intro skip + tail read on prefetched Ep2 must issue ZERO new peer requests"
    );

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn rewind_ep1_cancels_prefetch_and_reclaims_cache_for_ep1() {
    let piece_len = 256 * 1024;
    let ep1 = pattern_bytes(20 << 20, 41);
    let ep2 = pattern_bytes(20 << 20, 42);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "RewindShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let cache_size = 16i64 << 20;
    let server = BtServer::with_in_memory_store(test_bt_config(cache_size, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Advance Ep1 to 18 MiB so Ep2 prefetch fills free cache.
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut buf = vec![0u8; 256 * 1024];
    let mut off = 0usize;
    while off < (18 << 20) {
        off += r1.read(&mut buf).await.unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(12);
    while torr.prefetch_target_file_id() != Some(2)
        || !pieces_complete_range(&torr.cache_state().unwrap(), ep2_off, 0, 2 << 20, piece_len)
    {
        assert!(Instant::now() < deadline, "expected Ep2 prefetch to start");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Rewind Ep1 back to 0:00 and read 2 MiB: prefetch MUST cancel and RAM must stay bounded!
    r1.seek(SeekFrom::Start(0)).await.unwrap();
    let mut read_back = vec![0u8; 2 << 20];
    r1.read_exact(&mut read_back).await.unwrap();
    assert_eq!(read_back, ep1[..read_back.len()]);

    let deadline = Instant::now() + Duration::from_secs(5);
    while torr.prefetch_target_file_id().is_some() {
        assert!(
            Instant::now() < deadline,
            "prefetch must be cancelled after rewinding Ep1 to 0:00"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Keep reading Ep1 so eviction reclaims memory cleanly.
    let mut more = vec![0u8; 4 << 20];
    r1.read_exact(&mut more).await.unwrap();
    assert_eq!(more, ep1[read_back.len()..read_back.len() + more.len()]);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let cs = torr.cache_state().unwrap();
    assert!(
        cs.filled <= cache_size + (2 << 20) + (2 * piece_len as i64),
        "cache failed to reclaim RAM after rewind: filled={} > cap={}",
        cs.filled,
        cache_size
    );

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn partial_rewind_shrink_then_regrow_heals_evicted_pieces() {
    let piece_len = 256 * 1024;
    let ep1 = pattern_bytes(20 << 20, 51);
    let ep2 = pattern_bytes(20 << 20, 52);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "ShrinkRegrowShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Grow budget large (> 8 MiB tail + head).
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut buf = vec![0u8; 256 * 1024];
    let mut off = 0usize;
    while off < (18 << 20) {
        off += r1.read(&mut buf).await.unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    let high_budget = loop {
        let b = torr.prefetch_budget_bytes();
        if b > (10 << 20) {
            let head_need = (b as usize) - (8 << 20);
            let cs = torr.cache_state().unwrap();
            if pieces_complete_range(&cs, ep2_off, 0, head_need, piece_len)
                && pieces_complete_range(&cs, ep2_off, ep2.len() - (8 << 20), ep2.len(), piece_len)
            {
                break b;
            }
        }
        assert!(Instant::now() < deadline, "initial high budget did not complete");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    // Partial rewind of Ep1 to 10 MiB: budget shrinks below 8 MiB (tail threshold), but stays active!
    r1.seek(SeekFrom::Start(10 << 20)).await.unwrap();
    let mut tmp = vec![0u8; 256 * 1024];
    r1.read_exact(&mut tmp).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(6);
    while torr.prefetch_budget_bytes() >= high_budget.saturating_sub(2 << 20) {
        assert!(
            Instant::now() < deadline,
            "budget did not shrink after partial rewind (high={high_budget}, cur={})",
            torr.prefetch_budget_bytes()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Advance Ep1 back to 19 MiB: budget regrows and BOTH head and tail must be completely intact!
    r1.seek(SeekFrom::Start(19 << 20)).await.unwrap();
    r1.read_exact(&mut tmp).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let b = torr.prefetch_budget_bytes();
        if b > (9 << 20) {
            let head_need = (b as usize) - (8 << 20);
            let cs = torr.cache_state().unwrap();
            if pieces_complete_range(&cs, ep2_off, 0, head_need, piece_len)
                && pieces_complete_range(&cs, ep2_off, ep2.len() - (8 << 20), ep2.len(), piece_len)
            {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "regrown prefetch did not heal all head+tail pieces (budget={})",
            torr.prefetch_budget_bytes()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn short_episodes_smaller_than_cache_no_cascade() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(2 << 20, 61);
    let ep2 = pattern_bytes(2 << 20, 62);
    let ep3 = pattern_bytes(2 << 20, 63);
    let ep4 = pattern_bytes(2 << 20, 64);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let ep3_off = payload.len();
    payload.extend_from_slice(&ep3);
    let ep4_off = payload.len();
    payload.extend_from_slice(&ep4);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "ShortSitcom",
        &[
            ("01.mkv", &ep1),
            ("02.mkv", &ep2),
            ("03.mkv", &ep3),
            ("04.mkv", &ep4),
        ],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Read only 256 KiB of Ep1 (>= 5% = 102 KiB min_read). Entire Ep2 fits inside spare cache!
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut chunk = vec![0u8; 256 * 1024];
    r1.read_exact(&mut chunk).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if torr.prefetch_target_file_id() == Some(2) {
            let cs = torr.cache_state().unwrap();
            if pieces_complete_range(&cs, ep2_off, 0, ep2.len(), piece_len) {
                break;
            }
        }
        assert!(Instant::now() < deadline, "short Ep2 should prefetch completely");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Extra wait: verify NO cascade into Ep3 or Ep4!
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let cs = torr.cache_state().unwrap();
    let ep3_first = (ep3_off / piece_len) as i32;
    let ep4_last = ((ep4_off + ep4.len() - 1) / piece_len) as i32;
    for pid in ep3_first..=ep4_last {
        assert!(
            cs.pieces.get(&pid).is_none_or(|p| !p.completed),
            "cascade detected: piece {pid} in Ep3/Ep4 should NOT be downloaded"
        );
    }

    drop(r1);
    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn unaligned_file_boundaries_with_junk_between_episodes() {
    let piece_len = 65_536;
    let ep1 = pattern_bytes(1_234_567, 71);
    let srt = pattern_bytes(12_345, 72);
    let sample = pattern_bytes(45_678, 73);
    let ep2 = pattern_bytes(2_345_678, 74);

    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    payload.extend_from_slice(&srt);
    payload.extend_from_slice(&sample);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "UnalignedShow",
        &[
            ("01_Ep01.mkv", &ep1),
            ("02_Ep01.srt", &srt),
            ("Sample/sample.mkv", &sample),
            ("04_Ep02.mkv", &ep2),
        ],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Read all of Ep1 and verify exact bytes.
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut got1 = Vec::new();
    r1.read_to_end(&mut got1).await.unwrap();
    assert_eq!(got1, ep1);

    // Sorted order: 1=01_Ep01.mkv, 2=02_Ep01.srt, 3=04_Ep02.mkv, 4=Sample/sample.mkv.
    let ep2_id = torr
        .meta()
        .unwrap()
        .find_file_by_path("UnalignedShow/04_Ep02.mkv")
        .unwrap()
        .api_id;
    assert_eq!(ep2_id, 3);

    // Wait for Ep2 (skipping srt=2) to prefetch fully.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if torr.prefetch_target_file_id() == Some(ep2_id)
            && pieces_complete_range(&torr.cache_state().unwrap(), ep2_off, 0, ep2.len(), piece_len)
        {
            break;
        }
        assert!(Instant::now() < deadline, "unaligned Ep2 prefetch timed out");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(r1);
    let mut r2 = torr.new_reader_by_id(ep2_id).unwrap();
    let mut got2 = Vec::new();
    r2.read_to_end(&mut got2).await.unwrap();
    assert_eq!(got2, ep2, "unaligned Ep2 bytes corrupted!");

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn corrupt_peer_during_next_episode_prefetch() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(piece_len * 16, 81);
    let ep2 = pattern_bytes(piece_len * 16, 82);
    let expected_ep2_sha = Sha256::digest(&ep2).to_vec();
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "CorruptPrefetchShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();

    // 1 ultra-fast zero-sending seeder + 2 healthy slightly slower seeders.
    let (bad, bad_reqs) = spawn_seeder_opts(
        spec.info_hash,
        Arc::clone(&payload),
        piece_len,
        *b"-qB5230-BADBADBADBAD",
        true,
        Duration::ZERO,
        cancel.clone(),
    )
    .await;
    let (g1, _) = spawn_seeder_opts(
        spec.info_hash,
        Arc::clone(&payload),
        piece_len,
        *b"-qB5100-GOOD11111111",
        false,
        Duration::from_millis(2),
        cancel.clone(),
    )
    .await;
    let (g2, _) = spawn_seeder_opts(
        spec.info_hash,
        Arc::clone(&payload),
        piece_len,
        *b"-qB5140-GOOD22222222",
        false,
        Duration::from_millis(2),
        cancel.clone(),
    )
    .await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([bad, g1, g2]);

    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut got1 = Vec::new();
    r1.read_to_end(&mut got1).await.unwrap();
    assert_eq!(got1, ep1);

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if torr.prefetch_target_file_id() == Some(2)
            && pieces_complete_range(&torr.cache_state().unwrap(), ep2_off, 0, ep2.len(), piece_len)
        {
            break;
        }
        assert!(Instant::now() < deadline, "clean Ep2 prefetch timed out");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(r1);
    let mut r2 = torr.new_reader_by_id(2).unwrap();
    let mut got2 = Vec::new();
    r2.read_to_end(&mut got2).await.unwrap();
    assert_eq!(Sha256::digest(&got2).to_vec(), expected_ep2_sha);
    assert!(bad_reqs.load(Ordering::Relaxed) > 0);

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn binge_watch_chain_ep1_through_ep4() {
    let piece_len = 64 * 1024;
    let eps: Vec<Vec<u8>> = (1..=4)
        .map(|i| pattern_bytes(piece_len * 12, 90 + i))
        .collect();
    let mut payload = Vec::new();
    let mut offsets = Vec::new();
    for ep in &eps {
        offsets.push(payload.len());
        payload.extend_from_slice(ep);
    }
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "BingeShow",
        &[
            ("Ep01.mkv", &eps[0]),
            ("Ep02.mkv", &eps[1]),
            ("Ep03.mkv", &eps[2]),
            ("Ep04.mkv", &eps[3]),
        ],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    for idx in 1..=4i32 {
        let mut r = torr.new_reader_by_id(idx).unwrap();
        let mut got = Vec::new();
        r.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, eps[(idx - 1) as usize], "episode {idx} mismatch");

        if idx < 4 {
            let next_id = idx + 1;
            let next_off = offsets[idx as usize];
            let next_len = eps[idx as usize].len();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if torr.prefetch_target_file_id() == Some(next_id)
                    && pieces_complete_range(
                        &torr.cache_state().unwrap(),
                        next_off,
                        0,
                        next_len,
                        piece_len,
                    )
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "binge prefetch {idx} -> {next_id} timed out"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        } else {
            tokio::time::sleep(Duration::from_millis(1300)).await;
            assert_eq!(
                torr.prefetch_target_file_id(),
                None,
                "last episode must not trigger prefetch"
            );
        }
        drop(r);
    }

    cancel.cancel();
    server.disconnect();
}

#[test]
fn slow_channel_ep1_priority_beats_ep2_prefetch() {
    let piece_len: u64 = 1 << 20;
    let total_pieces = 20usize;
    let cache = Cache::new(
        InfoHash([0x5A; 20]),
        piece_len,
        (total_pieces as u64) * piece_len,
        &test_bt_config(8 << 20, 6),
    );

    let mut fg = cache.new_reader(0, 10 * piece_len, true, None).unwrap();
    fg.set_file_id(1);
    fg.set_readahead((4 * piece_len) as i64);

    let pf = cache
        .new_prefetch_reader(2, 10 * piece_len, 10 * piece_len, 0, 2 * piece_len, true)
        .unwrap();

    assert_eq!(cache.get_piece(0).unwrap().priority(), PiecePriority::Now.as_i32());
    assert_eq!(cache.get_piece(1).unwrap().priority(), PiecePriority::Next.as_i32());
    assert!(cache.get_piece(5).unwrap().priority() > PiecePriority::None.as_i32());
    assert_eq!(cache.get_piece(10).unwrap().priority(), PiecePriority::Normal.as_i32());
    assert_eq!(cache.get_piece(11).unwrap().priority(), PiecePriority::Normal.as_i32());
    assert_eq!(cache.get_piece(12).unwrap().priority(), PiecePriority::None.as_i32());
    assert_eq!(cache.foreground_readers_count(), 1);
    drop(pf);

    // Protect prefetch pieces BEFORE writing (matching production order in `Torrent`).
    cache.set_prefetch_protected(vec![PieceRange {
        start: 10,
        end: 11,
        file_offset: 10 * piece_len,
        file_length: 10 * piece_len,
    }]);
    let data = vec![0x77u8; piece_len as usize];
    for pid in 0..12usize {
        cache.write_block(pid, 0, &data).unwrap();
        cache.mark_piece_complete(pid);
    }
    fg.seek_sync(SeekFrom::Start(0)).unwrap();
    cache.clean_pieces();

    assert!(cache.is_piece_complete(10));
    assert!(cache.is_piece_complete(11));
    cache.clear_prefetch_protected();
    assert!(cache.prefetch_protected_ranges().is_empty());
}

#[tokio::test]
async fn jump_and_close_while_prefetch_in_flight() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(piece_len * 10, 101);
    let ep2 = pattern_bytes(piece_len * 40, 102); // slower prefetch target
    let ep3 = pattern_bytes(piece_len * 10, 103);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    payload.extend_from_slice(&ep2);
    payload.extend_from_slice(&ep3);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "JumpShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2), ("Ep03.mkv", &ep3)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) = spawn_seeder_opts(
        spec.info_hash,
        Arc::clone(&payload),
        piece_len,
        *b"-qB5100-SLOWPREFETCH",
        false,
        Duration::from_millis(3),
        cancel.clone(),
    )
    .await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    r1.read_exact(&mut buf).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(6);
    while torr.prefetch_target_file_id() != Some(2) {
        assert!(Instant::now() < deadline, "expected Ep02 prefetch in flight");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Jump straight to Ep03 while Ep02 is still downloading -> must cancel immediately.
    drop(r1);
    let r3 = torr.new_reader_by_id(3).unwrap();
    assert_eq!(torr.prefetch_target_file_id(), None);
    drop(r3);

    // Close torrent cleanly while background tasks settle.
    assert!(torr.close());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(torr.is_closed());

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn rapid_seeks_across_threshold_and_concurrent_readers() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(piece_len * 32, 201);
    let ep2 = pattern_bytes(piece_len * 24, 202);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "StressShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    let mut r_a = torr.new_reader_by_id(1).unwrap();
    let mut r_b = torr.new_reader_by_id(1).unwrap();

    let positions = [0usize, 95, 10, 92, 5, 88, 50, 96, 15, 90];
    let mut chunk = vec![0u8; 64 * 1024];
    for pct in positions {
        let off = ((ep1.len() - 64 * 1024) * pct) / 100;
        r_a.seek(SeekFrom::Start(off as u64)).await.unwrap();
        r_a.read_exact(&mut chunk).await.unwrap();
        assert_eq!(chunk, ep1[off..off + chunk.len()]);

        let off_b = ((ep1.len() - 64 * 1024) * (100 - pct)) / 100;
        r_b.seek(SeekFrom::Start(off_b as u64)).await.unwrap();
        r_b.read_exact(&mut chunk).await.unwrap();
        assert_eq!(chunk, ep1[off_b..off_b + chunk.len()]);
    }

    tokio::time::sleep(Duration::from_millis(1200)).await;
    drop(r_a);
    drop(r_b);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let cs = torr.cache_state().unwrap();
    assert!(
        cs.readers.is_empty(),
        "foreground readers leaked after rapid seeks: {:?}",
        cs.readers
    );

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn vimu_eof_buffer_grace_keeps_next_episode_alive_past_disconnect_timeout() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(piece_len * 12, 301);
    let ep2 = pattern_bytes(piece_len * 12, 302);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "VimuGraceShow",
        &[("Ep01.mkv", &ep1), ("Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, seeder_reqs) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let mut cfg = test_bt_config(16 << 20, 6);
    cfg.torrent_disconnect_timeout = 2; // Short 2s timeout to prove EOF grace extends it!
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Read Ep01 all the way to EOF (simulating Vimu buffering the final minutes locally).
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut got1 = Vec::new();
    r1.read_to_end(&mut got1).await.unwrap();
    assert_eq!(got1, ep1);

    let deadline = Instant::now() + Duration::from_secs(10);
    while torr.prefetch_target_file_id() != Some(2)
        || !pieces_complete_range(&torr.cache_state().unwrap(), ep2_off, 0, ep2.len(), piece_len)
    {
        assert!(Instant::now() < deadline, "Ep02 prefetch timed out");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Close Ep01 reader at EOF and wait 4s (> 2x TorrentDisconnectTimeout!).
    drop(r1);
    tokio::time::sleep(Duration::from_secs(4)).await;

    assert!(
        !torr.is_closed(),
        "torrent closed during Vimu EOF grace period while Ep02 was cached!"
    );
    let reqs_before = seeder_reqs.load(Ordering::Relaxed);

    // User finishes watching Vimu's local buffer and presses Next Track -> instant zero-network hit!
    let mut r2 = torr.new_reader_by_id(2).unwrap();
    let mut head2 = vec![0u8; 64 * 1024];
    r2.read_exact(&mut head2).await.unwrap();
    assert_eq!(head2, ep2[..head2.len()]);
    r2.seek(SeekFrom::Start((ep2.len() - 64 * 1024) as u64))
        .await
        .unwrap();
    let mut tail2 = vec![0u8; 64 * 1024];
    r2.read_exact(&mut tail2).await.unwrap();
    assert_eq!(tail2, ep2[ep2.len() - 64 * 1024..]);
    assert_eq!(seeder_reqs.load(Ordering::Relaxed), reqs_before);

    // Close Ep02 back at offset 0 (NOT EOF): grace must have been reset, closes after ~2s!
    r2.seek(SeekFrom::Start(0)).await.unwrap();
    drop(r2);
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(
        torr.is_closed(),
        "torrent should close normally after switching to Ep02 and closing without EOF"
    );

    cancel.cancel();
    server.disconnect();
}

#[tokio::test]
async fn opening_external_subtitle_does_not_cancel_next_episode_prefetch() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(piece_len * 12, 401);
    let srt = b"1\n00:00:01,000 --> 00:00:03,000\nSubtitle text\n".to_vec();
    let ep2 = pattern_bytes(piece_len * 12, 402);
    let mut payload = Vec::new();
    payload.extend_from_slice(&ep1);
    payload.extend_from_slice(&srt);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "SubShow",
        &[("01_Ep01.mkv", &ep1), ("02_Ep01.srt", &srt), ("03_Ep02.mkv", &ep2)],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, _) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let server = BtServer::with_in_memory_store(test_bt_config(16 << 20, 6));
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut got1 = Vec::new();
    r1.read_to_end(&mut got1).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while torr.prefetch_target_file_id() != Some(3)
        || !pieces_complete_range(&torr.cache_state().unwrap(), ep2_off, 0, ep2.len(), piece_len)
    {
        assert!(Instant::now() < deadline, "Ep02 prefetch timed out");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Open and read external subtitle file (id=2): MUST NOT cancel Ep02 prefetch!
    let mut r_sub = torr.new_reader_by_id(2).unwrap();
    let mut got_srt = Vec::new();
    r_sub.read_to_end(&mut got_srt).await.unwrap();
    assert_eq!(got_srt, srt);
    drop(r_sub);

    assert_eq!(
        torr.prefetch_target_file_id(),
        Some(3),
        "opening external .srt subtitle must NOT cancel cached next episode!"
    );
    assert!(pieces_complete_range(
        &torr.cache_state().unwrap(),
        ep2_off,
        0,
        ep2.len(),
        piece_len
    ));

    drop(r1);
    cancel.cancel();
    server.disconnect();
}
