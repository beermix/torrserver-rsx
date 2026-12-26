//! Tests for automatic background prefetching of the next playlist episode.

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
        st = st.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let b = st.to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&b[..n]);
    }
    out
}

async fn spawn_seeder(
    info_hash: InfoHash,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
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
                        let _ = serve_seeder(stream, info_hash, pl, piece_length, r, c).await;
                    });
                }
            }
        }
    });
    (addr, reqs)
}

async fn serve_seeder(
    mut stream: TcpStream,
    info_hash: InfoHash,
    payload: Arc<Vec<u8>>,
    piece_length: usize,
    reqs: Arc<AtomicUsize>,
    cancel: CancellationToken,
) -> anyhow::Result<()> {
    let mut hs_in = [0u8; 68];
    stream.read_exact(&mut hs_in).await?;
    let our_hs = Handshake::new(info_hash.to_id20(), Id20::new(*b"-qB5100-PREFETCHSEED"));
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
            let abs = (req.index as usize) * piece_length + (req.begin as usize);
            let rlen = req.length as usize;
            if abs + rlen <= payload.len() {
                let wp = WirePiece::from_data(req.index, req.begin, &payload[abs..abs + rlen]);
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
    // Sample video after last episode must be skipped
    assert_eq!(find_next_playlist_file(&show, 4).map(|f| f.api_id), None);
    // Subtitle file returns None
    assert_eq!(find_next_playlist_file(&show, 2).map(|f| f.api_id), None);

    // Single-file movie
    let movie = vec![fi(1, "Movie.mkv", 20 << 30)];
    assert_eq!(find_next_playlist_file(&movie, 1).map(|f| f.api_id), None);

    // Audio album skips non-audio cover/cue files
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
    let (seeder, _) = spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let cfg = BtConfig {
        cache_size: 8 * 1024 * 1024,
        preload_cache: 25,
        connections_limit: 8,
        disable_dht: true,
        disable_utp: true,
        disable_pex: true,
        enable_lpd: false,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Simulate player MKV Cues probe at 0:00: seek to 95% and read only 16 KiB (< min_read 5% = 51 KiB).
    let mut r = torr.new_reader_by_id(1).unwrap();
    let probe_off = (ep1.len() * 95) / 100;
    r.seek(SeekFrom::Start(probe_off as u64)).await.unwrap();
    let mut small = vec![0u8; 16 * 1024];
    r.read_exact(&mut small).await.unwrap();

    // Wait > 1 watchdog tick while keeping the reader open at 99%.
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
async fn end_of_episode_prefetches_next_head_and_tail_for_instant_switch() {
    let piece_len = 64 * 1024;
    // 14 MiB per Ep02 so head (3.2 MiB) and tail (6..14 MiB) are truly distinct windows (> 8 MiB).
    let ep1 = pattern_bytes(piece_len * 20, 11);
    let srt = b"1\n00:00:01,000 --> 00:00:02,000\nHello\n".to_vec();
    let ep2 = pattern_bytes(14 * 1024 * 1024, 22);
    let ep3 = pattern_bytes(piece_len * 16, 33);
    let sample = pattern_bytes(piece_len * 2, 44);

    let mut payload = Vec::new();
    let ep1_off = 0usize;
    payload.extend_from_slice(&ep1);
    let srt_off = payload.len();
    payload.extend_from_slice(&srt);
    let ep2_off = payload.len();
    payload.extend_from_slice(&ep2);
    let ep3_off = payload.len();
    payload.extend_from_slice(&ep3);
    payload.extend_from_slice(&sample);
    let _ = (ep1_off, srt_off, ep3_off);
    let payload = Arc::new(payload);

    let tbytes = build_multi_file_torrent_bytes(
        "Series",
        &[
            ("01_Ep01.mkv", &ep1),
            ("02_Ep01.srt", &srt),
            ("03_Ep02.mkv", &ep2),
            ("04_Ep03.mkv", &ep3),
            ("Sample/sample.mkv", &sample),
        ],
        piece_len as u32,
    );
    let spec = parse_from_bytes(&tbytes).unwrap();
    let cancel = CancellationToken::new();
    let (seeder, seeder_reqs) =
        spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    // 32 MiB cache, preload_cache = 35% -> 11.2 MiB budget (head = 3.2 MiB, tail = 8 MiB).
    let cfg = BtConfig {
        cache_size: 32 * 1024 * 1024,
        preload_cache: 35,
        connections_limit: 16,
        disable_dht: true,
        disable_utp: true,
        disable_pex: true,
        enable_lpd: false,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Verify sorted IDs: 1=Ep01, 2=Ep01.srt, 3=Ep02, 4=Ep03, 5=sample
    let meta = torr.meta().unwrap();
    assert_eq!(meta.find_file_by_id(1).unwrap().path, "Series/01_Ep01.mkv");
    assert_eq!(meta.find_file_by_id(3).unwrap().path, "Series/03_Ep02.mkv");
    assert_eq!(meta.find_file_by_id(4).unwrap().path, "Series/04_Ep03.mkv");

    // Stream Ep01 sequentially past 85%.
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let target = (ep1.len() * 90) / 100;
    let mut buf = vec![0u8; 64 * 1024];
    let mut got = 0usize;
    while got < target {
        let n = r1.read(&mut buf).await.unwrap();
        assert!(n > 0);
        got += n;
    }

    // Expected Ep02 head (3.2 MiB) & tail (last 8 MiB) piece ranges.
    let size: u64 = ((32u64 * 1024 * 1024) as f64 * 0.35) as u64;
    let start_end: u64 = 8 << 20;
    let head_end = size - start_end;
    let tail_start = (ep2.len() as u64) - start_end;
    let head_first = ep2_off / piece_len;
    let head_last = (ep2_off + head_end as usize - 1) / piece_len;
    let tail_first = (ep2_off + tail_start as usize) / piece_len;
    let tail_last = (ep2_off + ep2.len() - 1) / piece_len;

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if torr.prefetch_target_file_id() == Some(3) {
            let cs = torr.cache_state().unwrap();
            let head_ok = (head_first..=head_last)
                .all(|p| cs.pieces.get(&(p as i32)).is_some_and(|st| st.completed));
            let tail_ok = (tail_first..=tail_last)
                .all(|p| cs.pieces.get(&(p as i32)).is_some_and(|st| st.completed));
            if head_ok && tail_ok {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for Ep02 head+tail prefetch (target={:?})",
            torr.prefetch_target_file_id()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Status must stay TorrentWorking (never flip to TorrentPreload during background prefetch).
    assert_eq!(torr.stat(), TorrentStat::TorrentWorking);

    // No cascade: Ep03 middle/tail must NOT be downloaded.
    let cs = torr.cache_state().unwrap();
    let ep3_mid_piece = ((ep3_off + ep3.len() / 2) / piece_len) as i32;
    assert!(
        cs.pieces.get(&ep3_mid_piece).is_none_or(|p| !p.completed),
        "Ep03 must not be prefetched while playing Ep01"
    );

    // Record seeder requests right before switching to Ep02.
    drop(r1);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let reqs_before = seeder_reqs.load(Ordering::Relaxed);

    // Switch to Ep02: preload + head/tail reads must hit RAM cache with zero new network requests!
    let t0 = Instant::now();
    torr.preload(3, size as i64).await;
    let preload_dt = t0.elapsed();
    assert!(
        preload_dt < Duration::from_millis(250),
        "Ep02 preload should be instant from cache, took {preload_dt:?}"
    );

    let mut r2 = torr.new_reader_by_id(3).unwrap();
    let mut got_head = vec![0u8; head_end as usize];
    r2.read_exact(&mut got_head).await.unwrap();
    assert_eq!(got_head, ep2[..head_end as usize]);

    r2.seek(SeekFrom::Start(tail_start)).await.unwrap();
    let mut got_tail = vec![0u8; start_end as usize];
    r2.read_exact(&mut got_tail).await.unwrap();
    assert_eq!(got_tail, ep2[tail_start as usize..]);

    let reqs_after = seeder_reqs.load(Ordering::Relaxed);
    assert_eq!(
        reqs_after, reqs_before,
        "switching to prefetched Ep02 must not issue new block requests to seeder"
    );

    cancel.cancel();
    server.disconnect();
}

#[test]
fn prefetch_priority_never_starves_foreground_reader_and_survives_eviction() {
    let piece_len: u64 = 1 << 20;
    let total_pieces = 20usize;
    let cfg = BtConfig {
        cache_size: 8 << 20, // 8 pieces
        reader_read_ahead: 95,
        connections_limit: 16,
        ..Default::default()
    };
    let cache = Cache::new(InfoHash([0x5A; 20]), piece_len, (total_pieces as u64) * piece_len, &cfg);

    // Foreground reader on Ep01 (pieces 0..10), prefetch reader on Ep02 (pieces 10..20, capped at 2 pieces).
    let mut fg = cache.new_reader(0, 10 * piece_len, true, None).unwrap();
    fg.set_file_id(1);
    fg.set_readahead((4 * piece_len) as i64);

    let pf = cache
        .new_prefetch_reader(2, 10 * piece_len, 10 * piece_len, 0, 2 * piece_len, true)
        .unwrap();

    // Foreground piece 0 must be Now, piece 1 must be Next.
    assert_eq!(cache.get_piece(0).unwrap().priority(), PiecePriority::Now.as_i32());
    assert_eq!(cache.get_piece(1).unwrap().priority(), PiecePriority::Next.as_i32());
    // Foreground window must NOT be halved by the prefetch reader (8 pieces => piece 5 still prioritized).
    assert!(cache.get_piece(5).unwrap().priority() > PiecePriority::None.as_i32());
    // Prefetch pieces 10 and 11 must strictly be Normal (never Now/Next/Readahead/High).
    assert_eq!(cache.get_piece(10).unwrap().priority(), PiecePriority::Normal.as_i32());
    assert_eq!(cache.get_piece(11).unwrap().priority(), PiecePriority::Normal.as_i32());
    // Outside prefetch cap stays None.
    assert_eq!(cache.get_piece(12).unwrap().priority(), PiecePriority::None.as_i32());
    // Foreground reader count ignores background prefetch reader.
    assert_eq!(cache.foreground_readers_count(), 1);
    drop(pf);

    // Fill cache past capacity: pieces 2..9 (unprotected old) + protected prefetch pieces 10..11.
    let data = vec![0x77u8; piece_len as usize];
    let arc_cache = Arc::clone(&cache);
    for pid in 0..12usize {
        arc_cache.write_block(pid, 0, &data).unwrap();
        arc_cache.mark_piece_complete(pid);
    }
    cache.set_prefetch_protected(vec![PieceRange {
        start: 10,
        end: 11,
        file_offset: 10 * piece_len,
        file_length: 10 * piece_len,
    }]);
    // Move foreground reader away so eviction has plenty of candidates.
    fg.seek_sync(SeekFrom::Start(0)).unwrap();
    cache.clean_pieces();

    assert!(cache.is_piece_complete(10), "protected prefetch piece 10 must survive eviction");
    assert!(cache.is_piece_complete(11), "protected prefetch piece 11 must survive eviction");

    cache.clear_prefetch_protected();
    assert!(cache.prefetch_protected_ranges().is_empty());
}

#[tokio::test]
async fn jump_to_other_episode_cancels_prefetch_and_last_episode_noop() {
    let piece_len = 64 * 1024;
    let ep1 = pattern_bytes(piece_len * 10, 101);
    let ep2 = pattern_bytes(piece_len * 10, 202);
    let ep3 = pattern_bytes(piece_len * 10, 303);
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
    let (seeder, _) = spawn_seeder(spec.info_hash, Arc::clone(&payload), piece_len, cancel.clone()).await;

    let cfg = BtConfig {
        cache_size: 8 * 1024 * 1024,
        preload_cache: 25,
        connections_limit: 8,
        disable_dht: true,
        disable_utp: true,
        disable_pex: true,
        enable_lpd: false,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    torr.add_peers([seeder]);

    // Read Ep01 past 85% to trigger prefetch of Ep02.
    let mut r1 = torr.new_reader_by_id(1).unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    let mut got = 0usize;
    while got < (ep1.len() * 90) / 100 {
        got += r1.read(&mut buf).await.unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    while torr.prefetch_target_file_id() != Some(2) {
        assert!(Instant::now() < deadline, "expected Ep02 prefetch to trigger");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Jump directly to Ep03 (skipping Ep02): prefetch must be cancelled and cleared.
    drop(r1);
    let mut r3 = torr.new_reader_by_id(3).unwrap();
    assert_eq!(torr.prefetch_target_file_id(), None);

    // Finish reading last episode (Ep03) past 90%: no panic, prefetch target stays None.
    let mut got3 = 0usize;
    while got3 < (ep3.len() * 92) / 100 {
        got3 += r3.read(&mut buf).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(torr.prefetch_target_file_id(), None);

    drop(r3);
    cancel.cancel();
    server.disconnect();
}
