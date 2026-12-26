//! Regression tests for corrupt zero-sending peers, paranoid single-peer mode,
//! peer banning, block alignment validation, and SHA-1-gated reads.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use librqbit_buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use librqbit_peer_protocol::extended::handshake::ExtendedHandshake;
use librqbit_peer_protocol::extended::{ExtendedMessage, PeerExtendedMessageIds};
use librqbit_peer_protocol::{Handshake, MAX_MSG_LEN, Message, Piece as WirePiece};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use tors_bt::cache::Cache;
use tors_bt::engine::scheduler::{PieceScheduler, TorrentStats};
use tors_bt::{
    BLOCK_SIZE, BtConfig, BtServer, InfoHash, PiecePriority, build_single_file_torrent_bytes,
    parse_from_bytes,
};

fn deterministic_payload(size: usize) -> Vec<u8> {
    let mut out = vec![0u8; size];
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    for chunk in out.chunks_mut(8) {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let bytes = state.to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&bytes[..n]);
    }
    // Start with recognizable Matroska EBML magic bytes.
    if out.len() >= 4 {
        out[0..4].copy_from_slice(&[0x1A, 0x45, 0xDF, 0xA3]);
    }
    out
}

async fn spawn_seeder(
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
    let (peer_hs, _) = Handshake::deserialize(&hs_in)?;
    if peer_hs.info_hash.0 != info_hash.0 {
        anyhow::bail!("wrong info hash");
    }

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
                let data_vec;
                let data: &[u8] = if corrupt_zeros {
                    data_vec = vec![0u8; rlen];
                    &data_vec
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

#[tokio::test]
async fn corrupt_zero_seeder_is_banned_and_stream_stays_clean() {
    let piece_len = 64 * 1024;
    let payload = Arc::new(deterministic_payload(piece_len * 8));
    let expected_sha = Sha256::digest(payload.as_slice()).to_vec();
    let tbytes =
        build_single_file_torrent_bytes("Se7en.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let ih = spec.info_hash;

    let cancel = CancellationToken::new();
    // 1 ultra-fast corrupt seeder serving all-zeros (mimics 92.124.215.133:20500)
    let (bad_addr, bad_reqs) = spawn_seeder(
        ih,
        Arc::clone(&payload),
        piece_len,
        *b"-qB5230-BADBADBADBAD",
        true,
        Duration::ZERO,
        cancel.clone(),
    )
    .await;
    // 2 healthy slightly slower seeders
    let (good1_addr, _) = spawn_seeder(
        ih,
        Arc::clone(&payload),
        piece_len,
        *b"-qB5100-GOOD11111111",
        false,
        Duration::from_millis(2),
        cancel.clone(),
    )
    .await;
    let (good2_addr, _) = spawn_seeder(
        ih,
        Arc::clone(&payload),
        piece_len,
        *b"-qB5140-GOOD22222222",
        false,
        Duration::from_millis(2),
        cancel.clone(),
    )
    .await;

    let cfg = BtConfig {
        cache_size: 4 * 1024 * 1024,
        preload_cache: 50,
        connections_limit: 16,
        disable_dht: true,
        disable_utp: true,
        disable_pex: true,
        enable_lpd: false,
        responsive_mode: true,
        ..Default::default()
    };
    let server = BtServer::with_in_memory_store(cfg);
    server.connect().await.unwrap();
    let torr = server.add_torrent(spec, "", "", "", "").unwrap();
    assert!(torr.got_info().await);
    // Feed corrupt seeder first so it races ahead, plus both healthy seeders.
    torr.add_peers(vec![bad_addr, good1_addr, good2_addr]);

    // Read entire file through TorrReader (responsive=true must STILL gate on SHA-1!).
    let reader_task = tokio::spawn({
        let t = Arc::clone(&torr);
        async move {
            let mut r = t.new_reader_by_id(1).unwrap();
            let mut got = Vec::new();
            r.read_to_end(&mut got).await.unwrap();
            got
        }
    });

    let got = tokio::time::timeout(Duration::from_secs(15), reader_task)
        .await
        .expect("timed out reading clean file despite healthy seeders")
        .unwrap();

    cancel.cancel();
    let got_sha = Sha256::digest(&got).to_vec();
    assert_eq!(got.len(), payload.len());
    assert_eq!(&got[0..4], &[0x1A, 0x45, 0xDF, 0xA3]);
    assert_eq!(got_sha, expected_sha, "streamed bytes were corrupted!");
    assert!(bad_reqs.load(Ordering::Relaxed) > 0, "corrupt seeder was never contacted");

    let st = torr.cache_state().unwrap();
    assert!(
        st.pieces.values().any(|p| p.completed),
        "expected verified completed pieces"
    );

    server.disconnect();
}

#[test]
fn unaligned_block_rejected_and_available_only_after_sha1() {
    let piece_len = 2 * BLOCK_SIZE;
    let payload = deterministic_payload(piece_len);
    let tbytes = build_single_file_torrent_bytes("align.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let meta = Arc::new(
        tors_bt::TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
            .unwrap(),
    );
    let cfg = BtConfig {
        cache_size: 1 << 20,
        ..Default::default()
    };
    let cache = Cache::new(spec.info_hash, piece_len as u64, payload.len() as u64, &cfg);
    let stats = Arc::new(TorrentStats::default());
    let sched = PieceScheduler::new(meta, Arc::clone(&cache), Arc::clone(&stats));
    sched.set_piece_priority(0, PiecePriority::Now);

    let p0 = cache.get_piece(0).unwrap();

    // Unaligned offset rejected
    assert_eq!(
        sched.on_block_received(1, 0, 100, &payload[100..100 + BLOCK_SIZE]),
        None
    );
    // Short block rejected
    assert_eq!(
        sched.on_block_received(1, 0, 0, &payload[..BLOCK_SIZE - 1]),
        None
    );
    assert_eq!(stats.chunks_read_useful.load(Ordering::Relaxed), 0);
    assert_eq!(p0.available_bytes_at(0, true), 0);

    // First valid block written: MUST NOT be readable yet even with responsive=true!
    assert_eq!(
        sched.on_block_received(1, 0, 0, &payload[..BLOCK_SIZE]),
        None
    );
    assert_eq!(p0.available_bytes_at(0, true), 0);
    assert_eq!(p0.available_bytes_at(0, false), 0);

    // Second valid block completes SHA-1 verification -> full piece becomes readable!
    assert_eq!(
        sched.on_block_received(1, 0, BLOCK_SIZE as u32, &payload[BLOCK_SIZE..]),
        Some(0)
    );
    assert_eq!(p0.available_bytes_at(0, true), piece_len);
    assert_eq!(p0.available_bytes_at(0, false), piece_len);
}

#[test]
fn solo_bad_peer_banned_and_paranoid_resets_mixed_contributors() {
    let piece_len = 2 * BLOCK_SIZE;
    let payload = deterministic_payload(piece_len * 2);
    let tbytes = build_single_file_torrent_bytes("ban.mkv", &payload, piece_len as u32, None);
    let spec = parse_from_bytes(&tbytes).unwrap();
    let meta = Arc::new(
        tors_bt::TorrentMetaInfo::from_info_bytes(spec.info_bytes.unwrap(), Some(spec.info_hash))
            .unwrap(),
    );
    let cfg = BtConfig {
        cache_size: 1 << 20,
        ..Default::default()
    };
    let cache = Cache::new(spec.info_hash, piece_len as u64, payload.len() as u64, &cfg);
    let stats = Arc::new(TorrentStats::default());
    let sched = PieceScheduler::new(meta, Arc::clone(&cache), Arc::clone(&stats));
    let _reader = cache.new_reader(0, payload.len() as u64, true, None).unwrap();
    cache.get_piece(0).unwrap().set_priority(PiecePriority::Now);
    sched.set_piece_priority(0, PiecePriority::Now);
    cache.get_piece(1).unwrap().set_priority(PiecePriority::Next);
    sched.set_piece_priority(1, PiecePriority::Next);

    let bad_ip: std::net::IpAddr = "92.124.215.133".parse().unwrap();
    let banned = Arc::new(std::sync::Mutex::new(Vec::new()));
    let b2 = Arc::clone(&banned);
    sched.set_ban_hook(Arc::new(move |ip| {
        b2.lock().unwrap().push(ip);
    }));
    sched.register_peer(77, SocketAddr::new(bad_ip, 20500));

    let zeros = vec![0u8; BLOCK_SIZE];
    // Solo bad peer fills piece 0 with zeros -> SHA-1 fails -> paranoid mode + peer 77 banned!
    assert_eq!(sched.on_block_received(77, 0, 0, &zeros), None);
    assert_eq!(sched.on_block_received(77, 0, BLOCK_SIZE as u32, &zeros), None);

    assert!(sched.is_paranoid());
    assert!(sched.is_peer_banned(77));
    assert_eq!(*banned.lock().unwrap(), vec![bad_ip]);
    assert_eq!(stats.pieces_dirtied_bad.load(Ordering::Relaxed), 1);
    // Priority kept for retry!
    assert_eq!(cache.get_piece(0).unwrap().priority(), PiecePriority::Now.as_i32());

    // Healthy peer 88 downloads piece 0 cleanly in paranoid mode.
    assert_eq!(sched.on_block_received(88, 0, 0, &payload[..BLOCK_SIZE]), None);
    assert_eq!(
        sched.on_block_received(88, 0, BLOCK_SIZE as u32, &payload[BLOCK_SIZE..piece_len]),
        Some(0)
    );
    assert!(!sched.is_peer_banned(88));
}

#[test]
fn preload_reader_max_end_offset_limits_prioritized_pieces() {
    let piece_len: u64 = 8 * 1024 * 1024;
    let total_len: u64 = 60 * piece_len;
    let cfg = BtConfig {
        cache_size: 500 * 1024 * 1024,
        reader_read_ahead: 95,
        connections_limit: 180,
        ..Default::default()
    };
    let cache = Cache::new(InfoHash([0xAB; 20]), piece_len, total_len, &cfg);
    let reader = cache.new_reader(0, total_len, true, None).unwrap();
    reader.set_readahead((piece_len * 4) as i64);
    reader.set_max_end_offset(23_068_672); // ~22 MiB -> pieces 0, 1, 2 only

    for pid in 0..=2 {
        let prio = cache.get_piece(pid).unwrap().priority();
        assert!(
            prio > PiecePriority::None.as_i32(),
            "expected piece {pid} to be prioritized, got {prio}"
        );
    }
    for pid in 3..60 {
        let prio = cache.get_piece(pid).unwrap().priority();
        assert_eq!(
            prio,
            PiecePriority::None.as_i32(),
            "expected piece {pid} to stay unprioritized outside max_end_offset, got {prio}"
        );
    }
}
