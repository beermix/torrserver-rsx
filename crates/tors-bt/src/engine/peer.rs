//! Pure-Rust BitTorrent peer wire protocol handler:
//! BEP 3 (Core), BEP 6 (Fast), BEP 10 (Extended Handshake), BEP 9 (`ut_metadata`),
//! BEP 11 (`ut_pex`), pipelined block requests, upload seeding, and rate limiting.

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use bytes::{Bytes, BytesMut};
use librqbit_buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use librqbit_peer_protocol::extended::ut_metadata::{UtMetadata, UtMetadataData};
use librqbit_peer_protocol::extended::{ExtendedMessage, PeerExtendedMessageIds};
use librqbit_peer_protocol::{Handshake, MAX_MSG_LEN, Message, Piece as WirePiece, Request};
use librqbit_utp::UtpStream;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{Notify, broadcast, mpsc};
use tokio_util::sync::CancellationToken;

use crate::cache::BLOCK_SIZE;
use crate::engine::mse::MseStream;
use crate::engine::scheduler::{BlockRequest, MetadataAssembler, PieceScheduler, TorrentStats};
use crate::link::{InfoHash, TorrentMetaInfo};
use crate::utils::TokenBucket;

const MAX_INFLIGHT_REQUESTS: usize = 128;
const MIN_INFLIGHT_REQUESTS: usize = 8;
const INITIAL_INFLIGHT_REQUESTS: usize = 16;
const INFLIGHT_CANCEL_TIMEOUT: Duration = Duration::from_secs(6);
const CHOKE_EVICT_AFTER: Duration = Duration::from_secs(20);
const IDLE_CHOKE_EVICT_AFTER: Duration = Duration::from_secs(45);
const SNUB_EVICT_AFTER: Duration = Duration::from_secs(10);
const HARD_SNUB_EVICT_AFTER: Duration = Duration::from_secs(15);
const MAX_BUFFERED_FRAME_BURST: usize = 8;
/// Read buffer sized for ~4 pipelined 16 KiB Piece frames per recv() syscall so
/// `try_next_buffered()` bursts work without 4 KiB + 12 KiB split syscalls.
const FRAME_READ_BUFFER_CAP: usize = 64 * 1024;
const MAX_FRAME_LEN: usize = 2 * 1024 * 1024;
const CLIENT_VERSION: &str = "qBittorrent/4.3.9";

/// Unified peer transport over TCP, uTP, or BEP 8 MSE/PE encrypted stream.
pub enum PeerStream {
    Tcp(TcpStream),
    Utp(UtpStream),
    Mse(Box<MseStream<PeerStream>>),
}

impl AsyncRead for PeerStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Self::Utp(s) => Pin::new(s).poll_read(cx, buf),
            Self::Mse(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            Self::Utp(s) => Pin::new(s).poll_write(cx, buf),
            Self::Mse(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_flush(cx),
            Self::Utp(s) => Pin::new(s).poll_flush(cx),
            Self::Mse(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Self::Utp(s) => Pin::new(s).poll_shutdown(cx),
            Self::Mse(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Cancel-safe BitTorrent wire frame reader backed by `BytesMut` + `read_buf`.
///
/// Safe to use inside `tokio::select!` alongside timers and wakeups: if a poll is
/// cancelled mid-frame, all previously read bytes remain buffered in `self.buf`.
pub struct FrameReader {
    buf: BytesMut,
}

impl FrameReader {
    pub fn new() -> Self {
        Self {
            buf: BytesMut::with_capacity(FRAME_READ_BUFFER_CAP),
        }
    }

    /// Non-blocking pop of a complete frame already buffered in `self.buf`.
    pub fn try_next_buffered(&mut self) -> Option<Result<(usize, Bytes)>> {
        if self.buf.len() < 4 {
            return None;
        }
        let len = u32::from_be_bytes(self.buf[0..4].try_into().unwrap()) as usize;
        if len > MAX_FRAME_LEN {
            return Some(Err(anyhow::anyhow!("peer sent oversized frame: {len} bytes")));
        }
        let total = 4 + len;
        if self.buf.len() >= total {
            Some(Ok((len, self.buf.split_to(total).freeze())))
        } else {
            None
        }
    }

    /// Reads the next complete frame (4-byte length prefix + payload).
    /// Returns `(payload_len, frame_bytes)` where `payload_len == 0` for KeepAlive.
    pub async fn next_frame<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
    ) -> Result<(usize, Bytes)> {
        loop {
            if let Some(res) = self.try_next_buffered() {
                return res;
            }
            if self.buf.len() >= 4 {
                let len = u32::from_be_bytes(self.buf[0..4].try_into().unwrap()) as usize;
                let total = (4 + len).max(FRAME_READ_BUFFER_CAP);
                if self.buf.capacity() < total {
                    self.buf.reserve(total - self.buf.len());
                }
            } else if self.buf.capacity() < FRAME_READ_BUFFER_CAP {
                self.buf.reserve(FRAME_READ_BUFFER_CAP - self.buf.len());
            }

            let n = stream.read_buf(&mut self.buf).await?;
            if n == 0 {
                bail!("early eof");
            }
        }
    }
}

impl Default for FrameReader {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared torrent context handed to each peer connection task.
pub struct PeerContext {
    pub peer_id_num: u64,
    pub info_hash: InfoHash,
    pub our_peer_id: [u8; 20],
    pub listen_port: u16,
    pub connections_limit: usize,
    pub disable_upload: bool,
    pub disable_pex: bool,
    pub dl_limiter: Option<Arc<TokenBucket>>,
    pub ul_limiter: Option<Arc<TokenBucket>>,
    pub stats: Arc<TorrentStats>,
    pub metadata_assembler: Arc<MetadataAssembler>,
    pub get_scheduler: Arc<dyn Fn() -> Option<Arc<PieceScheduler>> + Send + Sync>,
    pub get_info_bytes: Arc<dyn Fn() -> Option<Arc<[u8]>> + Send + Sync>,
    pub on_metadata_resolved: Arc<dyn Fn(Arc<[u8]>) + Send + Sync>,
    pub on_pex_peers: mpsc::UnboundedSender<SocketAddr>,
    pub got_info_notify: Arc<Notify>,
    pub have_tx: broadcast::Sender<u32>,
    pub cancel: CancellationToken,
}

/// Performs BitTorrent handshake and runs the peer wire session until disconnect or cancel.
pub async fn run_peer_session(
    stream: PeerStream,
    remote_addr: SocketAddr,
    pre_read_handshake: Option<Handshake>,
    ctx: PeerContext,
) -> Result<()> {
    run_peer_session_tracked(stream, remote_addr, pre_read_handshake, ctx, None).await
}

/// Same as `run_peer_session`, optionally counting valid peer wire messages received on this connection.
pub(crate) async fn run_peer_session_tracked(
    mut stream: PeerStream,
    remote_addr: SocketAddr,
    pre_read_handshake: Option<Handshake>,
    ctx: PeerContext,
    peer_msgs_in: Option<&AtomicU64>,
) -> Result<()> {
    let mut hs_buf = [0u8; 68];
    let mut our_hs = Handshake::new(ctx.info_hash.to_id20(), Id20::new(ctx.our_peer_id));
    // Advertise BEP 6 Fast extension (0x04) + BEP 5 DHT (0x01) + BEP 10 Extended (1 << 20).
    our_hs.reserved |= 0x05;
    let _ = our_hs.serialize_unchecked_len(&mut hs_buf);

    let peer_hs = if let Some(h) = pre_read_handshake {
        // Incoming peer already sent its handshake; reply with ours.
        stream.write_all(&hs_buf).await?;
        stream.flush().await?;
        h
    } else {
        // Outgoing connection: send our handshake first, then read peer's 68-byte handshake.
        stream.write_all(&hs_buf).await?;
        stream.flush().await?;
        let mut peer_buf = [0u8; 68];
        tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut peer_buf))
            .await
            .map_err(|_| anyhow::anyhow!("handshake timeout with {remote_addr}"))??;
        let (h, _) = Handshake::deserialize(&peer_buf)
            .map_err(|e| anyhow::anyhow!("invalid handshake from {remote_addr}: {e}"))?;
        h
    };

    if peer_hs.info_hash.0 != ctx.info_hash.0 {
        bail!("peer {remote_addr} sent mismatched info_hash");
    }
    if peer_hs.peer_id.0 == ctx.our_peer_id {
        bail!("self-connection to {remote_addr}");
    }
    if let Some(cnt) = peer_msgs_in {
        cnt.fetch_add(1, Ordering::Relaxed);
    }

    ctx.stats.active_peers.fetch_add(1, Ordering::Relaxed);
    tracing::debug!(
        "peer {remote_addr} handshake OK ext={} fast={} ih={}",
        peer_hs.supports_extended(),
        peer_hs.reserved & 0x04 != 0,
        ctx.info_hash
    );
    struct ActiveGuard {
        stats: Arc<TorrentStats>,
        was_seeder: bool,
        was_unchoked: bool,
        sched: Option<Arc<PieceScheduler>>,
        peer_id_num: u64,
    }
    impl ActiveGuard {
        fn set_unchoked(&mut self, unchoked: bool) {
            if self.was_unchoked != unchoked {
                self.was_unchoked = unchoked;
                if unchoked {
                    self.stats.unchoked_peers.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.stats.unchoked_peers.fetch_sub(1, Ordering::Relaxed);
                }
            }
        }
    }
    impl HasSeederFlag for ActiveGuard {
        fn is_seeder(&self) -> bool {
            self.was_seeder
        }
        fn mark_seeder(&mut self) {
            if !self.was_seeder {
                self.was_seeder = true;
                self.stats.connected_seeders.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    impl Drop for ActiveGuard {
        fn drop(&mut self) {
            self.stats.active_peers.fetch_sub(1, Ordering::Relaxed);
            if self.was_seeder {
                self.stats.connected_seeders.fetch_sub(1, Ordering::Relaxed);
            }
            if self.was_unchoked {
                self.stats.unchoked_peers.fetch_sub(1, Ordering::Relaxed);
            }
            if let Some(ref s) = self.sched {
                s.release_peer_inflight(self.peer_id_num);
                s.unregister_peer(self.peer_id_num);
            }
        }
    }

    let initial_sched = (ctx.get_scheduler)();
    if let Some(ref s) = initial_sched {
        s.register_peer(ctx.peer_id_num, remote_addr);
    }
    let mut active_guard = ActiveGuard {
        stats: Arc::clone(&ctx.stats),
        was_seeder: false,
        was_unchoked: false,
        sched: initial_sched,
        peer_id_num: ctx.peer_id_num,
    };

    let mut out_buf = vec![0u8; MAX_MSG_LEN + 64];
    let mut peer_ext_ids = PeerExtendedMessageIds::default();

    // Send BEP 10 extended handshake if peer supports it.
    // Built directly to avoid `librqbit-bencode` rejecting `ut_pex: None` when `DisablePEX=true`.
    if peer_hs.supports_extended() {
        let info_len = (ctx.get_info_bytes)().map(|b| b.len());
        let frame = build_extended_handshake_frame(ctx.listen_port, info_len, ctx.disable_pex);
        stream.write_all(&frame).await?;
    }

    // Send our bitfield if we already have metadata and any completed pieces.
    if let Some(ref sched) = active_guard.sched {
        let bf = sched.our_bitfield();
        if bf.iter().any(|&b| b != 0) {
            let msg = Message::Bitfield(ByteBuf(&bf));
            let sz = msg.serialize(&mut out_buf, &|| peer_ext_ids)?;
            stream.write_all(&out_buf[..sz]).await?;
        }
    }
    if !ctx.disable_upload {
        let sz = Message::Unchoke.serialize(&mut out_buf, &|| peer_ext_ids)?;
        stream.write_all(&out_buf[..sz]).await?;
    }
    stream.flush().await?;

    let mut peer_choking = true;
    let mut am_interested = false;
    let mut peer_has: Vec<bool> = active_guard
        .sched
        .as_ref()
        .map(|s| vec![false; s.meta().piece_count()])
        .unwrap_or_default();
    let mut peer_raw_bitfield: Option<Vec<u8>> = None;
    let mut peer_have_all = false;
    let mut pending_haves: Vec<u32> = Vec::new();
    let mut peer_inflight: HashMap<BlockRequest, Instant> = HashMap::new();
    let mut peer_reqq: usize = MAX_INFLIGHT_REQUESTS;
    let mut metadata_requested = false;
    let mut write_batch: Vec<u8> = Vec::with_capacity(4096);
    let mut ewma_bps: f64 = 0.0;
    let mut bytes_since_ewma: usize = 0;
    let mut last_ewma_at = Instant::now();
    let mut last_useful_block_at = Instant::now();
    let mut choked_since: Option<Instant> = Some(Instant::now());
    let mut timed_out_cancels: u64 = 0;
    let mut last_cancel_work_ver: Option<u64> = None;
    let mut last_cancel_scan = Instant::now();

    let mut have_rx = ctx.have_tx.subscribe();
    let mut keepalive_interval = tokio::time::interval(Duration::from_secs(90));
    keepalive_interval.tick().await;
    let mut tick_interval = tokio::time::interval(Duration::from_millis(150));
    tick_interval.tick().await;

    let mut frame_reader = FrameReader::new();

    loop {
        // Attach scheduler if metadata was resolved since last iteration.
        if active_guard.sched.is_none()
            && let Some(sched) = (ctx.get_scheduler)()
        {
            let count = sched.meta().piece_count();
            peer_has = vec![peer_have_all; count];
            if let Some(raw_bf) = peer_raw_bitfield.take() {
                apply_bitfield(&raw_bf, &mut peer_has);
            }
            for idx in pending_haves.drain(..) {
                if let Some(slot) = peer_has.get_mut(idx as usize) {
                    *slot = true;
                }
            }
            update_seeder_flag(&peer_has, &mut active_guard);
            sched.register_peer(ctx.peer_id_num, remote_addr);
            active_guard.sched = Some(sched);
        }

        if active_guard
            .sched
            .as_ref()
            .is_some_and(|s| s.is_peer_banned(ctx.peer_id_num))
        {
            return Ok(());
        }

        // Request BEP 9 metadata pieces if we still lack metadata and peer supports ut_metadata.
        if active_guard.sched.is_none()
            && peer_ext_ids.ut_metadata.is_some()
            && !metadata_requested
        {
            let mut sent_any = false;
            for _ in 0..4 {
                if let Some(piece) = ctx.metadata_assembler.next_piece_to_request() {
                    let msg = Message::Extended(ExtendedMessage::UtMetadata(
                        UtMetadata::Request(piece),
                    ));
                    if let Ok(sz) = msg.serialize(&mut out_buf, &|| peer_ext_ids) {
                        stream.write_all(&out_buf[..sz]).await?;
                        sent_any = true;
                    }
                } else {
                    break;
                }
            }
            if sent_any {
                stream.flush().await?;
                metadata_requested = true;
            }
        }

        // Record scheduler work version BEFORE checking cancel/interest/pick_blocks to avoid lost wakeups.
        let work_ver = active_guard.sched.as_ref().map(|s| s.work_version());

        // Cancel stale or timed-out in-flight requests, then update interest & pipeline block requests.
        if let Some(ref sched) = active_guard.sched {
            let now = Instant::now();
            let ewma_dt = now.duration_since(last_ewma_at).as_secs_f64();
            if ewma_dt >= 0.25 {
                let inst_bps = (bytes_since_ewma as f64) / ewma_dt;
                ewma_bps = if ewma_bps == 0.0 {
                    inst_bps
                } else {
                    0.65 * ewma_bps + 0.35 * inst_bps
                };
                bytes_since_ewma = 0;
                last_ewma_at = now;
                if ewma_bps > 0.0 {
                    sched.report_peer_speed(ctx.peer_id_num, ewma_bps);
                }
            }

            // Evict snubbed peers (which poison Now seeks) and long-choked peers when candidates wait.
            let active_now = ctx.stats.active_peers.load(Ordering::Relaxed) as usize;
            let has_pending = ctx.stats.pending_peers.load(Ordering::Relaxed) > 0;
            let near_limit =
                ctx.connections_limit > 0 && active_now >= (ctx.connections_limit * 9) / 10;
            let snubbed = am_interested
                && !peer_choking
                && timed_out_cancels > 0
                && now.duration_since(last_useful_block_at)
                    >= if has_pending {
                        SNUB_EVICT_AFTER
                    } else {
                        HARD_SNUB_EVICT_AFTER
                    };
            let choked_too_long = has_pending
                && choked_since.is_some_and(|t| {
                    let age = now.duration_since(t);
                    (near_limit && age >= CHOKE_EVICT_AFTER)
                        || (active_now >= 30 && age >= IDLE_CHOKE_EVICT_AFTER)
                });
            if choked_too_long || snubbed {
                tracing::debug!(
                    "evicting {} peer {remote_addr} to free slot for healthier peers",
                    if choked_too_long { "choked" } else { "snubbed" }
                );
                return Ok(());
            }

            write_batch.clear();
            if !peer_inflight.is_empty()
                && (last_cancel_work_ver != work_ver
                    || now.duration_since(last_cancel_scan) >= Duration::from_millis(150))
            {
                last_cancel_work_ver = work_ver;
                last_cancel_scan = now;
                let to_cancel = sched.collect_and_release_stale_blocks(
                    ctx.peer_id_num,
                    &peer_inflight,
                    now,
                    INFLIGHT_CANCEL_TIMEOUT,
                );
                for (req, was_timeout) in to_cancel {
                    peer_inflight.remove(&req);
                    if was_timeout {
                        timed_out_cancels += 1;
                    }
                    let wire_req = Request::new(req.piece, req.begin, req.length);
                    let sz = Message::Cancel(wire_req).serialize(&mut out_buf, &|| peer_ext_ids)?;
                    write_batch.extend_from_slice(&out_buf[..sz]);
                }
            }

            let want = sched.is_interested_in(&peer_has);
            if want && !am_interested {
                let sz = Message::Interested.serialize(&mut out_buf, &|| peer_ext_ids)?;
                write_batch.extend_from_slice(&out_buf[..sz]);
                am_interested = true;
            } else if !want && am_interested {
                let sz = Message::NotInterested.serialize(&mut out_buf, &|| peer_ext_ids)?;
                write_batch.extend_from_slice(&out_buf[..sz]);
                am_interested = false;
            }

            if !peer_choking && am_interested {
                let cap = peer_reqq.min(MAX_INFLIGHT_REQUESTS);
                let target_depth = if ewma_bps <= 0.0 {
                    INITIAL_INFLIGHT_REQUESTS.min(cap)
                } else {
                    (((ewma_bps * 0.22) / (BLOCK_SIZE as f64)).round() as usize)
                        .clamp(MIN_INFLIGHT_REQUESTS, cap)
                };
                let avail_slots = target_depth.saturating_sub(peer_inflight.len());
                if avail_slots > 0 {
                    let blocks = sched.pick_blocks(
                        ctx.peer_id_num,
                        &peer_has,
                        &peer_inflight,
                        avail_slots,
                    );
                    for b in blocks {
                        let req = Request::new(b.piece, b.begin, b.length);
                        let sz = Message::Request(req).serialize(&mut out_buf, &|| peer_ext_ids)?;
                        write_batch.extend_from_slice(&out_buf[..sz]);
                        peer_inflight.insert(b, now);
                    }
                }
            }

            if !write_batch.is_empty() {
                stream.write_all(&write_batch).await?;
                stream.flush().await?;
            }
        }

        let work_sched = active_guard.sched.clone();

        tokio::select! {
            _ = ctx.cancel.cancelled() => return Ok(()),
            _ = ctx.got_info_notify.notified(), if active_guard.sched.is_none() => {
                continue;
            }
            _ = async {
                if let Some(ref s) = work_sched {
                    let n = s.work_notifier();
                    let fut = n.notified();
                    tokio::pin!(fut);
                    fut.as_mut().enable();
                    if Some(s.work_version()) != work_ver {
                        return;
                    }
                    fut.await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                continue;
            }
            Ok(have_piece) = have_rx.recv() => {
                let sz = Message::Have(have_piece).serialize(&mut out_buf, &|| peer_ext_ids)?;
                stream.write_all(&out_buf[..sz]).await?;
                stream.flush().await?;
                continue;
            }
            _ = keepalive_interval.tick() => {
                let sz = Message::KeepAlive.serialize(&mut out_buf, &|| peer_ext_ids)?;
                stream.write_all(&out_buf[..sz]).await?;
                stream.flush().await?;
                continue;
            }
            _ = tick_interval.tick() => {
                // Re-check metadata retries or timed-out block requests periodically.
                metadata_requested = false;
                continue;
            }
            res = frame_reader.next_frame(&mut stream) => {
                let mut current_frame = Some(res?);
                let mut burst_count = 0usize;
                while let Some((len, frame_buf)) = current_frame.take() {
                    burst_count += 1;
                    let mut stop_burst = false;
                    if len == 0 {
                        // KeepAlive
                    } else {
                        let msg_id = frame_buf[4];
                        // Handle BEP 5 DHT Port (msg_id == 9) and BEP 6 Fast extension (13..=17) directly.
                        let fast_handled = match msg_id {
                            9 if len == 3 => true,
                            14 if len == 1 => {
                                // HaveAll
                                peer_have_all = true;
                                for slot in &mut peer_has {
                                    *slot = true;
                                }
                                update_seeder_flag(&peer_has, &mut active_guard);
                                true
                            }
                            15 if len == 1 => {
                                // HaveNone
                                peer_have_all = false;
                                for slot in &mut peer_has {
                                    *slot = false;
                                }
                                true
                            }
                            16 if len == 13 => {
                                // RejectRequest
                                let idx = u32::from_be_bytes(frame_buf[5..9].try_into().unwrap());
                                let begin = u32::from_be_bytes(frame_buf[9..13].try_into().unwrap());
                                let length = u32::from_be_bytes(frame_buf[13..17].try_into().unwrap());
                                let req = BlockRequest {
                                    piece: idx,
                                    begin,
                                    length,
                                };
                                peer_inflight.remove(&req);
                                if let Some(ref sched) = active_guard.sched {
                                    sched.release_single_block(ctx.peer_id_num, &req);
                                }
                                true
                            }
                            13 | 17 => true,
                            _ => false,
                        };

                        if !fast_handled {
                            match Message::deserialize(&frame_buf[..4 + len], &[]) {
                                Err(e) => {
                                    tracing::debug!("peer {remote_addr} message parse error: {e}");
                                }
                                Ok((msg, _)) => match msg {
                                    Message::KeepAlive => {}
                                    Message::Choke => {
                                        peer_choking = true;
                                        active_guard.set_unchoked(false);
                                        choked_since.get_or_insert_with(Instant::now);
                                        peer_inflight.clear();
                                        if let Some(ref sched) = active_guard.sched {
                                            sched.release_peer_inflight(ctx.peer_id_num);
                                        }
                                        stop_burst = true;
                                    }
                                    Message::Unchoke => {
                                        peer_choking = false;
                                        active_guard.set_unchoked(true);
                                        choked_since = None;
                                        last_useful_block_at = Instant::now();
                                        stop_burst = true;
                                    }
                                    Message::Interested | Message::NotInterested => {}
                                    Message::Have(piece_idx) => {
                                        if let Some(slot) = peer_has.get_mut(piece_idx as usize) {
                                            *slot = true;
                                            update_seeder_flag(&peer_has, &mut active_guard);
                                        } else {
                                            pending_haves.push(piece_idx);
                                        }
                                    }
                                    Message::Bitfield(bf) => {
                                        if peer_has.is_empty() {
                                            peer_raw_bitfield = Some(bf.0.to_vec());
                                        } else {
                                            apply_bitfield(bf.0, &mut peer_has);
                                            update_seeder_flag(&peer_has, &mut active_guard);
                                        }
                                    }
                                    Message::Piece(piece) => {
                                        let (b0, b1) = piece.data();
                                        let total_data_len = b0.len() + b1.len();
                                        bytes_since_ewma += total_data_len;
                                        last_useful_block_at = Instant::now();
                                        if let Some(ref limiter) = ctx.dl_limiter {
                                            limiter.consume(total_data_len).await;
                                        }
                                        peer_inflight.remove(&BlockRequest {
                                            piece: piece.index,
                                            begin: piece.begin,
                                            length: total_data_len as u32,
                                        });
                                        if let Some(ref sched) = active_guard.sched {
                                            let completed = if b1.is_empty() {
                                                sched.on_block_received(
                                                    ctx.peer_id_num,
                                                    piece.index,
                                                    piece.begin,
                                                    b0,
                                                )
                                            } else {
                                                let mut combined =
                                                    Vec::with_capacity(total_data_len);
                                                combined.extend_from_slice(b0);
                                                combined.extend_from_slice(b1);
                                                sched.on_block_received(
                                                    ctx.peer_id_num,
                                                    piece.index,
                                                    piece.begin,
                                                    &combined,
                                                )
                                            };
                                            if let Some(done_idx) = completed {
                                                let _ = ctx.have_tx.send(done_idx);
                                                stop_burst = true;
                                            }
                                            if sched.is_peer_banned(ctx.peer_id_num) {
                                                return Ok(());
                                            }
                                        }
                                    }
                                    Message::Request(req) => {
                                        if !ctx.disable_upload
                                            && req.length > 0
                                            && (req.length as usize) <= 64 * 1024
                                            && let Some(ref sched) = active_guard.sched
                                        {
                                            let mut block = vec![0u8; req.length as usize];
                                            if let Some(n) =
                                                sched.cache().read_complete_piece_range(
                                                    req.index as usize,
                                                    req.begin as usize,
                                                    &mut block,
                                                )
                                                && n == block.len()
                                            {
                                                if let Some(ref limiter) = ctx.ul_limiter {
                                                    limiter.consume(n).await;
                                                }
                                                let wp = WirePiece::from_data(
                                                    req.index, req.begin, &block,
                                                );
                                                let needed = 13 + n;
                                                if out_buf.len() < needed {
                                                    out_buf.resize(needed, 0);
                                                }
                                                let sz = Message::Piece(wp)
                                                    .serialize(&mut out_buf, &|| peer_ext_ids)?;
                                                stream.write_all(&out_buf[..sz]).await?;
                                                stream.flush().await?;
                                                ctx.stats
                                                    .bytes_written
                                                    .fetch_add(n as i64, Ordering::Relaxed);
                                                ctx.stats
                                                    .bytes_written_data
                                                    .fetch_add(n as i64, Ordering::Relaxed);
                                                ctx.stats
                                                    .chunks_written
                                                    .fetch_add(1, Ordering::Relaxed);
                                            }
                                        }
                                    }
                                    Message::Cancel(_) => {}
                                    Message::Extended(ext) => match ext {
                                        ExtendedMessage::Handshake(ehs) => {
                                            peer_ext_ids = ehs.m;
                                            tracing::debug!(
                                                "peer {remote_addr} ext_hs ut_meta={:?} meta_sz={:?} reqq={:?} v={:?}",
                                                peer_ext_ids.ut_metadata,
                                                ehs.metadata_size,
                                                ehs.reqq,
                                                ehs.v.as_ref().map(|b| String::from_utf8_lossy(b.0))
                                            );
                                            if let Some(reqq) = ehs.reqq
                                                && reqq > 0
                                            {
                                                peer_reqq =
                                                    (reqq as usize).clamp(16, MAX_INFLIGHT_REQUESTS);
                                            }
                                            if let Some(msize) = ehs.metadata_size {
                                                ctx.metadata_assembler
                                                    .set_total_size(msize as usize);
                                                metadata_requested = false;
                                                stop_burst = true;
                                            }
                                        }
                                        ExtendedMessage::UtMetadata(um) => match um {
                                            UtMetadata::Request(piece) => {
                                                if let Some(info_bytes) = (ctx.get_info_bytes)() {
                                                    let start = (piece as usize) * BLOCK_SIZE;
                                                    if start < info_bytes.len() {
                                                        let end = (start + BLOCK_SIZE)
                                                            .min(info_bytes.len());
                                                        let data = UtMetadataData::from_bytes(
                                                            piece,
                                                            info_bytes.len() as u32,
                                                            ByteBuf(&info_bytes[start..end]),
                                                        );
                                                        let reply = Message::Extended(
                                                            ExtendedMessage::UtMetadata(
                                                                UtMetadata::Data(data),
                                                            ),
                                                        );
                                                        if let Ok(sz) = reply
                                                            .serialize(&mut out_buf, &|| peer_ext_ids)
                                                        {
                                                            stream.write_all(&out_buf[..sz]).await?;
                                                            stream.flush().await?;
                                                        }
                                                    } else {
                                                        let reply = Message::Extended(
                                                            ExtendedMessage::UtMetadata(
                                                                UtMetadata::Reject(piece),
                                                            ),
                                                        );
                                                        if let Ok(sz) = reply
                                                            .serialize(&mut out_buf, &|| peer_ext_ids)
                                                        {
                                                            stream.write_all(&out_buf[..sz]).await?;
                                                            stream.flush().await?;
                                                        }
                                                    }
                                                } else {
                                                    let reply = Message::Extended(
                                                        ExtendedMessage::UtMetadata(
                                                            UtMetadata::Reject(piece),
                                                        ),
                                                    );
                                                    if let Ok(sz) = reply
                                                        .serialize(&mut out_buf, &|| peer_ext_ids)
                                                    {
                                                        stream.write_all(&out_buf[..sz]).await?;
                                                        stream.flush().await?;
                                                    }
                                                }
                                            }
                                            UtMetadata::Data(d) => {
                                                let piece = d.piece();
                                                let mut chunk = vec![0u8; d.len()];
                                                d.copy_to_slice(&mut chunk);
                                                let total_size =
                                                    extract_ut_metadata_total_size(
                                                        &frame_buf[6..4 + len],
                                                    )
                                                    .unwrap_or(chunk.len());
                                                if let Some(info_bytes) = ctx
                                                    .metadata_assembler
                                                    .on_piece(piece, total_size, chunk)
                                                {
                                                    let shared_info: Arc<[u8]> =
                                                        Arc::from(info_bytes);
                                                    if TorrentMetaInfo::from_info_bytes(
                                                        Arc::clone(&shared_info),
                                                        Some(ctx.info_hash),
                                                    )
                                                    .is_ok()
                                                    {
                                                        (ctx.on_metadata_resolved)(shared_info);
                                                    }
                                                } else {
                                                    metadata_requested = false;
                                                }
                                                stop_burst = true;
                                            }
                                            UtMetadata::Reject(piece) => {
                                                ctx.metadata_assembler.release_piece(piece);
                                                metadata_requested = false;
                                                stop_burst = true;
                                            }
                                        },
                                        ExtendedMessage::UtPex(pex) => {
                                            if !ctx.disable_pex {
                                                for peer in pex.added_peers() {
                                                    let _ = ctx.on_pex_peers.send(peer.addr);
                                                }
                                            }
                                        }
                                        ExtendedMessage::Dyn(_, _) => {}
                                    },
                                },
                            }
                        }
                    }

                    if stop_burst
                        || burst_count >= MAX_BUFFERED_FRAME_BURST
                        || ctx.cancel.is_cancelled()
                    {
                        break;
                    }
                    if let Some(next_res) = frame_reader.try_next_buffered() {
                        current_frame = Some(next_res?);
                    }
                }
            }
        }
    }
}

fn apply_bitfield(raw: &[u8], peer_has: &mut [bool]) {
    for (idx, slot) in peer_has.iter_mut().enumerate() {
        let byte_idx = idx / 8;
        let bit_idx = 7 - (idx % 8);
        if let Some(&b) = raw.get(byte_idx)
            && (b & (1 << bit_idx)) != 0
        {
            *slot = true;
        }
    }
}

fn update_seeder_flag(peer_has: &[bool], guard: &mut impl HasSeederFlag) {
    if !peer_has.is_empty() && peer_has.iter().all(|&has| has) && !guard.is_seeder() {
        guard.mark_seeder();
    }
}

trait HasSeederFlag {
    fn is_seeder(&self) -> bool;
    fn mark_seeder(&mut self);
}

/// Builds a BEP 10 extended handshake frame (sorted bencode keys, skipping `ut_pex` when disabled).
fn build_extended_handshake_frame(
    listen_port: u16,
    metadata_size: Option<usize>,
    disable_pex: bool,
) -> Vec<u8> {
    let my_ids = PeerExtendedMessageIds::my();
    let ut_meta = my_ids.ut_metadata.unwrap_or(3);
    let mut dict = Vec::with_capacity(128);
    dict.push(b'd');
    // "m" dictionary (sorted keys: ut_metadata < ut_pex)
    dict.extend_from_slice(b"1:md");
    dict.extend_from_slice(format!("11:ut_metadatai{ut_meta}e").as_bytes());
    if !disable_pex {
        let ut_pex = my_ids.ut_pex.unwrap_or(4);
        dict.extend_from_slice(format!("6:ut_pexi{ut_pex}e").as_bytes());
    }
    dict.push(b'e');
    // Sorted remaining top-level keys: metadata_size, p, reqq, v
    if let Some(sz) = metadata_size {
        dict.extend_from_slice(format!("13:metadata_sizei{sz}e").as_bytes());
    }
    if listen_port > 0 {
        dict.extend_from_slice(format!("1:pi{listen_port}e").as_bytes());
    }
    dict.extend_from_slice(b"4:reqqi250e");
    dict.extend_from_slice(format!("1:v{}:{CLIENT_VERSION}", CLIENT_VERSION.len()).as_bytes());
    dict.push(b'e');

    let msg_len = 2 + dict.len(); // msg_id=20 (Extended) + ext_id=0 (Handshake)
    let mut frame = Vec::with_capacity(4 + msg_len);
    frame.extend_from_slice(&(msg_len as u32).to_be_bytes());
    frame.push(20);
    frame.push(0);
    frame.extend_from_slice(&dict);
    frame
}

fn extract_ut_metadata_total_size(payload: &[u8]) -> Option<usize> {
    #[derive(serde::Deserialize)]
    struct Header {
        total_size: Option<usize>,
    }
    let mut de = librqbit_bencode::BencodeDeserializer::new_from_buf(payload);
    let hdr = <Header as serde::Deserialize>::deserialize(&mut de).ok()?;
    hdr.total_size
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_reader_is_cancel_safe_under_fragmentation() {
        let (mut writer, mut reader) = tokio::io::duplex(2048);
        let frames: Vec<Vec<u8>> = (0..40u32)
            .map(|i| {
                let mut payload = vec![7u8]; // Piece msg_id
                payload.extend_from_slice(&i.to_be_bytes());
                payload.extend_from_slice(&0u32.to_be_bytes());
                payload.resize(9 + BLOCK_SIZE, (i & 0xFF) as u8);
                let mut frame = Vec::with_capacity(4 + payload.len());
                frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                frame.extend_from_slice(&payload);
                frame
            })
            .collect();

        let expected = frames.clone();
        let writer_task = tokio::spawn(async move {
            for f in frames {
                // Deliberately split across odd boundaries with sleeps so select! cancels mid-frame.
                let mut off = 0;
                for step in [1, 2, 137, 1024, 513, 4096] {
                    if off >= f.len() {
                        break;
                    }
                    let end = (off + step).min(f.len());
                    writer.write_all(&f[off..end]).await.unwrap();
                    off = end;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                while off < f.len() {
                    let end = (off + 777).min(f.len());
                    writer.write_all(&f[off..end]).await.unwrap();
                    off = end;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        });

        let mut fr = FrameReader::new();
        let mut tick = tokio::time::interval(Duration::from_millis(1));
        let mut got_idx = 0usize;
        while got_idx < expected.len() {
            tokio::select! {
                _ = tick.tick() => {
                    // Repeatedly cancel `next_frame` mid-read!
                }
                res = fr.next_frame(&mut reader) => {
                    let (len, bytes) = res.unwrap();
                    assert_eq!(len, expected[got_idx].len() - 4);
                    assert_eq!(bytes.as_ref(), expected[got_idx].as_slice());
                    got_idx += 1;
                }
            }
        }
        writer_task.await.unwrap();
    }
}
