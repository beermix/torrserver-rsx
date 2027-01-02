//! HTTP/HTTPS, UDP (BEP 15), and WSS stub BitTorrent tracker clients.

use std::collections::HashMap;
use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use flate2::read::GzDecoder;
use librqbit_bencode::BencodeValue;
use librqbit_buffers::ByteBuf;
use parking_lot::Mutex;
use rand::Rng;
use tokio::net::{UdpSocket, lookup_host};
use tokio::sync::{OnceCell, Semaphore, oneshot};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::config::ProxyConfig;
use crate::link::InfoHash;
use crate::utils::build_tracker_http_client;

const UDP_PROTOCOL_ID: u64 = 0x417_2710_1980;
const UDP_ACTION_CONNECT: u32 = 0;
const UDP_ACTION_ANNOUNCE: u32 = 1;
const UDP_ACTION_ERROR: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnounceEvent {
    None,
    Started,
    Completed,
    Stopped,
}

impl AnnounceEvent {
    fn as_http_str(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Started => Some("started"),
            Self::Completed => Some("completed"),
            Self::Stopped => Some("stopped"),
        }
    }

    fn as_udp_code(self) -> u32 {
        match self {
            Self::None => 0,
            Self::Completed => 1,
            Self::Started => 2,
            Self::Stopped => 3,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AnnounceParams {
    pub info_hash: InfoHash,
    pub peer_id: [u8; 20],
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: AnnounceEvent,
    pub numwant: u32,
}

#[derive(Debug, Clone, Default)]
pub struct AnnounceResponse {
    pub interval: u32,
    pub complete: u32,
    pub incomplete: u32,
    pub peers: Vec<SocketAddr>,
}

/// BitTorrent raw-byte percent encoder for `info_hash` and `peer_id` query parameters.
pub fn percent_encode_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

const PROXIED_HTTP_TRACKER_CONCURRENCY: usize = 12;
const UDP_TRACKER_CONCURRENCY: usize = 12;

type PendingUdpMap = Arc<Mutex<HashMap<(SocketAddr, u32), oneshot::Sender<Vec<u8>>>>>;

/// Shared persistent UDP socket multiplexed by `(remote_addr, tx_id)` for BEP 15 trackers.
/// Reusing one local port across all torrents keeps CGNAT UDP 5-tuples bounded to O(trackers)
/// instead of O(torrents * trackers).
struct UdpTrackerMux {
    sock: Arc<UdpSocket>,
    pending: PendingUdpMap,
}

struct PendingTxGuard {
    pending: PendingUdpMap,
    key: (SocketAddr, u32),
}

impl Drop for PendingTxGuard {
    fn drop(&mut self) {
        self.pending.lock().remove(&self.key);
    }
}

impl UdpTrackerMux {
    async fn bind(bind_addr: SocketAddr, cancel: CancellationToken) -> Result<Arc<Self>> {
        let sock = Arc::new(UdpSocket::bind(bind_addr).await?);
        let pending: PendingUdpMap = Arc::new(Mutex::new(HashMap::new()));
        let recv_sock = Arc::clone(&sock);
        let recv_pending = Arc::clone(&pending);
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    res = recv_sock.recv_from(&mut buf) => {
                        let Ok((n, from)) = res else {
                            // Ignore transient ICMP/WSAECONNRESET errors on unconnected UDP sockets.
                            continue;
                        };
                        if n < 8 {
                            continue;
                        }
                        let resp_tx = u32::from_be_bytes(buf[4..8].try_into().unwrap());
                        if let Some(tx) = recv_pending.lock().remove(&(from, resp_tx)) {
                            let _ = tx.send(buf[..n].to_vec());
                        }
                    }
                }
            }
        });
        Ok(Arc::new(Self { sock, pending }))
    }

    fn register_tx(&self, remote: SocketAddr) -> (u32, oneshot::Receiver<Vec<u8>>, PendingTxGuard) {
        let (tx, rx) = oneshot::channel();
        let mut map = self.pending.lock();
        let tx_id = loop {
            let mut tx_id_bytes = [0u8; 4];
            rand::rng().fill_bytes(&mut tx_id_bytes);
            let candidate = u32::from_be_bytes(tx_id_bytes);
            if let std::collections::hash_map::Entry::Vacant(entry) = map.entry((remote, candidate))
            {
                entry.insert(tx);
                break candidate;
            }
        };
        drop(map);
        let guard = PendingTxGuard {
            pending: Arc::clone(&self.pending),
            key: (remote, tx_id),
        };
        (tx_id, rx, guard)
    }
}

/// Tracker client holding an HTTP/HTTPS client configured according to `ProxyMode`
/// and shared persistent UDP sockets for BEP 15 tracker announces.
pub struct TrackerClient {
    http_client: reqwest::Client,
    enable_ipv6: bool,
    uses_proxy: bool,
    http_sem: Option<Arc<Semaphore>>,
    udp_sem: Arc<Semaphore>,
    udp_v4: OnceCell<Arc<UdpTrackerMux>>,
    udp_v6: OnceCell<Arc<UdpTrackerMux>>,
    cancel: CancellationToken,
}

impl Drop for TrackerClient {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl TrackerClient {
    pub fn new(proxy: Option<&ProxyConfig>, enable_ipv6: bool) -> Result<Self> {
        let http_proxy = proxy
            .filter(|p| p.proxies_http_trackers())
            .map(|p| p.raw_url.as_str());
        let uses_proxy = http_proxy.is_some();
        let http_client =
            build_tracker_http_client(Duration::from_secs(6), http_proxy, "qBittorrent/4.3.9")?;
        let http_sem = if uses_proxy {
            Some(Arc::new(Semaphore::new(PROXIED_HTTP_TRACKER_CONCURRENCY)))
        } else {
            None
        };
        Ok(Self {
            http_client,
            enable_ipv6,
            uses_proxy,
            http_sem,
            udp_sem: Arc::new(Semaphore::new(UDP_TRACKER_CONCURRENCY)),
            udp_v4: OnceCell::new(),
            udp_v6: OnceCell::new(),
            cancel: CancellationToken::new(),
        })
    }

    async fn udp_mux(&self, is_ipv4: bool) -> Result<&Arc<UdpTrackerMux>> {
        if is_ipv4 {
            let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));
            self.udp_v4
                .get_or_try_init(|| UdpTrackerMux::bind(bind_addr, self.cancel.child_token()))
                .await
        } else {
            let bind_addr = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0));
            self.udp_v6
                .get_or_try_init(|| UdpTrackerMux::bind(bind_addr, self.cancel.child_token()))
                .await
        }
    }

    pub fn is_proxied(&self) -> bool {
        self.uses_proxy
    }

    pub async fn announce(
        &self,
        tracker_url: &str,
        params: &AnnounceParams,
    ) -> Result<AnnounceResponse> {
        let trimmed = tracker_url.trim();
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("http://") || lower.starts_with("https://") {
            self.announce_http(trimmed, params).await
        } else if lower.starts_with("udp://") {
            self.announce_udp(trimmed, params).await
        } else if lower.starts_with("ws://") || lower.starts_with("wss://") {
            tracing::debug!("skipping WebTorrent WS/WSS tracker stub: {trimmed}");
            Ok(AnnounceResponse {
                interval: 300,
                ..Default::default()
            })
        } else {
            bail!("unsupported tracker scheme: {trimmed}")
        }
    }

    async fn announce_http(
        &self,
        tracker_url: &str,
        params: &AnnounceParams,
    ) -> Result<AnnounceResponse> {
        let sep = if tracker_url.contains('?') { '&' } else { '?' };
        let key = derive_tracker_key(&params.peer_id);
        let mut full_url = format!(
            "{tracker_url}{sep}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&no_peer_id=1&supportcrypto=1&key={key:08x}&numwant={}",
            percent_encode_bytes(&params.info_hash.0),
            percent_encode_bytes(&params.peer_id),
            params.port,
            params.uploaded,
            params.downloaded,
            params.left,
            params.numwant,
        );
        if let Some(ev) = params.event.as_http_str() {
            full_url.push_str("&event=");
            full_url.push_str(ev);
        }

        for attempt in 0..2 {
            let permit = if let Some(ref sem) = self.http_sem {
                Some(
                    Arc::clone(sem)
                        .acquire_owned()
                        .await
                        .map_err(|_| anyhow::anyhow!("tracker HTTP semaphore closed"))?,
                )
            } else {
                None
            };

            let mut req = self.http_client.get(&full_url);
            if self.uses_proxy {
                req = req.header(reqwest::header::CONNECTION, "close");
            }

            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    drop(permit);
                    let msg = format!("{e:#}").to_ascii_lowercase();
                    let transient = !e.is_timeout()
                        && (e.is_connect()
                            || e.is_request()
                            || msg.contains("connection closed")
                            || msg.contains("reset"));
                    if attempt == 0 && transient {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                    return Err(e)
                        .with_context(|| format!("HTTP tracker request failed: {tracker_url}"));
                }
            };

            let status = resp.status();
            if !status.is_success() {
                if attempt == 0 && matches!(status.as_u16(), 502 | 503 | 504) {
                    drop(resp);
                    drop(permit);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                let err_body = resp.bytes().await.unwrap_or_default();
                drop(permit);
                let snippet = String::from_utf8_lossy(&err_body[..err_body.len().min(256)]);
                let snippet = snippet.trim();
                if snippet.is_empty() {
                    bail!("HTTP tracker {tracker_url} returned status {status}");
                }
                bail!("HTTP tracker {tracker_url} returned status {status}: {snippet}");
            }

            let is_gzip = resp
                .headers()
                .get(reqwest::header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|s| s.to_ascii_lowercase().contains("gzip"));
            let raw_body = resp.bytes().await?;
            drop(permit);
            let decoded = if is_gzip || raw_body.starts_with(&[0x1f, 0x8b]) {
                decompress_gzip_capped(&raw_body, 4 * 1024 * 1024)
                    .with_context(|| format!("gzip decompress failed for HTTP tracker {tracker_url}"))?
            } else {
                raw_body.to_vec()
            };
            return parse_http_announce_response(&decoded, self.enable_ipv6);
        }
        unreachable!("tracker announce retry loop always returns on attempt 1")
    }

    async fn announce_udp(
        &self,
        tracker_url: &str,
        params: &AnnounceParams,
    ) -> Result<AnnounceResponse> {
        let _udp_permit = Arc::clone(&self.udp_sem)
            .acquire_owned()
            .await
            .map_err(|_| anyhow::anyhow!("tracker UDP semaphore closed"))?;
        let url = Url::parse(tracker_url).context("invalid UDP tracker URL")?;
        let host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("UDP tracker missing host"))?;
        let port = url.port().unwrap_or(80);

        let candidates: Vec<SocketAddr> = tokio::time::timeout(
            Duration::from_secs(5),
            lookup_host((host, port)),
        )
        .await
        .map_err(|_| anyhow::anyhow!("DNS lookup timed out for UDP tracker {host}:{port}"))?
        .with_context(|| format!("DNS lookup failed for UDP tracker {host}:{port}"))?
        .filter(|a| self.enable_ipv6 || a.is_ipv4())
        .take(2)
        .collect();
        if candidates.is_empty() {
            bail!("no suitable IP for UDP tracker {host}:{port}");
        }

        let key_bytes = derive_tracker_key(&params.peer_id).to_be_bytes();
        let mut last_err = None;
        for remote in candidates {
            match self.announce_udp_single(remote, params, key_bytes).await {
                Ok(resp) => return Ok(resp),
                Err(e) => {
                    let msg = e.to_string();
                    let stop_here = msg.starts_with("UDP tracker error:")
                        || msg.contains("timed out");
                    last_err = Some(e);
                    if stop_here {
                        break;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow::anyhow!("UDP tracker failed: {tracker_url}")))
    }

    async fn announce_udp_single(
        &self,
        remote: SocketAddr,
        params: &AnnounceParams,
        key_bytes: [u8; 4],
    ) -> Result<AnnounceResponse> {
        let mux = self.udp_mux(remote.is_ipv4()).await?;

        // 1. BEP 15 Connect (2 attempts with backoff, handling UDP_ACTION_ERROR immediately)
        let (tx_id, mut conn_rx, _conn_guard) = mux.register_tx(remote);

        let mut conn_req = [0u8; 16];
        conn_req[0..8].copy_from_slice(&UDP_PROTOCOL_ID.to_be_bytes());
        conn_req[8..12].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
        conn_req[12..16].copy_from_slice(&tx_id.to_be_bytes());

        let mut conn_id = None;
        for wait_ms in [1200u64, 2000u64] {
            mux.sock.send_to(&conn_req, remote).await?;
            let wait = Duration::from_millis(wait_ms);
            if let Ok(Ok(reply)) = tokio::time::timeout(wait, &mut conn_rx).await {
                let n = reply.len();
                let action = u32::from_be_bytes(reply[0..4].try_into().unwrap());
                if action == UDP_ACTION_ERROR {
                    let msg = String::from_utf8_lossy(&reply[8..n]);
                    bail!("UDP tracker error: {msg}");
                }
                if n >= 16 && action == UDP_ACTION_CONNECT {
                    conn_id = Some(u64::from_be_bytes(reply[8..16].try_into().unwrap()));
                    break;
                }
                bail!("UDP tracker unexpected connect reply (action={action}, len={n})");
            }
        }
        drop(_conn_guard);
        let conn_id = conn_id.ok_or_else(|| anyhow::anyhow!("UDP tracker connect timed out"))?;

        // 2. BEP 15 Announce (2 attempts on lost datagrams)
        let (ann_tx_id, mut ann_rx, _ann_guard) = mux.register_tx(remote);

        let mut ann_req = [0u8; 98];
        ann_req[0..8].copy_from_slice(&conn_id.to_be_bytes());
        ann_req[8..12].copy_from_slice(&UDP_ACTION_ANNOUNCE.to_be_bytes());
        ann_req[12..16].copy_from_slice(&ann_tx_id.to_be_bytes());
        ann_req[16..36].copy_from_slice(&params.info_hash.0);
        ann_req[36..56].copy_from_slice(&params.peer_id);
        ann_req[56..64].copy_from_slice(&params.downloaded.to_be_bytes());
        ann_req[64..72].copy_from_slice(&params.left.to_be_bytes());
        ann_req[72..80].copy_from_slice(&params.uploaded.to_be_bytes());
        ann_req[80..84].copy_from_slice(&params.event.as_udp_code().to_be_bytes());
        ann_req[84..88].copy_from_slice(&0u32.to_be_bytes()); // IP = default
        ann_req[88..92].copy_from_slice(&key_bytes);
        ann_req[92..96].copy_from_slice(&(params.numwant as i32).to_be_bytes());
        ann_req[96..98].copy_from_slice(&params.port.to_be_bytes());

        let mut reply_buf = None;
        for wait_ms in [1500u64, 2500u64] {
            mux.sock.send_to(&ann_req, remote).await?;
            if let Ok(Ok(reply)) =
                tokio::time::timeout(Duration::from_millis(wait_ms), &mut ann_rx).await
            {
                let action = u32::from_be_bytes(reply[0..4].try_into().unwrap());
                if action == UDP_ACTION_ERROR {
                    let msg = String::from_utf8_lossy(&reply[8..]);
                    bail!("UDP tracker error: {msg}");
                }
                if action != UDP_ACTION_ANNOUNCE {
                    bail!("UDP tracker mismatched announce reply");
                }
                reply_buf = Some(reply);
                break;
            }
        }
        drop(_ann_guard);
        let recv_buf =
            reply_buf.ok_or_else(|| anyhow::anyhow!("UDP tracker announce timed out"))?;
        let n = recv_buf.len();
        if n < 20 {
            bail!("UDP tracker announce response too short ({n} bytes)");
        }

        let interval = u32::from_be_bytes(recv_buf[8..12].try_into().unwrap());
        let incomplete = u32::from_be_bytes(recv_buf[12..16].try_into().unwrap());
        let complete = u32::from_be_bytes(recv_buf[16..20].try_into().unwrap());

        let mut peers = Vec::new();
        let peer_bytes = &recv_buf[20..n];
        if remote.is_ipv4() {
            parse_compact_peers_v4(peer_bytes, &mut peers);
        } else {
            parse_compact_peers_v6(peer_bytes, &mut peers);
        }

        Ok(AnnounceResponse {
            interval: interval.max(30),
            complete,
            incomplete,
            peers,
        })
    }
}

pub fn parse_http_announce_response(body: &[u8], enable_ipv6: bool) -> Result<AnnounceResponse> {
    let val: BencodeValue<ByteBuf<'_>> = librqbit_bencode::from_bytes(body)
        .map_err(|e| anyhow::anyhow!("invalid bencode in tracker response: {e}"))?;
    let BencodeValue::Dict(dict) = val else {
        bail!("tracker response is not a bencode dictionary");
    };

    if let Some(BencodeValue::Bytes(reason)) = dict.get(&ByteBuf(b"failure reason")) {
        bail!("tracker failure: {}", String::from_utf8_lossy(reason.0));
    }

    let interval = match dict.get(&ByteBuf(b"interval")) {
        Some(BencodeValue::Integer(i)) if *i > 0 => *i as u32,
        _ => 120,
    };
    let complete = match dict.get(&ByteBuf(b"complete")) {
        Some(BencodeValue::Integer(i)) if *i >= 0 => *i as u32,
        _ => 0,
    };
    let incomplete = match dict.get(&ByteBuf(b"incomplete")) {
        Some(BencodeValue::Integer(i)) if *i >= 0 => *i as u32,
        _ => 0,
    };

    let mut peers = Vec::new();
    match dict.get(&ByteBuf(b"peers")) {
        Some(BencodeValue::Bytes(raw)) => {
            parse_compact_peers_v4(raw.0, &mut peers);
        }
        Some(BencodeValue::List(list)) => {
            for item in list {
                if let BencodeValue::Dict(pdict) = item {
                    let ip_str = match pdict.get(&ByteBuf(b"ip")) {
                        Some(BencodeValue::Bytes(b)) => std::str::from_utf8(b.0).ok(),
                        _ => None,
                    };
                    let port = match pdict.get(&ByteBuf(b"port")) {
                        Some(BencodeValue::Integer(p)) if *p > 0 && *p <= 65535 => Some(*p as u16),
                        _ => None,
                    };
                    if let (Some(ip_s), Some(p)) = (ip_str, port)
                        && let Ok(ip) = ip_s.parse::<IpAddr>()
                        && (enable_ipv6 || ip.is_ipv4())
                    {
                        peers.push(SocketAddr::new(ip, p));
                    }
                }
            }
        }
        _ => {}
    }

    if enable_ipv6
        && let Some(BencodeValue::Bytes(raw6)) = dict.get(&ByteBuf(b"peers6"))
    {
        parse_compact_peers_v6(raw6.0, &mut peers);
    }

    Ok(AnnounceResponse {
        interval,
        complete,
        incomplete,
        peers,
    })
}

fn parse_compact_peers_v4(data: &[u8], out: &mut Vec<SocketAddr>) {
    for chunk in data.chunks_exact(6) {
        let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        if port > 0 {
            out.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
        }
    }
}

fn parse_compact_peers_v6(data: &[u8], out: &mut Vec<SocketAddr>) {
    for chunk in data.chunks_exact(18) {
        let ip_bytes: [u8; 16] = chunk[0..16].try_into().unwrap();
        let ip = Ipv6Addr::from(ip_bytes);
        let port = u16::from_be_bytes([chunk[16], chunk[17]]);
        if port > 0 {
            out.push(SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0)));
        }
    }
}

fn derive_tracker_key(peer_id: &[u8; 20]) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for &b in peer_id {
        hash ^= b as u32;
        hash = hash.wrapping_mul(0x0100_0193);
    }
    if hash == 0 { 0x544f_5253 } else { hash }
}

fn decompress_gzip_capped(data: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    let decoder = GzDecoder::new(data);
    let mut out = Vec::new();
    decoder.take((max_bytes + 1) as u64).read_to_end(&mut out)?;
    if out.len() > max_bytes {
        bail!("gzip tracker response exceeds {max_bytes} byte limit");
    }
    Ok(out)
}
