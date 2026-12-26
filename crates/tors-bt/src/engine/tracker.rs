//! HTTP/HTTPS, UDP (BEP 15), and WSS stub BitTorrent tracker clients.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use librqbit_bencode::BencodeValue;
use librqbit_buffers::ByteBuf;
use rand::Rng;
use tokio::net::{UdpSocket, lookup_host};
use url::Url;

use crate::config::ProxyConfig;
use crate::link::InfoHash;
use crate::utils::build_http_client_with_redirects;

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

/// Tracker client holding an HTTP/HTTPS client configured according to `ProxyMode`.
pub struct TrackerClient {
    http_client: reqwest::Client,
    enable_ipv6: bool,
}

impl TrackerClient {
    pub fn new(proxy: Option<&ProxyConfig>, enable_ipv6: bool) -> Result<Self> {
        let http_proxy = proxy
            .filter(|p| p.proxies_http_trackers())
            .map(|p| p.raw_url.as_str());
        let http_client =
            build_http_client_with_redirects(Duration::from_secs(15), http_proxy, "qBittorrent/4.3.9", true)?;
        Ok(Self {
            http_client,
            enable_ipv6,
        })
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
        let mut full_url = format!(
            "{tracker_url}{sep}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}",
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

        let resp = self
            .http_client
            .get(&full_url)
            .send()
            .await
            .with_context(|| format!("HTTP tracker request failed: {tracker_url}"))?;

        if !resp.status().is_success() {
            bail!("HTTP tracker {tracker_url} returned status {}", resp.status());
        }
        let body = resp.bytes().await?;
        parse_http_announce_response(&body, self.enable_ipv6)
    }

    async fn announce_udp(
        &self,
        tracker_url: &str,
        params: &AnnounceParams,
    ) -> Result<AnnounceResponse> {
        let url = Url::parse(tracker_url).context("invalid UDP tracker URL")?;
        let host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("UDP tracker missing host"))?;
        let port = url.port().unwrap_or(80);

        let mut addrs = lookup_host((host, port))
            .await
            .with_context(|| format!("DNS lookup failed for UDP tracker {host}:{port}"))?;
        let remote = addrs
            .find(|a| self.enable_ipv6 || a.is_ipv4())
            .ok_or_else(|| anyhow::anyhow!("no suitable IP for UDP tracker {host}:{port}"))?;

        let bind_addr: SocketAddr = if remote.is_ipv4() {
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
        } else {
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0))
        };
        let sock = UdpSocket::bind(bind_addr).await?;
        sock.connect(remote).await?;

        // 1. BEP 15 Connect
        let mut tx_id_bytes = [0u8; 4];
        rand::rng().fill_bytes(&mut tx_id_bytes);
        let tx_id = u32::from_be_bytes(tx_id_bytes);

        let mut conn_req = [0u8; 16];
        conn_req[0..8].copy_from_slice(&UDP_PROTOCOL_ID.to_be_bytes());
        conn_req[8..12].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
        conn_req[12..16].copy_from_slice(&tx_id.to_be_bytes());

        let mut recv_buf = [0u8; 4096];
        let mut conn_id = None;
        for attempt in 0..2 {
            sock.send(&conn_req).await?;
            let wait = Duration::from_secs(4 << attempt);
            if let Ok(Ok(n)) = tokio::time::timeout(wait, sock.recv(&mut recv_buf)).await
                && n >= 16
            {
                let action = u32::from_be_bytes(recv_buf[0..4].try_into().unwrap());
                let resp_tx = u32::from_be_bytes(recv_buf[4..8].try_into().unwrap());
                if action == UDP_ACTION_CONNECT && resp_tx == tx_id {
                    conn_id = Some(u64::from_be_bytes(recv_buf[8..16].try_into().unwrap()));
                    break;
                }
            }
        }
        let conn_id = conn_id.ok_or_else(|| anyhow::anyhow!("UDP tracker connect timed out"))?;

        // 2. BEP 15 Announce
        rand::rng().fill_bytes(&mut tx_id_bytes);
        let ann_tx_id = u32::from_be_bytes(tx_id_bytes);
        let mut key_bytes = [0u8; 4];
        rand::rng().fill_bytes(&mut key_bytes);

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

        sock.send(&ann_req).await?;
        let n = tokio::time::timeout(Duration::from_secs(6), sock.recv(&mut recv_buf))
            .await
            .map_err(|_| anyhow::anyhow!("UDP tracker announce timed out"))??;
        if n < 20 {
            bail!("UDP tracker announce response too short ({n} bytes)");
        }
        let action = u32::from_be_bytes(recv_buf[0..4].try_into().unwrap());
        let resp_tx = u32::from_be_bytes(recv_buf[4..8].try_into().unwrap());
        if action == UDP_ACTION_ERROR {
            let msg = String::from_utf8_lossy(&recv_buf[8..n]);
            bail!("UDP tracker error: {msg}");
        }
        if action != UDP_ACTION_ANNOUNCE || resp_tx != ann_tx_id {
            bail!("UDP tracker mismatched announce reply");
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
