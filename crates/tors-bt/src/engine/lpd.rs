//! BEP 14 Local Peer Discovery (LPD) multicast announcer and listener.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::link::InfoHash;

const LPD_MULTICAST_V4: Ipv4Addr = Ipv4Addr::new(239, 192, 152, 143);
const LPD_PORT: u16 = 6771;

/// Handle to a running BEP 14 LPD multicast service.
pub struct LpdService {
    socket: Arc<UdpSocket>,
    cookie: String,
    listen_port: u16,
}

impl LpdService {
    /// Starts IPv4 multicast LPD listener and returns `(service, peer_rx)`.
    pub fn start(
        listen_port: u16,
        cancel: CancellationToken,
    ) -> anyhow::Result<(Arc<Self>, mpsc::UnboundedReceiver<(InfoHash, SocketAddr)>)> {
        let raw = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        raw.set_reuse_address(true)?;
        raw.set_nonblocking(true)?;
        raw.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, LPD_PORT).into())?;
        let _ = raw.join_multicast_v4(&LPD_MULTICAST_V4, &Ipv4Addr::UNSPECIFIED);
        let _ = raw.set_multicast_loop_v4(false);

        let std_sock: std::net::UdpSocket = raw.into();
        let socket = Arc::new(UdpSocket::from_std(std_sock)?);
        let cookie = format!("{:016x}", rand::random::<u64>());
        let (tx, rx) = mpsc::unbounded_channel();

        let svc = Arc::new(Self {
            socket: Arc::clone(&socket),
            cookie: cookie.clone(),
            listen_port,
        });

        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    res = socket.recv_from(&mut buf) => {
                        let Ok((n, from)) = res else {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        };
                        if let Some((ih, port)) = parse_bt_search(&buf[..n], &cookie) {
                            let peer = SocketAddr::new(from.ip(), port);
                            let _ = tx.send((ih, peer));
                        }
                    }
                }
            }
        });

        Ok((svc, rx))
    }

    pub async fn announce(&self, info_hash: InfoHash) {
        if self.listen_port == 0 {
            return;
        }
        let msg = format!(
            "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: {}\r\nInfohash: {}\r\ncookie: {}\r\n\r\n\r\n",
            self.listen_port,
            info_hash.to_hex(),
            self.cookie
        );
        let target = SocketAddr::new(IpAddr::V4(LPD_MULTICAST_V4), LPD_PORT);
        let _ = self.socket.send_to(msg.as_bytes(), target).await;
    }
}

fn parse_bt_search(data: &[u8], own_cookie: &str) -> Option<(InfoHash, u16)> {
    let text = std::str::from_utf8(data).ok()?;
    if !text.starts_with("BT-SEARCH") {
        return None;
    }
    let mut port: Option<u16> = None;
    let mut hash: Option<InfoHash> = None;
    for line in text.lines().skip(1) {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim();
        match key.as_str() {
            "port" => port = val.parse::<u16>().ok(),
            "infohash" => hash = InfoHash::from_hex_or_base32(val),
            "cookie" => {
                if val == own_cookie {
                    return None;
                }
            }
            _ => {}
        }
    }
    Some((hash?, port?))
}
