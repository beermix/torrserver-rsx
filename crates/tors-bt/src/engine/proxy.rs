//! Pure-Rust async TCP proxy dialer supporting HTTP CONNECT, SOCKS4/4a, and SOCKS5/5h.
//!
//! Used for peer connections ONLY when `ProxyMode::Peers` or `ProxyMode::Full`.
//! In `ProxyMode::Tracker`, peer connections dial directly while HTTP trackers use `proxy_url`.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::config::{ProxyConfig, ProxyScheme};

/// Dials a remote peer `target` either directly or through `proxy` (when `proxy.proxies_peers()`).
pub async fn dial_peer_tcp(
    target: SocketAddr,
    proxy: Option<&ProxyConfig>,
    timeout: Duration,
) -> Result<TcpStream> {
    match proxy {
        Some(cfg) if cfg.proxies_peers() => {
            tokio::time::timeout(timeout, dial_via_proxy(target, cfg))
                .await
                .map_err(|_| anyhow::anyhow!("proxy dial to {target} timed out"))?
        }
        _ => tokio::time::timeout(timeout, TcpStream::connect(target))
            .await
            .map_err(|_| anyhow::anyhow!("TCP connect to {target} timed out"))?
            .with_context(|| format!("TCP connect to {target} failed")),
    }
}

/// Dials `target` via the configured proxy protocol (HTTP CONNECT, SOCKS4/4a, SOCKS5/5h).
pub async fn dial_via_proxy(target: SocketAddr, cfg: &ProxyConfig) -> Result<TcpStream> {
    let proxy_addr = format!("{}:{}", cfg.host, cfg.port);
    let mut stream = TcpStream::connect(&proxy_addr)
        .await
        .with_context(|| format!("failed to connect to proxy {proxy_addr}"))?;
    let _ = stream.set_nodelay(true);

    match cfg.scheme {
        ProxyScheme::Http | ProxyScheme::Https => {
            handshake_http_connect(&mut stream, target, cfg).await?;
        }
        ProxyScheme::Socks4 | ProxyScheme::Socks4a => {
            handshake_socks4(&mut stream, target, cfg).await?;
        }
        ProxyScheme::Socks5 | ProxyScheme::Socks5h => {
            handshake_socks5(&mut stream, target, cfg).await?;
        }
    }

    Ok(stream)
}

async fn handshake_http_connect(
    stream: &mut TcpStream,
    target: SocketAddr,
    cfg: &ProxyConfig,
) -> Result<()> {
    let authority = match target {
        SocketAddr::V4(v4) => format!("{}:{}", v4.ip(), v4.port()),
        SocketAddr::V6(v6) => format!("[{}]:{}", v6.ip(), v6.port()),
    };

    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(ref user) = cfg.username {
        let pass = cfg.password.as_deref().unwrap_or("");
        let creds = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
        req.push_str(&format!("Proxy-Authorization: Basic {creds}\r\n"));
    }
    req.push_str("\r\n");

    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;

    // Read until \r\n\r\n (cap at 8 KiB)
    let mut resp = Vec::with_capacity(256);
    let mut byte = [0u8; 1];
    while resp.len() < 8192 {
        let n = stream.read(&mut byte).await?;
        if n == 0 {
            bail!("HTTP CONNECT proxy closed connection before response headers");
        }
        resp.push(byte[0]);
        if resp.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let header_str = String::from_utf8_lossy(&resp);
    let status_line = header_str.lines().next().unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    if !(200..300).contains(&code) {
        bail!("HTTP CONNECT proxy rejected {authority}: {status_line}");
    }
    Ok(())
}

async fn handshake_socks4(
    stream: &mut TcpStream,
    target: SocketAddr,
    cfg: &ProxyConfig,
) -> Result<()> {
    let ipv4 = match target.ip() {
        IpAddr::V4(v4) => v4,
        IpAddr::V6(_) => bail!("SOCKS4 does not support IPv6 targets"),
    };
    let mut buf = Vec::with_capacity(32);
    buf.push(0x04); // VN = 4
    buf.push(0x01); // CD = CONNECT
    buf.extend_from_slice(&target.port().to_be_bytes());
    buf.extend_from_slice(&ipv4.octets());
    if let Some(ref user) = cfg.username {
        buf.extend_from_slice(user.as_bytes());
    }
    buf.push(0x00);

    stream.write_all(&buf).await?;
    stream.flush().await?;

    let mut reply = [0u8; 8];
    stream.read_exact(&mut reply).await?;
    if reply[1] != 0x5A {
        bail!("SOCKS4 proxy rejected connect with code 0x{:02x}", reply[1]);
    }
    Ok(())
}

async fn handshake_socks5(
    stream: &mut TcpStream,
    target: SocketAddr,
    cfg: &ProxyConfig,
) -> Result<()> {
    let has_auth = cfg.username.is_some();
    if has_auth {
        stream.write_all(&[0x05, 0x02, 0x00, 0x02]).await?;
    } else {
        stream.write_all(&[0x05, 0x01, 0x00]).await?;
    }
    stream.flush().await?;

    let mut method_reply = [0u8; 2];
    stream.read_exact(&mut method_reply).await?;
    if method_reply[0] != 0x05 {
        bail!("invalid SOCKS5 version: {}", method_reply[0]);
    }
    match method_reply[1] {
        0x00 => {}
        0x02 => {
            let user = cfg.username.as_deref().unwrap_or("");
            let pass = cfg.password.as_deref().unwrap_or("");
            if user.len() > 255 || pass.len() > 255 {
                bail!("SOCKS5 username/password too long");
            }
            let mut auth = Vec::with_capacity(3 + user.len() + pass.len());
            auth.push(0x01);
            auth.push(user.len() as u8);
            auth.extend_from_slice(user.as_bytes());
            auth.push(pass.len() as u8);
            auth.extend_from_slice(pass.as_bytes());
            stream.write_all(&auth).await?;
            stream.flush().await?;

            let mut auth_reply = [0u8; 2];
            stream.read_exact(&mut auth_reply).await?;
            if auth_reply[1] != 0x00 {
                bail!("SOCKS5 username/password auth failed");
            }
        }
        other => bail!("SOCKS5 server rejected auth methods: 0x{other:02x}"),
    }

    // CONNECT request
    let mut req = Vec::with_capacity(22);
    req.push(0x05); // VER
    req.push(0x01); // CMD = CONNECT
    req.push(0x00); // RSV
    match target {
        SocketAddr::V4(v4) => {
            req.push(0x01); // ATYP = IPv4
            req.extend_from_slice(&v4.ip().octets());
            req.extend_from_slice(&v4.port().to_be_bytes());
        }
        SocketAddr::V6(v6) => {
            req.push(0x04); // ATYP = IPv6
            req.extend_from_slice(&v6.ip().octets());
            req.extend_from_slice(&v6.port().to_be_bytes());
        }
    }
    stream.write_all(&req).await?;
    stream.flush().await?;

    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await?;
    if hdr[0] != 0x05 || hdr[1] != 0x00 {
        bail!("SOCKS5 CONNECT failed with reply code 0x{:02x}", hdr[1]);
    }
    match hdr[3] {
        0x01 => {
            let mut skip = [0u8; 6];
            stream.read_exact(&mut skip).await?;
        }
        0x03 => {
            let mut len = [0u8; 1];
            stream.read_exact(&mut len).await?;
            let mut skip = vec![0u8; len[0] as usize + 2];
            stream.read_exact(&mut skip).await?;
        }
        0x04 => {
            let mut skip = [0u8; 18];
            stream.read_exact(&mut skip).await?;
        }
        other => bail!("SOCKS5 unknown ATYP in reply: 0x{other:02x}"),
    }
    Ok(())
}
