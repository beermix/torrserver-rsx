//! Pure-Rust HTTP/HTTPS listeners, `splitTLS` first-byte sniffer, `--force-https`
//! redirect handler, `--http-media` exemption, internal loopback listener, and
//! TLS error throttling.
//!
//! Full 1:1 port of `server/web/listeners.go` and `server/web/https_redirect.go`.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, Request, Response, StatusCode};
use axum::Router;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::service::TowerToHyperService;
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt as _;

use crate::sslcerts::CertLoader;

/// First byte of every TLS ClientHello record.
pub const TLS_RECORD_HANDSHAKE: u8 = 0x16;

/// How long a newly accepted connection on the HTTPS port may stay silent before drop.
pub const SNIFF_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a TLS handshake may stay incomplete after ClientHello byte `0x16` before drop.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

/// How long repeated TLS handshake errors from one client stay unlogged.
pub const TLS_ERROR_QUIET_PERIOD: Duration = Duration::from_secs(600);

const MEDIA_PATH_PREFIXES: &[&str] = &["/stream/", "/play/", "/playlist/", "/playlistall/"];

/// Returns true if `path` is a media route allowed over plain HTTP under `--force-https --http-media`.
/// Exact port of Go `isMediaPath`.
pub fn is_media_path(p: &str) -> bool {
    if p == "/stream" || p == "/playlist" {
        return true;
    }
    // GStreamer HLS: /gst/<hash>/master.m3u8, video.m3u8, init.mp4, seg/, subs/, heartbeat.
    // Control endpoints (/gst/settings, /gst/remove, /gst/echo) have no second segment.
    if let Some(rest) = p.strip_prefix("/gst/") {
        return rest.find('/').is_some_and(|idx| idx > 0);
    }
    MEDIA_PATH_PREFIXES.iter().any(|prefix| p.starts_with(prefix))
}

/// Build the `https://` redirect target URL preserving host (with IPv6 brackets),
/// non-443 `ssl_port`, path, and raw query string.
/// Exact port of Go `buildHTTPSRedirectTarget`.
pub fn build_https_redirect_target(host_header: &str, path_and_query: &str, ssl_port: &str) -> String {
    let host_name = extract_hostname(host_header);
    let port = if ssl_port.is_empty() { "8091" } else { ssl_port };
    let is_ipv6 = host_name.contains(':');

    let https_host = if port == "443" {
        if is_ipv6 {
            format!("[{host_name}]")
        } else {
            host_name.to_string()
        }
    } else if is_ipv6 {
        format!("[{host_name}]:{port}")
    } else {
        format!("{host_name}:{port}")
    };

    let pq = if path_and_query.is_empty() {
        "/"
    } else {
        path_and_query
    };
    format!("https://{https_host}{pq}")
}

/// Extract hostname (stripping optional `:port` and surrounding `[` `]` brackets).
pub fn extract_hostname(host_header: &str) -> &str {
    let h = host_header.trim();
    if let Some(rest) = h.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &rest[..end];
        }
        return rest;
    }
    if let Some((name, port)) = h.rsplit_once(':') {
        if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) && !name.contains(':') {
            return name;
        }
    }
    h
}

/// Produce a `307 Temporary Redirect` response to HTTPS (matching Go `http.StatusTemporaryRedirect`).
pub fn https_redirect_response(host_header: &str, path_and_query: &str, ssl_port: &str) -> Response<Body> {
    let target = build_https_redirect_target(host_header, path_and_query, ssl_port);
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    if let Ok(val) = header::HeaderValue::from_str(&target) {
        resp.headers_mut().insert(header::LOCATION, val);
    }
    resp
}

/// Peek the first byte of `stream` without consuming it.
/// Returns `Ok(true)` if the connection begins with TLS ClientHello (`0x16`).
pub async fn sniff_is_tls(stream: &TcpStream, timeout: Duration) -> io::Result<bool> {
    let mut first = [0u8; 1];
    let n = tokio::time::timeout(timeout, stream.peek(&mut first))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS sniff timeout"))??;
    if n == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "client closed before sending data"));
    }
    Ok(first[0] == TLS_RECORD_HANDSHAKE)
}

/// Build a pure-Rust `rustls::ServerConfig` backed by a hot-reloading `CertLoader`.
pub fn build_rustls_config(loader: Arc<CertLoader>) -> anyhow::Result<Arc<rustls::ServerConfig>> {
    let provider = Arc::new(rustls_rustcrypto::provider());
    let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| anyhow::anyhow!("rustls protocol versions error: {e}"))?
        .with_no_client_auth()
        .with_cert_resolver(loader);
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(cfg))
}

/// Throttles repeated TLS handshake error log lines per client host.
#[derive(Default)]
pub struct TlsErrorThrottle {
    seen: Mutex<HashMap<String, Instant>>,
}

impl TlsErrorThrottle {
    pub fn new() -> Self {
        Self::default()
    }

    /// Format a TLS handshake error if this client has not been logged within the quiet period.
    pub fn should_log(&self, host: &str, reason: &str) -> Option<String> {
        let mut seen = self.seen.lock();
        let now = Instant::now();
        if let Some(last) = seen.get(host) {
            if now.duration_since(*last) < TLS_ERROR_QUIET_PERIOD {
                return None;
            }
        }
        if seen.len() >= 1024 {
            seen.clear();
        }
        seen.insert(host.to_string(), now);

        let mut msg = format!("TLS handshake failed from {host}: {reason}");
        if reason.contains("certificate") {
            msg.push_str(
                " (the client does not trust the certificate; with a self-signed cert accept it in the browser, or use --sslcert/--sslkey with a trusted one)",
            );
        }
        msg.push_str(&format!(
            "; further handshake errors from this client are hidden for {}s",
            TLS_ERROR_QUIET_PERIOD.as_secs()
        ));
        Some(msg)
    }

    #[doc(hidden)]
    pub fn expire_host(&self, host: &str) {
        if let Some(t) = self.seen.lock().get_mut(host) {
            *t = Instant::now() - TLS_ERROR_QUIET_PERIOD - Duration::from_secs(1);
        }
    }
}

/// Serve a single HTTP connection over `io` using `router`.
async fn serve_conn<I>(
    io: I,
    _peer: SocketAddr,
    router: Router,
    is_tls: bool,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let svc = tower::service_fn(move |mut req: Request<Incoming>| {
        let r = router.clone();
        req.extensions_mut().insert(IsTlsConnection(is_tls));
        async move {
            let (parts, body) = req.into_parts();
            let req = Request::from_parts(parts, Body::new(body));
            r.oneshot(req).await
        }
    });
    let hyper_svc = TowerToHyperService::new(svc);
    let _ = AutoBuilder::new(TokioExecutor::new())
        .serve_connection(TokioIo::new(io), hyper_svc)
        .await;
}

/// Marker placed into request extensions indicating whether the request arrived over TLS.
#[derive(Debug, Clone, Copy)]
pub struct IsTlsConnection(pub bool);

/// Serve a plain HTTP connection that redirects non-media (or all) paths to HTTPS.
async fn serve_redirect_conn(
    io: TcpStream,
    _peer: SocketAddr,
    router: Option<Router>, // Some(router) when --http-media is enabled
    ssl_port: String,
) {
    let svc = tower::service_fn(move |mut req: Request<Incoming>| {
        let r = router.clone();
        let port = ssl_port.clone();
        async move {
            let path = req.uri().path().to_string();
            if let Some(media_router) = r {
                if is_media_path(&path) {
                    req.extensions_mut().insert(IsTlsConnection(false));
                    let (parts, body) = req.into_parts();
                    let req = Request::from_parts(parts, Body::new(body));
                    return media_router.oneshot(req).await;
                }
            }
            let host = req
                .headers()
                .get(header::HOST)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let pq = req
                .uri()
                .path_and_query()
                .map(|p| p.as_str())
                .unwrap_or("/");
            Ok::<_, std::convert::Infallible>(https_redirect_response(host, pq, &port))
        }
    });
    let hyper_svc = TowerToHyperService::new(svc);
    let _ = AutoBuilder::new(TokioExecutor::new())
        .serve_connection(TokioIo::new(io), hyper_svc)
        .await;
}

/// Run a plain HTTP listener until `shutdown` fires.
pub async fn run_http_listener(
    listener: TcpListener,
    router: Router,
    force_https: bool,
    http_media: bool,
    ssl_port: String,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return;
                }
            }
            res = listener.accept() => {
                match res {
                    Ok((stream, peer)) => {
                        let r = router.clone();
                        let sp = ssl_port.clone();
                        tokio::spawn(async move {
                            if force_https {
                                let media_router = if http_media { Some(r) } else { None };
                                serve_redirect_conn(stream, peer, media_router, sp).await;
                            } else {
                                serve_conn(stream, peer, r, false).await;
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!("http accept error: {e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

/// Run the split TLS/HTTP listener: connections starting with `0x16` are handled via `rustls`,
/// anything else is redirected to `https://` via `307 Temporary Redirect`.
pub async fn run_split_tls_listener(
    listener: TcpListener,
    router: Router,
    tls_config: Arc<rustls::ServerConfig>,
    ssl_port: String,
    throttle: Arc<TlsErrorThrottle>,
    mut shutdown: watch::Receiver<bool>,
) {
    let acceptor = TlsAcceptor::from(tls_config);
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return;
                }
            }
            res = listener.accept() => {
                match res {
                    Ok((stream, peer)) => {
                        let r = router.clone();
                        let acc = acceptor.clone();
                        let sp = ssl_port.clone();
                        let thr = throttle.clone();
                        tokio::spawn(async move {
                            match sniff_is_tls(&stream, SNIFF_TIMEOUT).await {
                                Ok(true) => {
                                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acc.accept(stream)).await {
                                        Ok(Ok(tls_stream)) => {
                                            serve_conn(tls_stream, peer, r, true).await;
                                        }
                                        Ok(Err(e)) => {
                                            let host = peer.ip().to_string();
                                            if let Some(msg) = thr.should_log(&host, &e.to_string()) {
                                                tracing::warn!("{msg}");
                                            }
                                        }
                                        Err(_) => {
                                            let host = peer.ip().to_string();
                                            if let Some(msg) = thr.should_log(&host, "TLS handshake timeout") {
                                                tracing::warn!("{msg}");
                                            }
                                        }
                                    }
                                }
                                Ok(false) => {
                                    serve_redirect_conn(stream, peer, None, sp).await;
                                }
                                Err(_) => {
                                    // Silent or aborted client; drop quietly without blocking others.
                                }
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!("https accept error: {e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

/// Bind TCP listeners for the configured IP list (empty = `0.0.0.0`).
pub async fn bind_listeners(ips: &[String], port: &str) -> anyhow::Result<Vec<TcpListener>> {
    let addrs = normalize_bind_addrs(ips, port);
    let mut listeners = Vec::with_capacity(addrs.len());
    for addr in addrs {
        let ln = TcpListener::bind(&addr)
            .await
            .map_err(|e| anyhow::anyhow!("listen {addr}: {e}"))?;
        listeners.push(ln);
    }
    Ok(listeners)
}

fn normalize_bind_addrs(ips: &[String], port: &str) -> Vec<String> {
    let filtered: Vec<&str> = ips
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    if filtered.is_empty() {
        return vec![format!("0.0.0.0:{port}")];
    }
    filtered
        .into_iter()
        .map(|ip| {
            if ip.contains(':') && !ip.starts_with('[') {
                format!("[{ip}]:{port}")
            } else {
                format!("{ip}:{port}")
            }
        })
        .collect()
}

/// Discover non-loopback, non-link-local local IP addresses for self-signed cert SANs.
/// Uses UDP connect trick (no packets sent) as a zero-dependency cross-platform fallback.
pub fn get_local_ips() -> Vec<String> {
    let mut ips = Vec::new();
    for probe in ["8.8.8.8:80", "1.1.1.1:80", "[2001:4860:4860::8888]:80"] {
        if let Ok(sock) = std::net::UdpSocket::bind(if probe.starts_with('[') {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        }) {
            if sock.connect(probe).is_ok() {
                if let Ok(local) = sock.local_addr() {
                    let ip = local.ip();
                    if is_usable_local_ip(ip) {
                        let s = ip.to_string();
                        if !ips.contains(&s) {
                            ips.push(s);
                        }
                    }
                }
            }
        }
    }
    ips.sort();
    ips
}

fn is_usable_local_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => !v4.is_loopback() && !v4.is_unspecified() && !v4.is_link_local(),
        IpAddr::V6(v6) => {
            let seg0 = v6.segments()[0];
            let is_ll = (seg0 & 0xffc0) == 0xfe80;
            !v6.is_loopback() && !v6.is_unspecified() && !is_ll && !v6.is_multicast()
        }
    }
}

/// Compute cert SAN IPs from bound `--ip` flags (or all local IPs when unspecified).
pub fn cert_ips(bound_ips: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for s in bound_ips {
        if let Ok(ip) = s.trim().parse::<IpAddr>() {
            if !ip.is_unspecified() {
                out.push(ip.to_string());
                continue;
            }
        }
        return get_local_ips();
    }
    if out.is_empty() {
        get_local_ips()
    } else {
        out
    }
}
