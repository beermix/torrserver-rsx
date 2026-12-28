//! Shared utilities: natural string sort, byte formatting, peer ID generator,
//! P2P IP blocklist, remote trackers mirror manager, image URL verifier,
//! pure-Rust `rustls-rustcrypto` HTTP client builder, and async token-bucket rate limiter.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use parking_lot::{Mutex, RwLock};
use rand::Rng;
use tokio::sync::Mutex as AsyncMutex;
use url::Url;

/// Built-in remote trackers list mirrors, tried in order (matches Go `settings.DefaultTrackersListURLs`).
pub const DEFAULT_TRACKERS_LIST_URLS: &[&str] = &[
    "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best_ip.txt",
    "https://ngosang.github.io/trackerslist/trackers_best_ip.txt",
    "https://cdn.jsdelivr.net/gh/ngosang/trackerslist@master/trackers_best_ip.txt",
    "https://raw.githack.com/ngosang/trackerslist/master/trackers_best_ip.txt",
];

/// Built-in local fallback trackers (verified live HTTP + UDP endpoints, no dead/WSS stubs).
pub const DEFAULT_TRACKERS_TEXT: &str = "\
http://tracker.opentrackr.org:1337/announce
http://43.250.54.126:6969/announce
http://135.125.236.64:6969/announce
http://211.75.205.188:6969/announce
http://tracker2.itzmx.com:6961/announce
http://tracker.internetwarriors.net:1337/announce
udp://open.stealth.si:80/announce
udp://tracker.torrent.eu.org:451/announce
udp://tracker-udp.gbitt.info:80/announce
udp://opentor.net:6969/announce
udp://exodus.desync.com:6969/announce
udp://explodie.org:6969/announce
udp://209.141.59.16:6969/announce
udp://185.121.168.96:1337/announce";

/// Natural numeric string comparator matching Go `server/utils/strings.go::CompareStrings`.
pub fn compare_strings(first: &str, second: &str) -> Ordering {
    if first == second {
        return Ordering::Equal;
    }
    let fb = first.as_bytes();
    let sb = second.as_bytes();
    let min_len = fb.len().min(sb.len());
    let mut prefix_len = 0;
    while prefix_len < min_len && fb[prefix_len] == sb[prefix_len] {
        prefix_len += 1;
    }
    // Back up to the first digit of a number the common prefix ends in ("1" of "1" and "10")
    while prefix_len > 0 && fb[prefix_len - 1].is_ascii_digit() {
        prefix_len -= 1;
    }
    let r1 = &first[prefix_len..];
    let r2 = &second[prefix_len..];

    let n1 = number_prefix(r1);
    let n2 = number_prefix(r2);
    match (n1, n2) {
        (Some(a), Some(b)) => {
            if a == b {
                r1.cmp(r2)
            } else {
                a.cmp(&b)
            }
        }
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => r1.cmp(r2),
    }
}

fn number_prefix(s: &str) -> Option<u128> {
    let end = s
        .bytes()
        .take_while(|b| b.is_ascii_digit())
        .count();
    if end == 0 {
        return None;
    }
    s[..end].parse::<u128>().ok()
}

/// Human-readable byte formatter matching Go `server/utils/strings.go::Format`.
pub fn format_bytes(b: f64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;
    const PB: f64 = TB * 1024.0;
    const EB: f64 = PB * 1024.0;

    if b >= EB {
        format!("{:.2}EB", b / EB)
    } else if b >= PB {
        format!("{:.2}PB", b / PB)
    } else if b >= TB {
        format!("{:.2}TB", b / TB)
    } else if b >= GB {
        format!("{:.2}GB", b / GB)
    } else if b >= MB {
        format!("{:.2}MB", b / MB)
    } else if b >= KB {
        format!("{:.2}KB", b / KB)
    } else if b == 0.0 {
        "0".to_string()
    } else {
        format!("{}B", b as i64)
    }
}

/// Generates a 20-byte BitTorrent peer ID with the given prefix (e.g. `"-qB4390-"`).
pub fn peer_id_random(prefix: &str) -> [u8; 20] {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut id = [0u8; 20];
    let pb = prefix.as_bytes();
    let copy_len = pb.len().min(20);
    id[..copy_len].copy_from_slice(&pb[..copy_len]);
    let mut rnd = [0u8; 20];
    rand::rng().fill_bytes(&mut rnd);
    for i in copy_len..20 {
        id[i] = ALPHABET[(rnd[i] as usize) % ALPHABET.len()];
    }
    id
}

/// Checks if an IP is private/loopback/link-local.
pub fn is_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_multicast()
                || v4.is_unspecified()
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || ((v6.segments()[0] & 0xffc0) == 0xfe80)
                || ((v6.segments()[0] & 0xfe00) == 0xfc00)
        }
    }
}

/// Builds a pure-Rust `reqwest::Client` using `rustls-rustcrypto` and `webpki-roots`.
pub fn build_http_client(
    timeout: Duration,
    proxy_url: Option<&str>,
    user_agent: &str,
) -> Result<reqwest::Client> {
    build_http_client_with_redirects(timeout, proxy_url, user_agent, false)
}

/// Builds a pure-Rust `reqwest::Client` allowing HTTP redirects (for HTTP trackers like `korsars.pro`).
pub fn build_http_client_with_redirects(
    timeout: Duration,
    proxy_url: Option<&str>,
    user_agent: &str,
    follow_redirects: bool,
) -> Result<reqwest::Client> {
    build_http_client_inner(timeout, proxy_url, user_agent, follow_redirects, false, None)
}

/// Builds a pure-Rust `reqwest::Client` tuned for BitTorrent HTTP trackers:
/// follows up to 5 redirects, sets a 3s connect timeout, and disables idle keep-alive pooling
/// (avoiding stale proxy connection reuse errors against e.g. `tachyon-core`).
pub fn build_tracker_http_client(
    timeout: Duration,
    proxy_url: Option<&str>,
    user_agent: &str,
) -> Result<reqwest::Client> {
    build_http_client_inner(
        timeout,
        proxy_url,
        user_agent,
        true,
        true,
        Some(Duration::from_secs(3)),
    )
}

fn build_http_client_inner(
    timeout: Duration,
    proxy_url: Option<&str>,
    user_agent: &str,
    follow_redirects: bool,
    disable_idle_pool: bool,
    connect_timeout: Option<Duration>,
) -> Result<reqwest::Client> {
    let provider = Arc::new(rustls_rustcrypto::provider());
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed to configure rustls TLS versions")?
        .with_root_certificates(root_store)
        .with_no_client_auth();

    let policy = if follow_redirects {
        reqwest::redirect::Policy::limited(5)
    } else {
        reqwest::redirect::Policy::none()
    };
    let mut builder = reqwest::Client::builder()
        .tls_backend_preconfigured(tls_config)
        .timeout(timeout)
        .user_agent(user_agent)
        .redirect(policy);

    if disable_idle_pool {
        builder = builder.pool_max_idle_per_host(0);
    }
    if let Some(ct) = connect_timeout {
        builder = builder.connect_timeout(ct);
    }

    if let Some(p_url) = proxy_url {
        let proxy = reqwest::Proxy::all(p_url)
            .with_context(|| format!("invalid reqwest proxy URL: {p_url}"))?;
        builder = builder.proxy(proxy);
    } else {
        builder = builder.no_proxy();
    }

    builder.build().context("failed to build reqwest client")
}

/// P2P IP blocklist (`blocklist` file: `Description:start_ip-end_ip`).
#[derive(Debug, Default, Clone)]
pub struct IpBlocklist {
    v4_ranges: Vec<(u32, u32)>,
    v6_ranges: Vec<(u128, u128)>,
}

impl IpBlocklist {
    pub fn parse(text: &str) -> Self {
        let mut v4_ranges = Vec::new();
        let mut v6_ranges = Vec::new();

        for raw in text.lines() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let range_part = match line.rsplit_once(':') {
                Some((_, r)) => r.trim(),
                None => line,
            };
            let Some((start_s, end_s)) = range_part.split_once('-') else {
                continue;
            };
            let (Ok(start), Ok(end)) = (
                start_s.trim().parse::<IpAddr>(),
                end_s.trim().parse::<IpAddr>(),
            ) else {
                continue;
            };
            match (start, end) {
                (IpAddr::V4(a), IpAddr::V4(b)) => {
                    let s = u32::from(a);
                    let e = u32::from(b);
                    v4_ranges.push((s.min(e), s.max(e)));
                }
                (IpAddr::V6(a), IpAddr::V6(b)) => {
                    let s = u128::from(a);
                    let e = u128::from(b);
                    v6_ranges.push((s.min(e), s.max(e)));
                }
                _ => {}
            }
        }

        Self::merge_u32(&mut v4_ranges);
        Self::merge_u128(&mut v6_ranges);
        Self {
            v4_ranges,
            v6_ranges,
        }
    }

    pub fn load_from_dir(dir: &Path) -> Self {
        let path = dir.join("blocklist");
        match std::fs::read_to_string(&path) {
            Ok(text) => Self::parse(&text),
            Err(_) => Self::default(),
        }
    }

    pub fn len(&self) -> usize {
        self.v4_ranges.len() + self.v6_ranges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.v4_ranges.is_empty() && self.v6_ranges.is_empty()
    }

    pub fn is_blocked(&self, ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(v4) => {
                let target = u32::from(v4);
                let idx = self.v4_ranges.partition_point(|&(s, _)| s <= target);
                idx > 0 && target <= self.v4_ranges[idx - 1].1
            }
            IpAddr::V6(v6) => {
                let target = u128::from(v6);
                let idx = self.v6_ranges.partition_point(|&(s, _)| s <= target);
                idx > 0 && target <= self.v6_ranges[idx - 1].1
            }
        }
    }

    fn merge_u32(ranges: &mut Vec<(u32, u32)>) {
        if ranges.len() <= 1 {
            return;
        }
        ranges.sort_unstable();
        let mut out: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
        for (s, e) in ranges.drain(..) {
            if let Some(last) = out.last_mut()
                && s <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(e);
                continue;
            }
            out.push((s, e));
        }
        *ranges = out;
    }

    fn merge_u128(ranges: &mut Vec<(u128, u128)>) {
        if ranges.len() <= 1 {
            return;
        }
        ranges.sort_unstable();
        let mut out: Vec<(u128, u128)> = Vec::with_capacity(ranges.len());
        for (s, e) in ranges.drain(..) {
            if let Some(last) = out.last_mut()
                && s <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(e);
                continue;
            }
            out.push((s, e));
        }
        *ranges = out;
    }
}

/// Parses newline-separated tracker URLs (matching Go `parseTrackerLines`).
pub fn parse_tracker_lines(text: &str) -> Vec<String> {
    let mut ret = Vec::new();
    for line in text.lines() {
        let s = line.trim();
        if s.is_empty() || s.starts_with('#') {
            continue;
        }
        if s.starts_with("udp") || s.starts_with("http") || s.starts_with("wss") {
            ret.push(s.to_string());
        }
    }
    ret
}

/// Reads optional local `trackers.txt` from `data_dir`.
pub fn get_trackers_from_file(data_dir: &Path) -> Vec<String> {
    let path = data_dir.join("trackers.txt");
    let Ok(buf) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    buf.lines()
        .map(str::trim)
        .filter(|l| l.starts_with("udp") || l.starts_with("http"))
        .map(ToOwned::to_owned)
        .collect()
}

/// Non-blocking remote trackers mirror manager (1:1 port of Go `torr/utils/torrent.go`).
pub struct TrackersManager {
    custom_url: RwLock<String>,
    default_trackers_text: RwLock<String>,
    mirror_urls: RwLock<Vec<String>>,
    loaded: RwLock<Option<Vec<String>>>,
    fetch_gen: AtomicU64,
    prefetch_started_gen: Mutex<u64>,
    fetch_timeout: Duration,
    proxy_url: RwLock<Option<String>>,
}

impl TrackersManager {
    pub fn new(custom_url: String, default_trackers_text: String, proxy_url: Option<String>) -> Arc<Self> {
        Arc::new(Self {
            custom_url: RwLock::new(custom_url),
            default_trackers_text: RwLock::new(default_trackers_text),
            mirror_urls: RwLock::new(
                DEFAULT_TRACKERS_LIST_URLS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
            ),
            loaded: RwLock::new(None),
            fetch_gen: AtomicU64::new(0),
            prefetch_started_gen: Mutex::new(u64::MAX),
            fetch_timeout: Duration::from_secs(5),
            proxy_url: RwLock::new(proxy_url),
        })
    }

    pub fn with_mirrors_and_timeout(
        custom_url: String,
        mirror_urls: Vec<String>,
        default_trackers_text: String,
        fetch_timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            custom_url: RwLock::new(custom_url),
            default_trackers_text: RwLock::new(default_trackers_text),
            mirror_urls: RwLock::new(mirror_urls),
            loaded: RwLock::new(None),
            fetch_gen: AtomicU64::new(0),
            prefetch_started_gen: Mutex::new(u64::MAX),
            fetch_timeout,
            proxy_url: RwLock::new(None),
        })
    }

    pub fn reconfigure(
        self: &Arc<Self>,
        custom_url: String,
        default_trackers_text: String,
        proxy_url: Option<String>,
    ) {
        self.reconfigure_with_prefetch(custom_url, default_trackers_text, proxy_url, true);
    }

    pub fn reconfigure_with_prefetch(
        self: &Arc<Self>,
        custom_url: String,
        default_trackers_text: String,
        proxy_url: Option<String>,
        should_prefetch: bool,
    ) {
        *self.custom_url.write() = custom_url;
        *self.default_trackers_text.write() = default_trackers_text;
        *self.proxy_url.write() = proxy_url;
        *self.loaded.write() = None;
        self.fetch_gen.fetch_add(1, AtomicOrdering::SeqCst);
        if should_prefetch {
            self.prefetch();
        }
    }

    pub fn configured_default_trackers(&self) -> Vec<String> {
        let text = self.default_trackers_text.read();
        let parsed = parse_tracker_lines(&text);
        if !parsed.is_empty() {
            return parsed;
        }
        parse_tracker_lines(DEFAULT_TRACKERS_TEXT)
    }

    pub fn configured_list_urls(&self) -> Vec<String> {
        let custom = self.custom_url.read().trim().to_string();
        let mirrors = self.mirror_urls.read().clone();
        let mut seen = HashSet::new();
        let mut urls = Vec::new();
        let mut add = |u: String| {
            if !u.is_empty() && seen.insert(u.clone()) {
                urls.push(u);
            }
        };
        add(custom);
        for m in mirrors {
            add(m);
        }
        urls
    }

    /// Returns cached remote+local trackers if ready, or local fallback immediately without blocking.
    pub fn get_def_trackers(&self) -> Vec<String> {
        if let Some(cached) = self.loaded.read().as_ref() {
            return cached.clone();
        }
        self.configured_default_trackers()
    }

    pub fn is_loaded(&self) -> bool {
        self.loaded.read().is_some()
    }

    /// Starts background fetch (deduplicated per generation).
    pub fn prefetch(self: &Arc<Self>) {
        let generation = self.fetch_gen.load(AtomicOrdering::SeqCst);
        {
            let mut started = self.prefetch_started_gen.lock();
            if *started == generation {
                return;
            }
            *started = generation;
        }

        let local = self.configured_default_trackers();
        let urls = self.configured_list_urls();
        if urls.is_empty() {
            self.set_loaded(generation, local);
            return;
        }

        let this = Arc::clone(self);
        tokio::spawn(async move {
            match this.fetch_from_urls(&urls, &local).await {
                Ok((merged, used_url)) => {
                    tracing::info!(
                        "trackerslist loaded from {used_url}: {} remote + {} local",
                        merged.len().saturating_sub(local.len()),
                        local.len()
                    );
                    this.set_loaded(generation, merged);
                }
                Err(e) => {
                    tracing::warn!("trackerslist fetch failed, using DefaultTrackers: {e}");
                    this.set_loaded(generation, local);
                }
            }
        });
    }

    /// Clears cache and bumps generation, triggering a fresh background prefetch.
    pub fn invalidate_cache(self: &Arc<Self>) {
        *self.loaded.write() = None;
        self.fetch_gen.fetch_add(1, AtomicOrdering::SeqCst);
        self.prefetch();
    }

    /// Refreshes remote trackers once; keeps existing cache on failure or generation mismatch.
    pub async fn refresh_once(&self) {
        let urls = self.configured_list_urls();
        if urls.is_empty() {
            return;
        }
        let generation = self.fetch_gen.load(AtomicOrdering::SeqCst);
        let local = self.configured_default_trackers();
        match self.fetch_from_urls(&urls, &local).await {
            Ok((merged, used_url)) => {
                if self.fetch_gen.load(AtomicOrdering::SeqCst) == generation {
                    let mut guard = self.loaded.write();
                    if self.fetch_gen.load(AtomicOrdering::SeqCst) == generation {
                        *guard = Some(merged);
                        tracing::info!("trackerslist refreshed from {used_url}");
                    }
                }
            }
            Err(e) => {
                tracing::debug!("trackerslist refresh failed: {e}");
            }
        }
    }

    fn set_loaded(&self, generation: u64, trackers: Vec<String>) {
        if self.fetch_gen.load(AtomicOrdering::SeqCst) != generation {
            return;
        }
        let mut guard = self.loaded.write();
        if self.fetch_gen.load(AtomicOrdering::SeqCst) != generation {
            return;
        }
        *guard = Some(trackers);
    }

    async fn fetch_from_urls(&self, urls: &[String], local: &[String]) -> Result<(Vec<String>, String)> {
        if urls.is_empty() {
            anyhow::bail!("no trackers list URLs");
        }
        let proxy = self.proxy_url.read().clone();
        let client = build_http_client_with_redirects(
            self.fetch_timeout,
            proxy.as_deref(),
            "qBittorrent/4.3.9",
            true,
        )?;
        let mut errs = Vec::new();
        for url in urls {
            match Self::fetch_single_url(&client, url, local).await {
                Ok(merged) => return Ok((merged, url.clone())),
                Err(e) => errs.push(format!("{url}: {e}")),
            }
        }
        anyhow::bail!("all URLs failed: {}", errs.join("; "))
    }

    async fn fetch_single_url(
        client: &reqwest::Client,
        url: &str,
        local: &[String],
    ) -> Result<Vec<String>> {
        let resp = client.get(url).send().await?;
        if !resp.status().is_success() {
            anyhow::bail!("status {}", resp.status().as_u16());
        }
        let body = resp.text().await?;
        let mut remote: Vec<String> = body
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.starts_with('#'))
            .map(ToOwned::to_owned)
            .collect();
        if remote.is_empty() {
            anyhow::bail!("empty list");
        }
        remote.extend(local.iter().cloned());
        Ok(remote)
    }
}

/// Validates a poster image URL (1:1 port of Go `torr/utils/webImageChecker.go::CheckImgUrl`).
///
/// Returns `(ok, verified)`:
/// - `(false, false)` for invalid scheme or non-image body
/// - `(true, true)` when valid JPEG/PNG/GIF/WebP headers are decoded
/// - `(true, false)` on network timeout or transport error
pub async fn check_img_url(link: &str) -> (bool, bool) {
    check_img_url_with_timeout(link, Duration::from_secs(5)).await
}

pub async fn check_img_url_with_timeout(link: &str, timeout: Duration) -> (bool, bool) {
    if link.is_empty() {
        return (false, false);
    }
    let Ok(u) = Url::parse(link) else {
        return (false, false);
    };
    if !matches!(u.scheme(), "http" | "https") || u.host_str().is_none() {
        return (false, false);
    }

    let Ok(client) = build_http_client(timeout, None, "Mozilla/5.0") else {
        return (true, false);
    };

    let res = tokio::time::timeout(timeout, async {
        let resp = client.get(link).send().await?;
        let mut buf = Vec::new();
        let mut stream = resp;
        while let Some(chunk) = stream.chunk().await? {
            let take = (2 * 1024 * 1024usize).saturating_sub(buf.len());
            if take == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..chunk.len().min(take)]);
            if buf.len() >= 2 * 1024 * 1024 {
                break;
            }
        }
        Ok::<Vec<u8>, reqwest::Error>(buf)
    })
    .await;

    let body = match res {
        Ok(Ok(b)) => b,
        Ok(Err(_)) | Err(_) => return (true, false),
    };

    if is_valid_image_bytes(&body, link.ends_with(".webp")) {
        (true, true)
    } else {
        (false, false)
    }
}

fn is_valid_image_bytes(data: &[u8], expect_webp: bool) -> bool {
    if data.len() < 12 {
        return false;
    }
    let is_webp = &data[0..4] == b"RIFF" && &data[8..12] == b"WEBP";
    if expect_webp {
        return is_webp;
    }
    // JPEG: SOI (FF D8) + valid marker FF
    let is_jpeg = data.len() >= 4 && data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF;
    // PNG: 8-byte signature
    let is_png = data.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
    // GIF: GIF87a or GIF89a
    let is_gif = data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a");
    is_jpeg || is_png || is_gif || is_webp
}

/// Async token-bucket rate limiter (bytes/sec; 0 = unlimited).
pub struct TokenBucket {
    bytes_per_sec: u64,
    burst: f64,
    state: AsyncMutex<BucketState>,
}

struct BucketState {
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    /// Creates a rate limiter from `rate_kb_per_sec` (0 = unlimited).
    pub fn from_kb_per_sec(rate_kb_per_sec: i32) -> Option<Arc<Self>> {
        if rate_kb_per_sec <= 0 {
            return None;
        }
        let bytes_per_sec = (rate_kb_per_sec as u64) * 1024;
        let burst = (bytes_per_sec.max(16 * 1024)) as f64;
        Some(Arc::new(Self {
            bytes_per_sec,
            burst,
            state: AsyncMutex::new(BucketState {
                tokens: burst,
                last: Instant::now(),
            }),
        }))
    }

    pub async fn consume(&self, bytes: usize) {
        if bytes == 0 || self.bytes_per_sec == 0 {
            return;
        }
        let need = bytes as f64;
        loop {
            let wait = {
                let mut st = self.state.lock().await;
                let now = Instant::now();
                let elapsed = now.duration_since(st.last).as_secs_f64();
                st.last = now;
                st.tokens = (st.tokens + elapsed * (self.bytes_per_sec as f64)).min(self.burst);
                if st.tokens >= need {
                    st.tokens -= need;
                    return;
                }
                let deficit = need - st.tokens;
                st.tokens = 0.0;
                Duration::from_secs_f64(deficit / (self.bytes_per_sec as f64))
            };
            tokio::time::sleep(wait).await;
        }
    }
}

/// Helper for parsing IPv4/IPv6 from string without panicking.
pub fn parse_non_private_v4(s: &str) -> Option<Ipv4Addr> {
    let ip: Ipv4Addr = s.trim().parse().ok()?;
    if is_private_ip(IpAddr::V4(ip)) {
        None
    } else {
        Some(ip)
    }
}

pub fn parse_non_private_v6(s: &str) -> Option<Ipv6Addr> {
    let ip: Ipv6Addr = s.trim().parse().ok()?;
    if is_private_ip(IpAddr::V6(ip)) {
        None
    } else {
        Some(ip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn compare_strings_natural_order() {
        let mut v = vec!["ep10.mkv", "ep2.mkv", "ep1.mkv", "ep20.mkv"];
        v.sort_by(|a, b| compare_strings(a, b));
        assert_eq!(v, vec!["ep1.mkv", "ep2.mkv", "ep10.mkv", "ep20.mkv"]);
    }

    #[test]
    fn ip_blocklist_checks_ranges() {
        let bl = IpBlocklist::parse(
            "# comment\nBadNet:1.2.3.0-1.2.3.255\nOther:10.0.0.1-10.0.0.5\n",
        );
        assert_eq!(bl.len(), 2);
        assert!(bl.is_blocked("1.2.3.42".parse().unwrap()));
        assert!(!bl.is_blocked("1.2.4.1".parse().unwrap()));
        assert!(bl.is_blocked("10.0.0.5".parse().unwrap()));
    }

    async fn spawn_http_server<F>(handler: F) -> String
    where
        F: Fn() -> (u16, &'static str, Vec<u8>) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 1024];
                    let _ = stream.read(&mut req_buf).await;
                    let (status, ct, body) = h();
                    let status_text = match status {
                        200 => "OK",
                        403 => "Forbidden",
                        _ => "Error",
                    };
                    let header = format!(
                        "HTTP/1.1 {status} {status_text}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                });
            }
        });
        format!("http://{addr}")
    }

    /// Port of Go `torr/utils/webImageChecker_test.go::TestCheckImgUrl`.
    #[tokio::test]
    async fn check_img_url_cases() {
        for link in [
            "",
            "javascript:alert(1)",
            "data:text/html,<script>alert(1)</script>",
            "file:///etc/passwd",
        ] {
            let (ok, _) = check_img_url(link).await;
            assert!(!ok, "{link:?} should be rejected");
        }

        // Minimal valid JPEG SOI + APP0 header
        let jpeg_bytes = vec![
            0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00, 0x01, 0x01, 0x00,
            0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0xFF, 0xD9,
        ];
        let ok_url = spawn_http_server(move || (200, "image/jpeg", jpeg_bytes.clone())).await;
        let (ok, verified) = check_img_url(&format!("{ok_url}/poster.jpg")).await;
        assert!(ok && verified, "jpeg should be ok and verified");

        let html_url =
            spawn_http_server(|| (200, "text/html", b"<html>not an image</html>".to_vec())).await;
        let (ok, _) = check_img_url(&format!("{html_url}/index.html")).await;
        assert!(!ok, "html should be rejected");

        // Hanging server -> timeout returns (true, false)
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hang_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((_s, _)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });
        let (ok, verified) = check_img_url_with_timeout(
            &format!("http://{hang_addr}/poster.jpg"),
            Duration::from_millis(200),
        )
        .await;
        assert!(ok && !verified, "timeout should be ok=true, verified=false");
    }

    /// Port of Go `torr/utils/torrent_trackers_test.go`.
    #[tokio::test]
    async fn trackers_manager_prefetch_fallback_and_refresh() {
        let fail_url = spawn_http_server(|| (403, "text/plain", b"blocked".to_vec())).await;
        let counter = Arc::new(AtomicUsize::new(0));
        let c2 = Arc::clone(&counter);
        let ok_url = spawn_http_server(move || {
            let n = c2.fetch_add(1, AtomicOrdering::SeqCst) + 1;
            let body = format!("udp://mirror-v{n}.example:1337/announce\n").into_bytes();
            (200, "text/plain", body)
        })
        .await;

        let local = "udp://local.example:80/announce".to_string();
        let mgr = TrackersManager::with_mirrors_and_timeout(
            String::new(),
            vec![fail_url.clone(), ok_url.clone()],
            local.clone(),
            Duration::from_secs(2),
        );

        // Instant fallback before prefetch completes
        assert_eq!(mgr.get_def_trackers(), vec![local.clone()]);

        mgr.prefetch();
        mgr.prefetch(); // deduped same generation
        for _ in 0..100 {
            if mgr.is_loaded() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(mgr.is_loaded());
        assert_eq!(
            mgr.get_def_trackers(),
            vec![
                "udp://mirror-v1.example:1337/announce".to_string(),
                local.clone(),
            ]
        );
        assert_eq!(counter.load(AtomicOrdering::SeqCst), 1);

        // Periodic refresh updates to v2
        mgr.refresh_once().await;
        assert_eq!(
            mgr.get_def_trackers(),
            vec![
                "udp://mirror-v2.example:1337/announce".to_string(),
                local.clone(),
            ]
        );

        // Invalidate triggers v3
        mgr.invalidate_cache();
        for _ in 0..100 {
            if mgr.is_loaded() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            mgr.get_def_trackers(),
            vec![
                "udp://mirror-v3.example:1337/announce".to_string(),
                local,
            ]
        );
    }
}
