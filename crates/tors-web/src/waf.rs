//! Web Application Firewall (WAF): IP CIDR/range ACL and Referer/Origin denylist.
//!
//! Full 1:1 port of `server/web/waf/{iplist,parse,referer,store,waf}.go`.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use ipnet::IpNet;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::AppState;

/// Optional request extension used by tests (or custom listeners) to supply peer `SocketAddr`.
#[derive(Debug, Clone, Copy)]
pub struct ClientAddr(pub SocketAddr);

/// Built-in blocked referer domains (always enforced, never bypassed by IP whitelist).
pub const DEFAULT_BLOCKED_REFERERS: &[&str] = &[
    "abhq.ru",
    "abmsx.tech",
    "akter.black",
    "bylampa.online",
    "lampa.click",
    "lampa.land",
    "lampa1.ru",
    "line.pm",
    "nnmtv.pw",
    "tvigl.info",
    "uspeh.sbs",
    "usph.xyz",
    "xabb.ru",
];

const MAX_SCANNER_TOKEN_SIZE: usize = 1024 * 1024;

/// Warning produced while parsing a WAF list.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WafWarning {
    pub list: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub line: usize,
    pub code: String,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

#[derive(Debug, Clone)]
pub struct ParseWarning {
    pub line: usize,
    pub code: &'static str,
}

/// Inclusive IP range with optional description.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IpRange {
    pub first: IpAddr,
    pub last: IpAddr,
    pub description: String,
}

/// Sorted list of IP ranges supporting fast lookup.
#[derive(Debug, Clone, Default)]
pub struct IpList {
    ranges: Vec<IpRange>,
}

impl IpList {
    pub fn new(mut ranges: Vec<IpRange>) -> Self {
        ranges.sort_by(|a, b| {
            cmp_ip(a.first, b.first).then_with(|| cmp_ip(a.last, b.last))
        });
        Self { ranges }
    }

    pub fn num_ranges(&self) -> usize {
        self.ranges.len()
    }

    pub fn lookup(&self, ip: IpAddr) -> Option<&IpRange> {
        let ip = normalize_ip(ip);
        for r in &self.ranges {
            if same_family(r.first, ip)
                && same_family(r.last, ip)
                && cmp_ip(r.first, ip) <= std::cmp::Ordering::Equal
                && cmp_ip(ip, r.last) <= std::cmp::Ordering::Equal
            {
                return Some(r);
            }
        }
        None
    }
}

fn normalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                IpAddr::V4(v4)
            } else {
                IpAddr::V6(v6)
            }
        }
        v4 => v4,
    }
}

fn same_family(a: IpAddr, b: IpAddr) -> bool {
    matches!((a, b), (IpAddr::V4(_), IpAddr::V4(_)) | (IpAddr::V6(_), IpAddr::V6(_)))
}

fn cmp_ip(a: IpAddr, b: IpAddr) -> std::cmp::Ordering {
    match (a, b) {
        (IpAddr::V4(x), IpAddr::V4(y)) => x.octets().cmp(&y.octets()),
        (IpAddr::V6(x), IpAddr::V6(y)) => x.octets().cmp(&y.octets()),
        (IpAddr::V4(_), IpAddr::V6(_)) => std::cmp::Ordering::Less,
        (IpAddr::V6(_), IpAddr::V4(_)) => std::cmp::Ordering::Greater,
    }
}

/// Parse an IP list buffer (lines of `# comment`, `ip`, `first-last`, `cidr`, `desc:spec`).
pub fn scan_buf(buf: &str) -> (IpList, Vec<ParseWarning>) {
    if buf.is_empty() {
        return (IpList::new(vec![]), vec![]);
    }
    let mut ranges = Vec::new();
    let mut warnings = Vec::new();
    for (idx, line) in buf.lines().enumerate() {
        let line_no = idx + 1;
        if line.len() > MAX_SCANNER_TOKEN_SIZE {
            warnings.push(ParseWarning {
                line: line_no,
                code: "line_too_long",
            });
            continue;
        }
        match parse_line(line) {
            Ok(Some(r)) => ranges.push(r),
            Ok(None) => {}
            Err(()) => warnings.push(ParseWarning {
                line: line_no,
                code: "invalid_ip_range",
            }),
        }
    }
    (IpList::new(ranges), warnings)
}

pub fn parse_line(raw: &str) -> Result<Option<IpRange>, ()> {
    let line = raw.trim();
    if line.is_empty() || line.starts_with('#') {
        return Ok(None);
    }

    if let Ok((first, last)) = parse_ip_spec(line) {
        return Ok(Some(IpRange {
            first,
            last,
            description: String::new(),
        }));
    }

    let colon = line.find(':').ok_or(())?;
    if colon == 0 {
        return Err(());
    }
    let desc = line[..colon].trim();
    let spec = line[colon + 1..].trim();
    if desc.is_empty() || spec.is_empty() {
        return Err(());
    }
    let (first, last) = parse_ip_spec(spec)?;
    Ok(Some(IpRange {
        first,
        last,
        description: desc.to_string(),
    }))
}

fn parse_ip_spec(spec: &str) -> Result<(IpAddr, IpAddr), ()> {
    let spec = spec.trim();
    if spec.is_empty() {
        return Err(());
    }

    if spec.contains('/') {
        let net: IpNet = spec.parse().map_err(|_| ())?;
        let first = normalize_ip(net.network());
        let last = normalize_ip(net.broadcast());
        if !same_family(first, last) {
            return Err(());
        }
        return Ok((first, last));
    }

    if let Some(pos) = find_range_hyphen(spec) {
        let left = spec[..pos].trim();
        let right = spec[pos + 1..].trim();
        let first = normalize_ip(left.parse::<IpAddr>().map_err(|_| ())?);
        let last = normalize_ip(right.parse::<IpAddr>().map_err(|_| ())?);
        if !same_family(first, last) || cmp_ip(first, last) == std::cmp::Ordering::Greater {
            return Err(());
        }
        return Ok((first, last));
    }

    let ip = normalize_ip(spec.parse::<IpAddr>().map_err(|_| ())?);
    Ok((ip, ip))
}

fn find_range_hyphen(spec: &str) -> Option<usize> {
    let bytes = spec.as_bytes();
    for i in 1..bytes.len().saturating_sub(1) {
        if bytes[i] != b'-' {
            continue;
        }
        let left = spec[..i].trim();
        let right = spec[i + 1..].trim();
        if left.parse::<IpAddr>().is_ok() && right.parse::<IpAddr>().is_ok() {
            return Some(i);
        }
    }
    None
}

// --- Referer checking (exact port of server/web/waf/referer.go) ---

pub fn blocked_referers_from_config(buf: &str) -> Vec<String> {
    let (user, _) = scan_referer_buf_validated(buf);
    merge_referers(DEFAULT_BLOCKED_REFERERS, &user)
}

pub fn merge_referers(defaults: &[&str], file_hosts: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(defaults.len() + file_hosts.len());
    for host in defaults {
        let h = host.trim().to_ascii_lowercase();
        if !h.is_empty() && seen.insert(h.clone()) {
            out.push(h);
        }
    }
    for host in file_hosts {
        let h = host.trim().to_ascii_lowercase();
        if !h.is_empty() && seen.insert(h.clone()) {
            out.push(h);
        }
    }
    out
}

pub fn scan_referer_buf_validated(buf: &str) -> (Vec<String>, Vec<ParseWarning>) {
    if buf.is_empty() {
        return (vec![], vec![]);
    }
    let mut hosts = Vec::new();
    let mut warnings = Vec::new();
    for (idx, line) in buf.lines().enumerate() {
        let line_no = idx + 1;
        if line.len() > MAX_SCANNER_TOKEN_SIZE {
            warnings.push(ParseWarning {
                line: line_no,
                code: "line_too_long",
            });
            continue;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        match normalize_referer_rule(trimmed) {
            Some(host) => hosts.push(host),
            None => warnings.push(ParseWarning {
                line: line_no,
                code: "invalid_referer",
            }),
        }
    }
    (hosts, warnings)
}

pub fn normalize_referer_rule(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() || value.contains('*') {
        return None;
    }

    let host_owned: String;
    let host_str: &str = if value.contains("://") {
        let u = Url::parse(value).ok()?;
        let scheme = u.scheme();
        if scheme != "http" && scheme != "https" {
            return None;
        }
        if !u.username().is_empty() || u.password().is_some() {
            return None;
        }
        if !u.path().is_empty() && u.path() != "/" {
            return None;
        }
        if u.query().is_some() || u.fragment().is_some() {
            return None;
        }
        host_owned = u.host_str()?.to_string();
        &host_owned
    } else {
        if value.contains(['/', '?', '#', '@']) {
            return None;
        }
        if let Ok(addr) = value.parse::<SocketAddr>() {
            host_owned = addr.ip().to_string();
            &host_owned
        } else if let Some((h, port)) = value.rsplit_once(':') {
            // Check if this is `host:port` (not bare IPv6).
            if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) && !h.contains(':') {
                h
            } else if value.starts_with('[') && h.ends_with(']') && port.bytes().all(|b| b.is_ascii_digit()) {
                &h[1..h.len() - 1]
            } else {
                value
            }
        } else {
            value
        }
    };

    let host = host_str
        .trim()
        .trim_end_matches('.')
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_lowercase();
    if host.is_empty() {
        return None;
    }

    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(ip.to_string());
    }
    if host.len() > 253 {
        return None;
    }
    for label in host.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
        {
            return None;
        }
        if !label
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-')
        {
            return None;
        }
    }

    domain_to_ascii(&host)
}

pub fn host_from_header(value: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        return String::new();
    }
    let Ok(u) = Url::parse(value) else {
        return String::new();
    };
    let Some(raw_host) = u.host_str() else {
        return String::new();
    };
    let host = raw_host
        .trim_end_matches('.')
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_lowercase();
    if host.is_empty() {
        return String::new();
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return ip.to_string();
    }
    domain_to_ascii(&host).unwrap_or(host)
}

pub fn host_matches_blocked(host: &str, blocked: &[String]) -> bool {
    let host = host.trim().to_ascii_lowercase();
    if host.is_empty() {
        return false;
    }
    for b in blocked {
        if b.is_empty() {
            continue;
        }
        if host == *b || host.ends_with(&format!(".{b}")) {
            return true;
        }
    }
    false
}

pub fn is_blocked_referer(referer: &str, origin: &str, blocked: &[String]) -> Option<String> {
    let rh = host_from_header(referer);
    if !rh.is_empty() && host_matches_blocked(&rh, blocked) {
        return Some(rh);
    }
    let oh = host_from_header(origin);
    if !oh.is_empty() && host_matches_blocked(&oh, blocked) {
        return Some(oh);
    }
    None
}

pub fn blocked_by_headers(headers: &HeaderMap, blocked: &[String]) -> Option<String> {
    let referer = headers
        .get("referer")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let origin = headers
        .get("origin")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if let Some(h) = is_blocked_referer(referer, origin, blocked) {
        return Some(h);
    }
    let lampa = headers
        .get("x-lampa-origin")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    is_blocked_referer(lampa, "", blocked)
}

/// Parse a remote address string (supports `[::1]:port`, `[fe80::1%eth0]:port`, `[::1]`, `1.2.3.4:5`).
pub fn parse_client_ip(remote_addr: &str) -> Option<IpAddr> {
    let trimmed = remote_addr.trim();
    if let Ok(sa) = trimmed.parse::<SocketAddr>() {
        return Some(normalize_ip(sa.ip()));
    }
    let host = if let Some(rest) = trimmed.strip_prefix('[') {
        rest.split(']').next()?
    } else if let Some((h, port)) = trimmed.rsplit_once(':') {
        if port.bytes().all(|b| b.is_ascii_digit()) && !h.contains(':') {
            h
        } else {
            trimmed
        }
    } else {
        trimmed
    };
    let host = host.split('%').next().unwrap_or(host);
    host.parse::<IpAddr>().ok().map(normalize_ip)
}

// --- Pure-Rust RFC 3492 Punycode encoder for IDN domain labels ---

fn domain_to_ascii(domain: &str) -> Option<String> {
    if domain.is_ascii() {
        return Some(domain.to_ascii_lowercase());
    }
    let mut labels = Vec::new();
    for label in domain.split('.') {
        if label.is_ascii() {
            labels.push(label.to_ascii_lowercase());
        } else {
            let encoded = punycode_encode(label)?;
            let full = format!("xn--{encoded}");
            if full.len() > 63 {
                return None;
            }
            labels.push(full);
        }
    }
    Some(labels.join("."))
}

fn punycode_encode(input: &str) -> Option<String> {
    const BASE: u32 = 36;
    const TMIN: u32 = 1;
    const TMAX: u32 = 26;
    const SKEW: u32 = 38;
    const DAMP: u32 = 700;
    const INITIAL_BIAS: u32 = 72;
    const INITIAL_N: u32 = 0x80;

    fn adapt(mut delta: u32, num_points: u32, first_time: bool) -> u32 {
        delta = if first_time { delta / DAMP } else { delta >> 1 };
        delta += delta / num_points;
        let mut k = 0;
        while delta > ((BASE - TMIN) * TMAX) / 2 {
            delta /= BASE - TMIN;
            k += BASE;
        }
        k + ((BASE - TMIN + 1) * delta) / (delta + SKEW)
    }

    fn digit_char(d: u32) -> char {
        if d < 26 {
            (b'a' + d as u8) as char
        } else {
            (b'0' + (d - 26) as u8) as char
        }
    }

    let chars: Vec<char> = input.chars().collect();
    let mut out = String::new();
    for &c in &chars {
        if c.is_ascii() {
            out.push(c.to_ascii_lowercase());
        }
    }
    let b = out.len();
    let mut h = b;
    if b > 0 {
        out.push('-');
    }

    let mut n = INITIAL_N;
    let mut delta = 0u32;
    let mut bias = INITIAL_BIAS;

    while h < chars.len() {
        let m = chars
            .iter()
            .map(|&c| c as u32)
            .filter(|&code| code >= n)
            .min()?;
        delta = delta.checked_add((m - n).checked_mul((h + 1) as u32)?)?;
        n = m;

        for &c in &chars {
            let code = c as u32;
            if code < n {
                delta = delta.checked_add(1)?;
            }
            if code == n {
                let mut q = delta;
                let mut k = BASE;
                loop {
                    let t = if k <= bias {
                        TMIN
                    } else if k >= bias + TMAX {
                        TMAX
                    } else {
                        k - bias
                    };
                    if q < t {
                        break;
                    }
                    let d = t + (q - t) % (BASE - t);
                    out.push(digit_char(d));
                    q = (q - t) / (BASE - t);
                    k += BASE;
                }
                out.push(digit_char(q));
                bias = adapt(delta, (h + 1) as u32, h == b);
                delta = 0;
                h += 1;
            }
        }
        delta = delta.checked_add(1)?;
        n = n.checked_add(1)?;
    }

    Some(out)
}

// --- WAF Store & persistence ---

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WafConfig {
    #[serde(default)]
    pub whitelist: Vec<String>,
    #[serde(default)]
    pub blacklist: Vec<String>,
    #[serde(default)]
    pub referers: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct WafSnapshot {
    pub white_ip: IpList,
    pub black_ip: IpList,
    pub referers: Vec<String>,
    pub whitelist_text: String,
    pub blacklist_text: String,
    pub referers_text: String,
    pub warnings: Vec<WafWarning>,
    pub ip_enabled: bool,
    pub referer_enabled: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ListsUpdate {
    pub whitelist: String,
    pub blacklist: String,
    pub referers: String,
}

pub struct WafStore {
    path: RwLock<PathBuf>,
    snap: RwLock<WafSnapshot>,
    update_mu: Mutex<()>,
}

impl WafStore {
    pub fn new(dir: PathBuf) -> Self {
        let store = Self {
            path: RwLock::new(dir),
            snap: RwLock::new(build_snapshot(WafConfig::default(), vec![])),
            update_mu: Mutex::new(()),
        };
        store.reload();
        store
    }

    pub fn set_dir(&self, dir: PathBuf) {
        *self.path.write() = dir;
    }

    pub fn snapshot(&self) -> WafSnapshot {
        self.snap.read().clone()
    }

    pub fn reload(&self) {
        let _guard = self.update_mu.lock();
        let dir = self.path.read().clone();
        let (cfg, storage_warnings) = load_waf_config_from_settings_json(&dir);
        let new_snap = build_snapshot(cfg, storage_warnings);
        *self.snap.write() = new_snap;
    }

    pub fn update(&self, u: ListsUpdate) -> anyhow::Result<WafSnapshot> {
        let _guard = self.update_mu.lock();
        let dir = self.path.read().clone();
        let cfg = WafConfig {
            whitelist: text_to_list(&u.whitelist),
            blacklist: text_to_list(&u.blacklist),
            referers: text_to_list(&u.referers),
        };
        save_waf_config_to_settings_json(&dir, &cfg)?;
        let new_snap = build_snapshot(cfg, vec![]);
        *self.snap.write() = new_snap.clone();
        Ok(new_snap)
    }
}

fn build_snapshot(cfg: WafConfig, mut warnings: Vec<WafWarning>) -> WafSnapshot {
    let white_text = cfg.whitelist.join("\n");
    let black_text = cfg.blacklist.join("\n");
    let refer_text = cfg.referers.join("\n");

    let (white_ip, w_warn) = scan_buf(&white_text);
    let (black_ip, b_warn) = scan_buf(&black_text);
    let (user_referers, r_warn) = scan_referer_buf_validated(&refer_text);
    let referers = merge_referers(DEFAULT_BLOCKED_REFERERS, &user_referers);

    for w in w_warn {
        warnings.push(WafWarning {
            list: "whitelist".to_string(),
            line: w.line,
            code: w.code.to_string(),
        });
    }
    for w in b_warn {
        warnings.push(WafWarning {
            list: "blacklist".to_string(),
            line: w.line,
            code: w.code.to_string(),
        });
    }
    for w in r_warn {
        warnings.push(WafWarning {
            list: "referers".to_string(),
            line: w.line,
            code: w.code.to_string(),
        });
    }

    let ip_enabled = white_ip.num_ranges() > 0 || black_ip.num_ranges() > 0;
    let referer_enabled = !referers.is_empty();

    WafSnapshot {
        white_ip,
        black_ip,
        referers,
        whitelist_text: white_text,
        blacklist_text: black_text,
        referers_text: refer_text,
        warnings,
        ip_enabled,
        referer_enabled,
    }
}

fn text_to_list(text: &str) -> Vec<String> {
    text.replace("\r\n", "\n")
        .split('\n')
        .filter(|line| !line.trim().is_empty())
        .map(str::to_string)
        .collect()
}

fn settings_json_path(dir: &Path) -> PathBuf {
    dir.join("settings.json")
}

fn load_waf_config_from_settings_json(dir: &Path) -> (WafConfig, Vec<WafWarning>) {
    let path = settings_json_path(dir);
    let data = match std::fs::read(&path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return (WafConfig::default(), vec![]),
        Err(e) => {
            tracing::warn!("WAF: load config: {e}");
            return (
                WafConfig::default(),
                vec![WafWarning {
                    list: "storage".to_string(),
                    line: 0,
                    code: "read_failed".to_string(),
                }],
            );
        }
    };

    let root: serde_json::Value = match serde_json::from_slice(&data) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!("WAF: malformed settings.json: {e}");
            return (
                WafConfig::default(),
                vec![WafWarning {
                    list: "storage".to_string(),
                    line: 0,
                    code: "read_failed".to_string(),
                }],
            );
        }
    };

    let cfg = root
        .get("waf")
        .and_then(|w| serde_json::from_value::<WafConfig>(w.clone()).ok())
        .unwrap_or_default();
    (cfg, vec![])
}

fn save_waf_config_to_settings_json(dir: &Path, cfg: &WafConfig) -> anyhow::Result<()> {
    let path = settings_json_path(dir);
    let mut root: serde_json::Value = match std::fs::read(&path) {
        Ok(data) => serde_json::from_slice(&data).unwrap_or_else(|_| serde_json::json!({})),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => serde_json::json!({}),
        Err(e) => return Err(e.into()),
    };
    if !root.is_object() {
        root = serde_json::json!({});
    }
    root["waf"] = serde_json::to_value(cfg)?;
    let encoded = serde_json::to_vec_pretty(&root)?;
    let tmp = dir.join(".settings.json.waf.tmp");
    std::fs::write(&tmp, encoded)?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

/// Axum WAF middleware enforcing Referer/Origin denylist (first, never bypassed by IP ACL)
/// and IP whitelist/blacklist ACL.
pub async fn waf_middleware(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let snap = state.waf.snapshot();

    if let Some(host) = blocked_by_headers(req.headers(), &snap.referers) {
        tracing::info!("Block referer: {host}");
        return banned_response();
    }

    if !snap.ip_enabled {
        return next.run(req).await;
    }

    let ip = req
        .extensions()
        .get::<ClientAddr>()
        .map(|c| normalize_ip(c.0.ip()))
        .or_else(|| {
            req.extensions()
                .get::<ConnectInfo<SocketAddr>>()
                .map(|c| normalize_ip(c.0.ip()))
        })
        .or_else(|| {
            req.headers()
                .get("x-test-remote-addr")
                .and_then(|v| v.to_str().ok())
                .and_then(parse_client_ip)
        });

    let Some(ip) = ip else {
        tracing::info!("Block ip, unable to determine client address");
        return banned_response();
    };

    if snap.white_ip.num_ranges() > 0 && snap.white_ip.lookup(ip).is_none() {
        tracing::info!("Block ip, not in white list: {ip}");
        return banned_response();
    }

    if snap.black_ip.num_ranges() > 0 {
        if let Some(r) = snap.black_ip.lookup(ip) {
            tracing::info!(
                "Block ip, in black list: {ip} in range {} : {} - {}",
                r.description,
                r.first,
                r.last
            );
            return banned_response();
        }
    }

    next.run(req).await
}

fn banned_response() -> Response {
    let mut resp = Response::new(Body::from("Banned"));
    *resp.status_mut() = StatusCode::FORBIDDEN;
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

#[allow(dead_code)]
fn _keep_ip_types(_: Ipv4Addr, _: Ipv6Addr) {}
