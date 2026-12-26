//! WAF configuration, legacy `wip.txt`/`bip.txt` migration, CIDR/range IP list,
//! Referer/Origin/X-Lampa-Origin denylist, and hot-reloadable `WafStore`.
//!
//! Combines Go `settings/wafdb.go`, `settings/waf_migrate.go`, and
//! `web/waf/{iplist,parse,referer,store,waf}.go`.

use std::collections::HashSet;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::str::FromStr;

use ipnet::IpNet;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::json_store::write_file_sync;

pub const WAF_CONFIG_KEY: &str = "waf";
pub const WAF_CONFIG_VERSION: i32 = 1;
pub const LEGACY_WIP_FILE: &str = "wip.txt";
pub const LEGACY_BIP_FILE: &str = "bip.txt";
const SETTINGS_JSON_FILE: &str = "settings.json";
const MAX_LINE_LEN: usize = 1024 * 1024;

/// Built-in blocked referer hosts always enforced before the IP whitelist.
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WafConfig {
    #[serde(default = "default_version")]
    pub version: i32,
    #[serde(default)]
    pub whitelist: Vec<String>,
    #[serde(default)]
    pub blacklist: Vec<String>,
    #[serde(default)]
    pub referers: Vec<String>,
}

fn default_version() -> i32 {
    WAF_CONFIG_VERSION
}

impl Default for WafConfig {
    fn default() -> Self {
        Self {
            version: WAF_CONFIG_VERSION,
            whitelist: Vec::new(),
            blacklist: Vec::new(),
            referers: Vec::new(),
        }
    }
}

impl WafConfig {
    pub fn normalized(mut self) -> Self {
        self.version = WAF_CONFIG_VERSION;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WafParseWarning {
    pub line: usize,
    pub code: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WafWarning {
    pub list: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub line: usize,
    pub code: String,
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WafListsUpdate {
    pub whitelist: String,
    pub blacklist: String,
    pub referers: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WafBlockReason {
    BlockedReferer(String),
    InvalidClientIp,
    NotInWhitelist(IpAddr),
    InBlacklist { ip: IpAddr, description: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IpRange {
    pub first: IpAddr,
    pub last: IpAddr,
    pub description: String,
}

impl IpRange {
    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = minify_ip(ip);
        match (self.first, self.last, ip) {
            (IpAddr::V4(a), IpAddr::V4(b), IpAddr::V4(x)) => {
                let (au, bu, xu) = (u32::from(a), u32::from(b), u32::from(x));
                au <= xu && xu <= bu
            }
            (IpAddr::V6(a), IpAddr::V6(b), IpAddr::V6(x)) => {
                let (au, bu, xu) = (u128::from(a), u128::from(b), u128::from(x));
                au <= xu && xu <= bu
            }
            _ => false,
        }
    }
}

/// Converts IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to plain IPv4.
pub fn minify_ip(ip: IpAddr) -> IpAddr {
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

fn ip_sort_key(ip: IpAddr) -> (u8, u128) {
    match ip {
        IpAddr::V4(v4) => (4, u32::from(v4) as u128),
        IpAddr::V6(v6) => (6, u128::from(v6)),
    }
}

#[derive(Debug, Clone, Default)]
pub struct IpList {
    ranges: Vec<IpRange>,
}

impl IpList {
    pub fn new(mut ranges: Vec<IpRange>) -> Self {
        ranges.sort_by(|a, b| {
            ip_sort_key(a.first)
                .cmp(&ip_sort_key(b.first))
                .then_with(|| ip_sort_key(a.last).cmp(&ip_sort_key(b.last)))
        });
        Self { ranges }
    }

    pub fn num_ranges(&self) -> usize {
        self.ranges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn lookup(&self, ip: IpAddr) -> Option<&IpRange> {
        let ip = minify_ip(ip);
        self.ranges.iter().find(|r| r.contains(ip))
    }

    pub fn parse_text(text: &str) -> (Self, Vec<WafParseWarning>) {
        let mut ranges = Vec::new();
        let mut warnings = Vec::new();
        for (idx, line) in text.split('\n').enumerate() {
            let line_no = idx + 1;
            let line = line.trim_end_matches('\r');
            if line.len() > MAX_LINE_LEN {
                warnings.push(WafParseWarning {
                    line: line_no,
                    code: "line_too_long".to_string(),
                });
                continue;
            }
            match parse_ip_line(line) {
                Ok(Some(r)) => ranges.push(r),
                Ok(None) => {}
                Err(()) => warnings.push(WafParseWarning {
                    line: line_no,
                    code: "invalid_ip_range".to_string(),
                }),
            }
        }
        (Self::new(ranges), warnings)
    }
}

/// Parses one IP list line matching Go `waf.parseLine`:
/// - `# comment` or blank -> `Ok(None)`
/// - `ip`
/// - `first-last`
/// - `cidr`
/// - `description:ip|first-last|cidr`
pub fn parse_ip_line(raw: &str) -> Result<Option<IpRange>, ()> {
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

    let Some(colon) = line.find(':') else {
        return Err(());
    };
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
        let net = IpNet::from_str(spec).map_err(|_| ())?;
        return match net {
            IpNet::V4(v4) => Ok((IpAddr::V4(v4.network()), IpAddr::V4(v4.broadcast()))),
            IpNet::V6(v6) => Ok((IpAddr::V6(v6.network()), IpAddr::V6(v6.broadcast()))),
        };
    }

    if let Some(hyphen) = find_range_hyphen(spec) {
        let left = minify_ip(spec[..hyphen].trim().parse::<IpAddr>().map_err(|_| ())?);
        let right = minify_ip(spec[hyphen + 1..].trim().parse::<IpAddr>().map_err(|_| ())?);
        match (left, right) {
            (IpAddr::V4(a), IpAddr::V4(b)) if u32::from(a) <= u32::from(b) => {
                return Ok((IpAddr::V4(a), IpAddr::V4(b)));
            }
            (IpAddr::V6(a), IpAddr::V6(b)) if u128::from(a) <= u128::from(b) => {
                return Ok((IpAddr::V6(a), IpAddr::V6(b)));
            }
            _ => return Err(()),
        }
    }

    let ip = minify_ip(spec.parse::<IpAddr>().map_err(|_| ())?);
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

/// Parses a client IP from a `SocketAddr`-style string (`"1.2.3.4:1234"`, `"[::1]:8080"`,
/// `"[fe80::1%eth0]:1234"`, or bare IP).
pub fn parse_client_ip(remote_addr: &str) -> Option<IpAddr> {
    let s = remote_addr.trim();
    if s.is_empty() {
        return None;
    }
    let host = if let Some(rest) = s.strip_prefix('[') {
        rest.split(']').next()?
    } else if s.matches(':').count() == 1 {
        s.split(':').next()?
    } else {
        s
    };
    let host = host.split('%').next().unwrap_or(host);
    host.parse::<IpAddr>().ok().map(minify_ip)
}

/// Reads the top-level `waf` object from `dir/settings.json`.
/// Returns `(cfg, found)`.
pub fn get_waf_config(dir: &Path) -> Result<(WafConfig, bool), String> {
    let root = read_settings_json_map(dir)?;
    let Some(raw) = root.get(WAF_CONFIG_KEY) else {
        return Ok((WafConfig::default(), false));
    };
    if raw.is_null() || !raw.is_object() {
        return Err("waf setting must be an object".to_string());
    }
    let mut cfg: WafConfig =
        serde_json::from_value(raw.clone()).map_err(|e| format!("invalid waf config: {e}"))?;
    if cfg.version == 0 {
        cfg.version = WAF_CONFIG_VERSION;
    }
    Ok((cfg.normalized(), true))
}

/// Replaces the complete `waf` object in `dir/settings.json` while preserving every unrelated
/// top-level setting (including large integers).
pub fn set_waf_config(dir: &Path, cfg: WafConfig, read_only: bool) -> Result<(), String> {
    if read_only {
        return Err("read-only mode".to_string());
    }
    let mut root = read_settings_json_map(dir)?;
    let val = serde_json::to_value(cfg.normalized()).map_err(|e| e.to_string())?;
    root.insert(WAF_CONFIG_KEY.to_string(), val);
    write_settings_json_map(dir, &root)
}

fn read_settings_json_map(dir: &Path) -> Result<Map<String, Value>, String> {
    let path = dir.join(SETTINGS_JSON_FILE);
    let data = match fs::read(&path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Map::new()),
        Err(e) => return Err(format!("read settings.json: {e}")),
    };
    let val: Value =
        serde_json::from_slice(&data).map_err(|e| format!("parse settings.json: {e}"))?;
    match val {
        Value::Object(m) => Ok(m),
        Value::Null => Ok(Map::new()),
        _ => Err("settings.json root must be an object".to_string()),
    }
}

fn write_settings_json_map(dir: &Path, root: &Map<String, Value>) -> Result<(), String> {
    fs::create_dir_all(dir).map_err(|e| format!("create dir: {e}"))?;
    let path = dir.join(SETTINGS_JSON_FILE);
    let tmp = dir.join(format!("{SETTINGS_JSON_FILE}.tmp"));
    let data = serde_json::to_vec_pretty(root).map_err(|e| e.to_string())?;
    let res = write_file_sync(&tmp, &data).and_then(|_| fs::rename(&tmp, &path));
    if let Err(e) = res {
        let _ = fs::remove_file(&tmp);
        return Err(format!("write settings.json: {e}"));
    }
    Ok(())
}

/// One-shot migration of legacy `wip.txt` / `bip.txt` into `settings.json` `waf`.
/// Renames migrated source files to `*.bak` (replacing any previous `.bak`).
pub fn migrate_waf_lists(dir: &Path, read_only: bool) {
    if read_only {
        return;
    }
    let (_, found) = match get_waf_config(dir) {
        Ok(res) => res,
        Err(e) => {
            tracing::warn!("WAF migrate: read config: {e}");
            return;
        }
    };
    if found {
        return;
    }

    let wip_path = dir.join(LEGACY_WIP_FILE);
    let bip_path = dir.join(LEGACY_BIP_FILE);
    let has_wip = wip_path.exists();
    let has_bip = bip_path.exists();
    if !has_wip && !has_bip {
        return;
    }

    let whitelist = match read_legacy_list(&wip_path, has_wip) {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!("WAF migrate: read {LEGACY_WIP_FILE}: {e}");
            return;
        }
    };
    let blacklist = match read_legacy_list(&bip_path, has_bip) {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!("WAF migrate: read {LEGACY_BIP_FILE}: {e}");
            return;
        }
    };

    if let Err(e) = set_waf_config(
        dir,
        WafConfig {
            version: WAF_CONFIG_VERSION,
            whitelist: whitelist.clone(),
            blacklist: blacklist.clone(),
            referers: Vec::new(),
        },
        read_only,
    ) {
        tracing::warn!("WAF migrate: write settings.json: {e}");
        return;
    }

    let mut backups = Vec::new();
    if has_wip && rename_to_bak(&wip_path).is_ok() {
        backups.push(format!("{LEGACY_WIP_FILE}.bak"));
    }
    if has_bip && rename_to_bak(&bip_path).is_ok() {
        backups.push(format!("{LEGACY_BIP_FILE}.bak"));
    }

    tracing::info!(
        "WAF: migrated legacy {LEGACY_WIP_FILE}/{LEGACY_BIP_FILE} ({} white, {} black) -> settings.json; backups: {}",
        whitelist.len(),
        blacklist.len(),
        backups.join(", ")
    );
}

fn read_legacy_list(path: &Path, exists: bool) -> std::io::Result<Vec<String>> {
    if !exists {
        return Ok(Vec::new());
    }
    let text = fs::read_to_string(path)?;
    Ok(text_to_list(&text))
}

fn rename_to_bak(path: &Path) -> std::io::Result<()> {
    let bak = path.with_extension(format!(
        "{}.bak",
        path.extension().and_then(|s| s.to_str()).unwrap_or("")
    ));
    if bak.exists() {
        fs::remove_file(&bak)?;
    }
    fs::rename(path, &bak)
}

pub fn text_to_list(text: &str) -> Vec<String> {
    text.replace("\r\n", "\n")
        .split('\n')
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.to_string())
        .collect()
}

pub fn list_to_text(lines: &[String]) -> String {
    lines.join("\n")
}

/// Merges default and custom blocked referer host lists, deduplicating lowercase values.
pub fn merge_referers(defaults: &[&str], user_hosts: &[String]) -> Vec<String> {
    let mut seen = HashSet::with_capacity(defaults.len() + user_hosts.len());
    let mut out = Vec::with_capacity(defaults.len() + user_hosts.len());
    for h in defaults.iter().copied().chain(user_hosts.iter().map(|s| s.as_str())) {
        let norm = h.trim().to_lowercase();
        if !norm.is_empty() && seen.insert(norm.clone()) {
            out.push(norm);
        }
    }
    out
}

/// Parses and validates a referer list buffer matching Go `scanRefererBufValidated`.
pub fn scan_referer_text(text: &str) -> (Vec<String>, Vec<WafParseWarning>) {
    let mut hosts = Vec::new();
    let mut warnings = Vec::new();
    for (idx, line) in text.split('\n').enumerate() {
        let line_no = idx + 1;
        let line = line.trim_end_matches('\r');
        if line.len() > MAX_LINE_LEN {
            warnings.push(WafParseWarning {
                line: line_no,
                code: "line_too_long".to_string(),
            });
            continue;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        match normalize_referer_rule(trimmed) {
            Some(host) => hosts.push(host),
            None => warnings.push(WafParseWarning {
                line: line_no,
                code: "invalid_referer".to_string(),
            }),
        }
    }
    (hosts, warnings)
}

/// Normalizes a referer rule (URL, host[:port], IPv4, IPv6, or IDN domain) into canonical form.
pub fn normalize_referer_rule(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() || value.contains('*') {
        return None;
    }

    let host = if let Some(pos) = value.find("://") {
        let scheme = &value[..pos];
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return None;
        }
        let rest = &value[pos + 3..];
        if rest.contains('@') || rest.contains('?') || rest.contains('#') {
            return None;
        }
        let (authority, path) = match rest.find('/') {
            Some(slash) => (&rest[..slash], &rest[slash..]),
            None => (rest, ""),
        };
        if !path.is_empty() && path != "/" {
            return None;
        }
        strip_port(authority)
    } else {
        if value.contains(['/', '?', '#', '@']) {
            return None;
        }
        strip_port(value)
    };

    let host = host
        .trim()
        .trim_end_matches('.')
        .trim_matches(['[', ']'])
        .to_lowercase();
    if host.is_empty() {
        return None;
    }

    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(canonical_ip_string(ip));
    }

    if host.len() > 253 {
        return None;
    }

    let mut ascii_labels = Vec::new();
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
        ascii_labels.push(label_to_punycode(label)?);
    }

    Some(ascii_labels.join("."))
}

fn strip_port(authority: &str) -> &str {
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &rest[..end];
        }
        return authority;
    }
    if authority.matches(':').count() == 1 {
        let (host, port) = authority.split_once(':').unwrap();
        if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) {
            return host;
        }
    }
    authority
}

fn canonical_ip_string(ip: IpAddr) -> String {
    match minify_ip(ip) {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => {
            // Standard compressed IPv6 representation matches Go net.IP.String().
            let segs = v6.segments();
            Ipv6Addr::from(segs).to_string()
        }
    }
}

/// Extracts and normalizes the hostname from a `Referer`, `Origin`, or `X-Lampa-Origin` header.
pub fn host_from_header(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let after_scheme = match value.find("://") {
        Some(pos) => &value[pos + 3..],
        None => return None,
    };
    let authority = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("");
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    let host = strip_port(authority)
        .trim()
        .trim_end_matches('.')
        .trim_matches(['[', ']'])
        .to_lowercase();
    if host.is_empty() {
        return None;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(canonical_ip_string(ip));
    }
    let labels: Option<Vec<String>> = host.split('.').map(label_to_punycode).collect();
    labels.map(|l| l.join("."))
}

/// Returns `true` if `host` equals or is a subdomain of any entry in `blocked`.
pub fn host_matches_blocked(host: &str, blocked: &[String]) -> bool {
    let host = host.trim().to_lowercase();
    if host.is_empty() {
        return false;
    }
    blocked.iter().any(|b| {
        !b.is_empty() && (host == *b || host.ends_with(&format!(".{b}")))
    })
}

/// Checks `Referer`, `Origin`, and `X-Lampa-Origin` against `blocked`.
pub fn blocked_by_headers(
    referer: Option<&str>,
    origin: Option<&str>,
    x_lampa_origin: Option<&str>,
    blocked: &[String],
) -> Option<String> {
    for hdr in [referer, origin, x_lampa_origin].into_iter().flatten() {
        if let Some(host) = host_from_header(hdr)
            && host_matches_blocked(&host, blocked)
        {
            return Some(host);
        }
    }
    None
}

/// RFC 3492 punycode encoder for a single lowercase DNS label.
fn label_to_punycode(label: &str) -> Option<String> {
    if label.is_ascii() {
        return Some(label.to_string());
    }
    let chars: Vec<char> = label.chars().collect();
    let mut output = String::from("xn--");
    let mut basic_count = 0usize;
    for &c in &chars {
        if c.is_ascii() {
            output.push(c);
            basic_count += 1;
        }
    }
    let b = basic_count;
    if b > 0 {
        output.push('-');
    }

    let mut n: u32 = 128;
    let mut delta: u32 = 0;
    let mut bias: u32 = 72;
    let mut h = b;

    while h < chars.len() {
        let m = chars
            .iter()
            .copied()
            .map(|c| c as u32)
            .filter(|&cp| cp >= n)
            .min()?;

        delta = delta.checked_add((m - n).checked_mul((h + 1) as u32)?)?;
        n = m;

        for &c in &chars {
            let cp = c as u32;
            if cp < n {
                delta = delta.checked_add(1)?;
            }
            if cp == n {
                let mut q = delta;
                let mut k: u32 = 36;
                loop {
                    let t = if k <= bias {
                        1
                    } else if k >= bias + 26 {
                        26
                    } else {
                        k - bias
                    };
                    if q < t {
                        break;
                    }
                    let digit = t + ((q - t) % (36 - t));
                    output.push(encode_punycode_digit(digit)?);
                    q = (q - t) / (36 - t);
                    k += 36;
                }
                output.push(encode_punycode_digit(q)?);
                bias = adapt_punycode_bias(delta, h + 1, h == b);
                delta = 0;
                h += 1;
            }
        }
        delta = delta.checked_add(1)?;
        n = n.checked_add(1)?;
    }

    Some(output)
}

fn encode_punycode_digit(d: u32) -> Option<char> {
    match d {
        0..=25 => Some((b'a' + d as u8) as char),
        26..=35 => Some((b'0' + (d - 26) as u8) as char),
        _ => None,
    }
}

fn adapt_punycode_bias(mut delta: u32, num_points: usize, first_time: bool) -> u32 {
    delta = if first_time { delta / 700 } else { delta / 2 };
    delta += delta / (num_points as u32);
    let mut k = 0;
    while delta > ((36 - 1) * 26) / 2 {
        delta /= 36 - 1;
        k += 36;
    }
    k + (((36 - 1 + 1) * delta) / (delta + 38))
}

/// Immutable snapshot of parsed WAF rules.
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

impl WafSnapshot {
    /// Evaluates a request against referer denylist, IP whitelist, and IP blacklist.
    /// Built-in and configured referers are ALWAYS checked before the IP whitelist,
    /// and blacklist overrides whitelist.
    pub fn check_request(
        &self,
        referer: Option<&str>,
        origin: Option<&str>,
        x_lampa_origin: Option<&str>,
        remote_addr: &str,
    ) -> Result<(), WafBlockReason> {
        if let Some(host) = blocked_by_headers(referer, origin, x_lampa_origin, &self.referers) {
            return Err(WafBlockReason::BlockedReferer(host));
        }

        if !self.ip_enabled {
            return Ok(());
        }

        let Some(ip) = parse_client_ip(remote_addr) else {
            return Err(WafBlockReason::InvalidClientIp);
        };

        if !self.white_ip.is_empty() && self.white_ip.lookup(ip).is_none() {
            return Err(WafBlockReason::NotInWhitelist(ip));
        }
        if let Some(range) = self.black_ip.lookup(ip) {
            return Err(WafBlockReason::InBlacklist {
                ip,
                description: range.description.clone(),
            });
        }
        Ok(())
    }

    pub fn default_referers() -> Vec<String> {
        DEFAULT_BLOCKED_REFERERS
            .iter()
            .map(|s| (*s).to_string())
            .collect()
    }
}

/// Thread-safe, hot-reloadable WAF store backed by `settings.json`.
pub struct WafStore {
    dir: std::path::PathBuf,
    read_only: bool,
    update_mu: Mutex<()>,
    snap: RwLock<WafSnapshot>,
}

impl WafStore {
    pub fn new(dir: impl Into<std::path::PathBuf>, read_only: bool) -> Self {
        let dir = dir.into();
        let snap = load_waf_snapshot(&dir);
        Self {
            dir,
            read_only,
            update_mu: Mutex::new(()),
            snap: RwLock::new(snap),
        }
    }

    pub fn reload(&self) -> WafSnapshot {
        let _g = self.update_mu.lock();
        let snap = load_waf_snapshot(&self.dir);
        *self.snap.write() = snap.clone();
        snap
    }

    pub fn snapshot(&self) -> WafSnapshot {
        self.snap.read().clone()
    }

    pub fn update(&self, u: WafListsUpdate) -> Result<WafSnapshot, String> {
        let _g = self.update_mu.lock();
        set_waf_config(
            &self.dir,
            WafConfig {
                version: WAF_CONFIG_VERSION,
                whitelist: text_to_list(&u.whitelist),
                blacklist: text_to_list(&u.blacklist),
                referers: text_to_list(&u.referers),
            },
            self.read_only,
        )?;
        let snap = load_waf_snapshot(&self.dir);
        *self.snap.write() = snap.clone();
        Ok(snap)
    }

    pub fn check_request(
        &self,
        referer: Option<&str>,
        origin: Option<&str>,
        x_lampa_origin: Option<&str>,
        remote_addr: &str,
    ) -> Result<(), WafBlockReason> {
        self.snap
            .read()
            .check_request(referer, origin, x_lampa_origin, remote_addr)
    }
}

fn load_waf_snapshot(dir: &Path) -> WafSnapshot {
    let mut warnings = Vec::new();
    let cfg = match get_waf_config(dir) {
        Ok((c, _)) => c,
        Err(e) => {
            tracing::warn!("WAF: load config: {e}");
            warnings.push(WafWarning {
                list: "storage".to_string(),
                line: 0,
                code: "read_failed".to_string(),
            });
            WafConfig::default()
        }
    };

    let whitelist_text = list_to_text(&cfg.whitelist);
    let blacklist_text = list_to_text(&cfg.blacklist);
    let referers_text = list_to_text(&cfg.referers);

    let (white_ip, w_warn) = IpList::parse_text(&whitelist_text);
    let (black_ip, b_warn) = IpList::parse_text(&blacklist_text);
    let (user_referers, r_warn) = scan_referer_text(&referers_text);
    let referers = merge_referers(DEFAULT_BLOCKED_REFERERS, &user_referers);

    for w in w_warn {
        warnings.push(WafWarning {
            list: "whitelist".to_string(),
            line: w.line,
            code: w.code,
        });
    }
    for w in b_warn {
        warnings.push(WafWarning {
            list: "blacklist".to_string(),
            line: w.line,
            code: w.code,
        });
    }
    for w in r_warn {
        warnings.push(WafWarning {
            list: "referers".to_string(),
            line: w.line,
            code: w.code,
        });
    }

    let ip_enabled = !white_ip.is_empty() || !black_ip.is_empty();
    let referer_enabled = !referers.is_empty();

    WafSnapshot {
        white_ip,
        black_ip,
        referers,
        whitelist_text,
        blacklist_text,
        referers_text,
        warnings,
        ip_enabled,
        referer_enabled,
    }
}

/// Ensures unused helper warning doesn't trigger on platforms where `Ipv4Addr` isn't matched directly.
#[allow(dead_code)]
fn _ipv4_check(_: Ipv4Addr) {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("tors_waf_{tag}_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parse_ip_lines_and_fail_soft() {
        assert_eq!(parse_ip_line("").unwrap(), None);
        assert_eq!(parse_ip_line("# comment").unwrap(), None);

        let r = parse_ip_line("lan:10.0.0.0/8").unwrap().unwrap();
        assert_eq!(r.description, "lan");
        assert_eq!(r.first.to_string(), "10.0.0.0");
        assert_eq!(r.last.to_string(), "10.255.255.255");

        let r = parse_ip_line("local:127.0.0.0-127.0.0.255").unwrap().unwrap();
        assert!(r.contains("127.0.0.42".parse().unwrap()));
        assert!(!r.contains("10.0.0.1".parse().unwrap()));

        let r = parse_ip_line("2001:db8::/32").unwrap().unwrap();
        assert_eq!(r.first.to_string(), "2001:db8::");

        assert!(parse_ip_line("not-an-ip").is_err());

        let (list, warns) = IpList::parse_text("# c\n127.0.0.1\nbad-line\n10.0.0.1\n");
        assert_eq!(list.num_ranges(), 2);
        assert_eq!(warns.len(), 1);
    }

    #[test]
    fn referer_normalization_idn_and_ipv6() {
        assert_eq!(
            normalize_referer_rule("Example.COM."),
            Some("example.com".to_string())
        );
        assert_eq!(
            normalize_referer_rule("https://Example.COM:443/"),
            Some("example.com".to_string())
        );
        assert_eq!(
            normalize_referer_rule("[2001:db8::1]:443"),
            Some("2001:db8::1".to_string())
        );
        assert_eq!(normalize_referer_rule("*.example.com"), None);
        assert_eq!(normalize_referer_rule("https://example.com/path"), None);
        assert_eq!(normalize_referer_rule("ftp://example.com"), None);

        let (hosts, _) = scan_referer_text("пример.рф\n2001:0db8::0001\n");
        let blocked = merge_referers(DEFAULT_BLOCKED_REFERERS, &hosts);
        assert!(blocked_by_headers(Some("http://xn--e1afmkfd.xn--p1ai/"), None, None, &blocked).is_some());
        assert!(blocked_by_headers(None, Some("http://пример.рф"), None, &blocked).is_some());
        assert!(blocked_by_headers(Some("http://[2001:db8::1]/"), None, None, &blocked).is_some());
        assert!(blocked_by_headers(
            Some("http://127.0.0.1/"),
            None,
            Some("http://lampa.click/"),
            &blocked
        )
        .is_some());
    }

    #[test]
    fn waf_config_round_trip_and_migration() {
        let dir = temp_dir("cfg");
        fs::write(
            dir.join(SETTINGS_JSON_FILE),
            r#"{"BitTorr":{"EnableDebug":true},"other":"keep","large":9007199254740993}"#,
        )
        .unwrap();

        set_waf_config(
            &dir,
            WafConfig {
                version: 1,
                whitelist: vec!["1.2.3.4".into(), "10.0.0.0/8".into()],
                blacklist: vec!["5.6.7.8".into()],
                referers: vec!["example.com".into()],
            },
            false,
        )
        .unwrap();

        let raw: Map<String, Value> =
            serde_json::from_slice(&fs::read(dir.join(SETTINGS_JSON_FILE)).unwrap()).unwrap();
        assert!(raw.contains_key("BitTorr"));
        assert_eq!(raw["other"], "keep");
        assert_eq!(raw["large"], 9007199254740993u64);

        // Read-only rejects writes
        assert!(set_waf_config(&dir, WafConfig::default(), true).is_err());

        let _ = fs::remove_dir_all(&dir);

        // Legacy wip.txt / bip.txt migration
        let dir2 = temp_dir("migrate");
        fs::write(
            dir2.join(LEGACY_WIP_FILE),
            "# comment\nlocal:127.0.0.1\n\n10.0.0.0-10.0.0.255\n",
        )
        .unwrap();
        fs::write(dir2.join(LEGACY_BIP_FILE), "203.0.113.1\n").unwrap();
        migrate_waf_lists(&dir2, false);

        let (cfg, found) = get_waf_config(&dir2).unwrap();
        assert!(found);
        assert_eq!(
            cfg.whitelist,
            vec!["# comment", "local:127.0.0.1", "10.0.0.0-10.0.0.255"]
        );
        assert_eq!(cfg.blacklist, vec!["203.0.113.1"]);
        assert!(!dir2.join(LEGACY_WIP_FILE).exists());
        assert!(dir2.join("wip.txt.bak").exists());
        assert!(dir2.join("bip.txt.bak").exists());

        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn waf_precedence_referer_then_blacklist_over_whitelist() {
        let dir = temp_dir("prec");
        let store = WafStore::new(&dir, false);
        store
            .update(WafListsUpdate {
                whitelist: "127.0.0.1\n".into(),
                blacklist: "127.0.0.1\n".into(),
                referers: "evil.example\n".into(),
            })
            .unwrap();

        assert!(matches!(
            store.check_request(
                Some(&format!("https://{}/x", DEFAULT_BLOCKED_REFERERS[0])),
                None,
                None,
                "127.0.0.1:9999"
            ),
            Err(WafBlockReason::BlockedReferer(_))
        ));
        assert!(matches!(
            store.check_request(None, None, None, "127.0.0.1:9999"),
            Err(WafBlockReason::InBlacklist { .. })
        ));
        assert!(matches!(
            store.check_request(None, None, None, "8.8.8.8:9999"),
            Err(WafBlockReason::NotInWhitelist(_))
        ));
        assert!(matches!(
            store.check_request(None, None, None, "not-an-ip"),
            Err(WafBlockReason::InvalidClientIp)
        ));

        let _ = fs::remove_dir_all(&dir);
    }
}
