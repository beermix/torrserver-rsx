//! Pure-Rust TLS certificate management, auto self-signed Ed25519 generation
//! (via `rcgen` 0.14 + `ed25519-dalek` 3.0, zero `ring`/`aws-lc-rs`), PEM parsing,
//! hot-reloading `CertLoader`, and renewal loop.
//!
//! Full 1:1 port of `server/web/sslcerts/{sslcerts,manage,loader}.go`.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use chrono::{DateTime, NaiveDateTime, Utc};
use ed25519_dalek::{Signer as _, SigningKey as EdSigningKey};
use parking_lot::Mutex;
use rcgen::{
    CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyUsagePurpose, PublicKeyData,
    SerialNumber, SigningKey as RcgenSigningKey, SignatureAlgorithm, PKCS_ED25519,
};
use rustls::sign::CertifiedKey;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, PrivatePkcs1KeyDer, PrivateSec1KeyDer};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

pub const CERT_FILE_NAME: &str = "server.pem";
pub const KEY_FILE_NAME: &str = "server.key";
pub const UPLOAD_DIR: &str = "ssl";
pub const UPLOAD_CERT_NAME: &str = "uploaded.crt";
pub const UPLOAD_KEY_NAME: &str = "uploaded.key";
pub const MAX_PEM_SIZE: usize = 1 << 20;

pub const SOURCE_NONE: &str = "none";
pub const SOURCE_SELF_SIGNED: &str = "self-signed";
pub const SOURCE_UPLOADED: &str = "uploaded";
pub const SOURCE_USER: &str = "user";

const RENEW_BEFORE_SECS: i64 = 30 * 24 * 3600;
const MAX_KEPT_IPS: usize = 16;
const DEFAULT_VALIDITY_SECS: i64 = 365 * 24 * 3600;
const RELOAD_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// RFC 8410 §7 PKCS#8 v1 prefix for a 32-byte Ed25519 private key seed.
const ED25519_PKCS8_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06,
    0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];

/// Certificate metadata exposed by `/ssl/status` (never contains key material).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CertInfo {
    pub source: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub cert_file: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub key_file: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub subject: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub issuer: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub dns_names: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ips: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub not_before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub not_after: Option<String>,
    pub trusted: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}

/// Custom `rcgen` signing key backed by pure-Rust `ed25519-dalek`.
struct Ed25519CertKey {
    signing_key: EdSigningKey,
    public_key: [u8; 32],
}

impl Ed25519CertKey {
    fn generate() -> anyhow::Result<Self> {
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).map_err(|e| anyhow::anyhow!("CSPRNG failed: {e}"))?;
        let signing_key = EdSigningKey::from_bytes(&seed);
        let public_key = signing_key.verifying_key().to_bytes();
        Ok(Self {
            signing_key,
            public_key,
        })
    }

    fn pkcs8_der(&self) -> Vec<u8> {
        let mut der = Vec::with_capacity(48);
        der.extend_from_slice(&ED25519_PKCS8_PREFIX);
        der.extend_from_slice(self.signing_key.as_bytes());
        der
    }

    fn pkcs8_pem(&self) -> String {
        encode_pem("PRIVATE KEY", &self.pkcs8_der())
    }
}

impl PublicKeyData for Ed25519CertKey {
    fn der_bytes(&self) -> &[u8] {
        &self.public_key
    }

    fn algorithm(&self) -> &'static SignatureAlgorithm {
        &PKCS_ED25519
    }
}

impl RcgenSigningKey for Ed25519CertKey {
    fn sign(&self, msg: &[u8]) -> Result<Vec<u8>, rcgen::Error> {
        Ok(self.signing_key.sign(msg).to_bytes().to_vec())
    }
}

pub fn encode_pem(label: &str, der: &[u8]) -> String {
    let b64 = STANDARD.encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).unwrap_or(""));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

#[derive(Debug, Clone)]
pub struct PemBlock {
    pub label: String,
    pub headers: Vec<String>,
    pub bytes: Vec<u8>,
}

/// Pure-Rust PEM decoder supporting multi-block chains and encrypted-key detection.
pub fn parse_pem_blocks(input: &[u8]) -> Vec<PemBlock> {
    let text = String::from_utf8_lossy(input);
    let mut blocks = Vec::new();
    let mut lines = text.lines();

    while let Some(line) = lines.next() {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("-----BEGIN ") else {
            continue;
        };
        let Some(label) = rest.strip_suffix("-----") else {
            continue;
        };
        let label = label.trim().to_string();
        let end_marker = format!("-----END {label}-----");

        let mut headers = Vec::new();
        let mut b64 = String::new();
        let mut in_headers = false;
        let mut closed = false;

        for l in lines.by_ref() {
            let t = l.trim();
            if t == end_marker {
                closed = true;
                break;
            }
            if t.is_empty() {
                in_headers = false;
                continue;
            }
            if b64.is_empty() && t.contains(':') {
                in_headers = true;
                headers.push(t.to_string());
                continue;
            }
            if in_headers && (l.starts_with(' ') || l.starts_with('\t')) {
                headers.push(t.to_string());
                continue;
            }
            b64.push_str(t);
        }

        if closed {
            if let Ok(bytes) = STANDARD.decode(b64.as_bytes()) {
                blocks.push(PemBlock {
                    label,
                    headers,
                    bytes,
                });
            }
        }
    }

    blocks
}

fn is_encrypted_pem(block: &PemBlock) -> bool {
    if block.label.eq_ignore_ascii_case("ENCRYPTED PRIVATE KEY") {
        return true;
    }
    block
        .headers
        .iter()
        .any(|h| h.to_ascii_lowercase().contains("encrypted"))
}

pub fn generated_paths(dir: &Path) -> (PathBuf, PathBuf) {
    (dir.join(CERT_FILE_NAME), dir.join(KEY_FILE_NAME))
}

pub fn uploaded_paths(dir: &Path) -> (PathBuf, PathBuf) {
    let ssl_dir = dir.join(UPLOAD_DIR);
    (ssl_dir.join(UPLOAD_CERT_NAME), ssl_dir.join(UPLOAD_KEY_NAME))
}

fn same_path(a: &Path, b: &Path) -> bool {
    if a.as_os_str().is_empty() || b.as_os_str().is_empty() {
        return false;
    }
    let aa = std::fs::canonicalize(a).unwrap_or_else(|_| abs_clean(a));
    let bb = std::fs::canonicalize(b).unwrap_or_else(|_| abs_clean(b));
    aa == bb
}

fn abs_clean(p: &Path) -> PathBuf {
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().map(|d| d.join(p)).unwrap_or_else(|_| p.to_path_buf())
    }
}

pub fn is_uploaded(dir: &Path, cert_file: &str, key_file: &str) -> bool {
    if cert_file.is_empty() || key_file.is_empty() {
        return false;
    }
    let (c, k) = uploaded_paths(dir);
    same_path(Path::new(cert_file), &c) && same_path(Path::new(key_file), &k)
}

pub fn is_generated(dir: &Path, cert_file: &str, key_file: &str) -> bool {
    if cert_file.is_empty() || key_file.is_empty() {
        return false;
    }
    let (c, k) = generated_paths(dir);
    same_path(Path::new(cert_file), &c)
        && same_path(Path::new(key_file), &k)
        && owned_pair(Path::new(cert_file), Path::new(key_file))
}

fn owned_pair(cert_file: &Path, key_file: &Path) -> bool {
    if !cert_file.exists() {
        return !key_file.exists();
    }
    owned_cert(cert_file)
}

#[derive(Clone)]
struct OwnedCacheEntry {
    mod_time: Option<SystemTime>,
    size: u64,
    owned: bool,
}

static OWNED_CACHE: Mutex<Option<HashMap<PathBuf, OwnedCacheEntry>>> = Mutex::new(None);

fn owned_cert(cert_file: &Path) -> bool {
    let meta = match std::fs::metadata(cert_file) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return true,
        Err(_) => return false,
    };
    let mod_time = meta.modified().ok();
    let size = meta.len();

    {
        let cache = OWNED_CACHE.lock();
        if let Some(ref map) = *cache {
            if let Some(e) = map.get(cert_file) {
                if e.mod_time == mod_time && e.size == size {
                    return e.owned;
                }
            }
        }
    }

    let owned = read_leaf_meta(cert_file)
        .map(|m| m.is_torrserver_self_signed())
        .unwrap_or(false);

    let mut cache = OWNED_CACHE.lock();
    cache
        .get_or_insert_with(HashMap::new)
        .insert(cert_file.to_path_buf(), OwnedCacheEntry { mod_time, size, owned });
    owned
}

pub fn local_dns_names() -> Vec<String> {
    let mut names = vec!["localhost".to_string()];
    if let Ok(host_os) = std::env::var("HOSTNAME").or_else(|_| std::env::var("COMPUTERNAME")) {
        let host = host_os.trim().trim_end_matches(".local");
        if !host.is_empty() && host != "localhost" {
            names.push(host.to_string());
            names.push(format!("{host}.local"));
        }
    }
    names
}

/// Global unicast IPv6 addresses (RFC 8981 privacy extensions) rotate periodically,
/// so they are included in SANs but do not trigger renewals.
pub fn volatile_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(_) => false,
        IpAddr::V6(v6) => {
            let seg0 = v6.segments()[0];
            let is_ula = (seg0 & 0xfe00) == 0xfc00;
            let is_link_local = (seg0 & 0xffc0) == 0xfe80;
            !v6.is_loopback() && !v6.is_unspecified() && !is_ula && !is_link_local
        }
    }
}

/// Keep current IPs plus up to `MAX_KEPT_IPS` previously covered stable IPs.
pub fn merge_ips(old: &[IpAddr], current: &[String]) -> Vec<String> {
    let mut out: Vec<String> = current.to_vec();
    let mut kept = 0;
    for ip in old {
        if kept >= MAX_KEPT_IPS {
            break;
        }
        let s = ip.to_string();
        if ip.is_loopback() || volatile_ip(*ip) || out.iter().any(|x| x == &s) {
            continue;
        }
        out.push(s);
        kept += 1;
    }
    out
}

/// Generate a self-signed Ed25519 certificate & PKCS#8 key pair in PEM format.
pub fn generate_self_signed_cert(ips: &[String]) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
    generate_self_signed_cert_with_validity(ips, Duration::from_secs(DEFAULT_VALIDITY_SECS as u64))
}

pub fn generate_self_signed_cert_with_validity(
    ips: &[String],
    validity: Duration,
) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
    let key = Ed25519CertKey::generate()?;
    let mut san_strings = local_dns_names();

    let mut net_ips: Vec<IpAddr> = vec![
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
    ];
    for ip_str in ips {
        if let Ok(ip) = ip_str.parse::<IpAddr>() {
            if !net_ips.contains(&ip) {
                net_ips.push(ip);
            }
        }
    }
    for ip in net_ips {
        san_strings.push(ip.to_string());
    }

    let mut params = CertificateParams::new(san_strings)
        .map_err(|e| anyhow::anyhow!("invalid SANs: {e}"))?;

    let now = OffsetDateTime::now_utc();
    let not_before = now - time::Duration::hours(1);
    let not_after = not_before + time::Duration::seconds(validity.as_secs() as i64);
    params.not_before = not_before;
    params.not_after = not_after;

    let mut serial = [0u8; 16];
    getrandom::fill(&mut serial).map_err(|e| anyhow::anyhow!("serial RNG failed: {e}"))?;
    serial[0] &= 0x7f; // Ensure positive ASN.1 INTEGER
    if serial.iter().all(|&b| b == 0) {
        serial[15] = 1;
    }
    params.serial_number = Some(SerialNumber::from_slice(&serial));

    params.distinguished_name.push(DnType::OrganizationName, "TorrServer");
    params.distinguished_name.push(DnType::CommonName, "TorrServer");
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.is_ca = IsCa::ExplicitNoCa;

    let cert = params
        .self_signed(&key)
        .map_err(|e| anyhow::anyhow!("self-sign cert failed: {e}"))?;
    let cert_pem = cert.pem().into_bytes();
    let key_pem = key.pkcs8_pem().into_bytes();
    Ok((cert_pem, key_pem))
}

/// Generate and atomically save a self-signed cert/key pair in `dir`.
pub fn make_cert_key_files(dir: &Path, ips: &[String]) -> anyhow::Result<(String, String)> {
    make_cert_key_files_with_validity(dir, ips, Duration::from_secs(DEFAULT_VALIDITY_SECS as u64))
}

pub fn make_cert_key_files_with_validity(
    dir: &Path,
    ips: &[String],
    validity: Duration,
) -> anyhow::Result<(String, String)> {
    std::fs::create_dir_all(dir)?;
    let (cert_path, key_path) = generated_paths(dir);
    let cert_abs = abs_clean(&cert_path);
    let key_abs = abs_clean(&key_path);

    if !owned_pair(&cert_abs, &key_abs) {
        anyhow::bail!(
            "refusing to overwrite {:?} / {:?}: not a TorrServer self-signed certificate",
            cert_abs,
            key_abs
        );
    }

    let (cert_pem, key_pem) = generate_self_signed_cert_with_validity(ips, validity)?;
    // Cert first so a crash never leaves a lone key that looks user-supplied.
    write_file_atomic(&cert_abs, &cert_pem, 0o644)?;
    write_file_atomic(&key_abs, &key_pem, 0o600)?;

    // Invalidate owned cache for this path.
    if let Some(ref mut map) = *OWNED_CACHE.lock() {
        map.remove(&cert_abs);
    }

    tracing::info!("Self-signed certificate and private key generated successfully.");
    Ok((
        cert_abs.to_string_lossy().into_owned(),
        key_abs.to_string_lossy().into_owned(),
    ))
}

/// Ensure usable cert/key paths exist, generating or renewing TorrServer's self-signed
/// pair as needed while never overwriting a user-supplied certificate.
pub fn ensure_cert(
    dir: &Path,
    cert_file: &str,
    key_file: &str,
    ips: &[String],
) -> anyhow::Result<(String, String, bool)> {
    if cert_file.is_empty() || key_file.is_empty() {
        let (c, k) = generated_paths(dir);
        if !owned_pair(&c, &k) {
            verify_cert_key_files(&c, &k).map_err(|e| {
                anyhow::anyhow!(
                    "certificate at {:?} / {:?} is not TorrServer's and is invalid, so it is left untouched (fix it, or delete both files to have a new one generated): {e}",
                    c, k
                )
            })?;
            tracing::info!("Using existing certificate at the default location: {:?}", c);
            return Ok((
                abs_clean(&c).to_string_lossy().into_owned(),
                abs_clean(&k).to_string_lossy().into_owned(),
                true,
            ));
        }
        let (cert, key) = make_cert_key_files(dir, ips)?;
        return Ok((cert, key, true));
    }

    let generated = is_generated(dir, cert_file, key_file);
    let pair_res = load_pair_and_meta(Path::new(cert_file), Path::new(key_file));

    match (pair_res, generated) {
        (Err(e), false) => {
            let (dc, dk) = generated_paths(dir);
            if same_path(Path::new(cert_file), &dc) && same_path(Path::new(key_file), &dk) {
                anyhow::bail!(
                    "invalid ssl cert {cert_file:?} / key {key_file:?}: {e} (not a TorrServer self-signed certificate, so it is left untouched; delete both files to have a new one generated)"
                );
            }
            anyhow::bail!("invalid ssl cert {cert_file:?} / key {key_file:?}: {e}");
        }
        (Err(e), true) => {
            tracing::warn!("Self-signed certificate is invalid, regenerating: {e}");
            let (cert, key) = make_cert_key_files(dir, ips)?;
            let changed = cert != cert_file || key != key_file;
            Ok((cert, key, changed))
        }
        (Ok(_), false) => Ok((cert_file.to_string(), key_file.to_string(), false)),
        (Ok((_, meta)), true) => {
            restrict_key_perms(Path::new(key_file));
            if let Some(reason) = renewal_reason(&meta, ips) {
                tracing::info!("Renewing self-signed certificate: {reason}");
                let merged = merge_ips(&meta.ips, ips);
                let (cert, key) = make_cert_key_files(dir, &merged)?;
                let changed = cert != cert_file || key != key_file;
                Ok((cert, key, changed))
            } else {
                Ok((cert_file.to_string(), key_file.to_string(), false))
            }
        }
    }
}

fn renewal_reason(meta: &ParsedCertMeta, ips: &[String]) -> Option<String> {
    if let Some(not_after) = meta.not_after {
        let secs_left = (not_after - Utc::now()).num_seconds();
        if secs_left < RENEW_BEFORE_SECS {
            return Some(format!("expires on {}", not_after.to_rfc3339()));
        }
    }
    for s in ips {
        if let Ok(ip) = s.parse::<IpAddr>() {
            if !volatile_ip(ip) && !meta.ips.contains(&ip) {
                return Some(format!("missing IP {s}"));
            }
        }
    }
    for name in local_dns_names() {
        if !meta.dns_names.iter().any(|d| d.eq_ignore_ascii_case(&name)) {
            return Some(format!("missing hostname {name}"));
        }
    }
    None
}

pub fn save_uploaded(dir: &Path, cert_pem: &[u8], key_pem: &[u8]) -> anyhow::Result<(String, String)> {
    validate_pem_pair(cert_pem, key_pem)?;
    let (cert_path, key_path) = uploaded_paths(dir);
    let cert_abs = abs_clean(&cert_path);
    let key_abs = abs_clean(&key_path);
    if let Some(parent) = cert_abs.parent() {
        std::fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    // Key first so until cert is replaced too, loader keeps previous pair.
    write_file_atomic(&key_abs, key_pem, 0o600)?;
    write_file_atomic(&cert_abs, cert_pem, 0o644)?;
    Ok((
        cert_abs.to_string_lossy().into_owned(),
        key_abs.to_string_lossy().into_owned(),
    ))
}

pub fn remove_uploaded(dir: &Path) -> anyhow::Result<()> {
    let (c, k) = uploaded_paths(dir);
    for p in [c, k] {
        match std::fs::remove_file(&p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

pub fn validate_pem_pair(cert_pem: &[u8], key_pem: &[u8]) -> anyhow::Result<(Arc<CertifiedKey>, ParsedCertMeta)> {
    if cert_pem.is_empty() || key_pem.is_empty() {
        anyhow::bail!("both a certificate and a private key are required");
    }

    let key_blocks = parse_pem_blocks(key_pem);
    let key_block = key_blocks
        .iter()
        .find(|b| b.label.contains("PRIVATE KEY"))
        .ok_or_else(|| anyhow::anyhow!("private key is not PEM encoded"))?;
    if is_encrypted_pem(key_block) {
        anyhow::bail!("private key is password protected; upload it unencrypted");
    }

    let cert_blocks = parse_pem_blocks(cert_pem);
    let certs: Vec<CertificateDer<'static>> = cert_blocks
        .into_iter()
        .filter(|b| b.label == "CERTIFICATE")
        .map(|b| CertificateDer::from(b.bytes))
        .collect();
    if certs.is_empty() {
        anyhow::bail!("no certificate found");
    }

    let key_der = match key_block.label.as_str() {
        "PRIVATE KEY" => PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_block.bytes.clone())),
        "RSA PRIVATE KEY" => PrivateKeyDer::Pkcs1(PrivatePkcs1KeyDer::from(key_block.bytes.clone())),
        "EC PRIVATE KEY" => PrivateKeyDer::Sec1(PrivateSec1KeyDer::from(key_block.bytes.clone())),
        other => anyhow::bail!("unsupported private key type: {other}"),
    };

    let meta = parse_x509_meta(certs[0].as_ref()).unwrap_or_default();
    let now = Utc::now();
    if let Some(nb) = meta.not_before {
        if now < nb {
            anyhow::bail!("certificate is not valid until {}", nb.to_rfc3339());
        }
    }
    if let Some(na) = meta.not_after {
        if now > na {
            anyhow::bail!("certificate has expired on {}", na.to_rfc3339());
        }
    }

    let provider = rustls_rustcrypto::provider();
    let ck = CertifiedKey::from_der(certs.clone(), key_der.clone_key(), &provider)
        .map_err(|e| anyhow::anyhow!("certificate and key don't form a valid pair: {e}"))?;

    // `rustls-rustcrypto`'s Ed25519SigningKey does not implement `SigningKey::public_key()`,
    // so verify Ed25519 key correspondence explicitly against the leaf cert SPKI.
    if let PrivateKeyDer::Pkcs8(ref pkcs8) = key_der {
        let der = pkcs8.secret_pkcs8_der();
        if der.len() == 48 && der[..16] == ED25519_PKCS8_PREFIX {
            let mut seed = [0u8; 32];
            seed.copy_from_slice(&der[16..48]);
            let sk = EdSigningKey::from_bytes(&seed);
            let expected_pub = sk.verifying_key().to_bytes();
            if let Some(cert_pub) = extract_ed25519_spki_pubkey(certs[0].as_ref()) {
                if cert_pub != expected_pub {
                    anyhow::bail!("certificate and key don't form a valid pair: Ed25519 public key mismatch");
                }
            } else {
                anyhow::bail!("certificate and key don't form a valid pair: certificate is not Ed25519");
            }
        }
    }

    Ok((Arc::new(ck), meta))
}

pub fn load_pair_and_meta(
    cert_file: &Path,
    key_file: &Path,
) -> anyhow::Result<(Arc<CertifiedKey>, ParsedCertMeta)> {
    let cert_pem = std::fs::read(cert_file)?;
    let key_pem = std::fs::read(key_file)?;
    validate_pem_pair(&cert_pem, &key_pem)
}

pub fn verify_cert_key_files(cert_file: &Path, key_file: &Path) -> anyhow::Result<()> {
    let (_, meta) = load_pair_and_meta(cert_file, key_file)?;
    tracing::info!(
        "Certificate valid: {} dns={:?} ips={:?} expires={:?}",
        meta.subject,
        meta.dns_names,
        meta.ips,
        meta.not_after.map(|d| d.to_rfc3339())
    );
    Ok(())
}

pub fn inspect(dir: &Path, cert_file: &str, key_file: &str) -> CertInfo {
    let source = if cert_file.is_empty() || key_file.is_empty() {
        SOURCE_NONE
    } else if is_generated(dir, cert_file, key_file) {
        SOURCE_SELF_SIGNED
    } else if is_uploaded(dir, cert_file, key_file) {
        SOURCE_UPLOADED
    } else {
        SOURCE_USER
    };

    let mut info = CertInfo {
        source: source.to_string(),
        cert_file: cert_file.to_string(),
        key_file: key_file.to_string(),
        ..Default::default()
    };
    if source == SOURCE_NONE {
        return info;
    }

    match load_pair_and_meta(Path::new(cert_file), Path::new(key_file)) {
        Ok((_, meta)) => apply_meta(&mut info, &meta),
        Err(e) => {
            info.error = e.to_string();
            if let Some(meta) = read_leaf_meta(Path::new(cert_file)) {
                apply_meta(&mut info, &meta);
            }
        }
    }
    info
}

fn apply_meta(info: &mut CertInfo, meta: &ParsedCertMeta) {
    info.subject = meta.subject.clone();
    info.issuer = meta.issuer.clone();
    info.dns_names = meta.dns_names.clone();
    info.ips = meta.ips.iter().map(|ip| ip.to_string()).collect();
    info.not_before = meta.not_before.map(|d| d.to_rfc3339());
    info.not_after = meta.not_after.map(|d| d.to_rfc3339());
    info.trusted = false;
}

fn read_leaf_meta(cert_file: &Path) -> Option<ParsedCertMeta> {
    let data = std::fs::read(cert_file).ok()?;
    let blocks = parse_pem_blocks(&data);
    let cert = blocks.into_iter().find(|b| b.label == "CERTIFICATE")?;
    parse_x509_meta(&cert.bytes)
}

pub fn write_file_atomic(path: &Path, data: &[u8], _perm: u32) -> anyhow::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let fname = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file");
    let mut rnd = [0u8; 8];
    let _ = getrandom::fill(&mut rnd);
    let tmp = parent.join(format!(".{fname}.tmp.{}", hex::encode(rnd)));

    let res = (|| -> anyhow::Result<()> {
        let mut f = std::fs::File::create(&tmp)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = f.set_permissions(std::fs::Permissions::from_mode(_perm));
        }
        std::io::Write::write_all(&mut f, data)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

fn restrict_key_perms(_key_file: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(_key_file) {
            if meta.permissions().mode() & 0o077 != 0 {
                let _ = std::fs::set_permissions(_key_file, std::fs::Permissions::from_mode(0o600));
            }
        }
    }
}

/// Hot-reloading certificate holder for `rustls::server::ResolvesServerCert`.
pub struct CertLoader {
    paths: Box<dyn Fn() -> (String, String) + Send + Sync>,
    inner: Mutex<LoaderInner>,
}

struct LoaderInner {
    cert: Arc<CertifiedKey>,
    cert_file: String,
    key_file: String,
    cert_mod: Option<SystemTime>,
    key_mod: Option<SystemTime>,
    last_check: std::time::Instant,
}

impl std::fmt::Debug for CertLoader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CertLoader").finish()
    }
}

impl CertLoader {
    pub fn new(paths: impl Fn() -> (String, String) + Send + Sync + 'static) -> anyhow::Result<Self> {
        let (cert_file, key_file) = paths();
        let (cert, _) = load_pair_and_meta(Path::new(&cert_file), Path::new(&key_file))?;
        let cert_mod = file_mod_time(Path::new(&cert_file));
        let key_mod = file_mod_time(Path::new(&key_file));
        Ok(Self {
            paths: Box::new(paths),
            inner: Mutex::new(LoaderInner {
                cert,
                cert_file,
                key_file,
                cert_mod,
                key_mod,
                last_check: std::time::Instant::now(),
            }),
        })
    }

    pub fn current_cert(&self) -> Arc<CertifiedKey> {
        let mut inner = self.inner.lock();
        if inner.last_check.elapsed() >= RELOAD_CHECK_INTERVAL {
            inner.last_check = std::time::Instant::now();
            self.reload_locked(&mut inner);
        }
        inner.cert.clone()
    }

    pub fn force_reload(&self) {
        let mut inner = self.inner.lock();
        inner.last_check = std::time::Instant::now();
        self.reload_locked(&mut inner);
    }

    fn reload_locked(&self, inner: &mut LoaderInner) {
        let (cert_file, key_file) = (self.paths)();
        if cert_file.is_empty() || key_file.is_empty() {
            return;
        }
        let cert_mod = file_mod_time(Path::new(&cert_file));
        let key_mod = file_mod_time(Path::new(&key_file));
        if cert_file == inner.cert_file
            && key_file == inner.key_file
            && cert_mod == inner.cert_mod
            && key_mod == inner.key_mod
        {
            return;
        }
        inner.cert_file = cert_file.clone();
        inner.key_file = key_file.clone();
        inner.cert_mod = cert_mod;
        inner.key_mod = key_mod;

        match load_pair_and_meta(Path::new(&cert_file), Path::new(&key_file)) {
            Ok((cert, meta)) => {
                inner.cert = cert;
                tracing::info!(
                    "TLS certificate reloaded: {} expires={:?}",
                    cert_file,
                    meta.not_after.map(|d| d.to_rfc3339())
                );
            }
            Err(e) => {
                tracing::warn!("TLS certificate reload failed, keeping previous certificate: {e}");
            }
        }
    }
}

impl rustls::server::ResolvesServerCert for CertLoader {
    fn resolve(&self, _client_hello: rustls::server::ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current_cert())
    }
}

fn file_mod_time(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path).ok().and_then(|m| m.modified().ok())
}

/// Periodic self-signed certificate renewal task.
pub async fn renew_loop(
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    interval: Duration,
    dir: PathBuf,
    paths: Arc<dyn Fn() -> (String, String) + Send + Sync>,
    ips: Arc<dyn Fn() -> Vec<String> + Send + Sync>,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.tick().await; // skip immediate tick
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return;
                }
            }
            _ = ticker.tick() => {
                let (cert_file, key_file) = paths();
                if cert_file.is_empty() || key_file.is_empty() || !is_generated(&dir, &cert_file, &key_file) {
                    continue;
                }
                if let Err(e) = ensure_cert(&dir, &cert_file, &key_file, &ips()) {
                    tracing::warn!("Self-signed certificate renewal failed: {e}");
                }
            }
        }
    }
}

// --- Minimal pure-Rust X.509 DER metadata parser ---

#[derive(Debug, Clone, Default)]
pub struct ParsedCertMeta {
    pub raw_issuer: Vec<u8>,
    pub raw_subject: Vec<u8>,
    pub subject: String,
    pub issuer: String,
    pub subject_orgs: Vec<String>,
    pub dns_names: Vec<String>,
    pub ips: Vec<IpAddr>,
    pub not_before: Option<DateTime<Utc>>,
    pub not_after: Option<DateTime<Utc>>,
    pub serial: Vec<u8>,
}

impl ParsedCertMeta {
    pub fn is_torrserver_self_signed(&self) -> bool {
        !self.raw_issuer.is_empty()
            && self.raw_issuer == self.raw_subject
            && self.subject_orgs.iter().any(|o| o == "TorrServer")
    }
}

fn read_tlv(data: &[u8]) -> Option<(u8, &[u8], &[u8], &[u8])> {
    if data.len() < 2 {
        return None;
    }
    let tag = data[0];
    let len_byte = data[1];
    let (hdr_len, len) = if len_byte & 0x80 == 0 {
        (2usize, len_byte as usize)
    } else {
        let num_bytes = (len_byte & 0x7f) as usize;
        if num_bytes == 0 || num_bytes > 4 || data.len() < 2 + num_bytes {
            return None;
        }
        let mut len = 0usize;
        for &b in &data[2..2 + num_bytes] {
            len = (len << 8) | b as usize;
        }
        (2 + num_bytes, len)
    };
    let end = hdr_len.checked_add(len)?;
    if end > data.len() {
        return None;
    }
    Some((tag, &data[hdr_len..end], &data[..end], &data[end..]))
}

pub fn parse_x509_meta(der: &[u8]) -> Option<ParsedCertMeta> {
    // Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signatureValue }
    let (tag, cert_inner, _, _) = read_tlv(der)?;
    if tag != 0x30 {
        return None;
    }
    let (tag, tbs, _, _) = read_tlv(cert_inner)?;
    if tag != 0x30 {
        return None;
    }

    let mut rest = tbs;
    // Optional [0] EXPLICIT version
    if let Some((0xa0, _, _, next)) = read_tlv(rest) {
        rest = next;
    }
    // serialNumber
    let (_, serial, _, next) = read_tlv(rest)?;
    rest = next;
    // signature (AlgorithmIdentifier)
    let (_, _, _, next) = read_tlv(rest)?;
    rest = next;
    // issuer
    let (_, issuer_inner, raw_issuer, next) = read_tlv(rest)?;
    rest = next;
    // validity
    let (_, validity_inner, _, next) = read_tlv(rest)?;
    rest = next;
    // subject
    let (_, subject_inner, raw_subject, next) = read_tlv(rest)?;
    rest = next;
    // subjectPublicKeyInfo
    let (_, _, _, next) = read_tlv(rest)?;
    rest = next;

    let (issuer, _) = parse_dn(issuer_inner);
    let (subject, subject_orgs) = parse_dn(subject_inner);
    let (not_before, not_after) = parse_validity(validity_inner);

    let mut dns_names = Vec::new();
    let mut ips = Vec::new();

    // Scan remaining optional fields for [3] EXPLICIT extensions
    while let Some((t, inner, _, next)) = read_tlv(rest) {
        rest = next;
        if t == 0xa3 {
            if let Some((0x30, mut exts, _, _)) = read_tlv(inner) {
                while let Some((0x30, ext_inner, _, next_ext)) = read_tlv(exts) {
                    exts = next_ext;
                    parse_extension_for_san(ext_inner, &mut dns_names, &mut ips);
                }
            }
        }
    }

    Some(ParsedCertMeta {
        raw_issuer: raw_issuer.to_vec(),
        raw_subject: raw_subject.to_vec(),
        subject,
        issuer,
        subject_orgs,
        dns_names,
        ips,
        not_before,
        not_after,
        serial: serial.to_vec(),
    })
}

fn extract_ed25519_spki_pubkey(der: &[u8]) -> Option<[u8; 32]> {
    // OID 1.3.101.112 = id-Ed25519
    const OID_ED25519: &[u8] = &[0x2b, 0x65, 0x70];
    let (0x30, cert_inner, _, _) = read_tlv(der)? else {
        return None;
    };
    let (0x30, tbs, _, _) = read_tlv(cert_inner)? else {
        return None;
    };
    let mut rest = tbs;
    if let Some((0xa0, _, _, next)) = read_tlv(rest) {
        rest = next;
    }
    let (_, _, _, next) = read_tlv(rest)?; // serial
    rest = next;
    let (_, _, _, next) = read_tlv(rest)?; // signature
    rest = next;
    let (_, _, _, next) = read_tlv(rest)?; // issuer
    rest = next;
    let (_, _, _, next) = read_tlv(rest)?; // validity
    rest = next;
    let (_, _, _, next) = read_tlv(rest)?; // subject
    rest = next;
    let (0x30, spki, _, _) = read_tlv(rest)? else {
        return None;
    };
    let (0x30, alg, _, spki_rest) = read_tlv(spki)? else {
        return None;
    };
    let (0x06, oid, _, _) = read_tlv(alg)? else {
        return None;
    };
    if oid != OID_ED25519 {
        return None;
    }
    // BIT STRING: 1 unused-bits byte (0x00) + 32-byte key
    let (0x03, bits, _, _) = read_tlv(spki_rest)? else {
        return None;
    };
    if bits.len() != 33 || bits[0] != 0 {
        return None;
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&bits[1..33]);
    Some(out)
}

fn parse_dn(mut data: &[u8]) -> (String, Vec<String>) {
    // OID 2.5.4.3 = CN, 2.5.4.10 = O
    const OID_CN: &[u8] = &[0x55, 0x04, 0x03];
    const OID_O: &[u8] = &[0x55, 0x04, 0x0a];

    let mut parts = Vec::new();
    let mut orgs = Vec::new();
    while let Some((0x31, mut rdn, _, next)) = read_tlv(data) {
        data = next;
        while let Some((0x30, atv, _, next_atv)) = read_tlv(rdn) {
            rdn = next_atv;
            if let Some((0x06, oid, _, rest)) = read_tlv(atv) {
                if let Some((_, val, _, _)) = read_tlv(rest) {
                    let s = String::from_utf8_lossy(val).into_owned();
                    if oid == OID_CN {
                        parts.push(format!("CN={s}"));
                    } else if oid == OID_O {
                        parts.push(format!("O={s}"));
                        orgs.push(s);
                    }
                }
            }
        }
    }
    (parts.join(","), orgs)
}

fn parse_validity(data: &[u8]) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    let Some((t1, v1, _, rest)) = read_tlv(data) else {
        return (None, None);
    };
    let Some((t2, v2, _, _)) = read_tlv(rest) else {
        return (parse_asn1_time(t1, v1), None);
    };
    (parse_asn1_time(t1, v1), parse_asn1_time(t2, v2))
}

fn parse_asn1_time(tag: u8, bytes: &[u8]) -> Option<DateTime<Utc>> {
    let s = std::str::from_utf8(bytes).ok()?;
    let naive = match tag {
        // UTCTime: YYMMDDHHMMSSZ
        0x17 if s.len() >= 13 && s.ends_with('Z') => {
            let yy: i32 = s[0..2].parse().ok()?;
            let year = if yy >= 50 { 1900 + yy } else { 2000 + yy };
            let full = format!("{year:04}{}", &s[2..12]);
            NaiveDateTime::parse_from_str(&full, "%Y%m%d%H%M%S").ok()?
        }
        // GeneralizedTime: YYYYMMDDHHMMSSZ
        0x18 if s.len() >= 15 && s.ends_with('Z') => {
            NaiveDateTime::parse_from_str(&s[..14], "%Y%m%d%H%M%S").ok()?
        }
        _ => return None,
    };
    Some(DateTime::from_naive_utc_and_offset(naive, Utc))
}

fn parse_extension_for_san(ext_inner: &[u8], dns_names: &mut Vec<String>, ips: &mut Vec<IpAddr>) {
    // OID 2.5.29.17 = Subject Alternative Name
    const OID_SAN: &[u8] = &[0x55, 0x1d, 0x11];

    let Some((0x06, oid, _, mut rest)) = read_tlv(ext_inner) else {
        return;
    };
    if oid != OID_SAN {
        return;
    }
    // Optional critical BOOLEAN
    if let Some((0x01, _, _, next)) = read_tlv(rest) {
        rest = next;
    }
    // OCTET STRING wrapping GeneralNames SEQUENCE
    let Some((0x04, octets, _, _)) = read_tlv(rest) else {
        return;
    };
    let Some((0x30, mut gns, _, _)) = read_tlv(octets) else {
        return;
    };
    while let Some((tag, val, _, next)) = read_tlv(gns) {
        gns = next;
        match tag {
            // dNSName [2] IMPLICIT IA5String
            0x82 => {
                if let Ok(name) = std::str::from_utf8(val) {
                    dns_names.push(name.to_string());
                }
            }
            // iPAddress [7] IMPLICIT OCTET STRING
            0x87 => {
                if val.len() == 4 {
                    let arr: [u8; 4] = val.try_into().unwrap();
                    ips.push(IpAddr::V4(Ipv4Addr::from(arr)));
                } else if val.len() == 16 {
                    let arr: [u8; 16] = val.try_into().unwrap();
                    ips.push(IpAddr::V6(Ipv6Addr::from(arr)));
                }
            }
            _ => {}
        }
    }
}
