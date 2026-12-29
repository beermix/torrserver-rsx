//! Bonjour / mDNS / DNS-SD announcer matching TorrServer `server/bonjour/bonjour.go`.
//!
//! Advertises `_torrserver._tcp.local.`, `_http._tcp.local.`, and `_https._tcp.local.`
//! respecting `FriendlyName`, `mdns_hostname`, and `mdns_interfaces`.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddrV4};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::watch;

pub const SERVICE_TORRSERVER: &str = "_torrserver._tcp";
pub const SERVICE_HTTP: &str = "_http._tcp";
pub const SERVICE_HTTPS: &str = "_https._tcp";
pub const MDNS_MULTICAST_V4: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);
pub const MDNS_PORT: u16 = 5353;

#[derive(Debug, Clone)]
pub struct BonjourConfig {
    pub friendly_name: String,
    pub mdns_hostname: String,
    pub mdns_interfaces: Vec<String>,
    pub http_enabled: bool,
    pub http_port: u16,
    pub ssl_enabled: bool,
    pub ssl_port: u16,
    pub version: String,
    pub announce_interval: Duration,
}

impl Default for BonjourConfig {
    fn default() -> Self {
        Self {
            friendly_name: "TorrServer".to_string(),
            mdns_hostname: String::new(),
            mdns_interfaces: Vec::new(),
            http_enabled: true,
            http_port: 8090,
            ssl_enabled: false,
            ssl_port: 8091,
            version: concat!("MatriX.153-rs-", env!("CARGO_PKG_VERSION")).to_string(),
            announce_interval: Duration::from_secs(60),
        }
    }
}

/// A single DNS-SD service advertisement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRecord {
    pub instance: String,
    pub service_type: String,
    pub domain: String,
    pub host: String,
    pub port: u16,
    pub txt: Vec<String>,
    pub ips: Vec<IpAddr>,
}

/// Strips a trailing `.local` (case-insensitive) and trailing dots so macOS `dns-sd`
/// can browse the name cleanly. Mirrors Go `bonjour.stripLocalSuffix`.
pub fn strip_local_suffix(s: &str) -> String {
    let s = s.trim_end_matches('.');
    if s.len() >= 6 && s[s.len() - 6..].eq_ignore_ascii_case(".local") {
        s[..s.len() - 6].trim_end_matches('.').to_string()
    } else {
        s.to_string()
    }
}

/// Sanitizes an mDNS service instance name (max 63 bytes, dots replaced with `-`).
/// Mirrors Go `bonjour.sanitizeInstance`.
pub fn sanitize_instance(name: &str) -> String {
    let stripped = strip_local_suffix(name.trim());
    let replaced = stripped.replace('.', "-");
    let collapsed = replaced.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return "TorrServer".to_string();
    }
    if collapsed.len() > 63 {
        let mut end = 63;
        while end > 0 && !collapsed.is_char_boundary(end) {
            end -= 1;
        }
        collapsed[..end].trim().to_string()
    } else {
        collapsed
    }
}

/// Returns the sanitized mDNS hostname (without `.local`).
pub fn mdns_hostname(configured: &str, system_hostname: &str) -> String {
    let raw = if !configured.trim().is_empty() {
        configured
    } else if !system_hostname.trim().is_empty() {
        system_hostname
    } else {
        return "torrserver".to_string();
    };
    let stripped = strip_local_suffix(raw);
    let mapped: String = stripped
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = mapped.trim_matches('-');
    if trimmed.is_empty() {
        "torrserver".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Builds the base TXT record strings matching Go `bonjour.baseTXT()`.
pub fn base_txt(version: &str, ssl_enabled: bool, ssl_port: u16) -> Vec<String> {
    let mut txt = vec![format!("version={version}"), "path=/".to_string()];
    if ssl_enabled && ssl_port > 0 {
        txt.push(format!("https={ssl_port}"));
    }
    txt
}

/// Filters out virtual/tunnel interface names mirroring Go `bonjour.usableIface`.
pub fn is_usable_iface_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    const SKIP: &[&str] = &[
        "utun", "awdl", "llw", "ap", "bridge", "anpi", "gif", "stf", "vmnet", "veth", "docker",
        "br-", "cni", "flannel",
    ];
    !SKIP.iter().any(|p| lower.starts_with(p))
}

/// Builds the full list of DNS-SD records to advertise for `cfg`.
pub fn build_service_records(
    cfg: &BonjourConfig,
    system_hostname: &str,
    ips: Vec<IpAddr>,
) -> Vec<ServiceRecord> {
    let instance = sanitize_instance(&cfg.friendly_name);
    let host = format!("{}.local", mdns_hostname(&cfg.mdns_hostname, system_hostname));
    let txt = base_txt(&cfg.version, cfg.ssl_enabled, cfg.ssl_port);
    let web_port = if cfg.http_enabled {
        cfg.http_port
    } else {
        cfg.ssl_port
    };

    let mut records = Vec::new();
    if web_port > 0 {
        records.push(ServiceRecord {
            instance: instance.clone(),
            service_type: SERVICE_TORRSERVER.to_string(),
            domain: "local".to_string(),
            host: host.clone(),
            port: web_port,
            txt: txt.clone(),
            ips: ips.clone(),
        });
    }
    if cfg.http_enabled && cfg.http_port > 0 {
        records.push(ServiceRecord {
            instance: instance.clone(),
            service_type: SERVICE_HTTP.to_string(),
            domain: "local".to_string(),
            host: host.clone(),
            port: cfg.http_port,
            txt,
            ips: ips.clone(),
        });
    }
    if cfg.ssl_enabled && cfg.ssl_port > 0 {
        records.push(ServiceRecord {
            instance,
            service_type: SERVICE_HTTPS.to_string(),
            domain: "local".to_string(),
            host,
            port: cfg.ssl_port,
            txt: vec![format!("version={}", cfg.version), "path=/".to_string()],
            ips,
        });
    }
    records
}

/// Encodes a DNS name as length-prefixed labels terminated by `0x00`.
pub fn encode_dns_name(buf: &mut Vec<u8>, name: &str) {
    for label in name.trim_end_matches('.').split('.') {
        if label.is_empty() {
            continue;
        }
        let len = label.len().min(63);
        buf.push(len as u8);
        buf.extend_from_slice(&label.as_bytes()[..len]);
    }
    buf.push(0);
}

/// Encodes an mDNS DNS-SD response packet containing PTR, SRV, TXT, and A/AAAA records.
pub fn build_mdns_response_packet(rec: &ServiceRecord, ttl: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(256);
    let mut ancount: u16 = 0;

    // DNS header (12 bytes): ID=0, Flags=0x8400 (QR=1, AA=1)
    pkt.extend_from_slice(&0u16.to_be_bytes());
    pkt.extend_from_slice(&0x8400u16.to_be_bytes());
    pkt.extend_from_slice(&0u16.to_be_bytes()); // QDCOUNT
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ANCOUNT placeholder
    pkt.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT

    let service_fqdn = format!("{}.{}", rec.service_type, rec.domain);
    let instance_fqdn = format!("{}.{service_fqdn}", rec.instance);

    // PTR record (type 12, class IN 1)
    let mut rdata = Vec::new();
    encode_dns_name(&mut rdata, &instance_fqdn);
    write_rr(&mut pkt, &service_fqdn, 12, 0x0001, ttl, &rdata);
    ancount += 1;

    // SRV record (type 33, class IN + cache-flush 0x8001)
    rdata.clear();
    rdata.extend_from_slice(&0u16.to_be_bytes()); // priority
    rdata.extend_from_slice(&0u16.to_be_bytes()); // weight
    rdata.extend_from_slice(&rec.port.to_be_bytes());
    encode_dns_name(&mut rdata, &rec.host);
    write_rr(&mut pkt, &instance_fqdn, 33, 0x8001, ttl, &rdata);
    ancount += 1;

    // TXT record (type 16, class IN + cache-flush 0x8001)
    rdata.clear();
    for entry in &rec.txt {
        let len = entry.len().min(255);
        rdata.push(len as u8);
        rdata.extend_from_slice(&entry.as_bytes()[..len]);
    }
    if rdata.is_empty() {
        rdata.push(0);
    }
    write_rr(&mut pkt, &instance_fqdn, 16, 0x8001, ttl, &rdata);
    ancount += 1;

    // A (type 1) / AAAA (type 28) records
    for ip in &rec.ips {
        match ip {
            IpAddr::V4(v4) => {
                write_rr(&mut pkt, &rec.host, 1, 0x8001, ttl, &v4.octets());
                ancount += 1;
            }
            IpAddr::V6(v6) => {
                write_rr(&mut pkt, &rec.host, 28, 0x8001, ttl, &v6.octets());
                ancount += 1;
            }
        }
    }

    pkt[6..8].copy_from_slice(&ancount.to_be_bytes());
    pkt
}

fn write_rr(pkt: &mut Vec<u8>, name: &str, rtype: u16, rclass: u16, ttl: u32, rdata: &[u8]) {
    encode_dns_name(pkt, name);
    pkt.extend_from_slice(&rtype.to_be_bytes());
    pkt.extend_from_slice(&rclass.to_be_bytes());
    pkt.extend_from_slice(&ttl.to_be_bytes());
    pkt.extend_from_slice(&(rdata.len() as u16).to_be_bytes());
    pkt.extend_from_slice(rdata);
}

/// Runs the mDNS announcer until `shutdown` fires, sending TTL=0 goodbye packets on exit.
pub async fn run_bonjour_announcer(
    cfg: BonjourConfig,
    system_hostname: String,
    ips: Vec<IpAddr>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let records = build_service_records(&cfg, &system_hostname, ips);
    if records.is_empty() {
        return Ok(());
    }

    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0).into())?;
    let udp = UdpSocket::from_std(sock.into())?;
    let target = SocketAddrV4::new(MDNS_MULTICAST_V4, MDNS_PORT);

    let mut tick = tokio::time::interval(cfg.announce_interval);
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = tick.tick() => {
                for rec in &records {
                    let pkt = build_mdns_response_packet(rec, 120);
                    let _ = udp.send_to(&pkt, target).await;
                }
            }
        }
    }

    // Send goodbye packets (TTL=0)
    for rec in &records {
        let pkt = build_mdns_response_packet(rec, 0);
        let _ = udp.send_to(&pkt, target).await;
    }
    Ok(())
}

/// Returns true if `ip` is suitable for LAN mDNS advertisement.
pub fn is_advertisable_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => !v4.is_loopback() && !v4.is_link_local() && !v4.is_multicast(),
        IpAddr::V6(v6) => {
            !v6.is_loopback()
                && !v6.is_multicast()
                && !is_ipv6_link_local(v6)
        }
    }
}

fn is_ipv6_link_local(v6: &Ipv6Addr) -> bool {
    (v6.segments()[0] & 0xffc0) == 0xfe80
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sanitize_instance() {
        let cases = [
            ("", "TorrServer"),
            ("  ", "TorrServer"),
            ("My Server", "My Server"),
            ("My.Server.local", "My-Server"),
            ("My.Server.LOCAL", "My-Server"),
            ("Living Room TS", "Living Room TS"),
            ("Room.local", "Room"),
        ];
        for (input, want) in cases {
            assert_eq!(sanitize_instance(input), want, "sanitize_instance({input:?})");
        }
    }

    #[test]
    fn test_strip_local_suffix() {
        let cases = [
            ("MacBook-Pro-16---Pavel.local", "MacBook-Pro-16---Pavel"),
            ("MacBook-Pro-16---Pavel.local.", "MacBook-Pro-16---Pavel"),
            ("host.LOCAL", "host"),
            ("plain", "plain"),
        ];
        for (input, want) in cases {
            assert_eq!(strip_local_suffix(input), want, "strip_local_suffix({input:?})");
        }
    }

    #[test]
    fn test_mdns_hostname_and_records() {
        assert_eq!(mdns_hostname("my_box.local", "fallback"), "my-box");
        assert_eq!(mdns_hostname("", "my.host"), "my-host");
        assert_eq!(mdns_hostname("", ""), "torrserver");

        let cfg = BonjourConfig {
            friendly_name: "Living.Room".into(),
            mdns_hostname: "ts-home".into(),
            http_enabled: true,
            http_port: 8090,
            ssl_enabled: true,
            ssl_port: 8091,
            version: "MatriX.153-rs".into(),
            ..Default::default()
        };
        let recs = build_service_records(
            &cfg,
            "ignored",
            vec![IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50))],
        );
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0].service_type, SERVICE_TORRSERVER);
        assert_eq!(recs[1].service_type, SERVICE_HTTP);
        assert_eq!(recs[2].service_type, SERVICE_HTTPS);
        assert_eq!(recs[0].instance, "Living-Room");
        assert_eq!(recs[0].host, "ts-home.local");
        assert!(recs[0].txt.contains(&"https=8091".to_string()));

        let pkt = build_mdns_response_packet(&recs[0], 120);
        assert_eq!(&pkt[2..4], &[0x84, 0x00]); // QR=1, AA=1
        assert_eq!(u16::from_be_bytes([pkt[6], pkt[7]]), 4); // PTR + SRV + TXT + A
        assert!(pkt.windows(b"_torrserver".len()).any(|w| w == b"_torrserver"));
    }

    #[test]
    fn test_usable_iface_name() {
        assert!(is_usable_iface_name("eth0"));
        assert!(is_usable_iface_name("enp3s0"));
        assert!(!is_usable_iface_name("docker0"));
        assert!(!is_usable_iface_name("veth1234"));
        assert!(!is_usable_iface_name("utun0"));
    }
}
