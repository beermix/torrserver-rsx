//! Multi-interface TCP bind helpers matching Go `server/netbind/netbind.go`.

use std::collections::HashSet;
use std::io;
use std::net::{TcpListener as StdTcpListener, ToSocketAddrs};

use tokio::net::TcpListener;

/// Returns unique bind hosts. An empty slice means all interfaces once (`[""]`).
pub fn normalize_hosts(ips: &[String]) -> Vec<String> {
    if ips.is_empty() {
        return vec![String::new()];
    }
    let mut seen = HashSet::with_capacity(ips.len());
    let mut out = Vec::with_capacity(ips.len());
    for ip in ips {
        if seen.insert(ip.clone()) {
            out.push(ip.clone());
        }
    }
    out
}

/// Formats `host:port` matching Go `netbind.Addr`.
pub fn format_addr(host: &str, port: &str) -> String {
    if host.is_empty() {
        return format!(":{port}");
    }
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Converts a bind host + port string to a concrete bind address string (`0.0.0.0:port` when empty).
pub fn bind_addr(host: &str, port: &str) -> String {
    if host.is_empty() {
        format!("0.0.0.0:{port}")
    } else if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Verifies that TCP `port` can be bound on every normalized host.
pub fn check_port(hosts: &[String], port: &str) -> io::Result<()> {
    for host in normalize_hosts(hosts) {
        let addr_str = bind_addr(&host, port);
        let addr = addr_str
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("invalid addr: {addr_str}")))?;
        let listener = StdTcpListener::bind(addr)?;
        drop(listener);
    }
    Ok(())
}

/// Binds Tokio TCP listeners on every normalized host.
pub async fn bind_listeners(hosts: &[String], port: &str) -> io::Result<Vec<TcpListener>> {
    let mut listeners = Vec::new();
    for host in normalize_hosts(hosts) {
        let addr = bind_addr(&host, port);
        let l = TcpListener::bind(&addr).await?;
        listeners.push(l);
    }
    Ok(listeners)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_empty_and_dedup() {
        assert_eq!(normalize_hosts(&[]), vec![""]);
        let dedup = normalize_hosts(&[
            "127.0.0.1".into(),
            "127.0.0.1".into(),
            "::1".into(),
        ]);
        assert_eq!(dedup, vec!["127.0.0.1", "::1"]);
    }

    #[test]
    fn addr_formatting() {
        assert_eq!(format_addr("", "8090"), ":8090");
        assert_eq!(format_addr("127.0.0.1", "8090"), "127.0.0.1:8090");
        assert_eq!(format_addr("::1", "8090"), "[::1]:8090");
    }

    #[test]
    fn check_port_ephemeral() {
        check_port(&["127.0.0.1".into()], "0").unwrap();
    }
}
