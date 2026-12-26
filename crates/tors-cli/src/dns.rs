//! DNS health check and fallback resolver helper matching Go `cmd/main.go`.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::lookup_host;
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct DnsConfig {
    pub primary_servers: Vec<String>,
    pub fallback_servers: Vec<String>,
    pub timeout: Duration,
    pub cache_duration: Duration,
}

impl Default for DnsConfig {
    fn default() -> Self {
        Self {
            primary_servers: vec![
                "9.9.9.9:53".to_string(),
                "8.8.8.8:53".to_string(),
                "1.1.1.1:53".to_string(),
            ],
            fallback_servers: vec![
                "208.67.222.222:53".to_string(),
                "64.6.64.6:53".to_string(),
            ],
            timeout: Duration::from_secs(5),
            cache_duration: Duration::from_secs(300),
        }
    }
}

/// Returns `true` if `addr` looks like DNS hijacking / pollution.
pub fn is_suspicious_address(addr: &str) -> bool {
    const SUSPICIOUS_PREFIXES: &[&str] = &[
        "127.0.0.1",
        "0.0.0.0",
        "::1",
        "192.168.",
        "169.254.",
    ];
    SUSPICIOUS_PREFIXES.iter().any(|p| addr.starts_with(p))
}

#[derive(Clone)]
pub struct DnsChecker {
    config: DnsConfig,
    cache: Arc<RwLock<HashMap<String, (Vec<IpAddr>, Instant)>>>,
}

impl DnsChecker {
    pub fn new(mut config: DnsConfig) -> Self {
        if config.primary_servers.is_empty() {
            config = DnsConfig::default();
        }
        Self {
            config,
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Checks whether system DNS resolves `themoviedb.org` cleanly.
    pub async fn test_system_dns(&self) -> bool {
        let res = tokio::time::timeout(self.config.timeout, lookup_host("themoviedb.org:443")).await;
        let Ok(Ok(addrs)) = res else {
            tracing::warn!("System DNS check failed for themoviedb.org");
            return false;
        };
        let ips: Vec<IpAddr> = addrs.map(|a| a.ip()).collect();
        if ips.is_empty() {
            tracing::warn!("DNS lookup returned no addresses");
            return false;
        }
        for ip in &ips {
            let s = ip.to_string();
            if is_suspicious_address(&s) {
                tracing::warn!("Suspicious DNS address detected: {s}");
                return false;
            }
        }
        self.add_to_cache("themoviedb.org", ips).await;
        tracing::info!("System DNS check passed");
        true
    }

    pub async fn get_cached(&self, host: &str) -> Option<Vec<IpAddr>> {
        let cache = self.cache.read().await;
        let (ips, ts) = cache.get(host)?;
        if ts.elapsed() < self.config.cache_duration {
            Some(ips.clone())
        } else {
            None
        }
    }

    async fn add_to_cache(&self, host: &str, ips: Vec<IpAddr>) {
        self.cache
            .write()
            .await
            .insert(host.to_string(), (ips, Instant::now()));
    }
}

/// Runs the startup DNS diagnostic matching Go `dnsResolve()`.
pub async fn dns_resolve_check() {
    let checker = DnsChecker::new(DnsConfig::default());
    let _ = checker.test_system_dns().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suspicious_ip_detection() {
        assert!(is_suspicious_address("127.0.0.1"));
        assert!(is_suspicious_address("0.0.0.0"));
        assert!(is_suspicious_address("::1"));
        assert!(is_suspicious_address("192.168.1.1"));
        assert!(is_suspicious_address("169.254.0.1"));
        assert!(!is_suspicious_address("13.226.1.1"));
    }
}
