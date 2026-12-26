//! TorrServer MatriX.153-rs CLI entrypoint matching Go `server/cmd/main.go`.

mod clean_cache;
mod dns;
mod watch_dir;

use std::path::PathBuf;
use std::sync::atomic::Ordering;

use anyhow::Result;
use clap::Parser;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

use tors_settings::{
    check_port, normalize_hosts, ExecArgs, LogHandles, SettingsStore, DEFAULT_PORT,
    DEFAULT_SSL_PORT,
};

#[derive(Parser, Debug, Clone)]
#[command(
    name = "torrserver",
    version = tors_web::VERSION,
    about = "ToRSServer — pure-Rust analog of TorrServer MatriX.153"
)]
pub struct Cli {
    /// web server port (default 8090)
    #[arg(short = 'p', long = "port", default_value = DEFAULT_PORT)]
    pub port: String,

    /// web server bind addr (repeatable; default empty binds all interfaces)
    #[arg(short = 'i', long = "ip")]
    pub ips: Vec<String>,

    /// Bonjour/mDNS hostname (without .local; default system hostname)
    #[arg(long = "mdns-hostname", default_value = "")]
    pub mdns_hostname: String,

    /// network interface(s) for Bonjour/mDNS advertisements (repeatable; default auto-select)
    #[arg(long = "mdns-interface")]
    pub mdns_interfaces: Vec<String>,

    /// enables https
    #[arg(long = "ssl")]
    pub ssl: bool,

    /// web server ssl port (default 8091 or stored DB value when --ssl enabled)
    #[arg(long = "sslport", default_value = "")]
    pub ssl_port: String,

    /// path to ssl cert file
    #[arg(long = "sslcert", default_value = "")]
    pub ssl_cert: String,

    /// path to ssl key file
    #[arg(long = "sslkey", default_value = "")]
    pub ssl_key: String,

    /// database and config dir path
    #[arg(short = 'd', long = "path", default_value = "")]
    pub path: String,

    /// server log file path
    #[arg(short = 'l', long = "logpath", default_value = "")]
    pub log_path: String,

    /// web access log file path
    #[arg(short = 'w', long = "weblogpath", default_value = "")]
    pub web_log_path: String,

    /// start in read-only DB mode
    #[arg(short = 'r', long = "rdb")]
    pub rdb: bool,

    /// enable http auth on all requests
    #[arg(short = 'a', long = "httpauth")]
    pub http_auth: bool,

    /// don't kill server on signal
    #[arg(short = 'k', long = "dontkill")]
    pub dont_kill: bool,

    /// open torrserver page in browser
    #[arg(short = 'u', long = "ui")]
    pub ui: bool,

    /// autoload torrents from dir
    #[arg(short = 't', long = "torrentsdir", default_value = "")]
    pub torrents_dir: String,

    /// Torrent client address, like 127.0.0.1:1337 (default :PeersListenPort)
    #[arg(long = "torrentaddr", default_value = "")]
    pub torrent_addr: String,

    /// set public IPv4 addr
    #[arg(short = '4', long = "pubipv4", default_value = "")]
    pub pub_ipv4: String,

    /// set public IPv6 addr
    #[arg(short = '6', long = "pubipv6", default_value = "")]
    pub pub_ipv6: String,

    /// search without auth
    #[arg(short = 's', long = "searchwa")]
    pub search_wa: bool,

    /// max allowed stream size (in Bytes)
    #[arg(short = 'm', long = "maxsize", default_value = "")]
    pub max_size: String,

    /// telegram bot token
    #[arg(short = 'T', long = "tgtoken", default_value = "")]
    pub tg_token: String,

    /// fuse mount path
    #[arg(short = 'f', long = "fusepath", default_value = "")]
    pub fuse_path: String,

    /// web dav enable
    #[arg(long = "webdav")]
    pub webdav: bool,

    /// proxy URL for BitTorrent traffic (http, socks4, socks5, socks5h)
    #[arg(long = "proxyurl", default_value = "")]
    pub proxy_url: String,

    /// proxy mode: tracker (default), peers, or full
    #[arg(long = "proxymode", default_value = "")]
    pub proxy_mode: String,

    /// redirect all HTTP requests to HTTPS (requires --ssl)
    #[arg(long = "force-https")]
    pub force_https: bool,

    /// with --ssl, don't open the plain HTTP port (--port)
    #[arg(long = "https-only")]
    pub https_only: bool,

    /// with --force-https, keep serving media URLs over plain HTTP
    #[arg(long = "http-media")]
    pub http_media: bool,
}

impl Cli {
    pub fn into_exec_args(self) -> ExecArgs {
        let path = if self.path.is_empty() {
            std::env::current_dir()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|_| ".".to_string())
        } else {
            self.path
        };

        let port = if self.port.is_empty() {
            DEFAULT_PORT.to_string()
        } else {
            self.port
        };

        ExecArgs {
            port,
            ips: self.ips,
            mdns_hostname: self.mdns_hostname,
            mdns_interfaces: self.mdns_interfaces,
            ssl: self.ssl,
            ssl_port: self.ssl_port,
            ssl_cert: self.ssl_cert,
            ssl_key: self.ssl_key,
            path,
            log_path: self.log_path,
            web_log_path: self.web_log_path,
            rdb: self.rdb,
            http_auth: self.http_auth,
            dont_kill: self.dont_kill,
            ui: self.ui,
            torrents_dir: self.torrents_dir,
            torrent_addr: self.torrent_addr,
            pub_ipv4: self.pub_ipv4,
            pub_ipv6: self.pub_ipv6,
            search_wa: self.search_wa,
            max_size: self.max_size,
            tg_token: self.tg_token,
            fuse_path: self.fuse_path,
            webdav: self.webdav,
            proxy_url: self.proxy_url,
            proxy_mode: self.proxy_mode,
            force_https: self.force_https,
            http_media: self.http_media,
            https_only: self.https_only,
        }
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();

    // Install pure-Rust RustCrypto TLS provider before any TLS client/server use.
    let _ = rustls_rustcrypto::provider().install_default();

    let cli = Cli::parse();
    let mut args = cli.into_exec_args();

    let mut log_handles = LogHandles::init(&args.log_path, &args.web_log_path);

    if let Err(msg) = args.validate() {
        tracing::error!("{msg}");
        eprintln!("{msg}");
        std::process::exit(1);
    }

    let cpu_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    tracing::info!("=========== START ===========");
    tracing::info!(
        "TorrServer {}, Rust, CPU Num: {cpu_count}",
        tors_web::VERSION
    );

    if args.http_auth {
        tracing::info!("Use HTTP Auth file {}/accs.db", args.path);
    }
    if args.rdb {
        tracing::info!("Running in Read-only DB mode!");
    }
    if !args.proxy_url.is_empty() {
        tracing::info!(
            "Proxy configured from CLI: {} mode: {}",
            args.proxy_url,
            args.proxy_mode
        );
    }

    // DNS diagnostic matching Go dnsResolve()
    dns::dns_resolve_check().await;

    // Initialize SettingsStore (auto-imports config.db -> torsserver.redb once if needed)
    let store = SettingsStore::init(&args.path, args.rdb, args.search_wa)?;
    store.http_auth.store(args.http_auth, Ordering::Relaxed);
    store.ssl.store(args.ssl, Ordering::Relaxed);
    *store.port.write() = args.port.clone();
    *store.ips.write() = args.ips.clone();
    *store.tor_addr.write() = args.torrent_addr.clone();
    *store.pub_ipv4.write() = args.pub_ipv4.clone();
    *store.pub_ipv6.write() = args.pub_ipv6.clone();

    let max_size: u64 = if !args.max_size.is_empty() {
        let parsed = args.max_size.parse::<i64>().unwrap_or(0);
        *store.max_size.write() = parsed;
        parsed.max(0) as u64
    } else {
        0
    };

    // SSL port resolution matching Go server/server.go
    if args.ssl {
        let mut sets = store.btsets();
        if args.ssl_port.is_empty() {
            if sets.ssl_port != 0 {
                args.ssl_port = sets.ssl_port.to_string();
                tracing::info!(
                    "HTTPS port {} (from settings; override with --sslport)",
                    args.ssl_port
                );
            } else {
                args.ssl_port = DEFAULT_SSL_PORT.to_string();
                tracing::info!("HTTPS port {} (default)", args.ssl_port);
            }
        } else {
            if let Ok(p) = args.ssl_port.parse::<i32>() {
                sets.ssl_port = p;
                store.set_btsets(sets.clone());
            }
            tracing::info!(
                "HTTPS port {} (from --sslport, saved to settings)",
                args.ssl_port
            );
        }

        if !args.ssl_cert.is_empty() && !args.ssl_key.is_empty() {
            sets.ssl_cert = args.ssl_cert.clone();
            sets.ssl_key = args.ssl_key.clone();
            store.set_btsets(sets);
        }

        tracing::info!("Check web ssl port {}", args.ssl_port);
        if let Err(e) = check_port(&args.ips, &args.ssl_port) {
            let msg = format!(
                "port {} already in use! Please set different ssl port for HTTPS ({e})",
                args.ssl_port
            );
            tracing::error!("{msg}");
            anyhow::bail!("{msg}");
        }
        *store.ssl_port.write() = args.ssl_port.clone();
    }

    if args.http_enabled() {
        tracing::info!(
            "Check web port {} on {:?}",
            args.port,
            normalize_hosts(&args.ips)
        );
        if let Err(e) = check_port(&args.ips, &args.port) {
            let msg = format!("cannot bind HTTP port {}: {e}", args.port);
            tracing::error!("{msg}");
            anyhow::bail!("{msg}");
        }
    }

    *store.args.write() = args.clone();

    // Clean unused disk caches in background
    let cache_store = store.clone();
    tokio::task::spawn_blocking(move || clean_cache::clean_cache(&cache_store));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Handle Ctrl+C unless --dontkill
    let dont_kill = args.dont_kill;
    let tx_sig = shutdown_tx.clone();
    tokio::spawn(async move {
        if !dont_kill && tokio::signal::ctrl_c().await.is_ok() {
            tracing::info!("Shutdown signal received");
            let _ = tx_sig.send(true);
        }
    });

    if args.ui {
        let url = if args.ssl {
            format!("https://127.0.0.1:{}", args.ssl_port)
        } else {
            format!("http://127.0.0.1:{}", args.port)
        };
        tracing::info!("--ui requested: {url}");
    }

    let config = tors_web::ServerConfig {
        path: PathBuf::from(&args.path),
        ips: args.ips.clone(),
        port: args.port.clone(),
        ssl: args.ssl,
        ssl_port: args.ssl_port.clone(),
        ssl_cert_flag: args.ssl_cert.clone(),
        ssl_key_flag: args.ssl_key.clone(),
        force_https: args.force_https,
        https_only: args.https_only,
        http_media: args.http_media,
        http_auth: args.http_auth,
        read_only: args.rdb,
        search_wa: args.search_wa,
        max_size,
        webdav: args.webdav,
        proxy_url: if args.proxy_url.is_empty() {
            None
        } else {
            Some(args.proxy_url.clone())
        },
        proxy_mode: args.proxy_mode.clone(),
        internal_port: store.internal_port.clone(),
    };

    let backend = tors_web::RealBackend::start(config.clone(), store.clone(), args.clone()).await?;

    // Watch --torrentsdir autoload hook
    if !args.torrents_dir.is_empty() {
        let dir = PathBuf::from(&args.torrents_dir);
        let rx = shutdown_rx.clone();
        tokio::spawn(watch_dir::watch_torrents_dir(dir, backend.clone(), rx));
    }

    let result = tors_web::run_server_with_backend(config, backend.clone(), shutdown_rx).await;
    backend.shutdown();
    store.close();
    log_handles.close();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_29_cli_flags() {
        let cli = Cli::try_parse_from([
            "torrserver",
            "-p", "9090",
            "-i", "127.0.0.1",
            "-i", "::1",
            "--mdns-hostname", "torrbox",
            "--mdns-interface", "eth0",
            "--mdns-interface", "wlan0",
            "--ssl",
            "--sslport", "9443",
            "--sslcert", "/tmp/cert.pem",
            "--sslkey", "/tmp/key.pem",
            "-d", "/data",
            "-l", "/tmp/server.log",
            "-w", "/tmp/web.log",
            "-r",
            "-a",
            "-k",
            "-u",
            "-t", "/tmp/torrents",
            "--torrentaddr", "127.0.0.1:1337",
            "-4", "1.2.3.4",
            "-6", "2001:db8::1",
            "-s",
            "-m", "1073741824",
            "-T", "123:abc",
            "-f", "/mnt/torr",
            "--webdav",
            "--proxyurl", "socks5://127.0.0.1:1080",
            "--proxymode", "peers",
            "--force-https",
            "--http-media",
        ])
        .expect("failed to parse all CLI flags");

        let mut args = cli.into_exec_args();
        assert_eq!(args.port, "9090");
        assert_eq!(args.ips, vec!["127.0.0.1", "::1"]);
        assert_eq!(args.mdns_hostname, "torrbox");
        assert_eq!(args.mdns_interfaces, vec!["eth0", "wlan0"]);
        assert!(args.ssl);
        assert_eq!(args.ssl_port, "9443");
        assert_eq!(args.ssl_cert, "/tmp/cert.pem");
        assert_eq!(args.ssl_key, "/tmp/key.pem");
        assert_eq!(args.path, "/data");
        assert_eq!(args.log_path, "/tmp/server.log");
        assert_eq!(args.web_log_path, "/tmp/web.log");
        assert!(args.rdb);
        assert!(args.http_auth);
        assert!(args.dont_kill);
        assert!(args.ui);
        assert_eq!(args.torrents_dir, "/tmp/torrents");
        assert_eq!(args.torrent_addr, "127.0.0.1:1337");
        assert_eq!(args.pub_ipv4, "1.2.3.4");
        assert_eq!(args.pub_ipv6, "2001:db8::1");
        assert!(args.search_wa);
        assert_eq!(args.max_size, "1073741824");
        assert_eq!(args.tg_token, "123:abc");
        assert_eq!(args.fuse_path, "/mnt/torr");
        assert!(args.webdav);
        assert_eq!(args.proxy_url, "socks5://127.0.0.1:1080");
        assert_eq!(args.proxy_mode, "peers");
        assert!(args.force_https);
        assert!(args.http_media);
        assert!(!args.https_only);
        assert!(args.validate().is_ok());
    }

    #[test]
    fn parses_https_only_flag_and_rejects_conflict() {
        let cli = Cli::try_parse_from(["torrserver", "--ssl", "--https-only", "--http-media"])
            .expect("parse should succeed before semantic validation");
        let mut args = cli.into_exec_args();
        assert!(args.https_only);
        assert!(args.validate().is_err());
    }
}
