//! Axum HTTP/HTTPS server, TLS split/auto-cert, Auth, WAF, CORS, embedded WebUI, API routes.
//!
//! Full 1:1 Rust port of TorrServer MatriX.153 `server/web/**`.

pub mod api;
pub mod auth;
pub mod backend;
pub mod cors;
pub mod error;
pub mod link;
pub mod range;
pub mod real_backend;
pub mod sslcerts;
pub mod tls_server;
pub mod waf;
pub mod webui;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Extension, Router};
use parking_lot::RwLock;
use tokio::net::TcpListener;
use tokio::sync::watch;

pub use backend::{
    BtSetsDto, CacheStateDto, InMemoryBackend, ItemStateDto, OpenedStream, ReaderStateDto,
    SubTrackDto, TmdbConfigDto, TorrentFileStatDto, TorrentSearchResultDto, TorrentStatusDto,
    TorznabConfigDto, ViewedEntryDto, WebBackend,
};
pub use link::{parse_link, resolve_file_index, unescape_query, TorrentLinkSpec};
pub use real_backend::{run_real_server, RealBackend, RealDiscResolver};

/// Exact TorrServer Rust port version returned by `GET /echo`.
pub const VERSION: &str = concat!("MatriX.153-rs-", env!("CARGO_PKG_VERSION"));

/// Configuration for starting the HTTP/HTTPS web server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Directory containing settings, DB, `accs.db`, and SSL certificates.
    pub path: PathBuf,
    /// Bound IP addresses (empty or `["0.0.0.0"]` / `["::"]` means all interfaces).
    pub ips: Vec<String>,
    /// Plain HTTP port (e.g. `"8090"`).
    pub port: String,
    /// Enable HTTPS listener.
    pub ssl: bool,
    /// HTTPS port (e.g. `"8091"`).
    pub ssl_port: String,
    /// Explicit SSL cert path from `--sslcert` (empty = managed/DB).
    pub ssl_cert_flag: String,
    /// Explicit SSL key path from `--sslkey` (empty = managed/DB).
    pub ssl_key_flag: String,
    /// Redirect all plain HTTP traffic to HTTPS (`--force-https`).
    pub force_https: bool,
    /// Do not open the plain HTTP port (`--https-only`).
    pub https_only: bool,
    /// Allow media routes over plain HTTP when `--force-https` is set (`--http-media`).
    pub http_media: bool,
    /// Enable HTTP Basic Auth using `<path>/accs.db` (`-a/--httpauth`).
    pub http_auth: bool,
    /// Read-only DB mode (`-r/--rdb`).
    pub read_only: bool,
    /// Allow `/search` and `/torznab/search` without auth (`-s/--searchwa`).
    pub search_wa: bool,
    /// Maximum allowed file size in bytes (0 = unlimited, `-m/--maxsize`).
    pub max_size: u64,
    /// Enable WebDAV endpoint at `/webdav/*` (`--webdav`).
    pub webdav: bool,
    /// Optional proxy URL (`--proxyurl`).
    pub proxy_url: Option<String>,
    /// Proxy mode (`--proxymode`: tracker|peers|full).
    pub proxy_mode: String,
    /// Internal loopback listener port populated once bound (for ffprobe/GStreamer self-requests).
    pub internal_port: Arc<RwLock<Option<u16>>>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::from("."),
            ips: Vec::new(),
            port: "8090".to_string(),
            ssl: false,
            ssl_port: "8091".to_string(),
            ssl_cert_flag: String::new(),
            ssl_key_flag: String::new(),
            force_https: false,
            https_only: false,
            http_media: false,
            http_auth: false,
            read_only: false,
            search_wa: false,
            max_size: 0,
            webdav: false,
            proxy_url: None,
            proxy_mode: "tracker".to_string(),
            internal_port: Arc::new(RwLock::new(None)),
        }
    }
}

/// Shared application state wired into the Axum router.
pub struct AppState {
    pub config: ServerConfig,
    pub backend: Arc<dyn WebBackend>,
    pub waf: Arc<waf::WafStore>,
    pub auth_accounts: Option<auth::BasicAuthAccounts>,
    pub ssl_mu: parking_lot::Mutex<()>,
    pub msx_param: RwLock<String>,
    shutdown_tx: RwLock<Option<watch::Sender<bool>>>,
}

impl AppState {
    pub fn new(config: ServerConfig, backend: Arc<dyn WebBackend>) -> Arc<Self> {
        let auth_accounts = if config.http_auth {
            auth::BasicAuthAccounts::load_from_dir(&config.path)
        } else {
            None
        };
        let waf = Arc::new(waf::WafStore::new(config.path.clone()));
        Arc::new(Self {
            config,
            backend,
            waf,
            auth_accounts,
            ssl_mu: parking_lot::Mutex::new(()),
            msx_param: RwLock::new(
                "menu:request:interaction:{SERVER}@{PREFIX}tsmsx.yourok.ru/start.html".to_string(),
            ),
            shutdown_tx: RwLock::new(None),
        })
    }

    pub fn set_shutdown_sender(&self, tx: watch::Sender<bool>) {
        *self.shutdown_tx.write() = Some(tx);
    }

    pub fn trigger_shutdown(&self) {
        self.backend.request_shutdown();
        if let Some(tx) = self.shutdown_tx.read().as_ref() {
            let _ = tx.send(true);
        }
    }

    pub fn http_enabled(&self) -> bool {
        !(self.config.ssl && self.config.https_only)
    }

    pub fn plain_http_serves_media(&self) -> bool {
        self.http_enabled() && (!self.config.force_https || self.config.http_media)
    }

    pub fn cert_from_flags(&self) -> bool {
        !self.config.ssl_cert_flag.is_empty() && !self.config.ssl_key_flag.is_empty()
    }

    pub fn loopback_base_url(&self) -> String {
        if let Some(port) = *self.config.internal_port.read() {
            return format!("http://127.0.0.1:{port}");
        }
        format!("http://127.0.0.1:{}", self.config.port)
    }
}

/// Build the complete Axum router with all routes, Auth, WAF, CORS, and embedded WebUI.
pub fn build_router(state: Arc<AppState>) -> Router {
    let auth_layer = middleware::from_fn_with_state(state.clone(), auth::require_auth_middleware);

    // Routes always requiring Basic Auth when `--httpauth` is enabled.
    let mut authorized = Router::new()
        .route("/shutdown", get(api::core::shutdown))
        .route("/shutdown/{*reason}", get(api::core::shutdown))
        .route("/settings", post(api::core::settings))
        .route("/waf", get(api::core::get_waf).post(api::core::update_waf))
        .route("/mediabase", get(api::core::media_base))
        .route("/torznab/test", post(api::search::torznab_test))
        .route("/torrents", post(api::torrents::torrents))
        .route("/torrent/upload", post(api::torrents::torrent_upload))
        .route("/cache", post(api::torrents::cache))
        .route("/viewed", post(api::viewed::viewed))
        .route("/playlistall/all.m3u", get(api::playlist::all_playlist))
        .route(
            "/download/{size}",
            get(api::download::download).head(api::download::download),
        )
        .route(
            "/storage/settings",
            get(api::core::get_storage_settings).post(api::core::update_storage_settings),
        )
        .route("/tmdb/settings", get(api::core::tmdb_settings))
        .route(
            "/gst/settings",
            get(api::core::get_gst_settings).post(api::core::update_gst_settings),
        )
        .route("/ffp/status", get(api::core::ffprobe_status))
        .route("/ffp/{hash}/{id}", get(api::core::ffp))
        .route("/ssl/status", get(api::ssl::ssl_status))
        .route("/ssl/cert", get(api::ssl::ssl_cert_download))
        .route("/ssl/upload", post(api::ssl::ssl_upload))
        .route("/ssl/paths", post(api::ssl::ssl_set_paths))
        .route("/ssl/selfsigned", post(api::ssl::ssl_use_self_signed))
        .route("/ssl/regenerate", post(api::ssl::ssl_regenerate))
        .route("/stat", get(api::pages::stat_page))
        .route("/magnets", get(api::pages::magnets_page))
        .route("/msx/", get(api::pages::msx_root))
        .route(
            "/msx/start.json",
            get(api::pages::msx_start_get).post(api::pages::msx_start_post),
        )
        .route(
            "/msx/trn",
            get(api::pages::msx_trn_get).post(api::pages::msx_trn_post),
        )
        .route("/files", get(api::pages::files_get))
        .route("/mcp", post(api::pages::mcp_handler));

    if state.config.webdav {
        authorized = authorized
            .route("/webdav", any(api::pages::webdav_handler))
            .route("/webdav/{*path}", any(api::pages::webdav_handler));
    }

    if !state.config.search_wa {
        authorized = authorized
            .route("/search", get(api::search::rutor_search))
            .route("/search/{*query}", get(api::search::rutor_search))
            .route("/torznab/search", get(api::search::torznab_search))
            .route("/torznab/search/{*query}", get(api::search::torznab_search));
    }

    let authorized = authorized.layer(auth_layer.clone());

    let mut public = Router::new()
        .route("/echo", get(api::core::echo))
        .route(
            "/stream",
            get(api::stream::stream).head(api::stream::stream),
        )
        .route(
            "/stream/{*fname}",
            get(api::stream::stream).head(api::stream::stream),
        )
        .route(
            "/play/{hash}/{id}",
            get(api::stream::play).head(api::stream::play),
        )
        .route("/subs/{hash}/{id}", get(api::stream::subs_tracks))
        .route("/playlist", get(api::playlist::playlist))
        .route("/playlist/{*fname}", get(api::playlist::playlist))
        .route("/swagger/{*any}", get(api::pages::swagger))
        .route("/site.webmanifest", get(serve_manifest));

    if state.config.search_wa {
        public = public
            .route("/search", get(api::search::rutor_search))
            .route("/search/{*query}", get(api::search::rutor_search))
            .route("/torznab/search", get(api::search::torznab_search))
            .route("/torznab/search/{*query}", get(api::search::torznab_search));
    }

    Router::new()
        .merge(public)
        .merge(authorized)
        .fallback(webui_fallback)
        // Middlewares run outermost first: CORS -> WAF -> Auth populate.
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth::populate_auth_middleware,
        ))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            waf::waf_middleware,
        ))
        .layer(middleware::from_fn(cors::cors_middleware))
        .with_state(state)
}

async fn serve_manifest(headers: HeaderMap) -> Response {
    webui::serve_asset("site.webmanifest", &headers)
        .unwrap_or_else(|| StatusCode::NOT_FOUND.into_response())
}

async fn webui_fallback(
    State(state): State<Arc<AppState>>,
    uri: Uri,
    headers: HeaderMap,
    auth: Option<Extension<auth::AuthContext>>,
) -> Response {
    let path = uri.path();
    // Exact parity with Go `pages/route.go`: `/site.webmanifest` is public;
    // WebUI pages require auth when `--httpauth` is enabled.
    if state.config.http_auth
        && path != "/site.webmanifest"
        && auth::is_not_auth(auth.as_ref().map(|Extension(a)| a))
    {
        return error::unauthorized_response();
    }

    if let Some(resp) = webui::serve_asset(path, &headers) {
        return resp;
    }

    // SPA fallback for client-side routes (only paths without a file extension).
    if !path.contains('.') || path == "/" {
        return webui::serve_index(&headers);
    }

    StatusCode::NOT_FOUND.into_response()
}

/// Start the server using the default standalone backend (`InMemoryBackend`).
pub async fn run_server(
    config: ServerConfig,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let backend: Arc<dyn WebBackend> = Arc::new(InMemoryBackend::new(&config.path));
    run_server_with_backend(config, backend, shutdown).await
}

/// Start HTTP, HTTPS (`splitTLS` + auto self-signed Ed25519 cert + renewal loop),
/// and internal loopback (`127.0.0.1:0`) listeners until `shutdown` becomes `true`.
pub async fn run_server_with_backend(
    config: ServerConfig,
    backend: Arc<dyn WebBackend>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let _ = rustls_rustcrypto::provider().install_default();

    let (local_shutdown_tx, local_shutdown_rx) = watch::channel(false);
    let state = AppState::new(config.clone(), backend.clone());
    state.set_shutdown_sender(local_shutdown_tx.clone());
    let router = build_router(state.clone());
    let mut handles = Vec::new();

    // HTTPS listener with pure-Rust `rustls` + `rustls-rustcrypto` + `splitTLS`.
    if state.config.ssl {
        let mut sets = state.backend.get_settings();
        let initial_cert = if state.cert_from_flags() {
            state.config.ssl_cert_flag.clone()
        } else {
            sets.ssl_cert.clone()
        };
        let initial_key = if state.cert_from_flags() {
            state.config.ssl_key_flag.clone()
        } else {
            sets.ssl_key.clone()
        };

        let ips = tls_server::cert_ips(&state.config.ips);
        let (cert, key, changed) =
            sslcerts::ensure_cert(&state.config.path, &initial_cert, &initial_key, &ips)?;
        if changed && !state.config.read_only {
            sets.ssl_cert = cert;
            sets.ssl_key = key;
            let _ = state.backend.set_settings(sets);
        }

        let loader_state = state.clone();
        let loader = Arc::new(sslcerts::CertLoader::new(move || {
            let s = loader_state.backend.get_settings();
            (s.ssl_cert, s.ssl_key)
        })?);
        let tls_cfg = tls_server::build_rustls_config(loader)?;
        let throttle = Arc::new(tls_server::TlsErrorThrottle::new());

        let listeners = tls_server::bind_listeners(&state.config.ips, &state.config.ssl_port).await?;
        for ln in listeners {
            tracing::info!("Start https server at {}", ln.local_addr()?);
            let r = router.clone();
            let tc = tls_cfg.clone();
            let sp = state.config.ssl_port.clone();
            let thr = throttle.clone();
            let rx = local_shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                tls_server::run_split_tls_listener(ln, r, tc, sp, thr, rx).await;
            }));
        }

        // Periodic self-signed certificate renewal loop.
        let renew_state = state.clone();
        let renew_rx = local_shutdown_rx.clone();
        let renew_dir = state.config.path.clone();
        let renew_ips_cfg = state.config.ips.clone();
        handles.push(tokio::spawn(async move {
            sslcerts::renew_loop(
                renew_rx,
                Duration::from_secs(3600),
                renew_dir,
                Arc::new(move || {
                    let s = renew_state.backend.get_settings();
                    (s.ssl_cert, s.ssl_key)
                }),
                Arc::new(move || tls_server::cert_ips(&renew_ips_cfg)),
            )
            .await;
        }));
    }

    // Internal loopback listener (`127.0.0.1:0`) for ffprobe/GStreamer self-requests.
    if let Ok(internal_ln) = TcpListener::bind("127.0.0.1:0").await {
        if let Ok(addr) = internal_ln.local_addr() {
            *state.config.internal_port.write() = Some(addr.port());
            tracing::info!("Internal loopback listener at {addr} (self-requests only)");
            let r = router.clone();
            let rx = local_shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                tls_server::run_http_listener(internal_ln, r, false, false, String::new(), rx).await;
            }));
        }
    }

    // Public HTTP listener (skipped under `--https-only` when `--ssl` is enabled).
    if state.http_enabled() {
        let listeners = tls_server::bind_listeners(&state.config.ips, &state.config.port).await?;
        for ln in listeners {
            let addr = ln.local_addr()?;
            if state.config.force_https && state.config.ssl {
                if state.config.http_media {
                    tracing::info!(
                        "Start http server (media only, everything else redirects to https) at {addr}"
                    );
                } else {
                    tracing::info!("Start http server (redirect to https) at {addr}");
                }
            } else {
                tracing::info!("Start http server at {addr}");
            }
            let r = router.clone();
            let fh = state.config.force_https && state.config.ssl;
            let hm = state.config.http_media;
            let sp = state.config.ssl_port.clone();
            let rx = local_shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                tls_server::run_http_listener(ln, r, fh, hm, sp, rx).await;
            }));
        }
    } else {
        tracing::info!(
            "HTTPS only: the plain HTTP port {} is not opened",
            state.config.port
        );
    }

    // Wait until either caller shutdown or `/shutdown` triggers.
    let mut local_wait = local_shutdown_rx.clone();
    loop {
        if *shutdown.borrow() || *local_wait.borrow() {
            break;
        }
        tokio::select! {
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    let _ = local_shutdown_tx.send(true);
                    break;
                }
            }
            res = local_wait.changed() => {
                if res.is_err() || *local_wait.borrow() {
                    break;
                }
            }
        }
    }

    *state.config.internal_port.write() = None;
    for h in handles {
        let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
    }
    Ok(())
}
