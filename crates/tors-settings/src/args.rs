//! Shared CLI execution arguments matching Go `settings.ExecArgs`.

use serde::{Deserialize, Serialize};

/// Default plain HTTP port.
pub const DEFAULT_PORT: &str = "8090";

/// Default HTTPS port.
pub const DEFAULT_SSL_PORT: &str = "8091";

/// Complete set of CLI execution arguments shared across crates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecArgs {
    pub port: String,
    pub ips: Vec<String>,
    pub mdns_hostname: String,
    pub mdns_interfaces: Vec<String>,
    pub ssl: bool,
    pub ssl_port: String,
    pub ssl_cert: String,
    pub ssl_key: String,
    pub path: String,
    pub log_path: String,
    pub web_log_path: String,
    pub rdb: bool,
    pub http_auth: bool,
    pub dont_kill: bool,
    pub ui: bool,
    pub torrents_dir: String,
    pub torrent_addr: String,
    pub pub_ipv4: String,
    pub pub_ipv6: String,
    pub search_wa: bool,
    pub max_size: String,
    pub tg_token: String,
    pub fuse_path: String,
    pub webdav: bool,
    pub proxy_url: String,
    pub proxy_mode: String,
    pub force_https: bool,
    pub http_media: bool,
    pub https_only: bool,
}

impl Default for ExecArgs {
    fn default() -> Self {
        Self {
            port: DEFAULT_PORT.to_string(),
            ips: Vec::new(),
            mdns_hostname: String::new(),
            mdns_interfaces: Vec::new(),
            ssl: false,
            ssl_port: String::new(),
            ssl_cert: String::new(),
            ssl_key: String::new(),
            path: String::new(),
            log_path: String::new(),
            web_log_path: String::new(),
            rdb: false,
            http_auth: false,
            dont_kill: false,
            ui: false,
            torrents_dir: String::new(),
            torrent_addr: String::new(),
            pub_ipv4: String::new(),
            pub_ipv6: String::new(),
            search_wa: false,
            max_size: String::new(),
            tg_token: String::new(),
            fuse_path: String::new(),
            webdav: false,
            proxy_url: String::new(),
            proxy_mode: String::new(),
            force_https: false,
            http_media: false,
            https_only: false,
        }
    }
}

impl ExecArgs {
    /// Reports whether the plain HTTP port (`--port`) should be opened.
    /// Matches Go `settings.HTTPEnabled()`.
    pub fn http_enabled(&self) -> bool {
        !self.ssl || !self.https_only
    }

    /// Reports whether media URLs (`/stream`, `/play`, playlists) are served on plain HTTP.
    /// Matches Go `settings.PlainHTTPServesMedia()`.
    pub fn plain_http_serves_media(&self) -> bool {
        if !self.http_enabled() {
            return false;
        }
        if !self.ssl || !self.force_https {
            return true;
        }
        self.http_media
    }

    /// Base URL for TorrServer's requests to itself (`ffprobe`, GStreamer).
    /// Matches Go `settings.LoopbackBaseURL()`.
    pub fn loopback_base_url(&self, internal_port: &str, port: &str, ssl_port: &str) -> String {
        if !internal_port.is_empty() {
            return format!("http://127.0.0.1:{internal_port}");
        }
        if self.plain_http_serves_media() {
            format!("http://127.0.0.1:{port}")
        } else {
            format!("https://127.0.0.1:{ssl_port}")
        }
    }

    /// Validates mutually dependent HTTPS/media flags and proxy mode.
    pub fn validate(&mut self) -> Result<(), String> {
        if !self.proxy_url.is_empty() && self.proxy_mode.is_empty() {
            self.proxy_mode = "tracker".to_string();
        }
        if !self.proxy_mode.is_empty()
            && !matches!(self.proxy_mode.as_str(), "tracker" | "peers" | "full")
        {
            tracing::warn!("Invalid proxy mode '{}', using default 'tracker'", self.proxy_mode);
            self.proxy_mode = "tracker".to_string();
        }
        if self.force_https && !self.ssl {
            return Err("Error: --force-https requires --ssl".to_string());
        }
        if self.https_only && !self.ssl {
            return Err("Error: --https-only requires --ssl".to_string());
        }
        if self.https_only && self.http_media {
            return Err(
                "Error: --https-only and --http-media can't be combined (--https-only doesn't open the HTTP port)"
                    .to_string(),
            );
        }
        if self.http_media && !self.force_https {
            return Err(
                "Error: --http-media requires --force-https (without it, media is already served over HTTP)"
                    .to_string(),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_mode_matrix() {
        let mut args = ExecArgs::default();
        assert!(args.http_enabled());
        assert!(args.plain_http_serves_media());
        assert_eq!(
            args.loopback_base_url("", "8090", "8091"),
            "http://127.0.0.1:8090"
        );
        assert_eq!(
            args.loopback_base_url("12345", "8090", "8091"),
            "http://127.0.0.1:12345"
        );

        args.ssl = true;
        args.force_https = true;
        assert!(args.http_enabled());
        assert!(!args.plain_http_serves_media());
        assert_eq!(
            args.loopback_base_url("", "8090", "8091"),
            "https://127.0.0.1:8091"
        );

        args.http_media = true;
        assert!(args.http_enabled());
        assert!(args.plain_http_serves_media());

        args.https_only = true;
        args.http_media = false;
        assert!(!args.http_enabled());
        assert!(!args.plain_http_serves_media());
    }

    #[test]
    fn validate_flags() {
        let mut args = ExecArgs {
            force_https: true,
            ..Default::default()
        };
        assert!(args.validate().is_err());

        let mut args = ExecArgs {
            https_only: true,
            ..Default::default()
        };
        assert!(args.validate().is_err());

        let mut args = ExecArgs {
            ssl: true,
            https_only: true,
            http_media: true,
            ..Default::default()
        };
        assert!(args.validate().is_err());

        let mut args = ExecArgs {
            ssl: true,
            http_media: true,
            ..Default::default()
        };
        assert!(args.validate().is_err());

        let mut args = ExecArgs {
            proxy_url: "http://127.0.0.1:1080".to_string(),
            ..Default::default()
        };
        assert!(args.validate().is_ok());
        assert_eq!(args.proxy_mode, "tracker");

        let mut args = ExecArgs {
            proxy_mode: "bogus".to_string(),
            ..Default::default()
        };
        assert!(args.validate().is_ok());
        assert_eq!(args.proxy_mode, "tracker");
    }
}
