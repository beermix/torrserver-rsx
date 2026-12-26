//! WAF, SSL cert generation/management, `splitTLS`, and HTTPS redirect tests.

use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tower::ServiceExt as _;

use tors_web::sslcerts::{
    self, ensure_cert, generate_self_signed_cert, generate_self_signed_cert_with_validity, inspect,
    is_generated, make_cert_key_files, merge_ips, remove_uploaded, save_uploaded, CertLoader,
    SOURCE_NONE, SOURCE_SELF_SIGNED, SOURCE_UPLOADED, SOURCE_USER,
};
use tors_web::tls_server::{
    build_https_redirect_target, build_rustls_config, is_media_path, run_split_tls_listener,
    TlsErrorThrottle,
};
use tors_web::waf::{
    blocked_by_headers, blocked_referers_from_config, host_from_header, host_matches_blocked,
    is_blocked_referer, normalize_referer_rule, parse_client_ip, parse_line, scan_buf,
    scan_referer_buf_validated, ListsUpdate, WafStore, DEFAULT_BLOCKED_REFERERS,
};
use tors_web::{build_router, AppState, InMemoryBackend, ServerConfig, VERSION};

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let mut rnd = [0u8; 6];
        let _ = getrandom::fill(&mut rnd);
        let p = std::env::temp_dir().join(format!("{prefix}_{}", hex::encode(rnd)));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// --- WAF Tests ---

#[test]
fn test_waf_parse_line() {
    let cases: &[(&str, bool, bool, &str, &str, &str)] = &[
        ("", false, false, "", "", ""),
        ("# comment", false, false, "", "", ""),
        ("127.0.0.1", true, false, "127.0.0.1", "127.0.0.1", ""),
        ("127.0.0.0-127.0.0.255", true, false, "127.0.0.0", "127.0.0.255", ""),
        ("local:127.0.0.1", true, false, "127.0.0.1", "127.0.0.1", "local"),
        ("local:127.0.0.0-127.0.0.255", true, false, "127.0.0.0", "127.0.0.255", "local"),
        ("10.0.0.0/8", true, false, "10.0.0.0", "10.255.255.255", ""),
        ("lan:10.0.0.0/8", true, false, "10.0.0.0", "10.255.255.255", "lan"),
        ("2001:db8::1", true, false, "2001:db8::1", "2001:db8::1", ""),
        ("local:2001:db8::1", true, false, "2001:db8::1", "2001:db8::1", "local"),
        ("2001:db8::1-2001:db8::ff", true, false, "2001:db8::1", "2001:db8::ff", ""),
        ("2001:db8::/32", true, false, "2001:db8::", "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff", ""),
        ("not-an-ip", false, true, "", "", ""),
        ("bad:not-an-ip", false, true, "", "", ""),
    ];

    for &(line, want_ok, want_err, wf, wl, wd) in cases {
        let res = parse_line(line);
        if want_err {
            assert!(res.is_err(), "expected err for {line:?}");
            continue;
        }
        let opt = res.unwrap();
        assert_eq!(opt.is_some(), want_ok, "line={line:?}");
        if let Some(r) = opt {
            assert_eq!(r.first.to_string(), wf, "first mismatch for {line:?}");
            assert_eq!(r.last.to_string(), wl, "last mismatch for {line:?}");
            assert_eq!(r.description, wd, "desc mismatch for {line:?}");
        }
    }
}

#[test]
fn test_waf_scan_buf_and_client_ip() {
    let (list, warns) = scan_buf("# comment\n127.0.0.1\nbad-line\n10.0.0.1\n");
    assert_eq!(list.num_ranges(), 2);
    assert_eq!(warns.len(), 1);
    assert!(list.lookup("127.0.0.1".parse().unwrap()).is_some());
    assert!(list.lookup("10.0.0.1".parse().unwrap()).is_some());

    assert_eq!(parse_client_ip("[2001:db8::1]:12345").unwrap().to_string(), "2001:db8::1");
    assert_eq!(parse_client_ip("[2001:db8::2]").unwrap().to_string(), "2001:db8::2");
    assert_eq!(parse_client_ip("[fe80::1%eth0]:12345").unwrap().to_string(), "fe80::1");
}

#[test]
fn test_waf_referer_idn_and_ipv6() {
    let blocked = vec!["bylampa.online".to_string(), "example.com".to_string()];
    assert!(host_matches_blocked("bylampa.online", &blocked));
    assert!(host_matches_blocked("zerkalo.bylampa.online", &blocked));
    assert!(!host_matches_blocked("notbylampa.online", &blocked));
    assert!(!host_matches_blocked("bylampa.online.evil.com", &blocked));

    assert_eq!(
        is_blocked_referer("https://zerkalo.bylampa.online/player", "", &blocked).as_deref(),
        Some("zerkalo.bylampa.online")
    );
    assert!(is_blocked_referer("", "https://bylampa.online", &blocked).is_some());
    assert!(is_blocked_referer("", "", &blocked).is_none());

    // IDN punycode
    let idn_blocked = blocked_referers_from_config("пример.рф\n");
    assert!(is_blocked_referer("http://xn--e1afmkfd.xn--p1ai/", "", &idn_blocked).is_some());
    assert!(is_blocked_referer("", "http://пример.рф", &idn_blocked).is_some());

    // IPv6 normalization
    let v6_blocked = blocked_referers_from_config("2001:0db8::0001\n");
    assert!(is_blocked_referer("http://[2001:db8::1]/", "", &v6_blocked).is_some());
    assert!(is_blocked_referer("", "http://[2001:DB8:0:0:0:0:0:1]:8090", &v6_blocked).is_some());

    assert_eq!(host_from_header("https://Example.COM.:443/path"), "example.com");

    for (inp, want) in [
        ("Example.COM.", Some("example.com")),
        ("example.com:443", Some("example.com")),
        ("https://Example.COM/", Some("example.com")),
        ("http://example.com:8080", Some("example.com")),
        ("127.0.0.1", Some("127.0.0.1")),
        ("[2001:db8::1]:443", Some("2001:db8::1")),
        ("https://example.com/path", None),
        ("ftp://example.com", None),
        ("*.example.com", None),
        ("example.com/path", None),
        ("-bad.example", None),
        ("bad_.example", None),
    ] {
        assert_eq!(normalize_referer_rule(inp).as_deref(), want, "input={inp:?}");
    }

    let (hosts, warns) = scan_referer_buf_validated("example.com\n*.bad.example\nhttps://good.example/\n");
    assert_eq!(hosts, vec!["example.com", "good.example"]);
    assert_eq!(warns.len(), 1);
    assert_eq!(warns[0].line, 2);
}

#[tokio::test]
async fn test_waf_middleware_enforcement_and_lampa_origin() {
    let dir = TempDir::new("waf_mw");
    let cfg = ServerConfig {
        path: dir.0.clone(),
        ..Default::default()
    };
    let backend = Arc::new(InMemoryBackend::new(&dir.0));
    let state = AppState::new(cfg, backend);
    state
        .waf
        .update(ListsUpdate {
            whitelist: "127.0.0.1".into(),
            blacklist: String::new(),
            referers: String::new(),
        })
        .unwrap();
    let app = build_router(state.clone());

    // Whitelisted IP still blocked by built-in referer
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo")
                .header("x-test-remote-addr", "127.0.0.1:9999")
                .header("referer", format!("https://{}/embed", DEFAULT_BLOCKED_REFERERS[0]))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
    let body = r.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"Banned");

    // X-Lampa-Origin cannot be bypassed with spoofed referer
    let mut hdrs = axum::http::HeaderMap::new();
    hdrs.insert("referer", "http://127.0.0.1/".parse().unwrap());
    hdrs.insert("x-lampa-origin", "http://lampa.click/".parse().unwrap());
    assert!(blocked_by_headers(&hdrs, &["lampa.click".to_string()]).is_some());

    // Hot reload blacklist overrides whitelist
    state
        .waf
        .update(ListsUpdate {
            whitelist: "127.0.0.1".into(),
            blacklist: "127.0.0.1".into(),
            referers: String::new(),
        })
        .unwrap();
    let r = app
        .oneshot(
            Request::builder()
                .uri("/echo")
                .header("x-test-remote-addr", "127.0.0.1:9999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
}

#[test]
fn test_waf_malformed_settings_json_fails_soft() {
    let dir = TempDir::new("waf_bad");
    std::fs::write(dir.0.join("settings.json"), r#"{"waf":"#).unwrap();
    let store = WafStore::new(dir.0.clone());
    let snap = store.snapshot();
    assert_eq!(snap.referers.len(), DEFAULT_BLOCKED_REFERERS.len());
    assert_eq!(snap.warnings.len(), 1);
    assert_eq!(snap.warnings[0].list, "storage");
    assert_eq!(snap.warnings[0].code, "read_failed");
}

// --- SSL Certs Tests ---

#[test]
fn test_ssl_ensure_cert_generate_renew_and_upload() {
    let dir = TempDir::new("ssl");
    assert_eq!(inspect(&dir.0, "", "").source, SOURCE_NONE);

    let (cert, key, changed) = ensure_cert(&dir.0, "", "", &["192.168.1.10".into()]).unwrap();
    assert!(changed);
    assert!(is_generated(&dir.0, &cert, &key));
    let info = inspect(&dir.0, &cert, &key);
    assert_eq!(info.source, SOURCE_SELF_SIGNED);
    assert!(info.error.is_empty(), "err={}", info.error);
    assert!(info.ips.contains(&"192.168.1.10".to_string()));
    assert!(info.ips.contains(&"127.0.0.1".to_string()));
    assert!(info.dns_names.contains(&"localhost".to_string()));

    // Missing IP triggers renewal while keeping previous stable IP
    let (_, _, _) = ensure_cert(&dir.0, &cert, &key, &["192.168.7.7".into()]).unwrap();
    let info2 = inspect(&dir.0, &cert, &key);
    assert!(info2.ips.contains(&"192.168.7.7".to_string()));
    assert!(info2.ips.contains(&"192.168.1.10".to_string()));

    // Rotating global IPv6 does not trigger renewal
    let cert_before = std::fs::read(&cert).unwrap();
    let (_, _, _) = ensure_cert(
        &dir.0,
        &cert,
        &key,
        &["192.168.7.7".into(), "2001:db8::2222".into()],
    )
    .unwrap();
    assert_eq!(std::fs::read(&cert).unwrap(), cert_before);

    // Near-expiry cert regenerates
    let (_, _) = make_cert_key_files(&dir.0, &[]).unwrap();
    std::fs::remove_file(&cert).unwrap();
    std::fs::remove_file(&key).unwrap();
    let (short_c, short_k) =
        sslcerts::make_cert_key_files_with_validity(&dir.0, &[], Duration::from_secs(24 * 3600))
            .unwrap();
    let (_, _, _) = ensure_cert(&dir.0, &short_c, &short_k, &[]).unwrap();
    let renewed = inspect(&dir.0, &short_c, &short_k);
    assert!(renewed.error.is_empty());

    // Upload valid pair, reject bad/mismatched/encrypted
    let (c1, k1) = generate_self_signed_cert(&[]).unwrap();
    let (_c2, k2) = generate_self_signed_cert(&[]).unwrap();
    assert!(save_uploaded(&dir.0, &[], &k1).is_err());
    assert!(save_uploaded(&dir.0, &c1, &k2).is_err());
    assert!(save_uploaded(&dir.0, &c1, b"garbage").is_err());
    assert!(save_uploaded(
        &dir.0,
        &c1,
        b"-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\n\nAAAA\n-----END RSA PRIVATE KEY-----\n"
    )
    .is_err());

    let (uc, uk) = save_uploaded(&dir.0, &c1, &k1).unwrap();
    assert_eq!(inspect(&dir.0, &uc, &uk).source, SOURCE_UPLOADED);
    assert_eq!(inspect(&dir.0, "/nonexistent/c.pem", "/nonexistent/k.pem").source, SOURCE_USER);
    remove_uploaded(&dir.0).unwrap();
    assert!(!std::path::Path::new(&uc).exists());

    // Expired cert rejected
    let (exp_c, exp_k) =
        generate_self_signed_cert_with_validity(&[], Duration::from_secs(1800)).unwrap();
    assert!(sslcerts::validate_pem_pair(&exp_c, &exp_k).is_err());
}

#[test]
fn test_merge_ips_bounded() {
    let old: Vec<IpAddr> = (1..=48)
        .map(|i| format!("10.0.0.{i}").parse().unwrap())
        .collect();
    let got = merge_ips(&old, &["192.168.0.1".into()]);
    assert_eq!(got.len(), 17);
    assert_eq!(got[1], "10.0.0.1");
}

#[test]
fn test_cert_loader_reload_and_keep_previous() {
    let dir = TempDir::new("loader");
    let (cert, key) = make_cert_key_files(&dir.0, &[]).unwrap();
    let c_clone = cert.clone();
    let k_clone = key.clone();
    let loader = CertLoader::new(move || (c_clone.clone(), k_clone.clone())).unwrap();
    let first = loader.current_cert();

    // Corrupt cert file: loader must keep serving previous cert
    std::fs::write(&cert, b"garbage").unwrap();
    loader.force_reload();
    let after_bad = loader.current_cert();
    assert_eq!(first.cert[0].as_ref(), after_bad.cert[0].as_ref());
}

// --- HTTPS Redirect & splitTLS Tests ---

#[test]
fn test_build_https_redirect_target_and_media_paths() {
    for (ssl_port, host, target, want) in [
        ("8091", "192.168.1.2:8090", "/web/?a=1", "https://192.168.1.2:8091/web/?a=1"),
        ("8091", "example.local", "/", "https://example.local:8091/"),
        ("443", "example.com:80", "/x", "https://example.com/x"),
        ("8091", "[::1]:8090", "/", "https://[::1]:8091/"),
        ("8091", "[::1]", "/", "https://[::1]:8091/"),
        ("443", "[fe80::1]:80", "/", "https://[fe80::1]/"),
        ("8091", "h:8090", "/stream/a%20b%2Fc.mkv", "https://h:8091/stream/a%20b%2Fc.mkv"),
    ] {
        assert_eq!(build_https_redirect_target(host, target, ssl_port), want);
    }

    for (path, want) in [
        ("/play/abc/1", true),
        ("/stream/Movie.mkv", true),
        ("/stream", true),
        ("/playlist", true),
        ("/playlistall/all.m3u", true),
        ("/", false),
        ("/settings", false),
        ("/streamx", false),
        ("/playlistfoo", false),
        ("/gst/abc/master.m3u8", true),
        ("/gst/abc/seg/00001.m4s", true),
        ("/gst/settings", false),
        ("/gst/remove", false),
        ("/gst/echo", false),
        ("/gst//master.m3u8", false),
    ] {
        assert_eq!(is_media_path(path), want, "path={path}");
    }
}

#[test]
fn test_tls_error_throttle() {
    let thr = TlsErrorThrottle::new();
    let m1 = thr.should_log("192.168.0.10", "unknown certificate").unwrap();
    assert!(m1.contains("--sslcert"));
    assert!(thr.should_log("192.168.0.10", "unknown certificate").is_none());
    assert!(thr.should_log("fe80::1", "EOF").is_some());
    thr.expire_host("192.168.0.10");
    assert!(thr.should_log("192.168.0.10", "unknown certificate").is_some());
}

#[tokio::test]
async fn test_split_tls_serves_https_and_redirects_plain_http() {
    let _ = rustls_rustcrypto::provider().install_default();
    let dir = TempDir::new("splittls");
    let (cert, key) = make_cert_key_files(&dir.0, &["127.0.0.1".into()]).unwrap();
    let loader = Arc::new(CertLoader::new(move || (cert.clone(), key.clone())).unwrap());
    let tls_cfg = build_rustls_config(loader).unwrap();

    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = ln.local_addr().unwrap().port();
    let ssl_port = port.to_string();

    let cfg = ServerConfig {
        path: dir.0.clone(),
        ssl: true,
        ssl_port: ssl_port.clone(),
        ..Default::default()
    };
    let backend = Arc::new(InMemoryBackend::new(&dir.0));
    let state = AppState::new(cfg, backend);
    let router = build_router(state);
    let throttle = Arc::new(TlsErrorThrottle::new());
    let (tx, rx) = watch::channel(false);

    let srv = tokio::spawn(run_split_tls_listener(ln, router, tls_cfg, ssl_port, throttle, rx));

    // Silent client must not block others
    let _silent = TcpStream::connect(format!("127.0.0.1:{port}")).await.unwrap();

    // 1. Plain HTTP on HTTPS port -> 307 redirect
    let mut plain = TcpStream::connect(format!("127.0.0.1:{port}")).await.unwrap();
    plain
        .write_all(
            format!(
                "GET /stream/My%20Movie.mkv?link=abc&play HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut plain_resp = String::new();
    plain.read_to_string(&mut plain_resp).await.unwrap();
    assert!(plain_resp.starts_with("HTTP/1.1 307"), "resp={plain_resp}");
    assert!(
        plain_resp.to_ascii_lowercase().contains(&format!(
            "location: https://127.0.0.1:{port}/stream/my%20movie.mkv?link=abc&play"
        )),
        "resp={plain_resp}"
    );

    // 2. TLS connection -> 200 MatriX.153-rs
    #[derive(Debug)]
    struct NoVerify;
    impl rustls::client::danger::ServerCertVerifier for NoVerify {
        fn verify_server_cert(
            &self,
            _: &rustls_pki_types::CertificateDer<'_>,
            _: &[rustls_pki_types::CertificateDer<'_>],
            _: &rustls_pki_types::ServerName<'_>,
            _: &[u8],
            _: rustls_pki_types::UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }
        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &rustls_pki_types::CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &rustls_pki_types::CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            vec![
                rustls::SignatureScheme::ED25519,
                rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                rustls::SignatureScheme::RSA_PSS_SHA256,
                rustls::SignatureScheme::RSA_PKCS1_SHA256,
            ]
        }
    }

    let client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls_rustcrypto::provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .dangerous()
    .with_custom_certificate_verifier(Arc::new(NoVerify))
    .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
    let tcp = TcpStream::connect(format!("127.0.0.1:{port}")).await.unwrap();
    let domain = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls_stream = connector.connect(domain, tcp).await.unwrap();
    tls_stream
        .write_all(
            format!("GET /echo HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut tls_resp = String::new();
    let _ = tls_stream.read_to_string(&mut tls_resp).await;
    assert!(tls_resp.starts_with("HTTP/1.1 200"), "tls_resp={tls_resp}");
    assert!(tls_resp.ends_with(VERSION), "tls_resp={tls_resp}");

    let _ = tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), srv).await;
}
