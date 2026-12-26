//! UPnP/DLNA MediaServer matching TorrServer `server/dlna/{dlna,list,utils}.go`.
//!
//! Includes:
//! - Decoupled [`DlnaBackend`] trait so `tors-web` wires it to `tors-bt` + `tors-disc`
//! - ContentDirectory list builder respecting virtual disc `FileStat`s
//! - Device description XML, ContentDirectory SCPD XML, and SOAP handlers
//!   (`Browse`, `GetSortCapabilities`, `GetSearchCapabilities`, `GetSystemUpdateID`)
//! - SSDP multicast advertiser / `M-SEARCH` responder over `239.255.255.250:1900`

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use quick_xml::escape::escape as xml_escape;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::watch;

pub const SSDP_MULTICAST_ADDR: Ipv4Addr = Ipv4Addr::new(239, 255, 255, 250);
pub const SSDP_PORT: u16 = 1900;
pub const DLNA_DEFAULT_PORT: u16 = 9080;

const PATH_ESCAPE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'/')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'\\')
    .add(b'^')
    .add(b'|')
    .add(b'[')
    .add(b']')
    .add(b'+');

/// Minimal torrent entry surfaced to DLNA.
#[derive(Debug, Clone)]
pub struct DlnaTorrent {
    pub hash: String,
    pub title: String,
    pub name: String,
    pub category: String,
    pub poster: String,
    pub timestamp: i64,
    pub loaded: bool,
}

/// File entry surfaced to DLNA (supports both raw torrent files and virtual disc entries).
#[derive(Debug, Clone)]
pub struct DlnaFileStat {
    pub id: i32,
    pub path: String,
    pub length: i64,
}

/// Decoupled backend trait implemented by `tors-web` (or tests).
pub trait DlnaBackend: Send + Sync + 'static {
    fn list_torrents(&self) -> Vec<DlnaTorrent>;
    fn get_torrent_files(&self, hash: &str) -> Option<Vec<DlnaFileStat>>;
    fn load_torrent_files(&self, hash: &str) -> Option<Vec<DlnaFileStat>> {
        self.get_torrent_files(hash)
    }
}

/// Configuration for the DLNA MediaServer.
#[derive(Debug, Clone)]
pub struct DlnaConfig {
    pub friendly_name: String,
    pub udn: String,
    pub http_port: String,
    pub ssl_port: String,
    pub ssl_enabled: bool,
    pub force_https: bool,
    pub https_only: bool,
    pub http_media: bool,
    pub enable_debug: bool,
    pub notify_interval: Duration,
}

impl Default for DlnaConfig {
    fn default() -> Self {
        Self {
            friendly_name: "TorrServer".to_string(),
            udn: format!("uuid:{}", uuid::Uuid::new_v4()),
            http_port: "8090".to_string(),
            ssl_port: "8091".to_string(),
            ssl_enabled: false,
            force_https: false,
            https_only: false,
            http_media: false,
            enable_debug: false,
            notify_interval: Duration::from_secs(30),
        }
    }
}

impl DlnaConfig {
    /// Mirrors Go `settings.PlainHTTPServesMedia()`.
    pub fn plain_http_serves_media(&self) -> bool {
        if !self.ssl_enabled {
            return true;
        }
        if self.https_only {
            return false;
        }
        if self.force_https && !self.http_media {
            return false;
        }
        true
    }
}

/// A DIDL-Lite object (either a container or a media item).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DidlEntry {
    Container(DidlContainer),
    Item(DidlItem),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DidlContainer {
    pub id: String,
    pub parent_id: String,
    pub restricted: bool,
    pub searchable: bool,
    pub child_count: usize,
    pub title: String,
    pub class: String,
    pub icon: String,
    pub album_art_uri: String,
    pub date: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DidlItem {
    pub id: String,
    pub parent_id: String,
    pub restricted: bool,
    pub title: String,
    pub class: String,
    pub date: String,
    pub res_url: String,
    pub protocol_info: String,
    pub size: u64,
}

/// Reports whether the path's base segment is a 40-char hex infohash.
pub fn is_hash_path(path: &str) -> bool {
    let base = posix_base(path);
    base.len() == 40 && base.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn normalize_category(c: &str) -> String {
    let trimmed = c.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        "uncategorized".to_string()
    } else {
        trimmed
    }
}

pub fn category_title(c: &str) -> String {
    match c {
        "movie" => "Movies".to_string(),
        "tv" => "TV Shows".to_string(),
        "music" => "Music".to_string(),
        "other" => "Other".to_string(),
        "uncategorized" => "Uncategorized".to_string(),
        other => other.to_string(),
    }
}

/// Builds the playback URL for a DLNA item, mirroring Go `dlna.getLink`.
pub fn get_link(cfg: &DlnaConfig, host: &str, path: &str) -> String {
    let mut base = if host.starts_with("http://") || host.starts_with("https://") {
        host.to_string()
    } else {
        format!("http://{host}")
    };
    if let Some(pos) = base.rfind(':')
        && pos > 7
    {
        base.truncate(pos);
    }
    if !cfg.plain_http_serves_media() {
        let bare = base
            .strip_prefix("http://")
            .or_else(|| base.strip_prefix("https://"))
            .unwrap_or(&base);
        format!("https://{bare}:{}/{}", cfg.ssl_port, path.trim_start_matches('/'))
    } else {
        format!("{base}:{}/{}", cfg.http_port, path.trim_start_matches('/'))
    }
}

/// DLNA-compatible MIME classification mirroring `server/mimetype/mimetype.go`.
/// Returns `(mime, kind)` where `kind` is `"video"`, `"audio"`, or `"image"`.
pub fn dlna_media_mime(file_path: &str) -> Option<(&'static str, &'static str)> {
    let base = posix_base(file_path);
    let base = base.strip_suffix(".part").unwrap_or(base);
    let ext = match base.rfind('.') {
        Some(dot) if dot + 1 < base.len() => base[dot + 1..].to_ascii_lowercase(),
        _ => return None,
    };
    match ext.as_str() {
        // Video (DLNA-compat remaps mp2t -> video/mpeg and avi -> video/avi)
        "ts" | "m2ts" | "mts" | "mpeg" | "mpg" | "mpe" => Some(("video/mpeg", "video")),
        "avi" => Some(("video/avi", "video")),
        "mkv" | "mpv" => Some(("video/x-matroska", "video")),
        "mp4" | "m4v" => Some(("video/mp4", "video")),
        "webm" => Some(("video/webm", "video")),
        "vob" => Some(("video/x-ms-vob", "video")),
        "mov" | "qt" => Some(("video/x-quicktime", "video")),
        "ogv" => Some(("video/ogg", "video")),
        "dv" | "dif" => Some(("video/dv", "video")),
        "fli" => Some(("video/fli", "video")),
        "rmvb" => Some(("application/vnd.rn-realmedia-vbr", "video")),
        // Audio
        "mp3" | "mpga" | "mpega" | "mp2" | "m4a" => Some(("audio/mpeg", "audio")),
        "aac" => Some(("audio/x-aac", "audio")),
        "flac" => Some(("audio/flac", "audio")),
        "ogg" | "oga" | "spx" => Some(("audio/ogg", "audio")),
        "opus" => Some(("audio/opus", "audio")),
        "weba" => Some(("audio/weba", "audio")),
        "wav" => Some(("audio/x-wav", "audio")),
        "ape" => Some(("audio/x-ape", "audio")),
        "dsd" | "dsf" | "dff" => Some(("audio/dsd", "audio")),
        // Image
        "jpg" | "jpeg" => Some(("image/jpeg", "image")),
        "png" => Some(("image/png", "image")),
        "gif" => Some(("image/gif", "image")),
        "bmp" => Some(("image/bmp", "image")),
        "tif" | "tiff" => Some(("image/tiff", "image")),
        _ => None,
    }
}

fn path_escape(s: &str) -> String {
    utf8_percent_encode(s, PATH_ESCAPE_SET).to_string()
}

fn path_unescape(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}

fn posix_base(p: &str) -> &str {
    let trimmed = p.trim_end_matches('/');
    match trimmed.rfind(['/', '\\']) {
        Some(idx) => &trimmed[idx + 1..],
        None => trimmed,
    }
}

fn posix_dir(p: &str) -> &str {
    let trimmed = p.trim_end_matches('/');
    match trimmed.rfind(['/', '\\']) {
        Some(0) => "/",
        Some(idx) => &trimmed[..idx],
        None => ".",
    }
}

fn fmt_unix(ts: i64) -> String {
    DateTime::<Utc>::from_timestamp(ts, 0)
        .unwrap_or_else(Utc::now)
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

fn fmt_now() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// ContentDirectory BrowseDirectChildren dispatcher matching Go `dlna.onBrowse`.
pub fn browse_direct_children(
    backend: &dyn DlnaBackend,
    cfg: &DlnaConfig,
    object_id: &str,
    host: &str,
) -> Vec<DidlEntry> {
    let path = decode_object_id(object_id);
    if path == "/" {
        get_root(backend)
    } else if path == "/TR" {
        get_torrent_categories(backend)
    } else if path.starts_with("/TR/") {
        get_torrents_by_category(backend, &path)
    } else if is_hash_path(&path) {
        get_torrent(backend, cfg, &path, host)
    } else if posix_base(&path) == "LD" {
        load_torrent(backend, cfg, &path, host)
    } else {
        Vec::new()
    }
}

/// ContentDirectory BrowseMetadata dispatcher matching Go `dlna.onBrowseMeta`.
pub fn browse_metadata(
    backend: &dyn DlnaBackend,
    object_id: &str,
) -> Option<DidlEntry> {
    let path = decode_object_id(object_id);
    if path == "/" {
        Some(DidlEntry::Container(DidlContainer {
            id: "0".into(),
            parent_id: "-1".into(),
            restricted: true,
            searchable: true,
            child_count: 1,
            title: "TorrServer".into(),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        }))
    } else if let Some(rest) = path.strip_prefix("/TR/") {
        let cat = normalize_category(&path_unescape(rest));
        let count = backend
            .list_torrents()
            .into_iter()
            .filter(|t| normalize_category(&t.category) == cat)
            .count();
        Some(DidlEntry::Container(DidlContainer {
            id: path_escape(&path),
            parent_id: "%2FTR".into(),
            restricted: true,
            searchable: true,
            child_count: count,
            title: category_title(&cat),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        }))
    } else if posix_base(&path) == "TR" {
        Some(DidlEntry::Container(DidlContainer {
            id: "%2FTR".into(),
            parent_id: "0".into(),
            restricted: true,
            searchable: true,
            child_count: backend.list_torrents().len(),
            title: "Torrents".into(),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        }))
    } else if is_hash_path(&path) {
        let tor = backend
            .list_torrents()
            .into_iter()
            .find(|t| path.contains(&t.hash))?;
        Some(DidlEntry::Container(DidlContainer {
            id: format!("%2F{}", tor.hash),
            parent_id: "%2FTR".into(),
            restricted: true,
            searchable: false,
            child_count: 1,
            title: tor.title,
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_unix(tor.timestamp),
        }))
    } else if posix_base(&path) == "LD" {
        let parent = path_escape(posix_dir(&path));
        Some(DidlEntry::Container(DidlContainer {
            id: format!("{parent}%2FLD"),
            parent_id: parent,
            restricted: true,
            searchable: true,
            child_count: 1,
            title: "Load Torrents".into(),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        }))
    } else {
        Some(DidlEntry::Container(DidlContainer {
            id: path_escape(&path),
            parent_id: path_escape(posix_dir(&path)),
            restricted: true,
            searchable: true,
            child_count: 1,
            title: posix_base(&path).into(),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        }))
    }
}

fn decode_object_id(object_id: &str) -> String {
    if object_id.is_empty() || object_id == "0" || object_id == "/" {
        "/".to_string()
    } else {
        let dec = path_unescape(object_id);
        if dec.starts_with('/') {
            dec
        } else {
            format!("/{dec}")
        }
    }
}

pub fn get_root(backend: &dyn DlnaBackend) -> Vec<DidlEntry> {
    vec![DidlEntry::Container(DidlContainer {
        id: "%2FTR".into(),
        parent_id: "0".into(),
        restricted: true,
        searchable: false,
        child_count: backend.list_torrents().len(),
        title: "Torrents".into(),
        class: "object.container.storageFolder".into(),
        icon: String::new(),
        album_art_uri: String::new(),
        date: fmt_now(),
    })]
}

pub fn get_torrent_categories(backend: &dyn DlnaBackend) -> Vec<DidlEntry> {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for t in backend.list_torrents() {
        *counts.entry(normalize_category(&t.category)).or_insert(0) += 1;
    }

    if counts.is_empty() {
        return vec![DidlEntry::Container(DidlContainer {
            id: "%2FNT".into(),
            parent_id: "%2FTR".into(),
            restricted: true,
            searchable: false,
            child_count: 0,
            title: "No Torrents".into(),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        })];
    }

    let known = ["movie", "tv", "music", "other", "uncategorized"];
    let mut order: Vec<String> = Vec::with_capacity(counts.len());
    for k in known {
        if counts.contains_key(k) {
            order.push(k.to_string());
        }
    }
    for k in counts.keys() {
        if !known.contains(&k.as_str()) {
            order.push(k.clone());
        }
    }

    order
        .into_iter()
        .map(|cat| {
            let child_count = counts.get(&cat).copied().unwrap_or(0);
            DidlEntry::Container(DidlContainer {
                id: path_escape(&format!("/TR/{cat}")),
                parent_id: "%2FTR".into(),
                restricted: true,
                searchable: false,
                child_count,
                title: category_title(&cat),
                class: "object.container.storageFolder".into(),
                icon: String::new(),
                album_art_uri: String::new(),
                date: fmt_now(),
            })
        })
        .collect()
}

pub fn get_torrents_by_category(backend: &dyn DlnaBackend, path: &str) -> Vec<DidlEntry> {
    let cat = normalize_category(&path_unescape(path.strip_prefix("/TR/").unwrap_or(path)));
    let parent_id = path_escape(&format!("/TR/{cat}"));

    let mut filtered: Vec<DlnaTorrent> = backend
        .list_torrents()
        .into_iter()
        .filter(|t| normalize_category(&t.category) == cat)
        .collect();
    filtered.sort_by(|a, b| a.title.cmp(&b.title));

    if filtered.is_empty() {
        return vec![DidlEntry::Container(DidlContainer {
            id: "%2FNT".into(),
            parent_id,
            restricted: true,
            searchable: false,
            child_count: 0,
            title: "Empty".into(),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        })];
    }

    filtered
        .into_iter()
        .map(|t| {
            DidlEntry::Container(DidlContainer {
                id: format!("%2F{}", t.hash),
                parent_id: parent_id.clone(),
                restricted: true,
                searchable: false,
                child_count: 1,
                title: t.title.replace('/', "|"),
                class: "object.container.storageFolder".into(),
                icon: t.poster.clone(),
                album_art_uri: t.poster,
                date: fmt_unix(t.timestamp),
            })
        })
        .collect()
}

fn get_torrent(backend: &dyn DlnaBackend, cfg: &DlnaConfig, path: &str, host: &str) -> Vec<DidlEntry> {
    let Some(tor) = backend
        .list_torrents()
        .into_iter()
        .find(|t| path.contains(&t.hash))
    else {
        return Vec::new();
    };

    let parent = format!("%2F{}", tor.hash);
    if !tor.loaded && backend.get_torrent_files(&tor.hash).is_none() {
        return vec![DidlEntry::Container(DidlContainer {
            id: format!("{parent}%2FLD"),
            parent_id: parent,
            restricted: true,
            searchable: false,
            child_count: 1,
            title: "Load Torrent".into(),
            class: "object.container.storageFolder".into(),
            icon: String::new(),
            album_art_uri: String::new(),
            date: fmt_now(),
        })];
    }

    load_torrent_items(backend, cfg, &tor, host)
}

fn load_torrent(backend: &dyn DlnaBackend, cfg: &DlnaConfig, path: &str, host: &str) -> Vec<DidlEntry> {
    let mut hash = posix_base(posix_dir(path));
    if hash.is_empty() || hash == "/" || hash == "\\" {
        hash = posix_base(path);
    }
    if hash.len() != 40 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Vec::new();
    }
    let Some(tor) = backend
        .list_torrents()
        .into_iter()
        .find(|t| t.hash.eq_ignore_ascii_case(hash))
    else {
        return Vec::new();
    };
    load_torrent_items(backend, cfg, &tor, host)
}

fn load_torrent_items(
    backend: &dyn DlnaBackend,
    cfg: &DlnaConfig,
    tor: &DlnaTorrent,
    host: &str,
) -> Vec<DidlEntry> {
    let Some(files) = backend.load_torrent_files(&tor.hash) else {
        return Vec::new();
    };
    let parent = format!("%2F{}", tor.hash);
    let prefix = format!("{}/", posix_base(&tor.name));

    files
        .into_iter()
        .filter_map(|f| {
            let (mime, kind) = dlna_media_mime(&f.path)?;
            let normalized = f.path.replace('\\', "/");
            let file_name = normalized
                .strip_prefix(&prefix)
                .unwrap_or(&normalized)
                .to_string();
            let path_play = format!("play/{}/{}", tor.hash, f.id);
            let res_url = get_link(cfg, host, &path_play);
            Some(DidlEntry::Item(DidlItem {
                id: format!("{parent}%2F{}", path_escape(&f.path)),
                parent_id: parent.clone(),
                restricted: true,
                title: file_name,
                class: format!("object.item.{kind}Item"),
                date: fmt_now(),
                res_url,
                protocol_info: format!(
                    "http-get:*:{mime}:DLNA.ORG_OP=11;DLNA.ORG_FLAGS=01700000000000000000000000000000"
                ),
                size: f.length.max(0) as u64,
            }))
        })
        .collect()
}

/// Renders a list of [`DidlEntry`] values into a `DIDL-Lite` XML string.
pub fn render_didl_lite(entries: &[DidlEntry]) -> String {
    let mut out = String::from(
        r#"<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/">"#,
    );
    for entry in entries {
        match entry {
            DidlEntry::Container(c) => {
                let _ = write!(
                    out,
                    r#"<container id="{}" parentID="{}" restricted="{}" searchable="{}" childCount="{}"><dc:title>{}</dc:title><dc:date>{}</dc:date><upnp:class>{}</upnp:class>"#,
                    xml_escape(&c.id),
                    xml_escape(&c.parent_id),
                    i32::from(c.restricted),
                    i32::from(c.searchable),
                    c.child_count,
                    xml_escape(&c.title),
                    xml_escape(&c.date),
                    xml_escape(&c.class),
                );
                if !c.album_art_uri.is_empty() {
                    let _ = write!(
                        out,
                        "<upnp:albumArtURI>{}</upnp:albumArtURI>",
                        xml_escape(&c.album_art_uri)
                    );
                }
                out.push_str("</container>");
            }
            DidlEntry::Item(it) => {
                let _ = write!(
                    out,
                    r#"<item id="{}" parentID="{}" restricted="{}"><dc:title>{}</dc:title><dc:date>{}</dc:date><upnp:class>{}</upnp:class><res protocolInfo="{}" size="{}">{}</res></item>"#,
                    xml_escape(&it.id),
                    xml_escape(&it.parent_id),
                    i32::from(it.restricted),
                    xml_escape(&it.title),
                    xml_escape(&it.date),
                    xml_escape(&it.class),
                    xml_escape(&it.protocol_info),
                    it.size,
                    xml_escape(&it.res_url),
                );
            }
        }
    }
    out.push_str("</DIDL-Lite>");
    out
}

/// Renders the UPnP MediaServer device description XML.
pub fn device_description_xml(cfg: &DlnaConfig) -> String {
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <device>
    <deviceType>urn:schemas-upnp-org:device:MediaServer:1</deviceType>
    <friendlyName>{}</friendlyName>
    <manufacturer>TorrServer</manufacturer>
    <modelName>TorrServer</modelName>
    <UDN>{}</UDN>
    <serviceList>
      <service>
        <serviceType>urn:schemas-upnp-org:service:ContentDirectory:1</serviceType>
        <serviceId>urn:upnp-org:serviceId:ContentDirectory</serviceId>
        <SCPDURL>/cds.xml</SCPDURL>
        <controlURL>/ctl</controlURL>
        <eventSubURL>/evt</eventSubURL>
      </service>
    </serviceList>
  </device>
</root>"#,
        xml_escape(&cfg.friendly_name),
        xml_escape(&cfg.udn),
    )
}

/// Minimal ContentDirectory:1 SCPD XML document.
pub fn content_directory_scpd_xml() -> &'static str {
    r#"<?xml version="1.0" encoding="utf-8"?>
<scpd xmlns="urn:schemas-upnp-org:service-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <actionList>
    <action><name>Browse</name></action>
    <action><name>GetSearchCapabilities</name></action>
    <action><name>GetSortCapabilities</name></action>
    <action><name>GetSystemUpdateID</name></action>
  </actionList>
  <serviceStateTable/>
</scpd>"#
}

/// Handles a ContentDirectory SOAP action XML body and returns the SOAP response XML.
pub fn handle_soap_action(
    backend: &dyn DlnaBackend,
    cfg: &DlnaConfig,
    soap_action: &str,
    body: &str,
    host: &str,
    system_update_id: u32,
) -> String {
    let action = soap_action
        .trim_matches('"')
        .rsplit('#')
        .next()
        .unwrap_or(soap_action);

    match action {
        "GetSearchCapabilities" => soap_envelope(
            "GetSearchCapabilities",
            "<SearchCaps>dc:title</SearchCaps>",
        ),
        "GetSortCapabilities" => soap_envelope(
            "GetSortCapabilities",
            "<SortCaps>dc:title</SortCaps>",
        ),
        "GetSystemUpdateID" => soap_envelope(
            "GetSystemUpdateID",
            &format!("<Id>{system_update_id}</Id>"),
        ),
        "Browse" => {
            let object_id = extract_xml_tag(body, "ObjectID").unwrap_or_else(|| "0".into());
            let browse_flag = extract_xml_tag(body, "BrowseFlag")
                .unwrap_or_else(|| "BrowseDirectChildren".into());
            let start: usize = extract_xml_tag(body, "StartingIndex")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let requested: usize = extract_xml_tag(body, "RequestedCount")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);

            let entries = if browse_flag == "BrowseMetadata" {
                browse_metadata(backend, &object_id).into_iter().collect()
            } else {
                browse_direct_children(backend, cfg, &object_id, host)
            };

            let total = entries.len();
            let slice: Vec<DidlEntry> = if requested == 0 {
                entries.into_iter().skip(start).collect()
            } else {
                entries.into_iter().skip(start).take(requested).collect()
            };
            let returned = slice.len();
            let didl = render_didl_lite(&slice);

            soap_envelope(
                "Browse",
                &format!(
                    "<Result>{}</Result><NumberReturned>{returned}</NumberReturned><TotalMatches>{total}</TotalMatches><UpdateID>{system_update_id}</UpdateID>",
                    xml_escape(&didl),
                ),
            )
        }
        _ => soap_fault("401", "Invalid Action"),
    }
}

fn soap_envelope(action: &str, inner: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:{action}Response xmlns:u="urn:schemas-upnp-org:service:ContentDirectory:1">{inner}</u:{action}Response></s:Body></s:Envelope>"#
    )
}

fn soap_fault(code: &str, desc: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body><s:Fault><faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail><UPnPError xmlns="urn:schemas-upnp-org:control-1-0"><errorCode>{code}</errorCode><errorDescription>{}</errorDescription></UPnPError></detail></s:Fault></s:Body></s:Envelope>"#,
        xml_escape(desc)
    )
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].trim().to_string())
}

/// Builds an SSDP `NOTIFY` packet (`ssdp:alive` or `ssdp:byebye`).
pub fn build_ssdp_notify(cfg: &DlnaConfig, location: &str, nt: &str, alive: bool) -> String {
    let nts = if alive { "ssdp:alive" } else { "ssdp:byebye" };
    let usn = if nt == cfg.udn {
        cfg.udn.clone()
    } else {
        format!("{}::{nt}", cfg.udn)
    };
    format!(
        "NOTIFY * HTTP/1.1\r\nHOST: {SSDP_MULTICAST_ADDR}:{SSDP_PORT}\r\nCACHE-CONTROL: max-age=1800\r\nLOCATION: {location}\r\nNT: {nt}\r\nNTS: {nts}\r\nSERVER: TorrServer/1.0 UPnP/1.0 DLNA/1.50\r\nUSN: {usn}\r\n\r\n"
    )
}

/// Builds an SSDP unicast response to an `M-SEARCH` request.
pub fn build_ssdp_msearch_response(cfg: &DlnaConfig, location: &str, st: &str) -> String {
    let usn = if st == cfg.udn {
        cfg.udn.clone()
    } else {
        format!("{}::{st}", cfg.udn)
    };
    format!(
        "HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age=1800\r\nEXT:\r\nLOCATION: {location}\r\nSERVER: TorrServer/1.0 UPnP/1.0 DLNA/1.50\r\nST: {st}\r\nUSN: {usn}\r\n\r\n"
    )
}

/// Parses an SSDP `M-SEARCH` datagram and returns the requested `ST` target, if valid.
pub fn parse_msearch(packet: &str) -> Option<String> {
    let mut lines = packet.lines();
    let first = lines.next()?.trim();
    if !first.starts_with("M-SEARCH ") {
        return None;
    }
    for line in lines {
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("st")
        {
            return Some(v.trim().to_string());
        }
    }
    None
}

/// Starts the DLNA HTTP + SSDP multicast server until `shutdown` fires.
pub async fn run_dlna_server(
    backend: Arc<dyn DlnaBackend>,
    cfg: DlnaConfig,
    advertise_ip: Ipv4Addr,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut listener_opt = None;
    for port in DLNA_DEFAULT_PORT..DLNA_DEFAULT_PORT + 20 {
        if let Ok(l) = TcpListener::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port))).await {
            listener_opt = Some(l);
            break;
        }
    }
    let listener = match listener_opt {
        Some(l) => l,
        None => TcpListener::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))).await?,
    };
    let http_port = listener.local_addr()?.port();
    let location = format!("http://{advertise_ip}:{http_port}/rootDesc.xml");

    let ssdp_socket = bind_ssdp_socket().ok();
    let target = SocketAddrV4::new(SSDP_MULTICAST_ADDR, SSDP_PORT);
    let targets = [
        "upnp:rootdevice",
        cfg.udn.as_str(),
        "urn:schemas-upnp-org:device:MediaServer:1",
        "urn:schemas-upnp-org:service:ContentDirectory:1",
    ];

    if let Some(ref sock) = ssdp_socket {
        for nt in targets {
            let msg = build_ssdp_notify(&cfg, &location, nt, true);
            let _ = sock.send_to(msg.as_bytes(), target).await;
        }
    }

    let mut notify_tick = tokio::time::interval(cfg.notify_interval);
    let mut udp_buf = vec![0u8; 2048];
    let system_update_id = 1u32;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = notify_tick.tick(), if ssdp_socket.is_some() => {
                if let Some(ref sock) = ssdp_socket {
                    for nt in targets {
                        let msg = build_ssdp_notify(&cfg, &location, nt, true);
                        let _ = sock.send_to(msg.as_bytes(), target).await;
                    }
                }
            }
            recv = async {
                match ssdp_socket.as_ref() {
                    Some(s) => s.recv_from(&mut udp_buf).await,
                    None => std::future::pending().await,
                }
            } => {
                if let Ok((n, src)) = recv
                    && let Ok(text) = std::str::from_utf8(&udp_buf[..n])
                    && let Some(st) = parse_msearch(text)
                    && (st == "ssdp:all" || targets.contains(&st.as_str()))
                    && let Some(ref sock) = ssdp_socket
                {
                    let reply_st = if st == "ssdp:all" { "upnp:rootdevice" } else { st.as_str() };
                    let resp = build_ssdp_msearch_response(&cfg, &location, reply_st);
                    let _ = sock.send_to(resp.as_bytes(), src).await;
                }
            }
            accepted = listener.accept() => {
                if let Ok((mut stream, _)) = accepted {
                    let backend = Arc::clone(&backend);
                    let cfg = cfg.clone();
                    tokio::spawn(async move {
                        let _ = handle_http_conn(&mut stream, backend.as_ref(), &cfg, system_update_id).await;
                    });
                }
            }
        }
    }

    if let Some(ref sock) = ssdp_socket {
        for nt in targets {
            let msg = build_ssdp_notify(&cfg, &location, nt, false);
            let _ = sock.send_to(msg.as_bytes(), target).await;
        }
    }

    Ok(())
}

fn bind_ssdp_socket() -> std::io::Result<UdpSocket> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, SSDP_PORT).into())?;
    sock.join_multicast_v4(&SSDP_MULTICAST_ADDR, &Ipv4Addr::UNSPECIFIED)?;
    UdpSocket::from_std(sock.into())
}

async fn handle_http_conn(
    stream: &mut tokio::net::TcpStream,
    backend: &dyn DlnaBackend,
    cfg: &DlnaConfig,
    update_id: u32,
) -> std::io::Result<()> {
    let mut buf = vec![0u8; 64 * 1024];
    let n = stream.read(&mut buf).await?;
    if n == 0 {
        return Ok(());
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let (head, body) = req.split_once("\r\n\r\n").unwrap_or((&req, ""));
    let mut lines = head.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("/");

    let mut host = String::new();
    let mut soap_action = String::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim();
            if key.eq_ignore_ascii_case("host") {
                host = v.trim().to_string();
            } else if key.eq_ignore_ascii_case("soapaction") {
                soap_action = v.trim().to_string();
            }
        }
    }

    let (status, content_type, resp_body) = match (method, path) {
        ("GET", "/rootDesc.xml") => (
            "200 OK",
            "text/xml; charset=\"utf-8\"",
            device_description_xml(cfg),
        ),
        ("GET", "/cds.xml") => (
            "200 OK",
            "text/xml; charset=\"utf-8\"",
            content_directory_scpd_xml().to_string(),
        ),
        ("POST", "/ctl") => (
            "200 OK",
            "text/xml; charset=\"utf-8\"",
            handle_soap_action(backend, cfg, &soap_action, body, &host, update_id),
        ),
        _ => ("404 Not Found", "text/plain", "Not Found".to_string()),
    };

    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
        resp_body.len()
    );
    stream.write_all(response.as_bytes()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockBackend {
        torrents: Vec<DlnaTorrent>,
        files: BTreeMap<String, Vec<DlnaFileStat>>,
    }

    impl DlnaBackend for MockBackend {
        fn list_torrents(&self) -> Vec<DlnaTorrent> {
            self.torrents.clone()
        }
        fn get_torrent_files(&self, hash: &str) -> Option<Vec<DlnaFileStat>> {
            self.files.get(hash).cloned()
        }
    }

    #[test]
    fn test_get_link_follows_https_mode() {
        let cases = [
            (false, false, false, false, "http://192.168.1.10:8090/play"),
            (true, false, false, false, "http://192.168.1.10:8090/play"),
            (true, true, false, true, "http://192.168.1.10:8090/play"),
            (true, true, false, false, "https://192.168.1.10:8091/play"),
            (true, false, true, false, "https://192.168.1.10:8091/play"),
        ];
        for (ssl, force, only, media, want) in cases {
            let cfg = DlnaConfig {
                http_port: "8090".into(),
                ssl_port: "8091".into(),
                ssl_enabled: ssl,
                force_https: force,
                https_only: only,
                http_media: media,
                ..Default::default()
            };
            for host in ["192.168.1.10:1900", "http://192.168.1.10:1900"] {
                assert_eq!(get_link(&cfg, host, "play"), want, "host={host}");
            }
        }
    }

    #[test]
    fn test_browse_virtual_disc_and_soap() {
        let hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let mut files = BTreeMap::new();
        files.insert(
            hash.to_string(),
            vec![
                DlnaFileStat {
                    id: 10_000_001,
                    path: "Disc/BDMV/Title 01.m2ts".into(),
                    length: 5_000_000_000,
                },
                DlnaFileStat {
                    id: 10_000_002,
                    path: "Disc/BDMV/Title 01.srt".into(),
                    length: 1234,
                },
            ],
        );
        let backend = MockBackend {
            torrents: vec![DlnaTorrent {
                hash: hash.into(),
                title: "My Disc".into(),
                name: "Disc".into(),
                category: "movie".into(),
                poster: String::new(),
                timestamp: 1_700_000_000,
                loaded: true,
            }],
            files,
        };
        let cfg = DlnaConfig::default();

        let entries = browse_direct_children(&backend, &cfg, &format!("%2F{hash}"), "192.168.1.10:9080");
        assert_eq!(entries.len(), 1);
        match &entries[0] {
            DidlEntry::Item(it) => {
                assert_eq!(it.title, "BDMV/Title 01.m2ts");
                assert!(it.res_url.ends_with(&format!("/play/{hash}/10000001")));
                assert!(it.protocol_info.contains("video/mpeg"));
            }
            _ => panic!("expected item"),
        }

        let soap = handle_soap_action(
            &backend,
            &cfg,
            "\"urn:schemas-upnp-org:service:ContentDirectory:1#Browse\"",
            &format!("<ObjectID>%2F{hash}</ObjectID><BrowseFlag>BrowseDirectChildren</BrowseFlag>"),
            "192.168.1.10:9080",
            7,
        );
        assert!(soap.contains("<NumberReturned>1</NumberReturned>"));
        assert!(soap.contains("<UpdateID>7</UpdateID>"));

        assert!(handle_soap_action(&backend, &cfg, "#GetSortCapabilities", "", "", 1).contains("dc:title"));
        assert!(handle_soap_action(&backend, &cfg, "#GetSearchCapabilities", "", "", 1).contains("dc:title"));
        assert!(handle_soap_action(&backend, &cfg, "#GetSystemUpdateID", "", "", 42).contains("<Id>42</Id>"));
    }

    #[test]
    fn test_ssdp_msearch_and_notify() {
        let cfg = DlnaConfig {
            friendly_name: "Living Room".into(),
            udn: "uuid:1234".into(),
            ..Default::default()
        };
        let msearch = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nST: upnp:rootdevice\r\n\r\n";
        assert_eq!(parse_msearch(msearch).as_deref(), Some("upnp:rootdevice"));

        let notify = build_ssdp_notify(&cfg, "http://192.168.1.5:9080/rootDesc.xml", "upnp:rootdevice", true);
        assert!(notify.contains("NTS: ssdp:alive"));
        assert!(notify.contains("USN: uuid:1234::upnp:rootdevice"));
    }
}
