//! Telegram Bot API long-polling client matching TorrServer `server/tgbot/`.
//!
//! Decoupled from `tors-bt` via [`BotBackend`]. Supports `/start`, `/help`, `/id`,
//! `/list`, `/add`, `/del` (`/remove`), and `/status`.

use std::time::Duration;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::webdav::BoxFuture;

pub const DEFAULT_TG_API_BASE: &str = "https://api.telegram.org";

#[derive(Debug, Clone)]
pub struct TgBotConfig {
    pub token: String,
    pub api_base: String,
    pub white_ids: Vec<i64>,
    pub black_ids: Vec<i64>,
    pub poll_timeout_secs: u64,
}

impl TgBotConfig {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            api_base: DEFAULT_TG_API_BASE.to_string(),
            white_ids: Vec::new(),
            black_ids: Vec::new(),
            poll_timeout_secs: 30,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TgTorrentInfo {
    pub hash: String,
    pub title: String,
    pub size: u64,
    pub stat_string: String,
    pub download_speed: f64,
    pub upload_speed: f64,
    pub active_peers: i32,
    pub connected_seeders: i32,
    pub cache_filled: u64,
    pub cache_capacity: u64,
    pub readers: usize,
}

/// Decoupled backend implemented by `tors-web` (or tests).
pub trait BotBackend: Send + Sync + 'static {
    fn list_torrents<'a>(&'a self) -> BoxFuture<'a, Vec<TgTorrentInfo>>;
    fn add_torrent<'a>(&'a self, link: &'a str) -> BoxFuture<'a, Result<TgTorrentInfo, String>>;
    fn delete_torrent<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<(), String>>;
    fn get_status<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Option<TgTorrentInfo>>;
}

/// Escapes text for Telegram HTML parse mode.
pub fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Reports whether `txt` is a valid 40-char hex infohash.
pub fn is_hash(txt: &str) -> bool {
    let t = txt.trim();
    t.len() == 40 && t.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Formats bytes/sec as bits/sec matching Go `tgbot.humanizeSpeedBits`.
pub fn humanize_speed_bits(bytes_per_sec: f64) -> String {
    if bytes_per_sec <= 0.0 {
        return "0 bps".to_string();
    }
    let bits = bytes_per_sec * 8.0;
    let units = ["bps", "kbps", "Mbps", "Gbps", "Tbps"];
    let mut i = (bits.log(1000.0).floor() as isize).max(0) as usize;
    if i >= units.len() {
        i = units.len() - 1;
    }
    let val = bits / 1000f64.powi(i as i32);
    format!("{val:.0} {}", units[i])
}

/// Formats byte counts in binary units (`"1.5 GiB"`).
pub fn format_bytes_iec(bytes: u64) -> String {
    const UNIT: f64 = 1024.0;
    let b = bytes as f64;
    if b < UNIT {
        return format!("{bytes} B");
    }
    let units = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut val = b / UNIT;
    let mut idx = 0usize;
    while val >= UNIT && idx + 1 < units.len() {
        val /= UNIT;
        idx += 1;
    }
    format!("{val:.1} {}", units[idx])
}

/// Parses a 1-based inclusive numeric range like `"1-5"`.
pub fn parse_range(rng: &str) -> Result<(usize, usize), &'static str> {
    let (a, b) = rng.split_once('-').ok_or("invalid range format")?;
    let n1: usize = a.trim().parse().map_err(|_| "invalid range start")?;
    let n2: usize = b.trim().parse().map_err(|_| "invalid range end")?;
    if n1 < 1 || n2 < 1 || n1 > n2 {
        return Err("range must satisfy 1 <= start <= end");
    }
    Ok((n1, n2))
}

/// Formats a single torrent status message in Telegram HTML mode.
pub fn format_torrent_status(t: &TgTorrentInfo) -> String {
    let mut out = format!(
        "<b>{}</b>\nStatus: {}\nSize: {}",
        escape_html(&t.title),
        escape_html(&t.stat_string),
        format_bytes_iec(t.size),
    );
    if t.cache_capacity > 0 {
        out.push_str(&format!(
            " | Cache: {} / {} · {} streams",
            format_bytes_iec(t.cache_filled),
            format_bytes_iec(t.cache_capacity),
            t.readers,
        ));
    }
    out.push_str(&format!(
        "\nDown: {} | Up: {}\nPeers: {} active, {} seeds\n<code>{}</code>",
        humanize_speed_bits(t.download_speed),
        humanize_speed_bits(t.upload_speed),
        t.active_peers,
        t.connected_seeders,
        escape_html(&t.hash),
    ));
    out
}

/// Formats the `/list` output in Telegram HTML mode.
pub fn format_torrent_list(torrents: &[TgTorrentInfo]) -> String {
    if torrents.is_empty() {
        return "No torrents.".to_string();
    }
    torrents
        .iter()
        .map(|t| {
            let size_part = if t.size > 0 {
                format!(" <i>{}</i>", format_bytes_iec(t.size))
            } else {
                String::new()
            };
            format!(
                "<b>{}</b>{size_part}\n<code>{}</code>",
                escape_html(&t.title),
                escape_html(&t.hash),
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Checks whether a Telegram user ID is permitted by whitelist/blacklist config.
pub fn is_user_allowed(cfg: &TgBotConfig, user_id: i64) -> bool {
    if !cfg.white_ids.is_empty() && !cfg.white_ids.contains(&user_id) {
        return false;
    }
    if cfg.black_ids.contains(&user_id) {
        return false;
    }
    true
}

/// Handles a single incoming Telegram text message and returns the HTML reply.
pub async fn handle_command(
    backend: &dyn BotBackend,
    user_id: i64,
    text: &str,
) -> String {
    let trimmed = text.trim();
    let (raw_cmd, arg) = match trimmed.split_once(char::is_whitespace) {
        Some((c, rest)) => (c, rest.trim()),
        None => (trimmed, ""),
    };
    let cmd = raw_cmd.split('@').next().unwrap_or(raw_cmd).to_ascii_lowercase();

    match cmd.as_str() {
        "/start" | "/help" | "help" | "/id" => format!(
            "<b>TorrServer Bot</b>\n\
             • /start, /help — Help and user ID\n\
             • /list — List torrents\n\
             • /add &lt;magnet|hash|url&gt; — Add torrent\n\
             • /del &lt;hash&gt; — Delete torrent\n\
             • /status [hash] — Torrent status\n\n\
             User ID: <code>{user_id}</code>"
        ),
        "/list" => {
            let list = backend.list_torrents().await;
            format_torrent_list(&list)
        }
        "/add" => {
            if arg.is_empty() {
                return "Usage: /add &lt;magnet|hash|url&gt;".to_string();
            }
            let cleaned = arg.replace("&amp;", "&");
            match backend.add_torrent(&cleaned).await {
                Ok(t) => format!(
                    "Added: <b>{}</b>\n<code>{}</code>",
                    escape_html(&t.title),
                    escape_html(&t.hash),
                ),
                Err(e) => format!("Add failed: {}", escape_html(&e)),
            }
        }
        "/del" | "/remove" => {
            if !is_hash(arg) {
                return "Usage: /del &lt;40-char hash&gt;".to_string();
            }
            match backend.delete_torrent(arg).await {
                Ok(()) => format!("Deleted: <code>{}</code>", escape_html(arg)),
                Err(e) => format!("Delete failed: {}", escape_html(&e)),
            }
        }
        "/status" => {
            if arg.is_empty() {
                let list = backend.list_torrents().await;
                if list.is_empty() {
                    return "No torrents.".to_string();
                }
                return list
                    .iter()
                    .take(5)
                    .map(format_torrent_status)
                    .collect::<Vec<_>>()
                    .join("\n\n");
            }
            match backend.get_status(arg).await {
                Some(t) => format_torrent_status(&t),
                None => format!("Torrent not found: <code>{}</code>", escape_html(arg)),
            }
        }
        _ => {
            let lower = trimmed.to_ascii_lowercase();
            if lower.starts_with("magnet:")
                || lower.starts_with("torrs://")
                || lower.starts_with("http://")
                || lower.starts_with("https://")
                || is_hash(trimmed)
            {
                match backend.add_torrent(&trimmed.replace("&amp;", "&")).await {
                    Ok(t) => format!(
                        "Added: <b>{}</b>\n<code>{}</code>",
                        escape_html(&t.title),
                        escape_html(&t.hash),
                    ),
                    Err(e) => format!("Add failed: {}", escape_html(&e)),
                }
            } else {
                "Send a magnet link, infohash, or /help.".to_string()
            }
        }
    }
}

#[derive(Debug, Deserialize)]
struct TgApiResponse<T> {
    ok: bool,
    #[serde(default)]
    result: Option<T>,
}

#[derive(Debug, Deserialize)]
struct TgUpdate {
    update_id: i64,
    #[serde(default)]
    message: Option<TgMessage>,
}

#[derive(Debug, Deserialize)]
struct TgMessage {
    chat: TgChat,
    #[serde(default)]
    from: Option<TgUser>,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TgChat {
    id: i64,
}

#[derive(Debug, Deserialize)]
struct TgUser {
    id: i64,
}

#[derive(Debug, Serialize)]
struct SendMessageReq<'a> {
    chat_id: i64,
    text: &'a str,
    parse_mode: &'static str,
}

/// Runs the Telegram Bot API long-polling loop until `shutdown` triggers.
pub async fn run_tg_bot<B: BotBackend>(
    cfg: TgBotConfig,
    http: Client,
    backend: B,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let base = format!(
        "{}/bot{}",
        cfg.api_base.trim_end_matches('/'),
        cfg.token.trim()
    );
    let mut offset: i64 = 0;

    loop {
        let url = format!(
            "{base}/getUpdates?timeout={}&offset={offset}",
            cfg.poll_timeout_secs
        );
        let req_fut = http
            .get(&url)
            .timeout(Duration::from_secs(cfg.poll_timeout_secs + 15))
            .send();

        let resp = tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
                continue;
            }
            res = req_fut => res,
        };

        let Ok(resp) = resp else {
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        };
        let Ok(parsed) = resp.json::<TgApiResponse<Vec<TgUpdate>>>().await else {
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        };
        if !parsed.ok {
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }
        let Some(updates) = parsed.result else {
            continue;
        };

        for upd in updates {
            offset = offset.max(upd.update_id + 1);
            let Some(msg) = upd.message else {
                continue;
            };
            let Some(text) = msg.text else {
                continue;
            };
            let uid = msg.from.map(|u| u.id).unwrap_or(msg.chat.id);
            if !is_user_allowed(&cfg, uid) {
                continue;
            }
            let reply = handle_command(&backend, uid, &text).await;
            let _ = http
                .post(format!("{base}/sendMessage"))
                .json(&SendMessageReq {
                    chat_id: msg.chat.id,
                    text: &reply,
                    parse_mode: "HTML",
                })
                .timeout(Duration::from_secs(15))
                .send()
                .await;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockBot;

    impl BotBackend for MockBot {
        fn list_torrents<'a>(&'a self) -> BoxFuture<'a, Vec<TgTorrentInfo>> {
            Box::pin(async {
                vec![TgTorrentInfo {
                    hash: "a".repeat(40),
                    title: "Movie <HD>".into(),
                    size: 1_073_741_824,
                    stat_string: "Torrent working".into(),
                    download_speed: 1_250_000.0,
                    upload_speed: 250_000.0,
                    active_peers: 5,
                    connected_seeders: 2,
                    cache_filled: 64 << 20,
                    cache_capacity: 128 << 20,
                    readers: 1,
                }]
            })
        }
        fn add_torrent<'a>(&'a self, link: &'a str) -> BoxFuture<'a, Result<TgTorrentInfo, String>> {
            let link = link.to_string();
            Box::pin(async move {
                Ok(TgTorrentInfo {
                    hash: "b".repeat(40),
                    title: link,
                    size: 0,
                    stat_string: "Torrent added".into(),
                    download_speed: 0.0,
                    upload_speed: 0.0,
                    active_peers: 0,
                    connected_seeders: 0,
                    cache_filled: 0,
                    cache_capacity: 0,
                    readers: 0,
                })
            })
        }
        fn delete_torrent<'a>(&'a self, _hash: &'a str) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
        fn get_status<'a>(&'a self, _hash: &'a str) -> BoxFuture<'a, Option<TgTorrentInfo>> {
            Box::pin(async { None })
        }
    }

    #[test]
    fn test_helpers() {
        assert!(is_hash(&"a1".repeat(20)));
        assert!(!is_hash("short"));
        assert_eq!(humanize_speed_bits(0.0), "0 bps");
        assert_eq!(humanize_speed_bits(1_250_000.0), "10 Mbps");
        assert_eq!(format_bytes_iec(1_610_612_736), "1.5 GiB");
        assert_eq!(parse_range("2 - 5"), Ok((2, 5)));
        assert!(parse_range("5-2").is_err());
    }

    #[tokio::test]
    async fn test_commands() {
        let bot = MockBot;
        let start = handle_command(&bot, 42, "/start").await;
        assert!(start.contains("<code>42</code>"));

        let list = handle_command(&bot, 42, "/list").await;
        assert!(list.contains("Movie &lt;HD&gt;"));
        assert!(list.contains("1.0 GiB"));

        let del_bad = handle_command(&bot, 42, "/del nope").await;
        assert!(del_bad.contains("Usage"));

        let del_ok = handle_command(&bot, 42, &format!("/del {}", "c".repeat(40))).await;
        assert!(del_ok.contains("Deleted:"));
    }
}
