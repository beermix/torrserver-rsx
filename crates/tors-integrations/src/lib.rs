//! WebDAV, FUSE (optional), Telegram bot, MCP HTTP server, MSX endpoints.

pub mod categorydir;
pub mod fuse_fs;
pub mod mcp;
pub mod msx;
pub mod tgbot;
pub mod webdav;

pub use categorydir::{FsTorrentMeta, category_name, sanitize_name, torrent_name, torrent_names};
pub use fuse_fs::{FuseError, FuseFs, FuseStatus};
pub use mcp::{
    EpisodeRef, McpBackend, McpFileStat, NextUnwatched, TorrentSnapshot, ViewedMap, mcp_router,
    parse_episode, play_url, playlist_url, select_next_unwatched, short_play_url,
};
pub use msx::{MsxBackend, MsxTorrentStatus, msx_router};
pub use tgbot::{BotBackend, TgBotConfig, TgTorrentInfo, run_tg_bot};
pub use webdav::{BoxFuture, FsEntry, FsError, FsProvider, webdav_router};
