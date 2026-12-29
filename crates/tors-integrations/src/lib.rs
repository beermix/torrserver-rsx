//! MCP HTTP server.

pub mod mcp;

pub use mcp::{
    BoxFuture, EpisodeRef, McpBackend, McpFileStat, NextUnwatched, TorrentSnapshot, ViewedMap,
    mcp_router, parse_episode, play_url, playlist_url, select_next_unwatched, short_play_url,
};
