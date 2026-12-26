//! ffprobe wrapper, subtitle matching & conversion, M3U playlists, GStreamer API compat.

pub mod ffprobe;
pub mod filetypes;
pub mod gstreamer;
pub mod m3u;
pub mod strings;
pub mod subs;

pub use ffprobe::{ProbeData, ProbeError};
pub use filetypes::{
    MediaFileStat, concrete_mime_type, get_mime_type, get_playable_files, is_audio_ext,
    is_external_track, is_subtitle_ext, is_video_ext,
};
pub use gstreamer::{
    GStreamerConfig, GStreamerError, GStreamerSettingsRequest, GStreamerSettingsResponse,
};
pub use m3u::{M3uTorrent, compute_etag, generate_all_m3u, generate_m3u, media_base_url};
pub use strings::{common_prefix, compare_strings, compare_strings_lt, format_bytes, number_prefix};
pub use subs::{FileInfo as SubFileInfo, MAX_SUB_SIZE, SubsError, Track as SubTrack, decode, encode, match_subs, to_vtt};
