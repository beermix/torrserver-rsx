//! File extension classification and MIME type helpers.
//!
//! Port of TorrServer `server/utils/filetypes.go`.

use serde::{Deserialize, Serialize};

/// Minimal file descriptor used by [`get_playable_files`] and playlist helpers
/// so `tors-media` stays decoupled from `tors-bt`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaFileStat {
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub id: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub length: i64,
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

const EXT_VIDEO: &[&str] = &[
    "3g2", "3gp", "aaf", "asf", "avchd", "avi", "drc", "dv", "flv", "iso", "m2ts", "m2v", "m4p",
    "m4v", "mkv", "mng", "mov", "mp2", "mp4", "mpe", "mpeg", "mpg", "mpv", "mts", "mxf", "nsv",
    "ogv", "qt", "rm", "rmvb", "roq", "svi", "ts", "vob", "webm", "wmv", "yuv",
];

const EXT_AUDIO: &[&str] = &[
    "aac", "ac3", "aiff", "ape", "au", "dff", "dsf", "flac", "gsm", "it", "m3u", "m4a", "mid",
    "mod", "mp3", "mpa", "mpga", "oga", "ogg", "opus", "pls", "ra", "s3m", "sid", "spx", "wav",
    "weba", "wma", "wv", "wvc", "xm",
];

const EXT_SUBTITLE: &[&str] = &[
    "ass", "idx", "mks", "smi", "srt", "ssa", "sub", "sup", "ttml", "vtt",
];

/// Audio that accompanies a video as an external track.
/// Intentionally excluded from [`EXT_AUDIO`] so [`get_mime_type`] does not turn
/// each external track into a standalone playlist entry.
const EXT_TRACK_AUDIO: &[&str] = &[
    "dts", "dtshd", "ec3", "eac3", "mka", "mlp", "mp2", "thd", "truehd",
];

/// Extracts the lowercased file extension (without leading `.`) from a path or filename.
/// Mirrors Go's `filepath.Ext` behavior: handles both `/` and `\` separators and ignores
/// dots in directory names.
pub fn extension_lower(filename: &str) -> String {
    let base = match filename.rfind(['/', '\\']) {
        Some(idx) => &filename[idx + 1..],
        None => filename,
    };
    match base.rfind('.') {
        Some(dot) if dot + 1 < base.len() => base[dot + 1..].to_ascii_lowercase(),
        _ => String::new(),
    }
}

/// Returns `"video/*"`, `"audio/*"`, or `"*/*"` matching Go `utils.GetMimeType`.
pub fn get_mime_type(filename: &str) -> &'static str {
    let ext = extension_lower(filename);
    if EXT_VIDEO.contains(&ext.as_str()) {
        return "video/*";
    }
    if EXT_AUDIO.contains(&ext.as_str()) {
        return "audio/*";
    }
    "*/*"
}

/// Reports whether a filename has a video extension.
pub fn is_video_ext(filename: &str) -> bool {
    let ext = extension_lower(filename);
    EXT_VIDEO.contains(&ext.as_str())
}

/// Reports whether a filename has a standalone audio extension.
pub fn is_audio_ext(filename: &str) -> bool {
    let ext = extension_lower(filename);
    EXT_AUDIO.contains(&ext.as_str())
}

/// Reports whether a filename has a subtitle extension.
pub fn is_subtitle_ext(filename: &str) -> bool {
    let ext = extension_lower(filename);
    EXT_SUBTITLE.contains(&ext.as_str())
}

/// Reports whether a player can attach the file to a video as an external audio or subtitle track.
/// Mirrors Go `utils.IsExternalTrack`.
pub fn is_external_track(filename: &str) -> bool {
    let ext = extension_lower(filename);
    if ext == "m3u" || ext == "pls" {
        return false;
    }
    EXT_AUDIO.contains(&ext.as_str())
        || EXT_TRACK_AUDIO.contains(&ext.as_str())
        || EXT_SUBTITLE.contains(&ext.as_str())
}

/// Returns only files whose [`get_mime_type`] is not `"*/*"`.
pub fn get_playable_files(files: &[MediaFileStat]) -> Vec<MediaFileStat> {
    files
        .iter()
        .filter(|f| get_mime_type(&f.path) != "*/*")
        .cloned()
        .collect()
}

/// Returns a specific MIME type for common media containers (used by HTTP/DLNA/WebDAV).
pub fn concrete_mime_type(filename: &str) -> &'static str {
    match extension_lower(filename).as_str() {
        "mkv" => "video/x-matroska",
        "mp4" | "m4v" => "video/mp4",
        "webm" => "video/webm",
        "avi" => "video/x-msvideo",
        "mov" | "qt" => "video/quicktime",
        "wmv" => "video/x-ms-wmv",
        "flv" => "video/x-flv",
        "ts" | "m2ts" | "mts" => "video/mp2t",
        "vob" => "video/x-ms-vob",
        "mpg" | "mpeg" | "mpe" | "m2v" => "video/mpeg",
        "ogv" => "video/ogg",
        "3gp" => "video/3gpp",
        "3g2" => "video/3gpp2",
        "iso" => "application/x-iso9660-image",
        "mp3" | "mpga" | "mp2" | "mpa" => "audio/mpeg",
        "flac" => "audio/flac",
        "aac" => "audio/aac",
        "m4a" => "audio/mp4",
        "ogg" | "oga" | "spx" => "audio/ogg",
        "opus" => "audio/opus",
        "wav" => "audio/wav",
        "weba" => "audio/webm",
        "ac3" => "audio/ac3",
        "eac3" | "ec3" => "audio/eac3",
        "dts" | "dtshd" => "audio/vnd.dts",
        "mka" => "audio/x-matroska",
        "ape" => "audio/x-ape",
        "wma" => "audio/x-ms-wma",
        "srt" => "application/x-subrip",
        "vtt" => "text/vtt; charset=utf-8",
        "ass" | "ssa" => "text/x-ssa",
        "m3u" | "m3u8" => "audio/x-mpegurl",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "bmp" => "image/bmp",
        "webp" => "image/webp",
        "nfo" | "txt" => "text/plain; charset=utf-8",
        "json" => "application/json",
        "xml" => "application/xml",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_external_track() {
        let cases = [
            ("Movie.rus.MKA", true),
            ("Movie.ac3", true),
            ("Movie.eng.srt", true),
            ("Movie.mkv", false),
            ("Movie.nfo", false),
            ("Movie.m3u", false),
            ("Movie.pls", false),
            ("cover.jpg", false),
            ("Movie", false),
            ("Movie.dts", true),
            ("Movie.truehd", true),
            ("Movie.ass", true),
        ];
        for (name, want) in cases {
            assert_eq!(is_external_track(name), want, "is_external_track({name:?})");
        }
    }

    #[test]
    fn test_external_tracks_are_no_playlist_items() {
        for name in ["Movie.rus.mka", "Movie.dts", "Movie.srt"] {
            assert_eq!(get_mime_type(name), "*/*", "get_mime_type({name:?})");
        }
    }

    #[test]
    fn test_get_mime_type_categories() {
        assert_eq!(get_mime_type("dir.with.dots/movie.MKV"), "video/*");
        assert_eq!(get_mime_type("movie.m2ts"), "video/*");
        assert_eq!(get_mime_type("track.flac"), "audio/*");
        assert_eq!(get_mime_type("dir.mp4/readme"), "*/*");
        assert_eq!(get_mime_type("movie.nfo"), "*/*");
        assert_eq!(get_mime_type("disc.iso"), "video/*");
    }

    #[test]
    fn test_get_playable_files() {
        let files = vec![
            MediaFileStat { id: 1, path: "a.mkv".into(), length: 100 },
            MediaFileStat { id: 2, path: "a.srt".into(), length: 10 },
            MediaFileStat { id: 3, path: "b.mp3".into(), length: 50 },
            MediaFileStat { id: 4, path: "a.rus.mka".into(), length: 20 },
        ];
        let playable = get_playable_files(&files);
        assert_eq!(playable.len(), 2);
        assert_eq!(playable[0].id, 1);
        assert_eq!(playable[1].id, 3);
    }
}
