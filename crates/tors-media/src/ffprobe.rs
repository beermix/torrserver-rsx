//! ffprobe wrapper matching TorrServer `server/ffprobe/ffprobe.go`.
//!
//! Invokes the system `ffprobe` binary with JSON output and a timeout,
//! returning a schema matching `gopkg.in/vansante/go-ffprobe.v2`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWriteExt};
use tokio::process::Command;

/// Default timeout matching Go `ffprobe.getCtx()` (1 minute).
pub const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum ProbeError {
    #[error("ffprobe binary not found")]
    NotFound,
    #[error("ffprobe timed out after {0:?}")]
    Timeout(Duration),
    #[error("ffprobe failed (status {code:?}): {stderr}")]
    ExecutionFailed { code: Option<i32>, stderr: String },
    #[error("failed to spawn or read ffprobe: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to parse ffprobe JSON output: {0}")]
    Parse(#[from] serde_json::Error),
}

/// Top-level JSON structure returned by `ffprobe` (`go-ffprobe.v2.ProbeData`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ProbeData {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub streams: Vec<Stream>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<Format>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chapters: Vec<Chapter>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<FfprobeJsonError>,
}

/// Embedded error object emitted by `ffprobe -show_error`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct FfprobeJsonError {
    #[serde(default)]
    pub code: i32,
    #[serde(default)]
    pub string: String,
}

/// Container format metadata (`go-ffprobe.v2.Format`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Format {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default)]
    pub nb_streams: i32,
    #[serde(default)]
    pub nb_programs: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_long_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bit_rate: Option<String>,
    #[serde(default)]
    pub probe_score: i32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, serde_json::Value>,
}

/// Stream metadata (`go-ffprobe.v2.Stream`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Stream {
    #[serde(default)]
    pub index: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec_long_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec_tag_string: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec_tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coded_width: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coded_height: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_b_frames: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_aspect_ratio: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_aspect_ratio: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pix_fmt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color_range: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color_space: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color_transfer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color_primaries: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chroma_location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_order: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_fmt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channels: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_layout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bits_per_sample: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r_frame_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avg_frame_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_pts: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ts: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bit_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bit_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nb_frames: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disposition: Option<Disposition>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub side_data_list: Vec<serde_json::Value>,
}

/// Stream disposition flags (`go-ffprobe.v2.StreamDisposition`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Disposition {
    #[serde(default)]
    pub default: i32,
    #[serde(default)]
    pub dub: i32,
    #[serde(default)]
    pub original: i32,
    #[serde(default)]
    pub comment: i32,
    #[serde(default)]
    pub lyrics: i32,
    #[serde(default)]
    pub karaoke: i32,
    #[serde(default)]
    pub forced: i32,
    #[serde(default)]
    pub hearing_impaired: i32,
    #[serde(default)]
    pub visual_impaired: i32,
    #[serde(default)]
    pub clean_effects: i32,
    #[serde(default)]
    pub attached_pic: i32,
    #[serde(default)]
    pub timed_thumbnails: i32,
}

/// Chapter metadata (`go-ffprobe.v2.Chapter`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Chapter {
    #[serde(default)]
    pub id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_base: Option<String>,
    #[serde(default)]
    pub start: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    #[serde(default)]
    pub end: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, serde_json::Value>,
}

impl ProbeData {
    /// Parses duration in seconds from `format.duration`, if present and numeric.
    pub fn duration_seconds(&self) -> Option<f64> {
        self.format
            .as_ref()
            .and_then(|f| f.duration.as_deref())
            .and_then(|s| s.parse::<f64>().ok())
    }

    /// Returns the first stream matching `codec_type` (e.g. `"video"`, `"audio"`, `"subtitle"`).
    pub fn first_stream_by_type(&self, codec_type: &str) -> Option<&Stream> {
        self.streams
            .iter()
            .find(|s| s.codec_type.as_deref() == Some(codec_type))
    }
}

fn bin_name() -> &'static str {
    if cfg!(windows) {
        "ffprobe.exe"
    } else {
        "ffprobe"
    }
}

/// Searches `PATH` and the executable's directory for `ffprobe`.
pub fn find_ffprobe_binary() -> Option<PathBuf> {
    let name = bin_name();

    if let Some(paths) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&paths) {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
            #[cfg(windows)]
            {
                let bare = dir.join("ffprobe");
                if bare.is_file() {
                    return Some(bare);
                }
            }
        }
    }

    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let fallback = dir.join(name);
        if fallback.is_file() {
            return Some(fallback);
        }
        #[cfg(windows)]
        {
            let bare = dir.join("ffprobe");
            if bare.is_file() {
                return Some(bare);
            }
        }
    }

    None
}

static CACHED_BIN: OnceLock<Option<PathBuf>> = OnceLock::new();

/// Returns the discovered `ffprobe` path, cached across calls.
pub fn ffprobe_path() -> Option<&'static Path> {
    CACHED_BIN.get_or_init(find_ffprobe_binary).as_deref()
}

/// Reports whether the system `ffprobe` binary is available.
/// Mirrors Go `ffprobe.Exists()`.
pub fn available() -> bool {
    ffprobe_path().is_some_and(Path::is_file)
}

/// Parses raw JSON stdout from `ffprobe`.
pub fn parse_probe_json(json_bytes: &[u8]) -> Result<ProbeData, ProbeError> {
    let data: ProbeData = serde_json::from_slice(json_bytes)?;
    Ok(data)
}

/// Runs `ffprobe` against a URL (typically a loopback `/play/:hash/:id` endpoint)
/// with the default 1-minute timeout.
pub async fn probe_url(url: &str) -> Result<ProbeData, ProbeError> {
    probe_url_with_timeout(url, DEFAULT_PROBE_TIMEOUT).await
}

/// Runs `ffprobe` against a URL with an explicit timeout.
pub async fn probe_url_with_timeout(url: &str, timeout: Duration) -> Result<ProbeData, ProbeError> {
    let bin = ffprobe_path().ok_or(ProbeError::NotFound)?;
    probe_url_with_bin(bin, url, timeout).await
}

/// Runs a specific `ffprobe` executable against a URL with an explicit timeout.
pub async fn probe_url_with_bin(
    bin: &Path,
    url: &str,
    timeout: Duration,
) -> Result<ProbeData, ProbeError> {
    if !bin.is_file() {
        return Err(ProbeError::NotFound);
    }

    let mut cmd = Command::new(bin);
    cmd.args([
        "-loglevel",
        "fatal",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        "-show_chapters",
        url,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);

    let output = match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(res) => res?,
        Err(_) => return Err(ProbeError::Timeout(timeout)),
    };

    if !output.status.success() {
        return Err(ProbeError::ExecutionFailed {
            code: output.status.code(),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        });
    }

    parse_probe_json(&output.stdout)
}

/// Runs `ffprobe` reading media bytes from an async reader via stdin (`pipe:0`).
pub async fn probe_reader<R>(reader: R, timeout: Duration) -> Result<ProbeData, ProbeError>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let bin = ffprobe_path().ok_or(ProbeError::NotFound)?;
    probe_reader_with_bin(bin, reader, timeout).await
}

/// Runs a specific `ffprobe` executable reading media bytes from `reader` via stdin.
pub async fn probe_reader_with_bin<R>(
    bin: &Path,
    mut reader: R,
    timeout: Duration,
) -> Result<ProbeData, ProbeError>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    if !bin.is_file() {
        return Err(ProbeError::NotFound);
    }

    let mut child = Command::new(bin)
        .args([
            "-loglevel",
            "fatal",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            "-show_chapters",
            "pipe:0",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;

    let mut stdin = child.stdin.take();
    let feed = tokio::spawn(async move {
        if let Some(mut s) = stdin.take() {
            let _ = tokio::io::copy(&mut reader, &mut s).await;
            let _ = s.shutdown().await;
        }
    });

    let result = tokio::time::timeout(timeout, child.wait_with_output()).await;
    feed.abort();

    let output = match result {
        Ok(res) => res?,
        Err(_) => return Err(ProbeError::Timeout(timeout)),
    };

    if !output.status.success() {
        return Err(ProbeError::ExecutionFailed {
            code: output.status.code(),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        });
    }

    parse_probe_json(&output.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_probe_json_schema() {
        let sample = r#"{
            "streams": [
                {
                    "index": 0,
                    "codec_name": "h264",
                    "codec_type": "video",
                    "width": 1920,
                    "height": 1080,
                    "r_frame_rate": "24000/1001",
                    "disposition": { "default": 1, "forced": 0 },
                    "tags": { "language": "eng" }
                },
                {
                    "index": 1,
                    "codec_name": "aac",
                    "codec_type": "audio",
                    "sample_rate": "48000",
                    "channels": 2,
                    "tags": { "language": "rus", "title": "Dub" }
                }
            ],
            "format": {
                "filename": "http://127.0.0.1:8090/play/abc/1",
                "nb_streams": 2,
                "format_name": "matroska,webm",
                "duration": "3600.500000",
                "size": "1234567890",
                "bit_rate": "2743000",
                "probe_score": 100
            },
            "chapters": [
                {
                    "id": 1,
                    "time_base": "1/1000",
                    "start": 0,
                    "start_time": "0.000000",
                    "end": 60000,
                    "end_time": "60.000000",
                    "tags": { "title": "Intro" }
                }
            ]
        }"#;

        let data = parse_probe_json(sample.as_bytes()).expect("valid json");
        assert_eq!(data.streams.len(), 2);
        assert_eq!(data.first_stream_by_type("video").unwrap().width, Some(1920));
        assert_eq!(data.first_stream_by_type("audio").unwrap().channels, Some(2));
        assert_eq!(data.chapters.len(), 1);
        assert!((data.duration_seconds().unwrap() - 3600.5).abs() < 1e-6);

        let reencoded = serde_json::to_string(&data).expect("serialize");
        let reparsed = parse_probe_json(reencoded.as_bytes()).expect("reparse");
        assert_eq!(data, reparsed);
    }

    #[tokio::test]
    async fn test_missing_binary_returns_not_found() {
        let missing = Path::new("/nonexistent/path/to/ffprobe_missing_bin");
        let err = probe_url_with_bin(missing, "http://127.0.0.1:1/test", Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(matches!(err, ProbeError::NotFound));
    }

    #[test]
    fn test_available_does_not_panic() {
        let _ = available();
    }
}
