//! GStreamer configuration and compatibility API state.
//!
//! Port of TorrServer `server/gstreamer/config.go` and
//! `server/web/api/gstreamer_settings*.go`.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const GSTREAMER_SETTINGS_KEY: &str = "gstreamer";
pub const MIN_GST_VERSION: f64 = 1.22;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum GStreamerError {
    #[error("gstreamer is not built in")]
    NotBuiltIn,
    #[error("read-only mode")]
    ReadOnly,
    #[error("config is required")]
    ConfigRequired,
    #[error("unknown action")]
    UnknownAction,
    #[error("invalid gstreamer config: {0}")]
    Invalid(String),
}

/// Exact PascalCase JSON struct matching Go `gstreamer.Config`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct GStreamerConfig {
    #[serde(rename = "GSTVersion")]
    pub gst_version: f64,
    #[serde(rename = "GSTPath")]
    pub gst_path: String,
    pub source: String,
    pub max_tasks: i32,
    pub inactive_minutes: i32,
    #[serde(rename = "AACBitrateKbps")]
    pub aac_bitrate_kbps: i32,
    #[serde(rename = "AACChannels")]
    pub aac_channels: i32,
    #[serde(rename = "AACSamplerate")]
    pub aac_samplerate: i32,
    pub segment_seconds: i32,
    pub segment_diff: i32,
    pub subtitles: bool,
    pub transcode_h264: bool,
    pub transcode_h265: bool,
    #[serde(rename = "TranscodeAV1")]
    pub transcode_av1: bool,
    #[serde(rename = "TranscodeVP9")]
    pub transcode_vp9: bool,
    #[serde(rename = "TranscodeVP8")]
    pub transcode_vp8: bool,
    #[serde(rename = "TranscodeAVI")]
    pub transcode_avi: bool,
    #[serde(rename = "HDRToSDR")]
    pub hdr_to_sdr: bool,
    pub hardware_acceleration: bool,
    #[serde(rename = "UseGPU")]
    pub use_gpu: bool,
    pub x264_ultrafast: bool,
    pub video_bitrate: i32,
}

impl Default for GStreamerConfig {
    fn default() -> Self {
        let mut conf = Self {
            gst_version: MIN_GST_VERSION,
            gst_path: String::new(),
            source: "stream".to_string(),
            max_tasks: 0,
            inactive_minutes: 5,
            aac_bitrate_kbps: 256,
            aac_channels: 0,
            aac_samplerate: 0,
            segment_seconds: 6,
            segment_diff: 20,
            subtitles: true,
            transcode_h264: false,
            transcode_h265: false,
            transcode_av1: false,
            transcode_vp9: false,
            transcode_vp8: false,
            transcode_avi: false,
            hdr_to_sdr: false,
            hardware_acceleration: true,
            use_gpu: true,
            x264_ultrafast: false,
            video_bitrate: 10_000,
        };
        if cfg!(windows) {
            conf.gst_version = 1.28;
            conf.gst_path = r"C:\Program Files\gstreamer\1.0\mingw_x86_64".to_string();
        }
        conf
    }
}

impl GStreamerConfig {
    /// Normalizes out-of-range fields to safe defaults matching Go `Config.normalized()`.
    pub fn normalized(mut self) -> Self {
        if self.inactive_minutes <= 0 {
            self.inactive_minutes = 5;
        }
        if self.aac_bitrate_kbps <= 0 {
            self.aac_bitrate_kbps = 256;
        }
        if self.aac_channels < 0 {
            self.aac_channels = 0;
        }
        if self.aac_samplerate < 0 {
            self.aac_samplerate = 0;
        }
        if self.max_tasks < 0 {
            self.max_tasks = 0;
        }
        if self.segment_seconds <= 0 {
            self.segment_seconds = 6;
        }
        if self.segment_diff < 0 {
            self.segment_diff = 0;
        }
        if self.video_bitrate <= 0 {
            self.video_bitrate = 10_000;
        }
        if self.gst_version < MIN_GST_VERSION || !self.gst_version.is_finite() {
            self.gst_version = MIN_GST_VERSION;
        }
        let src = self.source.trim().to_ascii_lowercase();
        self.source = if src == "play" {
            "play".to_string()
        } else {
            "stream".to_string()
        };
        self
    }

    /// Validates configuration constraints.
    pub fn validate(&self) -> Result<(), GStreamerError> {
        if self.gst_version < MIN_GST_VERSION || !self.gst_version.is_finite() {
            return Err(GStreamerError::Invalid(format!(
                "GSTVersion must be >= {MIN_GST_VERSION}"
            )));
        }
        if self.source != "stream" && self.source != "play" {
            return Err(GStreamerError::Invalid(
                "Source must be 'stream' or 'play'".to_string(),
            ));
        }
        if self.inactive_minutes <= 0 {
            return Err(GStreamerError::Invalid(
                "InactiveMinutes must be > 0".to_string(),
            ));
        }
        if self.aac_bitrate_kbps <= 0 {
            return Err(GStreamerError::Invalid(
                "AACBitrateKbps must be > 0".to_string(),
            ));
        }
        if self.segment_seconds <= 0 {
            return Err(GStreamerError::Invalid(
                "SegmentSeconds must be > 0".to_string(),
            ));
        }
        if self.video_bitrate <= 0 {
            return Err(GStreamerError::Invalid(
                "VideoBitrate must be > 0".to_string(),
            ));
        }
        Ok(())
    }

    pub fn inactive_duration(&self) -> Duration {
        Duration::from_secs((self.clone().normalized().inactive_minutes as u64) * 60)
    }
}

/// Response payload for `GET /gst/settings`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GStreamerSettingsResponse {
    pub built_in: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<GStreamerConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub defaults: Option<GStreamerConfig>,
}

impl GStreamerSettingsResponse {
    /// Standard stub response matching `gstreamer_settings_stub.go` (`!gst` build).
    pub fn stub() -> Self {
        Self {
            built_in: false,
            config: None,
            defaults: None,
        }
    }

    /// Full response matching `gstreamer_settings.go`.
    pub fn built_in(config: GStreamerConfig) -> Self {
        Self {
            built_in: true,
            config: Some(config.normalized()),
            defaults: Some(GStreamerConfig::default()),
        }
    }
}

/// Request payload for `POST /gst/settings`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GStreamerSettingsRequest {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<GStreamerConfig>,
}

/// Applies an update request against an in-memory config value (matching Go `UpdateGStreamerSettings`).
pub fn apply_settings_request(
    req: GStreamerSettingsRequest,
    read_only: bool,
) -> Result<GStreamerConfig, GStreamerError> {
    if read_only {
        return Err(GStreamerError::ReadOnly);
    }
    match req.action.as_str() {
        "def" => Ok(GStreamerConfig::default().normalized()),
        "set" | "" => {
            let cfg = req.config.ok_or(GStreamerError::ConfigRequired)?;
            Ok(cfg.normalized())
        }
        _ => Err(GStreamerError::UnknownAction),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_and_normalize() {
        let mut cfg = GStreamerConfig::default();
        cfg.inactive_minutes = -1;
        cfg.aac_bitrate_kbps = 0;
        cfg.segment_seconds = 0;
        cfg.video_bitrate = -5;
        cfg.gst_version = 1.0;
        cfg.source = "  PLAY ".into();
        let norm = cfg.normalized();
        assert_eq!(norm.inactive_minutes, 5);
        assert_eq!(norm.aac_bitrate_kbps, 256);
        assert_eq!(norm.segment_seconds, 6);
        assert_eq!(norm.video_bitrate, 10_000);
        assert!((norm.gst_version - MIN_GST_VERSION).abs() < 1e-6);
        assert_eq!(norm.source, "play");
        assert!(norm.validate().is_ok());
    }

    #[test]
    fn test_json_pascal_case_parity() {
        let cfg = GStreamerConfig::default();
        let json = serde_json::to_string(&cfg).unwrap();
        assert!(json.contains("\"GSTVersion\""));
        assert!(json.contains("\"AACBitrateKbps\""));
        assert!(json.contains("\"HDRToSDR\""));
        assert!(json.contains("\"UseGPU\""));
        let reparsed: GStreamerConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(cfg, reparsed);
    }

    #[test]
    fn test_stub_response() {
        let json = serde_json::to_string(&GStreamerSettingsResponse::stub()).unwrap();
        assert_eq!(json, r#"{"built_in":false}"#);
    }

    #[test]
    fn test_apply_settings_request() {
        let err = apply_settings_request(GStreamerSettingsRequest { action: "def".into(), config: None }, true).unwrap_err();
        assert_eq!(err, GStreamerError::ReadOnly);

        let err = apply_settings_request(GStreamerSettingsRequest { action: "set".into(), config: None }, false).unwrap_err();
        assert_eq!(err, GStreamerError::ConfigRequired);

        let err = apply_settings_request(GStreamerSettingsRequest { action: "bad".into(), config: None }, false).unwrap_err();
        assert_eq!(err, GStreamerError::UnknownAction);

        let ok = apply_settings_request(GStreamerSettingsRequest { action: "def".into(), config: None }, false).unwrap();
        assert_eq!(ok.source, "stream");
    }
}
