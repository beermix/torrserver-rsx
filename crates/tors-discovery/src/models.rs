//! Shared search result models matching TorrServer `server/rutor/models/torrentDetails.go`.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub const CAT_MOVIE: &str = "Movie";
pub const CAT_SERIES: &str = "Series";
pub const CAT_DOC_MOVIE: &str = "DocMovie";
pub const CAT_DOC_SERIES: &str = "DocSeries";
pub const CAT_CARTOON_MOVIE: &str = "CartoonMovie";
pub const CAT_CARTOON_SERIES: &str = "CartoonSeries";
pub const CAT_TV_SHOW: &str = "TVShow";
pub const CAT_ANIME: &str = "Anime";

pub const Q_LOWER: i32 = 0;
pub const Q_WEBDL_720: i32 = 100;
pub const Q_BDRIP_720: i32 = 101;
pub const Q_BDRIP_HEVC_720: i32 = 102;
pub const Q_WEBDL_1080: i32 = 200;
pub const Q_BDRIP_1080: i32 = 201;
pub const Q_BDRIP_HEVC_1080: i32 = 202;
pub const Q_BDREMUX_1080: i32 = 203;
pub const Q_WEBDL_SDR_2160: i32 = 300;
pub const Q_WEBDL_HDR_2160: i32 = 301;
pub const Q_WEBDL_DV_2160: i32 = 302;
pub const Q_BDRIP_SDR_2160: i32 = 303;
pub const Q_BDRIP_HDR_2160: i32 = 304;
pub const Q_BDRIP_DV_2160: i32 = 305;
pub const Q_UHD_BDREMUX_SDR: i32 = 306;
pub const Q_UHD_BDREMUX_HDR: i32 = 307;
pub const Q_UHD_BDREMUX_DV: i32 = 308;

pub const Q_UNKNOWN: i32 = 0;
pub const Q_A: i32 = 1;
pub const Q_L1: i32 = 100;
pub const Q_L2: i32 = 101;
pub const Q_L: i32 = 102;
pub const Q_LS: i32 = 103;
pub const Q_P1: i32 = 200;
pub const Q_P2: i32 = 201;
pub const Q_P: i32 = 202;
pub const Q_PS: i32 = 203;
pub const Q_D: i32 = 300;
pub const Q_LICENSE: i32 = 301;

/// Exact PascalCase JSON representation matching Go `models.TorrentDetails`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TorrentDetails {
    #[serde(rename = "Title", default)]
    pub title: String,
    #[serde(rename = "Name", default)]
    pub name: String,
    #[serde(rename = "Names", default)]
    pub names: Vec<String>,
    #[serde(rename = "Categories", default)]
    pub categories: String,
    #[serde(rename = "Size", default)]
    pub size: String,
    #[serde(rename = "CreateDate", default = "Utc::now")]
    pub create_date: DateTime<Utc>,
    #[serde(rename = "Tracker", default)]
    pub tracker: String,
    #[serde(rename = "Link", default)]
    pub link: String,
    #[serde(rename = "Year", default)]
    pub year: i32,
    #[serde(rename = "Peer", default)]
    pub peer: i32,
    #[serde(rename = "Seed", default)]
    pub seed: i32,
    #[serde(rename = "Magnet", default)]
    pub magnet: String,
    #[serde(rename = "Hash", default)]
    pub hash: String,
    #[serde(rename = "IMDBID", default)]
    pub imdb_id: String,
    #[serde(rename = "VideoQuality", default)]
    pub video_quality: i32,
    #[serde(rename = "AudioQuality", default)]
    pub audio_quality: i32,
}

impl TorrentDetails {
    pub fn get_names(&self) -> String {
        self.names.join(" ")
    }
}
