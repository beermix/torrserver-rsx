//! Virtual disc engine: `DiscFs` (`TorrentDirFs` + `IsoFs` UDF 1.02/2.50/2.60 & ISO9660),
//! BDMV `MPLS`/`CLPI` + Play-All guard + ScreenPass, 192B->188B MPEG-TS rebaser,
//! DVD `VIDEO_TS` `IFO`/VOB, and multi-disc `DiscPlan` resolver.

pub mod bdmv;
pub mod dvd;
pub mod error;
pub mod extent_reader;
pub mod fs;
pub mod iso;
pub mod naming;
pub mod resolver;
pub mod torrent_fs;
pub mod ts_rebaser;
pub mod types;
pub mod vob_reader;

pub use error::DiscError;
pub use extent_reader::ExtentSliceReader;
pub use fs::{
    DiscFs, FileOpener, FileReader, ReaderMetrics, VirtualStreamReader, DEFAULT_STREAM_READAHEAD,
};
pub use iso::{Iso9660Volume, IsoFs, UdfVolume};
pub use resolver::{
    deserialize_disc_plan, open_virtual_reader, open_virtual_reader_with_options, resolve_torrent,
    serialize_disc_plan,
};
pub use torrent_fs::{find_disc_roots, DiscRoots, TorrentDirFs, TorrentFileSource};
pub use ts_rebaser::{decode_pcr_base, decode_pts_dts, MultiClipTSReadSeeker};
pub use types::{
    build_file_stats, compare_strings, compare_strings_lt, format_duration, is_hidden_path,
    normalize_path, resolve_file_index, ByteExtent, ClipSegment, DiscKind, DiscPlan, FileStat,
    RawFile, StreamMode, VirtualEntry, CURRENT_SCHEMA_VERSION, ID_BASE_BDMV, ID_BASE_DVD,
    ID_BASE_ISO, ID_DISC_STRIDE,
};
pub use vob_reader::MultiVOBReadSeeker;
