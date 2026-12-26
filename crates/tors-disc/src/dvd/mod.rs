pub mod detect;
pub mod ifo;

pub use detect::{detect_dvd, detect_dvd_with_title};
pub use ifo::{
    parse_vmg_ifo, parse_vts_ifo, parse_vts_media_info, CellRange, Pgc, VmgTitleInfo,
    VtsMediaInfo, DVD_SECTOR_SIZE, MAX_IFO_FILE_SIZE,
};
