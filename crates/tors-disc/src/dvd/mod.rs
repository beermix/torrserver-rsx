pub mod detect;
pub mod ifo;

pub use detect::detect_dvd;
pub use ifo::{
    parse_vmg_ifo, parse_vts_ifo, CellRange, Pgc, VmgTitleInfo, DVD_SECTOR_SIZE, MAX_IFO_FILE_SIZE,
};
