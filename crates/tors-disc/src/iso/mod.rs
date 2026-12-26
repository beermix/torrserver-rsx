pub mod iso9660;
pub mod iso_fs;
pub mod udf;

use async_trait::async_trait;

use crate::error::DiscError;

pub const ISO_SECTOR_SIZE: u64 = 2048;

/// Internal random-access byte reader over a single `.iso` image.
#[async_trait]
pub trait IsoBlockSource: Send + Sync {
    fn total_size(&self) -> u64;
    async fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>, DiscError>;
}

/// Resolved file or directory entry inside an `.iso` image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsoEntry {
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    /// Physical byte extents `(iso_byte_offset, byte_len)` inside the `.iso` file.
    pub extents: Vec<(u64, u64)>,
    /// Optional inline bytes (e.g. UDF `icb_flags & 7 == 3`).
    pub inline_data: Option<Vec<u8>>,
}

pub use iso9660::Iso9660Volume;
pub use iso_fs::IsoFs;
pub use udf::UdfVolume;
