use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;

use crate::error::DiscError;
use crate::fs::DiscFs;
use crate::iso::iso9660::Iso9660Volume;
use crate::iso::udf::UdfVolume;
use crate::iso::{IsoBlockSource, IsoEntry};
use crate::torrent_fs::{clean_rel_path, TorrentFileSource};
use crate::types::{normalize_path, ByteExtent};

const BLOCK_CACHE_MAX_ENTRIES: usize = 512;

/// Cached random-access reader over a single `.iso` torrent file, using the
/// `TorrentFileSource::is_piece_complete` fast-path to avoid reader storms.
struct CachedIsoSource {
    src: Arc<dyn TorrentFileSource>,
    iso_path: String,
    iso_size: u64,
    cache: Mutex<HashMap<(u64, usize), Vec<u8>>>,
}

impl CachedIsoSource {
    fn new(src: Arc<dyn TorrentFileSource>, iso_path: String, iso_size: u64) -> Self {
        Self {
            src,
            iso_path,
            iso_size,
            cache: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl IsoBlockSource for CachedIsoSource {
    fn total_size(&self) -> u64 {
        self.iso_size
    }

    async fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>, DiscError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| DiscError::InvalidFormat("iso: read offset overflow".into()))?;
        if end > self.iso_size {
            return Err(DiscError::InvalidFormat(format!(
                "iso: read [{offset}, {end}) exceeds image size {}",
                self.iso_size
            )));
        }

        // Cache small metadata reads (<= 64 KiB) so repeated directory/FE lookups hit RAM.
        let cacheable = len <= 64 * 1024;
        if cacheable {
            if let Some(hit) = self.cache.lock().get(&(offset, len)) {
                return Ok(hit.clone());
            }
        }

        let data = if self.src.is_piece_complete(&self.iso_path, offset, len as u64) {
            match self.src.read_complete_range(&self.iso_path, offset, len) {
                Ok(buf) => buf,
                Err(_) => self.src.read_range(&self.iso_path, offset, len).await?,
            }
        } else {
            self.src.read_range(&self.iso_path, offset, len).await?
        };

        if cacheable {
            let mut guard = self.cache.lock();
            if guard.len() >= BLOCK_CACHE_MAX_ENTRIES {
                guard.clear();
            }
            guard.insert((offset, len), data.clone());
        }
        Ok(data)
    }
}

enum IsoBackend {
    Udf(UdfVolume),
    Iso9660(Iso9660Volume),
}

/// `DiscFs` implementation over a single `.iso` torrent file (UDF 1.02/2.50/2.60 or
/// ISO 9660 + Joliet + Rock Ridge).
///
/// Exposes physical `ByteExtent` lists pointing straight into the `.iso` byte ranges
/// so `ExtentSliceReader`, `MultiClipTSReadSeeker`, and `MultiVOBReadSeeker` stream
/// directly from the `.iso` with zero extra buffering or copies.
pub struct IsoFs {
    iso_path: String,
    root_prefix: String,
    source: CachedIsoSource,
    backend: IsoBackend,
}

impl IsoFs {
    /// Opens an `.iso` file from `src`, trying UDF first (required for BD-ISO >4 GB
    /// and hybrid DVD-ISO) and falling back to ISO 9660 (Joliet / Rock Ridge).
    pub async fn open(
        src: Arc<dyn TorrentFileSource>,
        iso_path: impl Into<String>,
        iso_size: u64,
        root_prefix: &str,
    ) -> Result<Self, DiscError> {
        let iso_path = iso_path.into();
        let mut root = normalize_path(root_prefix);
        if !root.is_empty() && !root.ends_with('/') {
            root.push('/');
        }
        let source = CachedIsoSource::new(src, iso_path.clone(), iso_size);

        let backend = match UdfVolume::open(&source).await {
            Ok(udf) => IsoBackend::Udf(udf),
            Err(udf_err) => match Iso9660Volume::open(&source).await {
                Ok(iso) => IsoBackend::Iso9660(iso),
                Err(iso_err) => {
                    return Err(DiscError::InvalidFormat(format!(
                        "iso: neither UDF ({udf_err}) nor ISO9660 ({iso_err}) recognized"
                    )));
                }
            },
        };

        Ok(Self {
            iso_path,
            root_prefix: root,
            source,
            backend,
        })
    }

    /// Returns `"udf"` or `"iso9660"` depending on the detected filesystem.
    pub fn backend_name(&self) -> &'static str {
        match &self.backend {
            IsoBackend::Udf(_) => "udf",
            IsoBackend::Iso9660(_) => "iso9660",
        }
    }

    /// Reports whether the UDF backend fell back to `MetadataMirrorFileLocation`.
    pub fn used_metadata_mirror(&self) -> bool {
        match &self.backend {
            IsoBackend::Udf(u) => u.used_metadata_mirror(),
            IsoBackend::Iso9660(_) => false,
        }
    }

    async fn resolve(&self, rel_path: &str) -> Result<IsoEntry, DiscError> {
        let cleaned = clean_rel_path(rel_path);
        match &self.backend {
            IsoBackend::Udf(u) => u.resolve_path(&self.source, &cleaned).await,
            IsoBackend::Iso9660(iso) => iso.resolve_path(&self.source, &cleaned).await,
        }
    }
}

#[async_trait]
impl DiscFs for IsoFs {
    fn root_prefix(&self) -> &str {
        &self.root_prefix
    }

    async fn list_dir(&self, rel_path: &str) -> Result<Vec<String>, DiscError> {
        let cleaned = clean_rel_path(rel_path);
        match &self.backend {
            IsoBackend::Udf(u) => u.list_dir(&self.source, &cleaned).await,
            IsoBackend::Iso9660(iso) => iso.list_dir(&self.source, &cleaned).await,
        }
    }

    async fn list_files(&self) -> Result<Vec<String>, DiscError> {
        match &self.backend {
            IsoBackend::Udf(u) => u.list_all_files(&self.source).await,
            IsoBackend::Iso9660(iso) => iso.list_all_files(&self.source).await,
        }
    }

    async fn file_size(&self, rel_path: &str) -> Result<u64, DiscError> {
        let entry = self.resolve(rel_path).await?;
        if entry.is_dir {
            return Err(DiscError::NotFound(rel_path.to_string()));
        }
        Ok(entry.size)
    }

    async fn read_file(&self, rel_path: &str, max_size: u64) -> Result<Vec<u8>, DiscError> {
        let entry = self.resolve(rel_path).await?;
        if entry.is_dir {
            return Err(DiscError::NotFound(rel_path.to_string()));
        }
        if max_size > 0 && entry.size > max_size {
            return Err(DiscError::SizeLimitExceeded(format!(
                "iso file {rel_path} size {} exceeds limit {max_size}",
                entry.size
            )));
        }
        if let Some(inline) = entry.inline_data {
            return Ok(inline);
        }
        if entry.size == 0 {
            return Ok(Vec::new());
        }

        let mut out = Vec::with_capacity(entry.size as usize);
        let mut remaining = entry.size;
        for (off, len) in entry.extents {
            if remaining == 0 {
                break;
            }
            let take = len.min(remaining) as usize;
            let chunk = self.source.read_at(off, take).await?;
            out.extend_from_slice(&chunk);
            remaining -= take as u64;
        }
        Ok(out)
    }

    async fn extents(&self, rel_path: &str) -> Result<Vec<ByteExtent>, DiscError> {
        let entry = self.resolve(rel_path).await?;
        if entry.is_dir {
            return Err(DiscError::NotFound(rel_path.to_string()));
        }
        Ok(entry
            .extents
            .into_iter()
            .map(|(offset, length)| ByteExtent {
                file_path: self.iso_path.clone(),
                offset,
                length,
            })
            .collect())
    }
}
