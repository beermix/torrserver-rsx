//! `DiscCache` bucket helpers matching Go `settings/disccache.go`.

use crate::torrserver_db::TorrServerDb;

/// Bucket name used to persist serialized `DiscPlan` JSON separately from `TorrentDB.Data`.
pub const DISC_CACHE_BUCKET: &str = "DiscCache";

/// Returns the cached serialized `DiscPlan` JSON for `info_hash`, or `None` when absent.
pub fn get_disc_cache(db: &dyn TorrServerDb, hash: &str) -> Option<Vec<u8>> {
    if hash.is_empty() {
        return None;
    }
    db.get(DISC_CACHE_BUCKET, hash)
}

/// Stores a serialized `DiscPlan` JSON under `DiscCache` without touching `TorrentDb.data`.
pub fn set_disc_cache(db: &dyn TorrServerDb, hash: &str, data: &[u8], read_only: bool) {
    if read_only || hash.is_empty() || data.is_empty() {
        return;
    }
    db.set(DISC_CACHE_BUCKET, hash, data);
}

/// Removes the cached `DiscPlan` for `info_hash`.
pub fn rem_disc_cache(db: &dyn TorrServerDb, hash: &str, read_only: bool) {
    if read_only || hash.is_empty() {
        return;
    }
    db.rem(DISC_CACHE_BUCKET, hash);
}
