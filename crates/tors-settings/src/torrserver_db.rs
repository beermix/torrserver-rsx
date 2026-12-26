//! Abstract key-value database trait matching Go `settings.TorrServerDB`.

/// Hierarchical key-value store addressed by `xpath` (bucket path, e.g. `"Settings"`,
/// `"Torrents"`, `"Viewed"`, `"DiscCache"`, or `"a/b"`) and entry `name`.
pub trait TorrServerDb: Send + Sync + 'static {
    /// Closes the database handle if needed. Safe to call multiple times.
    fn close_db(&self);

    /// Returns a copy of the stored bytes for `(xpath, name)`, or `None` if absent.
    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>>;

    /// Stores `value` under `(xpath, name)`.
    fn set(&self, xpath: &str, name: &str, value: &[u8]);

    /// Lists all entry names stored directly under `xpath`.
    fn list(&self, xpath: &str) -> Vec<String>;

    /// Removes the entry `(xpath, name)` if present.
    fn rem(&self, xpath: &str, name: &str);

    /// Removes all entries stored under `xpath`.
    fn clear(&self, xpath: &str);
}
