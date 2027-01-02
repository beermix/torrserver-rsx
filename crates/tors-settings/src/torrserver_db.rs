//! Abstract key-value database trait matching Go `settings.TorrServerDB`.

use anyhow::Result;

/// Hierarchical key-value store addressed by `xpath` (bucket path, e.g. `"Settings"`,
/// `"Torrents"`, `"Viewed"`, `"DiscCache"`, or `"a/b"`) and entry `name`.
pub trait TorrServerDb: Send + Sync + 'static {
    /// Closes the database handle if needed. Safe to call multiple times.
    fn close_db(&self);

    /// Returns a copy of the stored bytes for `(xpath, name)`, or `None` if absent.
    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>>;

    /// Stores `value` under `(xpath, name)`.
    fn set(&self, xpath: &str, name: &str, value: &[u8]) -> Result<()>;

    /// Stores multiple `(name, value)` entries under `xpath` in a single atomic batch when supported.
    fn set_many(&self, xpath: &str, entries: &[(&str, &[u8])]) -> Result<()> {
        for (name, value) in entries {
            self.set(xpath, name, value)?;
        }
        Ok(())
    }

    /// Lists all entry names stored directly under `xpath`.
    fn list(&self, xpath: &str) -> Vec<String>;

    /// Removes the entry `(xpath, name)` if present. Returns `Ok(true)` if an entry was removed.
    fn rem(&self, xpath: &str, name: &str) -> Result<bool>;

    /// Removes multiple entries under `xpath` in a single atomic batch when supported.
    /// Returns the number of entries actually removed.
    fn rem_many(&self, xpath: &str, names: &[&str]) -> Result<usize> {
        let mut removed = 0usize;
        for name in names {
            if self.rem(xpath, name)? {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Removes all entries stored under `xpath`.
    fn clear(&self, xpath: &str) -> Result<()>;
}
