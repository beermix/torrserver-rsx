//! HTTP Basic Auth account store (`accs.db`) matching Go `server/web/auth/auth.go`.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;

/// Filename of the JSON account map (`user -> password`).
pub const ACCS_FILENAME: &str = "accs.db";

/// Immutable credential list loaded from `accs.db`.
#[derive(Debug, Clone, Default)]
pub struct AuthStore {
    pairs: Vec<(String, String)>, // (authorization_header_value, username)
}

impl AuthStore {
    /// Loads `dir/accs.db` if present. Returns `None` when the file does not exist or fails
    /// to read/parse (matching Go `getAccounts()`).
    pub fn load_from_dir(dir: &Path) -> Option<Self> {
        let path = dir.join(ACCS_FILENAME);
        let buf = fs::read(&path).ok()?;
        let map: HashMap<String, String> = match serde_json::from_slice(&buf) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("Error parse {}: {e}", path.display());
                return None;
            }
        };
        Some(Self::from_accounts(&map))
    }

    /// Builds an [`AuthStore`] from a `user -> password` map.
    pub fn from_accounts(accounts: &HashMap<String, String>) -> Self {
        let pairs = accounts
            .iter()
            .map(|(user, pass)| (authorization_header(user, pass), user.clone()))
            .collect();
        Self { pairs }
    }

    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    pub fn len(&self) -> usize {
        self.pairs.len()
    }

    /// Searches for a matching `Authorization` header value using constant-time byte comparison.
    pub fn search_credential<'a>(&'a self, auth_header: &str) -> Option<&'a str> {
        if auth_header.is_empty() {
            return None;
        }
        let target = auth_header.as_bytes();
        let mut matched: Option<&'a str> = None;
        for (expected, user) in &self.pairs {
            if constant_time_eq(expected.as_bytes(), target) {
                matched = Some(user.as_str());
            }
        }
        matched
    }
}

/// Formats a Basic `Authorization` header value (`"Basic <base64(user:password)>"`).
pub fn authorization_header(user: &str, password: &str) -> String {
    let raw = format!("{user}:{password}");
    format!("Basic {}", BASE64_STANDARD.encode(raw.as_bytes()))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_store_matches_credentials() {
        let mut map = HashMap::new();
        map.insert("admin".to_string(), "secret".to_string());
        map.insert("tv".to_string(), "pass123".to_string());
        let store = AuthStore::from_accounts(&map);

        let hdr = authorization_header("admin", "secret");
        assert_eq!(store.search_credential(&hdr), Some("admin"));
        assert_eq!(store.search_credential("Basic d3Jvbmc6cGFzcw=="), None);
        assert_eq!(store.search_credential(""), None);
    }
}
