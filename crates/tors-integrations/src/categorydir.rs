//! Virtual filesystem category & duplicate-title naming helpers.
//!
//! Port of TorrServer `server/torrfs/categorydir.go`.

use std::collections::HashMap;

/// Minimal torrent metadata required by virtual directory naming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsTorrentMeta {
    pub hash: String,
    pub title: String,
    pub category: String,
}

/// Replaces path separators and characters invalid in filenames with `_`.
pub fn sanitize_name(name: &str) -> String {
    name.trim()
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\0' => '_',
            other => other,
        })
        .collect::<String>()
        .trim_matches([' ', '.'])
        .to_string()
}

/// Returns the sanitized category folder name, defaulting to `"other"`.
pub fn category_name(category: &str) -> String {
    let cleaned = sanitize_name(category);
    if cleaned.is_empty() {
        "other".to_string()
    } else {
        cleaned
    }
}

/// Returns the sanitized torrent folder name, falling back to the infohash.
pub fn torrent_name(t: &FsTorrentMeta) -> String {
    let cleaned = sanitize_name(&t.title);
    if cleaned.is_empty() {
        t.hash.clone()
    } else {
        cleaned
    }
}

/// Names the directory of each torrent. Torrents whose sanitized titles collide
/// get the first 8 characters of their infohash appended (`"Name [11000000]"`).
///
/// Mirrors Go `torrfs.torrentNames`.
pub fn torrent_names(torrs: &[FsTorrentMeta]) -> Vec<String> {
    let mut names: Vec<String> = Vec::with_capacity(torrs.len());
    let mut counts: HashMap<String, usize> = HashMap::with_capacity(torrs.len());

    for t in torrs {
        let name = torrent_name(t);
        *counts.entry(name.clone()).or_insert(0) += 1;
        names.push(name);
    }

    for (i, t) in torrs.iter().enumerate() {
        if counts.get(&names[i]).copied().unwrap_or(0) > 1 {
            let prefix_len = t.hash.len().min(8);
            names[i] = format!("{} [{}]", names[i], &t.hash[..prefix_len]);
        }
    }

    names
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tor(title: &str, hash_lead: &str) -> FsTorrentMeta {
        FsTorrentMeta {
            hash: format!("{hash_lead}{}", "0".repeat(40 - hash_lead.len())),
            title: title.to_string(),
            category: "movie".to_string(),
        }
    }

    #[test]
    fn test_torrent_names_tell_duplicate_titles_apart() {
        let torrs = vec![
            tor("Same", "11"),
            tor("Other", "22"),
            tor("Same", "33"),
            tor("a/b", "44"),
            tor("a_b", "55"),
        ];
        let want = vec![
            "Same [11000000]",
            "Other",
            "Same [33000000]",
            "a_b [44000000]",
            "a_b [55000000]",
        ];
        assert_eq!(torrent_names(&torrs), want);
    }

    #[test]
    fn test_category_name_fallback() {
        assert_eq!(category_name(""), "other");
        assert_eq!(category_name("   "), "other");
        assert_eq!(category_name("tv/shows"), "tv_shows");
    }
}
