//! Disk cache cleanup matching Go `server/server.go` `cleanCache()`.
//!
//! Only directories whose names are exact 40-character hexadecimal infohashes are ever removed,
//! protecting user folders (e.g. a 40-character movie directory on a USB drive root).

use std::fs;
use std::path::Path;

use tors_settings::SettingsStore;

/// Returns `true` if `name` is exactly 40 ASCII hexadecimal characters.
pub fn is_info_hash_name(name: &str) -> bool {
    name.len() == 40 && name.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Removes unused disk cache subdirectories under `BTsets.TorrentsSavePath`.
pub fn clean_cache(store: &SettingsStore) {
    let sets = store.btsets();
    if !sets.use_disk || sets.torrents_save_path.is_empty() || sets.torrents_save_path == "/" {
        return;
    }

    let save_path = Path::new(&sets.torrents_save_path);
    let Ok(entries) = fs::read_dir(save_path) else {
        return;
    };

    let saved_hashes: Vec<String> = store
        .list_torrents()
        .into_iter()
        .map(|t| t.hash_hex())
        .collect();

    tracing::info!("Remove unused cache in dir: {}", save_path.display());
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !is_info_hash_name(name_str) {
            continue;
        }

        let should_delete = if sets.remove_cache_on_drop {
            true
        } else {
            let lower = name_str.to_lowercase();
            !saved_hashes.iter().any(|h| h == &lower)
        };

        if should_delete {
            tracing::info!("Remove unused cache: {name_str}");
            remove_all_files(&entry.path());
        }
    }
}

fn remove_all_files(path: &Path) {
    if let Ok(entries) = fs::read_dir(path) {
        for e in entries.flatten() {
            let _ = fs::remove_file(e.path());
        }
    }
    let _ = fs::remove_dir(path);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tors_settings::TorrentDb;

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("tors_cleancache_{tag}_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn clean_cache_removes_only_stale_hash_folders() {
        let db_dir = temp_dir("db");
        let cache_dir = temp_dir("cache");
        let store = SettingsStore::init(&db_dir, false, false).unwrap();

        let mut sets = store.btsets();
        sets.use_disk = true;
        sets.torrents_save_path = cache_dir.to_string_lossy().into_owned();
        sets.remove_cache_on_drop = false;
        store.set_btsets(sets);

        let saved_hash = "0123456789abcdef0123456789abcdef01234567";
        store.add_torrent(TorrentDb {
            info_hash: saved_hash.to_string(),
            ..Default::default()
        });

        let mk = |name: &str| {
            let dir = cache_dir.join(name);
            fs::create_dir_all(&dir).unwrap();
            let file = dir.join("0");
            fs::write(&file, b"x").unwrap();
            file
        };

        let stale = mk("fedcba9876543210fedcba9876543210fedcba98");
        let kept = mk(saved_hash);
        // 40 chars, NOT hex (contains '.' and 'I' etc.)
        let user = mk("Interstellar.2014.2160p.UHD.BluRay.x265A");
        assert_eq!("Interstellar.2014.2160p.UHD.BluRay.x265A".len(), 40);

        clean_cache(&store);

        assert!(!stale.exists(), "cache of an unsaved torrent was not removed");
        assert!(kept.exists(), "cache of a saved torrent was removed");
        assert!(user.exists(), "a user folder with a 40-character name was emptied");

        store.close();
        let _ = fs::remove_dir_all(&db_dir);
        let _ = fs::remove_dir_all(&cache_dir);
    }
}
