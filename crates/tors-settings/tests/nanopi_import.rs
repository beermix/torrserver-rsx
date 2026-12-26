//! Integration test importing the real NanoPi `config.db` (`bbolt` v2) snapshot.
//!
//! Gracefully skips if the snapshot file does not exist on the host machine.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use tors_settings::{
    read_bbolt_file, read_viewed_indexes, BtSets, SettingsStore, TorrentDb, BBOLT_FILENAME,
    REDB_FILENAME,
};

const NANOPI_DB_ENV: &str = "TORRSERVER_CONFIG_DB";

const BLACK_HAWK_DOWN_HASH: &str = "b78ce278fc8f1b7e57d95b09f0a9629fdf8a6af8";

fn temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("tors_nanopi_{tag}_{nanos}"));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn nanopi_config_db_reads_and_auto_imports_losslessly() {
    let Ok(db_path) = std::env::var(NANOPI_DB_ENV) else {
        eprintln!("Skipping nanopi_config_db test: set {NANOPI_DB_ENV} to a config.db snapshot path");
        return;
    };
    let src = Path::new(&db_path);
    if !src.exists() {
        eprintln!("Skipping nanopi_config_db test: file not found at {db_path}");
        return;
    }

    let before_meta = fs::metadata(src).unwrap();
    let before_len = before_meta.len();
    let before_mtime = before_meta.modified().ok();

    // 1. Direct read-only bbolt parse
    let root = read_bbolt_file(src).expect("failed to parse nanopi_config.db");

    // Settings bucket
    let settings_bucket = root.bucket_str("Settings").expect("missing Settings bucket");
    let bt_raw = settings_bucket
        .get_str("BitTorr")
        .expect("missing Settings/BitTorr");
    let sets = BtSets::from_json_bytes_migrated(bt_raw).expect("failed to parse BitTorr JSON");
    assert_eq!(sets.cache_size, 524_288_000, "CacheSize mismatch");
    assert_eq!(sets.connections_limit, 180, "ConnectionsLimit mismatch");
    assert_eq!(sets.peers_listen_port, 2022, "PeersListenPort mismatch");
    assert!(sets.enable_virtual_discs, "EnableVirtualDiscs should default to true");
    assert!(!sets.show_raw_disc_files, "ShowRawDiscFiles should default to false");

    // Torrents bucket: every entry must parse cleanly
    let torrents_bucket = root.bucket_str("Torrents").expect("missing Torrents bucket");
    assert!(!torrents_bucket.entries.is_empty(), "expected torrents in snapshot");
    let mut found_bhd = false;
    for (k, v) in &torrents_bucket.entries {
        let key_str = std::str::from_utf8(k).expect("torrent key should be valid utf-8");
        let parsed = TorrentDb::from_json_bytes(v, Some(key_str))
            .unwrap_or_else(|e| panic!("failed to parse Torrents/{key_str}: {e}"));
        if key_str.eq_ignore_ascii_case(BLACK_HAWK_DOWN_HASH) {
            assert!(!parsed.data.is_empty(), "Black Hawk Down must retain intact data");
            found_bhd = true;
        }
    }
    assert!(found_bhd, "Black Hawk Down ({BLACK_HAWK_DOWN_HASH}) not found in Torrents");

    // Viewed bucket: every entry must parse (supports both {"1":123.4} and legacy {"1":{}})
    if let Some(viewed_bucket) = root.bucket_str("Viewed") {
        for (k, v) in &viewed_bucket.entries {
            let key_str = std::str::from_utf8(k).expect("viewed key should be valid utf-8");
            let parsed_map = read_viewed_indexes(Some(v));
            if !v.is_empty() && v != b"{}" {
                let raw_json: serde_json::Value = serde_json::from_slice(v)
                    .unwrap_or_else(|e| panic!("invalid JSON in Viewed/{key_str}: {e}"));
                if let Some(obj) = raw_json.as_object() {
                    assert_eq!(
                        parsed_map.len(),
                        obj.len(),
                        "Viewed/{key_str} dropped entries during parse"
                    );
                }
            }
        }
    }

    // 2. Copy into temp dir and test SettingsStore auto-import -> torsserver.redb
    let dir = temp_dir("autoimport");
    let copied_bbolt = dir.join(BBOLT_FILENAME);
    fs::copy(src, &copied_bbolt).unwrap();
    let copy_before = fs::read(&copied_bbolt).unwrap();

    let store = SettingsStore::init(&dir, false, false).expect("SettingsStore::init failed");
    assert!(dir.join(REDB_FILENAME).exists(), "torsserver.redb should be created");

    let loaded_sets = store.btsets();
    assert_eq!(loaded_sets.cache_size, 524_288_000);
    assert_eq!(loaded_sets.connections_limit, 180);
    assert_eq!(loaded_sets.peers_listen_port, 2022);

    let bhd = store
        .get_torrent(BLACK_HAWK_DOWN_HASH)
        .expect("Black Hawk Down missing after auto-import");
    assert!(!bhd.data.is_empty(), "Black Hawk Down data missing after auto-import");

    let loaded_torrents = store.list_torrents();
    assert_eq!(
        loaded_torrents.len(),
        torrents_bucket.entries.len(),
        "torrent count mismatch after auto-import"
    );

    // Ensure copied config.db was NEVER modified byte-for-byte
    let copy_after = fs::read(&copied_bbolt).unwrap();
    assert_eq!(copy_before, copy_after, "config.db was mutated during import!");

    // Reopen from torsserver.redb and verify persistence
    store.close();
    let store2 = SettingsStore::init(&dir, false, false).expect("second SettingsStore::init failed");
    assert_eq!(store2.btsets().cache_size, 524_288_000);
    assert_eq!(store2.list_torrents().len(), torrents_bucket.entries.len());
    store2.close();

    // Ensure original snapshot file was never modified
    let after_meta = fs::metadata(src).unwrap();
    assert_eq!(after_meta.len(), before_len);
    assert_eq!(after_meta.modified().ok(), before_mtime);

    let _ = fs::remove_dir_all(&dir);
}
