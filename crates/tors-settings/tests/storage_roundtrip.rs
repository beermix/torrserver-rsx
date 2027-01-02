//! Tests for `SettingsStore`, `RedbStore` v2, `JsonDb`, `XPathDbRouter`, `DiscCache`,
//! `Viewed` (including cascade delete, debounce/flush, orphan pruning), and storage switching.

use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Serializes `SettingsStore::init` calls against the `TS_MIGRATION_MODE` env-var test.
static INIT_ENV_LOCK: Mutex<()> = Mutex::new(());

fn init_store(dir: &std::path::Path, read_only: bool) -> Arc<SettingsStore> {
    let _g = INIT_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    SettingsStore::init(dir, read_only).unwrap()
}

use tors_settings::{
    is_json_equal, merge_viewed_data_simple, migrate_single, CompactionMode, JsonDb, RedbStore,
    SettingsStore, TorrentDb, TorrentMeta, TorrServerDb, Viewed, XPathDbRouter, REDB_FILENAME,
};

fn temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("tors_storage_{tag}_{nanos}"));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn sample_info_bytes(name: &str, len: u64) -> Vec<u8> {
    let piece_len = 16384u64;
    let count = len.div_ceil(piece_len) as usize;
    let pieces = vec![0x33u8; count * 20];
    let mut info = Vec::new();
    info.extend_from_slice(
        format!(
            "d6:lengthi{len}e4:name{}:{name}12:piece lengthi{piece_len}e6:pieces{}:",
            name.len(),
            pieces.len()
        )
        .as_bytes(),
    );
    info.extend_from_slice(&pieces);
    info.push(b'e');
    info
}

#[test]
fn router_longest_prefix_replace_and_default_route() {
    let dir = temp_dir("router");
    let db1: Arc<dyn TorrServerDb> =
        Arc::new(RedbStore::open(dir.join(REDB_FILENAME), false).unwrap());
    let db2: Arc<dyn TorrServerDb> = Arc::new(JsonDb::new(&dir));

    let router = XPathDbRouter::new();
    router.register_route(db1.clone(), "Torrents").unwrap();
    router.register_route(db2.clone(), "Settings").unwrap();
    assert!(router.register_route(db2.clone(), "settings").is_err());

    router
        .set("Settings", "BitTorr", br#"{"CacheSize":123}"#)
        .unwrap();
    router.set("Torrents", "abc", br#"{"title":"T"}"#).unwrap();
    router.set("UnknownBucket", "k", b"v").unwrap();

    assert!(db2.get("Settings", "BitTorr").is_some());
    assert!(db1.get("Torrents", "abc").is_some());
    // Default route points to first registered DB (db1)
    assert_eq!(db1.get("UnknownBucket", "k").as_deref(), Some(&b"v"[..]));

    // Live route replacement
    router.replace_route(db1.clone(), "Settings");
    router
        .set("Settings", "BitTorr", br#"{"CacheSize":456}"#)
        .unwrap();
    assert!(
        String::from_utf8(db1.get("Settings", "BitTorr").unwrap())
            .unwrap()
            .contains("456")
    );

    router.close_db();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn settings_store_torrents_viewed_disccache_cascade_and_migration() {
    let dir = temp_dir("store");
    let store = init_store(&dir, false);
    assert!(store.btsets().enable_virtual_discs);
    assert!(!store.btsets().show_raw_disc_files);

    // Torrents sorted by timestamp descending, file_stats hydrated even with LAMPA data
    let h1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let h2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let info1 = sample_info_bytes("OldMovie.mkv", 32768);
    let mut t1 = TorrentDb {
        info_hash: h1.to_uppercase(),
        title: "Old".into(),
        data: r#"{"lampa":true,"movie":{"id":1}}"#.into(),
        timestamp: 10,
        ..Default::default()
    };
    t1.set_info_bytes(&info1);
    store.add_torrent(t1).unwrap();

    store
        .add_torrent(TorrentDb {
            info_hash: h2.into(),
            title: "New".into(),
            timestamp: 20,
            ..Default::default()
        })
        .unwrap();

    let metas = store.list_torrent_metas();
    assert_eq!(metas.len(), 2);
    assert_eq!(metas[0].title, "New");
    assert_eq!(metas[1].title, "Old");
    assert_eq!(metas[1].name, "OldMovie.mkv");
    assert_eq!(metas[1].file_stats.len(), 1);
    assert_eq!(metas[1].file_stats[0].path, "OldMovie.mkv");
    assert_eq!(store.get_torrent_info_bytes(h1), Some(info1));

    // Viewed respects TrackTimecode and normalizes hashes
    store
        .set_viewed(&Viewed {
            hash: h1.to_uppercase(),
            file_index: 1,
            timecode: 42.5,
        })
        .unwrap();
    let v = store.list_viewed(h1);
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].timecode, 0.0);

    let mut sets = store.btsets();
    sets.track_timecode = true;
    store.set_btsets(sets).unwrap();
    store
        .set_viewed(&Viewed {
            hash: h1.into(),
            file_index: 1,
            timecode: 42.5,
        })
        .unwrap();
    assert_eq!(store.list_viewed(h1)[0].timecode, 42.5);

    // Debounced update is immediately visible in list_viewed and flushed on close()
    store
        .set_viewed(&Viewed {
            hash: h1.into(),
            file_index: 1,
            timecode: 99.75,
        })
        .unwrap();
    assert_eq!(store.list_viewed(h1)[0].timecode, 99.75);

    // DiscCache + Viewed auto-deleted on rem_torrent
    store.set_disc_cache(h1, br#"{"version":1}"#).unwrap();
    assert_eq!(
        store.get_disc_cache(h1).as_deref(),
        Some(&br#"{"version":1}"#[..])
    );
    assert!(store.rem_torrent(h1).unwrap());
    assert!(store.get_torrent_meta(h1).is_none());
    assert!(store.get_torrent_info_bytes(h1).is_none());
    assert!(store.get_disc_cache(h1).is_none());
    assert!(
        store.list_viewed(h1).is_empty(),
        "rem_torrent MUST auto-delete associated Viewed entries"
    );

    // rem_viewed removes key completely when last file_index is removed (no `{}` tombstone)
    store
        .set_viewed(&Viewed {
            hash: h2.into(),
            file_index: 2,
            timecode: 12.0,
        })
        .unwrap();
    store
        .rem_viewed(&Viewed {
            hash: h2.into(),
            file_index: 2,
            timecode: 0.0,
        })
        .unwrap();
    assert!(store.list_viewed(h2).is_empty());
    assert!(store.redb().get("Viewed", h2).is_none());

    // Orphan viewed pruning
    store
        .set_viewed(&Viewed {
            hash: "cccccccccccccccccccccccccccccccccccccccc".into(),
            file_index: 1,
            timecode: 5.0,
        })
        .unwrap();
    store
        .set_viewed(&Viewed {
            hash: h2.into(),
            file_index: 1,
            timecode: 15.0,
        })
        .unwrap();
    assert_eq!(store.prune_orphan_viewed().unwrap(), 1);
    assert!(
        store
            .list_viewed("cccccccccccccccccccccccccccccccccccccccc")
            .is_empty()
    );
    assert_eq!(store.list_viewed(h2).len(), 1);

    // Migrate single & JSON equality
    assert!(is_json_equal(br#"{"a":1,"b":2}"#, br#"{"b": 2, "a": 1}"#).unwrap());
    let merged =
        merge_viewed_data_simple(Some(br#"{"1":10,"2":{}}"#), Some(br#"{"1":25.5,"3":5}"#))
            .unwrap();
    let merged_str = String::from_utf8(merged).unwrap();
    assert!(merged_str.contains("25.5"));
    assert!(merged_str.contains("\"3\":5"));
    assert!(
        migrate_single(
            store.json_db().as_ref(),
            store.redb().as_ref(),
            "Settings",
            "BitTorr"
        )
        .unwrap()
    );

    store.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn track_timecode_debounced_updates_flush_on_close() {
    let dir = temp_dir("tc_flush");
    let h = "dddddddddddddddddddddddddddddddddddddddd";

    {
        let store = init_store(&dir, false);
        let mut sets = store.btsets();
        sets.track_timecode = true;
        store.set_btsets(sets).unwrap();

        // First write persists synchronously
        store
            .set_viewed(&Viewed {
                hash: h.into(),
                file_index: 1,
                timecode: 10.0,
            })
            .unwrap();
        // Rapid subsequent updates coalesce in memory
        store
            .set_viewed(&Viewed {
                hash: h.into(),
                file_index: 1,
                timecode: 25.5,
            })
            .unwrap();
        store
            .set_viewed(&Viewed {
                hash: h.into(),
                file_index: 1,
                timecode: 77.25,
            })
            .unwrap();
        assert_eq!(store.list_viewed(h)[0].timecode, 77.25);

        // close() MUST flush pending timecodes before closing redb
        store.close();
    }

    // Reopen and confirm 77.25 survived cleanly on disk
    {
        let store = init_store(&dir, true);
        let list = store.list_viewed(h);
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].timecode, 77.25);
        store.close();
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn storage_preferences_live_switch_and_clean_migrations_delete_empty_json() {
    let dir = temp_dir("prefs_switch");

    {
        let store = init_store(&dir, false);
        // Default: Settings->json, Viewed->redb
        assert!(dir.join("settings.json").exists());

        // Switch Settings -> redb, Viewed -> json live
        store
            .set_storage_preferences(Some("redb"), Some("json"))
            .unwrap();
        assert!(
            !dir.join("settings.json").exists(),
            "old settings.json must be removed after switching to redb"
        );
        let prefs = store.get_storage_preferences();
        assert_eq!(prefs.settings, "redb");
        assert_eq!(prefs.viewed, "json");

        // Writing viewed now goes live to viewed.json
        let h = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        store
            .set_viewed(&Viewed {
                hash: h.into(),
                file_index: 3,
                timecode: 0.0,
            })
            .unwrap();
        assert!(dir.join("viewed.json").exists());
        assert_eq!(store.list_viewed(h).len(), 1);

        // Switch Viewed back to redb -> viewed.json must be deleted!
        store.set_storage_preferences(None, Some("redb")).unwrap();
        assert!(
            !dir.join("viewed.json").exists(),
            "old viewed.json must be deleted after migrating to redb"
        );
        assert_eq!(store.list_viewed(h).len(), 1);
        store.close();
    }

    // Plant duplicate viewed.json & empty settings.json, reopen -> apply_clean_migrations cleans both!
    fs::write(dir.join("settings.json"), b"{}").unwrap();
    fs::write(
        dir.join("viewed.json"),
        br#"{"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee":{"3":0.0}}"#,
    )
    .unwrap();
    {
        let store = init_store(&dir, false);
        assert!(!dir.join("settings.json").exists());
        assert!(!dir.join("viewed.json").exists());
        assert_eq!(
            store
                .list_viewed("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
                .len(),
            1
        );
        store.close();
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn wipe_torrents_batch_and_compact() {
    let dir = temp_dir("wipe");
    let store = init_store(&dir, false);

    for i in 0..5u8 {
        let h = format!("{:040x}", i + 1);
        let meta = TorrentMeta {
            info_hash: h.clone(),
            title: format!("T{i}"),
            timestamp: 100 + i as i64,
            ..Default::default()
        };
        let info = vec![i; 64 * 1024];
        store
            .save_torrent_meta_and_info(meta, Some(&info))
            .unwrap();
        store
            .set_viewed(&Viewed {
                hash: h,
                file_index: 1,
                timecode: 0.0,
            })
            .unwrap();
    }

    assert_eq!(store.list_torrent_metas().len(), 5);
    assert_eq!(store.list_viewed("").len(), 5);

    let removed = store.wipe_torrents().unwrap();
    assert_eq!(removed, 5);
    assert!(store.list_torrent_metas().is_empty());
    assert!(store.list_viewed("").is_empty());
    let _ = store.compact(CompactionMode::Maximum).unwrap();

    store.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn set_btsets_and_reset_default_preserve_active_storage_routing() {
    let dir = temp_dir("preserve_routing");
    let store = init_store(&dir, false);

    // Switch live: Settings -> redb, Viewed -> json.
    store
        .set_storage_preferences(Some("redb"), Some("json"))
        .unwrap();
    assert!(!store.btsets().store_settings_in_json);
    assert!(store.btsets().store_viewed_in_json);

    // Reject unknown storage backend names cleanly.
    assert!(store.set_storage_preferences(Some("sqlite"), None).is_err());
    assert!(store.set_storage_preferences(None, Some("invalid")).is_err());

    // Calling set_btsets with flipped flags (like partial POST /settings JSON) MUST NOT
    // overwrite routing flags or cause split-brain!
    let mut partial = tors_settings::BtSets::default();
    partial.cache_size = 128 * 1024 * 1024;
    partial.store_settings_in_json = true;
    partial.store_viewed_in_json = false;
    store.set_btsets(partial).unwrap();
    assert!(!store.btsets().store_settings_in_json);
    assert!(store.btsets().store_viewed_in_json);
    assert_eq!(store.btsets().cache_size, 128 * 1024 * 1024);

    // reset_default_btsets() MUST also preserve active routing flags.
    let reset = store.reset_default_btsets().unwrap();
    assert!(!reset.store_settings_in_json);
    assert!(reset.store_viewed_in_json);
    assert!(!dir.join("settings.json").exists());

    // Viewed writes + rem_torrent must still agree on JSON backend.
    let h = "1111111111111111111111111111111111111111";
    store
        .save_torrent_meta_and_info(
            TorrentMeta {
                info_hash: h.into(),
                title: "Routed".into(),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    store
        .set_viewed(&Viewed {
            hash: h.into(),
            file_index: 1,
            timecode: 0.0,
        })
        .unwrap();
    assert!(dir.join("viewed.json").exists());
    assert!(store.rem_torrent(h).unwrap());
    assert!(!dir.join("viewed.json").exists());

    store.close();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn json_uppercase_viewed_keys_removed_by_rem_torrent_and_sync_both() {
    let dir = temp_dir("upper_json_viewed");
    let hash_upper_hex = "AABBCCDDEEFF00112233445566778899AABBCCDD";
    let hash_lower_hex = "aabbccddeeff00112233445566778899aabbccdd";

    {
        let store = init_store(&dir, false);
        store
            .set_storage_preferences(Some("redb"), Some("json"))
            .unwrap();
        store
            .save_torrent_meta_and_info(
                TorrentMeta {
                    info_hash: hash_lower_hex.into(),
                    title: "UpperViewed".into(),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        store.close();
    }

    // Plant legacy uppercase key directly into viewed.json.
    fs::write(
        dir.join("viewed.json"),
        format!(r#"{{"{hash_upper_hex}":{{"1":33.5}}}}"#),
    )
    .unwrap();

    // Verify smart_migrate("sync_both") preserves uppercase viewed.json entry into redb!
    {
        let redb = RedbStore::open_in_dir(&dir, false).unwrap();
        let json = JsonDb::new(&dir);
        tors_settings::smart_migrate(&redb, &json, "sync_both").unwrap();
        assert!(redb.get("Viewed", hash_lower_hex).is_some());
        redb.close_db();
    }

    // Reopen with Viewed->json and delete torrent: uppercase key in viewed.json MUST be gone!
    {
        let store = init_store(&dir, false);
        assert_eq!(store.list_viewed(hash_lower_hex).len(), 1);
        assert!(store.rem_torrent(hash_upper_hex).unwrap());
        assert!(store.list_viewed(hash_lower_hex).is_empty());
        assert!(!dir.join("viewed.json").exists());
        store.close();
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ts_migration_mode_is_ignored_in_read_only_mode() {
    let dir = temp_dir("ro_env_guard");
    let h = "3333333333333333333333333333333333333333";
    {
        let store = init_store(&dir, false);
        store
            .set_storage_preferences(Some("redb"), Some("redb"))
            .unwrap();
        store
            .set_viewed(&Viewed {
                hash: h.into(),
                file_index: 1,
                timecode: 12.0,
            })
            .unwrap();
        store.close();
    }

    let redb_path = dir.join(REDB_FILENAME);
    let before = fs::read(&redb_path).unwrap();

    // Even with TS_MIGRATION_MODE set, read_only=true MUST NOT write viewed.json or mutate redb.
    // SAFETY: serialized via INIT_ENV_LOCK against all sibling tests calling SettingsStore::init.
    let ro = {
        let _g = INIT_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::set_var("TS_MIGRATION_MODE", "viewed_to_json");
        }
        let res = SettingsStore::init(&dir, true);
        unsafe {
            std::env::remove_var("TS_MIGRATION_MODE");
        }
        res.unwrap()
    };

    assert!(!dir.join("viewed.json").exists());
    assert_eq!(ro.list_viewed(h).len(), 1);
    ro.close();
    assert_eq!(fs::read(&redb_path).unwrap(), before);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_viewed_storage_switch_and_rem_torrent_stress() {
    let dir = temp_dir("concurrent_stress");
    let store = init_store(&dir, false);
    let mut sets = store.btsets();
    sets.track_timecode = true;
    store.set_btsets(sets).unwrap();

    let persistent_hash = "4444444444444444444444444444444444444444";
    store
        .save_torrent_meta_and_info(
            TorrentMeta {
                info_hash: persistent_hash.into(),
                title: "KeepMe".into(),
                ..Default::default()
            },
            None,
        )
        .unwrap();

    let s1 = Arc::clone(&store);
    let t_viewed = std::thread::spawn(move || {
        for i in 1..=30 {
            let tc = if i == 15 { f64::NAN } else { i as f64 * 1.5 };
            s1.set_viewed(&Viewed {
                hash: persistent_hash.into(),
                file_index: 1,
                timecode: tc,
            })
            .unwrap();
            let _ = s1.list_viewed(persistent_hash);
        }
    });

    let s2 = Arc::clone(&store);
    let t_switch = std::thread::spawn(move || {
        for i in 0..6 {
            let target = if i % 2 == 0 { "json" } else { "redb" };
            s2.set_storage_preferences(None, Some(target)).unwrap();
        }
    });

    let s3 = Arc::clone(&store);
    let t_torrents = std::thread::spawn(move || {
        for i in 0..10u8 {
            let h = format!("55555555555555555555555555555555555555{:02x}", i);
            s3.save_torrent_meta_and_info(
                TorrentMeta {
                    info_hash: h.clone(),
                    title: format!("Temp{i}"),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
            s3.set_viewed(&Viewed {
                hash: h.clone(),
                file_index: 1,
                timecode: 5.0,
            })
            .unwrap();
            let _ = s3.rem_torrent(&h).unwrap();
        }
    });

    t_viewed.join().unwrap();
    t_switch.join().unwrap();
    t_torrents.join().unwrap();

    store.flush_pending_viewed().unwrap();
    let v = store.list_viewed(persistent_hash);
    assert_eq!(v.len(), 1);
    assert!(v[0].timecode.is_finite());
    assert!(v[0].timecode >= 0.0);
    // All deleted temp torrents must have no leftover viewed entries.
    assert_eq!(store.list_viewed("").len(), 1);

    store.close();
    let _ = fs::remove_dir_all(&dir);
}
