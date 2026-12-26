//! Tests for `SettingsStore`, `XPathDbRouter`, `DbReadCache`, `DiscCache`, `Viewed`, and migration.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tors_settings::{
    is_json_equal, merge_viewed_data_simple, migrate_single, DbReadCache, JsonDb, RedbStore,
    SettingsStore, TorrentDb, TorrServerDb, Viewed, XPathDbRouter, REDB_FILENAME,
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

#[test]
fn router_longest_prefix_and_default_route() {
    let dir = temp_dir("router");
    let db1: Arc<dyn TorrServerDb> = Arc::new(RedbStore::open(dir.join(REDB_FILENAME), false).unwrap());
    let db2: Arc<dyn TorrServerDb> = Arc::new(JsonDb::new(&dir));

    let router = XPathDbRouter::new();
    router.register_route(db1.clone(), "Torrents").unwrap();
    router.register_route(db2.clone(), "Settings").unwrap();
    assert!(router.register_route(db2.clone(), "settings").is_err());

    router.set("Settings", "BitTorr", br#"{"CacheSize":123}"#);
    router.set("Torrents", "abc", br#"{"title":"T"}"#);
    router.set("UnknownBucket", "k", b"v");

    assert!(db2.get("Settings", "BitTorr").is_some());
    assert!(db1.get("Torrents", "abc").is_some());
    // Default route points to first registered DB (db1)
    assert_eq!(db1.get("UnknownBucket", "k").as_deref(), Some(&b"v"[..]));

    router.close_db();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn read_cache_respects_read_only_and_invalidates() {
    let dir = temp_dir("cache");
    let inner = Arc::new(RedbStore::open(dir.join(REDB_FILENAME), false).unwrap());
    let cache = DbReadCache::new(inner.clone(), false);

    cache.set("Torrents", "a", b"1");
    assert_eq!(cache.get("Torrents", "a").as_deref(), Some(&b"1"[..]));
    assert_eq!(cache.list("Torrents"), vec!["a"]);

    cache.set_read_only(true);
    cache.set("Torrents", "a", b"2");
    cache.rem("Torrents", "a");
    cache.clear("Torrents");
    assert_eq!(cache.get("Torrents", "a").as_deref(), Some(&b"1"[..]));

    cache.set_read_only(false);
    cache.rem("Torrents", "a");
    assert!(cache.get("Torrents", "a").is_none());
    assert!(cache.list("Torrents").is_empty());

    cache.close_db();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn settings_store_torrents_viewed_disccache_and_migration() {
    let dir = temp_dir("store");
    let store = SettingsStore::init(&dir, false, true).unwrap();
    assert!(store.search_wa());
    assert!(store.btsets().enable_virtual_discs);
    assert!(!store.btsets().show_raw_disc_files);

    // Torrents sorted by timestamp descending
    store.add_torrent(TorrentDb {
        info_hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        title: "Old".into(),
        timestamp: 10,
        ..Default::default()
    });
    store.add_torrent(TorrentDb {
        info_hash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
        title: "New".into(),
        timestamp: 20,
        ..Default::default()
    });
    let list = store.list_torrents();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].title, "New");
    assert_eq!(list[1].title, "Old");

    // Viewed respects TrackTimecode
    store.set_viewed(&Viewed {
        hash: "aaaa".into(),
        file_index: 1,
        timecode: 42.5,
    });
    let v = store.list_viewed("aaaa");
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].timecode, 0.0);

    let mut sets = store.btsets();
    sets.track_timecode = true;
    store.set_btsets(sets);
    store.set_viewed(&Viewed {
        hash: "aaaa".into(),
        file_index: 1,
        timecode: 42.5,
    });
    let v = store.list_viewed("aaaa");
    assert_eq!(v[0].timecode, 42.5);

    store.rem_viewed(&Viewed {
        hash: "aaaa".into(),
        file_index: -1,
        timecode: 0.0,
    });
    assert!(store.list_viewed("aaaa").is_empty());

    // DiscCache
    store.set_disc_cache("bbbb", br#"{"version":1}"#);
    assert_eq!(store.get_disc_cache("bbbb").as_deref(), Some(&br#"{"version":1}"#[..]));
    store.rem_disc_cache("bbbb");
    assert!(store.get_disc_cache("bbbb").is_none());

    // Migrate single & JSON equality
    assert!(is_json_equal(br#"{"a":1,"b":2}"#, br#"{"b": 2, "a": 1}"#).unwrap());
    let merged = merge_viewed_data_simple(Some(br#"{"1":10,"2":{}}"#), Some(br#"{"1":25.5,"3":5}"#)).unwrap();
    let merged_str = String::from_utf8(merged).unwrap();
    assert!(merged_str.contains("25.5"));
    assert!(merged_str.contains("\"3\":5"));
    assert!(migrate_single(store.json_db().as_ref(), store.redb().as_ref(), "Settings", "BitTorr").unwrap());

    store.close();
    let _ = fs::remove_dir_all(&dir);
}
