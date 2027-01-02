//! Storage migration helpers matching Go `settings/migrate.go`.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::torrserver_db::TorrServerDb;
use crate::viewed::{read_viewed_indexes, serialize_viewed_indexes};

/// Migrates a single `(xpath, name)` entry from `source` to `target` with JSON verification.
/// Returns `Ok(true)` if data was migrated, `Ok(false)` if absent or already identical.
pub fn migrate_single(
    source: &dyn TorrServerDb,
    target: &dyn TorrServerDb,
    xpath: &str,
    name: &str,
) -> Result<bool, String> {
    let Some(source_data) = source.get(xpath, name) else {
        return Ok(false);
    };

    if let Some(target_data) = target.get(xpath, name)
        && is_json_equal(&source_data, &target_data).unwrap_or(false)
    {
        return Ok(false);
    }

    target
        .set(xpath, name, &source_data)
        .map_err(|e| format!("write failed for {xpath}/{name}: {e}"))?;
    verify_migration(target, xpath, name, &source_data)?;
    Ok(true)
}

/// Migrates all entries in `xpath` from `source` to `target` (never overwriting existing entries),
/// using a single atomic batch `set_many` write when possible.
/// Returns `(migrated, skipped, first_error)`.
pub fn migrate_all(
    source: &dyn TorrServerDb,
    target: &dyn TorrServerDb,
    xpath: &str,
) -> (usize, usize, Option<String>) {
    let names = source.list(xpath);
    if names.is_empty() {
        return (0, 0, None);
    }

    let is_viewed = xpath.trim().eq_ignore_ascii_case("viewed");
    let mut pending: Vec<(String, Vec<u8>)> = Vec::new();
    let mut skipped = 0usize;

    if is_viewed {
        // Normalize lowercase hashes, merge case-colliding keys, convert legacy `{"1":{}}`,
        // and drop empty `{}` tombstones instead of copying junk into the target backend.
        let mut merged_by_hash: BTreeMap<String, BTreeMap<i32, f64>> = BTreeMap::new();
        for name in names {
            let key = name.trim().to_ascii_lowercase();
            if key.is_empty() {
                skipped += 1;
                continue;
            }
            let Some(source_data) = source.get(xpath, &name) else {
                skipped += 1;
                continue;
            };
            if target.get(xpath, &key).is_some() {
                skipped += 1;
                continue;
            }
            let parsed = read_viewed_indexes(Some(&source_data));
            if parsed.is_empty() {
                skipped += 1;
                continue;
            }
            let already_seen = merged_by_hash.contains_key(&key);
            if already_seen {
                skipped += 1;
            }
            let entry = merged_by_hash.entry(key).or_default();
            for (idx, tc) in parsed {
                entry
                    .entry(idx)
                    .and_modify(|cur| {
                        if tc > *cur {
                            *cur = tc;
                        }
                    })
                    .or_insert(tc);
            }
        }
        for (key, map) in merged_by_hash {
            match serialize_viewed_indexes(&map) {
                Ok(buf) => pending.push((key, buf)),
                Err(e) => {
                    return (
                        0,
                        skipped,
                        Some(format!("serialize normalized Viewed/{key} failed: {e}")),
                    );
                }
            }
        }
    } else {
        for name in names {
            let Some(source_data) = source.get(xpath, &name) else {
                skipped += 1;
                continue;
            };
            if target.get(xpath, &name).is_some() {
                skipped += 1;
                continue;
            }
            pending.push((name, source_data));
        }
    }

    if pending.is_empty() {
        return (0, skipped, None);
    }

    let batch_refs: Vec<(&str, &[u8])> = pending
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_slice()))
        .collect();
    if let Err(e) = target.set_many(xpath, &batch_refs) {
        return (0, skipped, Some(format!("batch write failed for {xpath}: {e}")));
    }

    let mut migrated = 0usize;
    let mut first_error = None;
    for (name, source_data) in &pending {
        match verify_migration(target, xpath, name, source_data) {
            Ok(()) => migrated += 1,
            Err(e) => {
                tracing::warn!("Migration failed for {xpath}/{name}: {e}");
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }
    }

    (migrated, skipped, first_error)
}

/// Runs an explicit forced migration matching Go `SmartMigrate`.
pub fn smart_migrate(
    primary_db: &dyn TorrServerDb,
    json_db: &dyn TorrServerDb,
    direction: &str,
) -> Result<(), String> {
    match direction {
        "viewed_to_json" => {
            let (m, s, err) = migrate_all(primary_db, json_db, "Viewed");
            tracing::info!("Viewed->JSON: {m} migrated, {s} skipped");
            err.map_or(Ok(()), Err)
        }
        "viewed_to_bbolt" | "viewed_to_redb" => {
            let (m, s, err) = migrate_all(json_db, primary_db, "Viewed");
            tracing::info!("Viewed->DB: {m} migrated, {s} skipped");
            err.map_or(Ok(()), Err)
        }
        "settings_to_json" => {
            if migrate_single(primary_db, json_db, "Settings", "BitTorr")? {
                tracing::info!("Settings migrated from DB to JSON");
            }
            Ok(())
        }
        "settings_to_bbolt" | "settings_to_redb" => {
            if migrate_single(json_db, primary_db, "Settings", "BitTorr")? {
                tracing::info!("Settings migrated from JSON to DB");
            }
            Ok(())
        }
        "sync_both" => {
            migrate_missing(primary_db, json_db, "Settings", "BitTorr")?;
            sync_viewed_simple(primary_db, json_db)?;
            Ok(())
        }
        other => Err(format!("unknown migration direction: {other}")),
    }
}

fn migrate_missing(
    db1: &dyn TorrServerDb,
    db2: &dyn TorrServerDb,
    xpath: &str,
    name: &str,
) -> Result<(), String> {
    if db2.get(xpath, name).is_none()
        && let Some(data) = db1.get(xpath, name)
    {
        db2.set(xpath, name, &data)
            .map_err(|e| format!("sync {xpath}/{name} to db2 failed: {e}"))?;
    }
    if db1.get(xpath, name).is_none()
        && let Some(data) = db2.get(xpath, name)
    {
        db1.set(xpath, name, &data)
            .map_err(|e| format!("sync {xpath}/{name} to db1 failed: {e}"))?;
    }
    Ok(())
}

fn sync_viewed_simple(db1: &dyn TorrServerDb, db2: &dyn TorrServerDb) -> Result<(), String> {
    let mut all_hashes = BTreeSet::new();
    for h in db1.list("Viewed") {
        all_hashes.insert(h.to_ascii_lowercase());
    }
    for h in db2.list("Viewed") {
        all_hashes.insert(h.to_ascii_lowercase());
    }
    let mut merged_entries: Vec<(String, Vec<u8>)> = Vec::new();
    for hash in all_hashes {
        let d1 = db1.get("Viewed", &hash);
        let d2 = db2.get("Viewed", &hash);
        if let Some(merged) = merge_viewed_data_simple(d1.as_deref(), d2.as_deref()) {
            merged_entries.push((hash, merged));
        }
    }
    let refs: Vec<(&str, &[u8])> = merged_entries
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_slice()))
        .collect();
    if !refs.is_empty() {
        db1.set_many("Viewed", &refs)
            .map_err(|e| format!("sync_viewed db1 failed: {e}"))?;
        db2.set_many("Viewed", &refs)
            .map_err(|e| format!("sync_viewed db2 failed: {e}"))?;
    }
    Ok(())
}

/// Merges two viewed JSON index payloads, keeping the larger timecode when both specify one.
pub fn merge_viewed_data_simple(data1: Option<&[u8]>, data2: Option<&[u8]>) -> Option<Vec<u8>> {
    match (data1, data2) {
        (None, None) => None,
        (Some(a), None) => {
            let m = read_viewed_indexes(Some(a));
            if m.is_empty() {
                None
            } else {
                serialize_viewed_indexes(&m).ok()
            }
        }
        (None, Some(b)) => {
            let m = read_viewed_indexes(Some(b));
            if m.is_empty() {
                None
            } else {
                serialize_viewed_indexes(&m).ok()
            }
        }
        (Some(a), Some(b)) => {
            let m1 = read_viewed_indexes(Some(a));
            let m2 = read_viewed_indexes(Some(b));
            let mut merged: BTreeMap<i32, f64> = m1;
            for (k, v) in m2 {
                merged
                    .entry(k)
                    .and_modify(|cur| {
                        if v > *cur {
                            *cur = v;
                        }
                    })
                    .or_insert(v);
            }
            if merged.is_empty() {
                None
            } else {
                serialize_viewed_indexes(&merged).ok()
            }
        }
    }
}

/// Structural JSON equality with a fast byte-equality path.
pub fn is_json_equal(a: &[u8], b: &[u8]) -> Result<bool, serde_json::Error> {
    if a == b {
        return Ok(true);
    }
    if a.is_empty() || b.is_empty() {
        return Ok(false);
    }
    let va: Value = serde_json::from_slice(a)?;
    let vb: Value = serde_json::from_slice(b)?;
    Ok(va == vb)
}

fn verify_migration(
    target: &dyn TorrServerDb,
    xpath: &str,
    name: &str,
    original: &[u8],
) -> Result<(), String> {
    let Some(migrated) = target.get(xpath, name) else {
        return Err(format!(
            "migration failed: no data after migration for {xpath}/{name}"
        ));
    };
    match is_json_equal(original, &migrated) {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!("data mismatch after migration for {xpath}/{name}")),
        Err(e) => Err(format!("verification failed for {xpath}/{name}: {e}")),
    }
}
