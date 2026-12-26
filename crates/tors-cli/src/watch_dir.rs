//! Directory autoloader matching Go `watchTDir(dir)` in `cmd/main.go`.
//!
//! Polls `dir` periodically for `.torrent` files, adds them to the live `RealBackend`,
//! and removes each file after it has been successfully added and persisted.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

/// Starts a background loop monitoring `dir` for newly dropped `.torrent` files.
pub async fn watch_torrents_dir(
    dir: PathBuf,
    backend: Arc<tors_web::RealBackend>,
    mut shutdown: watch::Receiver<bool>,
) {
    let abs = fs::canonicalize(&dir).unwrap_or(dir);
    tracing::info!("Watching torrents autoload dir: {}", abs.display());

    let mut interval = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            _ = interval.tick() => {
                scan_once(&abs, &backend).await;
            }
        }
    }
}

async fn scan_once(dir: &Path, backend: &Arc<tors_web::RealBackend>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let is_torrent = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("torrent"));
        if is_torrent {
            paths.push(path);
        }
    }

    for path in paths {
        match backend.add_torrent_file(&path).await {
            Ok(()) => {
                tracing::info!("Autoloaded torrent from {}", path.display());
                if let Err(e) = fs::remove_file(&path) {
                    tracing::warn!("Error removing torrent file {}: {e}", path.display());
                }
            }
            Err(e) => {
                tracing::warn!("Error loading torrent file {}: {e:#}", path.display());
            }
        }
    }
}
