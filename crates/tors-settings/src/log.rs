//! Log file lifecycle manager matching Go `server/log/log.go`.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;

const MAX_LOG_SIZE_BYTES: u64 = 100 * 1024 * 1024; // 100 MB

/// Holds opened server and web access log files.
///
/// When both paths normalize to the same file, both handles share one underlying `Arc<Mutex<File>>`.
#[derive(Default)]
pub struct LogHandles {
    pub log_file: Option<Arc<Mutex<File>>>,
    pub web_log_file: Option<Arc<Mutex<File>>>,
}

impl LogHandles {
    pub fn init(log_path: &str, web_log_path: &str) -> Self {
        let lp = clean_path(log_path);
        let wp = clean_path(web_log_path);
        let shared = !lp.is_empty() && !wp.is_empty() && PathBuf::from(&lp) == PathBuf::from(&wp);

        if shared {
            match open_log_file(Path::new(&lp)) {
                Ok(f) => {
                    let handle = Arc::new(Mutex::new(f));
                    return Self {
                        log_file: Some(handle.clone()),
                        web_log_file: Some(handle),
                    };
                }
                Err(e) => {
                    eprintln!("Error create log file: {e}");
                    return Self::default();
                }
            }
        }

        let web_log_file = if !wp.is_empty() {
            match OpenOptions::new()
                .create(true)
                .append(true)
                .read(true)
                .open(&wp)
            {
                Ok(f) => Some(Arc::new(Mutex::new(f))),
                Err(e) => {
                    eprintln!("Error create web log file: {e}");
                    None
                }
            }
        } else {
            None
        };

        let log_file = if !lp.is_empty() {
            match open_log_file(Path::new(&lp)) {
                Ok(f) => Some(Arc::new(Mutex::new(f))),
                Err(e) => {
                    eprintln!("Error create log file: {e}");
                    None
                }
            }
        } else {
            None
        };

        Self {
            log_file,
            web_log_file,
        }
    }

    pub fn shares_single_file(&self) -> bool {
        match (&self.log_file, &self.web_log_file) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    pub fn write_web_log(&self, line: &str) {
        if let Some(f) = &self.web_log_file {
            let ts = chrono::Utc::now().format("%Y/%m/%d %H:%M:%S");
            let mut guard = f.lock();
            let _ = writeln!(guard, " {ts} {line}");
        }
    }

    pub fn write_server_log(&self, line: &str) {
        if let Some(f) = &self.log_file {
            let ts = chrono::Utc::now().format("%Y/%m/%d %H:%M:%S");
            let mut guard = f.lock();
            let _ = writeln!(guard, "UTC0 {ts} {line}");
        }
    }

    pub fn close(&mut self) {
        self.log_file = None;
        self.web_log_file = None;
    }
}

fn open_log_file(path: &Path) -> io::Result<File> {
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.len() >= MAX_LOG_SIZE_BYTES
    {
        let _ = fs::remove_file(path);
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)
}

fn clean_path(p: &str) -> String {
    let trimmed = p.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let path = Path::new(trimmed);
    let mut normalized = PathBuf::new();
    for comp in path.components() {
        normalized.push(comp);
    }
    normalized.to_string_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("tors_log_{tag}_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn init_shared_and_close() {
        let dir = temp_dir("shared");
        let p = dir.join("combined.log");
        let ps = p.to_str().unwrap();

        let mut h = LogHandles::init(ps, ps);
        assert!(h.log_file.is_some());
        assert!(h.web_log_file.is_some());
        assert!(h.shares_single_file());
        h.write_server_log("hello");
        h.write_web_log("200 GET /echo");
        h.close();
        assert!(h.log_file.is_none());
        assert!(h.web_log_file.is_none());

        let content = fs::read_to_string(&p).unwrap();
        assert!(content.contains("hello"));
        assert!(content.contains("/echo"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn init_separate_paths() {
        let dir = temp_dir("sep");
        let sp = dir.join("server.log");
        let wp = dir.join("web.log");

        let h = LogHandles::init(sp.to_str().unwrap(), wp.to_str().unwrap());
        assert!(h.log_file.is_some());
        assert!(h.web_log_file.is_some());
        assert!(!h.shares_single_file());
        let _ = fs::remove_dir_all(&dir);
    }
}
