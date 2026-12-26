//! Longest-prefix xpath database router matching Go `settings.XPathDBRouter`.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;

use crate::torrserver_db::TorrServerDb;

struct RouterInner {
    dbs: Vec<Arc<dyn TorrServerDb>>,
    routes: Vec<String>,
    route_to_db: HashMap<String, Arc<dyn TorrServerDb>>,
}

/// Routes operations to registered `TorrServerDb` backends by longest case-insensitive
/// `xpath` prefix. The first registered backend also becomes the default `""` route.
pub struct XPathDbRouter {
    inner: RwLock<RouterInner>,
}

impl Default for XPathDbRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl XPathDbRouter {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(RouterInner {
                dbs: Vec::new(),
                routes: Vec::new(),
                route_to_db: HashMap::new(),
            }),
        }
    }

    pub fn register_route(
        &self,
        db: Arc<dyn TorrServerDb>,
        xpath: &str,
    ) -> Result<(), String> {
        let mut inner = self.inner.write();
        Self::register_locked(&mut inner, db, xpath)
    }

    fn register_locked(
        inner: &mut RouterInner,
        db: Arc<dyn TorrServerDb>,
        xpath: &str,
    ) -> Result<(), String> {
        let route = Self::normalize_route(xpath);
        if inner.route_to_db.contains_key(&route) {
            return Err(format!("route \"{route}\" already in routing table"));
        }

        if inner.dbs.is_empty() && !route.is_empty() {
            Self::register_locked(inner, db.clone(), "")?;
        }

        if !inner.dbs.iter().any(|existing| Arc::ptr_eq(existing, &db)) {
            inner.dbs.push(db.clone());
        }

        inner.route_to_db.insert(route.clone(), db);
        inner.routes.push(route);
        inner.routes.sort_by(|a, b| b.len().cmp(&a.len()));
        Ok(())
    }

    fn normalize_route(xpath: &str) -> String {
        xpath.trim().to_lowercase()
    }

    fn db_for_xpath(&self, xpath: &str) -> Option<Arc<dyn TorrServerDb>> {
        let inner = self.inner.read();
        if inner.dbs.is_empty() {
            return None;
        }
        let lookup = Self::normalize_route(xpath);
        for prefix in &inner.routes {
            if lookup.starts_with(prefix) {
                return inner.route_to_db.get(prefix).cloned();
            }
        }
        None
    }
}

impl TorrServerDb for XPathDbRouter {
    fn close_db(&self) {
        let dbs = {
            let mut inner = self.inner.write();
            inner.routes.clear();
            inner.route_to_db.clear();
            std::mem::take(&mut inner.dbs)
        };
        for db in dbs {
            db.close_db();
        }
    }

    fn get(&self, xpath: &str, name: &str) -> Option<Vec<u8>> {
        self.db_for_xpath(xpath)?.get(xpath, name)
    }

    fn set(&self, xpath: &str, name: &str, value: &[u8]) {
        if let Some(db) = self.db_for_xpath(xpath) {
            db.set(xpath, name, value);
        }
    }

    fn list(&self, xpath: &str) -> Vec<String> {
        self.db_for_xpath(xpath)
            .map(|db| db.list(xpath))
            .unwrap_or_default()
    }

    fn rem(&self, xpath: &str, name: &str) {
        if let Some(db) = self.db_for_xpath(xpath) {
            db.rem(xpath, name);
        }
    }

    fn clear(&self, xpath: &str) {
        if let Some(db) = self.db_for_xpath(xpath) {
            db.clear(xpath);
        }
    }
}
