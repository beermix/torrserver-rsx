//! HTTP Basic Auth middleware matching `server/web/auth/auth.go`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, Request};
use axum::middleware::Next;
use axum::response::Response;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;

use crate::error::unauthorized_response;
use crate::AppState;

/// Authenticated user marker placed into request extensions.
#[derive(Debug, Clone)]
pub struct AuthContext {
    pub auth_required: bool,
    pub user: Option<String>,
}

impl AuthContext {
    /// Returns true if auth is enabled and no valid credential was supplied.
    pub fn is_unauthenticated(&self) -> bool {
        self.auth_required && self.user.is_none()
    }
}

/// Precomputed Basic Auth header table loaded from `accs.db`.
#[derive(Debug, Clone, Default)]
pub struct BasicAuthAccounts {
    pairs: Vec<(String, String)>, // (Authorization header value, username)
}

impl BasicAuthAccounts {
    pub fn from_map(accounts: &HashMap<String, String>) -> Self {
        let pairs = accounts
            .iter()
            .map(|(user, pass)| (authorization_header(user, pass), user.clone()))
            .collect();
        Self { pairs }
    }

    pub fn load_from_dir(dir: &Path) -> Option<Self> {
        let path = dir.join("accs.db");
        let buf = std::fs::read(&path).ok()?;
        let map: HashMap<String, String> = match serde_json::from_slice(&buf) {
            Ok(m) => m,
            Err(e) => {
                tracing::error!("Error parse accs.db: {e}");
                return None;
            }
        };
        Some(Self::from_map(&map))
    }

    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    pub fn search_credential(&self, auth_header: &str) -> Option<&str> {
        if auth_header.is_empty() {
            return None;
        }
        for (expected, user) in &self.pairs {
            if constant_time_eq(expected.as_bytes(), auth_header.as_bytes()) {
                return Some(user.as_str());
            }
        }
        None
    }
}

fn authorization_header(user: &str, password: &str) -> String {
    let raw = format!("{user}:{password}");
    format!("Basic {}", STANDARD.encode(raw.as_bytes()))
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

/// Global middleware that populates `AuthContext` without blocking routes yet.
/// Routes that allow `streamNoAuth` inspect `AuthContext`; protected routes run `require_auth`.
pub async fn populate_auth_middleware(
    State(state): State<Arc<AppState>>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    if state.config.http_auth {
        if let Some(ref accounts) = state.auth_accounts {
            let auth_hdr = req
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let user = accounts.search_credential(auth_hdr).map(str::to_string);
            req.extensions_mut().insert(AuthContext {
                auth_required: true,
                user,
            });
        } else {
            req.extensions_mut().insert(AuthContext {
                auth_required: false,
                user: None,
            });
        }
    } else {
        req.extensions_mut().insert(AuthContext {
            auth_required: false,
            user: None,
        });
    }
    next.run(req).await
}

/// Route-layer middleware enforcing authentication matching Go `auth.CheckAuth()`.
pub async fn require_auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if !state.config.http_auth {
        return next.run(req).await;
    }
    let ctx = req.extensions().get::<AuthContext>();
    match ctx {
        Some(c) if c.user.is_some() => next.run(req).await,
        _ => unauthorized_response(),
    }
}

/// Helper for handlers: returns true if the request requires auth and is unauthenticated.
pub fn is_not_auth(req_auth: Option<&AuthContext>) -> bool {
    req_auth.map(|a| a.is_unauthenticated()).unwrap_or(false)
}
