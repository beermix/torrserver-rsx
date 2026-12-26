//! Optional FUSE filesystem placeholder.
//!
//! Real OS FUSE mounting is gated behind `--features fuse`.

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FuseStatus {
    pub enabled: bool,
    pub mount_path: String,
}

#[derive(Debug, Error)]
pub enum FuseError {
    #[error("FUSE support is not compiled in (rebuild with --features fuse)")]
    NotCompiled,
    #[error("FUSE filesystem is already mounted at {0}")]
    AlreadyMounted(String),
    #[error("FUSE filesystem is not mounted")]
    NotMounted,
    #[error("FUSE mount failed: {0}")]
    MountFailed(String),
}

#[cfg(feature = "fuse")]
#[derive(Debug, Default)]
pub struct FuseFs {
    mount_path: Option<String>,
}

#[cfg(feature = "fuse")]
impl FuseFs {
    pub fn new() -> Self {
        Self { mount_path: None }
    }

    pub fn status(&self) -> FuseStatus {
        FuseStatus {
            enabled: self.mount_path.is_some(),
            mount_path: self.mount_path.clone().unwrap_or_default(),
        }
    }

    pub fn mount(&mut self, mount_path: impl Into<String>) -> Result<(), FuseError> {
        if let Some(existing) = &self.mount_path {
            return Err(FuseError::AlreadyMounted(existing.clone()));
        }
        let path = mount_path.into();
        if path.trim().is_empty() {
            return Err(FuseError::MountFailed("mount path is empty".to_string()));
        }
        // Placeholder until a concrete FUSE driver crate (e.g. fuser) is wired in.
        self.mount_path = Some(path);
        Ok(())
    }

    pub fn unmount(&mut self) -> Result<(), FuseError> {
        if self.mount_path.take().is_none() {
            return Err(FuseError::NotMounted);
        }
        Ok(())
    }
}

#[cfg(not(feature = "fuse"))]
#[derive(Debug, Default)]
pub struct FuseFs;

#[cfg(not(feature = "fuse"))]
impl FuseFs {
    pub fn new() -> Self {
        Self
    }

    pub fn status(&self) -> FuseStatus {
        FuseStatus::default()
    }

    pub fn mount(&mut self, _mount_path: impl Into<String>) -> Result<(), FuseError> {
        Err(FuseError::NotCompiled)
    }

    pub fn unmount(&mut self) -> Result<(), FuseError> {
        Err(FuseError::NotCompiled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fuse_status_default() {
        let fs = FuseFs::new();
        assert!(!fs.status().enabled);
    }
}
