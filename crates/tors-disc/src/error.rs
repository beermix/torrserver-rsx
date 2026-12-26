use std::io;
use thiserror::Error;

/// Error type returned by virtual disc filesystem, parsers, and stream readers.
#[derive(Debug, Error)]
pub enum DiscError {
    #[error("not found: {0}")]
    NotFound(String),

    #[error("invalid format: {0}")]
    InvalidFormat(String),

    #[error("size limit exceeded: {0}")]
    SizeLimitExceeded(String),

    #[error("invalid index: {0}")]
    InvalidIndex(String),

    #[error("negative seek offset")]
    NegativeOffset,

    #[error("reader closed")]
    ReaderClosed,

    #[error("cancelled")]
    Cancelled,

    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

impl DiscError {
    pub fn into_io(self) -> io::Error {
        match self {
            DiscError::Io(e) => e,
            DiscError::NotFound(msg) => io::Error::new(io::ErrorKind::NotFound, msg),
            DiscError::NegativeOffset => {
                io::Error::new(io::ErrorKind::InvalidInput, "negative seek offset")
            }
            DiscError::ReaderClosed => {
                io::Error::new(io::ErrorKind::BrokenPipe, "reader closed")
            }
            DiscError::Cancelled => io::Error::new(io::ErrorKind::Interrupted, "cancelled"),
            other => io::Error::new(io::ErrorKind::InvalidData, other.to_string()),
        }
    }
}
