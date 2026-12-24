//! Typed storage errors shared by the metadata and object adapters.
//!
//! Error messages never include credentials. Callers should treat
//! [`StoreError::Unavailable`] as retryable with bounded backoff and must
//! never treat [`StoreError::Corrupt`] or [`StoreError::UnsupportedVersion`]
//! as a retryable or ignorable condition.

use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StoreError {
    #[error("invalid configuration: {0}")]
    Config(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("fenced: {0}")]
    Fenced(String),
    #[error("unsupported storage version: {0}")]
    UnsupportedVersion(String),
    #[error("corrupt object: {0}")]
    Corrupt(String),
    #[error("storage unavailable: {0}")]
    Unavailable(String),
    #[error("backend rejected request: {0}")]
    Backend(String),
    #[error("database error: {0}")]
    Database(String),
}
