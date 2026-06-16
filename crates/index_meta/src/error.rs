//! Crate-specific error types for index_meta.

/// Errors that can occur when working with index metadata.
#[derive(Debug, thiserror::Error)]
pub enum IndexMetadataError {
    /// The requested index was not found.
    #[error("Index not found: '{0}'")]
    IndexNotFound(String),

    /// Invalid or malformed index metadata.
    #[error("Invalid index metadata: {0}")]
    InvalidMetadata(String),

    /// An IO error propagated from the Iceberg SDK.
    #[error("IO error: {0}")]
    IoError(#[from] iceberg::Error),

    /// A serialization/deserialization error (JSON).
    #[error("Serialization error: {0}")]
    SerializationError(#[from] serde_json::Error),

    /// A Puffin format error.
    #[error("Puffin format error: {0}")]
    PuffinError(String),

    /// An Arrow IPC error.
    #[error("Arrow IPC error: {0}")]
    ArrowError(#[from] arrow_schema::ArrowError),

    /// A generic UTF-8 decoding error.
    #[error("UTF-8 error: {0}")]
    Utf8Error(#[from] std::str::Utf8Error),
}

/// Convenience type alias for Results using [`IndexMetadataError`].
pub type Result<T> = std::result::Result<T, IndexMetadataError>;
