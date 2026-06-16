use serde::{Deserialize, Serialize};

/// Represents a single index file on storage.
///
/// Maps to Lance's `IndexFile` concept (see `index_metadata_interfaces.md` section A1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexFile {
    /// Path to the index file (e.g., "s3://bucket/.../index_data.puffin").
    pub path: String,
    /// Size of the file in bytes.
    pub size_bytes: u64,
}
