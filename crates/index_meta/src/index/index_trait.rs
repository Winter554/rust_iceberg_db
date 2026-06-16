use async_trait::async_trait;

use crate::error::Result;
use crate::metadata::index_metadata::IndexType;

/// Generic index abstraction — the base trait for all index types.
///
/// Every index (scalar, vector, or other) implements this trait.
/// Maps to Lance's `Index` trait (see `index_metadata_interfaces.md` section 2).
#[async_trait]
pub trait Index: Send + Sync {
    /// Returns index statistics as a JSON value.
    ///
    /// The structure of the JSON depends on the index type.
    /// For example, a B-tree might report node count and depth;
    /// a Bloom filter might report the false positive rate.
    fn statistics(&self) -> Result<serde_json::Value>;

    /// Returns the index type.
    fn index_type(&self) -> IndexType;

    /// Calculates which fragment IDs (or data file paths) this index covers.
    ///
    /// In the Iceberg context, this maps to which data files the index applies to,
    /// derived from the index's field coverage and the table's data layout.
    async fn calculate_included_frags(&self) -> Result<Vec<String>>;
}
