use std::any::Any;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use super::index_trait::Index;
use crate::error::Result;

/// Result of an index search.
///
/// Maps to Lance's search result semantics (exact, upper bound, lower bound).
#[derive(Debug, Clone)]
pub enum SearchResult {
    /// Exact result — the returned row IDs are precisely those matching the query.
    Exact(Vec<u64>),
    /// At-most result — an upper bound; all matching rows are within this set
    /// but there may be false positives.
    AtMost(Vec<u64>),
    /// At-least result — a lower bound; all rows in this set match, but there
    /// may be additional matching rows not included.
    AtLeast(Vec<u64>),
}

/// Criteria for incrementally updating an existing index.
///
/// Maps to Lance's `UpdateCriteria` (see `index_metadata_interfaces.md` section 11).
#[derive(Debug, Clone)]
pub struct UpdateCriteria {
    /// Whether old index data is required for the update.
    pub requires_old_data: bool,
    /// How the training data must be sorted.
    pub sort_requirement: SortRequirement,
    /// Whether row IDs are required.
    pub needs_row_id: bool,
    /// Whether row addresses are required.
    pub needs_row_addr: bool,
}

/// How training/update data must be sorted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortRequirement {
    /// No sorting required.
    None,
    /// Data must be sorted by the indexed column values.
    ByValue,
    /// Data must be sorted by row address.
    ByAddress,
}

/// Reusable index parameters derived from an existing index.
///
/// Maps to Lance's `ScalarIndexParams` (see `index_metadata_interfaces.md` section 11).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScalarIndexParams {
    /// The index plugin name (e.g., `"BTree"`, `"Inverted"`).
    pub index_name: String,
    /// JSON-encoded parameters specific to the index type.
    pub params_json: String,
}

/// Scalar index lifecycle trait.
///
/// Extends [`Index`] with operations specific to scalar (non-vector) indexes:
/// remapping, incremental update, parameter derivation, and search.
///
/// Maps to Lance's `ScalarIndex` (see `index_metadata_interfaces.md` section 11).
#[async_trait]
pub trait ScalarIndex: Index + std::fmt::Debug {
    /// Whether this index supports row ID remapping
    /// (i.e., can adjust internal row references without a full rebuild).
    fn can_remap(&self) -> bool;

    /// Returns the criteria that must be satisfied for an incremental update.
    fn update_criteria(&self) -> UpdateCriteria;

    /// Derives reusable index parameters from this existing index.
    /// This enables creating a new index with the same configuration.
    fn derive_index_params(&self) -> Result<ScalarIndexParams>;

    /// Searches this index.
    ///
    /// The `query` parameter is an opaque type — concrete implementations
    /// downcast to their specific query type.
    async fn search(&self, query: &dyn Any) -> Result<SearchResult>;
}
