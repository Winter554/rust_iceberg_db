use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Result;
use crate::index::scalar::ScalarIndex;
use crate::metadata::index_metadata::IndexMetadata;
use crate::plugin::training::TrainingRequest;
use crate::store::iceberg_store::IndexStore;

/// Plugin-based index lifecycle management — the central interface for
/// creating, loading, and managing typed indexes.
///
/// Each index type (BTree, Inverted, BloomFilter, etc.) provides a plugin
/// that implements this trait. The plugin handles:
/// - Creating training requests from JSON parameters
/// - Training new indexes from data streams
/// - Loading existing indexes from storage
/// - Providing statistics without full index load
/// - Converting index details to user-visible JSON
///
/// Maps to Lance's `ScalarIndexPlugin` (see `index_metadata_interfaces.md` section 7).
#[async_trait]
pub trait ScalarIndexPlugin: Send + Sync + std::fmt::Debug {
    /// Plugin name (e.g., `"BTree"`, `"Inverted"`, `"BloomFilter"`).
    /// This name is used as a key to look up the plugin from a registry.
    fn name(&self) -> &str;

    /// Version of the index format this plugin produces.
    /// Used for backward-compatibility checks when loading indexes.
    fn version(&self) -> u32;

    /// Whether this index type provides exact answers (vs. approximate/at-most).
    fn provides_exact_answer(&self) -> bool;

    /// Creates a [`TrainingRequest`] from JSON parameters and field information.
    ///
    /// The `params_json` is a JSON string specific to the index type
    /// (e.g., B-tree fanout, Bloom filter false positive rate).
    fn new_training_request(
        &self,
        params_json: &str,
        field_ids: &[i32],
    ) -> Result<Box<dyn TrainingRequest>>;

    /// Trains (builds) a new index from streaming data.
    ///
    /// # Arguments
    /// * `data` — Stream of RecordBatches to index.
    /// * `index_store` — The store to write index files into.
    /// * `request` — Training parameters (criteria + type-specific params).
    /// * `snapshot_id` — The Iceberg snapshot this index is built from.
    /// * `sequence_number` — Sequence number of the snapshot.
    ///
    /// # Returns
    /// [`IndexMetadata`] describing the newly created index, ready to be
    /// persisted to `index_metadata.puffin`.
    async fn train_index(
        &self,
        data: Box<
            dyn futures::Stream<Item = std::result::Result<arrow_array::RecordBatch, arrow_schema::ArrowError>>
                + Send
                + Unpin,
        >,
        index_store: &dyn IndexStore,
        request: Box<dyn TrainingRequest>,
        snapshot_id: i64,
        sequence_number: i64,
    ) -> Result<IndexMetadata>;

    /// Loads an existing index from storage.
    ///
    /// Reads the index data file referenced by `index_metadata`,
    /// reconstructs the in-memory index structure, and returns it.
    async fn load_index(
        &self,
        index_store: Arc<dyn IndexStore>,
        index_metadata: &IndexMetadata,
    ) -> Result<Arc<dyn ScalarIndex>>;

    /// Loads statistics without loading the full index into memory.
    ///
    /// This is an optimization: statistics can be read from the Puffin
    /// blob properties or a small header without deserializing all index data.
    async fn load_statistics(
        &self,
        _index_store: Arc<dyn IndexStore>,
        _index_metadata: &IndexMetadata,
    ) -> Result<Option<serde_json::Value>> {
        Ok(None)
    }

    /// Converts index details (from [`IndexMetadata::details`]) into a
    /// user-visible JSON object.
    ///
    /// This is used for introspection and debugging (e.g., `DESCRIBE INDEX`).
    fn details_as_json(&self, index_metadata: &IndexMetadata) -> Result<serde_json::Value>;
}
