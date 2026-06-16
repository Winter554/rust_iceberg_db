use serde::{Deserialize, Serialize};

use super::index_trait::Index;

/// Distance metric types for vector indexes.
///
/// Maps to Lance's `DistanceType` (see `index_metadata_interfaces.md` section 12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DistanceType {
    /// Euclidean (L2) distance.
    L2,
    /// Cosine distance (1 - cosine similarity).
    Cosine,
    /// Dot product distance (negative inner product).
    Dot,
    /// Hamming distance (for binary vectors).
    Hamming,
}

/// Vector (ANN) index metadata trait.
///
/// Extends [`Index`] with metadata methods specific to approximate nearest
/// neighbor indexes: row counts, distance metrics, partitioning information.
///
/// Maps to Lance's `VectorIndex` (see `index_metadata_interfaces.md` section 12).
pub trait VectorIndex: Index {
    /// Total number of rows in the index.
    fn num_rows(&self) -> u64;

    /// Row IDs of all indexed vectors.
    fn row_ids(&self) -> Box<dyn Iterator<Item = u64> + '_>;

    /// Distance metric type used by this index.
    fn metric_type(&self) -> DistanceType;

    /// Total number of partitions (for IVF-based indexes).
    fn total_partitions(&self) -> usize;

    /// Size of a specific partition.
    fn partition_size(&self, part_id: usize) -> usize;

    /// Whether this index can be loaded as an IVF sub-index on demand.
    fn is_loadable(&self) -> bool;

    /// Whether residual search is used
    /// (i.e., the quantized representation is used for pruning,
    /// but exact distances are computed on the residual).
    fn use_residual(&self) -> bool;

    /// Whether asynchronous partition preparation + synchronous execution
    /// search mode is supported.
    fn supports_prepared_partition_search(&self) -> bool {
        false
    }

    /// Auto-select partition search concurrency based on CPU pool size.
    fn auto_query_parallelism(&self, cpu_pool_size: usize) -> usize {
        // Default: one partition per CPU core, at least 1
        std::cmp::max(1, cpu_pool_size)
    }
}
