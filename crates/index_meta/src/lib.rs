//! # Iceberg Index Metadata
//!
//! Index abstraction layer modeled after Lance's index architecture.
//! Uses Puffin files as the storage format for both index metadata and data.

pub mod error;
pub mod index;
pub mod metadata;
pub mod plugin;
pub mod store;

// Metadata
pub use error::{IndexMetadataError, Result};
pub use metadata::index_file::IndexFile;
pub use metadata::index_metadata::{
    index_blob_type, registry_file_name, segment_file_name,
    IndexMetadata, IndexSegment, IndexType,
    INDEX_DATA_BLOB_TYPE_PREFIX, INDEX_METADATA_BLOB_TYPE,
};

// Index abstraction — matching Lance
pub use index::description::{
    describe_indices, IndexCriteria, IndexDescription, IndexDescriptionImpl,
};
pub use index::index_trait::Index;
pub use index::params::IndexParams;
pub use index::scalar::{
    ScalarIndex, ScalarIndexParams, SearchResult, SortRequirement, UpdateCriteria,
};
pub use index::vector::{DistanceType, VectorIndex};

// Plugin
pub use plugin::registry::ScalarIndexPlugin;
pub use plugin::training::{TrainingCriteria, TrainingRequest};

// Store
pub use store::iceberg_store::{IcebergIndexStore, IndexBuildResult, IndexStore};
pub use store::reader::{IndexReader, PuffinIndexReader};
pub use store::writer::{IndexWriter, PuffinIndexWriter};

// Statistics bridge
pub use metadata::statistic::{create_statistics_file, extract_index_metadata};
