//! Core index data structures — modeled after Lance's format.
//!
//! See `docs/lance/rust/lance-table/src/format/index.rs` for the reference.
//!
//! Key design:
//! - [`IndexMetadata`] = one physical segment (stored in Puffin blob JSON)
//! - [`IndexFile`] = a single file within that segment (see `super::index_file`)
//! - Multiple `IndexMetadata` with the same `name` form one logical index
//! - [`IndexDescription`] aggregates them into a logical view

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::index_file::IndexFile;

// ═══════════════════════════════════════════════════════════════════════
//  Blob type constants
// ═══════════════════════════════════════════════════════════════════════

pub const INDEX_METADATA_BLOB_TYPE: &str = "custom.idx.index-meta-v1";
pub const INDEX_DATA_BLOB_TYPE_PREFIX: &str = "custom.idx.";

pub fn index_blob_type(type_name: &str, version: u32) -> String {
    format!("{INDEX_DATA_BLOB_TYPE_PREFIX}{type_name}-v{version}")
}

// ═══════════════════════════════════════════════════════════════════════
//  IndexMetadata — matches Lance's `IndexMetadata` (one per segment)
// ═══════════════════════════════════════════════════════════════════════

/// Metadata for one physical index segment.
///
/// Stored as JSON (Zstd-compressed) in a `custom.idx.index-meta-v1` Puffin blob.
/// Multiple entries with the same [`name`](Self::name) form one logical index.
///
/// Matches `lance-table/src/format/index.rs::IndexMetadata`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IndexMetadata {
    /// Unique ID across all dataset versions.
    pub uuid: Uuid,

    /// Human-readable index name (shared by all segments of one logical index).
    pub name: String,

    /// Field IDs that this index covers.
    pub fields: Vec<i32>,

    /// The dataset version (snapshot ID) when this segment was last updated.
    pub dataset_version: i64,

    /// Data files (Parquet paths) covered by this segment.
    /// Maps to Lance's `fragment_bitmap` — set of covered data entities.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub coverage_files: Vec<String>,

    /// Index-type-specific details as a JSON string.
    /// Maps to Lance's `index_details: Option<Arc<prost_types::Any>>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_details: Option<String>,

    /// On-disk index format version.
    pub index_version: i32,

    /// Partition id in Iceberg.
    #[serde(default)]
    pub partition_id: i64,

    /// Implementation identifier for plugin lookup (e.g. `"custom.idx.btree-v1"`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub implementation: String,

    /// Timestamp when this segment was created (ISO-8601).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,

    /// List of files and their sizes for this segment.
    /// Enables `total_size_bytes()` without extra HEAD requests.
    /// `None` for indices created before file tracking was added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<IndexFile>>,

    // ── Iceberg-specific extensions ─────────────────────────────────
    /// Sequence number of the snapshot at build time.
    #[serde(default)]
    pub sequence_number: i64,
}

// ═══════════════════════════════════════════════════════════════════════
//  IndexSegment — API-layer creation input (Lance: api.rs::IndexSegment)
// ═══════════════════════════════════════════════════════════════════════

/// A single physical segment of a logical index — used as **input** during
/// index creation.
///
/// Its fields are required (non-Option), unlike [`IndexMetadata`] where some
/// fields are optional for backward compatibility. The logical index identity
/// (name / target column / dataset version) is provided separately by the
/// build API.
///
/// Converts into [`IndexMetadata`] via `From<IndexSegment>`.
///
/// Matches Lance's `api.rs::IndexSegment`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexSegment {
    /// Unique ID for this physical segment.
    pub uuid: Uuid,

    /// Data files (Parquet paths) covered by this segment.
    /// Maps to Lance's `fragment_bitmap: RoaringBitmap`.
    pub coverage_files: Vec<String>,

    /// Index-type-specific details as a JSON string.
    /// Maps to Lance's `index_details: Arc<prost_types::Any>`.
    pub index_details: String,

    /// On-disk index version for this segment.
    pub index_version: i32,
}

/// Converts a creation-time [`IndexSegment`] into the storage [`IndexMetadata`].
///
/// The caller must provide the index-level fields (`name`, `fields`,
/// `dataset_version`, etc.) that are shared across all segments of one
/// logical index.
///
/// Maps to Lance's `IntoIndexSegment` trait (reverse direction).
impl IndexSegment {
    /// Converts this segment into an [`IndexMetadata`], filling in
    /// index-level identity fields provided by the caller.
    pub fn into_metadata(
        self,
        name: String,
        fields: Vec<i32>,
        dataset_version: i64,
        sequence_number: i64,
        implementation: String,
        created_at: Option<String>,
    ) -> IndexMetadata {
        IndexMetadata {
            uuid: self.uuid,
            name,
            fields,
            dataset_version,
            coverage_files: self.coverage_files,
            index_details: Some(self.index_details),
            index_version: self.index_version,
            created_at,
            files: None,
            sequence_number,
            implementation,
            partition_id: 0,
        }
    }
}

/// Extracts an [`IndexSegment`] from stored [`IndexMetadata`].
///
/// Fails if `coverage_files` is empty or `index_details` is `None` —
/// these are required in the API layer even if optional in storage.
///
/// Maps to Lance's `IntoIndexSegment for IndexMetadata`.
impl TryFrom<IndexMetadata> for IndexSegment {
    type Error = crate::error::IndexMetadataError;

    fn try_from(meta: IndexMetadata) -> std::result::Result<Self, Self::Error> {
        if meta.coverage_files.is_empty() {
            return Err(crate::error::IndexMetadataError::InvalidMetadata(format!(
                "segment {} is missing coverage files", meta.uuid
            )));
        }
        let index_details = meta.index_details.ok_or_else(|| {
            crate::error::IndexMetadataError::InvalidMetadata(format!(
                "segment {} is missing index details", meta.uuid
            ))
        })?;
        Ok(Self {
            uuid: meta.uuid,
            coverage_files: meta.coverage_files,
            index_details,
            index_version: meta.index_version,
        })
    }
}

// ═══════════════════════════════════════════════════════════════════════

impl IndexMetadata {
    /// Returns the total size of all files in this segment, if known.
    pub fn total_size_bytes(&self) -> Option<u64> {
        self.files
            .as_ref()
            .map(|files| files.iter().map(|f| f.size_bytes).sum())
    }

    /// Derives a blob properties map for the StatisticsFile entry.
    pub fn to_blob_properties(&self) -> std::collections::HashMap<String, String> {
        let mut m = std::collections::HashMap::new();
        m.insert("index-name".into(), self.name.clone());
        m.insert(
            "index-type".into(),
            self.implementation.clone(),
        );
        m.insert("index-version".into(), self.index_version.to_string());
        m.insert("index-uuid".into(), self.uuid.to_string());
        m.insert("dataset-version".into(), self.dataset_version.to_string());
        m.insert(
            "field-ids".into(),
            serde_json::to_string(&self.fields).unwrap_or_default(),
        );
        if let Some(ref ca) = self.created_at {
            m.insert("created-at".into(), ca.clone());
        }
        if let Some(ref d) = self.index_details {
            m.insert("detail".into(), d.clone());
        }
        m
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  IndexType
// ═══════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum IndexType {
    BTree,
    Bitmap,
    Inverted,
    BloomFilter,
    ZoneMap,
    NGram,
    LabelList,
    IvfVector,
    HnswVector,
    #[serde(other)]
    Other,
}

impl IndexType {
    pub fn as_str(&self) -> &str {
        match self {
            Self::BTree => "BTree",
            Self::Bitmap => "Bitmap",
            Self::Inverted => "Inverted",
            Self::BloomFilter => "BloomFilter",
            Self::ZoneMap => "ZoneMap",
            Self::NGram => "NGram",
            Self::LabelList => "LabelList",
            Self::IvfVector => "IVF_Vector",
            Self::HnswVector => "HNSW_Vector",
            Self::Other => "Unknown",
        }
    }

    pub fn type_name(&self) -> &str {
        match self {
            Self::BTree => "btree",
            Self::Bitmap => "bitmap",
            Self::Inverted => "inverted",
            Self::BloomFilter => "bloomfilter",
            Self::ZoneMap => "zonemap",
            Self::NGram => "ngram",
            Self::LabelList => "labellist",
            Self::IvfVector => "ivfvector",
            Self::HnswVector => "hnswvector",
            Self::Other => "unknown",
        }
    }

    pub fn from_blob_type(s: &str) -> Self {
        let core = s.strip_prefix(INDEX_DATA_BLOB_TYPE_PREFIX).unwrap_or(s);
        let core = if let Some(pos) = core.rfind("-v") {
            &core[..pos]
        } else {
            core
        };
        match core {
            "btree" => Self::BTree,
            "bitmap" => Self::Bitmap,
            "inverted" => Self::Inverted,
            "bloomfilter" => Self::BloomFilter,
            "zonemap" => Self::ZoneMap,
            "ngram" => Self::NGram,
            "labellist" => Self::LabelList,
            "ivfvector" => Self::IvfVector,
            "hnswvector" => Self::HnswVector,
            _ => Self::Other,
        }
    }
}

impl std::fmt::Display for IndexType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  File naming
// ═══════════════════════════════════════════════════════════════════════

pub fn registry_file_name(snapshot_id: i64, version: u32) -> String {
    format!("index_metadata_snap{snapshot_id}_v{version}.puffin")
}

pub fn segment_file_name(
    index_name: &str,
    snapshot_id: i64,
    segment_id: &str,
    version: u32,
) -> String {
    format!("{index_name}_snap{snapshot_id}_seg{segment_id}_v{version}.puffin")
}
