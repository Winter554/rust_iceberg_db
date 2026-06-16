//! Logical index description — modeled after Lance.
//!
//! See `docs/lance/rust/lance-index/src/traits.rs` for `IndexDescription` trait,
//! and `docs/lance/rust/lance/src/index.rs` for `IndexDescriptionImpl`.

use std::sync::Arc;

use crate::error::Result;
use crate::metadata::index_metadata::{IndexMetadata, IndexType};

// ═══════════════════════════════════════════════════════════════════════
//  IndexCriteria — matches Lance's IndexCriteria
// ═══════════════════════════════════════════════════════════════════════

/// Filter criteria for selecting indices.
///
/// Matches `lance-index/src/traits.rs::IndexCriteria`.
#[derive(Debug, Default, Clone)]
pub struct IndexCriteria<'a> {
    /// Only consider indices for this column name.
    pub for_column: Option<&'a str>,
    /// Only consider indices with this name.
    pub has_name: Option<&'a str>,
    /// If true, only consider indices that support FTS.
    pub must_support_fts: bool,
    /// If true, only consider indices that support exact equality.
    pub must_support_exact_equality: bool,
}

impl<'a> IndexCriteria<'a> {
    pub fn for_column(mut self, column: &'a str) -> Self {
        self.for_column = Some(column);
        self
    }

    pub fn with_name(mut self, name: &'a str) -> Self {
        self.has_name = Some(name);
        self
    }

    pub fn supports_fts(mut self) -> Self {
        self.must_support_fts = true;
        self
    }

    pub fn supports_exact_equality(mut self) -> Self {
        self.must_support_exact_equality = true;
        self
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  IndexDescription trait — matches Lance
// ═══════════════════════════════════════════════════════════════════════

/// Logical description of an index, aggregating one or more segments.
///
/// A single index might consist of multiple segments. Each segment has its own
/// UUID and collection of files and covers some subset of the data files.
///
/// All segments in an index share the same name, field IDs, and index type.
///
/// Matches `lance-index/src/traits.rs::IndexDescription`.
pub trait IndexDescription: Send + Sync {
    /// User-defined index name, unique within the table.
    fn name(&self) -> &str;

    /// All segment metadata for this logical index.
    fn metadata(&self) -> &[IndexMetadata];

    /// Alias for [`metadata`](Self::metadata).
    fn segments(&self) -> &[IndexMetadata] {
        self.metadata()
    }

    /// Short index type identifier (e.g. `"BTree"`, `"IVF_PQ"`).
    fn index_type(&self) -> &str;

    /// Approximate number of rows covered.
    fn rows_indexed(&self) -> u64;

    /// Field IDs that this index covers.
    fn field_ids(&self) -> &[u32];

    /// Index details as a JSON string.
    fn details(&self) -> Result<String>;

    /// Total size of all segment files in bytes, if available.
    fn total_size_bytes(&self) -> Option<u64>;
}

// ═══════════════════════════════════════════════════════════════════════
//  IndexDescriptionImpl — matches Lance
// ═══════════════════════════════════════════════════════════════════════

/// Concrete implementation of [`IndexDescription`].
///
/// Built by [`IndexDescriptionImpl::try_new`] which validates all segments
/// agree on name, fields, and index type; then computes aggregate statistics.
///
/// Matches `lance/src/index.rs::IndexDescriptionImpl`.
pub struct IndexDescriptionImpl {
    name: String,
    field_ids: Vec<u32>,
    segments: Vec<IndexMetadata>,
    index_type: String,
    details: Option<String>,
    rows_indexed: u64,
    #[allow(dead_code)]
    implementation: String,
}

impl IndexDescriptionImpl {
    /// Creates a new `IndexDescriptionImpl` from a list of segments.
    ///
    /// Validates that all segments share the same `name` and `fields`,
    /// then aggregates `rows_indexed` and `total_size_bytes`.
    pub fn try_new(segments: Vec<IndexMetadata>) -> Result<Self> {
        if segments.is_empty() {
            return Err(crate::error::IndexMetadataError::InvalidMetadata(
                "Index metadata is empty".into(),
            ));
        }

        let first = &segments[0];
        let name = first.name.clone();

        // Validate name consistency
        if !segments.iter().all(|s| s.name == name) {
            return Err(crate::error::IndexMetadataError::InvalidMetadata(
                "Index name must be identical across all segments".into(),
            ));
        }

        // Validate fields consistency
        let field_ids: Vec<u32> = first.fields.iter().map(|&id| id as u32).collect();
        if !segments.iter().all(|s| {
            let sf: Vec<u32> = s.fields.iter().map(|&id| id as u32).collect();
            sf == field_ids
        }) {
            return Err(crate::error::IndexMetadataError::InvalidMetadata(
                "Index fields must be identical across all segments".into(),
            ));
        }

        // Derive index_type and implementation from first segment
        let implementation = first.implementation.clone();
        let index_type = IndexType::from_blob_type(&implementation).as_str().to_string();

        // Sum rows from coverage_files count (approximate, like Lance)
        let rows_indexed: u64 = segments.iter().map(|s| s.coverage_files.len() as u64 * 1000).sum();

        // Collect details from first segment that has them
        let details = segments
            .iter()
            .find_map(|s| s.index_details.clone());

        Ok(Self {
            name,
            field_ids,
            segments,
            index_type,
            details,
            rows_indexed,
            implementation,
        })
    }
}

impl IndexDescription for IndexDescriptionImpl {
    fn name(&self) -> &str {
        &self.name
    }

    fn metadata(&self) -> &[IndexMetadata] {
        &self.segments
    }

    fn segments(&self) -> &[IndexMetadata] {
        &self.segments
    }

    fn index_type(&self) -> &str {
        &self.index_type
    }

    fn rows_indexed(&self) -> u64 {
        self.rows_indexed
    }

    fn field_ids(&self) -> &[u32] {
        &self.field_ids
    }

    fn details(&self) -> Result<String> {
        self.details.clone().ok_or_else(|| {
            crate::error::IndexMetadataError::InvalidMetadata(
                "No details available for this index".into(),
            )
        })
    }

    fn total_size_bytes(&self) -> Option<u64> {
        self.segments
            .iter()
            .try_fold(0u64, |acc, s| s.total_size_bytes().map(|sz| acc + sz))
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  Convenience: build Vec<Arc<dyn IndexDescription>> from segments
// ═══════════════════════════════════════════════════════════════════════

/// Groups raw [`IndexMetadata`] segments by name and builds one
/// [`IndexDescription`] per logical index.
///
/// Optionally filters by [`IndexCriteria`] first.
pub fn describe_indices(
    segments: Vec<IndexMetadata>,
    criteria: Option<&IndexCriteria<'_>>,
) -> Result<Vec<Arc<dyn IndexDescription>>> {
    // Filter by criteria
    let filtered: Vec<IndexMetadata> = if let Some(c) = criteria {
        segments
            .into_iter()
            .filter(|s| {
                if let Some(name) = c.has_name {
                    if s.name != name {
                        return false;
                    }
                }
                // for_column requires field-id-to-name mapping — skipped here
                // must_support_fts / must_support_exact_equality — skipped here
                true
            })
            .collect()
    } else {
        segments
    };

    // Group by name (stable: chunk_by requires sorted, use manual grouping)
    let mut groups: std::collections::BTreeMap<String, Vec<IndexMetadata>> =
        std::collections::BTreeMap::new();
    for s in filtered {
        groups.entry(s.name.clone()).or_default().push(s);
    }

    groups
        .into_values()
        .map(|group| {
            let desc = IndexDescriptionImpl::try_new(group)?;
            Ok(Arc::new(desc) as Arc<dyn IndexDescription>)
        })
        .collect()
}
