use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

use super::raw_puffin_writer::RawPuffinWriter;
use super::reader::PuffinIndexReader;
use super::writer::{IndexWriter, PuffinIndexWriter};
use crate::error::{IndexMetadataError, Result};
use crate::index::description::{describe_indices, IndexCriteria, IndexDescription};
use crate::metadata::index_file::IndexFile;
use crate::metadata::index_metadata::{
    IndexMetadata, INDEX_METADATA_BLOB_TYPE,
    index_blob_type, registry_file_name, segment_file_name,
};

// ═══════════════════════════════════════════════════════════════════════
//  IndexStore trait
// ═══════════════════════════════════════════════════════════════════════

#[async_trait]
pub trait IndexStore: std::fmt::Debug + Send + Sync {
    async fn new_index_file(
        &self, name: &str, blob_type: &str,
        snapshot_id: i64, sequence_number: i64, field_ids: Vec<i32>,
    ) -> Result<Box<dyn IndexWriter>>;

    async fn open_index_file(
        &self, name: &str, base_blob_type: &str,
    ) -> Result<Arc<PuffinIndexReader>>;

    async fn copy_index_file(
        &self, name: &str, dest_store: &dyn IndexStore, new_name: &str,
    ) -> Result<IndexFile>;

    async fn rename_index_file(&self, name: &str, new_name: &str) -> Result<IndexFile>;
    async fn delete_index_file(&self, name: &str) -> Result<()>;
    async fn list_files_with_sizes(&self) -> Result<Vec<IndexFile>>;
}

// ═══════════════════════════════════════════════════════════════════════
//  IndexBuildResult
// ═══════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone)]
pub struct IndexBuildResult {
    pub metadata: IndexMetadata,
    pub registry_path: String,
    pub segment_files: Vec<IndexFile>,
}

// ═══════════════════════════════════════════════════════════════════════
//  IcebergIndexStore
// ═══════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone)]
pub struct IcebergIndexStore {
    file_io: iceberg::io::FileIO,
    base_path: String,
}

impl IcebergIndexStore {
    pub fn new(file_io: iceberg::io::FileIO, base_path: String) -> Self {
        Self { file_io, base_path }
    }

    pub fn file_io(&self) -> &iceberg::io::FileIO { &self.file_io }
    pub fn base_path(&self) -> &str { &self.base_path }

    fn full_path(&self, name: &str) -> String {
        format!("{}/{}", self.base_path.trim_end_matches('/'), name)
    }

    // ── Registry I/O ───────────────────────────────────────────────

    /// Reads all [`IndexMetadata`] segments from the registry Puffin file.
    pub async fn read_index_metadata(
        &self, metadata_path: &str,
    ) -> Result<Vec<IndexMetadata>> {
        let input_file = self.file_io.new_input(metadata_path)
            .map_err(IndexMetadataError::IoError)?;
        let puffin_reader = iceberg::puffin::PuffinReader::new(input_file);
        let file_metadata = puffin_reader.file_metadata().await
            .map_err(IndexMetadataError::IoError)?.clone();

        let mut result = Vec::new();
        for blob_meta in file_metadata.blobs() {
            if blob_meta.blob_type() == INDEX_METADATA_BLOB_TYPE {
                let blob = puffin_reader.blob(blob_meta).await
                    .map_err(IndexMetadataError::IoError)?;
                let data = zstd::decode_all(blob.data())
                    .unwrap_or_else(|_| blob.data().to_vec());
                let mut meta: IndexMetadata = serde_json::from_slice(&data)
                    .map_err(IndexMetadataError::SerializationError)?;
                if meta.sequence_number == 0 {
                    meta.sequence_number = blob_meta.sequence_number();
                }
                result.push(meta);
            }
        }
        Ok(result)
    }

    /// Writes [`IndexMetadata`] segments into the registry Puffin file.
    pub async fn write_index_metadata(
        &self, path: &str, entries: &[IndexMetadata], file_props: HashMap<String, String>,
    ) -> Result<String> {
        let output_file = self.file_io.new_output(path)
            .map_err(IndexMetadataError::IoError)?;
        let mut writer = RawPuffinWriter::new(output_file, file_props, false).await?;
        for meta in entries {
            let json_bytes = serde_json::to_vec(meta)
                .map_err(IndexMetadataError::SerializationError)?;
            let compressed = zstd::encode_all(&json_bytes[..], 3).map_err(|e| {
                IndexMetadataError::InvalidMetadata(format!("Zstd compression failed: {e}"))
            })?;
            writer.add_blob(
                INDEX_METADATA_BLOB_TYPE.to_string(),
                meta.fields.clone(),
                meta.dataset_version,
                meta.sequence_number,
                compressed,
                "zstd".to_string(),
                meta.to_blob_properties(),
            ).await?;
        }
        writer.finish().await?;
        Ok(path.to_string())
    }

    /// Builds a StatisticsFile entry from metadata.
    pub async fn build_statistics_file(
        &self, snapshot_id: i64, metadata_path: &str, entries: &[IndexMetadata],
    ) -> Result<iceberg::spec::StatisticsFile> {
        let input_file = self.file_io.new_input(metadata_path)
            .map_err(IndexMetadataError::IoError)?;
        let file_meta = input_file.metadata().await
            .map_err(IndexMetadataError::IoError)?;
        let blob_metadata: Vec<iceberg::spec::BlobMetadata> = entries.iter().map(|meta| {
            iceberg::spec::BlobMetadata {
                r#type: INDEX_METADATA_BLOB_TYPE.to_string(),
                snapshot_id,
                sequence_number: meta.sequence_number,
                fields: meta.fields.clone(),
                properties: meta.to_blob_properties(),
            }
        }).collect();
        Ok(iceberg::spec::StatisticsFile {
            snapshot_id,
            statistics_path: metadata_path.to_string(),
            file_size_in_bytes: file_meta.size as i64,
            file_footer_size_in_bytes: 0,
            key_metadata: None,
            blob_metadata,
        })
    }

    // ── Full-build ────────────────────────────────────────────────

    pub async fn build_index<F, Fut>(
        &self, meta: IndexMetadata,
        registry_version: u32, segment_version: u32,
        write_segment: F,
    ) -> Result<IndexBuildResult>
    where
        F: Fn(Box<dyn IndexWriter>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let blob_type = index_blob_type(
            crate::metadata::index_metadata::IndexType::from_blob_type(&meta.implementation).type_name(),
            meta.index_version as u32,
        );
        let seg_file_name = segment_file_name(
            &meta.name, meta.dataset_version, &meta.uuid.to_string(), segment_version,
        );
        let writer = self.new_index_file(
            &seg_file_name, &blob_type, meta.dataset_version,
            meta.sequence_number, meta.fields.clone(),
        ).await?;
        write_segment(writer).await?;

        let seg_path = self.full_path(&seg_file_name);
        let registry_path = self.full_path(&registry_file_name(
            meta.dataset_version, registry_version,
        ));

        let mut meta = meta;
        meta.files = Some(vec![IndexFile { path: seg_path.clone(), size_bytes: 0 }]);

        self.write_index_metadata(&registry_path, &[meta.clone()], HashMap::new()).await?;

        Ok(IndexBuildResult {
            metadata: meta,
            registry_path,
            segment_files: vec![IndexFile { path: seg_path, size_bytes: 0 }],
        })
    }

    // ── Resolution: metadata.json → StatisticsFile → registry path ─

    /// Resolves the registry Puffin path from Iceberg [`TableMetadata`].
    ///
    /// Walks `metadata.statistics` entries, finds those whose `blob-metadata`
    /// contains a `custom.idx.index-meta-v1` blob, and returns the
    /// `statistics_path` — which is the `index_metadata.puffin` location.
    ///
    /// This is the bridge: `metadata.json → StatisticsFile → index_metadata.puffin`.
    pub fn resolve_registry_path(
        metadata: &iceberg::spec::TableMetadata,
        snapshot_id: Option<i64>,
    ) -> Result<String> {
        let candidates: Vec<&iceberg::spec::StatisticsFile> = if let Some(sid) = snapshot_id {
            metadata
                .statistics_for_snapshot(sid)
                .into_iter()
                .collect()
        } else {
            metadata.statistics_iter().collect()
        };

        // Find the first StatisticsFile that contains our blob type
        for sf in &candidates {
            for bm in &sf.blob_metadata {
                if bm.r#type == INDEX_METADATA_BLOB_TYPE {
                    return Ok(sf.statistics_path.clone());
                }
            }
        }

        Err(IndexMetadataError::InvalidMetadata(format!(
            "No index registry (type={INDEX_METADATA_BLOB_TYPE}) found in table metadata statistics"
        )))
    }

    // ── Upper-layer APIs (matching Lance's DatasetIndexExt) ───────

    /// Loads all index segments from a registry path.
    ///
    /// Prefer [`load_indices_from_table`] which resolves the path from
    /// Iceberg table metadata automatically.
    ///
    /// Matches Lance's `load_indices()`.
    pub async fn load_indices(&self, registry_path: &str) -> Result<Vec<IndexMetadata>> {
        self.read_index_metadata(registry_path).await
    }

    /// Loads all index segments by resolving the registry path from
    /// Iceberg [`TableMetadata`].
    ///
    /// Full flow: `metadata.json → statistics → statistics_path → read Puffin`.
    pub async fn load_indices_from_table(
        &self,
        metadata: &iceberg::spec::TableMetadata,
        snapshot_id: Option<i64>,
    ) -> Result<Vec<IndexMetadata>> {
        let path = Self::resolve_registry_path(metadata, snapshot_id)?;
        self.load_indices(&path).await
    }

    /// Loads a single index segment by UUID.
    ///
    /// Matches Lance's `load_index(uuid)`.
    pub async fn load_index(&self, registry_path: &str, uuid: &uuid::Uuid) -> Result<Option<IndexMetadata>> {
        let indices = self.load_indices(registry_path).await?;
        Ok(indices.into_iter().find(|idx| idx.uuid == *uuid))
    }

    /// Loads all segments with the given name (may return multiple deltas).
    ///
    /// Matches Lance's `load_indices_by_name(name)`.
    pub async fn load_indices_by_name(&self, registry_path: &str, name: &str) -> Result<Vec<IndexMetadata>> {
        let indices = self.load_indices(registry_path).await?;
        Ok(indices.into_iter().filter(|idx| idx.name == name).collect())
    }

    /// Loads the unique index for a name (errors if >1).
    ///
    /// Matches Lance's `load_index_by_name(name)`.
    pub async fn load_index_by_name(&self, registry_path: &str, name: &str) -> Result<Option<IndexMetadata>> {
        let mut indices = self.load_indices_by_name(registry_path, name).await?;
        match indices.len() {
            0 => Ok(None),
            1 => Ok(Some(indices.remove(0))),
            n => Err(IndexMetadataError::InvalidMetadata(format!(
                "Multiple ({n}) indices found for name '{name}'; use load_indices_by_name"
            ))),
        }
    }

    /// Aggregates segments by name, returning one [`IndexDescription`] per logical index.
    ///
    /// Optionally filters by [`IndexCriteria`].
    ///
    /// Matches Lance's `describe_indices(criteria)`.
    pub async fn describe_indices(
        &self, registry_path: &str, criteria: Option<IndexCriteria<'_>>,
    ) -> Result<Vec<Arc<dyn IndexDescription>>> {
        let indices = self.load_indices(registry_path).await?;
        describe_indices(indices, criteria.as_ref())
    }

    /// [`describe_indices`] variant that resolves the registry path from table metadata.
    pub async fn describe_indices_from_table(
        &self,
        metadata: &iceberg::spec::TableMetadata,
        snapshot_id: Option<i64>,
        criteria: Option<IndexCriteria<'_>>,
    ) -> Result<Vec<Arc<dyn IndexDescription>>> {
        let path = Self::resolve_registry_path(metadata, snapshot_id)?;
        self.describe_indices(&path, criteria).await
    }

    /// Finds the best matching scalar index for the given criteria.
    ///
    /// Matches Lance's `load_scalar_index(criteria)`.
    pub async fn load_scalar_index(
        &self, registry_path: &str, criteria: &IndexCriteria<'_>,
    ) -> Result<Option<IndexMetadata>> {
        let indices = self.load_indices(registry_path).await?;
        let candidates: Vec<&IndexMetadata> = indices
            .iter()
            .filter(|idx| {
                if idx.fields.is_empty() { return false; }
                if let Some(name) = criteria.has_name {
                    if idx.name != name { return false; }
                }
                true
            })
            .collect();
        Ok(candidates.first().map(|&m| m.clone()))
    }
}

// ═══════════════════════════════════════════════════════════════════════
//  IndexStore impl
// ═══════════════════════════════════════════════════════════════════════

#[async_trait]
impl IndexStore for IcebergIndexStore {
    async fn new_index_file(
        &self, name: &str, blob_type: &str,
        snapshot_id: i64, sequence_number: i64, field_ids: Vec<i32>,
    ) -> Result<Box<dyn IndexWriter>> {
        let schema = std::sync::Arc::new(arrow_schema::Schema::empty());
        let writer = PuffinIndexWriter::new(
            &self.file_io, self.full_path(name), blob_type.to_string(),
            field_ids, snapshot_id, sequence_number, schema,
        ).await?;
        Ok(Box::new(writer))
    }

    async fn open_index_file(
        &self, name: &str, base_blob_type: &str,
    ) -> Result<Arc<PuffinIndexReader>> {
        let input_file = self.file_io.new_input(&self.full_path(name))
            .map_err(IndexMetadataError::IoError)?;
        let reader = PuffinIndexReader::new(
            input_file, base_blob_type,
            std::sync::Arc::new(arrow_schema::Schema::empty()),
        ).await?;
        Ok(Arc::new(reader))
    }

    async fn copy_index_file(
        &self, _: &str, _: &dyn IndexStore, _: &str,
    ) -> Result<IndexFile> {
        Err(IndexMetadataError::InvalidMetadata("not implemented".into()))
    }

    async fn rename_index_file(&self, name: &str, new_name: &str) -> Result<IndexFile> {
        let src = self.full_path(name);
        let dst = self.full_path(new_name);
        let data = self.file_io.new_input(&src).map_err(IndexMetadataError::IoError)?
            .read().await.map_err(IndexMetadataError::IoError)?;
        self.file_io.new_output(&dst).map_err(IndexMetadataError::IoError)?
            .write(data).await.map_err(IndexMetadataError::IoError)?;
        self.file_io.delete(&src).await.map_err(IndexMetadataError::IoError)?;
        let size = self.file_io.new_input(&dst).map_err(IndexMetadataError::IoError)?
            .metadata().await.map_err(IndexMetadataError::IoError)?.size;
        Ok(IndexFile { path: dst, size_bytes: size })
    }

    async fn delete_index_file(&self, name: &str) -> Result<()> {
        self.file_io.delete(&self.full_path(name)).await.map_err(IndexMetadataError::IoError)
    }

    async fn list_files_with_sizes(&self) -> Result<Vec<IndexFile>> {
        Ok(Vec::new())
    }
}
