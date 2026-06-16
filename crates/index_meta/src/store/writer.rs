use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use bytes::Bytes;

use super::raw_puffin_writer::RawPuffinWriter;
use crate::error::{IndexMetadataError, Result};
use crate::metadata::index_file::IndexFile;

/// Blob type suffix for record batch blobs.
pub(crate) const BATCH_BLOB_SUFFIX: &str = "batch";
/// Blob type suffix for global buffer blobs.
pub(crate) const GLOBAL_BUFFER_BLOB_SUFFIX: &str = "global-buffer";

// ═══════════════════════════════════════════════════════════════════════
//  IndexWriter trait
// ═══════════════════════════════════════════════════════════════════════

/// Writes index data to a storage file.
///
/// Maps to Lance's `IndexWriter` (see `index_metadata_interfaces.md` section 4).
#[async_trait]
pub trait IndexWriter: Send {
    /// Writes a [`RecordBatch`], returning its 0-based batch index.
    async fn write_record_batch(&mut self, batch: RecordBatch) -> Result<u64>;

    /// Adds a global buffer (IVF centroids, PQ codebook, etc.), returning its index.
    async fn add_global_buffer(&mut self, data: Bytes) -> Result<u32>;

    /// Finishes writing and returns the file metadata.
    async fn finish(self: Box<Self>) -> Result<IndexFile>;

    /// Finishes writing with extra properties in the Puffin footer.
    async fn finish_with_metadata(
        self: Box<Self>,
        metadata: HashMap<String, String>,
    ) -> Result<IndexFile>;
}

// ═══════════════════════════════════════════════════════════════════════
//  PuffinIndexWriter — Puffin-based implementation
// ═══════════════════════════════════════════════════════════════════════

/// Puffin-based implementation of [`IndexWriter`].
///
/// Record batches are serialized via Arrow IPC stream format,
/// Zstd-compressed, and stored as individual Puffin blobs
/// with type `"{base_type}/batch/{n}"`.
pub struct PuffinIndexWriter {
    raw_writer: Option<RawPuffinWriter>,
    path: String,
    blob_type: String,
    field_ids: Vec<i32>,
    snapshot_id: i64,
    sequence_number: i64,
    batch_count: u64,
    buffer_count: u32,
    #[allow(dead_code)]
    schema: SchemaRef,
}

impl PuffinIndexWriter {
    /// Creates a new [`PuffinIndexWriter`].
    ///
    /// An `OutputFile` is created from `file_io` and `path`.
    pub async fn new(
        file_io: &iceberg::io::FileIO,
        path: String,
        blob_type: String,
        field_ids: Vec<i32>,
        snapshot_id: i64,
        sequence_number: i64,
        schema: SchemaRef,
    ) -> Result<Self> {
        let output_file = file_io
            .new_output(&path)
            .map_err(IndexMetadataError::IoError)?;
        let raw_writer = RawPuffinWriter::new(output_file, HashMap::new(), false).await?;

        Ok(Self {
            raw_writer: Some(raw_writer),
            path,
            blob_type,
            field_ids,
            snapshot_id,
            sequence_number,
            batch_count: 0,
            buffer_count: 0,
            schema,
        })
    }

    fn batch_blob_type(&self, n: u64) -> String {
        format!("{}/{}/{}", self.blob_type, BATCH_BLOB_SUFFIX, n)
    }

    fn buffer_blob_type(&self, n: u32) -> String {
        format!("{}/{}/{}", self.blob_type, GLOBAL_BUFFER_BLOB_SUFFIX, n)
    }

    /// Serializes a [`RecordBatch`] to Arrow IPC stream bytes.
    fn serialize_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
        let mut buffer = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buffer, &batch.schema())
                .map_err(IndexMetadataError::ArrowError)?;
            writer
                .write(batch)
                .map_err(IndexMetadataError::ArrowError)?;
            writer
                .finish()
                .map_err(IndexMetadataError::ArrowError)?;
        }
        Ok(buffer)
    }

    /// Compresses data with Zstd.
    fn compress(data: &[u8]) -> Result<Vec<u8>> {
        zstd::encode_all(data, 3).map_err(|e| {
            IndexMetadataError::InvalidMetadata(format!("Zstd compression failed: {e}"))
        })
    }
}

#[async_trait]
impl IndexWriter for PuffinIndexWriter {
    async fn write_record_batch(&mut self, batch: RecordBatch) -> Result<u64> {
        let batch_idx = self.batch_count;
        let blob_type = self.batch_blob_type(batch_idx);
        let ipc_bytes = Self::serialize_batch(&batch)?;
        let compressed = Self::compress(&ipc_bytes)?;

        let raw = self
            .raw_writer
            .as_mut()
            .ok_or_else(|| IndexMetadataError::InvalidMetadata("Writer already closed".into()))?;

        raw.add_blob(
            blob_type,
            self.field_ids.clone(),
            self.snapshot_id,
            self.sequence_number,
            compressed,
            "zstd".to_string(),
            HashMap::new(),
        )
        .await?;

        self.batch_count += 1;
        Ok(batch_idx)
    }

    async fn add_global_buffer(&mut self, data: Bytes) -> Result<u32> {
        let buffer_idx = self.buffer_count;
        let blob_type = self.buffer_blob_type(buffer_idx);
        let compressed = Self::compress(&data)?;

        let raw = self
            .raw_writer
            .as_mut()
            .ok_or_else(|| IndexMetadataError::InvalidMetadata("Writer already closed".into()))?;

        raw.add_blob(
            blob_type,
            self.field_ids.clone(),
            self.snapshot_id,
            self.sequence_number,
            compressed,
            "zstd".to_string(),
            HashMap::new(),
        )
        .await?;

        self.buffer_count += 1;
        Ok(buffer_idx)
    }

    async fn finish(self: Box<Self>) -> Result<IndexFile> {
        self.finish_with_metadata(HashMap::new()).await
    }

    async fn finish_with_metadata(
        mut self: Box<Self>,
        _metadata: HashMap<String, String>,
    ) -> Result<IndexFile> {
        let raw = self
            .raw_writer
            .take()
            .ok_or_else(|| IndexMetadataError::InvalidMetadata("Writer already closed".into()))?;

        let file_size = raw.finish().await?;

        Ok(IndexFile {
            path: self.path.clone(),
            size_bytes: file_size,
        })
    }
}
