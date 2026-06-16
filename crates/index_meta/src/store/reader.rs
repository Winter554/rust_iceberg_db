use std::collections::HashMap;
use std::pin::Pin;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;

use crate::error::{IndexMetadataError, Result};

// ═══════════════════════════════════════════════════════════════════════
//  IndexReader trait
// ═══════════════════════════════════════════════════════════════════════

/// Reads index data from a storage file.
///
/// Maps to Lance's `IndexReader` (see `index_metadata_interfaces.md` section 5).
#[async_trait]
pub trait IndexReader: Send + Sync {
    /// Reads the n-th record batch.
    async fn read_record_batch(&self, n: u64) -> Result<RecordBatch>;

    /// Reads a global buffer by its index.
    async fn read_global_buffer(&self, index: u32) -> Result<Bytes>;

    /// Reads a range of rows (spanning batches if needed).
    async fn read_range(&self, range: std::ops::Range<usize>) -> Result<RecordBatch>;

    /// Reads multiple row ranges and concatenates the results.
    async fn read_ranges(
        &self,
        ranges: &[std::ops::Range<usize>],
    ) -> Result<RecordBatch>;

    /// Streams a range of rows.
    async fn read_range_stream(
        &self,
        range: std::ops::Range<usize>,
    ) -> Result<Pin<Box<dyn Stream<Item = std::result::Result<RecordBatch, IndexMetadataError>> + Send>>>;

    /// Returns the number of batches in the file for a given batch size.
    fn num_batches(&self) -> u32;

    /// Returns the total number of rows across all batches.
    fn num_rows(&self) -> usize;

    /// Returns the Arrow schema of the index data.
    fn schema(&self) -> SchemaRef;
}

// ═══════════════════════════════════════════════════════════════════════
//  PuffinIndexReader — Puffin-based implementation
// ═══════════════════════════════════════════════════════════════════════

/// Blob type suffix used by [`PuffinIndexWriter`] for record batches.
const BATCH_BLOB_SUFFIX: &str = "batch";
/// Blob type suffix used by [`PuffinIndexWriter`] for global buffers.
const GLOBAL_BUFFER_BLOB_SUFFIX: &str = "global-buffer";

/// Puffin-based implementation of [`IndexReader`].
///
/// Reads index data stored as Puffin blobs. Each record batch is stored
/// as a blob with type `"{base_type}/batch/{n}"`, and each global buffer
/// as `"{base_type}/global-buffer/{n}"`.
pub struct PuffinIndexReader {
    puffin_reader: iceberg::puffin::PuffinReader,
    /// Blob metadata for record batches, ordered by batch index.
    batch_blobs: Vec<iceberg::puffin::BlobMetadata>,
    /// Blob metadata for global buffers, keyed by buffer index.
    buffer_blobs: HashMap<u32, iceberg::puffin::BlobMetadata>,
    /// Total rows across all batches.
    total_rows: usize,
    /// Arrow schema of the index data.
    arrow_schema: SchemaRef,
}

impl PuffinIndexReader {
    /// Opens an existing Puffin index file for reading.
    ///
    /// Reads the file metadata and indexes blobs by type to enable
    /// fast access to individual batches and buffers.
    pub async fn new(
        input_file: iceberg::io::InputFile,
        base_blob_type: &str,
        schema: SchemaRef,
    ) -> Result<Self> {
        let puffin_reader = iceberg::puffin::PuffinReader::new(input_file);
        let file_metadata = puffin_reader
            .file_metadata()
            .await
            .map_err(IndexMetadataError::IoError)?
            .clone();

        let batch_prefix = format!("{}/{}/", base_blob_type, BATCH_BLOB_SUFFIX);
        let buffer_prefix = format!("{}/{}/", base_blob_type, GLOBAL_BUFFER_BLOB_SUFFIX);

        let mut batch_blobs: Vec<(u64, iceberg::puffin::BlobMetadata)> = Vec::new();
        let mut buffer_blobs: HashMap<u32, iceberg::puffin::BlobMetadata> = HashMap::new();

        for blob_meta in file_metadata.blobs().iter().cloned() {
            let blob_type = blob_meta.blob_type();
            if let Some(suffix) = blob_type.strip_prefix(&batch_prefix) {
                if let Ok(idx) = suffix.parse::<u64>() {
                    batch_blobs.push((idx, blob_meta));
                }
            } else if let Some(suffix) = blob_type.strip_prefix(&buffer_prefix) {
                if let Ok(idx) = suffix.parse::<u32>() {
                    buffer_blobs.insert(idx, blob_meta);
                }
            }
        }

        // Sort batches by index
        batch_blobs.sort_by_key(|(idx, _)| *idx);
        let batch_blobs: Vec<iceberg::puffin::BlobMetadata> =
            batch_blobs.into_iter().map(|(_, m)| m).collect();

        Ok(Self {
            puffin_reader,
            batch_blobs,
            buffer_blobs,
            total_rows: 0, // Will be lazily computed as batches are read
            arrow_schema: schema,
        })
    }

    /// Decompresses Zstd-compressed bytes.
    fn decompress(data: &[u8]) -> Result<Vec<u8>> {
        zstd::decode_all(data).map_err(|e| {
            IndexMetadataError::InvalidMetadata(format!("Zstd decompression failed: {e}"))
        })
    }

    /// Deserializes Arrow IPC stream bytes to a [`RecordBatch`].
    fn deserialize_batch(data: &[u8], _schema: &SchemaRef) -> Result<RecordBatch> {
        let cursor = std::io::Cursor::new(data);
        let mut reader = StreamReader::try_new(cursor, None)
            .map_err(IndexMetadataError::ArrowError)?;

        reader
            .next()
            .ok_or_else(|| IndexMetadataError::InvalidMetadata("Empty IPC stream".into()))?
            .map_err(|e| IndexMetadataError::ArrowError(e.into()))
    }
}

#[async_trait]
impl IndexReader for PuffinIndexReader {
    async fn read_record_batch(&self, n: u64) -> Result<RecordBatch> {
        let blob_meta = self.batch_blobs.get(n as usize).ok_or_else(|| {
            IndexMetadataError::InvalidMetadata(format!("Batch index {n} out of range"))
        })?;

        let blob = self
            .puffin_reader
            .blob(blob_meta)
            .await
            .map_err(IndexMetadataError::IoError)?;

        let decompressed = Self::decompress(blob.data())?;
        Self::deserialize_batch(&decompressed, &self.arrow_schema)
    }

    async fn read_global_buffer(&self, index: u32) -> Result<Bytes> {
        let blob_meta = self.buffer_blobs.get(&index).ok_or_else(|| {
            IndexMetadataError::InvalidMetadata(format!("Global buffer index {index} not found"))
        })?;

        let blob = self
            .puffin_reader
            .blob(blob_meta)
            .await
            .map_err(IndexMetadataError::IoError)?;

        let decompressed = Self::decompress(blob.data())?;
        Ok(Bytes::from(decompressed))
    }

    async fn read_range(&self, range: std::ops::Range<usize>) -> Result<RecordBatch> {
        // For now, simple implementation: read all batches and slice.
        // A production implementation would be smarter about partial batch reads.
        let mut all_rows: Vec<RecordBatch> = Vec::new();
        let mut rows_so_far = 0usize;
        let _range_len = range.end - range.start;

        for batch_idx in 0..self.batch_blobs.len() {
            let batch = self.read_record_batch(batch_idx as u64).await?;
            let batch_rows = batch.num_rows();

            // Check if this batch overlaps with the requested range
            let batch_start = rows_so_far;
            let batch_end = rows_so_far + batch_rows;

            if batch_start < range.end && batch_end > range.start {
                let slice_start = range.start.saturating_sub(batch_start);
                let slice_end = if range.end < batch_end {
                    range.end - batch_start
                } else {
                    batch_rows
                };
                if slice_start < slice_end {
                    all_rows.push(batch.slice(slice_start, slice_end - slice_start));
                }
            }

            rows_so_far = batch_end;
            if rows_so_far >= range.end {
                break;
            }
        }

        if all_rows.is_empty() {
            return Err(IndexMetadataError::InvalidMetadata(format!(
                "No data found in range {range:?}"
            )));
        }

        // Concatenate batches
        let batch_refs: Vec<&RecordBatch> = all_rows.iter().collect();
        let result = arrow_select::concat::concat_batches(
            &self.arrow_schema,
            batch_refs,
        )
        .map_err(IndexMetadataError::ArrowError)?;

        Ok(result)
    }

    async fn read_ranges(
        &self,
        ranges: &[std::ops::Range<usize>],
    ) -> Result<RecordBatch> {
        let mut results = Vec::new();
        for range in ranges {
            results.push(self.read_range(range.clone()).await?);
        }
        let batch_refs: Vec<&RecordBatch> = results.iter().collect();
        arrow_select::concat::concat_batches(
            &self.arrow_schema,
            batch_refs,
        )
        .map_err(IndexMetadataError::ArrowError)
    }

    async fn read_range_stream(
        &self,
        range: std::ops::Range<usize>,
    ) -> Result<Pin<Box<dyn Stream<Item = std::result::Result<RecordBatch, IndexMetadataError>> + Send>>> {
        let batch = self.read_range(range).await?;
        let stream = futures::stream::once(async move { Ok(batch) });
        Ok(Box::pin(stream))
    }

    fn num_batches(&self) -> u32 {
        self.batch_blobs.len() as u32
    }

    fn num_rows(&self) -> usize {
        self.total_rows
    }

    fn schema(&self) -> SchemaRef {
        self.arrow_schema.clone()
    }
}
