//! Minimal Puffin file writer implementing the binary format directly.
//!
//! The Iceberg SDK's `PuffinWriter` requires `Blob` structs which have
//! `pub(crate)` fields and cannot be constructed externally. This module
//! provides a standalone Puffin writer that works with raw bytes and
//! produces files compatible with `iceberg::puffin::PuffinReader`.
//!
//! Puffin binary layout (see <https://iceberg.apache.org/puffin-spec/>):
//! ```text
//! [4 bytes: MAGIC = 0x50 0x46 0x41 0x31]
//! [blob0 bytes (optionally compressed)]
//! [blob1 bytes (optionally compressed)]
//! ...
//! [4 bytes: MAGIC]
//! [JSON footer payload (optionally LZ4-compressed)]
//! [4 bytes LE: footer_payload_length (u32)]
//! [4 bytes: flags (bit 0 set = footer payload is LZ4-compressed)]
//! [4 bytes: MAGIC]
//! ```

use std::collections::HashMap;

use bytes::Bytes;
use serde::Serialize;

use crate::error::{IndexMetadataError, Result};

/// Puffin file magic bytes: "PFA1"
const PUFFIN_MAGIC: [u8; 4] = [0x50, 0x46, 0x41, 0x31];

/// The JSON structure of a Puffin footer payload.
/// Mirrors `iceberg::puffin::FileMetadata` for compatibility with `PuffinReader`.
#[derive(Debug, Serialize)]
struct FooterPayload {
    blobs: Vec<FooterBlobMetadata>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    #[serde(default)]
    properties: HashMap<String, String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct FooterBlobMetadata {
    r#type: String,
    fields: Vec<i32>,
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
    #[serde(rename = "sequence-number")]
    sequence_number: i64,
    offset: u64,
    length: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    #[serde(default)]
    compression_codec: String,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    #[serde(default)]
    properties: HashMap<String, String>,
}

/// Tracks metadata for a blob that has been written.
#[derive(Debug, Clone)]
struct BlobWriteRecord {
    blob_type: String,
    fields: Vec<i32>,
    snapshot_id: i64,
    sequence_number: i64,
    offset: u64,
    length: u64,
    compression_codec: String,
    properties: HashMap<String, String>,
}

/// Minimal Puffin file writer.
///
/// Writes blobs sequentially using a [`FileWrite`] stream and produces
/// a valid Puffin file compatible with the Apache Iceberg Puffin specification.
pub(crate) struct RawPuffinWriter {
    writer: Box<dyn iceberg::io::FileWrite>,
    records: Vec<BlobWriteRecord>,
    bytes_written: u64,
    properties: HashMap<String, String>,
    compress_footer: bool,
}

impl RawPuffinWriter {
    /// Creates a new Puffin writer and writes the header magic.
    pub async fn new(
        output_file: iceberg::io::OutputFile,
        properties: HashMap<String, String>,
        compress_footer: bool,
    ) -> Result<Self> {
        let mut writer = output_file
            .writer()
            .await
            .map_err(IndexMetadataError::IoError)?;

        // Write header magic
        let magic = Bytes::from_static(&PUFFIN_MAGIC);
        writer
            .write(magic)
            .await
            .map_err(IndexMetadataError::IoError)?;

        Ok(Self {
            writer,
            records: Vec::new(),
            bytes_written: PUFFIN_MAGIC.len() as u64,
            properties,
            compress_footer,
        })
    }

    /// Adds a blob to the Puffin file.
    ///
    /// `data` should already be compressed if `compression_codec` is non-empty.
    /// Uses the streaming [`FileWrite`] to append blob bytes.
    pub async fn add_blob(
        &mut self,
        blob_type: String,
        fields: Vec<i32>,
        snapshot_id: i64,
        sequence_number: i64,
        data: Vec<u8>,
        compression_codec: String,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let offset = self.bytes_written;
        let length = data.len() as u64;

        // Write blob data (appends to the file stream)
        self.writer
            .write(Bytes::from(data))
            .await
            .map_err(IndexMetadataError::IoError)?;

        self.bytes_written += length;

        self.records.push(BlobWriteRecord {
            blob_type,
            fields,
            snapshot_id,
            sequence_number,
            offset,
            length,
            compression_codec,
            properties,
        });

        Ok(())
    }

    /// Finalizes the Puffin file by writing the footer and closing the stream.
    ///
    /// Returns the total file size in bytes (header + blobs + footer).
    pub async fn finish(mut self) -> Result<u64> {
        // Build footer blob metadata from write records
        let blobs_meta: Vec<FooterBlobMetadata> = self
            .records
            .iter()
            .map(|r| FooterBlobMetadata {
                r#type: r.blob_type.clone(),
                fields: r.fields.clone(),
                snapshot_id: r.snapshot_id,
                sequence_number: r.sequence_number,
                offset: r.offset,
                length: r.length,
                compression_codec: r.compression_codec.clone(),
                properties: r.properties.clone(),
            })
            .collect();

        let footer_payload = FooterPayload {
            blobs: blobs_meta,
            properties: self.properties.clone(),
        };

        let json_bytes = serde_json::to_vec(&footer_payload)
            .map_err(IndexMetadataError::SerializationError)?;

        // Footer payload (always uncompressed for simplicity)
        let payload_bytes: Vec<u8> = if self.compress_footer {
            // Footer compression disabled — would require lz4_flex dependency.
            // The `compress_footer` flag being true but compression not available
            // means we still write an uncompressed footer with flags=0.
            json_bytes
        } else {
            json_bytes
        };
        let flags_byte0: u8 = 0; // uncompressed

        let payload_len = payload_bytes.len() as u32;

        // Build footer structure
        let footer_len = PUFFIN_MAGIC.len() + payload_bytes.len() + 4 + 4 + PUFFIN_MAGIC.len();
        let mut footer = Vec::with_capacity(footer_len);
        footer.extend_from_slice(&PUFFIN_MAGIC);
        footer.extend_from_slice(&payload_bytes);
        footer.extend_from_slice(&payload_len.to_le_bytes());
        footer.extend_from_slice(&[flags_byte0, 0, 0, 0]); // flags (4 bytes, little-endian)
        footer.extend_from_slice(&PUFFIN_MAGIC);

        self.writer
            .write(Bytes::from(footer))
            .await
            .map_err(IndexMetadataError::IoError)?;

        self.writer
            .close()
            .await
            .map_err(IndexMetadataError::IoError)?;

        Ok(self.bytes_written + footer_len as u64)
    }
}
