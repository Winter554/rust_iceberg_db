//! Integration helpers: IndexMetadata ↔ Iceberg StatisticsFile.

use crate::error::{IndexMetadataError, Result};
use crate::metadata::index_metadata::{IndexMetadata, INDEX_METADATA_BLOB_TYPE};

pub fn create_statistics_file(
    snapshot_id: i64, metadata_path: String,
    file_size_in_bytes: i64, file_footer_size_in_bytes: i64,
    entries: &[IndexMetadata],
) -> iceberg::spec::StatisticsFile {
    let blob_metadata: Vec<iceberg::spec::BlobMetadata> = entries.iter().map(|meta| {
        iceberg::spec::BlobMetadata {
            r#type: INDEX_METADATA_BLOB_TYPE.to_string(),
            snapshot_id,
            sequence_number: meta.sequence_number,
            fields: meta.fields.clone(),
            properties: meta.to_blob_properties(),
        }
    }).collect();
    iceberg::spec::StatisticsFile {
        snapshot_id, statistics_path: metadata_path,
        file_size_in_bytes, file_footer_size_in_bytes,
        key_metadata: None, blob_metadata,
    }
}

pub async fn extract_index_metadata(
    file_io: &iceberg::io::FileIO, statistics_file: &iceberg::spec::StatisticsFile,
) -> Result<Vec<IndexMetadata>> {
    let input_file = file_io.new_input(&statistics_file.statistics_path)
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
