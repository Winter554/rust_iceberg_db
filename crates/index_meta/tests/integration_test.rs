use std::collections::HashMap;
use std::sync::Arc;

use index_meta::index::description::{IndexCriteria, IndexDescription};
use index_meta::metadata::index_metadata::{
    IndexMetadata, IndexType, INDEX_METADATA_BLOB_TYPE,
    registry_file_name, segment_file_name,
};
use index_meta::metadata::statistic::create_statistics_file;
use index_meta::store::IcebergIndexStore;

fn sample_meta(name: &str, snapshot_id: i64) -> IndexMetadata {
    IndexMetadata {
        uuid: uuid::Uuid::new_v4(),
        name: name.to_string(),
        fields: vec![1, 2],
        dataset_version: snapshot_id,
        coverage_files: vec![
            "s3://b/part-00001.parquet".into(),
            "s3://b/part-00002.parquet".into(),
        ],
        index_details: Some(r#"{"fanout":32}"#.into()),
        index_version: 1,
        created_at: Some("2026-01-01 12:00:00".into()),
        files: None,
        sequence_number: snapshot_id,
        implementation: "custom.idx.btree-v1".into(),
        partition_id: 0,
    }
}

#[tokio::test]
async fn test_load_indices() {
    let file_io = iceberg::io::FileIO::new_with_memory();
    let store = IcebergIndexStore::new(file_io, "memory://indices/".into());
    let m1 = sample_meta("btree_idx", 100);
    let m2 = sample_meta("bitmap_idx", 100);
    let path = "memory://indices/index_metadata_snap100_v1.puffin";

    store.write_index_metadata(path, &[m1, m2], HashMap::new()).await.unwrap();
    let indices = store.load_indices(path).await.unwrap();
    assert_eq!(indices.len(), 2);
}

#[tokio::test]
async fn test_load_index_by_uuid() {
    let file_io = iceberg::io::FileIO::new_with_memory();
    let store = IcebergIndexStore::new(file_io, "memory://indices/".into());
    let meta = sample_meta("test", 100);
    let uid = meta.uuid;
    let path = "memory://indices/reg.puffin";

    store.write_index_metadata(path, &[meta], HashMap::new()).await.unwrap();
    let found = store.load_index(path, &uid).await.unwrap();
    assert!(found.is_some());
    assert_eq!(found.unwrap().uuid, uid);

    let not_found = store.load_index(path, &uuid::Uuid::new_v4()).await.unwrap();
    assert!(not_found.is_none());
}

#[tokio::test]
async fn test_load_indices_by_name() {
    let file_io = iceberg::io::FileIO::new_with_memory();
    let store = IcebergIndexStore::new(file_io, "memory://indices/".into());
    let m1 = sample_meta("idx_a", 100);
    let m2 = sample_meta("idx_a", 101); // same name, different version (delta)
    let m3 = sample_meta("idx_b", 100);
    let path = "memory://indices/reg.puffin";

    store.write_index_metadata(path, &[m1, m2, m3], HashMap::new()).await.unwrap();

    let a = store.load_indices_by_name(path, "idx_a").await.unwrap();
    assert_eq!(a.len(), 2);

    let b = store.load_indices_by_name(path, "idx_b").await.unwrap();
    assert_eq!(b.len(), 1);

    let none = store.load_indices_by_name(path, "no_such").await.unwrap();
    assert!(none.is_empty());
}

#[tokio::test]
async fn test_load_index_by_name_unique() {
    let file_io = iceberg::io::FileIO::new_with_memory();
    let store = IcebergIndexStore::new(file_io, "memory://indices/".into());
    let meta = sample_meta("unique_idx", 100);
    let path = "memory://indices/reg.puffin";

    store.write_index_metadata(path, &[meta], HashMap::new()).await.unwrap();

    let found = store.load_index_by_name(path, "unique_idx").await.unwrap();
    assert!(found.is_some());
}

#[tokio::test]
async fn test_describe_indices() {
    let file_io = iceberg::io::FileIO::new_with_memory();
    let store = IcebergIndexStore::new(file_io, "memory://indices/".into());

    // Two segments with same name → one logical index
    let m1 = sample_meta("btree_idx", 100);
    let m2 = sample_meta("btree_idx", 101);
    let m3 = sample_meta("other_idx", 100);
    let path = "memory://indices/reg.puffin";

    store.write_index_metadata(path, &[m1, m2, m3], HashMap::new()).await.unwrap();

    let descs: Vec<Arc<dyn IndexDescription>> = store.describe_indices(path, None).await.unwrap();
    assert_eq!(descs.len(), 2); // 2 logical indexes

    let btree = descs.iter().find(|d| d.name() == "btree_idx").unwrap();
    assert_eq!(btree.index_type(), "BTree");
    assert_eq!(btree.field_ids(), &[1u32, 2u32]);
    assert_eq!(btree.segments().len(), 2); // 2 segments aggregated

    let other = descs.iter().find(|d| d.name() == "other_idx").unwrap();
    assert_eq!(other.segments().len(), 1);
}

#[tokio::test]
async fn test_describe_indices_with_criteria() {
    let file_io = iceberg::io::FileIO::new_with_memory();
    let store = IcebergIndexStore::new(file_io, "memory://indices/".into());
    let path = "memory://indices/reg.puffin";

    store.write_index_metadata(path, &[
        sample_meta("idx_a", 100),
        sample_meta("idx_b", 100),
    ], HashMap::new()).await.unwrap();

    let criteria = IndexCriteria::default().with_name("idx_a");
    let descs = store.describe_indices(path, Some(criteria)).await.unwrap();
    assert_eq!(descs.len(), 1);
    assert_eq!(descs[0].name(), "idx_a");
}

#[test]
fn test_create_statistics_file() {
    let meta = sample_meta("test", 3055729675574597004);
    let sf = create_statistics_file(
        3055729675574597004, "s3://b/stats.puffin".into(), 413, 42, &[meta],
    );
    assert_eq!(sf.blob_metadata[0].r#type, INDEX_METADATA_BLOB_TYPE);
    assert_eq!(sf.blob_metadata[0].properties.get("index-name"), Some(&"test".into()));
}

#[test]
fn test_index_type_from_blob_type() {
    assert_eq!(IndexType::from_blob_type("custom.idx.btree-v1"), IndexType::BTree);
    assert_eq!(IndexType::from_blob_type("custom.idx.inverted-v2"), IndexType::Inverted);
}

#[test]
fn test_index_segment_to_metadata_roundtrip() {
    use index_meta::metadata::index_metadata::IndexSegment;

    let seg = IndexSegment {
        uuid: uuid::Uuid::new_v4(),
        coverage_files: vec!["f1.parquet".into(), "f2.parquet".into()],
        index_details: r#"{"fanout":32}"#.into(),
        index_version: 1,
    };

    // Segment → Metadata
    let meta = seg.clone().into_metadata(
        "test_idx".into(),
        vec![1, 2],
        100,
        100,
        "custom.idx.btree-v1".into(),
        Some("2026-01-01".into()),
    );
    assert_eq!(meta.name, "test_idx");
    assert_eq!(meta.fields, vec![1, 2]);
    assert_eq!(meta.coverage_files.len(), 2);
    assert_eq!(meta.index_version, 1);
    assert!(meta.index_details.is_some());

    // Metadata → Segment (roundtrip)
    let seg2 = IndexSegment::try_from(meta).unwrap();
    assert_eq!(seg2.uuid, seg.uuid);
    assert_eq!(seg2.coverage_files, seg.coverage_files);
    assert_eq!(seg2.index_details, seg.index_details);
}

#[test]
fn test_file_naming() {
    assert_eq!(registry_file_name(1001, 12), "index_metadata_snap1001_v12.puffin");
    assert_eq!(segment_file_name("btree", 1001, "uuid123", 1), "btree_snap1001_seguuid123_v1.puffin");
}
