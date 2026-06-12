//! Puffin 文件读写（v6.0）。
//!
//! ## 文件命名约定
//!
//! - 注册表文件：`index_metadata_snap{snapshot_id}_v{version}.puffin`
//! - Segment 文件：`{index_name}_snap{snapshot_id}_seg{segment_id}_v{version}.puffin`
//!
//! ## COW 策略
//!
//! 每次索引更新（全量/增量/重建）新增 segment 文件，新写注册表文件，
//! 原子切换 `statistics-files` 指针。旧文件保留用于时间旅行。
//!
//! ## Puffin 文件结构
//!
//! ```text
//! [Blob 数据区]
//! [Footer JSON (Zstd 压缩)]
//! [Magic: "PFA1" (4 bytes)]
//! [Footer Length: i32 LE (4 bytes)]
//! ```

use std::collections::HashMap;
use std::io::{Cursor, Read, Seek, SeekFrom};

use arrow::array::{Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

use iceberg::io::FileIO;
use iceberg::puffin::{Blob, PuffinWriter, CompressionCodec};

use crate::{Index, IndexEntry, IndexError, IndexType};
use crate::registry::IndexRegistryEntry;

// ── 写入函数 ──────────────────────────────────────────────────────────

/// 将索引 RecordBatch 写入 segment Puffin 文件。
///
/// Segment 内部包含一个 `custom.idx.{btree,ivf}-v1` Blob，
/// 数据区为 Parquet 格式的索引条目。
pub async fn write_segment_file(
    index: &dyn Index, snapshot_id: i64, output_path: &str, file_io: &FileIO,
) -> Result<(), IndexError> {
    let batch = index.to_record_batch()?;
    if batch.num_rows() == 0 { return Ok(()); }
    let parquet_bytes = batch_to_parquet_bytes(&batch)?;
    let blob = Blob::builder()
        .r#type(index.index_type().blob_type().to_string())
        .fields(vec![index.field_id()])
        .snapshot_id(snapshot_id)
        .sequence_number(batch.num_rows() as i64)
        .data(parquet_bytes)
        .properties(HashMap::new())
        .build();
    let output = file_io.new_output(output_path)?;
    let mut writer = PuffinWriter::new(&output, HashMap::new(), false).await
        .map_err(|e| IndexError::Iceberg(e))?;
    writer.add(blob, CompressionCodec::None).await
        .map_err(|e| IndexError::Iceberg(e))?;
    writer.close().await.map_err(|e| IndexError::Iceberg(e))?;
    Ok(())
}

/// 写入/更新注册表文件（COW：每次重新生成整个文件，版本号自增）。
///
/// `output_path` 应为版本化路径，如 `index_metadata_snap1001_v3.puffin`。
pub async fn write_registry_file(
    entries: &[(String, IndexRegistryEntry)], // (索引名, entry)
    output_path: &str,
    file_io: &FileIO,
) -> Result<(), IndexError> {
    let output = file_io.new_output(output_path)?;
    let mut writer = PuffinWriter::new(&output, HashMap::new(), false).await
        .map_err(|e| IndexError::Iceberg(e))?;
    for (idx_name, entry) in entries {
        let json = entry.to_json();
        let blob = Blob::builder()
            .r#type(IndexType::meta_blob_type().to_string())
            .fields(vec![])
            .snapshot_id(-1)
            .sequence_number(0)
            .data(json.into_bytes())
            .properties(HashMap::from([
                ("index-name".into(), idx_name.clone()),
                ("index-uuid".into(), entry.index_uuid.clone()),
            ]))
            .build();
        writer.add(blob, CompressionCodec::None).await
            .map_err(|e| IndexError::Iceberg(e))?;
    }
    writer.close().await.map_err(|e| IndexError::Iceberg(e))?;
    Ok(())
}

// ── 读取函数 ──────────────────────────────────────────────────────────

/// Puffin footer 中单个 blob 的描述。
#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)]
struct PuffinBlobMeta {
    #[serde(rename = "type")]
    blob_type: String,
    #[serde(default)]
    fields: Vec<i32>,
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
    offset: i64,
    length: i64,
    #[serde(rename = "compression-codec", default)]
    compression_codec: Option<String>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

/// Puffin footer 结构。
#[derive(Debug, serde::Deserialize)]
struct PuffinFooter {
    blobs: Vec<PuffinBlobMeta>,
    #[serde(default)]
    #[allow(dead_code)]
    properties: HashMap<String, String>,
}

/// 读取 Puffin 文件的 footer（不解压 blob 数据）。
///
/// Puffin footer 结构（v1 spec）：
/// ```text
/// [MAGIC "PFA1" (4 bytes)]          ← Footer 开始
/// [Footer Payload (变长)]            ← 可能 LZ4 压缩
/// [Payload Length: u32 LE (4 bytes)] ← FOOTER_STRUCT 开始
/// [Flags: u32 (4 bytes)]            ← bit0=FooterPayloadCompressed
/// [MAGIC "PFA1" (4 bytes)]          ← 文件末尾
/// ```
/// FOOTER_STRUCT_LENGTH = 12, total overhead = 16
fn read_puffin_footer(path: &str) -> Result<PuffinFooter, IndexError> {
    match read_puffin_footer_once(path) {
        Ok(f) => return Ok(f),
        Err(_) => {
            // PuffinWriter::close() 返回后底层 iceberg FileIO 可能未完全落盘，
            // 等待 100ms 后重试一次（WSL 下 FileIO 异步写延迟可达数十 ms）
            std::thread::sleep(std::time::Duration::from_millis(100));
            read_puffin_footer_once(path)
        }
    }
}

fn read_puffin_footer_once(path: &str) -> Result<PuffinFooter, IndexError> {
    let local = path.trim_start_matches("file://");
    let mut file = std::fs::File::open(local)?;
    let file_len = file.metadata()?.len();

    // 最小：header PFA1(4) + footer PFA1(4) + FOOTER_STRUCT(12) + payload(1) + header MAGIC(4) ≈ 25
    if file_len < 24 {
        return Err(IndexError::Schema("Puffin file too small".into()));
    }

    // ── 1. 校验文件尾 PFA1 magic ──
    let mut magic_buf = [0u8; 4];
    file.seek(SeekFrom::End(-4))?;
    file.read_exact(&mut magic_buf)?;
    if &magic_buf != b"PFA1" {
        return Err(IndexError::Schema("Invalid Puffin magic at file end".into()));
    }

    // ── 2. 读 FOOTER_STRUCT（文件末 12 字节） ──
    const FOOTER_STRUCT_LEN: u64 = 12; // payload_len(4) + flags(4) + magic(4)
    let mut footer_struct = [0u8; 12];
    file.seek(SeekFrom::End(-(FOOTER_STRUCT_LEN as i64)))?;
    file.read_exact(&mut footer_struct)?;

    // ── 3. 解析 payload 长度 ──
    let payload_len = u32::from_le_bytes(footer_struct[0..4].try_into().unwrap()) as usize;

    // ── 4. 解析 flags ──
    let flags = u32::from_le_bytes(footer_struct[4..8].try_into().unwrap());
    let is_compressed = (flags & 0x01) != 0; // bit0 = FooterPayloadCompressed

    // 校验总长度
    let total_footer = 4 + payload_len + FOOTER_STRUCT_LEN as usize; // leading MAGIC + payload + FOOTER_STRUCT
    if total_footer > file_len as usize {
        return Err(IndexError::Schema(format!(
            "Footer+payload ({}) exceeds file size ({})", total_footer, file_len
        )));
    }

    // ── 5. 读 footer payload ──
    let payload_start = file_len as i64 - (FOOTER_STRUCT_LEN as i64) - payload_len as i64;
    file.seek(SeekFrom::Start(payload_start as u64))?;
    let mut payload_bytes = vec![0u8; payload_len];
    file.read_exact(&mut payload_bytes)?;

    // ── 6. 解压（如需要）──
    let footer_json = if is_compressed {
        lz4::block::decompress(&payload_bytes, None)
            .map(|d| String::from_utf8_lossy(&d).to_string())
            .map_err(|e| IndexError::Schema(format!("Footer LZ4 decompress: {}", e)))?
    } else {
        String::from_utf8(payload_bytes)
            .map_err(|e| IndexError::Schema(format!("Footer UTF-8: {}", e)))?
    };

    serde_json::from_str(&footer_json)
        .map_err(|e| IndexError::Schema(format!("Footer parse: {}", e)))
}

/// 读取 Puffin 文件中的 blob 数据（按 blob 元数据中的 offset/length）。
fn read_puffin_blob(path: &str, blob_meta: &PuffinBlobMeta) -> Result<Vec<u8>, IndexError> {
    let local = path.trim_start_matches("file://");
    let mut file = std::fs::File::open(local)?;
    file.seek(SeekFrom::Start(blob_meta.offset as u64))?;
    let mut data = vec![0u8; blob_meta.length as usize];
    file.read_exact(&mut data)?;

    // 如果压缩，解压
    if blob_meta.compression_codec.as_deref() == Some("zstd") {
        decompress_zstd(&data)
            .map_err(|e| IndexError::Schema(format!("Blob decompress: {}", e)))
    } else {
        Ok(data)
    }
}

/// 读取注册表文件，返回 (索引名, IndexRegistryEntry) 列表。
///
/// 注册表 Puffin 内部包含多个 `custom.idx.index-meta-v1` Blob，
/// 每个 Blob 的数据区为 JSON，`properties["index-name"]` 记录索引名。
pub fn read_registry_file(path: &str) -> Result<Vec<(String, IndexRegistryEntry)>, IndexError> {
    let footer = read_puffin_footer(path)?;
    let mut entries = Vec::new();
    for blob_meta in &footer.blobs {
        if blob_meta.blob_type == IndexType::meta_blob_type() {
            let data = read_puffin_blob(path, blob_meta)?;
            let json = String::from_utf8(data)
                .map_err(|e| IndexError::Schema(format!("Registry JSON UTF-8: {}", e)))?;
            if let Some(entry) = IndexRegistryEntry::from_json(&json) {
                let idx_name = blob_meta.properties
                    .get("index-name")
                    .cloned()
                    .unwrap_or_else(|| "unknown".into());
                entries.push((idx_name, entry));
            }
        }
    }
    Ok(entries)
}

/// 读取 segment 文件，返回其中的 IndexEntry 列表。
///
/// Segment 文件是 Parquet 格式（含 key/file_path/row_offset 列），
/// 包在 Puffin `custom.idx.btree-v1` 或 `custom.idx.ivf-flat-v1` Blob 中。
pub fn read_segment_entries(path: &str) -> Result<Vec<IndexEntry>, IndexError> {
    let footer = read_puffin_footer(path)?;
    let mut entries = Vec::new();
    for blob_meta in &footer.blobs {
        if blob_meta.blob_type == IndexType::BTree.blob_type()
            || blob_meta.blob_type == IndexType::Ivf.blob_type()
        {
            let data = read_puffin_blob(path, blob_meta)?;
            // data 是 Parquet 字节流 → 解析为 RecordBatch 提取 file_path + row_offset
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(
                bytes::Bytes::from(data), 8192,
            )
                .map_err(|e| IndexError::Parquet(e))?;
            for batch in reader {
                let batch = batch.map_err(|e| IndexError::Arrow(e))?;
                // 列 0: key (Int64/String), 列 1: file_path (String), 列 2: row_offset (Int64)
                let keys = batch.column(0);
                let paths = batch.column(1);
                let offsets = batch.column(2);
                for r in 0..batch.num_rows() {
                    let key = match keys.data_type() {
                        arrow::datatypes::DataType::Int64 => keys.as_any()
                            .downcast_ref::<Int64Array>()
                            .map(|a| Some(crate::btree::ScalarKey::Int(a.value(r)))),
                        arrow::datatypes::DataType::Int32 => keys.as_any()
                            .downcast_ref::<arrow::array::Int32Array>()
                            .map(|a| Some(crate::btree::ScalarKey::Int(a.value(r) as i64))),
                        arrow::datatypes::DataType::Utf8 => keys.as_any()
                            .downcast_ref::<StringArray>()
                            .map(|a| Some(crate::btree::ScalarKey::Str(a.value(r).to_string()))),
                        _ => None,
                    }.unwrap_or(None);
                    entries.push(IndexEntry {
                        key,
                        file_path: paths.as_any()
                            .downcast_ref::<StringArray>()
                            .map(|a| a.value(r).to_string())
                            .unwrap_or_default(),
                        row_offset: offsets.as_any()
                            .downcast_ref::<Int64Array>()
                            .map(|a| a.value(r) as u64)
                            .unwrap_or(0),
                    });
                }
            }
        }
    }
    Ok(entries)
}

/// 从索引目录扫描，找出注册表文件的最新版本号。
///
/// 用于确定下一个版本号（COW）。
pub fn next_registry_version(indices_dir: &str, snapshot_id: i64) -> u32 {
    let prefix = format!("index_metadata_snap{}_v", snapshot_id);
    let mut max_ver = 0u32;
    if let Ok(entries) = std::fs::read_dir(indices_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(rest) = name.strip_prefix(&prefix) {
                if let Some(ver_str) = rest.trim_end_matches(".puffin").split('_').next() {
                    if let Ok(v) = ver_str.parse::<u32>() {
                        if v > max_ver { max_ver = v; }
                    }
                }
            }
        }
    }
    max_ver + 1
}

/// 生成版本化的注册表文件路径。
pub fn registry_path(indices_dir: &str, snapshot_id: i64, version: u32) -> String {
    format!("{}/index_metadata_snap{}_v{}.puffin", indices_dir, snapshot_id, version)
}

/// 生成版本化的 segment 文件路径。
///
/// `segment_id` 格式为 "seg0"、"seg1" 等，已包含 "seg" 前缀。
pub fn segment_path(
    indices_dir: &str, index_name: &str,
    snapshot_id: i64, segment_id: &str, version: u32,
) -> String {
    format!("{}/{}_snap{}_{}_v{}.puffin", indices_dir, index_name, snapshot_id, segment_id, version)
}

/// 从索引目录读取当前有效的注册表文件路径（版本最大的那个）。
///
/// 如果不存在则返回 None。
pub fn find_current_registry(indices_dir: &str, snapshot_id: i64) -> Option<String> {
    let prefix = format!("index_metadata_snap{}_v", snapshot_id);
    let mut best_ver: i32 = -1;
    let mut best_path = None;
    if let Ok(entries) = std::fs::read_dir(indices_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(rest) = name.strip_prefix(&prefix) {
                if let Some(ver_str) = rest.trim_end_matches(".puffin").split('_').next() {
                    if let Ok(v) = ver_str.parse::<i32>() {
                        if v > best_ver {
                            best_ver = v;
                            best_path = Some(entry.path().to_string_lossy().to_string());
                        }
                    }
                }
            }
        }
    }
    best_path
}

/// 查找任意 snapshot 下版本最大的注册表（不限制 snapshot_id）。
///
/// 用于 INSERT 后快照变更时仍能找到上次 BUILD 的注册表。
pub fn find_latest_registry(indices_dir: &str) -> Option<String> {
    let mut best_ver: i32 = -1;
    let mut best_name = String::new();
    let mut best_path = None;
    if let Ok(entries) = std::fs::read_dir(indices_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with("index_metadata_snap") && name.ends_with(".puffin") {
                // 提取版本号：index_metadata_snap{snap}_v{ver}.puffin
                if let Some(ver_part) = name.rsplit('_').next() {
                    if let Some(ver_str) = ver_part.trim_end_matches(".puffin").strip_prefix('v') {
                        if let Ok(v) = ver_str.parse::<i32>() {
                            // 版本号更大，或版本相同但文件名更大（snapshot ID 更晚）
                            if v > best_ver || (v == best_ver && name > best_name) {
                                best_ver = v;
                                best_name = name.clone();
                                best_path = Some(entry.path().to_string_lossy().to_string());
                            }
                        }
                    }
                }
            }
        }
    }
    best_path
}

/// 扫描现有 segment 文件（按 index_name 前缀过滤），返回全路径列表。
///
/// 用于增量构建时收集已有的 segment 并写入新的 registry。
pub fn list_existing_segments(indices_dir: &str, index_name: &str) -> Vec<String> {
    let prefix = format!("{}_snap", index_name);
    let mut paths = Vec::new();
    if let Ok(entries) = std::fs::read_dir(indices_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with(&prefix) && name.ends_with(".puffin") {
                paths.push(entry.path().to_string_lossy().to_string());
            }
        }
    }
    paths.sort();
    paths
}

// ── 内部辅助函数 ──────────────────────────────────────────────────────

/// 解压 blob 数据（Zstd 为主，降级 LZ4）。
fn decompress_zstd(data: &[u8]) -> Result<Vec<u8>, String> {
    zstd::stream::decode_all(Cursor::new(data))
        .or_else(|_| lz4::block::decompress(data, None))
        .map_err(|e| e.to_string())
}

fn batch_to_parquet_bytes(batch: &RecordBatch) -> Result<Vec<u8>, IndexError> {
    let mut cursor = Cursor::new(Vec::new());
    let props = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::default()))
        .build();
    let mut writer = ArrowWriter::try_new(&mut cursor, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(cursor.into_inner())
}

// ── 单元测试 ──────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::btree::BTreeIndex;
    use crate::registry::IndexRegistryEntry;
    use std::io::Write;

    fn temp_dir_unique(name: &str) -> String {
        let dir = std::env::temp_dir().join(format!("idx_{}_{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).ok();
        dir.to_string_lossy().to_string()
    }

    fn make_file_io() -> FileIO {
        FileIO::new_with_fs()
    }

    #[tokio::test]
    async fn test_write_and_read_registry() {
        let dir = temp_dir_unique("reg");
        let reg_path = format!("{}/index_metadata_snap1001_v1.puffin", dir);
        let entry = IndexRegistryEntry::new();
        let uuid = entry.index_uuid.clone();

        let file_io = make_file_io();
        write_registry_file(&[("idx_test".into(), entry)], &reg_path, &file_io)
            .await
            .expect("write_registry_file");

        // 验证文件存在且非空
        let meta = std::fs::metadata(&reg_path).expect("file should exist");
        assert!(meta.len() > 8, "Puffin file too small: {}", meta.len());

        // 读回
        let entries = read_registry_file(&reg_path).expect("read_registry_file");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, "idx_test");
        assert_eq!(entries[0].1.index_uuid, uuid);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_write_and_read_segment() {
        let dir = temp_dir_unique("seg");
        let seg_path = format!("{}/test_seg.puffin", dir);

        let index = BTreeIndex::new("test", "t", "col", 1);
        let arr = arrow::array::Int64Array::from(vec![10i64, 20, 30]);
        index.insert_scalar(&arr, "file:///data/file1.parquet", 0);

        let file_io = make_file_io();
        write_segment_file(&index, 1001, &seg_path, &file_io)
            .await
            .expect("write_segment_file");

        let meta = std::fs::metadata(&seg_path).expect("file should exist");
        assert!(meta.len() > 8, "Puffin file too small: {}", meta.len());

        // 读回
        let entries = read_segment_entries(&seg_path).expect("read_segment_entries");
        assert_eq!(entries.len(), 3);
        assert!(entries.iter().all(|e| e.file_path.contains("file1.parquet")));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_registry_version_paths() {
        assert_eq!(
            registry_path("/tmp/idx", 1001, 3),
            "/tmp/idx/index_metadata_snap1001_v3.puffin"
        );
        assert_eq!(
            segment_path("/tmp/idx", "idx_age", 1001, "seg0", 1),
            "/tmp/idx/idx_age_snap1001_seg0_v1.puffin"
        );
    }

    #[test]
    fn test_next_registry_version() {
        let dir = temp_dir_unique("nextver");
        for v in &[1u32, 2, 3] {
            let path = format!("{}/index_metadata_snap1001_v{}.puffin", dir, v);
            std::fs::File::create(&path).unwrap();
        }
        assert_eq!(next_registry_version(&dir, 1001), 4);
        assert_eq!(next_registry_version(&dir, 9999), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_find_current_registry() {
        let dir = temp_dir_unique("findcur");
        for v in &[1u32, 2, 5] {
            let path = format!("{}/index_metadata_snap1001_v{}.puffin", dir, v);
            std::fs::File::create(&path).unwrap();
        }
        let current = find_current_registry(&dir, 1001).expect("should find");
        assert!(current.ends_with("_v5.puffin"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_puffin_footer_read() {
        let dir = temp_dir_unique("puffin");
        let path = format!("{}/test.puffin", dir);

        // 手写一个最小 Puffin 文件（v1 spec 正确格式）
        // 结构:
        //   [Header PFA1(4B)]
        //   [blob data(10B)]
        //   [Footer leading PFA1(4B)]          ← 新格式增加
        //   [footer JSON payload]
        //   [payload_len: u32 LE(4B)]           ← FOOTER_STRUCT 开始
        //   [flags: u32 LE(4B)]                ← 0 = 无压缩
        //   [Footer trailing PFA1(4B)]         ← 文件末尾
        let footer_json = r#"{"blobs":[{"type":"custom.idx.index-meta-v1","fields":[],"snapshot-id":1001,"offset":4,"length":10,"properties":{"index-name":"idx_test"}}]}"#;
        let footer_payload = footer_json.as_bytes();

        let mut file = std::fs::File::create(&path).unwrap();
        file.write_all(b"PFA1").unwrap();                     // header magic (4B)
        file.write_all(b"0123456789").unwrap();               // blob data (10B)
        file.write_all(b"PFA1").unwrap();                     // footer leading magic (4B)
        file.write_all(footer_payload).unwrap();               // footer JSON payload
        file.write_all(&(footer_payload.len() as u32).to_le_bytes()).unwrap(); // payload_len (4B)
        file.write_all(&0u32.to_le_bytes()).unwrap();          // flags (4B, uncompressed)
        file.write_all(b"PFA1").unwrap();                      // footer trailing magic (4B)
        drop(file);

        let footer = read_puffin_footer(&path).expect("read footer");
        assert_eq!(footer.blobs.len(), 1);
        assert_eq!(footer.blobs[0].blob_type, "custom.idx.index-meta-v1");
        assert_eq!(footer.blobs[0].properties.get("index-name").unwrap(), "idx_test");

        // 读 blob
        let data = read_puffin_blob(&path, &footer.blobs[0]).expect("read blob");
        assert_eq!(data, b"0123456789");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
