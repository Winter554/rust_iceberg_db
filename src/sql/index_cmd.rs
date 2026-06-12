//! CREATE INDEX / DROP INDEX / BUILD INDEX 命令（v6.0）。
//!
//! ## v6.0 变更
//!
//! - 注册表文件版本化：`index_metadata_snap{id}_v{ver}.puffin`
//! - Segment 文件命名：`{idx_name}_snap{snap}_seg{id}_v{ver}.puffin`
//! - COW：每次更新新写注册表 + 原子切换 statistics-files 指针
//! - `index_uuid`：CREATE INDEX 时生成唯一标识
//! - `coverage_files`：BUILD INDEX 时记录实际覆盖的数据文件

use std::collections::HashSet;

use arrow::array::StringArray;
use futures::StreamExt;
use iceberg::{Catalog, TableIdent};
use sqlparser::ast::{CreateIndex, ObjectName};

use index_core::Index;
use index_core::registry::{IndexRegistryEntry, SegmentMeta};
use index_core::btree::BTreeIndex;
use index_core::storage;

use crate::core::db::DbContext;
use crate::debug;
use crate::error::DbError;
use crate::sql::QueryResult;
use crate::index::IndexType;

/// 索引目录路径（v6.1: 表级目录 `warehouse/default/{table}/indices/`）。
fn idx_dir(ctx: &DbContext, table_name: &str) -> String {
    format!("{}/default/{}/indices", ctx.warehouse_abs_path, table_name)
}

/// 读取索引的列名（v6.1: 从 blob metadata 的 `fields` 解析）。
///
/// `fields` 存的是 Iceberg field ID，通过 schema 反查列名。
/// 若找不到，回退到从索引名前缀反推（兼容旧索引）。
fn read_index_columns(table: &iceberg::table::Table, idx_name: &str) -> Vec<String> {
    for stat in table.metadata().statistics_iter() {
        for blob in &stat.blob_metadata {
            if blob.r#type == index_core::IndexType::meta_blob_type()
                && blob.properties.get("index-name").map(|n| n == idx_name).unwrap_or(false)
            {
                if !blob.fields.is_empty() {
                    let schema = table.metadata().current_schema();
                    return blob.fields.iter()
                        .filter_map(|&fid| {
                            schema.field_by_id(fid).map(|f| f.name.clone())
                        })
                        .collect();
                }
            }
        }
    }
    // 回退：从索引名反推
    idx_name.strip_prefix("idx_")
        .unwrap_or(idx_name)
        .split('_')
        .map(|s| s.to_string())
        .collect()
}

/// 检查表是否已有同名索引（从 statistics-files blob metadata 检测）。
fn table_has_index(table: &iceberg::table::Table, idx_name: &str) -> bool {
    for stat in table.metadata().statistics_iter() {
        for blob in &stat.blob_metadata {
            if blob.r#type == index_core::IndexType::meta_blob_type()
                && blob.properties.get("index-name").map(|n| n == idx_name).unwrap_or(false)
            {
                return true;
            }
        }
    }
    false
}

/// 从 blob metadata 读取索引元信息。返回 (index_type, index_uuid)。
fn read_index_meta_from_stats(table: &iceberg::table::Table, idx_name: &str) -> (IndexType, String) {
    for stat in table.metadata().statistics_iter() {
        for blob in &stat.blob_metadata {
            if blob.r#type == index_core::IndexType::meta_blob_type()
                && blob.properties.get("index-name").map(|n| n == idx_name).unwrap_or(false)
            {
                let idx_type = blob.properties.get("index-type")
                    .map(|t| if t == "IVF" { IndexType::Ivf } else { IndexType::BTree })
                    .unwrap_or(IndexType::BTree);
                let uuid = blob.properties.get("index-uuid")
                    .cloned()
                    .unwrap_or_else(|| String::from("unknown"));
                return (idx_type, uuid);
            }
        }
    }
    (IndexType::BTree, String::from("unknown"))
}

/// 获取当前快照中所有数据文件的路径（仅元数据，不读取文件内容）。
///
/// 用于 CHECKPOINT 增量对比：比对当前文件列表与上次构建的 coverage_files。
pub(crate) async fn get_current_data_files(table: &iceberg::table::Table) -> Result<Vec<String>, DbError> {
    let scan = table.scan().select_all().build().map_err(|e| DbError::Iceberg(e))?;
    let mut tasks = scan.plan_files().await.map_err(|e| DbError::Iceberg(e))?;
    let mut files = Vec::new();
    while let Some(task) = StreamExt::next(&mut tasks).await {
        let task = task.map_err(|e| DbError::Iceberg(e))?;
        files.push(task.data_file_path.clone());
    }
    Ok(files)
}

/// CREATE INDEX：生成 UUID，写空注册表 + 注册到 statistics-files。
///
/// v6.0 流程：
/// 1. 生成 index_uuid
/// 2. 写 `.type` 标记文件（标识索引类型）
/// 3. 写版本化注册表文件 `index_metadata_snap{snap}_v0.puffin`
/// 4. 通过 `update_statistics` 注册到 TableMetadata
pub async fn create_index(ctx: &DbContext, stmt: CreateIndex, idx_hint: &str) -> Result<QueryResult, DbError> {
    let table_name = stmt.table_name.to_string();
    let idx_name = stmt.name.as_ref().map(|n| n.to_string()).unwrap_or_else(|| {
        if stmt.columns.len() == 1 {
            format!("idx_{}", stmt.columns[0].column.expr)
        } else {
            let cols: Vec<String> = stmt.columns.iter().map(|c| c.column.expr.to_string()).collect();
            format!("idx_{}", cols.join("_"))
        }
    });
    if stmt.columns.is_empty() { return Err(DbError::UnsupportedSql("no columns".into())); }
    let col_name = stmt.columns.iter().map(|c| c.column.expr.to_string()).collect::<Vec<_>>().join("_");
    let idx_type = if idx_hint == "IVF" { IndexType::Ivf } else { IndexType::BTree };
    let is_ivf = idx_type == IndexType::Ivf;
    let ident = TableIdent::from_strs(["default", &table_name])?;
    if !ctx.catalog().table_exists(&ident).await? { return Err(DbError::TableNotFound(table_name)); }
    let table = ctx.catalog().load_table(&ident).await?;
    let field_id = table.metadata().current_schema().field_by_name(&col_name)
        .map(|f| f.id).ok_or_else(|| DbError::Schema(format!("Column '{}' not found", col_name)))?;
    let snapshot_id = table.metadata().current_snapshot().map(|s| s.snapshot_id()).unwrap_or(0);
    let cols_ref: Vec<&str> = vec![col_name.as_str()];

    let idx_dir = idx_dir(ctx, &table_name);
    std::fs::create_dir_all(&idx_dir)?;

    // 检查同名索引是否已存在（从 statistics-files 检测）
    if table_has_index(&table, &idx_name) {
        return Err(DbError::Schema(format!("Index '{}' already exists.", idx_name)));
    }

    // 生成 UUID
    let entry = IndexRegistryEntry::new();
    let index_uuid = entry.index_uuid.clone();

    // ── 全量扫描构建 segment ──
    let (total, seg_path, coverage_files) = scan_and_build_segment(
        ctx, &table, &idx_name, &table_name, &cols_ref, field_id, snapshot_id, is_ivf, 0,
    ).await?;

    // ── 写注册表（含 segment）──
    let (min_h, max_h) = compute_hash_range(&coverage_files);
    merge_and_write_registry(ctx, &idx_name, &index_uuid, vec![SegmentMeta {
        segment_id: "seg0".into(),
        segment_file_path: seg_path,
        coverage_files,
        stale_files: vec![],
        min_path_hash: min_h,
        max_path_hash: max_h,
        total_rows: total,
        source_snapshot_id: snapshot_id,
    }], &idx_dir, snapshot_id, &table_name, snapshot_id, field_id, is_ivf).await?;

    let type_str = if is_ivf { "IVF" } else { "BTREE" };
    Ok(QueryResult::Message(format!(
        "Index '{}' ({}) created on {}({}), built seg0, {} rows.",
        idx_name, type_str, table_name, col_name, total
    )))
}

/// DROP INDEX：扫描所有表目录，删除匹配的索引文件。
pub async fn drop_index(ctx: &DbContext, names: Vec<ObjectName>) -> Result<QueryResult, DbError> {
    // 提取索引名列表
    let idx_names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
    let ns_dir = format!("{}/default", ctx.warehouse_abs_path);
    let mut deleted = 0usize;

    if let Ok(tables) = std::fs::read_dir(&ns_dir) {
        for table_entry in tables.flatten() {
            if !table_entry.path().is_dir() { continue; }
            let idx_dir = table_entry.path().join("indices");
            if !idx_dir.exists() { continue; }

            for idx_name in &idx_names {
                if let Ok(files) = std::fs::read_dir(&idx_dir) {
                    for file in files.flatten() {
                        let fname = file.file_name().to_string_lossy().to_string();
                        if fname.starts_with(idx_name) || fname.starts_with("index_metadata") {
                            let _ = std::fs::remove_file(file.path());
                            deleted += 1;
                        }
                    }
                }
            }
        }
    }
    Ok(QueryResult::Message(format!("{} index file(s) deleted.", deleted)))
}

/// BUILD INDEX：增量 CHECKPOINT → 只扫描新文件 → segment → 更新注册表（v6.0 COW）。
///
/// ## 增量 CHECKPOINT 流程
///
/// 1. 获取当前快照全部数据文件路径（仅元数据，不读文件内容）
/// 2. 从现有注册表读取已有 segment 的 coverage_files
/// 3. 计算 diff：新文件 = 当前全部 - 已有覆盖
/// 4. 无新文件且已有 segment → "already up to date"
/// 5. 只扫描新文件构建增量 segment
/// 6. 合并已有 segment + 新 segment → 新版本注册表
/// 7. 记录 `last_indexed_snapshot_id`（下次 BUILD 比对用）
pub async fn build_index(ctx: &DbContext, sql: &str) -> Result<QueryResult, DbError> {
    let after_build = sql.trim()[11..].trim();
    let parts: Vec<&str> = after_build.splitn(2, " ON ").collect();
    if parts.len() != 2 { return Err(DbError::UnsupportedSql("Syntax: BUILD INDEX name ON table".into())); }
    let idx_name = parts[0].trim();
    let table_name = parts[1].trim().trim_matches(';').trim();
    let ident = TableIdent::from_strs(["default", table_name])?;
    if !ctx.catalog().table_exists(&ident).await? { return Err(DbError::TableNotFound(table_name.to_string())); }
    let table = ctx.catalog().load_table(&ident).await?;
    let snapshot_id = table.metadata().current_snapshot().map(|s| s.snapshot_id()).unwrap_or(0);
    let dir = idx_dir(ctx, table_name);
    let cols = read_index_columns(&table, idx_name);
    let cols_ref: Vec<&str> = cols.iter().map(|s| s.as_str()).collect();
    let _col_name = cols.join("_");
    let field_id = table.metadata().current_schema().field_by_name(&cols[0])
        .map(|f| f.id).unwrap_or(0);

    std::fs::create_dir_all(&dir)?;

    // ── 读取 UUID & 类型（v6.1: 从 blob metadata 读取）──
    let (idx_type, mut index_uuid) = read_index_meta_from_stats(&table, idx_name);
    if index_uuid == "unknown" {
        // 回退：从 registry 读取 UUID
        if let Some(reg_path) = storage::find_current_registry(&dir, snapshot_id) {
            if let Ok(entries) = storage::read_registry_file(&reg_path) {
                for (name, entry) in entries {
                    if name == idx_name { index_uuid = entry.index_uuid; break; }
                }
            }
        }
    }
    let is_ivf = idx_type == IndexType::Ivf;

    // ── CHECKPOINT: 获取当前数据文件 & 已有覆盖率 ──
    let current_files = get_current_data_files(&table).await?;
    let existing_coverage = collect_existing_coverage(&dir, idx_name, snapshot_id);
    debug!(ctx, "[BUILD INDEX] {}: snap={}, cur_files={}, exist_cov={}, registry={:?}",
        idx_name, snapshot_id, current_files.len(), existing_coverage.len(),
        storage::find_latest_registry(&dir));

    // 计算增量文件（首次构建：全部；后续构建：只差量）
    let new_files: Vec<String> = if existing_coverage.is_empty() {
        // 首次构建：扫全部
        current_files.clone()
    } else {
        current_files.iter()
            .filter(|f| !existing_coverage.contains(*f))
            .cloned()
            .collect()
    };

    if new_files.is_empty() {
        // 无新文件，检查是否已有 segment（完全没有才报错）
        let existing_segs = collect_segments_from_registry(&dir, idx_name, snapshot_id);
        if !existing_segs.is_empty() {
            return Ok(QueryResult::Message(format!(
                "Index '{}' is already up to date (snapshot {}).", idx_name, snapshot_id
            )));
        }
    }

    // ── 已有 segment（用于计算 seg_id 和合并） ──
    let existing_segs = collect_segments_from_registry(&dir, idx_name, snapshot_id);
    let seg_id = existing_segs.len();

    // ── 只扫描新文件 ──
    let (total, seg_path, coverage_files) = scan_files_and_build_segment(
        ctx, idx_name, table_name, &cols_ref, field_id, snapshot_id, is_ivf, seg_id, &new_files,
    ).await?;

    // ── 合并已有 segment + 新 segment ──
    let mut all_segments = existing_segs;
    let (min_h, max_h) = compute_hash_range(&coverage_files);
    all_segments.push(SegmentMeta {
        segment_id: format!("seg{}", seg_id),
        segment_file_path: seg_path.clone(),
        coverage_files,
        stale_files: vec![],
        min_path_hash: min_h,
        max_path_hash: max_h,
        total_rows: total,
        source_snapshot_id: snapshot_id,
    });

    // ── 合并注册表 + 写入（含 CHECKPOINT 快照 ID） ──
    merge_and_write_registry(ctx, idx_name, &index_uuid, all_segments, &dir, snapshot_id, table_name, snapshot_id, field_id, is_ivf).await?;

    let mode = if seg_id > 0 { "incremental" } else { "full" };
    Ok(QueryResult::Message(format!("Index '{}' built ({}, seg{}, {} rows, {} new files).",
        idx_name, mode, seg_id, total, new_files.len())))
}

/// REBUILD INDEX：全量重建，旧 segment 保留在磁盘（供时间旅行），
/// 但新注册表只引用新 segment。
///
/// 语法：`REBUILD INDEX name ON table`
pub async fn rebuild_index(ctx: &DbContext, sql: &str) -> Result<QueryResult, DbError> {
    let after = sql.trim()[14..].trim(); // 跳过 "REBUILD INDEX "
    let parts: Vec<&str> = after.splitn(2, " ON ").collect();
    if parts.len() != 2 {
        return Err(DbError::UnsupportedSql("Syntax: REBUILD INDEX name ON table".into()));
    }
    let idx_name = parts[0].trim();
    let table_name = parts[1].trim().trim_matches(';').trim();

    let ident = TableIdent::from_strs(["default", table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name.to_string()));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let snapshot_id = table.metadata().current_snapshot().map(|s| s.snapshot_id()).unwrap_or(0);
    let dir = idx_dir(ctx, table_name);
    let cols = read_index_columns(&table, idx_name);
    let cols_ref: Vec<&str> = cols.iter().map(|s| s.as_str()).collect();
    let _col_name = cols.join("_");
    let field_id = table.metadata().current_schema().field_by_name(&cols[0])
        .map(|f| f.id).unwrap_or(0);

    // v6.1: 从 blob metadata 读取 UUID 和类型
    let (idx_type, index_uuid) = read_index_meta_from_stats(&table, idx_name);
    let is_ivf = idx_type == IndexType::Ivf;

    // 全量扫描构建，忽略旧 segment
    let (total, seg_path, coverage_files) = scan_and_build_segment(
        ctx, &table, idx_name, table_name, &cols_ref, field_id, snapshot_id, is_ivf, 0,
    ).await?;

    std::fs::create_dir_all(&dir)?;

    // 新注册表：只含新建的 segment（旧 segment 保留在磁盘但不再引用）
    let (min_h, max_h) = compute_hash_range(&coverage_files);
    let new_seg = SegmentMeta {
        segment_id: "seg0".into(),
        segment_file_path: seg_path.clone(),
        coverage_files,
        stale_files: vec![],
        min_path_hash: min_h, max_path_hash: max_h,
        total_rows: total,
        source_snapshot_id: snapshot_id,
    };

    // 合并其他索引条目
    let mut all_entries_map: std::collections::HashMap<String, IndexRegistryEntry> = std::collections::HashMap::new();
    for (name, entry) in load_existing_registry_entries(&dir, snapshot_id) {
        all_entries_map.insert(name, entry);
    }
    all_entries_map.insert(idx_name.to_string(), IndexRegistryEntry {
        index_uuid: index_uuid.clone(),
        segments: vec![new_seg],
        last_indexed_snapshot_id: snapshot_id,
    });
    let merged: Vec<_> = all_entries_map.into_iter().collect();

    let ver = storage::next_registry_version(&dir, snapshot_id);
    let reg_path = storage::registry_path(&dir, snapshot_id, ver);
    storage::write_registry_file(&merged, &reg_path, ctx.file_io()).await?;

    register_statistics(ctx, table_name, idx_name, &index_uuid, &idx_type, field_id, &reg_path).await?;
    Ok(QueryResult::Message(format!("Index '{}' rebuilt ({} rows, checkpoint set).",
        idx_name, total)))
}

/// VACUUM INDEX：清理陈旧索引文件（孤儿 registry + 未引用 segment）。
///
/// 语法：`VACUUM INDEX ON table`
///
/// 保留当前 snapshot 的最新 registry 及其引用的 segment，删除其余。
pub async fn vacuum_index(ctx: &DbContext, sql: &str) -> Result<QueryResult, DbError> {
    let table_name = sql.trim()[13..].trim()  // 跳过 "VACUUM INDEX "
        .trim_start_matches("ON ").trim_start_matches("on ")
        .trim_matches(';').trim();
    let ident = TableIdent::from_strs(["default", table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name.to_string()));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let snapshot_id = table.metadata().current_snapshot().map(|s| s.snapshot_id()).unwrap_or(0);
    let dir = idx_dir(ctx, table_name);

    // 1. 收集所有"存活"的文件（当前 registry + 其引用的 segment）
    let mut live_files: std::collections::HashSet<String> = std::collections::HashSet::new();
    let current_reg = storage::find_current_registry(&dir, snapshot_id);
    if let Some(ref reg_path) = current_reg {
        live_files.insert(reg_path.clone());
        if let Ok(entries) = storage::read_registry_file(reg_path) {
            for (_name, entry) in &entries {
                for seg in &entry.segments {
                    live_files.insert(seg.segment_file_path.clone());
                }
            }
        }
    }

    // 2. 扫描 indices 目录，删除不在 live_files 中的 .puffin 文件
    let mut deleted = 0usize;
    if let Ok(dir_entries) = std::fs::read_dir(&dir) {
        for entry in dir_entries.flatten() {
            let path = entry.path();
            let path_str = path.to_string_lossy().to_string();
            // 只处理 .puffin 文件；保留 .type / .uuid（CREATE INDEX 时生成）
            if path_str.ends_with(".puffin") && !live_files.contains(&path_str) {
                if std::fs::remove_file(&path).is_ok() {
                    deleted += 1;
                }
            }
        }
    }

    Ok(QueryResult::Message(format!(
        "VACUUM INDEX: {} orphan file(s) removed from {}.", deleted, table_name
    )))
}

/// 仅扫描指定文件构建增量 segment（INSERT 后自动触发）。
///
/// 不扫全表，只处理 `new_files` 列表中的数据文件。
/// 内部委托给 [`scan_files_and_build_segment`] 执行实际扫描。
pub async fn auto_incremental_build(
    ctx: &DbContext,
    table_name: &str,
    idx_name: &str,
    new_files: &[String],
) -> Result<(), DbError> {
    let ident = TableIdent::from_strs(["default", table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name.to_string()));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let snapshot_id = table.metadata().current_snapshot().map(|s| s.snapshot_id()).unwrap_or(0);
    let dir = idx_dir(ctx, table_name);
    let cols = read_index_columns(&table, idx_name);
    let cols_ref: Vec<&str> = cols.iter().map(|s| s.as_str()).collect();
    let _col_name = cols.join("_");
    let field_id = table.metadata().current_schema().field_by_name(&cols[0])
        .map(|f| f.id).unwrap_or(0);

    // v6.1: 从 blob metadata 读取类型和 UUID
    let (idx_type, index_uuid) = read_index_meta_from_stats(&table, idx_name);
    let is_ivf = idx_type == IndexType::Ivf;

    // 从注册表读已有 segment（保留 coverage_files 等完整信息）
    let existing_segs = collect_segments_from_registry(&dir, idx_name, snapshot_id);
    let seg_id = existing_segs.len();

    // 委托给共享扫描函数
    let (total, seg_path, coverage_files) = scan_files_and_build_segment(
        ctx, idx_name, table_name, &cols_ref, field_id, snapshot_id, is_ivf, seg_id, new_files,
    ).await?;

    // 合并已有 segment + 新 segment
    let mut all_segments = existing_segs;
    let (min_h, max_h) = compute_hash_range(&coverage_files);
    all_segments.push(SegmentMeta {
        segment_id: format!("seg{}", seg_id),
        segment_file_path: seg_path.clone(),
        coverage_files,
        stale_files: vec![],
        min_path_hash: min_h, max_path_hash: max_h,
        total_rows: total,
        source_snapshot_id: snapshot_id,
    });

    merge_and_write_registry(ctx, idx_name, &index_uuid, all_segments, &dir, snapshot_id, table_name, snapshot_id, field_id, is_ivf).await?;
    Ok(())
}

/// 合并注册表条目并写入 + 更新 statistics-files（BUILD/REBUILD/AUTO 共用）。
async fn merge_and_write_registry(
    ctx: &DbContext, idx_name: &str, index_uuid: &str,
    new_segments: Vec<SegmentMeta>, dir: &str, snapshot_id: i64, table_name: &str,
    last_indexed_snapshot_id: i64, field_id: i32, is_ivf: bool,
) -> Result<(), DbError> {
    let mut all_entries_map: std::collections::HashMap<String, IndexRegistryEntry> = std::collections::HashMap::new();
    for (name, entry) in load_existing_registry_entries(dir, snapshot_id) {
        all_entries_map.insert(name, entry);
    }

    all_entries_map.insert(idx_name.to_string(), IndexRegistryEntry {
        index_uuid: index_uuid.to_string(),
        segments: new_segments,
        last_indexed_snapshot_id,
    });
    let merged: Vec<_> = all_entries_map.into_iter().collect();

    let ver = storage::next_registry_version(dir, snapshot_id);
    let reg_path = storage::registry_path(dir, snapshot_id, ver);
    storage::write_registry_file(&merged, &reg_path, ctx.file_io()).await?;

    let idx_type = if is_ivf { IndexType::Ivf } else { IndexType::BTree };
    register_statistics(ctx, table_name, idx_name, index_uuid, &idx_type, field_id, &reg_path).await?;
    Ok(())
}

/// 扫描指定文件列表构建单个 segment（BTree / IVF 共用逻辑）。
///
/// 与 `scan_and_build_segment` 的区别：本函数只扫描传入的文件列表，
/// 不做全表扫描。用于增量 CHECKPOINT 和 INSERT 自动增量构建。
async fn scan_files_and_build_segment(
    ctx: &DbContext,
    idx_name: &str,
    table_name: &str,
    cols: &[&str],
    field_id: i32,
    snapshot_id: i64,
    is_ivf: bool,
    seg_id: usize,
    files: &[String],
) -> Result<(usize, String, Vec<String>), DbError> {
    let dir = idx_dir(ctx, table_name);
    let mut coverage_files = Vec::new();
    let total: usize;

    if is_ivf {
        let mut index = index_core::ivf::IvfIndex::new(idx_name, table_name, cols[0], field_id, 128, 10);
        let mut vectors = Vec::new();
        let mut row_count = 0usize;
        for fp in files {
            coverage_files.push(fp.clone());
            let local = fp.trim_start_matches("file://");
            if let Ok(file) = std::fs::File::open(local) {
                if let Ok(reader) = parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(file, 8192) {
                    for batch in reader {
                        if let Ok(batch) = batch {
                            if let Ok(ci) = batch.schema().index_of(cols[0]) {
                                if let Some(arr) = batch.column(ci).as_any().downcast_ref::<StringArray>() {
                                    for r in 0..batch.num_rows() {
                                        if let Ok(v) = crate::core::vector::parse_vector(arr.value(r)) {
                                            vectors.push(v);
                                            let _ = index.insert_vector(&vectors.last().unwrap(), &local, row_count as u64);
                                            row_count += 1;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        total = row_count;
        if !vectors.is_empty() && files.len() > 1 {
            index.train(&vectors, 5).ok();
        }
        let seg_path = storage::segment_path(&dir, idx_name, snapshot_id, &format!("seg{}", seg_id), 1);
        storage::write_segment_file(&index, snapshot_id, &seg_path, ctx.file_io()).await?;
        return Ok((total, seg_path, coverage_files));
    }

    // BTree 扫描
    let index = BTreeIndex::new(idx_name, table_name, cols.join("_").as_str(), field_id);
    let mut row_count = 0usize;
    for fp in files {
        coverage_files.push(fp.clone());
        let local = fp.trim_start_matches("file://");
        if let Ok(file) = std::fs::File::open(local) {
            if let Ok(reader) = parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(file, 8192) {
                for batch in reader {
                    if let Ok(batch) = batch {
                        if cols.len() == 1 {
                            let c = cols[0];
                            if let Ok(ci) = batch.schema().index_of(c) {
                                index.insert_scalar(batch.column(ci).as_ref(), &local, row_count as u64);
                                row_count += batch.num_rows();
                            }
                        } else {
                            use arrow::array::StringArray;
                            let n = batch.num_rows();
                            for r in 0..n {
                                let parts: Vec<String> = cols.iter().map(|c| {
                                    let ci = batch.schema().index_of(c).unwrap_or(0);
                                    let arr = batch.column(ci);
                                    if arr.is_null(r) { "NULL".into() } else {
                                        match arr.data_type() {
                                            arrow::datatypes::DataType::Int32 =>
                                                format!("{}", arr.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap().value(r)),
                                            arrow::datatypes::DataType::Int64 =>
                                                format!("{}", arr.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(r)),
                                            arrow::datatypes::DataType::Utf8 =>
                                                arr.as_any().downcast_ref::<StringArray>().unwrap().value(r).to_string(),
                                            _ => format!("?"),
                                        }
                                    }
                                }).collect();
                                let key = parts.join("|");
                                let key_arr = StringArray::from(vec![key.as_str()]);
                                index.insert_scalar(&key_arr, &local, r as u64);
                            }
                            row_count += n;
                        }
                    }
                }
            }
        }
    }
    total = row_count;
    let seg_path = storage::segment_path(&dir, idx_name, snapshot_id, &format!("seg{}", seg_id), 1);
    storage::write_segment_file(&index, snapshot_id, &seg_path, ctx.file_io()).await?;
    Ok((total, seg_path, coverage_files))
}

/// 扫描全表构建单个 segment（BTree / IVF 共用逻辑）。
/// 返回 (总行数, segment 文件路径, coverage_files)。
///
/// 内部获取当前快照的全部数据文件后委托给 [`scan_files_and_build_segment`]。
async fn scan_and_build_segment(
    ctx: &DbContext,
    table: &iceberg::table::Table,
    idx_name: &str,
    table_name: &str,
    cols: &[&str],
    field_id: i32,
    snapshot_id: i64,
    is_ivf: bool,
    seg_id: usize,
) -> Result<(usize, String, Vec<String>), DbError> {
    let all_files = get_current_data_files(table).await?;
    scan_files_and_build_segment(ctx, idx_name, table_name, cols, field_id, snapshot_id, is_ivf, seg_id, &all_files).await
}

/// 从注册表读取已有 segment 元数据（含 coverage_files、hash 范围等完整信息）。
///
/// 与 `collect_existing_segments` 不同，本函数从 registry JSON 反序列化，
/// 能获取 `coverage_files` 等完整字段（后者仅从文件名解析，会丢失覆盖率信息）。
fn collect_segments_from_registry(indices_dir: &str, index_name: &str, _snapshot_id: i64) -> Vec<SegmentMeta> {
    if let Some(reg_path) = storage::find_latest_registry(indices_dir) {
        if let Ok(entries) = storage::read_registry_file(&reg_path) {
            for (name, entry) in entries {
                if name == index_name {
                    return entry.segments;
                }
            }
        }
    }
    Vec::new()
}

/// 从注册表收集已有 segment 的所有 coverage_files（用于 CHECKPOINT 增量对比）。
fn collect_existing_coverage(indices_dir: &str, index_name: &str, snapshot_id: i64) -> HashSet<String> {
    let mut cov = HashSet::new();
    for seg in &collect_segments_from_registry(indices_dir, index_name, snapshot_id) {
        for f in &seg.coverage_files {
            cov.insert(f.clone());
        }
    }
    cov
}

/// 从当前 snapshot 的注册表加载已有的全部索引条目。
///
/// 用于 BUILD INDEX 时合并其他索引的条目，避免覆盖。
fn load_existing_registry_entries(
    indices_dir: &str, _snapshot_id: i64,
) -> Vec<(String, IndexRegistryEntry)> {
    // 使用 find_latest_registry：INSERT 后 snapshot 变化，但上次的注册表仍有效
    if let Some(reg_path) = storage::find_latest_registry(indices_dir) {
        if let Ok(entries) = storage::read_registry_file(&reg_path) {
            return entries;
        }
    }
    Vec::new()
}

/// 计算 coverage_files 的 FNV 哈希范围。
fn compute_hash_range(files: &[String]) -> (u64, u64) {
    if files.is_empty() { return (0, 0); }
    let mut min = u64::MAX;
    let mut max = 0u64;
    for f in files {
        let h = index_core::registry::path_hash(f);
        if h < min { min = h; }
        if h > max { max = h; }
    }
    (min, max)
}

/// 获取当前快照的数据文件数量（供 EXPLAIN 检查索引新鲜度）。
pub(crate) async fn count_current_data_files(table: &iceberg::table::Table) -> Result<u64, DbError> {
    let files = get_current_data_files(table).await?;
    Ok(files.len() as u64)
}

/// 从注册表获取索引覆盖的数据文件数（供 EXPLAIN 检查索引新鲜度）。
pub(crate) fn count_covered_files(indices_dir: &str, idx_name: &str) -> usize {
    let segs = collect_segments_from_registry(indices_dir, idx_name, 0);
    let mut covered = std::collections::HashSet::new();
    for seg in &segs {
        for f in &seg.coverage_files { covered.insert(f); }
    }
    covered.len()
}

/// 注册索引到 TableMetadata.statistics-files（v6.0 标准方式）。
///
/// 将注册表路径写入 statistics-files 数组，blob metadata 包含
/// `index-name`, `index-type`, `index-uuid` 等标识信息。
async fn register_statistics(
    ctx: &DbContext, table_name: &str,
    idx_name: &str, index_uuid: &str, idx_type: &IndexType, field_id: i32, registry_path: &str,
) -> Result<(), DbError> {
    let ident = TableIdent::from_strs(["default", table_name])?;
    let table = ctx.catalog().load_table(&ident).await?;
    let snapshot_id = table.metadata().current_snapshot().map(|s| s.snapshot_id()).unwrap_or(-1);
    let meta = std::fs::metadata(registry_path.trim_start_matches("file://"))?;

    // v6.1: 收集已有的 blob metadata（保留其他索引的注册信息），加上当前索引
    let mut blobs: Vec<iceberg::spec::BlobMetadata> = Vec::new();
    let mut seen_idx = HashSet::new();
    // 先加入当前索引的 blob
    blobs.push(iceberg::spec::BlobMetadata {
        r#type: IndexType::meta_blob_type().to_string(),
        snapshot_id,
        sequence_number: 1,
        fields: vec![field_id],
        properties: std::collections::HashMap::from([
            ("index-name".into(), idx_name.to_string()),
            ("index-type".into(), idx_type.to_string()),
            ("index-uuid".into(), index_uuid.to_string()),
        ]),
    });
    seen_idx.insert(idx_name.to_string());

    // 从已有 statistics 中收集其他索引的 blob
    for stat in table.metadata().statistics_iter() {
        for blob in &stat.blob_metadata {
            if blob.r#type == IndexType::meta_blob_type() {
                if let Some(existing_name) = blob.properties.get("index-name") {
                    if seen_idx.insert(existing_name.clone()) {
                        blobs.push(blob.clone());
                    }
                }
            }
        }
    }

    let stats = iceberg::spec::StatisticsFile {
        snapshot_id,
        statistics_path: registry_path.to_string(),
        file_size_in_bytes: meta.len() as i64,
        file_footer_size_in_bytes: 0,
        key_metadata: None,
        blob_metadata: blobs,
    };
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    let tx = Transaction::new(&table);
    let action = tx.update_statistics().set_statistics(stats);
    let tx = action.apply(tx)?;
    tx.commit(ctx.catalog()).await?;
    Ok(())
}
