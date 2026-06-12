//! C FFI — v6.0 Puffin 读路径。
//!
//! ## 设计
//!
//! 索引搜索走 v6.0 标准读路径：
//!   扫描 warehouse metadata → statistics-files → registry Puffin → segment Puffin → 内存过滤
//!
//! 不依赖 iceberg Catalog API，直接解析 JSON metadata 和 Puffin 文件。
//! 索引构建/插入通过 CLI SQL 完成，本 crate 只提供 C 可调用的**只读搜索**接口。
//!
//! ```c
//! IceDb* db = ice_open("/path/to/warehouse");
//! int n = ice_btree_search_i64(db, "users", "age", 25, results, 10);
//! ice_close(db);
//! ```

use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::sync::RwLock;

use index_core::IndexEntry;
use serde::Deserialize;

/// 数据库实例（不透明指针）。
pub struct IceDb {
    warehouse: String,
    last_error: RwLock<String>,
    /// 缓存：key = "table.col" → 所有 IndexEntry（含 key 字段）
    cache: RwLock<HashMap<String, Vec<IndexEntry>>>,
}

// ── metadata.json 解析（仅 statistics 字段） ──

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct TableMetadataLite {
    #[serde(default)]
    statistics: Vec<StatisticsFileLite>,
    #[serde(default, rename = "current-schema-id")]
    current_schema_id: i32,
    #[serde(default)]
    schemas: Vec<SchemaLite>,
}

#[derive(Debug, Deserialize)]
struct SchemaLite {
    #[serde(rename = "schema-id")]
    schema_id: i32,
    #[serde(default)]
    fields: Vec<FieldLite>,
}

#[derive(Debug, Deserialize)]
struct FieldLite {
    id: i32,
    name: String,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "kebab-case")]
struct StatisticsFileLite {
    statistics_path: String,
    #[serde(default)]
    blob_metadata: Vec<BlobMetadataLite>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "kebab-case")]
struct BlobMetadataLite {
    r#type: String,
    #[serde(default)]
    fields: Vec<i32>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

// ── C 输出结构 ──

#[repr(C)]
pub struct IceIndexEntry {
    pub file_path: [u8; 256],
    pub file_path_len: u32,
    pub row_offset: u64,
}

// ── 生命周期 ──

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_open(path: *const c_char) -> *mut IceDb {
    if path.is_null() { return std::ptr::null_mut(); }
    let p = unsafe { CStr::from_ptr(path).to_string_lossy().to_string() };
    let db = Box::new(IceDb {
        warehouse: p,
        last_error: RwLock::new(String::new()),
        cache: RwLock::new(HashMap::new()),
    });
    Box::into_raw(db)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_close(db: *mut IceDb) {
    if db.is_null() { return; }
    unsafe { let _ = Box::from_raw(db); }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_error(db: *mut IceDb) -> *const c_char {
    if db.is_null() { return std::ptr::null(); }
    let db = unsafe { &*db };
    let msg = db.last_error.read().unwrap().clone();
    // Edition 2024: 用 Box::leak 替代 static mut
    if let Ok(cs) = CString::new(msg) {
        let ptr = cs.as_ptr();
        std::mem::forget(cs);
        return ptr;
    }
    std::ptr::null()
}

fn set_error(db: &IceDb, msg: &str) {
    *db.last_error.write().unwrap() = msg.to_string();
}

// ── v6.0 Puffin 读路径 ──

/// 扫描 warehouse 目录找到表的 metadata.json，从中提取 statistics-files，
/// 沿着 registry → segments 链读取索引条目。
fn load_index_entries(db: &IceDb, table_name: &str, col_name: &str) -> Vec<IndexEntry> {
    let cache_key = format!("{}.{}", table_name, col_name);

    // 查缓存
    if let Some(cached) = db.cache.read().unwrap().get(&cache_key) {
        if !cached.is_empty() {
            return cached.clone();
        }
    }

    let meta_dir = format!("{}/default/{}/metadata", db.warehouse, table_name);
    let mut meta_files: Vec<_> = match std::fs::read_dir(&meta_dir) {
        Ok(entries) => entries
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name().to_string_lossy().ends_with(".metadata.json")
            })
            .collect(),
        Err(_) => { set_error(db, &format!("cannot read metadata dir: {}", meta_dir)); return vec![]; }
    };
    meta_files.sort_by_key(|e| e.file_name());

    // 从最新的 metadata 开始向前查找
    for meta_entry in meta_files.iter().rev() {
        let meta_path = meta_entry.path();
        let Ok(json_str) = std::fs::read_to_string(&meta_path) else { continue };
        let Ok(meta): Result<TableMetadataLite, _> = serde_json::from_str(&json_str) else { continue };

        // 按 field_id 查找对应列名的 BTree 索引（不依赖 idx_{col} 命名约定）
        let field_id = meta.schemas.iter()
            .find(|s| s.schema_id == meta.current_schema_id)
            .or_else(|| meta.schemas.first())
            .and_then(|s| s.fields.iter().find(|f| f.name == col_name))
            .map(|f| f.id);
        let Some(field_id) = field_id else { continue };

        for stat in &meta.statistics {
            let has_meta = stat.blob_metadata.iter().any(|b| {
                b.r#type == index_core::IndexType::meta_blob_type()
                    && b.fields.contains(&field_id)
                    && b.properties.get("index-type").map(|t| t == "BTREE").unwrap_or(false)
            });
            if !has_meta { continue; }

            // v6.0: 读 registry Puffin → 读 segment Puffin
            if let Ok(reg_entries) = index_core::storage::read_registry_file(&stat.statistics_path) {
                let mut all = Vec::new();
                for (_name, reg_entry) in &reg_entries {
                    for seg in &reg_entry.segments {
                        if !seg.segment_file_path.is_empty() {
                            if let Ok(seg_entries) = index_core::storage::read_segment_entries(&seg.segment_file_path) {
                                all.extend(seg_entries);
                            }
                        }
                    }
                }
                if !all.is_empty() {
                    db.cache.write().unwrap().insert(cache_key, all.clone());
                    return all;
                }
            }
        }
    }

    vec![]
}

// ── 搜索函数 ──

fn write_entry(out: *mut IceIndexEntry, idx: usize, e: &IndexEntry) {
    if out.is_null() { return; }
    unsafe {
        let dst = &mut *out.add(idx);
        let b = e.file_path.as_bytes();
        let len = b.len().min(255);
        dst.file_path[..len].copy_from_slice(&b[..len]);
        dst.file_path[len] = 0;
        dst.file_path_len = len as u32;
        dst.row_offset = e.row_offset;
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_btree_search_i64(
    db: *mut IceDb, table: *const c_char, col: *const c_char,
    key: i64, out: *mut IceIndexEntry, max_out: i32,
) -> i32 {
    if db.is_null() || table.is_null() || col.is_null() { return -1; }
    let db = unsafe { &*db };
    let t = unsafe { CStr::from_ptr(table).to_string_lossy() };
    let c = unsafe { CStr::from_ptr(col).to_string_lossy() };

    let entries = load_index_entries(db, &t, &c);
    let matching: Vec<_> = entries.iter()
        .filter(|e| matches!(&e.key, Some(index_core::btree::ScalarKey::Int(k)) if *k == key))
        .collect();

    let n = matching.len().min(max_out as usize);
    for i in 0..n { write_entry(out, i, matching[i]); }
    n as i32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_btree_search_str(
    db: *mut IceDb, table: *const c_char, col: *const c_char,
    key: *const c_char, out: *mut IceIndexEntry, max_out: i32,
) -> i32 {
    if db.is_null() || table.is_null() || col.is_null() || key.is_null() { return -1; }
    let db = unsafe { &*db };
    let t = unsafe { CStr::from_ptr(table).to_string_lossy() };
    let c = unsafe { CStr::from_ptr(col).to_string_lossy() };
    let sk = unsafe { CStr::from_ptr(key).to_string_lossy().to_string() };

    let entries = load_index_entries(db, &t, &c);
    let matching: Vec<_> = entries.iter()
        .filter(|e| matches!(&e.key, Some(index_core::btree::ScalarKey::Str(s)) if s == &sk))
        .collect();

    let n = matching.len().min(max_out as usize);
    for i in 0..n { write_entry(out, i, matching[i]); }
    n as i32
}

// ── 向量工具（无状态） ──

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_vec_l2(a: *const f32, b: *const f32, dim: i32) -> f32 {
    if a.is_null() || b.is_null() || dim <= 0 { return f32::INFINITY; }
    let (a_s, b_s) = unsafe {
        (std::slice::from_raw_parts(a, dim as usize),
         std::slice::from_raw_parts(b, dim as usize))
    };
    a_s.iter().zip(b_s.iter()).map(|(x, y)| (x - y).powi(2)).sum()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_vec_cosine(a: *const f32, b: *const f32, dim: i32) -> f32 {
    if a.is_null() || b.is_null() || dim <= 0 { return 0.0; }
    let (a_s, b_s) = unsafe {
        (std::slice::from_raw_parts(a, dim as usize),
         std::slice::from_raw_parts(b, dim as usize))
    };
    let dot: f32 = a_s.iter().zip(b_s.iter()).map(|(x, y)| x * y).sum();
    let na: f32 = a_s.iter().map(|x| x * x).sum::<f32>().sqrt();
    let nb: f32 = b_s.iter().map(|x| x * x).sum::<f32>().sqrt();
    if na == 0.0 || nb == 0.0 { return 0.0; }
    dot / (na * nb)
}

// ── 缓存管理 ──

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_cache_clear(db: *mut IceDb) {
    if db.is_null() { return; }
    let db = unsafe { &*db };
    db.cache.write().unwrap().clear();
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ice_reload(db: *mut IceDb) -> i32 {
    if db.is_null() { return -1; }
    let db = unsafe { &*db };
    db.cache.write().unwrap().clear();
    0
}
