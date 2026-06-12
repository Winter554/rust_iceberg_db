//! index_core — 纯索引库（v6.0）。
//!
//! 不依赖 CLI/SQL 层，可被 rust_iceberg_db 和 ice_index FFI crate 共同引用。
//!
//! 索引构建是**完全异步**的，通过调用方显式触发。
//!
//! ## v6.0 核心设计
//!
//! - 注册表文件版本化：`index_metadata_snap{id}_v{ver}.puffin`
//! - COW：每次更新新写注册表，原子切换 statistics-files 指针
//! - 读路径：statistics-files → registry → segments → 加速查询

pub mod btree;
pub mod ivf;
pub mod registry;
pub mod storage;

use std::fmt;
use std::sync::Arc;


/// 索引错误类型（精简版，不依赖主 crate 的 DbError）。
#[derive(Debug)]
pub enum IndexError {
    Schema(String),
    Unsupported(String),
    Iceberg(iceberg::Error),
    Arrow(arrow::error::ArrowError),
    Io(std::io::Error),
    Parquet(parquet::errors::ParquetError),
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexError::Schema(s) | IndexError::Unsupported(s) => write!(f, "{}", s),
            IndexError::Iceberg(e) => write!(f, "Iceberg: {}", e),
            IndexError::Arrow(e) => write!(f, "Arrow: {}", e),
            IndexError::Io(e) => write!(f, "IO: {}", e),
            IndexError::Parquet(e) => write!(f, "Parquet: {}", e),
        }
    }
}

impl std::error::Error for IndexError {}

impl From<iceberg::Error> for IndexError {
    fn from(e: iceberg::Error) -> Self { IndexError::Iceberg(e) }
}
impl From<arrow::error::ArrowError> for IndexError {
    fn from(e: arrow::error::ArrowError) -> Self { IndexError::Arrow(e) }
}
impl From<std::io::Error> for IndexError {
    fn from(e: std::io::Error) -> Self { IndexError::Io(e) }
}
impl From<parquet::errors::ParquetError> for IndexError {
    fn from(e: parquet::errors::ParquetError) -> Self { IndexError::Parquet(e) }
}

/// 索引类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexType {
    BTree,
    Ivf,
}

impl fmt::Display for IndexType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexType::BTree => write!(f, "BTREE"),
            IndexType::Ivf => write!(f, "IVF"),
        }
    }
}

impl IndexType {
    pub fn blob_type(&self) -> &'static str {
        match self {
            IndexType::BTree => "custom.idx.btree-v1",
            IndexType::Ivf => "custom.idx.ivf-flat-v1",
        }
    }

    pub fn meta_blob_type() -> &'static str { "custom.idx.index-meta-v1" }
}

/// 索引条目。
#[derive(Debug, Clone)]
pub struct IndexEntry {
    pub file_path: String,
    pub row_offset: u64,
    /// 标量键值（从 segment Parquet 列 0 读取）。
    /// FFI 搜索时用于内存过滤，避免重读数据文件。
    pub key: Option<btree::ScalarKey>,
}

/// 索引 trait。
pub trait Index: Send + Sync {
    fn name(&self) -> &str;
    fn table_name(&self) -> &str;
    fn column_name(&self) -> &str;
    fn field_id(&self) -> i32;
    fn index_type(&self) -> IndexType;

    fn insert_scalar(&self, key: &dyn arrow::array::Array, file_path: &str, row_offset: u64);
    fn search_eq(&self, key: &dyn arrow::array::Array) -> Result<Vec<IndexEntry>, IndexError>;
    fn search_range(&self, min: &dyn arrow::array::Array, max: &dyn arrow::array::Array) -> Result<Vec<IndexEntry>, IndexError> {
        let _ = (min, max);
        Err(IndexError::Unsupported("range search not supported".into()))
    }
    fn search_nn(&self, query: &[f32], k: usize) -> Result<Vec<(f32, IndexEntry)>, IndexError> {
        let _ = (query, k);
        Err(IndexError::Unsupported("search_nn not supported".into()))
    }
    fn to_record_batch(&self) -> Result<arrow::record_batch::RecordBatch, IndexError>;
    fn all_entries(&self) -> Vec<IndexEntry>;
}

/// 按表名+列名查找索引的辅助函数。
pub fn find_index<'a>(
    indexes: &'a [Arc<dyn Index>], table: &str, col: &str,
) -> Option<&'a Arc<dyn Index>> {
    indexes.iter().find(|i| i.table_name() == table && i.column_name() == col)
}


