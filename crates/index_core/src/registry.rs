//! 索引注册表（v6.0）：index_metadata_snap{id}_v{version}.puffin 管理。
//!
//! 每个 `custom.idx.index-meta-v1` Blob 对应一个逻辑索引，
//! 数据区 JSON（Zstd 压缩）存储该索引的 segments 数组。
//!
//! ## v6.0 变更
//!
//! - 新增 `index_uuid`：索引唯一标识，CREATE INDEX 时生成
//! - `coverage_files`：segment 实际覆盖的 Parquet 文件列表
//! - 注册表文件版本化：`index_metadata_snap{id}_v{ver}.puffin`

use serde::{Deserialize, Serialize};

/// 注册表中单个 segment 的元数据（v6.0）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub segment_id: String,
    pub segment_file_path: String,
    /// 该 segment 覆盖的数据文件列表（绝对路径）
    #[serde(default)]
    pub coverage_files: Vec<String>,
    /// 已失效的数据文件（CoW UPDATE 后的旧文件）
    #[serde(default)]
    pub stale_files: Vec<String>,
    /// 覆盖文件路径哈希的最小值（辅助范围过滤）
    #[serde(default)]
    pub min_path_hash: u64,
    /// 覆盖文件路径哈希的最大值（辅助范围过滤）
    #[serde(default)]
    pub max_path_hash: u64,
    /// segment 总行数
    #[serde(default)]
    pub total_rows: usize,
    /// 构建时对应的 snapshot ID
    #[serde(default)]
    pub source_snapshot_id: i64,
}

/// 注册表中一个逻辑索引的元数据（单个 Blob 的数据区）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexRegistryEntry {
    /// 索引唯一标识（UUID v4）
    #[serde(default)]
    pub index_uuid: String,
    /// 该索引的所有 segment
    #[serde(default)]
    pub segments: Vec<SegmentMeta>,
    /// 上次构建索引时的快照 ID（增量 CHECKPOINT）。
    ///
    /// BUILD INDEX 时比对当前快照与此值，差值中的数据文件为增量范围。
    /// 0 表示尚未构建过（需全量扫描）。
    #[serde(default)]
    pub last_indexed_snapshot_id: i64,
}

impl IndexRegistryEntry {
    /// 创建空注册表条目（含自动生成的 UUID）。
    pub fn new() -> Self {
        Self {
            index_uuid: uuid_v4(),
            segments: Vec::new(),
            last_indexed_snapshot_id: 0,
        }
    }

    /// 创建指定 UUID 的注册表条目。
    pub fn with_uuid(uuid: &str) -> Self {
        Self {
            index_uuid: uuid.to_string(),
            segments: Vec::new(),
            last_indexed_snapshot_id: 0,
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".into())
    }

    pub fn from_json(json: &str) -> Option<Self> {
        serde_json::from_str(json).ok()
    }
}

/// FNV-1a 64-bit 路径哈希（用于 min/max 范围过滤）。
pub fn path_hash(path: &str) -> u64 {
    let mut h: u64 = 14695981039346656037; // FNV offset basis
    for b in path.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(1099511628211); // FNV prime
    }
    h
}

/// 生成简单的 UUID v4 字符串（不引入 uuid crate）。
fn uuid_v4() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id() as u128;
    // 用时间戳 + 进程 ID + 简单随机数模拟 UUID
    let lo = now.wrapping_mul(6364136223846793005) & 0xFFFFFFFFFFFF;
    format!(
        "{:08x}-{:04x}-4{:03x}-{:04x}-{:012x}",
        (now >> 32) as u32,
        (now >> 16) as u16 & 0xFFFF,
        (now as u16) & 0xFFF,
        (pid as u16) & 0xFFFF,
        lo as u64 & 0xFFFF_FFFF_FFFF
    )
}
