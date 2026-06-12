//! 数据库上下文管理。
//!
//! 提供 [`DbContext`]，负责初始化 Iceberg [`MemoryCatalog`] 并绑定到本地文件系统仓库。
//! 所有表存储在 `"default"` 命名空间下。
//!
//! # 持久化
//!
//! 启动时自动扫描仓库中已有的表元数据文件，重新注册到 catalog 中，
//! 使表数据在进程重启后仍然可用。

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use iceberg::io::{FileIO, LocalFsStorageFactory};
use iceberg::memory::{MemoryCatalog, MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};

use crate::error::DbError;

/// 条件调试宏：仅在 `ctx.debug == true` 时打印到 stderr。
///
/// 用法：`debug!(ctx, "BUILD: dir={}, files={}", dir, n);`
#[macro_export]
macro_rules! debug {
    ($ctx:expr, $($arg:tt)*) => {
        if $ctx.debug {
            eprintln!($($arg)*);
        }
    };
}

pub struct DbContext {
    catalog: MemoryCatalog,
    file_io: FileIO,
    pub warehouse_abs_path: String,
    /// 是否打印调试信息（默认关闭）。SET debug = ON|OFF 控制。
    pub debug: bool,
}

impl DbContext {
    /// 创建数据库上下文，绑定到本地仓库目录。
    /// 仓库目录不存在时会自动创建。
    ///
    /// 之前会话中创建的表会被自动发现并重新注册到 catalog。
    pub async fn new(warehouse_path: &str) -> Result<Self, DbError> {
        let path = Path::new(warehouse_path);
        if !path.exists() {
            std::fs::create_dir_all(path)?;
        }

        let abs_path = path
            .canonicalize()?
            .to_string_lossy()
            .replace('\\', "/");

        let warehouse_uri = format!("file:///{}", abs_path.trim_start_matches('/'));

        // MemoryCatalog 默认使用 MemoryStorageFactory（纯内存），
        // 必须显式传入 LocalFsStorageFactory 才会写入磁盘
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "local",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    warehouse_uri.clone(),
                )]),
            )
            .await?;

        // 创建默认命名空间
        let ns = NamespaceIdent::from_strs(["default"])?;
        if !catalog.namespace_exists(&ns).await? {
            catalog.create_namespace(&ns, HashMap::new()).await?;
        }

        // 扫描并注册之前会话中持久化的表
        register_existing_tables(&catalog, &abs_path).await?;

        Ok(Self {
            catalog,
            file_io: FileIO::new_with_fs(),
            warehouse_abs_path: abs_path,
            debug: false,
        })
    }

    pub fn catalog(&self) -> &MemoryCatalog {
        &self.catalog
    }

    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }
}

/// 扫描仓库目录，将已有的表元数据重新注册到内存 catalog 中。
async fn register_existing_tables(
    catalog: &MemoryCatalog,
    warehouse_abs_path: &str,
) -> Result<(), DbError> {
    let ns_path = Path::new(warehouse_abs_path).join("default");
    if !ns_path.exists() {
        return Ok(());
    }

    for entry in std::fs::read_dir(&ns_path)? {
        let entry = entry?;
        let entry_path = entry.path();
        if !entry_path.is_dir() {
            continue;
        }

        let table_name = entry.file_name().to_string_lossy().to_string();
        let metadata_dir = entry_path.join("metadata");
        if !metadata_dir.exists() {
            continue;
        }

        // 收集并排序元数据文件，文件名最大的即为最新版本
        let mut metadata_files: Vec<_> = std::fs::read_dir(&metadata_dir)?
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .ends_with(".metadata.json")
            })
            .collect();
        metadata_files.sort_by_key(|e| e.file_name());

        if let Some(latest_meta) = metadata_files.last() {
            let meta_abs = latest_meta
                .path()
                .to_string_lossy()
                .replace('\\', "/");

            let metadata_location = format!("file:///{}", meta_abs.trim_start_matches('/'));

            let ident = TableIdent::from_strs(["default", &table_name])?;
            if !catalog.table_exists(&ident).await? {
                catalog.register_table(&ident, metadata_location).await?;
            }
        }
    }

    Ok(())
}
