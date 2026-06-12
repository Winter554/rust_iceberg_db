//! 元命令处理：`\t` 列出表、`\d` 查看表结构、`\i` 列出索引、`\q` 退出。
//!
//! v6.0: 索引信息从 statistics-files 读取，不再扫描 indices/ 目录。

use iceberg::{Catalog, NamespaceIdent, TableIdent};

use crate::core::db::DbContext;
use crate::error::DbError;
use crate::core::types;

/// 分发元命令。返回 true 表示应退出 REPL。
pub async fn handle(ctx: &DbContext, cmd: &str) -> bool {
    match cmd {
        "\\q" => {
            println!("Bye!");
            return true;
        }
        "\\t" => match list_tables(ctx).await {
            Ok(tables) => {
                if tables.is_empty() {
                    println!("No tables.");
                } else {
                    println!("Tables:");
                    for t in &tables {
                        println!("  {}", t);
                    }
                }
            }
            Err(e) => eprintln!("Error listing tables: {}", e),
        },
        _ if cmd.starts_with("\\d ") => {
            let table_name = &cmd[3..].trim();
            if let Err(e) = describe_table(ctx, table_name).await {
                eprintln!("Error: {}", e);
            }
        }
        "\\h" | "\\?" | "help" => print_help(),
        "\\i" => {
            if let Err(e) = list_indexes(ctx).await {
                eprintln!("Error: {}", e);
            }
        }
        "\\reset" => {
            if let Err(e) = reset_database(ctx).await {
                eprintln!("Error: {}", e);
            }
        }
        _ => {
            eprintln!("Unknown command: {}. Type \\h for help.", cmd);
        }
    }
    false
}

/// 列出所有索引及元信息（v6.0: 从 statistics-files 读取）。
async fn list_indexes(ctx: &DbContext) -> Result<(), DbError> {
    let ns = NamespaceIdent::from_strs(["default"])?;
    let tables = ctx.catalog().list_tables(&ns).await?;
    let mut found = false;
    for t in &tables {
        if let Ok(table) = ctx.catalog().load_table(t).await {
            let mut seen_idx = std::collections::HashSet::new();
            // 从最新 statistics 开始遍历，每个索引只展示一次（去重）
            let stats: Vec<_> = table.metadata().statistics_iter().cloned().collect();
            for stat in stats.iter().rev() {
                for blob in &stat.blob_metadata {
                    if blob.r#type == index_core::IndexType::meta_blob_type() {
                        let idx_name = blob.properties.get("index-name").cloned().unwrap_or_else(|| "?".into());
                        if !seen_idx.insert(idx_name.clone()) { continue; } // 已展示过
                        found = true;
                        let idx_type = blob.properties.get("index-type").cloned().unwrap_or_else(|| "?".into());
                        let idx_uuid = blob.properties.get("index-uuid").cloned().unwrap_or_else(|| "?".into());

                        // 注册表文件信息
                        let reg_local = stat.statistics_path.trim_start_matches("file://");
                        let reg_size = std::fs::metadata(reg_local)
                            .map(|m| m.len()).unwrap_or(0);

                        println!("Index: {} (type={}, uuid={})", idx_name, idx_type, idx_uuid);
                        println!("  registry: {} ({} bytes)", stat.statistics_path, reg_size);

                        if let Ok(reg_entries) = index_core::storage::read_registry_file(&stat.statistics_path) {
                            let mut total_rows = 0usize;
                            let mut total_entries = 0usize;
                            let mut total_stale = 0usize;
                            let mut total_covers = 0usize;
                            for (_name, entry) in &reg_entries {
                                for seg in &entry.segments {
                                    let seg_path = &seg.segment_file_path;
                                    let entry_count = count_segment_entries_puffin(seg_path);
                                    let seg_size = std::fs::metadata(
                                        seg_path.trim_start_matches("file://")
                                    ).map(|m| m.len()).unwrap_or(0);
                                    let stale = seg.stale_files.len();
                                    let covers = seg.coverage_files.len();

                                    println!("  ├── {} snap={} rows={} entries={} size={}",
                                        seg.segment_id, seg.source_snapshot_id,
                                        seg.total_rows, entry_count,
                                        format_bytes(seg_size));
                                    if covers > 0 || stale > 0 {
                                        let cov_str = if covers > 0 { format!("covers:{}", covers) } else { String::new() };
                                        let stl_str = if stale > 0 { format!("stale:{}", stale) } else { String::new() };
                                        let sep = if covers > 0 && stale > 0 { " " } else { "" };
                                        println!("  │   {}{}{}", cov_str, sep, stl_str);
                                    }
                                    total_rows += seg.total_rows;
                                    total_entries += entry_count;
                                    total_stale += stale;
                                    total_covers += covers;
                                }
                            }
                            // 汇总行
                            if total_rows > 0 || total_entries > 0 {
                                print!("  └── total: {} segments, {} rows, {} entries",
                                    reg_entries.iter().map(|(_, e)| e.segments.len()).sum::<usize>(),
                                    total_rows, total_entries);
                                if total_stale > 0 { print!(", {} stale", total_stale); }
                                if total_covers > 0 { print!(", {} data files covered", total_covers); }
                                println!();
                            }
                        }
                    }
                }
            }
        }
    }
    if !found { println!("No indexes."); }
    Ok(())
}

/// 可读的文件大小格式化。
fn format_bytes(bytes: u64) -> String {
    if bytes < 1024 { return format!("{}B", bytes); }
    if bytes < 1024 * 1024 { return format!("{:.1}KB", bytes as f64 / 1024.0); }
    format!("{:.1}MB", bytes as f64 / (1024.0 * 1024.0))
}

/// 从 Puffin segment 文件统计条目数（v6.0）。
fn count_segment_entries_puffin(path: &str) -> usize {
    index_core::storage::read_segment_entries(path).map(|e| e.len()).unwrap_or(0)
}

/// 打印帮助信息。
pub fn print_help() {
    println!(r#"SQL 语句:
  CREATE TABLE 表名 (列名 类型, …);
  DROP TABLE 表名;
  ALTER TABLE 表名 ADD COLUMN 列名 类型;
  INSERT INTO 表名 VALUES (值, …), …;
  INSERT INTO 表名 SELECT …;          -- 子查询插入
  DELETE FROM 表名 [WHERE 条件];
  UPDATE 表名 SET 列 = 值, … [WHERE 条件];
  TRUNCATE TABLE 表名;             -- 保留结构，清空数据
  SELECT [DISTINCT] 列, … | * FROM 表
    [WHERE …] [ORDER BY …] [LIMIT n] [GROUP BY …]
    [INTO 'file.csv'];              -- 导出 CSV
  SELECT COUNT(*), SUM(列), AVG(列), MIN(列), MAX(列) FROM 表 [GROUP BY 列];
  SELECT 1 + 2, 'hello';           -- 表达式求值（无 FROM）
  SHOW CREATE TABLE 表名;          -- 显示建表 DDL
  EXPLAIN SELECT …;               -- 显示查询计划

索引:
  CREATE INDEX 名称 ON 表 (列) USING BTREE|IVF;
  BUILD INDEX 名称 ON 表;          -- 构建索引（增量自动）
  REBUILD INDEX 名称 ON 表;        -- 全量重建（旧索引保留）
  VACUUM INDEX ON 表;              -- 清理孤儿索引文件
  DROP INDEX 名称;                 -- 删除索引

设置:
  SET debug = ON | OFF;            -- 打印索引调试信息到 stderr（默认 OFF）

元命令:
  \t          列出所有表
  \d 表名     查看表结构
  \i          列出所有索引
  \reset      清空数据库（删所有表+索引）
  \h, \?      显示帮助
  \q, exit    退出

数据类型: INT, BIGINT, STRING, BOOLEAN, FLOAT, DOUBLE, DATE, TIMESTAMP, VECTOR(n)
WHERE 运算符: =, !=, <, <=, >, >=, AND, OR, IN, LIKE"#);
}

/// 清空数据库
async fn reset_database(ctx: &DbContext) -> Result<(), DbError> {
    let ns = NamespaceIdent::from_strs(["default"])?;
    let tables = ctx.catalog().list_tables(&ns).await?;
    let count = tables.len();
    for t in &tables {
        ctx.catalog().drop_table(t).await?;
    }
    // 物理删除仓库目录（元数据 + 数据 + 索引）
    let _ = std::fs::remove_dir_all(&ctx.warehouse_abs_path);
    println!("Database reset: {} table(s) + all data + indexes cleared.", count);
    Ok(())
}

/// 列出所有表。
async fn list_tables(ctx: &DbContext) -> Result<Vec<String>, DbError> {
    let ns = NamespaceIdent::from_strs(["default"])?;
    let tables = ctx.catalog().list_tables(&ns).await?;
    Ok(tables.iter().map(|t| t.name().to_string()).collect())
}

/// 查看表结构（字段 ID、列名、SQL 类型）。
async fn describe_table(ctx: &DbContext, table_name: &str) -> Result<(), DbError> {
    let ident = TableIdent::from_strs(["default", table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name.to_string()));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let schema = table.metadata().current_schema();

    println!("Table: {}", table_name);
    println!("{:<6} {:<20} {:<12}", "字段ID", "列名", "类型");
    println!("{:-<6} {:-<20} {:-<12}", "", "", "");

    for field in schema.as_struct().fields() {
        let type_name = field.doc.as_ref()
            .and_then(|d| d.strip_prefix("VECTOR:"))
            .map(|dim| format!("VECTOR({})", dim))
            .unwrap_or_else(|| types::iceberg_to_sql(&field.field_type).to_string());
        println!("{:<6} {:<20} {:<12}", field.id, field.name, type_name);
    }

    // 显示索引信息（v6.0: 从 statistics-files 读取）
    let mut idx_lines = Vec::new();
    for stat in table.metadata().statistics_iter().cloned().collect::<Vec<_>>() {
        for blob in &stat.blob_metadata {
            if blob.r#type == index_core::IndexType::meta_blob_type() {
                let idx_name = blob.properties.get("index-name").cloned().unwrap_or_else(|| "?".into());
                let idx_type = blob.properties.get("index-type").cloned().unwrap_or_else(|| "?".into());
                if let Ok(reg_entries) = index_core::storage::read_registry_file(&stat.statistics_path) {
                    for (_name, entry) in &reg_entries {
                        for seg in &entry.segments {
                            let entry_count = count_segment_entries_puffin(&seg.segment_file_path);
                            idx_lines.push(format!("  {} ({}) snap={} rows={} entries={}",
                                idx_name, idx_type, seg.source_snapshot_id, seg.total_rows, entry_count));
                        }
                    }
                }
            }
        }
    }
    if !idx_lines.is_empty() {
        println!("\nIndexes:");
        for line in idx_lines {
            println!("{}", line);
        }
    }
    Ok(())
}

