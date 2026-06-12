//! DDL（数据定义语言）执行：CREATE TABLE、DROP TABLE、TRUNCATE TABLE。
//!
//! 将 SQL 列类型映射为 Iceberg [`PrimitiveType`]，构建 Iceberg [`Schema`]，
//! 并通过 catalog 注册 / 删除 / 清空表。

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::spec::{NestedField, NestedFieldRef, Schema};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use sqlparser::ast::{CreateTable, ObjectName, ObjectType};

use crate::core::db::DbContext;
use crate::error::DbError;
use crate::sql::QueryResult;
use crate::core::types;

/// 执行 CREATE TABLE 语句。
pub async fn execute_create(
    ctx: &DbContext,
    stmt: CreateTable,
) -> Result<QueryResult, DbError> {
    let table_name = stmt.name.to_string();

    let mut fields: Vec<NestedFieldRef> = Vec::new();
    for (i, col) in stmt.columns.iter().enumerate() {
        let field_id = (i + 1) as i32;
        let iceberg_type = types::sql_to_iceberg(&col.data_type)?;
        let dim = types::vector_dim(&col.data_type);
        let field = if dim > 0 {
            NestedField::required(field_id, col.name.to_string(), iceberg_type)
                .with_doc(format!("VECTOR:{}", dim))
        } else {
            NestedField::required(field_id, col.name.to_string(), iceberg_type)
        };
        fields.push(Arc::new(field));
    }

    if fields.is_empty() {
        return Err(DbError::Schema(
            "Table must have at least one column.".into(),
        ));
    }

    let schema = Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| DbError::Schema(format!("Failed to build schema: {}", e)))?;

    let creation = TableCreation {
        name: table_name.clone(),
        location: None,
        schema,
        partition_spec: None,
        sort_order: None,
        properties: HashMap::new(),
        format_version: iceberg::spec::FormatVersion::V3,
    };

    let ns = NamespaceIdent::from_strs(["default"])?;
    let ident = TableIdent::from_strs(["default", &table_name])?;

    if ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::Schema(format!(
            "Table '{}' already exists.",
            table_name
        )));
    }

    ctx.catalog().create_table(&ns, creation).await?;

    Ok(QueryResult::Created(table_name))
}

/// 执行 DROP TABLE 语句。
pub async fn execute_drop(
    ctx: &DbContext,
    names: Vec<ObjectName>,
    object_type: ObjectType,
) -> Result<QueryResult, DbError> {
    if object_type != ObjectType::Table {
        return Err(DbError::UnsupportedSql(format!(
            "DROP {} is not supported; only DROP TABLE is supported.",
            object_type
        )));
    }

    let mut dropped = Vec::new();

    for name in &names {
        let table_name = name.to_string();
        let ident = TableIdent::from_strs(["default", &table_name])?;

        if !ctx.catalog().table_exists(&ident).await? {
            return Err(DbError::TableNotFound(table_name));
        }

        // v6.0: 先收集索引文件路径（从 statistics-files），再删表
        let mut idx_files_to_delete: Vec<String> = Vec::new();
        if let Ok(table) = ctx.catalog().load_table(&ident).await {
            for stat in table.metadata().statistics_iter().cloned().collect::<Vec<_>>() {
                // 注册表文件
                idx_files_to_delete.push(stat.statistics_path.clone());
                // 从注册表读取 segment 文件路径
                if let Ok(reg_entries) = index_core::storage::read_registry_file(&stat.statistics_path) {
                    for (_name, entry) in &reg_entries {
                        for seg in &entry.segments {
                            idx_files_to_delete.push(seg.segment_file_path.clone());
                        }
                    }
                }
            }
        }

        ctx.catalog().drop_table(&ident).await?;

        // 删除索引文件
        for f in &idx_files_to_delete {
            let local = f.trim_start_matches("file://");
            let _ = std::fs::remove_file(local);
        }
        // v6.1: 索引目录在表目录下，整目录清理
        let idx_dir = format!("{}/default/{}/indices", ctx.warehouse_abs_path, table_name);
        let _ = std::fs::remove_dir_all(&idx_dir);

        dropped.push(table_name);
    }

    Ok(QueryResult::Message(format!(
        "Table(s) dropped: {}",
        dropped.join(", ")
    )))
}

/// 执行 TRUNCATE TABLE 语句。
/// 通过 DROP + CREATE 实现，保留表结构，清空全部数据。
pub async fn execute_truncate(
    ctx: &DbContext,
    stmt: sqlparser::ast::Truncate,
) -> Result<QueryResult, DbError> {
    let mut truncated = Vec::new();

    for target in &stmt.table_names {
        let table_name = target.name.to_string();
        let ident = TableIdent::from_strs(["default", &table_name])?;

        if !ctx.catalog().table_exists(&ident).await? {
            return Err(DbError::TableNotFound(table_name));
        }

        // 保存 schema + 收集索引文件（v6.0: 从 statistics-files）
        let table = ctx.catalog().load_table(&ident).await?;
        let schema = table.metadata().current_schema();

        let mut idx_files_to_delete: Vec<String> = Vec::new();
        for stat in table.metadata().statistics_iter().cloned().collect::<Vec<_>>() {
            idx_files_to_delete.push(stat.statistics_path.clone());
            if let Ok(reg_entries) = index_core::storage::read_registry_file(&stat.statistics_path) {
                for (_name, entry) in &reg_entries {
                    for seg in &entry.segments {
                        idx_files_to_delete.push(seg.segment_file_path.clone());
                    }
                }
            }
        }

        // 重建字段列表
        let fields: Vec<NestedFieldRef> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| {
                Arc::new(NestedField::required(
                    f.id,
                    f.name.clone(),
                    (*f.field_type).clone(),
                ))
            })
            .collect();

        let new_schema = Schema::builder()
            .with_fields(fields)
            .build()
            .map_err(|e| DbError::Schema(format!("Failed to build schema: {}", e)))?;

        // DROP + CREATE
        ctx.catalog().drop_table(&ident).await?;

        // 删除索引文件
        for f in &idx_files_to_delete {
            let local = f.trim_start_matches("file://");
            let _ = std::fs::remove_file(local);
        }
        // 清理标记文件
        // v6.1: 索引目录在表目录下
        let idx_dir = format!("{}/default/{}/indices", ctx.warehouse_abs_path, table_name);
        let _ = std::fs::remove_dir_all(&idx_dir);

        let creation = TableCreation {
            name: table_name.clone(),
            location: None,
            schema: new_schema,
            partition_spec: None,
            sort_order: None,
            properties: HashMap::new(),
            format_version: iceberg::spec::FormatVersion::V3,
        };

        let ns = NamespaceIdent::from_strs(["default"])?;
        ctx.catalog().create_table(&ns, creation).await?;
        truncated.push(table_name);
    }

    Ok(QueryResult::Message(format!(
        "Table(s) truncated: {}",
        truncated.join(", ")
    )))
}

/// 执行 ALTER TABLE … ADD COLUMN。
pub async fn execute_alter(
    ctx: &DbContext,
    stmt: sqlparser::ast::AlterTable,
) -> Result<QueryResult, DbError> {
    use sqlparser::ast::AlterTableOperation;
    let table_name = stmt.name.to_string();
    let ident = TableIdent::from_strs(["default", &table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name));
    }

    for op in &stmt.operations {
        match op {
            AlterTableOperation::AddColumn { column_def, .. } => {
                let table = ctx.catalog().load_table(&ident).await?;
                let current_schema = table.metadata().current_schema();

                // 新字段 ID = 当前最大 ID + 1
                let new_id = current_schema.highest_field_id() + 1;
                let iceberg_type = types::sql_to_iceberg(&column_def.data_type)?;
                let new_field = Arc::new(NestedField::required(
                    new_id, column_def.name.to_string(), iceberg_type,
                ));

                let mut all_fields: Vec<NestedFieldRef> = current_schema
                    .as_struct().fields().iter().map(|f| {
                        Arc::new(NestedField::required(f.id, f.name.clone(), (*f.field_type).clone()))
                    })
                    .collect();
                all_fields.push(new_field);

                let new_schema = Schema::builder()
                    .with_schema_id(current_schema.schema_id() + 1)
                    .with_fields(all_fields)
                    .build()
                    .map_err(|e| DbError::Schema(format!("Failed to build schema: {}", e)))?;

                // DROP + CREATE 替换
                ctx.catalog().drop_table(&ident).await?;
                let creation = TableCreation {
                    name: table_name.clone(),
                    location: None,
                    schema: new_schema,
                    partition_spec: None,
                    sort_order: None,
                    properties: HashMap::new(),
                    format_version: iceberg::spec::FormatVersion::V3,
                };
                let ns = NamespaceIdent::from_strs(["default"])?;
                ctx.catalog().create_table(&ns, creation).await?;
            }
            _ => return Err(DbError::UnsupportedSql(format!(
                "ALTER TABLE {:?} not yet supported", op
            ))),
        }
    }

    Ok(QueryResult::Message(format!("Table '{}' altered.", table_name)))
}

/// 执行 SHOW CREATE TABLE。
pub async fn show_create_table(
    ctx: &DbContext,
    table_name: &str,
) -> Result<QueryResult, DbError> {
    let ident = TableIdent::from_strs(["default", table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name.to_string()));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let schema = table.metadata().current_schema();

    let mut ddl = format!("CREATE TABLE {} (", table_name);
    let cols: Vec<String> = schema.as_struct().fields().iter().map(|f| {
        format!("{} {}", f.name, types::iceberg_to_sql(&f.field_type))
    }).collect();
    ddl.push_str(&cols.join(", "));
    ddl.push_str(");");

    Ok(QueryResult::Message(ddl))
}
