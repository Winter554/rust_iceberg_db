//! DML（数据操作语言）执行：DELETE、UPDATE。
//!
//! 采用全量重写（Copy-on-Write）策略：扫描全表 → 在内存中过滤/修改 →
//! 写入新 Parquet 文件 → 通过 DROP + CREATE 原子替换。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use iceberg::spec::{NestedField, NestedFieldRef, Schema};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use sqlparser::ast::{Assignment, Delete, Expr, Update, Value};

use crate::core::db::DbContext;
use crate::error::DbError;
use crate::core::filter;
use crate::sql::QueryResult;
use crate::sql::writer;

/// 执行 DELETE FROM 语句。
pub async fn execute_delete(
    ctx: &DbContext,
    stmt: Delete,
) -> Result<QueryResult, DbError> {
    // 从 FROM 子句提取表名
    use sqlparser::ast::FromTable;
    let tables = match &stmt.from {
        FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
    };
    let table_name = if let Some(first) = tables.first() {
        first.to_string()
    } else {
        return Err(DbError::UnsupportedSql(
            "DELETE requires a table name.".into(),
        ));
    };
    let ident = TableIdent::from_strs(["default", &table_name])?;

    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name));
    }

    let table = ctx.catalog().load_table(&ident).await?;
    let schema = table.metadata().current_schema();
    let schema_clone = schema.clone();

    // 扫描全表
    let mut batches = scan_all(&table).await?;
    let total_before: usize = batches.iter().map(|b| b.num_rows()).sum();

    // 应用 WHERE 过滤 — 保留不匹配的行（取反）
    if let Some(ref where_clause) = stmt.selection {
        let mut remaining = Vec::new();
        for batch in batches {
            let matched = filter::filter_batch(&batch, where_clause)?;
            if matched.num_rows() == 0 {
                // 全部保留
                remaining.push(batch);
            } else if matched.num_rows() == batch.num_rows() {
                // 全部删除，跳过
            } else {
                // 部分匹配 — 用匹配行构建反掩码
                // 简化处理：用 filter_batch 的实现逻辑
                // 这里暂时用简单方案：重新实现
                remaining.push(anti_filter_batch(&batch, where_clause)?);
            }
        }
        batches = remaining;
    }

    // 通过 DROP + CREATE + INSERT 替换表数据
    ctx.catalog().drop_table(&ident).await?;

    // 重新创建表
    let fields: Vec<NestedFieldRef> = schema_clone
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
    let new_table = ctx.catalog().load_table(&ident).await?;

    let total_after: usize = batches.iter().map(|b| b.num_rows()).sum();
    let deleted = total_before - total_after;

    // 写入保留的数据
    if !batches.is_empty() && total_after > 0 {
        writer::write_batches_and_commit(ctx, &new_table, batches).await?;
    }

    Ok(QueryResult::Message(format!("{} row(s) deleted.", deleted)))
}

/// 执行 UPDATE 语句。
pub async fn execute_update(
    ctx: &DbContext,
    stmt: Update,
) -> Result<QueryResult, DbError> {
    let table_name = stmt.table.to_string();
    let assignments = stmt.assignments;
    let selection = stmt.selection;
    let ident = TableIdent::from_strs(["default", &table_name])?;

    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name));
    }

    let iceberg_table = ctx.catalog().load_table(&ident).await?;
    let schema = iceberg_table.metadata().current_schema();
    let schema_clone = schema.clone();
    let struct_fields = schema.as_struct().fields();

    // 扫描全表
    let batches = scan_all(&iceberg_table).await?;

    // 应用 UPDATE
    let mut modified = Vec::new();
    for batch in batches {
        let updated = if let Some(ref where_clause) = selection {
            apply_update(&batch, where_clause, &assignments, struct_fields)?
        } else {
            apply_update_all(&batch, &assignments, struct_fields)?
        };
        modified.push(updated);
    }

    // DROP + CREATE + INSERT 替换
    ctx.catalog().drop_table(&ident).await?;

    let fields: Vec<NestedFieldRef> = schema_clone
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
    let new_table = ctx.catalog().load_table(&ident).await?;

    writer::write_batches_and_commit(ctx, &new_table, modified).await?;

    Ok(QueryResult::Message("Table updated.".into()))
}

/// 扫描表的全部数据文件，返回所有 RecordBatch。
async fn scan_all(table: &iceberg::table::Table) -> Result<Vec<RecordBatch>, DbError> {
    let scan = table
        .scan()
        .select_all()
        .build()
        .map_err(|e| DbError::Iceberg(e))?;

    let mut stream = scan
        .to_arrow()
        .await
        .map_err(|e| DbError::Iceberg(e))?;

    let mut batches = Vec::new();
    while let Some(result) = stream.next().await {
        batches.push(result.map_err(|e| DbError::Iceberg(e))?);
    }
    Ok(batches)
}

/// 从 batch 中移除匹配 WHERE 条件的行（DELETE 用的反过滤）。
fn anti_filter_batch(
    batch: &RecordBatch,
    expr: &Expr,
) -> Result<RecordBatch, DbError> {
    let matched = filter::filter_batch(batch, expr)?;
    let matched_count = matched.num_rows();

    if matched_count == 0 {
        return Ok(batch.clone());
    }
    if matched_count == batch.num_rows() {
        return Ok(batch.slice(0, 0));
    }

    // 构建反掩码：标记哪些行不匹配
    use arrow::array::BooleanBuilder;
    let mut keep_builder = BooleanBuilder::with_capacity(batch.num_rows());

    // 遍历所有行，检查是否在 matched 中
    // 由于 matched 是 batch 的子集，我们通过重建来保留不匹配的行
    // 简化：逐行判断
    for row_idx in 0..batch.num_rows() {
        // 检查这行是否匹配 WHERE 条件
        let single_row = batch.slice(row_idx, 1);
        let filtered = filter::filter_batch(&single_row, expr)?;
        keep_builder.append_value(filtered.num_rows() == 0);
    }

    let keep_mask = keep_builder.finish();
    let result = arrow::compute::filter_record_batch(batch, &keep_mask)?;
    Ok(result)
}

/// 对 batch 中匹配 WHERE 的行应用 SET 赋值。
fn apply_update(
    batch: &RecordBatch,
    where_clause: &Expr,
    assignments: &[Assignment],
    struct_fields: &[Arc<NestedField>],
) -> Result<RecordBatch, DbError> {
    // 找到匹配行的索引
    let mut match_indices = Vec::new();
    for row_idx in 0..batch.num_rows() {
        let single_row = batch.slice(row_idx, 1);
        let filtered = filter::filter_batch(&single_row, where_clause)?;
        if filtered.num_rows() > 0 {
            match_indices.push(row_idx);
        }
    }

    if match_indices.is_empty() {
        return Ok(batch.clone());
    }

    // 为每列重建数组，对匹配行替换值
    let mut new_columns: Vec<Arc<dyn Array>> = Vec::new();
    for (col_idx, field) in struct_fields.iter().enumerate() {
        let col = batch.column(col_idx);
        let col_name = field.name.clone();

        // 检查是否有针对此列的赋值
        let assignment = assignments.iter().find(|a| {
            a.target.to_string() == col_name
        });

        if let Some(assign) = assignment {
            let new_value_str = expr_to_string(&assign.value)?;
            let new_col = replace_values(col, &match_indices, &new_value_str)?;
            new_columns.push(new_col);
        } else {
            new_columns.push(col.clone());
        }
    }

    let schema = batch.schema();
    let result = RecordBatch::try_new(schema, new_columns)?;
    Ok(result)
}

/// 对所有行应用 SET 赋值（无 WHERE 的 UPDATE）。
fn apply_update_all(
    batch: &RecordBatch,
    assignments: &[Assignment],
    struct_fields: &[Arc<NestedField>],
) -> Result<RecordBatch, DbError> {
    let match_indices: Vec<usize> = (0..batch.num_rows()).collect();
    let mut new_columns: Vec<Arc<dyn Array>> = Vec::new();

    for (col_idx, field) in struct_fields.iter().enumerate() {
        let col = batch.column(col_idx);
        let col_name = field.name.clone();

        let assignment = assignments.iter().find(|a| {
            a.target.to_string() == col_name
        });

        if let Some(assign) = assignment {
            let new_value_str = expr_to_string(&assign.value)?;
            let new_col = replace_values(col, &match_indices, &new_value_str)?;
            new_columns.push(new_col);
        } else {
            new_columns.push(col.clone());
        }
    }

    let result = RecordBatch::try_new(batch.schema(), new_columns)?;
    Ok(result)
}

/// 将数组中指定索引的值替换为新的字面量值。
fn replace_values(
    array: &Arc<dyn Array>,
    indices: &[usize],
    new_value: &str,
) -> Result<Arc<dyn Array>, DbError> {
    use arrow::array::*;
    use arrow::datatypes::DataType as ArrowType;

    match array.data_type() {
        ArrowType::Int32 => {
            let arr = array.as_any().downcast_ref::<Int32Array>().unwrap();
            let val: i32 = new_value.parse().map_err(|_| DbError::TypeMismatch {
                expected: "INT".into(),
                actual: new_value.to_string(),
            })?;
            let mut builder = Int32Builder::with_capacity(arr.len());
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    builder.append_null();
                } else if indices.contains(&i) {
                    builder.append_value(val);
                } else {
                    builder.append_value(arr.value(i));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>().unwrap();
            let val: i64 = new_value.parse().map_err(|_| DbError::TypeMismatch {
                expected: "BIGINT".into(),
                actual: new_value.to_string(),
            })?;
            let mut builder = Int64Builder::with_capacity(arr.len());
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    builder.append_null();
                } else if indices.contains(&i) {
                    builder.append_value(val);
                } else {
                    builder.append_value(arr.value(i));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>().unwrap();
            let mut builder = StringBuilder::with_capacity(arr.len(), arr.len() * new_value.len());
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    builder.append_null();
                } else if indices.contains(&i) {
                    builder.append_value(new_value);
                } else {
                    builder.append_value(arr.value(i));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Float64 => {
            let arr = array.as_any().downcast_ref::<Float64Array>().unwrap();
            let val: f64 = new_value.parse().map_err(|_| DbError::TypeMismatch {
                expected: "DOUBLE".into(),
                actual: new_value.to_string(),
            })?;
            let mut builder = Float64Builder::with_capacity(arr.len());
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    builder.append_null();
                } else if indices.contains(&i) {
                    builder.append_value(val);
                } else {
                    builder.append_value(arr.value(i));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Boolean => {
            let arr = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            let val: bool = new_value.parse().map_err(|_| DbError::TypeMismatch {
                expected: "BOOLEAN".into(),
                actual: new_value.to_string(),
            })?;
            let mut builder = BooleanBuilder::with_capacity(arr.len());
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    builder.append_null();
                } else if indices.contains(&i) {
                    builder.append_value(val);
                } else {
                    builder.append_value(arr.value(i));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        other => Err(DbError::UnsupportedSql(format!(
            "UPDATE on column type {:?} not yet supported",
            other
        ))),
    }
}

/// 从 SQL 表达式中提取字符串值。
fn expr_to_string(expr: &Expr) -> Result<String, DbError> {
    match expr {
        Expr::Value(vws) => match &vws.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(s.clone()),
            Value::Number(s, _) => Ok(s.clone()),
            Value::Boolean(b) => Ok(b.to_string()),
            Value::Null => Ok("NULL".to_string()),
            _ => Err(DbError::UnsupportedSql(format!(
                "Unsupported value: {}", vws.value
            ))),
        },
        other => Err(DbError::UnsupportedSql(format!(
            "Unsupported expression: {}", other
        ))),
    }
}
