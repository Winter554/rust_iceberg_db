//! DML（数据操作语言）执行：INSERT。
//!
//! 将 `VALUES` 行解析为 Arrow [`RecordBatch`]，通过 Iceberg writer 链写入
//! Parquet 文件，最后通过 [`Transaction`] 提交新数据文件。

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use iceberg::spec::DataFileFormat;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::table::Table;
use iceberg::{Catalog, TableIdent};
use parquet::file::properties::WriterProperties;
use sqlparser::ast::{Expr, Insert, SetExpr, TableFactor, TableWithJoins, Value};

use crate::core::db::DbContext;
use crate::error::DbError;
use crate::sql::QueryResult;
use crate::core::types;

/// 从 SQL 表达式（字面量）中提取字符串值。
fn expr_to_string(expr: &Expr) -> Result<String, DbError> {
    match expr {
        Expr::Value(vws) => match &vws.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(s.clone()),
            Value::Number(s, _) => Ok(s.clone()),
            Value::Boolean(b) => Ok(b.to_string()),
            Value::Null => Ok("NULL".to_string()),
            _ => Err(DbError::UnsupportedSql(format!(
                "Unsupported value type: {}", vws.value
            ))),
        },
        // 向量字面量 [1.0, 2.0, 3.0]
        Expr::Array(arr) => {
            let vals: Vec<String> = arr.elem.iter()
                .map(|e| expr_to_string(e))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format!("[{}]", vals.join(",")))
        }
        Expr::UnaryOp { expr, .. } => expr_to_string(expr),
        other => Err(DbError::UnsupportedSql(format!(
            "Unsupported value expression: {}", other
        ))),
    }
}

/// 执行 INSERT INTO 语句。
pub async fn execute_insert(
    ctx: &DbContext,
    stmt: Insert,
) -> Result<QueryResult, DbError> {
    let table_name_str = stmt.table.to_string();

    // 加载目标表
    let ident = TableIdent::from_strs(["default", &table_name_str])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name_str.clone()));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let schema = table.metadata().current_schema();
    let struct_fields = schema.as_struct().fields();

    // 提取数据：VALUES 或 SELECT 子查询
    let batches = match &stmt.source {
        Some(query) => match &*query.body {
            SetExpr::Values(values) => {
                let rows = &values.rows;
                if rows.is_empty() {
                    return Ok(QueryResult::Inserted(0));
                }
                let num_cols = struct_fields.len();
                for (i, row) in rows.iter().enumerate() {
                    if row.len() != num_cols {
                        return Err(DbError::Schema(format!(
                            "Row {} has {} values but table has {} columns.",
                            i + 1, row.len(), num_cols
                        )));
                    }
                }
                let arrow_schema = Arc::new(
                    iceberg::arrow::schema_to_arrow_schema(schema)
                        .map_err(|e| DbError::Iceberg(e))?,
                );
                let mut arrow_arrays = Vec::new();
                for col_idx in 0..struct_fields.len() {
                    let raw_values: Vec<String> = rows.iter()
                        .map(|row| expr_to_string(&row[col_idx]))
                        .collect::<Result<Vec<_>, _>>()?;
                    arrow_arrays.push(types::strings_to_arrow(
                        arrow_schema.field(col_idx).data_type(), &raw_values,
                    )?);
                }
                vec![RecordBatch::try_new(arrow_schema, arrow_arrays)?]
            }
            _ => {
                // INSERT INTO … SELECT
                execute_select_source(ctx, query.as_ref()).await?
            }
        },
        None => return Err(DbError::UnsupportedSql(
            "INSERT with assignments is not supported; use INSERT INTO ... VALUES (...).".into(),
        )),
    };

    let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();
    write_batches_and_commit(ctx, &table, batches).await?;
    Ok(QueryResult::Inserted(row_count))
}

/// 将多个 RecordBatch 写入 Parquet 文件并通过事务提交到表。
/// 返回新写入的数据文件路径列表。
pub async fn write_batches_and_commit(
    ctx: &DbContext,
    table: &Table,
    batches: Vec<RecordBatch>,
) -> Result<Vec<String>, DbError> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }

    let location_gen = DefaultLocationGenerator::new(table.metadata().clone())
        .map_err(|e| DbError::Iceberg(e))?;
    let file_prefix = uuid::Uuid::new_v4().to_string();
    let file_name_gen =
        DefaultFileNameGenerator::new(file_prefix, None, DataFileFormat::Parquet);

    let parquet_builder = ParquetWriterBuilder::new(
        WriterProperties::default(),
        table.metadata().current_schema().clone(),
    );

    let rolling_builder = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        table.file_io().clone(),
        location_gen,
        file_name_gen,
    );

    let data_file_builder = DataFileWriterBuilder::new(rolling_builder);
    let mut writer = data_file_builder.build(None).await?;

    for batch in batches {
        writer.write(batch).await?;
    }

    let data_files = writer.close().await?;
    let new_paths: Vec<String> = data_files.iter().map(|df| df.file_path().to_string()).collect();

    let tx = Transaction::new(table);
    let action = tx.fast_append().add_data_files(data_files);
    let tx = action.apply(tx)?;
    tx.commit(ctx.catalog()).await?;

    Ok(new_paths)
}

/// 执行 SELECT 子查询并返回 RecordBatch 列表（供 INSERT … SELECT 使用）。
async fn execute_select_source(
    ctx: &DbContext,
    query: &sqlparser::ast::Query,
) -> Result<Vec<RecordBatch>, DbError> {
    let select = match &*query.body {
        SetExpr::Select(s) => s,
        _ => return Err(DbError::UnsupportedSql("Only SELECT is supported in INSERT".into())),
    };
    let table_name = match &select.from.first() {
        Some(TableWithJoins { relation: TableFactor::Table { name, .. }, .. }) => name.to_string(),
        _ => return Err(DbError::UnsupportedSql("INSERT ... SELECT requires FROM".into())),
    };
    let ident = TableIdent::from_strs(["default", &table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let mut cols: Vec<String> = Vec::new();
    for item in &select.projection {
        if let sqlparser::ast::SelectItem::Wildcard(_) = item {
            for f in table.metadata().current_schema().as_struct().fields() {
                cols.push(f.name.clone());
            }
        } else if let sqlparser::ast::SelectItem::UnnamedExpr(sqlparser::ast::Expr::Identifier(id)) = item {
            cols.push(id.to_string());
        }
    }
    if cols.is_empty() { cols.push("*".into()); }

    let scan = table.scan()
        .select(cols.iter().map(|s| s.as_str()).collect::<Vec<_>>())
        .build().map_err(|e| DbError::Iceberg(e))?;
    let mut stream = scan.to_arrow().await.map_err(|e| DbError::Iceberg(e))?;
    let mut batches = Vec::new();
    while let Some(r) = stream.next().await {
        batches.push(r.map_err(|e| DbError::Iceberg(e))?);
    }
    Ok(batches)
}

/// 将 SELECT 文本输出导出为 CSV 文件。
pub fn export_csv(text: &str, file_path: &str) -> Result<(), DbError> {
    use std::io::Write;
    // 解析 ASCII 表格格式的 SELECT 输出
    let lines: Vec<&str> = text.lines().collect();
    if lines.len() < 4 { return Ok(()); }
    let mut csv = Vec::new();
    for line in &lines {
        let trimmed = line.trim();
        if trimmed.starts_with('|') && trimmed.ends_with('|') && !trimmed.contains("---") {
            let cells: Vec<&str> = trimmed[1..trimmed.len()-1].split('|').map(|c| c.trim()).collect();
            if !cells.iter().all(|c| c.is_empty() || c.chars().all(|ch| ch == '-')) {
                csv.push(cells.join(","));
            }
        }
    }
    if csv.is_empty() { return Ok(()); }
    let mut f = std::fs::File::create(file_path)?;
    writeln!(f, "{}", csv.join("\n"))?;
    Ok(())
}
