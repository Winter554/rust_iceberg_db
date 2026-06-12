//! 聚合函数执行：COUNT / SUM / AVG / MIN / MAX。
//!
//! 支持 `GROUP BY` 分组聚合。先按分组列排序，按组分批后逐组计算聚合值。

use std::sync::Arc;

use arrow::array::{Array, Float64Array, Int64Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType as ArrowType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow_ord::sort::{lexsort_to_indices, SortColumn, SortOptions};
use futures::StreamExt;
use iceberg::{Catalog, TableIdent};
use sqlparser::ast::{
    Expr, FunctionArgExpr, FunctionArguments, GroupByExpr, Query, SelectItem,
    TableFactor, TableWithJoins,
};

use crate::core::db::DbContext;
use crate::core::filter;
use crate::core::table;
use crate::error::DbError;
use crate::sql::QueryResult;

type AggInfo = Vec<(Option<String>, String)>;

/// 执行带聚合函数的 SELECT 查询。
pub async fn execute_aggregate(
    ctx: &DbContext,
    query: Query,
) -> Result<QueryResult, DbError> {
    let select = match &*query.body {
        sqlparser::ast::SetExpr::Select(s) => s,
        _ => return Err(DbError::UnsupportedSql("Only SELECT with aggregates is supported.".into())),
    };

    let table_name = extract_table_name(&select.from)?;
    let ident = TableIdent::from_strs(["default", &table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name));
    }
    let table = ctx.catalog().load_table(&ident).await?;

    let agg_info = parse_aggregates(&select.projection)?;
    let mut scan_columns: Vec<String> = Vec::new();

    for (col, _) in &agg_info {
        if let Some(c) = col { if !scan_columns.contains(c) { scan_columns.push(c.clone()); } }
    }

    let group_names = {
        if let GroupByExpr::Expressions(exprs, _) = &select.group_by {
            let names: Vec<String> = exprs.iter().filter_map(column_name).collect();
            for n in &names { if !scan_columns.contains(n) { scan_columns.push(n.clone()); } }
            names
        } else { Vec::new() }
    };

    if let Some(ref wc) = select.selection {
        for c in filter::extract_column_names(wc) {
            if !scan_columns.contains(&c) { scan_columns.push(c); }
        }
    }

    let scan = table.scan()
        .select(scan_columns.iter().map(|s| s.as_str()).collect::<Vec<_>>())
        .build().map_err(|e| DbError::Iceberg(e))?;
    let mut stream = scan.to_arrow().await.map_err(|e| DbError::Iceberg(e))?;
    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(r) = stream.next().await {
        batches.push(r.map_err(|e| DbError::Iceberg(e))?);
    }

    if let Some(ref wc) = select.selection {
        batches = batches.into_iter()
            .map(|b| filter::filter_batch(&b, wc))
            .collect::<Result<Vec<_>, _>>()?;
        batches.retain(|b| b.num_rows() > 0);
    }

    if batches.is_empty() {
        return Ok(QueryResult::Selected("(empty)".into()));
    }

    let schema = batches[0].schema();
    let merged = concat_batches(&schema, batches.iter()).map_err(|e| DbError::Arrow(e))?;

    let result_batches = if !group_names.is_empty() {
        execute_group_by(&merged, &group_names, &agg_info, &select.projection)?
    } else {
        vec![execute_simple_agg(&merged, &agg_info)?]
    };

    let col_names: Vec<String> = build_output_columns(&select.projection, &group_names);

    let output = table::format_as_table(&result_batches, &col_names);
    Ok(QueryResult::Selected(output))
}

fn parse_aggregates(projection: &[SelectItem]) -> Result<AggInfo, DbError> {
    let mut info = Vec::new();
    for item in projection {
        match item {
            SelectItem::UnnamedExpr(Expr::Function(f)) => {
                let (col, alias) = parse_one_agg(f, &f.name.to_string())?;
                info.push((col, alias));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let e: &Expr = expr;
                if let Expr::Function(f) = e {
                    let (col, _) = parse_one_agg(f, &f.name.to_string())?;
                    info.push((col, alias.to_string()));
                } else {
                    return Err(DbError::UnsupportedSql("Non-aggregate with alias in aggregate query".into()));
                }
            }
            SelectItem::UnnamedExpr(Expr::Identifier(_)) => {
                // GROUP BY 列，非聚合，分组查询中允许
            }
            _ => return Err(DbError::UnsupportedSql("Mixed aggregate/non-aggregate in SELECT".into())),
        }
    }
    Ok(info)
}

fn parse_one_agg(f: &sqlparser::ast::Function, func_name: &str) -> Result<(Option<String>, String), DbError> {
    let func = func_name.to_lowercase();
    let col = match &f.args {
        FunctionArguments::List(list) if !list.args.is_empty() => {
            match &list.args[0] {
                sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))) => {
                    Some(id.to_string())
                }
                sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => None,
                _ => return Err(DbError::UnsupportedSql("Unsupported aggregate argument".into())),
            }
        }
        _ => return Err(DbError::UnsupportedSql("Aggregate requires arguments".into())),
    };
    let alias = format!("{}({})", func.to_uppercase(), col.as_deref().unwrap_or("*"));
    Ok((col, alias))
}

fn execute_simple_agg(merged: &RecordBatch, agg_info: &AggInfo) -> Result<RecordBatch, DbError> {
    let mut fields = Vec::new();
    let mut arrays: Vec<Arc<dyn Array>> = Vec::new();
    for (col_name_opt, alias) in agg_info {
        let (field, arr) = compute_agg(merged, col_name_opt.as_deref(), alias)?;
        fields.push(field); arrays.push(arr);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|e| DbError::Arrow(e))
}

fn execute_group_by(
    merged: &RecordBatch, group_names: &[String], agg_info: &AggInfo,
    _projection: &[SelectItem],
) -> Result<Vec<RecordBatch>, DbError> {
    let mut sort_cols: Vec<SortColumn> = Vec::new();
    for name in group_names {
        let idx = merged.schema().index_of(name)
            .map_err(|_| DbError::Schema(format!("GROUP BY column '{}' not found", name)))?;
        sort_cols.push(SortColumn {
            values: merged.column(idx).clone(),
            options: Some(SortOptions { descending: false, nulls_first: false }),
        });
    }
    let indices = lexsort_to_indices(&sort_cols, None).map_err(|e| DbError::Arrow(e))?;
    let sorted = take_batch(merged, &indices)?;

    let boundaries = find_group_boundaries(&sorted, group_names);
    let mut result_batches: Vec<RecordBatch> = Vec::new();

    for (start, end) in boundaries {
        let group_slice = sorted.slice(start, end - start);
        let mut fields = Vec::new();
        let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

        for name in group_names {
            let idx = group_slice.schema().index_of(name).unwrap();
            let single = group_slice.column(idx).slice(0, 1);
            fields.push(Field::new(name, group_slice.column(idx).data_type().clone(), true));
            arrays.push(single);
        }
        for (col_name_opt, alias) in agg_info {
            let (field, arr) = compute_agg(&group_slice, col_name_opt.as_deref(), alias)?;
            fields.push(field); arrays.push(arr);
        }
        result_batches.push(
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                .map_err(|e| DbError::Arrow(e))?
        );
    }

    if result_batches.is_empty() {
        return Ok(vec![RecordBatch::new_empty(Arc::new(Schema::empty()))]);
    }
    let schema = result_batches[0].schema();
    Ok(vec![concat_batches(&schema, result_batches.iter()).map_err(|e| DbError::Arrow(e))?])
}

fn take_batch(batch: &RecordBatch, indices: &arrow::array::UInt32Array) -> Result<RecordBatch, DbError> {
    let mut cols: Vec<Arc<dyn Array>> = Vec::new();
    for i in 0..batch.num_columns() {
        cols.push(arrow::compute::take(batch.column(i), indices, None)
            .map_err(|e| DbError::Arrow(e))?);
    }
    RecordBatch::try_new(batch.schema(), cols).map_err(|e| DbError::Arrow(e))
}

fn find_group_boundaries(batch: &RecordBatch, group_cols: &[String]) -> Vec<(usize, usize)> {
    let n = batch.num_rows();
    if n == 0 { return vec![]; }
    let mut boundaries = Vec::new();
    let mut start = 0;
    for row in 1..n {
        if group_changed(batch, group_cols, row, row - 1) {
            boundaries.push((start, row));
            start = row;
        }
    }
    boundaries.push((start, n));
    boundaries
}

fn group_changed(batch: &RecordBatch, group_cols: &[String], r1: usize, r2: usize) -> bool {
    for name in group_cols {
        let idx = batch.schema().index_of(name).unwrap();
        if !array_eq_at(batch.column(idx).as_ref(), r1, r2) { return true; }
    }
    false
}

fn array_eq_at(arr: &dyn Array, r1: usize, r2: usize) -> bool {
    if arr.is_null(r1) && arr.is_null(r2) { return true; }
    if arr.is_null(r1) || arr.is_null(r2) { return false; }
    match arr.data_type() {
        ArrowType::Int32 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap();
            a.value(r1) == a.value(r2)
        }
        ArrowType::Int64 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
            a.value(r1) == a.value(r2)
        }
        ArrowType::Utf8 => {
            let a = arr.as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
            a.value(r1) == a.value(r2)
        }
        ArrowType::Float64 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap();
            (a.value(r1) - a.value(r2)).abs() < f64::EPSILON
        }
        _ => false,
    }
}

fn compute_agg(
    batch: &RecordBatch, col_name: Option<&str>, alias: &str,
) -> Result<(Field, Arc<dyn Array>), DbError> {
    let func = alias.split('(').next().unwrap_or("COUNT").to_lowercase();
    match func.as_str() {
        "count" => {
            let val = if let Some(name) = col_name {
                let arr = batch.column(batch.schema().index_of(name)
                    .map_err(|_| DbError::Schema(format!("Column '{}' not found", name)))?);
                (arr.len() - arr.null_count()) as i64
            } else { batch.num_rows() as i64 };
            Ok((Field::new(alias, ArrowType::Int64, true), Arc::new(Int64Array::from(vec![val]))))
        }
        "sum" | "avg" => {
            let name = col_name.ok_or_else(|| DbError::UnsupportedSql("SUM/AVG requires a column".into()))?;
            let arr = batch.column(batch.schema().index_of(name)
                .map_err(|_| DbError::Schema(format!("Column '{}' not found", name)))?);
            let count = (arr.len() - arr.null_count()) as f64;
            let sum = agg_sum(arr.as_ref())?;
            let result = if func == "avg" { if count > 0.0 { sum / count } else { 0.0 } } else { sum };
            Ok((Field::new(alias, ArrowType::Float64, true), Arc::new(Float64Array::from(vec![result]))))
        }
        "min" | "max" => {
            let name = col_name.ok_or_else(|| DbError::UnsupportedSql("MIN/MAX requires a column".into()))?;
            let arr = batch.column(batch.schema().index_of(name)
                .map_err(|_| DbError::Schema(format!("Column '{}' not found", name)))?);
            let result = agg_minmax(arr.as_ref(), func == "max")?;
            Ok((Field::new(alias, arr.data_type().clone(), true), result))
        }
        _ => Err(DbError::UnsupportedSql(format!("Unknown aggregate: {}", func))),
    }
}

fn agg_sum(arr: &dyn Array) -> Result<f64, DbError> {
    match arr.data_type() {
        ArrowType::Int32 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap();
            Ok(a.iter().filter_map(|v| v).map(|v| v as f64).sum())
        }
        ArrowType::Int64 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
            Ok(a.iter().filter_map(|v| v).map(|v| v as f64).sum())
        }
        ArrowType::Float64 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap();
            Ok(a.iter().filter_map(|v| v).sum())
        }
        _ => Err(DbError::UnsupportedSql("SUM only supports numeric columns".into())),
    }
}

fn agg_minmax(arr: &dyn Array, is_max: bool) -> Result<Arc<dyn Array>, DbError> {
    match arr.data_type() {
        ArrowType::Int32 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap();
            let val = if is_max { a.iter().filter_map(|v| v).reduce(i32::max) }
                      else { a.iter().filter_map(|v| v).reduce(i32::min) };
            Ok(Arc::new(arrow::array::Int32Array::from(vec![val])))
        }
        ArrowType::Int64 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
            let val = if is_max { a.iter().filter_map(|v| v).reduce(i64::max) }
                      else { a.iter().filter_map(|v| v).reduce(i64::min) };
            Ok(Arc::new(Int64Array::from(vec![val])))
        }
        ArrowType::Float64 => {
            let a = arr.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap();
            let val = if is_max {
                a.iter().filter_map(|v| v).reduce(f64::max)
            } else {
                a.iter().filter_map(|v| v).reduce(f64::min)
            };
            Ok(Arc::new(Float64Array::from(vec![val])))
        }
        _ => Err(DbError::UnsupportedSql("MIN/MAX only supports numeric columns".into())),
    }
}

fn extract_table_name(from: &[TableWithJoins]) -> Result<String, DbError> {
    if from.is_empty() {
        return Err(DbError::UnsupportedSql("SELECT requires a FROM clause.".into()));
    }
    match &from[0].relation {
        TableFactor::Table { name, .. } => Ok(name.to_string()),
        other => Err(DbError::UnsupportedSql(format!("Unsupported table expression: {}", other))),
    }
}

fn column_name(expr: &Expr) -> Option<String> {
    match expr { Expr::Identifier(id) => Some(id.to_string()), _ => None }
}

/// 构建输出列名（GROUP BY 列 + 聚合列）。
fn build_output_columns(projection: &[SelectItem], group_names: &[String]) -> Vec<String> {
    let mut cols = Vec::new();
    for item in projection {
        match item {
            SelectItem::UnnamedExpr(Expr::Identifier(id)) => {
                if group_names.contains(&id.to_string()) {
                    cols.push(id.to_string());
                }
            }
            SelectItem::UnnamedExpr(Expr::Function(f)) => {
                let func = f.name.to_string().to_lowercase();
                let col = match &f.args {
                    FunctionArguments::List(l) if !l.args.is_empty() => match &l.args[0] {
                        sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))) => Some(id.to_string()),
                        sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => None,
                        _ => None,
                    },
                    _ => None,
                };
                cols.push(format!("{}({})", func.to_uppercase(), col.as_deref().unwrap_or("*")));
            }
            SelectItem::ExprWithAlias { alias, .. } => cols.push(alias.to_string()),
            _ => {}
        }
    }
    cols
}
