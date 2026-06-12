//! SELECT 查询执行。
//!
//! 通过 [`Table::scan()`] 扫描 Iceberg 表，使用 [`filter`] 模块对 WHERE 条件
//! 进行后置过滤，施加 LIMIT 限制，并通过 [`table`] 模块格式化输出。

use std::sync::Arc;

use arrow::array::{Array, Float64Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType as ArrowType, Schema};
use arrow::record_batch::RecordBatch;
use arrow_ord::sort::{lexsort_to_indices, SortColumn, SortOptions};
use futures::StreamExt;
use iceberg::{Catalog, TableIdent};
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, OrderByKind, Query,
    Select, SelectItem, SetExpr, TableFactor, TableWithJoins, Value,
};

use crate::core::db::DbContext;
use crate::core::vector;
use crate::error::DbError;
use crate::core::filter;
use crate::sql::QueryResult;
use crate::core::table;

/// 执行 SELECT 查询。
pub async fn execute_select(ctx: &DbContext, query: Query) -> Result<QueryResult, DbError> {
    // 检测聚合函数 → 分发到 agg 模块（在借用前检测并传递所有权）
    let has_agg = match &*query.body {
        SetExpr::Select(s) => has_aggregate(&s.projection),
        _ => false,
    };
    if has_agg {
        return crate::sql::agg::execute_aggregate(ctx, query).await;
    }

    let select = match &*query.body {
        SetExpr::Select(select) => select,
        _ => return Err(DbError::UnsupportedSql(
            "Only simple SELECT statements are supported.".into(),
        )),
    };

    let table_name = extract_table_name(&select.from)?;
    let raw_columns = extract_projection(select, ctx, &table_name).await?;

    // 分离：真实表列（需扫描）vs 计算列（扫描后计算）
    // 注意：* 展开后 raw_columns 长度 > projection 长度，不能 zip
    let is_wildcard = select.projection.len() == 1
        && matches!(select.projection[0], SelectItem::Wildcard(_));
    let mut scan_columns = Vec::new();
    let mut projected_columns = Vec::new();
    if is_wildcard {
        for col in &raw_columns {
            scan_columns.push(col.clone());
            projected_columns.push(col.clone());
        }
    } else {
        for (item, raw_col) in select.projection.iter().zip(raw_columns.iter()) {
        match item {
            SelectItem::UnnamedExpr(Expr::Function(_)) => {
                // 函数列：扫描底层列，输出用函数名
                for arg in extract_func_column_args_from_item(item) {
                    if !scan_columns.contains(&arg) { scan_columns.push(arg); }
                }
                projected_columns.push(raw_col.clone());
            }
            SelectItem::ExprWithAlias { expr: Expr::Function(_), alias } => {
                for arg in extract_func_column_args_from_item(item) {
                    if !scan_columns.contains(&arg) { scan_columns.push(arg); }
                }
                projected_columns.push(alias.to_string());
            }
            _ => {
                if !scan_columns.contains(raw_col) { scan_columns.push(raw_col.clone()); }
                projected_columns.push(raw_col.clone());
            }
        }
    }
    }

    // ── WHERE 列也需要扫描 ──
    if let Some(ref where_clause) = select.selection {
        for col in filter::extract_column_names(where_clause) {
            if !scan_columns.contains(&col) { scan_columns.push(col.clone()); }
        }
    }

    // ── 自动索引选择：文件级加速 ──
    let mut indexed_files: Option<Vec<String>> = None;
    if let Some(ref where_clause) = select.selection {
        if let Some(candidates) = find_usable_index(ctx, &table_name, where_clause).await
        {
            if candidates.is_empty() {
                return Ok(QueryResult::Selected("(empty)".into()));
            }
            // 收集唯一文件路径，只读这些文件
            let mut files: Vec<String> = candidates.iter()
                .filter(|e| !e.file_path.is_empty())
                .map(|e| e.file_path.clone())
                .collect::<std::collections::HashSet<_>>()
                .into_iter()
                .collect();
            if !files.is_empty() {
                files.sort();
                indexed_files = Some(files);
            }
        }
    }
    // ── IVF 自动检索：ORDER BY VEC_L2(col, vec) ──
    let ivf_files = detect_and_use_ivf(ctx, &query.order_by, &table_name).await;
    if let Some(files) = ivf_files {
        indexed_files = Some(files);
    }

    // ── 补齐索引未覆盖的数据文件（INSERT 后未 BUILD 的新数据）──
    if let Some(ref mut idx_files) = indexed_files {
        let ident2 = TableIdent::from_strs(["default", &table_name])?;
        if let Ok(table2) = ctx.catalog().load_table(&ident2).await {
            if let Ok(all_files) = crate::sql::index_cmd::get_current_data_files(&table2).await {
                let covered: std::collections::HashSet<&str> = idx_files.iter().map(|s| s.as_str()).collect();
                let missing: Vec<String> = all_files.into_iter()
                    .filter(|f| !covered.contains(f.as_str()))
                    .collect();
                idx_files.extend(missing);
            }
        }
    }

    // ORDER BY 列也可能需要扫描
    let order_cols = collect_order_columns(&query.order_by);
    for col in &order_cols {
        if !scan_columns.contains(col) && !is_computed_column(col, &select.projection) {
            scan_columns.push(col.clone());
        }
    }

    let ident = TableIdent::from_strs(["default", &table_name])?;
    if !ctx.catalog().table_exists(&ident).await? {
        return Err(DbError::TableNotFound(table_name.clone()));
    }
    let table = ctx.catalog().load_table(&ident).await?;
    let col_list: Vec<&str> = scan_columns.iter().map(|s| s.as_str()).collect();
    let mut batches: Vec<RecordBatch> = Vec::new();

    // 索引优先：只读候选文件（全部列读入，后续统一做投影）
    // 去重：index entries + uncovered files 可能有重复路径
    if let Some(ref files) = indexed_files {
        let unique_files: std::collections::HashSet<&str> = files.iter().map(|s| s.as_str()).collect();
        for file_path in &unique_files {
            let local = file_path.trim_start_matches("file://");
            if let Ok(file) = std::fs::File::open(local) {
                if let Ok(reader) = parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(file, 8192) {
                    for batch in reader {
                        if let Ok(b) = batch { batches.push(b); }
                    }
                }
            }
        }
    } else {
        // 全表扫描（无索引或索引无文件路径）
        let scan = table.scan()
            .select(col_list)
            .build().map_err(|e| DbError::Iceberg(e))?;
        let mut stream = scan.to_arrow().await.map_err(|e| DbError::Iceberg(e))?;
        while let Some(result) = stream.next().await {
            batches.push(result.map_err(|e| DbError::Iceberg(e))?);
        }
    }

    // 应用 DISTINCT
    if select.distinct.is_some() {
        batches = apply_distinct(batches)?;
    }

    if let Some(ref where_clause) = select.selection {
        batches = batches
            .into_iter()
            .map(|batch| filter::filter_batch(&batch, where_clause))
            .collect::<Result<Vec<_>, _>>()?;
        batches.retain(|b| b.num_rows() > 0);
    }

    // 计算函数列（VEC_L2 等）追加到 batch（必须在 ORDER BY 之前）
    batches = compute_function_columns(batches, &select.projection)?;

    // 合并所有 batch → 排序 → 再切分
    if let Some(ref order_by) = query.order_by {
        batches = apply_order_by(batches, order_by)?;
    }

    // 始终投影到请求列（Parquet 文件列名可能不同于 Iceberg field 名）
    if !projected_columns.is_empty() {
        let has_all = batches.iter().all(|b| {
            projected_columns.iter().all(|c| b.schema().index_of(c).is_ok())
        });
        if has_all {
            batches = batches
                .into_iter()
                .map(|batch| {
                    let indices: Vec<usize> = projected_columns
                        .iter()
                        .map(|c| batch.schema().index_of(c))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| DbError::Schema(format!("Column projection error: {}", e)))?;
                    Ok::<RecordBatch, DbError>(batch.project(&indices)?)
                })
                .collect::<Result<Vec<_>, _>>()?;
        }
    }

    let limit = extract_limit(&query.limit_clause);
    if let Some(limit) = limit {
        let mut remaining = limit;
        batches = batches
            .into_iter()
            .filter_map(|batch| {
                if remaining == 0 { return None; }
                let n = batch.num_rows();
                if n <= remaining { remaining -= n; Some(batch) }
                else { let s = batch.slice(0, remaining); remaining = 0; Some(s) }
            })
            .collect();
    }

    let output = table::format_as_table(&batches, &projected_columns);
    Ok(QueryResult::Selected(output))
}

/// 对 batch 列表按 ORDER BY 排序。
fn apply_order_by(
    batches: Vec<RecordBatch>,
    order_by: &sqlparser::ast::OrderBy,
) -> Result<Vec<RecordBatch>, DbError> {
    if batches.is_empty() { return Ok(batches); }

    // 合并为一个 batch
    let schema = batches[0].schema();
    let merged = concat_batches(&schema, batches.iter())
        .map_err(|e| DbError::Arrow(e))?;
    if merged.num_rows() == 0 { return Ok(vec![merged]); }

    let exprs = match &order_by.kind {
        OrderByKind::Expressions(exprs) => exprs,
        _ => return Err(DbError::UnsupportedSql("ORDER BY ALL not supported".into())),
    };

    let mut sort_cols: Vec<SortColumn> = Vec::new();
    for ob in exprs {
        let col_name = match &ob.expr {
            Expr::Identifier(id) => id.to_string(),
            _ => return Err(DbError::UnsupportedSql("ORDER BY only supports column names".into())),
        };
        let idx = merged.schema().index_of(&col_name)
            .map_err(|_| DbError::Schema(format!("ORDER BY column '{}' not found", col_name)))?;
        let arr = merged.column(idx).clone();
        let asc = ob.options.asc.unwrap_or(true);
        sort_cols.push(SortColumn {
            values: arr,
            options: Some(SortOptions { descending: !asc, nulls_first: false }),
        });
    }

    let indices = lexsort_to_indices(&sort_cols, None)
        .map_err(|e| DbError::Arrow(e))?;
    let sorted = take_batch(&merged, &indices)?;
    Ok(vec![sorted])
}

/// 收集 ORDER BY 中引用的列名（用于扩展扫描列）。
fn collect_order_columns(order_by: &Option<sqlparser::ast::OrderBy>) -> Vec<String> {
    let mut cols = Vec::new();
    if let Some(ob) = order_by {
        if let OrderByKind::Expressions(exprs) = &ob.kind {
            for e in exprs {
                if let Expr::Identifier(id) = &e.expr {
                    cols.push(id.to_string());
                }
            }
        }
    }
    cols
}

/// 检测 SELECT 列表中是否包含聚合函数。
fn has_aggregate(projection: &[SelectItem]) -> bool {
    const AGG_FNS: &[&str] = &["count", "sum", "avg", "min", "max"];
    projection.iter().any(|item| {
        let expr = match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
            _ => return false,
        };
        match expr {
            Expr::Function(f) => AGG_FNS.contains(&f.name.to_string().to_lowercase().as_str()),
            _ => false,
        }
    })
}

/// 从 FROM 子句中提取表名。
fn extract_table_name(from: &[TableWithJoins]) -> Result<String, DbError> {
    if from.is_empty() {
        return Err(DbError::UnsupportedSql("SELECT requires a FROM clause.".into()));
    }
    match &from[0].relation {
        TableFactor::Table { name, .. } => Ok(name.to_string()),
        other => Err(DbError::UnsupportedSql(format!(
            "Unsupported table expression: {}", other
        ))),
    }
}

/// 从 SELECT 中提取投影列名。
async fn extract_projection(
    select: &Select,
    ctx: &DbContext,
    table_name: &str,
) -> Result<Vec<String>, DbError> {
    let mut columns = Vec::new();

    for item in &select.projection {
        match item {
            SelectItem::Wildcard(_) => {
                let ident = TableIdent::from_strs(["default", table_name])?;
                if !ctx.catalog().table_exists(&ident).await? {
                    return Err(DbError::TableNotFound(table_name.to_string()));
                }
                let table = ctx.catalog().load_table(&ident).await?;
                let schema = table.metadata().current_schema();
                for field in schema.as_struct().fields() {
                    columns.push(field.name.clone());
                }
            }
            SelectItem::UnnamedExpr(expr) => {
                columns.push(expr.to_string());
            }
            SelectItem::ExprWithAlias { expr: _, alias } => {
                columns.push(alias.to_string());
            }
            _ => return Err(DbError::UnsupportedSql(
                "Only simple column projections or * are supported.".into(),
            )),
        }
    }

    if columns.is_empty() {
        return Err(DbError::UnsupportedSql("No columns in projection.".into()));
    }

    Ok(columns)
}

/// 从查询中提取 LIMIT 值。
fn extract_limit(limit_clause: &Option<sqlparser::ast::LimitClause>) -> Option<usize> {
    match limit_clause {
        Some(sqlparser::ast::LimitClause::LimitOffset { limit, .. }) => match limit {
            Some(Expr::Value(vws)) => match &vws.value {
                Value::Number(s, _) => s.parse::<usize>().ok(),
                _ => None,
            },
            _ => None,
        },
        Some(sqlparser::ast::LimitClause::OffsetCommaLimit { limit, .. }) => match limit {
            Expr::Value(vws) => match &vws.value {
                Value::Number(s, _) => s.parse::<usize>().ok(),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// 检查 WHERE 条件是否可走索引（等值或范围），从 statistics-files 加载。
async fn find_usable_index(
    ctx: &DbContext,
    table_name: &str,
    where_clause: &Expr,
) -> Option<Vec<index_core::IndexEntry>> {
    // 检测等值: col = val
    if let Expr::BinaryOp { left, op, .. } = where_clause {
        if *op == BinaryOperator::Eq {
            let col_name = filter::extract_identifier_name(left);
            return load_index_entries(ctx, table_name, &col_name).await;
        }
    }
    // 检测 AND 范围: col > low AND col < high 或 col >= low AND col <= high
    if let Expr::BinaryOp { left, op: BinaryOperator::And, right } = where_clause {
        let (col, _lo, _hi) = extract_range(left, right)?;
        return load_index_entries(ctx, table_name, &col).await;
    }
    None
}

fn extract_range(left: &Expr, right: &Expr) -> Option<(String, i64, i64)> {
    // 简化：只处理 col > a AND col < b (整数)
    let (col_a, op_a, val_a) = parse_binary(left)?;
    let (col_b, op_b, val_b) = parse_binary(right)?;
    if col_a != col_b { return None; }
    let lo = if matches!(op_a, BinaryOperator::Gt | BinaryOperator::GtEq) { val_a } else { val_b };
    let hi = if matches!(op_b, BinaryOperator::Lt | BinaryOperator::LtEq) { val_b } else { val_a };
    Some((col_a, lo, hi))
}

fn parse_binary(expr: &Expr) -> Option<(String, &BinaryOperator, i64)> {
    if let Expr::BinaryOp { left, op, right } = expr {
        let col = filter::extract_identifier_name(left);
        if let Expr::Value(vws) = &**right {
            if let Value::Number(s, _) = &vws.value {
                if let Ok(v) = s.parse::<i64>() {
                    return Some((col, op, v));
                }
            }
        }
    }
    None
}

/// 从 statistics-files 加载索引条目（v6.0 读路径）。
///
/// 流程：加载表 → statistics() → 按 field_id 匹配 BTree 索引 →
/// 读 registry Puffin → 遍历 segments → 读 segment 文件 → 收集 IndexEntry。
async fn load_index_entries(ctx: &DbContext, table_name: &str, col_name: &str) -> Option<Vec<index_core::IndexEntry>> {
    let ident = TableIdent::from_strs(["default", table_name]).ok()?;
    let table = ctx.catalog().load_table(&ident).await.ok()?;
    let field_id = table.metadata().current_schema().field_by_name(col_name)?.id;
    // 查找此列对应的 BTree 索引名（按 field_id 匹配，不依赖 idx_{col} 命名约定）
    let idx_name = table.metadata().statistics_iter()
        .flat_map(|s| s.blob_metadata.iter())
        .filter(|b| {
            b.r#type == index_core::IndexType::meta_blob_type()
                && b.fields.contains(&field_id)
                && b.properties.get("index-type").map(|t| t == "BTREE").unwrap_or(false)
        })
        .filter_map(|b| b.properties.get("index-name").cloned())
        .next()?;
    let stats: Vec<_> = table.metadata().statistics_iter().cloned().collect();

    for stat in stats {
        // 检查 blob_metadata 中是否有此索引的 meta
        let has_meta = stat.blob_metadata.iter().any(|b| {
            b.r#type == index_core::IndexType::meta_blob_type()
                && b.properties.get("index-name").map(|n| n == &idx_name).unwrap_or(false)
        });
        if !has_meta { continue; }

        let reg_path = &stat.statistics_path;
        // 读注册表 → 获取 segments
        if let Ok(reg_entries) = index_core::storage::read_registry_file(reg_path) {
            for (_name, reg_entry) in &reg_entries {
                let mut all_entries = Vec::new();
                for seg in &reg_entry.segments {
                    if !seg.segment_file_path.is_empty() {
                        if let Ok(seg_entries) = index_core::storage::read_segment_entries(&seg.segment_file_path) {
                            all_entries.extend(seg_entries);
                        }
                    }
                }
                if !all_entries.is_empty() {
                    return Some(all_entries);
                }
            }
        }
    }
    None
}

/// 通过索引查找候选行，返回 Some(Vec) 如果有结果，None 如果索引不可用。
/// 对 batch 列表计算所有函数表达式列。
fn compute_function_columns(
    batches: Vec<RecordBatch>,
    projection: &[SelectItem],
) -> Result<Vec<RecordBatch>, DbError> {
    // 收集需要计算的函数列（用 if-let 避免 box pattern 问题）
    let mut func_items: Vec<(usize, &sqlparser::ast::Function, Option<String>)> = Vec::new();
    for item in projection {
        let func: &sqlparser::ast::Function;
        let alias: Option<String>;
        if let SelectItem::UnnamedExpr(expr) = item {
            if let Expr::Function(f) = expr { func = f; alias = None; }
            else { continue; }
        } else if let SelectItem::ExprWithAlias { expr, alias: a } = item {
            if let Expr::Function(f) = expr { func = f; alias = Some(a.to_string()); }
            else { continue; }
        } else { continue; }
        let name = func.name.to_string().to_uppercase();
        if name != "VEC_L2" && name != "VEC_COSINE" { continue; }
        func_items.push((0, func, alias));
    }

    if func_items.is_empty() { return Ok(batches); }

    batches.into_iter().map(|batch| {
        let schema = batch.schema();
        let mut all_cols: Vec<Arc<dyn Array>> = (0..batch.num_columns())
            .map(|i| batch.column(i).clone())
            .collect();
        let mut new_fields: Vec<arrow::datatypes::Field> = schema.fields().iter()
            .map(|f| f.as_ref().clone()).collect();

        for (_idx, func, alias) in &func_items {
            let name = func.name.to_string().to_uppercase();
            let col = eval_vector_func(func, &batch, &name)?;
            let col_name = alias.clone().unwrap_or_else(|| func.to_string());
            new_fields.push(arrow::datatypes::Field::new(&col_name, ArrowType::Float64, true));
            all_cols.push(Arc::new(Float64Array::from(col)));
        }

        let new_schema = Arc::new(Schema::new(new_fields));
        RecordBatch::try_new(new_schema, all_cols).map_err(|e| DbError::Arrow(e))
    }).collect()
}

fn eval_vector_func(
    func: &sqlparser::ast::Function,
    batch: &RecordBatch,
    fn_name: &str,
) -> Result<Vec<Option<f64>>, DbError> {
    use sqlparser::ast::Value;
    let args = match &func.args {
        FunctionArguments::List(list) => &list.args,
        _ => return Err(DbError::UnsupportedSql("Args expected".into())),
    };
    if args.len() != 2 { return Err(DbError::UnsupportedSql("2 args expected".into())); }

    let col_name = match &args[0] {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))) => id.to_string(),
        _ => return Err(DbError::UnsupportedSql("Column expected".into())),
    };

    let query_vec_str = match &args[1] {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(vws))) => match &vws.value {
            Value::SingleQuotedString(s) => s.clone(),
            _ => return Err(DbError::UnsupportedSql("String literal expected".into())),
        },
        _ => return Err(DbError::UnsupportedSql("Literal expected".into())),
    };
    let query_vec = vector::parse_vector(&query_vec_str).map_err(|e| DbError::Schema(e))?;

    let col_idx = batch.schema().index_of(&col_name)
        .map_err(|_| DbError::Schema(format!("Column '{}' not found", col_name)))?;
    let arr = batch.column(col_idx);
    let str_arr = arr.as_any().downcast_ref::<arrow::array::StringArray>()
        .ok_or_else(|| DbError::Schema("Vector column must be STRING".into()))?;

    let mut results = Vec::new();
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) {
            results.push(None);
        } else {
            let v = vector::parse_vector(str_arr.value(i)).map_err(|e| DbError::Schema(e))?;
            let dist = if fn_name == "VEC_L2" {
                vector::vec_l2(&v, &query_vec)
            } else {
                vector::vec_cosine(&v, &query_vec)
            };
            results.push(Some(dist));
        }
    }
    Ok(results)
}

/// 从 SelectItem 中提取函数参数的底层列名。
fn extract_func_column_args_from_item(item: &SelectItem) -> Vec<String> {
    match item {
        SelectItem::UnnamedExpr(Expr::Function(f))
        | SelectItem::ExprWithAlias { expr: Expr::Function(f), .. } => {
            extract_func_column_args(f)
        }
        _ => Vec::new(),
    }
}

/// 检查列名是否为计算列（函数别名）。
fn is_computed_column(col_name: &str, projection: &[SelectItem]) -> bool {
    projection.iter().any(|item| match item {
        SelectItem::ExprWithAlias { alias, .. } => alias.to_string() == col_name,
        SelectItem::UnnamedExpr(Expr::Function(f)) => {
            let name = f.name.to_string().to_uppercase();
            let col = extract_func_column_args(f).first().cloned().unwrap_or_default();
            format!("{}({})", name, col) == col_name
        }
        _ => false,
    })
}

/// 检测 ORDER BY 中 VEC_L2(col, vec) 是否有 IVF 索引可用（v6.0 读路径）。
///
/// 流程：加载表 → statistics() → 找到 IVF 索引的 registry →
/// 读 segment 文件 → 提取候选文件列表。
async fn detect_and_use_ivf(
    ctx: &DbContext, order_by: &Option<sqlparser::ast::OrderBy>, table_name: &str,
) -> Option<Vec<String>> {
    let ob = order_by.as_ref()?;
    let exprs = match &ob.kind { OrderByKind::Expressions(e) => e, _ => return None };
    for expr in exprs {
        if let Expr::Function(func) = &expr.expr {
            let name = func.name.to_string().to_uppercase();
            if name == "VEC_L2" || name == "VEC_COSINE" {
                if let FunctionArguments::List(list) = &func.args {
                    if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id)))) = list.args.first() {
                        let col = id.to_string();
                        // v6.0: 按 field_id 查找 IVF 索引（不依赖 idx_{col} 命名约定）
                        let ident = TableIdent::from_strs(["default", table_name]).ok()?;
                        let table = ctx.catalog().load_table(&ident).await.ok()?;
                        let field_id = table.metadata().current_schema().field_by_name(&col)?.id;
                        let idx_name = table.metadata().statistics_iter()
                            .flat_map(|s| s.blob_metadata.iter())
                            .filter(|b| {
                                b.r#type == index_core::IndexType::meta_blob_type()
                                    && b.fields.contains(&field_id)
                                    && b.properties.get("index-type").map(|t| t == "IVF").unwrap_or(false)
                            })
                            .filter_map(|b| b.properties.get("index-name").cloned())
                            .next()?;
                        let stats: Vec<_> = table.metadata().statistics_iter().cloned().collect();
                        for stat in stats {
                            let has_meta = stat.blob_metadata.iter().any(|b| {
                                b.r#type == index_core::IndexType::meta_blob_type()
                                    && b.properties.get("index-name").map(|n| n == &idx_name).unwrap_or(false)
                            });
                            if !has_meta { continue; }
                            if let Ok(reg_entries) = index_core::storage::read_registry_file(&stat.statistics_path) {
                                for (_name, entry) in &reg_entries {
                                    let mut files = std::collections::HashSet::new();
                                    for seg in &entry.segments {
                                        if let Ok(seg_entries) = index_core::storage::read_segment_entries(&seg.segment_file_path) {
                                            for e in &seg_entries {
                                                if !e.file_path.is_empty() {
                                                    files.insert(e.file_path.clone());
                                                }
                                            }
                                        }
                                    }
                                    if !files.is_empty() {
                                        return Some(files.into_iter().collect());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    None
}

/// 从函数参数中提取列名（供扫描用）。
fn extract_func_column_args(func: &sqlparser::ast::Function) -> Vec<String> {
    let mut cols = Vec::new();
    if let FunctionArguments::List(list) = &func.args {
        for arg in &list.args {
            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))) = arg {
                cols.push(id.to_string());
            }
        }
    }
    cols
}

/// 对 RecordBatch 按索引重排。
fn take_batch(
    batch: &RecordBatch,
    indices: &arrow::array::UInt32Array,
) -> Result<RecordBatch, DbError> {
    use std::sync::Arc;
    let mut cols: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
    for i in 0..batch.num_columns() {
        cols.push(
            arrow::compute::take(batch.column(i), indices, None)
                .map_err(|e| DbError::Arrow(e))?,
        );
    }
    RecordBatch::try_new(batch.schema(), cols).map_err(|e| DbError::Arrow(e))
}

/// DISTINCT 去重：合并所有 batch，按全部列排序，相邻相同行去重。
fn apply_distinct(batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, DbError> {
    if batches.is_empty() { return Ok(batches); }
    let schema = batches[0].schema();
    let merged = concat_batches(&schema, batches.iter())
        .map_err(|e| DbError::Arrow(e))?;
    if merged.num_rows() <= 1 { return Ok(vec![merged]); }

    // 按所有列排序
    let n = merged.num_columns();
    let mut sort_cols: Vec<SortColumn> = Vec::new();
    for i in 0..n {
        sort_cols.push(SortColumn {
            values: merged.column(i).clone(),
            options: Some(SortOptions { descending: false, nulls_first: true }),
        });
    }
    let indices = lexsort_to_indices(&sort_cols, None).map_err(|e| DbError::Arrow(e))?;
    let sorted = take_batch(&merged, &indices)?;

    // 相邻去重
    use arrow::array::BooleanBuilder;
    let rows = sorted.num_rows();
    let mut keep = BooleanBuilder::with_capacity(rows);
    keep.append_value(true); // 第一行保留
    for r in 1..rows {
        let is_dup = (0..n).all(|c| array_eq_at(sorted.column(c).as_ref(), r, r - 1));
        keep.append_value(!is_dup);
    }
    let mask = keep.finish();
    let filtered = arrow::compute::filter_record_batch(&sorted, &mask)
        .map_err(|e| DbError::Arrow(e))?;
    Ok(vec![filtered])
}

fn array_eq_at(arr: &dyn Array, a: usize, b: usize) -> bool {
    use arrow::datatypes::DataType as ArrowType;
    if arr.is_null(a) && arr.is_null(b) { return true; }
    if arr.is_null(a) || arr.is_null(b) { return false; }
    match arr.data_type() {
        ArrowType::Int32 => arr.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap().value(a) == arr.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap().value(b),
        ArrowType::Int64 => arr.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(a) == arr.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(b),
        ArrowType::Float64 => (arr.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap().value(a) - arr.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap().value(b)).abs() < f64::EPSILON,
        ArrowType::Utf8 => arr.as_any().downcast_ref::<arrow::array::StringArray>().unwrap().value(a) == arr.as_any().downcast_ref::<arrow::array::StringArray>().unwrap().value(b),
        ArrowType::Boolean => arr.as_any().downcast_ref::<arrow::array::BooleanArray>().unwrap().value(a) == arr.as_any().downcast_ref::<arrow::array::BooleanArray>().unwrap().value(b),
        _ => false,
    }
}
