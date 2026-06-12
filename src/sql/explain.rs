//! EXPLAIN 执行计划展示 + 表/列存在性校验。
//!
//! 解析查询语句，不执行，输出将执行的操作步骤，并检查
//! 引用的表和列是否存在（不存在的标注 ⚠）。

use iceberg::{Catalog, TableIdent};
use sqlparser::ast::{
    BinaryOperator, Expr, GroupByExpr, OrderByKind, SelectItem, SetExpr, Statement, TableFactor,
    TableWithJoins,
};

use crate::core::db::DbContext;
use crate::error::DbError;
use crate::sql::QueryResult;

/// 生成查询执行计划文本。
pub async fn explain(ctx: &DbContext, stmt: &Statement) -> Result<QueryResult, DbError> {
    let mut plan = String::from("Query Plan:\n");

    match stmt {
        Statement::Query(query) => {
            plan.push_str(&format!("├── Type: SELECT\n"));
            let select = match &*query.body {
                SetExpr::Select(s) => s,
                _ => return Err(DbError::UnsupportedSql("Unsupported query type".into())),
            };

            if select.from.is_empty() {
                plan.push_str("└── Expr Eval (no table)\n");
                return Ok(QueryResult::Selected(plan));
            }

            let table_name = extract_table_name(&select.from);
            plan.push_str(&format!("├── Table: {}\n", table_name));

            // ── 存在性校验 ──
            check_existence(ctx, &table_name, &select.projection, &mut plan).await;

            // ── 投影列（SELECT * 展开为具体字段名） ──
            let cols = describe_projection(&select.projection, Some(&table_name), ctx).await;
            plan.push_str(&format!("├── Columns: {}\n", cols));

            // ── 访问方法：索引扫描 or 全表扫描（与 reader.rs 保持一致） ──
            let access = decide_access_method(ctx, &table_name, select, &query.order_by).await;
            match &access {
                AccessMethod::IndexScan { name, idx_type, condition } => {
                    // 检查索引覆盖是否陈旧
                    let freshness = check_index_freshness(ctx, &table_name, name).await;
                    if freshness.total > 0 && freshness.covered < freshness.total {
                        plan.push_str(&format!("├── Access: Index Scan (stale)\n"));
                        plan.push_str(&format!("│   └── Index: {} ({})\n", name, idx_type));
                        plan.push_str(&format!("│   └── Condition: {}\n", condition));
                        plan.push_str(&format!("│   └── Coverage: {}/{} data files ({} uncovered)\n",
                            freshness.covered, freshness.total, freshness.total - freshness.covered));
                    } else {
                        plan.push_str(&format!("├── Access: Index Scan\n"));
                        plan.push_str(&format!("│   └── Index: {} ({})\n", name, idx_type));
                        plan.push_str(&format!("│   └── Condition: {}\n", condition));
                    }
                }
                AccessMethod::IvfScan { name, similarity } => {
                    let freshness = check_index_freshness(ctx, &table_name, name).await;
                    if freshness.total > 0 && freshness.covered < freshness.total {
                        plan.push_str(&format!("├── Access: Index Scan (stale)\n"));
                        plan.push_str(&format!("│   └── Index: {} (IVF)\n", name));
                        plan.push_str(&format!("│   └── Similarity: {}\n", similarity));
                        plan.push_str(&format!("│   └── Coverage: {}/{} data files ({} uncovered)\n",
                            freshness.covered, freshness.total, freshness.total - freshness.covered));
                    } else {
                        plan.push_str(&format!("├── Access: Index Scan\n"));
                        plan.push_str(&format!("│   └── Index: {} (IVF)\n", name));
                        plan.push_str(&format!("│   └── Similarity: {}\n", similarity));
                    }
                }
                AccessMethod::FullScan { reason } => {
                    plan.push_str(&format!("├── Access: Full Table Scan\n"));
                    plan.push_str(&format!("│   └── Reason: {}\n", reason));
                }
            }

            if let Some(ref w) = select.selection {
                plan.push_str(&format!("├── Filter: {}\n", w));
            }

            if let GroupByExpr::Expressions(exprs, _) = &select.group_by {
                if !exprs.is_empty() {
                    let g: Vec<String> = exprs.iter().map(|e| e.to_string()).collect();
                    plan.push_str(&format!("├── Group By: {}\n", g.join(", ")));
                }
            }

            if has_aggregate(&select.projection) {
                plan.push_str("├── Aggregate: COUNT/SUM/AVG/MIN/MAX\n");
            }

            if select.distinct.is_some() {
                plan.push_str("├── Distinct: true\n");
            }

            if let Some(ref ob) = query.order_by {
                let desc = match &ob.kind {
                    OrderByKind::Expressions(exprs) => exprs.iter()
                        .map(|e| {
                            let asc = e.options.asc.unwrap_or(true);
                            format!("{} {}", e.expr, if asc { "ASC" } else { "DESC" })
                        })
                        .collect::<Vec<_>>()
                        .join(", "),
                    _ => "ALL".into(),
                };
                plan.push_str(&format!("├── Sort: {}\n", desc));
            }

            if query.limit_clause.is_some() {
                plan.push_str("├── Limit: true\n");
            }
        }
        Statement::Insert(insert) => {
            let table = insert.table.to_string();
            plan.push_str(&format!("├── Type: INSERT\n"));
            plan.push_str(&format!("├── Target: {}\n", table));
            check_existence(ctx, &table, &[], &mut plan).await;
            let source = match &insert.source {
                Some(q) => match &*q.body {
                    SetExpr::Values(v) => format!("VALUES ({} rows)", v.rows.len()),
                    _ => "SELECT subquery".into(),
                },
                None => "?".into(),
            };
            plan.push_str(&format!("├── Source: {}\n", source));
            plan.push_str("└── Strategy: Copy-on-Write\n");
        }
        Statement::Delete(delete) => {
            use sqlparser::ast::FromTable;
            let table = match &delete.from {
                FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => {
                    t.first().map(|t| t.to_string()).unwrap_or_default()
                }
            };
            plan.push_str(&format!("├── Type: DELETE\n"));
            plan.push_str(&format!("├── Table: {}\n", table));
            check_existence(ctx, &table, &[], &mut plan).await;
            if let Some(ref w) = delete.selection {
                plan.push_str(&format!("├── Filter: {}\n", w));
            } else {
                plan.push_str("├── Filter: (none — deletes ALL rows)\n");
            }
            plan.push_str("└── Strategy: Full table rewrite (CoW)\n");
        }
        Statement::Update(update) => {
            plan.push_str(&format!("├── Type: UPDATE\n"));
            let table = update.table.to_string();
            plan.push_str(&format!("├── Table: {}\n", table));
            check_existence(ctx, &table, &[], &mut plan).await;
            let sets: Vec<String> = update.assignments.iter()
                .map(|a| a.to_string()).collect();
            plan.push_str(&format!("├── Set: {}\n", sets.join(", ")));
            if let Some(ref w) = update.selection {
                plan.push_str(&format!("├── Filter: {}\n", w));
            }
            plan.push_str("└── Strategy: Full table rewrite (CoW)\n");
        }
        _ => return Err(DbError::UnsupportedSql(
            "EXPLAIN only supports SELECT, INSERT, DELETE, UPDATE".into(),
        )),
    }

    Ok(QueryResult::Selected(plan))
}

/// 访问方法——EXPLAIN 推断实际执行时使用的扫描策略。
enum AccessMethod {
    /// 通过 BTree 索引等值/范围查找
    IndexScan { name: String, idx_type: String, condition: String },
    /// 通过 IVF 向量索引近似检索
    IvfScan { name: String, similarity: String },
    /// 全表扫描
    FullScan { reason: String },
}

/// 判断 SELECT 查询将使用的访问方法（与 reader.rs 的 find_usable_index / detect_and_use_ivf 保持一致）。
async fn decide_access_method(
    ctx: &DbContext,
    table_name: &str,
    select: &sqlparser::ast::Select,
    order_by: &Option<sqlparser::ast::OrderBy>,
) -> AccessMethod {
    // 1. IVF 向量索引优先（ORDER BY VEC_L2(col, vec)）
    if let Some(ivf) = check_ivf_access(ctx, table_name, order_by).await {
        return ivf;
    }

    // 2. BTree 索引（WHERE col = val 或 col BETWEEN a AND b）
    if let Some(ref where_clause) = select.selection {
        if let Some(idx) = check_btree_access(ctx, table_name, where_clause).await {
            return idx;
        }
    }

    // 3. 默认全表扫描
    let reason = if select.selection.is_some() {
        "no matching index for filter condition".into()
    } else {
        "no WHERE clause to leverage index".into()
    };
    AccessMethod::FullScan { reason }
}

/// 检查 ORDER BY 中是否有 VEC_L2(col, vec) / VEC_COSINE(col, vec) 且存在 IVF 索引。
async fn check_ivf_access(
    ctx: &DbContext,
    table_name: &str,
    order_by: &Option<sqlparser::ast::OrderBy>,
) -> Option<AccessMethod> {
    use sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
    let ob = order_by.as_ref()?;
    let exprs = match &ob.kind { OrderByKind::Expressions(e) => e, _ => return None };
    for expr in exprs {
        if let Expr::Function(func) = &expr.expr {
            let name = func.name.to_string().to_uppercase();
            if name != "VEC_L2" && name != "VEC_COSINE" { continue; }
            if let FunctionArguments::List(list) = &func.args {
                if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id)))) = list.args.first() {
                    let col = id.to_string();
                    if let Some((idx_name, _)) = find_index_for_column(ctx, table_name, &col, "IVF").await {
                        let query_vec = list.args.get(1)
                            .map(|a| a.to_string()).unwrap_or_else(|| "?".into());
                        return Some(AccessMethod::IvfScan {
                            name: idx_name,
                            similarity: format!("{}({}, {})", name, col, query_vec),
                        });
                    }
                }
            }
        }
    }
    None
}

/// 检查 WHERE 条件是否匹配 BTree 索引（等值或 AND 范围）。
/// 通过 field_id 匹配，不依赖索引命名约定。
async fn check_btree_access(
    ctx: &DbContext,
    table_name: &str,
    where_clause: &Expr,
) -> Option<AccessMethod> {
    use crate::core::filter;

    // 等值: col = val
    if let Expr::BinaryOp { left, op, .. } = where_clause {
        if *op == BinaryOperator::Eq {
            let col_name = filter::extract_identifier_name(left);
            if let Some((idx_name, _idx_type)) = find_index_for_column(ctx, table_name, &col_name, "BTREE").await {
                return Some(AccessMethod::IndexScan {
                    name: idx_name,
                    idx_type: "BTREE".into(),
                    condition: format!("{} = ?", col_name),
                });
            }
        }
    }

    // AND 范围: col > a AND col < b (或 >=/<=)
    if let Expr::BinaryOp { left, op: BinaryOperator::And, right } = where_clause {
        let col_a = extract_col_from_binary(left);
        let col_b = extract_col_from_binary(right);
        if col_a == col_b && !col_a.is_empty() {
            if let Some((idx_name, _idx_type)) = find_index_for_column(ctx, table_name, &col_a, "BTREE").await {
                return Some(AccessMethod::IndexScan {
                    name: idx_name,
                    idx_type: "BTREE".into(),
                    condition: format!("{} BETWEEN ? AND ?", col_a),
                });
            }
        }
    }

    None
}

/// 索引覆盖新鲜度。
struct IndexFreshness {
    total: usize,
    covered: usize,
}

/// 检查索引覆盖是否陈旧：比对当前数据文件与索引 coverage_files。
async fn check_index_freshness(ctx: &DbContext, table_name: &str, idx_name: &str) -> IndexFreshness {
    let ident = match TableIdent::from_strs(["default", table_name]) { Ok(i) => i, Err(_) => return IndexFreshness { total: 0, covered: 0 } };
    let table = match ctx.catalog().load_table(&ident).await { Ok(t) => t, Err(_) => return IndexFreshness { total: 0, covered: 0 } };
    let total = crate::sql::index_cmd::count_current_data_files(&table).await.unwrap_or(0) as usize;
    let index_dir = format!("{}/default/{}/indices", ctx.warehouse_abs_path, table_name);
    let covered = crate::sql::index_cmd::count_covered_files(&index_dir, idx_name);
    IndexFreshness { total, covered }
}

/// 通过列名和索引类型查找匹配的索引（按 field_id 匹配，不依赖命名约定）。
/// 返回 (索引名, 索引类型)。
async fn find_index_for_column(
    ctx: &DbContext, table_name: &str, col_name: &str, idx_type: &str,
) -> Option<(String, String)> {
    let ident = TableIdent::from_strs(["default", table_name]).ok()?;
    let table = ctx.catalog().load_table(&ident).await.ok()?;
    let field_id = table.metadata().current_schema().field_by_name(col_name)?.id;
    for stat in table.metadata().statistics_iter() {
        for blob in &stat.blob_metadata {
            if blob.r#type == index_core::IndexType::meta_blob_type()
                && blob.fields.contains(&field_id)
            {
                let typ = blob.properties.get("index-type").cloned().unwrap_or_default();
                if typ == idx_type {
                    let name = blob.properties.get("index-name").cloned().unwrap_or_default();
                    if !name.is_empty() {
                        return Some((name, typ));
                    }
                }
            }
        }
    }
    None
}

/// 检查表和列是否存在，不存在则追加 ⚠ 警告到 plan。
async fn check_existence(
    ctx: &DbContext,
    table_name: &str,
    projection: &[SelectItem],
    plan: &mut String,
) {
    let ident = match TableIdent::from_strs(["default", table_name]) {
        Ok(id) => id,
        Err(_) => return,
    };
    match ctx.catalog().table_exists(&ident).await {
        Ok(true) => {
            // 检查列
            if projection.is_empty() || is_wildcard(projection) {
                return; // SELECT * — 不检查具体列
            }
            if let Ok(table) = ctx.catalog().load_table(&ident).await {
                'cols: for item in projection {
                    let col_name = match item {
                        SelectItem::UnnamedExpr(Expr::Identifier(id)) => id.to_string(),
                        _ => continue,
                    };
                    if table.metadata().current_schema()
                        .field_by_name(&col_name).is_none()
                    {
                        plan.push_str(&format!(
                            "├── ⚠ Column '{}' does not exist\n", col_name
                        ));
                        break 'cols; // 只报告第一个缺失列
                    }
                }
            }
        }
        Ok(false) => {
            plan.push_str("├── ⚠ Table does not exist\n");
        }
        Err(_) => {}
    }
}

fn extract_table_name(from: &[TableWithJoins]) -> String {
    match &from[0].relation {
        TableFactor::Table { name, .. } => name.to_string(),
        _ => "?".into(),
    }
}

fn is_wildcard(projection: &[SelectItem]) -> bool {
    projection.iter().any(|item| matches!(item, SelectItem::Wildcard(_)))
}

async fn describe_projection(
    items: &[SelectItem],
    table_name: Option<&str>,
    ctx: &DbContext,
) -> String {
    if is_wildcard(items) {
        // 展开 SELECT * 为具体字段名
        if let Some(tn) = table_name {
            if let Ok(ident) = TableIdent::from_strs(["default", tn]) {
                if let Ok(table) = ctx.catalog().load_table(&ident).await {
                    return table.metadata().current_schema()
                        .as_struct().fields().iter()
                        .map(|f| f.name.clone())
                        .collect::<Vec<_>>()
                        .join(", ");
                }
            }
        }
        return "*".into();
    }
    items.iter()
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn has_aggregate(projection: &[SelectItem]) -> bool {
    projection.iter().any(|item| {
        let expr = match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
            _ => return false,
        };
        matches!(expr, Expr::Function(_))
    })
}

/// 从 BinaryOp 表达式中提取列名（供 has_aggregate 后的旧代码和 check_btree_access 使用）。
fn extract_col_from_binary(expr: &Expr) -> String {
    if let Expr::BinaryOp { left, .. } = expr {
        crate::core::filter::extract_identifier_name(left)
    } else {
        String::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    use iceberg::{Catalog, NamespaceIdent, TableCreation};
    use std::collections::HashMap;

    fn explain_sql(sql: &str) -> String {
        let stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build().unwrap();
        rt.block_on(async {
            let ctx = test_context().await;
            match explain(&ctx, &stmts[0]).await {
                Ok(QueryResult::Selected(s)) => s,
                _ => panic!("not selected"),
            }
        })
    }

    async fn test_context() -> DbContext {
        let tmp = std::env::temp_dir().join("ice_explain_test");
        let _ = std::fs::remove_dir_all(&tmp);
        let ctx = DbContext::new(&tmp.to_string_lossy()).await.unwrap();
        // 创建 users 表供测试
        let ns = NamespaceIdent::from_strs(["default"]).unwrap();
        if !ctx.catalog().namespace_exists(&ns).await.unwrap() {
            ctx.catalog().create_namespace(&ns, HashMap::new()).await.unwrap();
        }
        let ident = TableIdent::from_strs(["default", "users"]).unwrap();
        if !ctx.catalog().table_exists(&ident).await.unwrap() {
            use iceberg::spec::{NestedField, PrimitiveType, Type, Schema};
            use std::sync::Arc;
            let schema = Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int))),
                    Arc::new(NestedField::required(2, "name", Type::Primitive(PrimitiveType::String))),
                    Arc::new(NestedField::required(3, "age", Type::Primitive(PrimitiveType::Int))),
                ])
                .build().unwrap();
            let creation = TableCreation {
                name: "users".into(), location: None, schema,
                partition_spec: None, sort_order: None,
                properties: HashMap::new(),
                format_version: iceberg::spec::FormatVersion::V3,
            };
            ctx.catalog().create_table(&ns, creation).await.unwrap();
        }
        ctx
    }

    #[test]
    fn test_explain_select() {
        let plan = explain_sql("SELECT * FROM users WHERE age > 20");
        assert!(plan.contains("SELECT"));
        assert!(plan.contains("users"));
        assert!(plan.contains("age > 20"));
    }

    #[test]
    fn test_explain_table_not_found() {
        let plan = explain_sql("SELECT * FROM nonexistent");
        assert!(plan.contains("does not exist"));
    }

    #[test]
    fn test_explain_column_not_found() {
        let plan = explain_sql("SELECT bad_column FROM users");
        assert!(plan.contains("does not exist"));
    }

    #[test]
    fn test_explain_insert() {
        let plan = explain_sql("INSERT INTO users VALUES (1)");
        assert!(plan.contains("INSERT"));
        assert!(plan.contains("users"));
    }

    #[test]
    fn test_explain_delete() {
        let plan = explain_sql("DELETE FROM users WHERE x = 1");
        assert!(plan.contains("DELETE"));
        assert!(plan.contains("x = 1"));
    }

    #[test]
    fn test_explain_update() {
        let plan = explain_sql("UPDATE users SET a = 1 WHERE b = 2");
        assert!(plan.contains("UPDATE"));
        assert!(plan.contains("a = 1"));
    }
}
