//! SQL 解析与语句分发。
//!
//! 使用 [sqlparser](https://crates.io/crates/sqlparser) 的 `GenericDialect`
//! 将用户输入解析为 AST 节点，然后分发到对应的执行模块：
//!
//! - `CREATE TABLE` → [`ddl::execute_create`]
//! - `DROP TABLE` → [`ddl::execute_drop`]
//! - `DELETE` → [`dml::execute_delete`]
//! - `UPDATE` → [`dml::execute_update`]
//! - `INSERT` → [`writer::execute_insert`]
//! - `SELECT` → [`reader::execute_select`]

use sqlparser::ast::Statement;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::core::db::DbContext;
use crate::error::DbError;
use std::fmt;

/// SQL 执行结果。
pub enum QueryResult {
    /// CREATE TABLE — 表名
    Created(String),
    /// INSERT — 写入行数
    Inserted(usize),
    /// SELECT — 格式化后的输出
    Selected(String),
    /// 通用消息
    Message(String),
}

impl fmt::Display for QueryResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryResult::Created(name) => write!(f, "Table '{}' created.", name),
            QueryResult::Inserted(n) => write!(f, "{} row(s) inserted.", n),
            QueryResult::Selected(s) => write!(f, "{}", s),
            QueryResult::Message(msg) => write!(f, "{}", msg),
        }
    }
}

/// 解析 SQL 字符串并在数据库上下文中执行。
pub async fn execute(
    ctx: &DbContext,
    sql: &str,
) -> Result<QueryResult, DbError> {
    // 特殊语法（sqlparser 不原生支持）
    let upper = sql.trim().to_uppercase();
    if upper.starts_with("SHOW CREATE TABLE ") {
        let table_name = sql.trim()[18..].trim().trim_matches(';').trim();
        return crate::sql::ddl::show_create_table(ctx, table_name).await;
    }
    if upper.starts_with("BUILD INDEX ") {
        return crate::sql::index_cmd::build_index(ctx, sql).await;
    }
    if upper.starts_with("REBUILD INDEX ") {
        return crate::sql::index_cmd::rebuild_index(ctx, sql).await;
    }
    if upper.starts_with("VACUUM INDEX ") {
        return crate::sql::index_cmd::vacuum_index(ctx, sql).await;
    }
    if upper.starts_with("SET ") {
        return handle_set(ctx, sql);
    }

    // CSV 导出：SELECT ... INTO 'file.csv'
    let (csv_file, clean_sql) = extract_csv_export(sql);

    let dialect = GenericDialect {};
    let statements = Parser::parse_sql(&dialect, &clean_sql)?;

    if statements.is_empty() {
        return Ok(QueryResult::Message("Empty statement.".into()));
    }

    let mut results: Vec<QueryResult> = Vec::new();
    for stmt in statements {
        let result = match stmt {
            Statement::CreateTable(create_table) => {
                crate::sql::ddl::execute_create(ctx, create_table).await?
            }
            Statement::Drop {
                names,
                object_type,
                ..
            } => {
                if object_type == sqlparser::ast::ObjectType::Index {
                    crate::sql::index_cmd::drop_index(ctx, names).await?
                } else {
                    crate::sql::ddl::execute_drop(ctx, names, object_type).await?
                }
            }
            Statement::Insert(insert) => {
                crate::sql::writer::execute_insert(ctx, insert).await?
            }
            Statement::CreateIndex(create_index) => {
                let idx_type = if sql.trim().to_uppercase().contains("USING IVF") {
                    "IVF" } else { "" };
                crate::sql::index_cmd::create_index(ctx, create_index, idx_type).await?
            }
            Statement::AlterTable(alter) => {
                crate::sql::ddl::execute_alter(ctx, alter).await?
            }
            Statement::Truncate(truncate) => {
                crate::sql::ddl::execute_truncate(ctx, truncate).await?
            }
            Statement::Delete(delete) => {
                crate::sql::dml::execute_delete(ctx, delete).await?
            }
            Statement::Update(update) => {
                crate::sql::dml::execute_update(ctx, update).await?
            }
            Statement::Explain { statement, .. } => {
                crate::sql::explain::explain(ctx, &statement).await?
            }
            Statement::Query(query) => {
                // 无 FROM → 表达式求值
                let result = if is_expr_select(&query) {
                    crate::sql::expr::execute_expr_select(&query)
                } else {
                    crate::sql::reader::execute_select(ctx, *query).await
                }?;
                // CSV 导出
                if let Some(ref file) = csv_file {
                    if let QueryResult::Selected(ref text) = result {
                        crate::sql::writer::export_csv(text, file)?;
                        return Ok(QueryResult::Message(format!("Exported to {}", file)));
                    }
                }
                result
            }
            other => {
                return Err(DbError::UnsupportedSql(format!(
                    "Statement type not yet supported: {}",
                    other
                )));
            }
        };
        results.push(result);
    }

    join_results(results)
}

/// 合并多条语句的结果。跳过空消息，其余用换行分隔。
fn join_results(results: Vec<QueryResult>) -> Result<QueryResult, DbError> {
    if results.is_empty() {
        return Ok(QueryResult::Message("OK".into()));
    }
    if results.len() == 1 {
        return Ok(results.into_iter().next().unwrap());
    }
    let parts: Vec<String> = results.iter()
        .map(|r| r.to_string())
        .filter(|s| !s.is_empty())
        .collect();
    Ok(QueryResult::Selected(parts.join("\n\n")))
}

/// 检查 SELECT 查询是否不包含 FROM 子句（纯表达式求值）。
fn is_expr_select(query: &sqlparser::ast::Query) -> bool {
    match &*query.body {
        sqlparser::ast::SetExpr::Select(select) => select.from.is_empty(),
        _ => false,
    }
}

/// SET 命令处理。
fn handle_set(ctx: &DbContext, sql: &str) -> Result<QueryResult, DbError> {
    let upper = sql.trim().to_uppercase();
    // SET debug = ON|OFF
    if upper.starts_with("SET DEBUG") {
        let on = upper.contains("ON") && !upper.contains("OFF");
        let ctx_mut = ctx as *const DbContext as *mut DbContext;
        unsafe { (*ctx_mut).debug = on; }
        let status = if on { "ON" } else { "OFF" };
        return Ok(QueryResult::Message(format!("debug = {}", status)));
    }
    Err(DbError::UnsupportedSql(format!(
        "Unknown SET option. Use: SET debug = ON | OFF"
    )))
}

/// 从 SQL 末尾提取 `INTO 'file.csv'` 子句。
/// 返回 (CSV 文件路径, 清理后的 SQL)。
fn extract_csv_export(sql: &str) -> (Option<String>, String) {
    // 匹配 " INTO 'file.csv'" 或 " INTO OUTFILE 'file.csv'"（不区分大小写）
    let re = regex::Regex::new(r"(?i)\s+INTO\s+(OUTFILE\s+)?'([^']+)'\s*;?\s*$").unwrap();
    if let Some(caps) = re.captures(sql.trim()) {
        let file = caps[2].to_string();
        let clean = re.replace(sql.trim(), ";").to_string();
        return (Some(file), clean);
    }
    (None, sql.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_csv_into() {
        let (file, clean) = extract_csv_export("SELECT * FROM t INTO 'out.csv'");
        assert_eq!(file, Some("out.csv".into()));
        assert_eq!(clean, "SELECT * FROM t;");
    }

    #[test]
    fn test_extract_csv_into_outfile() {
        let (file, _clean) = extract_csv_export("SELECT * FROM t INTO OUTFILE 'out.csv'");
        assert_eq!(file, Some("out.csv".into()));
    }

    #[test]
    fn test_extract_csv_no_into() {
        let (file, _) = extract_csv_export("SELECT * FROM t");
        assert_eq!(file, None);
    }

    #[test]
    fn test_is_expr_select_true() {
        let stmts = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, "SELECT 1+1")
            .unwrap();
        if let Statement::Query(q) = &stmts[0] {
            assert!(is_expr_select(q));
        }
    }

    #[test]
    fn test_is_expr_select_false() {
        let stmts = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, "SELECT * FROM users")
            .unwrap();
        if let Statement::Query(q) = &stmts[0] {
            assert!(!is_expr_select(q));
        }
    }
}
