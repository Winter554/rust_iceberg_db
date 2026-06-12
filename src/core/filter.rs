//! WHERE 表达式求值引擎。
//!
//! 将 SQL WHERE AST 转换为 Arrow 布尔掩码数组，用于 SELECT 过滤和 DML 条件判断。

use std::sync::Arc;

use arrow::array::Array;
use arrow::compute;
use arrow::datatypes::DataType as ArrowType;
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{BinaryOperator, Expr, Value};

use crate::error::DbError;

/// 使用 WHERE 表达式过滤 RecordBatch。
/// 支持简单比较（列 op 字面量）和 AND 连接。
pub fn filter_batch(batch: &RecordBatch, expr: &Expr) -> Result<RecordBatch, DbError> {
    let mask = eval_expression(batch, expr)?;
    if mask.len() == 0 || mask.iter().all(|b| !b.unwrap_or(false)) {
        return Ok(batch.slice(0, 0));
    }
    let result = compute::filter_record_batch(batch, &mask)?;
    Ok(result)
}

/// 提取 WHERE 表达式中引用的所有列名。
pub fn extract_column_names(expr: &Expr) -> Vec<String> {
    let mut cols = Vec::new();
    match expr {
        Expr::Identifier(ident) => {
            cols.push(ident.to_string());
        }
        Expr::CompoundIdentifier(parts) => {
            cols.push(parts.iter().map(|i| i.to_string()).collect::<Vec<_>>().join("."));
        }
        Expr::BinaryOp { left, op: _, right } => {
            cols.extend(extract_column_names(left));
            cols.extend(extract_column_names(right));
        }
        Expr::UnaryOp { expr, .. } => {
            cols.extend(extract_column_names(expr));
        }
        Expr::Nested(expr) => {
            cols.extend(extract_column_names(expr));
        }
        Expr::InList { expr, list, .. } => {
            cols.extend(extract_column_names(expr));
            for item in list {
                cols.extend(extract_column_names(item));
            }
        }
        Expr::Like { expr, pattern, .. } => {
            cols.extend(extract_column_names(expr));
            cols.extend(extract_column_names(pattern));
        }
        _ => {}
    }
    cols
}

/// 从标识符表达式中提取列名。
pub fn extract_identifier_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(ident) => ident.to_string(),
        Expr::CompoundIdentifier(parts) => parts
            .iter()
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join("."),
        _ => expr.to_string(),
    }
}

/// 对 WHERE 表达式求值，生成布尔掩码数组。
fn eval_expression(
    batch: &RecordBatch,
    expr: &Expr,
) -> Result<arrow::array::BooleanArray, DbError> {
    match expr {
        Expr::BinaryOp { left, op, right } => {
            match op {
                BinaryOperator::And => {
                    let left_mask = eval_expression(batch, left)?;
                    let right_mask = eval_expression(batch, right)?;
                    return combine_masks(&left_mask, &right_mask, false);
                }
                BinaryOperator::Or => {
                    let left_mask = eval_expression(batch, left)?;
                    let right_mask = eval_expression(batch, right)?;
                    return combine_masks(&left_mask, &right_mask, true);
                }
                _ => {
                    let (_col_name, col_expr, literal_expr) = if is_column_ref(left) {
                        (left.to_string(), left, right)
                    } else if is_column_ref(right) {
                        (right.to_string(), right, left)
                    } else {
                        return Err(DbError::UnsupportedSql(format!(
                            "WHERE clause must compare a column to a literal: {}",
                            expr
                        )));
                    };

                    let col_name = extract_identifier_name(col_expr);
                    let col_idx = batch
                        .schema()
                        .index_of(&col_name)
                        .map_err(|_| {
                            DbError::Schema(format!("Column '{}' not found", col_name))
                        })?;

                    let array = batch.column(col_idx);
                    let literal_str = match &**literal_expr {
                        Expr::Value(vws) => match &vws.value {
                            Value::Number(s, _) | Value::SingleQuotedString(s) => s.clone(),
                            Value::Boolean(b) => b.to_string(),
                            Value::Null => "NULL".to_string(),
                            _ => {
                                return Err(DbError::UnsupportedSql(format!(
                                    "Unsupported literal: {}",
                                    literal_expr
                                )))
                            }
                        },
                        _ => {
                            return Err(DbError::UnsupportedSql(format!(
                                "Unsupported right-hand side: {}",
                                literal_expr
                            )))
                        }
                    };

                    compare_column(array, op, &literal_str, col_name, col_expr, right)
                }
            }
        }
        Expr::InList { expr, list, negated } => {
            if *negated {
                return Err(DbError::UnsupportedSql(
                    "NOT IN is not yet supported.".into(),
                ));
            }
            let col_expr = expr.as_ref();
            let col_name = extract_identifier_name(col_expr);
            let col_idx = batch
                .schema()
                .index_of(&col_name)
                .map_err(|_| DbError::Schema(format!("Column '{}' not found", col_name)))?;
            let array = batch.column(col_idx);

            // 对列表中的每个值构建等值比较，全部 OR 起来
            let mut result_mask: Option<arrow::array::BooleanArray> = None;
            for item in list {
                let literal_str = match item {
                    Expr::Value(vws) => match &vws.value {
                        Value::Number(s, _) | Value::SingleQuotedString(s) => s.clone(),
                        Value::Boolean(b) => b.to_string(),
                        _ => return Err(DbError::UnsupportedSql(format!(
                            "Unsupported IN value: {}", item
                        ))),
                    },
                    _ => return Err(DbError::UnsupportedSql(format!(
                        "Unsupported IN value: {}", item
                    ))),
                };
                let single_mask = eval_single_comparison(
                    array, &BinaryOperator::Eq, &literal_str,
                )?;

                match &result_mask {
                    None => result_mask = Some(single_mask),
                    Some(existing) => {
                        let combined = arrow::compute::or(existing, &single_mask)
                            .map_err(|e| DbError::Arrow(e))?;
                        let casted = arrow::compute::cast(&combined, &ArrowType::Boolean)?;
                        result_mask = Some(
                            casted.as_any()
                                .downcast_ref::<arrow::array::BooleanArray>()
                                .ok_or_else(|| DbError::Schema(
                                    "Failed to cast OR result".into()
                                ))?
                                .clone()
                        );
                    }
                }
            }
            result_mask.ok_or_else(|| DbError::Schema("Empty IN list".into()))
        }
        Expr::Like { expr, negated, pattern, .. } => {
            let col_name = extract_identifier_name(expr);
            let col_idx = batch.schema().index_of(&col_name)
                .map_err(|_| DbError::Schema(format!("Column '{}' not found", col_name)))?;
            let array = batch.column(col_idx);
            if array.data_type() != &ArrowType::Utf8 {
                return Err(DbError::UnsupportedSql("LIKE only supports string columns".into()));
            }
            let arr = array.as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
            let pattern_str = match pattern.as_ref() {
                Expr::Value(vws) => match &vws.value {
                    Value::SingleQuotedString(s) => s.clone(),
                    _ => return Err(DbError::UnsupportedSql("LIKE pattern must be a string".into())),
                },
                _ => return Err(DbError::UnsupportedSql("LIKE pattern must be a string".into())),
            };
            let regex = like_to_regex(&pattern_str);
            let re = regex::Regex::new(&regex).map_err(|e| DbError::Schema(format!("Invalid LIKE pattern: {}", e)))?;
            use arrow::array::BooleanBuilder;
            let mut builder = BooleanBuilder::with_capacity(arr.len());
            for i in 0..arr.len() {
                if arr.is_null(i) { builder.append_null(); }
                else { builder.append_value((!*negated) == re.is_match(arr.value(i))); }
            }
            Ok(builder.finish())
        }
        Expr::Nested(inner) => eval_expression(batch, inner),
        _ => Err(DbError::UnsupportedSql(format!(
            "Unsupported WHERE expression: {}",
            expr
        ))),
    }
}

/// 将两个布尔掩码用 AND 或 OR 组合。
fn combine_masks(
    left: &arrow::array::BooleanArray,
    right: &arrow::array::BooleanArray,
    use_or: bool,
) -> Result<arrow::array::BooleanArray, DbError> {
    let result = if use_or {
        arrow::compute::or(left, right)?
    } else {
        arrow::compute::and(left, right)?
    };
    let bool_array = arrow::compute::cast(&result, &ArrowType::Boolean)?;
    Ok(bool_array
        .as_any()
        .downcast_ref::<arrow::array::BooleanArray>()
        .ok_or_else(|| DbError::Schema("Failed to cast combined result to boolean".into()))?
        .clone())
}

/// 对单列执行二元比较，返回布尔掩码（供 OR/IN 等复合条件调用）。
fn eval_single_comparison(
    array: &Arc<dyn Array>,
    op: &BinaryOperator,
    literal_str: &str,
) -> Result<arrow::array::BooleanArray, DbError> {
    match array.data_type() {
        ArrowType::Int32 => {
            let arr = array.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap();
            let val: i32 = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "INT".into(), actual: literal_str.to_string(),
            })?;
            apply_int_op(arr, op, val, String::new())
        }
        ArrowType::Int64 => {
            let arr = array.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
            let val: i64 = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "BIGINT".into(), actual: literal_str.to_string(),
            })?;
            apply_int64_op(arr, op, val, String::new())
        }
        ArrowType::Utf8 => {
            let arr = array.as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
            apply_string_op(arr, op, literal_str, String::new())
        }
        ArrowType::Float64 => {
            let arr = array.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap();
            let val: f64 = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "DOUBLE".into(), actual: literal_str.to_string(),
            })?;
            apply_f64_op(arr, op, val, String::new())
        }
        ArrowType::Boolean => {
            let arr = array.as_any().downcast_ref::<arrow::array::BooleanArray>().unwrap();
            let val: bool = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "BOOLEAN".into(), actual: literal_str.to_string(),
            })?;
            apply_bool_op(arr, op, val, String::new())
        }
        other => Err(DbError::UnsupportedSql(format!(
            "Comparison on column type {:?} not yet supported", other
        ))),
    }
}

fn is_column_ref(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
}

fn compare_column(
    array: &Arc<dyn Array>,
    op: &BinaryOperator,
    literal_str: &str,
    col_name: String,
    _col_expr: &Expr,
    _literal_expr: &Expr,
) -> Result<arrow::array::BooleanArray, DbError> {
    match array.data_type() {
        ArrowType::Int32 => {
            let arr = array.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap();
            let val: i32 = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "INT".into(),
                actual: literal_str.to_string(),
            })?;
            apply_int_op(arr, op, val, col_name)
        }
        ArrowType::Int64 => {
            let arr = array.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
            let val: i64 = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "BIGINT".into(),
                actual: literal_str.to_string(),
            })?;
            apply_int64_op(arr, op, val, col_name)
        }
        ArrowType::Utf8 => {
            let arr = array.as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
            apply_string_op(arr, op, literal_str, col_name)
        }
        ArrowType::Float64 => {
            let arr = array.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap();
            let val: f64 = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "DOUBLE".into(),
                actual: literal_str.to_string(),
            })?;
            apply_f64_op(arr, op, val, col_name)
        }
        ArrowType::Boolean => {
            let arr = array.as_any().downcast_ref::<arrow::array::BooleanArray>().unwrap();
            let val: bool = literal_str.parse().map_err(|_| DbError::TypeMismatch {
                expected: "BOOLEAN".into(),
                actual: literal_str.to_string(),
            })?;
            apply_bool_op(arr, op, val, col_name)
        }
        other => Err(DbError::UnsupportedSql(format!(
            "WHERE filter on column type {:?} not yet supported",
            other
        ))),
    }
}

fn apply_int_op(
    arr: &arrow::array::Int32Array,
    op: &BinaryOperator,
    val: i32,
    col_name: String,
) -> Result<arrow::array::BooleanArray, DbError> {
    use arrow::array::BooleanBuilder;
    let mut builder = BooleanBuilder::with_capacity(arr.len());
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
        } else {
            let v = arr.value(i);
            let matches = match op {
                BinaryOperator::Eq => v == val,
                BinaryOperator::NotEq => v != val,
                BinaryOperator::Gt => v > val,
                BinaryOperator::GtEq => v >= val,
                BinaryOperator::Lt => v < val,
                BinaryOperator::LtEq => v <= val,
                _ => return Err(DbError::UnsupportedSql(format!(
                    "Unsupported operator '{}' for column '{}'", op, col_name
                ))),
            };
            builder.append_value(matches);
        }
    }
    Ok(builder.finish())
}

fn apply_int64_op(
    arr: &arrow::array::Int64Array,
    op: &BinaryOperator,
    val: i64,
    col_name: String,
) -> Result<arrow::array::BooleanArray, DbError> {
    use arrow::array::BooleanBuilder;
    let mut builder = BooleanBuilder::with_capacity(arr.len());
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
        } else {
            let v = arr.value(i);
            let matches = match op {
                BinaryOperator::Eq => v == val,
                BinaryOperator::NotEq => v != val,
                BinaryOperator::Gt => v > val,
                BinaryOperator::GtEq => v >= val,
                BinaryOperator::Lt => v < val,
                BinaryOperator::LtEq => v <= val,
                _ => return Err(DbError::UnsupportedSql(format!(
                    "Unsupported operator '{}' for column '{}'", op, col_name
                ))),
            };
            builder.append_value(matches);
        }
    }
    Ok(builder.finish())
}

fn apply_string_op(
    arr: &arrow::array::StringArray,
    op: &BinaryOperator,
    val: &str,
    col_name: String,
) -> Result<arrow::array::BooleanArray, DbError> {
    use arrow::array::BooleanBuilder;
    let mut builder = BooleanBuilder::with_capacity(arr.len());
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
        } else {
            let v = arr.value(i);
            let matches = match op {
                BinaryOperator::Eq => v == val,
                BinaryOperator::NotEq => v != val,
                _ => return Err(DbError::UnsupportedSql(format!(
                    "Unsupported operator '{}' for string column '{}'. Only = and != are supported for strings.",
                    op, col_name
                ))),
            };
            builder.append_value(matches);
        }
    }
    Ok(builder.finish())
}

fn apply_f64_op(
    arr: &arrow::array::Float64Array,
    op: &BinaryOperator,
    val: f64,
    col_name: String,
) -> Result<arrow::array::BooleanArray, DbError> {
    use arrow::array::BooleanBuilder;
    let mut builder = BooleanBuilder::with_capacity(arr.len());
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
        } else {
            let v = arr.value(i);
            let matches = match op {
                BinaryOperator::Eq => (v - val).abs() < f64::EPSILON,
                BinaryOperator::NotEq => (v - val).abs() >= f64::EPSILON,
                BinaryOperator::Gt => v > val,
                BinaryOperator::GtEq => v >= val,
                BinaryOperator::Lt => v < val,
                BinaryOperator::LtEq => v <= val,
                _ => return Err(DbError::UnsupportedSql(format!(
                    "Unsupported operator '{}' for column '{}'", op, col_name
                ))),
            };
            builder.append_value(matches);
        }
    }
    Ok(builder.finish())
}

fn apply_bool_op(
    arr: &arrow::array::BooleanArray,
    op: &BinaryOperator,
    val: bool,
    col_name: String,
) -> Result<arrow::array::BooleanArray, DbError> {
    use arrow::array::BooleanBuilder;
    let mut builder = BooleanBuilder::with_capacity(arr.len());
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
        } else {
            let v = arr.value(i);
            let matches = match op {
                BinaryOperator::Eq => v == val,
                BinaryOperator::NotEq => v != val,
                _ => return Err(DbError::UnsupportedSql(format!(
                    "Unsupported operator '{}' for boolean column '{}'. Only = and != are supported for booleans.",
                    op, col_name
                ))),
            };
            builder.append_value(matches);
        }
    }
    Ok(builder.finish())
}

/// 将 SQL LIKE 模式转换为正则表达式。
/// `%` → `.*`, `_` → `.`, 其他特殊字符转义。
fn like_to_regex(pattern: &str) -> String {
    let mut re = String::from("^");
    for ch in pattern.chars() {
        match ch {
            '%' => re.push_str(".*"),
            '_' => re.push('.'),
            '.' | '+' | '*' | '?' | '^' | '$' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '\\' => {
                re.push('\\');
                re.push(ch);
            }
            _ => re.push(ch),
        }
    }
    re.push('$');
    re
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType as ArrowType, Field, Schema};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    use std::sync::Arc;

    fn parse_where(cond: &str) -> Expr {
        let sql = format!("SELECT * FROM t WHERE {}", cond);
        let stmts = Parser::parse_sql(&GenericDialect {}, &sql).unwrap();
        match &stmts[0] {
            sqlparser::ast::Statement::Query(q) => match &*q.body {
                sqlparser::ast::SetExpr::Select(s) => s.selection.clone().unwrap(),
                _ => panic!(),
            },
            _ => panic!(),
        }
    }

    fn int32_batch(name: &str, values: Vec<Option<i32>>) -> RecordBatch {
        let field = Field::new(name, ArrowType::Int32, true);
        let schema = Arc::new(Schema::new(vec![field]));
        let array = Arc::new(Int32Array::from(values));
        RecordBatch::try_new(schema, vec![array]).unwrap()
    }

    #[test]
    fn filter_eq() {
        let batch = int32_batch("age", vec![Some(25), Some(30), Some(25)]);
        let expr = parse_where("age = 25");
        let result = filter_batch(&batch, &expr).unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn filter_gt() {
        let batch = int32_batch("age", vec![Some(10), Some(20), Some(30)]);
        let expr = parse_where("age > 15");
        let result = filter_batch(&batch, &expr).unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn filter_and() {
        let batch = int32_batch("age", vec![Some(10), Some(20), Some(30)]);
        let expr = parse_where("age > 10 AND age < 30");
        let result = filter_batch(&batch, &expr).unwrap();
        assert_eq!(result.num_rows(), 1);
    }

    #[test]
    fn filter_or() {
        let batch = int32_batch("age", vec![Some(10), Some(20), Some(30)]);
        let expr = parse_where("age < 15 OR age > 25");
        let result = filter_batch(&batch, &expr).unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn extract_where_columns() {
        let expr = parse_where("age > 10 AND name = 'Bob'");
        let cols = extract_column_names(&expr);
        assert!(cols.contains(&"age".to_string()));
        assert!(cols.contains(&"name".to_string()));
    }

    #[test]
    fn extract_identifier_from_compound() {
        let expr = parse_where("col = 1");
        let col_name = extract_identifier_name(match &expr {
            Expr::BinaryOp { left, .. } => left,
            _ => panic!(),
        });
        assert_eq!(col_name, "col");
    }

    #[test]
    fn filter_in_list() {
        let batch = int32_batch("age", vec![Some(20), Some(25), Some(30)]);
        let expr = parse_where("age IN (20, 30)");
        let result = filter_batch(&batch, &expr).unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn filter_not_eq() {
        let batch = int32_batch("age", vec![Some(20), Some(25), Some(30)]);
        let expr = parse_where("age != 25");
        let result = filter_batch(&batch, &expr).unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn filter_or_and_combo() {
        let batch = int32_batch("age", vec![Some(10), Some(20), Some(30), Some(40)]);
        // (age > 15 AND age < 35) OR age = 40  → 20, 30, 40
        let expr = parse_where("(age > 15 AND age < 35) OR age = 40");
        let result = filter_batch(&batch, &expr).unwrap();
        assert_eq!(result.num_rows(), 3);
    }

    #[test]
    fn test_like_to_regex() {
        assert_eq!(like_to_regex("A%"), "^A.*$");
        assert_eq!(like_to_regex("%B"), "^.*B$");
        assert_eq!(like_to_regex("A_C"), "^A.C$");
        assert_eq!(like_to_regex("100%"), "^100.*$");
        // 特殊字符转义
        assert_eq!(like_to_regex("a.b"), "^a\\.b$");
        assert_eq!(like_to_regex("a*b"), "^a\\*b$");
    }
}
