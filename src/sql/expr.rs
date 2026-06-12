//! 无表表达式求值。
//!
//! 支持 `SELECT` 不带 `FROM` 子句的表达式计算：
//! 字面量、算术运算（+ - * /）、一元负号、嵌套表达式。

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowType, Field, Schema};
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Query, SelectItem,
    SetExpr, UnaryOperator, Value,
};

use crate::core::vector;
use crate::error::DbError;
use crate::sql::QueryResult;
use crate::core::table;

/// 执行无 FROM 的 SELECT 表达式。
pub fn execute_expr_select(query: &Query) -> Result<QueryResult, DbError> {
    let select = match &*query.body {
        SetExpr::Select(select) => select,
        _ => return Err(DbError::UnsupportedSql(
            "Only SELECT is supported for expression evaluation.".into(),
        )),
    };

    if select.projection.is_empty() {
        return Ok(QueryResult::Message("Empty SELECT.".into()));
    }

    // 处理列名：有别名用别名，否则用表达式原文
    let mut col_names = Vec::new();
    let mut arrays: Vec<Arc<dyn Array>> = Vec::new();
    let mut fields: Vec<Field> = Vec::new();

    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                let (arr, arrow_type) = eval_expr(expr)?;
                col_names.push(alias.to_string());
                fields.push(Field::new(&alias.to_string(), arrow_type, true));
                arrays.push(arr);
            }
            SelectItem::UnnamedExpr(expr) => {
                let col_name = expr.to_string();
                let (arr, arrow_type) = eval_expr(expr)?;
                col_names.push(col_name.clone());
                fields.push(Field::new(&col_name, arrow_type, true));
                arrays.push(arr);
            }
            _ => return Err(DbError::UnsupportedSql(
                "Only simple expressions are supported in expression SELECT.".into(),
            )),
        }
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays)?;
    let output = table::format_as_table(&[batch], &col_names);
    Ok(QueryResult::Selected(output))
}

/// 递归求值表达式，返回 (数组, Arrow 类型)。
fn eval_expr(expr: &Expr) -> Result<(Arc<dyn Array>, ArrowType), DbError> {
    match expr {
        // ── 字面量 ──
        Expr::Value(vws) => match &vws.value {
            Value::Number(s, _) => {
                // 尝试 i64，失败则 f64
                if let Ok(i) = s.parse::<i64>() {
                    Ok((Arc::new(Int64Array::from(vec![i])), ArrowType::Int64))
                } else {
                    let f: f64 = s.parse().map_err(|_| DbError::Schema(format!(
                        "Cannot parse number: {}", s
                    )))?;
                    Ok((Arc::new(Float64Array::from(vec![f])), ArrowType::Float64))
                }
            }
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                Ok((Arc::new(StringArray::from(vec![s.as_str()])), ArrowType::Utf8))
            }
            Value::Boolean(b) => {
                Ok((Arc::new(BooleanArray::from(vec![*b])), ArrowType::Boolean))
            }
            Value::Null => Ok((
                Arc::new(StringArray::from(vec![Option::<&str>::None])),
                ArrowType::Utf8,
            )),
            _ => Err(DbError::UnsupportedSql(format!(
                "Unsupported literal: {}", vws.value
            ))),
        },

        // ── 一元运算 ──
        Expr::UnaryOp { op, expr } => match op {
            UnaryOperator::Minus => {
                let (arr, ty) = eval_expr(expr)?;
                match ty {
                    ArrowType::Int64 => {
                        let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                        Ok((Arc::new(Int64Array::from(vec![-a.value(0)])), ArrowType::Int64))
                    }
                    ArrowType::Float64 => {
                        let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                        Ok((Arc::new(Float64Array::from(vec![-a.value(0)])), ArrowType::Float64))
                    }
                    _ => Err(DbError::UnsupportedSql(format!(
                        "Unary minus not supported for type {:?}", ty
                    ))),
                }
            }
            _ => Err(DbError::UnsupportedSql(format!(
                "Unsupported unary operator: {}", op
            ))),
        },

        // ── 二元运算 ──
        Expr::BinaryOp { left, op, right } => {
            let (l_arr, l_ty) = eval_expr(left)?;
            let (r_arr, r_ty) = eval_expr(right)?;
            eval_binary(&l_arr, &l_ty, op, &r_arr, &r_ty)
        }

        // ── 函数调用（VEC_L2 / VEC_COSINE） ──
        Expr::Function(func) => {
            let name = func.name.to_string().to_uppercase();
            if name == "VEC_L2" || name == "VEC_COSINE" {
                let args = match &func.args {
                    FunctionArguments::List(list) => &list.args,
                    _ => return Err(DbError::UnsupportedSql("Function args expected".into())),
                };
                if args.len() != 2 {
                    return Err(DbError::UnsupportedSql("VEC_L2/COSINE needs 2 args".into()));
                }
                let vec_b = match &args[1] {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(vws))) => {
                        match &vws.value {
                            Value::SingleQuotedString(s) => vector::parse_vector(s)
                                .map_err(|e| DbError::Schema(e))?,
                            _ => return Err(DbError::UnsupportedSql("Vector literal expected".into())),
                        }
                    }
                    _ => return Err(DbError::UnsupportedSql("Vector literal expected".into())),
                };
                let (arr, _) = eval_expr(match &args[0] {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => e,
                    _ => return Err(DbError::UnsupportedSql("Column expected".into())),
                })?;
                let arr = arr.as_any().downcast_ref::<arrow::array::StringArray>()
                    .ok_or_else(|| DbError::Schema("Vector column must be STRING".into()))?;
                let vec_a = vector::parse_vector(arr.value(0))
                    .map_err(|e| DbError::Schema(e))?;
                let dist = if name == "VEC_L2" {
                    vector::vec_l2(&vec_a, &vec_b)
                } else {
                    vector::vec_cosine(&vec_a, &vec_b)
                };
                Ok((Arc::new(Float64Array::from(vec![dist])), ArrowType::Float64))
            } else {
                Err(DbError::UnsupportedSql(format!("Unknown function: {}", name)))
            }
        }

        // ── 嵌套 ──
        Expr::Nested(inner) => eval_expr(inner),

        _ => Err(DbError::UnsupportedSql(format!(
            "Unsupported expression: {}", expr
        ))),
    }
}

/// 对两个标量值执行二元运算。
fn eval_binary(
    l_arr: &Arc<dyn Array>, l_ty: &ArrowType,
    op: &BinaryOperator,
    r_arr: &Arc<dyn Array>, r_ty: &ArrowType,
) -> Result<(Arc<dyn Array>, ArrowType), DbError> {
    // 统一提升为 f64（任一操作数为浮点）或保持 i64
    let use_float = matches!(l_ty, ArrowType::Float64) || matches!(r_ty, ArrowType::Float64);

    if use_float {
        let l = extract_f64(l_arr, l_ty)?;
        let r = extract_f64(r_arr, r_ty)?;
        let result = apply_f64_binary(l, op, r)?;
        Ok((Arc::new(Float64Array::from(vec![result])), ArrowType::Float64))
    } else {
        let l = extract_i64(l_arr, l_ty)?;
        let r = extract_i64(r_arr, r_ty)?;
        let result = apply_i64_binary(l, op, r)?;
        Ok((Arc::new(Int64Array::from(vec![result])), ArrowType::Int64))
    }
}

fn extract_i64(arr: &Arc<dyn Array>, ty: &ArrowType) -> Result<i64, DbError> {
    match ty {
        ArrowType::Int64 => Ok(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(0)),
        other => Err(DbError::TypeMismatch {
            expected: "number".into(), actual: format!("{:?}", other),
        }),
    }
}

fn extract_f64(arr: &Arc<dyn Array>, ty: &ArrowType) -> Result<f64, DbError> {
    match ty {
        ArrowType::Int64 => Ok(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(0) as f64),
        ArrowType::Float64 => Ok(arr.as_any().downcast_ref::<Float64Array>().unwrap().value(0)),
        other => Err(DbError::TypeMismatch {
            expected: "number".into(), actual: format!("{:?}", other),
        }),
    }
}

fn apply_i64_binary(l: i64, op: &BinaryOperator, r: i64) -> Result<i64, DbError> {
    match op {
        BinaryOperator::Plus => Ok(l + r),
        BinaryOperator::Minus => Ok(l - r),
        BinaryOperator::Multiply => Ok(l * r),
        BinaryOperator::Divide => {
            if r == 0 { return Err(DbError::Schema("Division by zero".into())); }
            Ok(l / r)
        }
        BinaryOperator::Modulo => {
            if r == 0 { return Err(DbError::Schema("Modulo by zero".into())); }
            Ok(l % r)
        }
        _ => Err(DbError::UnsupportedSql(format!(
            "Operator {:?} not supported for integer expressions", op
        ))),
    }
}

fn apply_f64_binary(l: f64, op: &BinaryOperator, r: f64) -> Result<f64, DbError> {
    match op {
        BinaryOperator::Plus => Ok(l + r),
        BinaryOperator::Minus => Ok(l - r),
        BinaryOperator::Multiply => Ok(l * r),
        BinaryOperator::Divide => Ok(l / r),
        BinaryOperator::Modulo => Ok(l % r),
        _ => Err(DbError::UnsupportedSql(format!(
            "Operator {:?} not supported for float expressions", op
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    fn eval_sql(sql: &str) -> Result<QueryResult, DbError> {
        let stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        match &stmts[0] {
            sqlparser::ast::Statement::Query(q) => execute_expr_select(q),
            _ => panic!("Not a query"),
        }
    }

    fn result_str(r: QueryResult) -> String {
        match r {
            QueryResult::Selected(s) => s.lines().filter(|l| l.starts_with('|')).skip(1).next().unwrap().trim().to_string(),
            _ => panic!("Expected Selected"),
        }
    }

    #[test]
    fn literal_int() {
        let r = eval_sql("SELECT 42").unwrap();
        assert!(result_str(r).starts_with("| 42"));
    }

    #[test]
    fn arithmetic_precedence() {
        let r = eval_sql("SELECT 1 + 2 * 3").unwrap();
        // 1 + (2 * 3) = 7
        assert!(result_str(r).contains('7'));
    }

    #[test]
    fn division() {
        let r = eval_sql("SELECT 10 / 3").unwrap();
        assert!(result_str(r).contains('3'));
    }

    #[test]
    fn modulo() {
        let r = eval_sql("SELECT 10 % 3").unwrap();
        assert!(result_str(r).contains('1'));
    }

    #[test]
    fn unary_minus() {
        let r = eval_sql("SELECT -(5 + 3)").unwrap();
        assert!(result_str(r).contains("-8"));
    }

    #[test]
    fn float_promotion() {
        let r = eval_sql("SELECT 1.5 + 2.5").unwrap();
        assert!(result_str(r).contains('4'));
    }

    #[test]
    fn boolean_true() {
        let r = eval_sql("SELECT true").unwrap();
        assert!(result_str(r).contains("true"));
    }

    #[test]
    fn nested_parens() {
        let r = eval_sql("SELECT (2 + 3) * 4").unwrap();
        assert!(result_str(r).contains("20"));
    }

    #[test]
    fn multiple_columns() {
        let r = eval_sql("SELECT 1, 2").unwrap();
        let s = match r { QueryResult::Selected(s) => s, _ => panic!() };
        assert!(s.contains("1") && s.contains("2"));
    }

    #[test]
    fn null_literal() {
        let r = eval_sql("SELECT NULL").unwrap();
        assert!(result_str(r).contains("NULL"));
    }

    #[test]
    fn subtraction() {
        let r = eval_sql("SELECT 10 - 3").unwrap();
        assert!(result_str(r).contains('7'));
    }

    #[test]
    fn string_literal() {
        let r = eval_sql("SELECT 'hello'").unwrap();
        assert!(result_str(r).contains("hello"));
    }

    #[test]
    fn complex_expr() {
        // (2 + 3) * (10 - 4) = 5 * 6 = 30
        let r = eval_sql("SELECT (2 + 3) * (10 - 4)").unwrap();
        assert!(result_str(r).contains("30"));
    }

    #[test]
    fn division_by_zero_is_error() {
        let r = eval_sql("SELECT 10 / 0");
        assert!(r.is_err());
    }

    #[test]
    fn alias_expr() {
        let r = eval_sql("SELECT 1 + 2 AS result").unwrap();
        let s = match r { QueryResult::Selected(s) => s, _ => panic!() };
        assert!(s.contains("result")); // column alias should appear
    }
}
