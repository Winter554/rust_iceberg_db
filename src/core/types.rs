//! 类型转换工具。
//!
//! 集中处理 SQL ↔ Iceberg ↔ Arrow 三种类型系统之间的映射：
//! - [`sql_to_iceberg`] — SQL 数据类型 → Iceberg 基本类型
//! - [`iceberg_to_sql`] — Iceberg 类型 → SQL 显示名称
//! - [`strings_to_arrow`] — 字符串值列表 → Arrow 数组
//! - [`arrow_to_string`] — Arrow 数组值 → 显示字符串

use std::sync::Arc;

use arrow::array::{
    BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
};
use arrow::array::Array;
use arrow::datatypes::DataType as ArrowType;
use iceberg::spec::{PrimitiveType, Type};
use sqlparser::ast::DataType;

use crate::error::DbError;

/// 这个SQL数据类型是sql parser解析出来的
/// 将 SQL 数据类型映射为 Iceberg 基本类型。
pub fn sql_to_iceberg(sql_type: &DataType) -> Result<Type, DbError> {
    match sql_type {
        DataType::Int(_) | DataType::Integer(_) => Ok(Type::Primitive(PrimitiveType::Int)),
        DataType::BigInt(_) => Ok(Type::Primitive(PrimitiveType::Long)),
        DataType::Text | DataType::String(_) | DataType::Varchar(_) => {
            Ok(Type::Primitive(PrimitiveType::String))
        }
        DataType::Boolean => Ok(Type::Primitive(PrimitiveType::Boolean)),
        DataType::Double(_) => Ok(Type::Primitive(PrimitiveType::Double)),
        DataType::Float(_) | DataType::Real => Ok(Type::Primitive(PrimitiveType::Float)),
        DataType::Timestamp(_, _) => Ok(Type::Primitive(PrimitiveType::Timestamp)),
        DataType::Date => Ok(Type::Primitive(PrimitiveType::Date)),
        // VECTOR(n) → JSON 字符串存储，维度在运行时由数组长度推断
        DataType::Custom(name, modifiers) if name.to_string().to_uppercase() == "VECTOR" => {
            let _dim: usize = modifiers.first()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            Ok(Type::Primitive(PrimitiveType::String))
        }
        other => Err(DbError::UnsupportedSql(format!(
            "Unsupported data type: {}", other
        ))),
    }
}

/// 解析 SQL 类型中的向量维度。VECTOR(128) → 128，非向量返回 0。
pub fn vector_dim(sql_type: &DataType) -> usize {
    match sql_type {
        DataType::Custom(name, modifiers) if name.to_string().to_uppercase() == "VECTOR" => {
            modifiers.first().and_then(|s| s.parse().ok()).unwrap_or(0)
        }
        _ => 0,
    }
}

/// 将 Iceberg 类型映射为 SQL 类型名。
pub fn iceberg_to_sql(ty: &Type) -> &'static str {
    match ty {
        Type::Primitive(p) => match p {
            PrimitiveType::Boolean => "BOOLEAN",
            PrimitiveType::Int => "INT",
            PrimitiveType::Long => "BIGINT",
            PrimitiveType::Float => "FLOAT",
            PrimitiveType::Double => "DOUBLE",
            PrimitiveType::String => "STRING",
            PrimitiveType::Date => "DATE",
            PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs => "TIMESTAMP",
            _ => "OTHER",
        },
        _ => "OTHER",
    }
}

/// 将字符串值列表按指定 Arrow 类型构建为 Arrow 数组。
/// 字符串 `"NULL"` 映射为 Arrow null。
pub fn strings_to_arrow(
    arrow_type: &ArrowType,
    raw_values: &[String],
) -> Result<Arc<dyn arrow::array::Array>, DbError> {
    match arrow_type {
        ArrowType::Int32 => {
            let mut builder = Int32Builder::with_capacity(raw_values.len());
            for v in raw_values {
                if v == "NULL" {
                    builder.append_null();
                } else {
                    let val: i32 = v.parse().map_err(|_| DbError::TypeMismatch {
                        expected: "INT".into(),
                        actual: v.clone(),
                    })?;
                    builder.append_value(val);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Int64 => {
            let mut builder = Int64Builder::with_capacity(raw_values.len());
            for v in raw_values {
                if v == "NULL" {
                    builder.append_null();
                } else {
                    let val: i64 = v.parse().map_err(|_| DbError::TypeMismatch {
                        expected: "BIGINT".into(),
                        actual: v.clone(),
                    })?;
                    builder.append_value(val);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Float32 => {
            let mut builder = Float32Builder::with_capacity(raw_values.len());
            for v in raw_values {
                if v == "NULL" {
                    builder.append_null();
                } else {
                    let val: f32 = v.parse().map_err(|_| DbError::TypeMismatch {
                        expected: "FLOAT".into(),
                        actual: v.clone(),
                    })?;
                    builder.append_value(val);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Float64 => {
            let mut builder = Float64Builder::with_capacity(raw_values.len());
            for v in raw_values {
                if v == "NULL" {
                    builder.append_null();
                } else {
                    let val: f64 = v.parse().map_err(|_| DbError::TypeMismatch {
                        expected: "DOUBLE".into(),
                        actual: v.clone(),
                    })?;
                    builder.append_value(val);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Utf8 => {
            let mut builder = StringBuilder::with_capacity(
                raw_values.len(),
                raw_values.iter().map(|s| s.len()).sum(),
            );
            for v in raw_values {
                if v == "NULL" {
                    builder.append_null();
                } else {
                    builder.append_value(v);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Boolean => {
            let mut builder = BooleanBuilder::with_capacity(raw_values.len());
            for v in raw_values {
                if v == "NULL" {
                    builder.append_null();
                } else {
                    let val: bool = v.parse().map_err(|_| DbError::TypeMismatch {
                        expected: "BOOLEAN".into(),
                        actual: v.clone(),
                    })?;
                    builder.append_value(val);
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        other => Err(DbError::UnsupportedSql(format!(
            "Arrow type not yet supported: {:?}",
            other
        ))),
    }
}

/// 将 Arrow 数组中指定索引的值转换为显示字符串。
pub fn arrow_to_string(array: &Arc<dyn Array>, idx: usize) -> String {
    if array.is_null(idx) {
        return "NULL".to_string();
    }
    match array.data_type() {
        ArrowType::Int32 => array
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .map(|a| a.value(idx).to_string())
            .unwrap_or_default(),
        ArrowType::Int64 => array
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .map(|a| a.value(idx).to_string())
            .unwrap_or_default(),
        ArrowType::Float32 => array
            .as_any()
            .downcast_ref::<arrow::array::Float32Array>()
            .map(|a| a.value(idx).to_string())
            .unwrap_or_default(),
        ArrowType::Float64 => array
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .map(|a| a.value(idx).to_string())
            .unwrap_or_default(),
        ArrowType::Utf8 => array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .map(|a| a.value(idx).to_string())
            .unwrap_or_default(),
        ArrowType::Boolean => array
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .map(|a| a.value(idx).to_string())
            .unwrap_or_default(),
        ArrowType::Date32 => array
            .as_any()
            .downcast_ref::<arrow::array::Date32Array>()
            .map(|a| a.value(idx).to_string())
            .unwrap_or_default(),
        _ => format!("<{}>", array.data_type()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int32Array, Int64Array, StringArray};
    use sqlparser::ast::DataType as SqlType;

    // ── sql_to_iceberg ──
    #[test]
    fn test_sql_to_iceberg_int() {
        let t = sql_to_iceberg(&SqlType::Int(None)).unwrap();
        assert_eq!(t, Type::Primitive(PrimitiveType::Int));
    }
    #[test]
    fn test_sql_to_iceberg_bigint() {
        let t = sql_to_iceberg(&SqlType::BigInt(None)).unwrap();
        assert_eq!(t, Type::Primitive(PrimitiveType::Long));
    }
    #[test]
    fn test_sql_to_iceberg_string() {
        let t = sql_to_iceberg(&SqlType::Text).unwrap();
        assert_eq!(t, Type::Primitive(PrimitiveType::String));
    }
    #[test]
    fn test_sql_to_iceberg_boolean() {
        let t = sql_to_iceberg(&SqlType::Boolean).unwrap();
        assert_eq!(t, Type::Primitive(PrimitiveType::Boolean));
    }
    #[test]
    fn test_sql_to_iceberg_unsupported() {
        let r = sql_to_iceberg(&SqlType::JSON);
        assert!(r.is_err());
    }

    // ── iceberg_to_sql ──
    #[test]
    fn test_iceberg_to_sql_mappings() {
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::Int)), "INT");
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::Long)), "BIGINT");
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::String)), "STRING");
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::Boolean)), "BOOLEAN");
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::Float)), "FLOAT");
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::Double)), "DOUBLE");
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::Date)), "DATE");
        assert_eq!(iceberg_to_sql(&Type::Primitive(PrimitiveType::Timestamp)), "TIMESTAMP");
    }

    // ── strings_to_arrow ──
    #[test]
    fn test_strings_to_arrow_int32() {
        let arr = strings_to_arrow(
            &arrow::datatypes::DataType::Int32,
            &["1".into(), "42".into(), "NULL".into()],
        ).unwrap();
        let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(a.value(0), 1);
        assert_eq!(a.value(1), 42);
        assert!(a.is_null(2));
    }
    #[test]
    fn test_strings_to_arrow_utf8() {
        let arr = strings_to_arrow(
            &arrow::datatypes::DataType::Utf8,
            &["hello".into(), "NULL".into()],
        ).unwrap();
        let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(a.value(0), "hello");
        assert!(a.is_null(1));
    }
    #[test]
    fn test_strings_to_arrow_bool() {
        let arr = strings_to_arrow(
            &arrow::datatypes::DataType::Boolean,
            &["true".into(), "false".into()],
        ).unwrap();
        let a = arr.as_any().downcast_ref::<arrow::array::BooleanArray>().unwrap();
        assert!(a.value(0));
        assert!(!a.value(1));
    }
    #[test]
    fn test_strings_to_arrow_float64() {
        let arr = strings_to_arrow(
            &arrow::datatypes::DataType::Float64,
            &["3.14".into(), "NULL".into()],
        ).unwrap();
        let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((a.value(0) - 3.14).abs() < 0.001);
        assert!(a.is_null(1));
    }
    #[test]
    fn test_strings_to_arrow_type_mismatch() {
        let r = strings_to_arrow(
            &arrow::datatypes::DataType::Int32,
            &["not_a_number".into()],
        );
        assert!(r.is_err());
    }

    // ── arrow_to_string ──
    #[test]
    fn test_arrow_to_string_int() {
        let arr: Arc<dyn Array> = Arc::new(Int32Array::from(vec![42]));
        assert_eq!(arrow_to_string(&arr, 0), "42");
    }
    #[test]
    fn test_arrow_to_string_float() {
        let arr: Arc<dyn Array> = Arc::new(Float64Array::from(vec![3.14]));
        assert_eq!(arrow_to_string(&arr, 0), "3.14");
    }
    #[test]
    fn test_arrow_to_string_null() {
        let arr: Arc<dyn Array> = Arc::new(Int64Array::from(vec![None::<i64>]));
        assert_eq!(arrow_to_string(&arr, 0), "NULL");
    }

    // ── VECTOR 类型 ──

    #[test]
    fn test_sql_to_iceberg_vector() {
        use sqlparser::ast::{DataType, ObjectName};
        let custom = DataType::Custom(ObjectName::from(vec!["VECTOR".into()]), vec!["128".into()]);
        let t = sql_to_iceberg(&custom).unwrap();
        assert_eq!(t, Type::Primitive(PrimitiveType::String));
    }

    #[test]
    fn test_vector_dim() {
        use sqlparser::ast::{DataType, ObjectName};
        let custom = DataType::Custom(ObjectName::from(vec!["VECTOR".into()]), vec!["3".into()]);
        assert_eq!(vector_dim(&custom), 3);
    }

    #[test]
    fn test_vector_dim_non_vector() {
        assert_eq!(vector_dim(&DataType::Int(None)), 0);
    }

    #[test]
    fn test_sql_to_iceberg_vector_case_insensitive() {
        use sqlparser::ast::{DataType, ObjectName};
        let custom = DataType::Custom(ObjectName::from(vec!["vector".into()]), vec!["64".into()]);
        let t = sql_to_iceberg(&custom).unwrap();
        assert_eq!(t, Type::Primitive(PrimitiveType::String));
    }
}
