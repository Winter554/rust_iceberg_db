//! 数据库统一错误类型。
//!
//! [`DbError`] 通过 [`thiserror`] 将所有错误来源（SQL 解析、Iceberg、Arrow、I/O）
//! 统一为一个枚举类型。`#[from]` 属性使得全代码库中都可以用 `?` 运算符自动转换。

use thiserror::Error;

#[derive(Error, Debug)]
pub enum DbError {
    #[error("SQL parse error: {0}")]
    SqlParse(String),

    #[error("Unsupported SQL: {0}")]
    UnsupportedSql(String),

    #[error("Table not found: {0}")]
    TableNotFound(String),

    #[error("Type mismatch: expected {expected}, got {actual}")]
    TypeMismatch { expected: String, actual: String },

    #[error("Schema error: {0}")]
    Schema(String),

    #[error("Iceberg error: {0}")]
    Iceberg(#[from] iceberg::Error),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
}

impl From<sqlparser::parser::ParserError> for DbError {
    fn from(e: sqlparser::parser::ParserError) -> Self {
        DbError::SqlParse(e.to_string())
    }
}

impl From<index_core::IndexError> for DbError {
    fn from(e: index_core::IndexError) -> Self {
        match e {
            index_core::IndexError::Schema(s) => DbError::Schema(s),
            index_core::IndexError::Unsupported(s) => DbError::UnsupportedSql(s),
            index_core::IndexError::Iceberg(e) => DbError::Iceberg(e),
            index_core::IndexError::Arrow(e) => DbError::Arrow(e),
            index_core::IndexError::Io(e) => DbError::Io(e),
            index_core::IndexError::Parquet(e) => DbError::Parquet(e),
        }
    }
}
