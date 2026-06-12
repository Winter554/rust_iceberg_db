//! BTree 标量索引。
//!
//! 内嵌 `BTreeMap<ScalarKey, Vec<IndexEntry>>`，支持等值查询。
//! 键类型：i64（整数）、String（字符串）。
//! Puffin blob type: `btree-v1`。
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::IndexError;
use super::{Index, IndexEntry, IndexType};

/// BTree 索引支持的标量键类型。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum ScalarKey {
    Int(i64),
    Str(String),
}

impl ScalarKey {
    pub fn from_array(arr: &dyn Array, idx: usize) -> Result<Self, IndexError> {
        if arr.is_null(idx) { return Err(IndexError::Schema("NULL key not supported in index".into())); }
        match arr.data_type() {
            ArrowType::Int32 => {
                let a = arr.as_any().downcast_ref::<arrow::array::Int32Array>().unwrap();
                Ok(ScalarKey::Int(a.value(idx) as i64))
            }
            ArrowType::Int64 => {
                let a = arr.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
                Ok(ScalarKey::Int(a.value(idx)))
            }
            ArrowType::Utf8 => {
                let a = arr.as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
                Ok(ScalarKey::Str(a.value(idx).to_string()))
            }
            other => Err(IndexError::Unsupported(format!(
                "BTree index does not support type {:?}", other
            ))),
        }
    }
}

/// BTree 标量索引。
pub struct BTreeIndex {
    name: String,
    table_name: String,
    column_name: String,
    field_id: i32,
    key_type: ArrowType,
    map: RwLock<BTreeMap<ScalarKey, Vec<IndexEntry>>>,
}

impl BTreeIndex {
    pub fn new(name: &str, table_name: &str, column_name: &str, field_id: i32) -> Self {
        Self {
            name: name.to_string(),
            table_name: table_name.to_string(),
            column_name: column_name.to_string(),
            field_id,
            key_type: ArrowType::Int64, // 默认，INSERT 时根据实际数据更新
            map: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn with_key_type(mut self, key_type: ArrowType) -> Self {
        self.key_type = key_type;
        self
    }
}

impl Index for BTreeIndex {
    fn name(&self) -> &str { &self.name }
    fn table_name(&self) -> &str { &self.table_name }
    fn column_name(&self) -> &str { &self.column_name }
    fn field_id(&self) -> i32 { self.field_id }
    fn index_type(&self) -> IndexType { IndexType::BTree }

    fn insert_scalar(&self, key: &dyn Array, file_path: &str, row_offset: u64) {
        let mut map = self.map.write().unwrap();
        let n = key.len();
        for i in 0..n {
            if let Ok(k) = ScalarKey::from_array(key, i) {
                map.entry(k).or_default().push(IndexEntry {
                    key: None,
                    file_path: file_path.to_string(),
                    row_offset: row_offset + i as u64,
                });
            }
        }
    }

    fn search_eq(&self, key: &dyn Array) -> Result<Vec<IndexEntry>, IndexError> {
        let k = ScalarKey::from_array(key, 0)?;
        Ok(self.map.read().unwrap().get(&k).cloned().unwrap_or_default())
    }

    fn search_range(&self, min: &dyn Array, max: &dyn Array) -> Result<Vec<IndexEntry>, IndexError> {
        let lo = ScalarKey::from_array(min, 0)?;
        let hi = ScalarKey::from_array(max, 0)?;
        let map = self.map.read().unwrap();
        let mut results = Vec::new();
        for (_k, entries) in map.range(lo..=hi) {
            results.extend(entries.iter().cloned());
        }
        Ok(results)
    }

    fn to_record_batch(&self) -> Result<RecordBatch, IndexError> {
        let map = self.map.read().unwrap();
        let mut keys_i64 = Vec::new();
        let mut keys_str = Vec::new();
        let mut paths = Vec::new();
        let mut offsets = Vec::new();
        let mut is_int = true;

        for (k, entries) in map.iter() {
            for e in entries {
                match k {
                    ScalarKey::Int(v) => { keys_i64.push(Some(*v)); keys_str.push(None::<&str>); }
                    ScalarKey::Str(v) => { keys_i64.push(None); keys_str.push(Some(v.as_str())); is_int = false; }
                }
                paths.push(Some(e.file_path.as_str()));
                offsets.push(Some(e.row_offset as i64));
            }
        }

        let key_col: Arc<dyn Array> = if is_int {
            Arc::new(Int64Array::from(keys_i64))
        } else {
            Arc::new(StringArray::from(keys_str))
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("key", key_col.data_type().clone(), true),
            Field::new("file_path", ArrowType::Utf8, true),
            Field::new("row_offset", ArrowType::Int64, true),
        ]));

        RecordBatch::try_new(
            schema,
            vec![
                key_col,
                Arc::new(StringArray::from(paths)),
                Arc::new(Int64Array::from(offsets)),
            ],
        ).map_err(|e| IndexError::Arrow(e))
    }

    fn all_entries(&self) -> Vec<IndexEntry> {
        self.map.read().unwrap().values().flatten().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    #[test]
    fn test_btree_insert_search_int() {
        let idx = BTreeIndex::new("test", "t", "age", 1);
        let arr = Int64Array::from(vec![25i64, 30, 25]);
        idx.insert_scalar(&arr, "f1.parquet", 0);

        let key = Int64Array::from(vec![25i64]);
        let results = idx.search_eq(&key).unwrap();
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn test_btree_search_missing() {
        let idx = BTreeIndex::new("test", "t", "age", 1);
        let arr = Int64Array::from(vec![10i64]);
        idx.insert_scalar(&arr, "f1.parquet", 0);

        let key = Int64Array::from(vec![99i64]);
        let results = idx.search_eq(&key).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn test_btree_to_record_batch() {
        let idx = BTreeIndex::new("test", "t", "age", 1);
        let arr = Int64Array::from(vec![25i64, 30]);
        idx.insert_scalar(&arr, "f1.parquet", 0);

        let batch = idx.to_record_batch().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 3);
    }

    #[test]
    fn test_btree_range_search() {
        let idx = BTreeIndex::new("test", "t", "age", 1);
        idx.insert_scalar(&Int64Array::from(vec![20i64, 25, 30, 35, 40]), "f1.parquet", 0);
        let results = idx.search_range(
            &Int64Array::from(vec![25i64]),
            &Int64Array::from(vec![35i64]),
        ).unwrap();
        assert_eq!(results.len(), 3); // 25, 30, 35
    }
}
