//! IVF（Inverted File）向量索引。
//!
//! 训练阶段用 K-means 聚类生成 M 个质心。
//! 每个质心维护一个倒排列表（向量 + IndexEntry）。
//! 检索时查 nprobe 个最近质心，在候选集中暴力计算距离。
#![allow(dead_code)]

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::IndexError;
use super::{Index, IndexEntry, IndexType};

/// 单个质心及其倒排列表。
#[derive(Clone)]
struct Centroid {
    /// 质心向量
    center: Vec<f32>,
    /// 倒排列表：该质心下的所有向量
    entries: Vec<(Vec<f32>, IndexEntry)>,
}

/// IVF 向量索引。
pub struct IvfIndex {
    name: String,
    table_name: String,
    column_name: String,
    field_id: i32,
    dim: usize,
    clusters: usize,
    centroids: Vec<Centroid>,
    trained: bool,
}

impl IvfIndex {
    pub fn new(name: &str, table_name: &str, column_name: &str, field_id: i32, dim: usize, clusters: usize) -> Self {
        Self {
            name: name.to_string(),
            table_name: table_name.to_string(),
            column_name: column_name.to_string(),
            field_id,
            dim,
            clusters,
            centroids: Vec::new(),
            trained: false,
        }
    }

    /// K-means 训练：从初始向量中学习质心。
    /// `vectors` 为训练集，`iterations` 为最大迭代次数。
    pub fn train(&mut self, vectors: &[Vec<f32>], iterations: usize) -> Result<(), IndexError> {
        if vectors.is_empty() { return Ok(()); }
        let n = vectors.len().min(self.clusters);

        // 初始化质心：均匀采样
        self.centroids = Vec::with_capacity(n);
        let step = vectors.len() / n;
        for i in 0..n {
            self.centroids.push(Centroid {
                center: vectors[i * step].clone(),
                entries: Vec::new(),
            });
        }

        // K-means 迭代
        for _iter in 0..iterations {
            // 分配向量到最近质心
            let mut assignments: Vec<Vec<&[f32]>> = vec![Vec::new(); n];
            for v in vectors {
                let mut best = 0;
                let mut best_d = f32::MAX;
                for (j, c) in self.centroids.iter().enumerate() {
                    let d = l2_sq(v, &c.center);
                    if d < best_d { best_d = d; best = j; }
                }
                assignments[best].push(v);
            }
            // 更新质心
            for (j, c) in self.centroids.iter_mut().enumerate() {
                if assignments[j].is_empty() { continue; }
                let dim = c.center.len();
                let mut sum = vec![0.0f32; dim];
                for v in &assignments[j] { for d in 0..dim { sum[d] += v[d]; } }
                let count = assignments[j].len() as f32;
                for d in 0..dim { c.center[d] = sum[d] / count; }
            }
        }

        self.trained = true;
        Ok(())
    }
}

impl Index for IvfIndex {
    fn name(&self) -> &str { &self.name }
    fn table_name(&self) -> &str { &self.table_name }
    fn column_name(&self) -> &str { &self.column_name }
    fn field_id(&self) -> i32 { self.field_id }
    fn index_type(&self) -> IndexType { IndexType::Ivf }

    fn insert_scalar(&self, _key: &dyn arrow::array::Array, _file_path: &str, _row_offset: u64) {}

    fn search_eq(&self, _key: &dyn arrow::array::Array) -> Result<Vec<IndexEntry>, IndexError> {
        Err(IndexError::Unsupported("IVF index does not support exact search".into()))
    }

    fn search_nn(&self, query: &[f32], k: usize) -> Result<Vec<(f32, IndexEntry)>, IndexError> {
        if !self.trained || self.centroids.is_empty() {
            return Ok(Vec::new());
        }
        if query.len() != self.dim {
            return Err(IndexError::Schema(format!(
                "Query dim {} != index dim {}", query.len(), self.dim
            )));
        }

        // 找最近质心（nprobe = clusters/3 + 1）
        let nprobe = (self.centroids.len() / 3 + 1).min(self.centroids.len());
        let mut centroid_dists: Vec<(usize, f32)> = self.centroids.iter().enumerate()
            .map(|(i, c)| (i, l2_sq(query, &c.center)))
            .collect();
        centroid_dists.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap());

        // 在候选集中暴力检索
        let mut results: Vec<(f32, IndexEntry)> = Vec::new();
        for (ci, _) in centroid_dists.iter().take(nprobe) {
            for (vec, entry) in &self.centroids[*ci].entries {
                let d = l2_sq(query, vec);
                results.push((d, entry.clone()));
            }
        }
        results.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
        results.truncate(k);
        Ok(results)
    }

    fn to_record_batch(&self) -> Result<RecordBatch, IndexError> {
        let mut c_ids = Vec::new();
        let mut vectors = Vec::new();
        let mut paths = Vec::new();
        let mut offsets = Vec::new();
        for (ci, c) in self.centroids.iter().enumerate() {
            for (vec, entry) in &c.entries {
                c_ids.push(Some(ci as i64));
                vectors.push(Some(format!("{:?}", vec)));
                paths.push(Some(entry.file_path.as_str()));
                offsets.push(Some(entry.row_offset as i64));
            }
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("centroid_id", ArrowType::Int64, true),
            Field::new("vector", ArrowType::Utf8, true),
            Field::new("file_path", ArrowType::Utf8, true),
            Field::new("row_offset", ArrowType::Int64, true),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(c_ids)),
            Arc::new(StringArray::from(vectors)),
            Arc::new(StringArray::from(paths)),
            Arc::new(Int64Array::from(offsets)),
        ]).map_err(|e| IndexError::Arrow(e))
    }

    fn all_entries(&self) -> Vec<IndexEntry> {
        self.centroids.iter()
            .flat_map(|c| c.entries.iter().map(|(_, e)| e.clone()))
            .collect()
    }
}

/// 插入向量到 IVF 索引（需在 train 之后调用）。
impl IvfIndex {
    pub fn insert_vector(&mut self, vector: &[f32], file_path: &str, row_offset: u64) -> Result<(), IndexError> {
        if !self.trained { return Ok(()); }
        if vector.len() != self.dim {
            return Err(IndexError::Schema("Vector dimension mismatch".into()));
        }
        let mut best = 0;
        let mut best_d = f32::MAX;
        for (j, c) in self.centroids.iter().enumerate() {
            let d = l2_sq(vector, &c.center);
            if d < best_d { best_d = d; best = j; }
        }
        self.centroids[best].entries.push((
            vector.to_vec(),
            IndexEntry { key: None, file_path: file_path.to_string(), row_offset },
        ));
        Ok(())
    }
}

/// L2 距离平方。
fn l2_sq(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b.iter()).map(|(x, y)| (x - y).powi(2)).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ivf_train_and_search() {
        let mut idx = IvfIndex::new("test", "t", "emb", 3, 2, 2);
        let vectors: Vec<Vec<f32>> = vec![
            vec![1.0, 0.0], vec![1.1, 0.1],  // cluster A
            vec![5.0, 5.0], vec![5.1, 4.9],  // cluster B
        ];
        idx.train(&vectors, 5).unwrap();

        // 插入
        for (i, v) in vectors.iter().enumerate() {
            idx.insert_vector(v, "f1.parquet", i as u64).unwrap();
        }

        // 检索
        let results = idx.search_nn(&[1.05, 0.05], 2).unwrap();
        assert_eq!(results.len(), 2);
        assert!(results[0].0 < results[1].0); // 按距离升序
    }

    #[test]
    fn test_l2_sq() {
        assert_eq!(l2_sq(&[0.0, 0.0], &[3.0, 4.0]), 25.0);
        assert_eq!(l2_sq(&[1.0, 1.0], &[1.0, 1.0]), 0.0);
    }
}
