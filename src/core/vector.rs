//! 向量操作：L2 距离、余弦相似度。
//!
//! 向量以 JSON 字符串格式存储（如 `[1.0,2.0,3.0]`），
//! 计算时解析为 `Vec<f32>`。
#![allow(dead_code)]

/// 解析 JSON 格式的向量字符串为 f32 切片。
pub fn parse_vector(s: &str) -> Result<Vec<f32>, String> {
    let s = s.trim().trim_matches(|c| c == '[' || c == ']');
    if s.is_empty() { return Ok(vec![]); }
    s.split(',')
        .map(|v| v.trim().parse::<f32>().map_err(|e| format!("{}", e)))
        .collect()
}

/// L2 欧氏距离：sqrt(sum((a[i] - b[i])^2))。
pub fn vec_l2(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() { return f64::INFINITY; }
    let sum: f32 = a.iter().zip(b.iter()).map(|(x, y)| (x - y).powi(2)).sum();
    (sum as f64).sqrt()
}

/// 余弦相似度：dot(a, b) / (|a| * |b|)，结果在 [-1, 1]。
pub fn vec_cosine(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() { return 0.0; }
    let dot: f32 = a.iter().zip(b.iter()).map(|(x, y)| x * y).sum();
    let norm_a: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
    let norm_b: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm_a == 0.0 || norm_b == 0.0 { return 0.0; }
    (dot as f64) / ((norm_a * norm_b) as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_vector_normal() {
        let v = parse_vector(" [1.0, 2.0 ,3.0] ").unwrap();
        assert_eq!(v, vec![1.0, 2.0, 3.0]);
    }

    #[test]
    fn test_parse_vector_empty() {
        let v = parse_vector("[]").unwrap();
        assert!(v.is_empty());
    }

    #[test]
    fn test_parse_vector_single() {
        let v = parse_vector("[42.0]").unwrap();
        assert_eq!(v, vec![42.0]);
    }

    #[test]
    fn test_vec_l2_same() {
        let a = vec![1.0, 2.0, 3.0];
        let b = vec![1.0, 2.0, 3.0];
        assert!((vec_l2(&a, &b) - 0.0).abs() < 0.001);
    }

    #[test]
    fn test_vec_l2_diff() {
        let a = vec![0.0, 0.0];
        let b = vec![3.0, 4.0];
        assert!((vec_l2(&a, &b) - 5.0).abs() < 0.001);
    }

    #[test]
    fn test_vec_l2_mismatched_len() {
        let a = vec![1.0];
        let b = vec![1.0, 2.0];
        assert!(vec_l2(&a, &b).is_infinite());
    }

    #[test]
    fn test_vec_cosine_same() {
        let a = vec![1.0, 0.0];
        let b = vec![1.0, 0.0];
        assert!((vec_cosine(&a, &b) - 1.0).abs() < 0.001);
    }

    #[test]
    fn test_vec_cosine_opposite() {
        let a = vec![1.0, 0.0];
        let b = vec![-1.0, 0.0];
        assert!((vec_cosine(&a, &b) + 1.0).abs() < 0.001);
    }

    #[test]
    fn test_vec_cosine_orthogonal() {
        let a = vec![1.0, 0.0];
        let b = vec![0.0, 1.0];
        assert!((vec_cosine(&a, &b) - 0.0).abs() < 0.001);
    }

    #[test]
    fn test_vec_cosine_mismatched_len() {
        let a = vec![1.0];
        let b = vec![1.0, 2.0];
        assert!((vec_cosine(&a, &b) - 0.0).abs() < 0.001);
    }
}
