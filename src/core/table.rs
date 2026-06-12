//! 查询结果格式化输出。
//!
//! 将 Arrow RecordBatch 切片渲染为对齐的 ASCII 表格。

use arrow::record_batch::RecordBatch;

use crate::core::types;

/// 将 RecordBatch 切片格式化为美观的 ASCII 文本表格。
pub fn format_as_table(batches: &[RecordBatch], columns: &[String]) -> String {
    if batches.is_empty() || batches.iter().all(|b| b.num_rows() == 0) {
        return "(empty)".to_string();
    }

    // 根据表头和数据计算列宽
    let mut col_widths: Vec<usize> = columns.iter().map(|c| c.len()).collect();
    for batch in batches {
        for (col_idx, _col_name) in columns.iter().enumerate() {
            let array = batch.column(col_idx);
            for row_idx in 0..batch.num_rows() {
                let val_str = types::arrow_to_string(array, row_idx);
                if val_str.len() > col_widths[col_idx] {
                    col_widths[col_idx] = val_str.len();
                }
            }
        }
    }

    let mut output = String::new();

    // 分隔线 + 表头
    let sep: String = col_widths
        .iter()
        .map(|w| "-".repeat(*w))
        .collect::<Vec<_>>()
        .join("-+-");
    let header: String = columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{:width$}", c, width = col_widths[i]))
        .collect::<Vec<_>>()
        .join(" | ");

    output.push_str(&format!("+-{}-+\n", sep));
    output.push_str(&format!("| {} |\n", header));
    output.push_str(&format!("+-{}-+\n", sep));

    // 数据行
    for batch in batches {
        for row_idx in 0..batch.num_rows() {
            let row_str: String = columns
                .iter()
                .enumerate()
                .map(|(col_idx, _)| {
                    let val = types::arrow_to_string(batch.column(col_idx), row_idx);
                    format!("{:width$}", val, width = col_widths[col_idx])
                })
                .collect::<Vec<_>>()
                .join(" | ");
            output.push_str(&format!("| {} |\n", row_str));
        }
    }

    output.push_str(&format!("+-{}-+\n", sep));
    output.push_str(&format!(
        "({} row{})\n",
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        if batches.iter().map(|b| b.num_rows()).sum::<usize>() == 1 { "" } else { "s" }
    ));

    output
}
