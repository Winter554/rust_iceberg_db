# SQL 测试用例

## 运行方式

```bash
# 运行全部测试（推荐）
bash tests/run.sh

# 只运行指定测试（提高调试效率）
bash tests/run.sh test_index
bash tests/run.sh test_checkpoint

# 或手动单个文件
timeout 10 ./target/debug/rust_iceberg_db < tests/test_dml.sql
```

验证标准：输出与同级 `.expected` 文件完全一致（`diff` 比对）。`run.sh` 脚本自动完成比对。

## 文件说明

| 文件 | 覆盖范围 |
|------|---------|
| `test_sql.sql` | 基础：CREATE + INSERT + SELECT + DROP |
| `test_dml.sql` | DML：DELETE + UPDATE |
| `test_filter.sql` | WHERE 运算符：= != < <= > >= AND OR IN LIKE |
| `test_expr.sql` | 表达式求值：算术、布尔、NULL、嵌套 |
| `test_aggregate.sql` | 聚合 + ORDER BY + TRUNCATE |
| `test_insert_select.sql` | INSERT INTO … SELECT 子查询 + CSV 导出 |
| `test_vector.sql` | VECTOR 类型创建/插入/查询 |
| `test_index.sql` | 索引：CREATE → BUILD → SELECT 等值加速 |
| `test_index_range.sql` | 索引范围查询：WHERE a > 20 AND a < 35 |
| `test_ivf_index.sql` | IVF 向量索引：CREATE → BUILD → VEC_L2 排序 |
| `test_composite_index.sql` | 复合索引：(cust_id, status) 多列 |
| `test_rebuild_index.sql` | REBUILD INDEX 全量重建 + 重建后查询 |
| `test_vacuum_index.sql` | VACUUM INDEX 孤儿文件清理 |
| `test_auto_index.sql` | 增量 BUILD：INSERT 后手动 BUILD 只扫新文件 |
| `test_nonstd_index.sql` | 非标准索引名（非 idx_{col}）的 EXPLAIN/SELECT 识别 |
| `test_checkpoint.sql` | 增量 CHECKPOINT：重复 BUILD 只扫新文件 |

## 编写规范

1. **自包含**：自己 CREATE 自己 DROP，不依赖预先存在的表
2. **末尾清理**：`\q` 前 `DROP TABLE` 所有创建的表
3. **生成期望输出**：
   ```bash
   # 在 WSL 中（注意需先清空 warehouse）
   rm -rf warehouse
   timeout 10 ./target/debug/rust_iceberg_db < tests/test_xxx.sql 2>/dev/null \
     | sed 1,2d > tests/test_xxx.expected
   ```
4. **验证**：`bash tests/run.sh`，全部 PASS 才算通过
