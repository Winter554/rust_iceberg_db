-- 测试 EXPLAIN 索引新鲜度：INSERT 后未 BUILD 应显示 stale + uncovered 文件数
CREATE TABLE t_stale (id INT, val INT);
INSERT INTO t_stale VALUES (1, 10), (2, 20);
CREATE INDEX idx_val ON t_stale (val) USING BTREE;

-- 此时索引新鲜，覆盖全部数据
EXPLAIN SELECT * FROM t_stale WHERE val = 10;

-- INSERT 后索引变为陈旧
INSERT INTO t_stale VALUES (3, 30);
EXPLAIN SELECT * FROM t_stale WHERE val = 10;

-- BUILD 后恢复新鲜
BUILD INDEX idx_val ON t_stale;
EXPLAIN SELECT * FROM t_stale WHERE val = 10;

-- SELECT 应正确返回所有数据（包括未覆盖的新数据）
SELECT * FROM t_stale WHERE val = 30;

DROP TABLE t_stale;
\q
