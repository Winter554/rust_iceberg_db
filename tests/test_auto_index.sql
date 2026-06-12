-- 增量 BUILD：INSERT 后手动 BUILD 只扫描新文件，已有 segment 复用
CREATE TABLE t (id INT, val INT);
INSERT INTO t VALUES (1, 10), (2, 20);
CREATE INDEX idx_val ON t (val) USING BTREE;
INSERT INTO t VALUES (3, 30);
-- 手动增量构建（CHECKPOINT 只扫新文件）
BUILD INDEX idx_val ON t;
-- 索引覆盖新插入的数据
SELECT * FROM t WHERE val = 30;
SELECT * FROM t WHERE val = 10;
SELECT * FROM t WHERE val = 40;
DROP TABLE t;
\q
