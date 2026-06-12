-- 测试非标准索引名：索引名不遵循 idx_{列名} 约定，应仍能被 EXPLAIN 和 SELECT 识别
CREATE TABLE t_nonstd (id INT, val STRING);
INSERT INTO t_nonstd VALUES (1, 'a'), (2, 'b'), (3, 'c');

-- 创建非标准命名的 BTree 索引
CREATE INDEX my_custom_btree ON t_nonstd (id) USING BTREE;

-- EXPLAIN：应识别为 Index Scan（而非 Full Table Scan）
EXPLAIN SELECT * FROM t_nonstd WHERE id = 1;

-- SELECT：应走索引加速
SELECT * FROM t_nonstd WHERE id = 1;
SELECT * FROM t_nonstd WHERE id = 3;

-- EXPLAIN：范围查询
EXPLAIN SELECT * FROM t_nonstd WHERE id > 1 AND id < 3;
SELECT * FROM t_nonstd WHERE id > 1 AND id < 3;

-- 无 WHERE 查询：应 Full Table Scan
EXPLAIN SELECT * FROM t_nonstd;

-- \i 应能列出此索引
\i

-- \d 应显示索引信息
\d t_nonstd

DROP INDEX my_custom_btree;
DROP TABLE t_nonstd;
\q
