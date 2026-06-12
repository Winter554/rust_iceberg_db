CREATE TABLE items (id INT, value INT);
INSERT INTO items VALUES (1, 100), (2, 200);
CREATE INDEX idx_value ON items (value) USING BTREE;
BUILD INDEX idx_value ON items;
-- 多次 BUILD 产生多版本 registry + segment
INSERT INTO items VALUES (3, 300);
BUILD INDEX idx_value ON items;
-- VACUUM 清理孤儿文件
VACUUM INDEX ON items;
-- 清理后查询正常
SELECT * FROM items WHERE value = 200;
DROP TABLE items;
\q
