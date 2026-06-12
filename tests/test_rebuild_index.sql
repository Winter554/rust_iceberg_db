CREATE TABLE products (id INT, name STRING, price INT);
INSERT INTO products VALUES (1, 'Widget', 10), (2, 'Gadget', 20), (3, 'Thing', 30);
CREATE INDEX idx_price ON products (price) USING BTREE;
BUILD INDEX idx_price ON products;
-- REBUILD: 全量重建，旧 segment 保留在磁盘
REBUILD INDEX idx_price ON products;
-- 索引重建后查询应正常工作
SELECT * FROM products WHERE price = 20;
SELECT * FROM products WHERE price > 10 AND price < 35;
DROP TABLE products;
\q
