-- 多索引综合测试：一张表上创建多个索引，覆盖 SELECT/EXPLAIN/\i/\d
CREATE TABLE products (id INT, name STRING, price INT, stock INT);
INSERT INTO products VALUES (1, 'Apple', 100, 50), (2, 'Banana', 80, 30), (3, 'Cherry', 120, 20);
-- 创建两个索引
CREATE INDEX idx_price ON products (price) USING BTREE;
CREATE INDEX idx_stock ON products (stock) USING BTREE;
-- 构建索引
BUILD INDEX idx_price ON products;
BUILD INDEX idx_stock ON products;
-- EXPLAIN：查看索引使用
EXPLAIN SELECT * FROM products WHERE price = 100;
EXPLAIN SELECT * FROM products WHERE stock = 30;
-- SELECT：分别使用不同索引
SELECT * FROM products WHERE price = 100;
SELECT * FROM products WHERE stock = 30;
-- SELECT：无索引列查询（全表扫描）
SELECT * FROM products WHERE name = 'Banana';
-- \i 查看索引列表
\i
-- \d 查看表结构（含索引）
\d products
-- DROP INDEX 清理
DROP INDEX idx_price;
DROP INDEX idx_stock;
DROP TABLE products;
\q
