CREATE TABLE orders (id INT, cust_id INT, status STRING, amount INT);
INSERT INTO orders VALUES (1, 100, 'done', 50), (2, 100, 'pending', 30), (3, 200, 'done', 80);
CREATE INDEX idx_cust_status ON orders (cust_id, status) USING BTREE;
BUILD INDEX idx_cust_status ON orders;
SELECT * FROM orders;
SELECT * FROM orders WHERE cust_id = 100;
DROP TABLE orders;
\q
