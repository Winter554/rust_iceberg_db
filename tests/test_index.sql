CREATE TABLE users (id INT, name STRING, age INT);
INSERT INTO users VALUES (1, 'Alice', 30), (2, 'Bob', 25), (3, 'Carol', 30);
CREATE INDEX idx_age ON users (age) USING BTREE;
BUILD INDEX idx_age ON users;
EXPLAIN SELECT * FROM users WHERE age = 30;
SELECT * FROM users WHERE age = 99;
SELECT * FROM users WHERE age = 30;
DROP TABLE users;
\q
