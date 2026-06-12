CREATE TABLE users (id INT, name STRING, age INT);
INSERT INTO users VALUES (1, 'Alice', 30), (2, 'Bob', 20), (3, 'Carol', 25), (4, 'Diana', 35);
CREATE INDEX idx_age ON users (age) USING BTREE;
BUILD INDEX idx_age ON users;
EXPLAIN SELECT * FROM users WHERE age > 20 AND age < 35;
SELECT * FROM users WHERE age = 30;
SELECT * FROM users WHERE age > 20 AND age < 35;
DROP TABLE users;
\q
