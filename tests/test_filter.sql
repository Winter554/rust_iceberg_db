CREATE TABLE users (id INT, name STRING, age INT);
INSERT INTO users VALUES (1, 'Alice', 30), (2, 'Bob', 20), (3, 'Carol', 25), (4, 'Dave', 35), (5, 'Eve', 20);

-- 基础比较
SELECT * FROM users WHERE age = 20;
SELECT * FROM users WHERE age > 25;
SELECT * FROM users WHERE age < 30;
SELECT * FROM users WHERE age >= 25;
SELECT * FROM users WHERE age <= 20;

-- AND
SELECT * FROM users WHERE age > 20 AND age < 35;

-- OR
SELECT * FROM users WHERE age < 25 OR age > 30;

-- IN
SELECT * FROM users WHERE name IN ('Alice', 'Bob');
SELECT * FROM users WHERE age IN (20, 35);

-- !=
SELECT * FROM users WHERE age != 20;

-- 组合
SELECT * FROM users WHERE age > 20 AND name IN ('Alice', 'Carol');
DROP TABLE users;
\q
