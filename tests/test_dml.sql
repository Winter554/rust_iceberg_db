CREATE TABLE users (id INT, name STRING, age INT);
INSERT INTO users VALUES (1, 'Alice', 30), (2, 'Bob', 20), (3, 'Carol', 25);
SELECT * FROM users;
DELETE FROM users WHERE age < 25;
SELECT * FROM users;
UPDATE users SET age = 31 WHERE name = 'Alice';
SELECT * FROM users;
DROP TABLE users;
\q
