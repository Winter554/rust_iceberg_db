CREATE TABLE src (id INT, name STRING, val INT);
INSERT INTO src VALUES (1, 'Alice', 10), (2, 'Bob', 20), (3, 'Carol', 10);
CREATE TABLE dst (id INT, name STRING, val INT);
INSERT INTO dst SELECT * FROM src WHERE val > 10;
SELECT * FROM dst;
DROP TABLE src;
DROP TABLE dst;
\q
