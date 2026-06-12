CREATE TABLE items (id INT, embedding VECTOR(3));
INSERT INTO items VALUES (1, [1.0, 2.0, 3.0]), (2, [4.0, 5.0, 6.0]), (3, [0.0, 0.0, 0.0]);
SELECT * FROM items;
DROP TABLE items;
\q
