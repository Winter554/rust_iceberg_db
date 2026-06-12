CREATE TABLE items (id INT, emb STRING);
INSERT INTO items VALUES (1, '[1.0,0.0,0.0]'), (2, '[0.0,1.0,0.0]'), (3, '[0.0,0.0,1.0]');
CREATE INDEX idx_emb ON items (emb) USING IVF;
BUILD INDEX idx_emb ON items;
SELECT id, VEC_L2(emb, '[1.0,0.0,0.0]') AS dist FROM items ORDER BY dist;
DROP TABLE items;
\q
