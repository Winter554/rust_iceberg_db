-- 增量 CHECKPOINT 测试：
-- 首次 BUILD 全量扫描，后续 BUILD 只扫描新增数据文件
CREATE TABLE ckpt (id INT, val INT);
INSERT INTO ckpt VALUES (1, 10), (2, 20);
CREATE INDEX idx_val ON ckpt (val) USING BTREE;
BUILD INDEX idx_val ON ckpt;
-- 验证全量构建消息格式
-- 新增数据（不开启自动索引，手动 BUILD）
INSERT INTO ckpt VALUES (3, 30);
-- 再次 BUILD：应走增量 CHECKPOINT，只扫新文件
BUILD INDEX idx_val ON ckpt;
-- 验证增量构建消息格式（seg1 而非 seg0）
DROP TABLE ckpt;
\q
