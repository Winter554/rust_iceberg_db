# 常见问题

## 编译 & 环境

### cargo: command not found

Git Bash 里没有 cargo。编译必须在 WSL 中运行：

```bash
wsl -d openEuler-22.03 -e bash -c \
  "cd /mnt/d/Projects/RustProjects/rust_iceberg_db && \
   /home/gaussdev/.cargo/bin/cargo build 2>&1" | tr -d '\0'
```

### WSL 输出乱码

管道加 `| tr -d '\0'` 过滤 UTF-16 null 字节。

```bash
wsl -d openEuler-22.03 -e bash -c "..." | tr -d '\0'
```

### 测试失败：rm: cannot remove '/mnt/d/...'

NTFS 挂载路径下 WSL 的 `rm -rf` 不可靠，测试全部在 `/tmp/`（ext4）下运行。

---

## 索引

### CREATE INDEX 后 EXPLAIN 显示 Full Table Scan

**没有 WHERE 子句时无法使用索引。** `SELECT * FROM t` 不走索引是正常的。

`SELECT * FROM t WHERE col = value` 才会触发索引扫描。用 `EXPLAIN` 确认：
```
├── Access: Index Scan
│   └── Index: idx_xxx (BTREE)
│   └── Condition: col = ?
```

### 索引名不遵循 idx_{列名} 约定

**不影响。** v6.1 起索引匹配基于 `BlobMetadata.fields`（Iceberg field ID），不依赖命名约定。`CREATE INDEX my_name ON t(col) USING BTREE` 和 `CREATE INDEX idx_col ON t(col) USING BTREE` 效果完全相同。

### Registry 文件可以直接查看

是。registry Puffin 不压缩，内容为 JSON，可直接 `cat` 或 `xxd` 查看：
```bash
cat warehouse/default/t/indices/index_metadata_*.puffin
```

Segment 文件也不压缩（内含已是 Zstd 的 Parquet）。

### BUILD INDEX 提示 "already up to date"

CREATE INDEX 已自动全量构建，后续 BUILD 无新数据时显示此提示。属于正常行为，不是错误。

### DROP INDEX 删除的文件数比预期少

v6.0 起 CREATE INDEX 创建即构建，不再产生空注册表文件。旧版本（v5）有独立的 CREATE + BUILD 两步，会产生多余文件。

### 多索引表：set_statistics 会覆盖其他索引吗

不会。`register_statistics` 会收集所有已有索引的 blob metadata 再写入，确保多索引共存。

---

## 数据

### warehouse 路径

默认 `$HOME/warehouse`。可通过环境变量覆盖：
```bash
export ICE_WAREHOUSE=/path/to/warehouse
```

测试使用 `/tmp/ice_test/warehouse`（每次清除，防止污染）。

### 为什么 warehouse 不在 `./warehouse`

WSL 访问 Windows 磁盘（`/mnt/d/`）走 9p 协议，异步 I/O 可能导致文件写后不可读。warehouse 放在 WSL 原生 ext4 上（`$HOME/` 或 `/tmp/`）可避免此问题。

### DROP TABLE 后数据还在

这是 Iceberg 的预期行为——DROP TABLE 只删除元数据，Parquet 文件保留物理文件。需要完全清理可 `rm -rf warehouse/`。

---

## EXPLAIN

### Columns 显示为 `*` 而非字段名

只有表不存在时才退回 `*`。正常情况 `SELECT *` 会在 EXPLAIN 中展开为具体字段名（如 `id, name, age`）。

### Filter 为空时 Access 显示 "no WHERE clause to leverage index"

正确。无法匹配任何索引。

---

## WSL 特定问题

### git diff 显示大量虚假变更

WSL 给 NTFS 文件 755 权限，git 误判为 mode change。
```bash
git config core.filemode false
```

### ice_index FFI crate 编译失败

FFI crate 是 cdylib/staticlib，需要单独编译：
```bash
cargo build -p ice_index
```
它不依赖 iceberg SDK，直接解析 metadata JSON。
