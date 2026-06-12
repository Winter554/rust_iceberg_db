# rust_iceberg_db

基于 [Apache Iceberg](https://iceberg.apache.org/) 的命令行本地数据库。
接受 SQL 语句建表、插入数据、查询结果 —— 底层全部由 Iceberg 表格式驱动。

## 功能特性

- **SQL 接口** — `CREATE TABLE`、`INSERT INTO … VALUES`、`SELECT … WHERE … LIMIT`
- **本地存储** — 数据以 Iceberg + Parquet 格式存储在 `$HOME/warehouse/`（可通过 `ICE_WAREHOUSE` 环境变量覆盖）
- **持久化** — 表数据在重启后保留；使用 Iceberg v3 格式
- **交互式 REPL** — 行编辑、历史记录、Tab 补全（基于 rustyline）
- **美化输出** — 查询结果以对齐的 ASCII 表格展示
- **零外部依赖服务** — 完全在本地文件系统上运行

## 快速开始

### 前置条件

- Rust 1.85+（已在 1.96 上测试）
- 项目设计在 Linux 上运行；Windows 用户请使用 WSL

### 编译与运行

```bash
cd rust_iceberg_db
cargo build
cargo run
```

> 编译须在 WSL 中进行（`openEuler-22.03`），Windows Git Bash 不含 Rust 工具链。
> 代码编辑在 Windows 侧 `D:\Projects\RustProjects\rust_iceberg_db`，编译通过 WSL 路径 `/mnt/d/Projects/RustProjects/rust_iceberg_db`。

### 示例会话

```
iceberg> CREATE TABLE users (id INT, name STRING, age INT);
Table 'users' created.

iceberg> INSERT INTO users VALUES (1, 'Alice', 30), (2, 'Bob', 25);
2 row(s) inserted.

iceberg> SELECT * FROM users;
+----+-------+-----+
| id | name  | age |
+----+-------+-----+
| 1  | Alice | 30  |
| 2  | Bob   | 25  |
+----+-------+-----+
(2 rows)

iceberg> SELECT id, name FROM users WHERE age > 20 LIMIT 1;
+----+-------+
| id | name  |
+----+-------+
| 1  | Alice |
+----+-------+
(1 row)

iceberg> \q
Bye!
```

## 支持的 SQL

| 语句 | 语法 | 说明 |
|------|------|------|
| **CREATE TABLE** | `CREATE TABLE 表名 (列名 类型, …)` | 支持类型：INT, BIGINT, STRING, BOOLEAN, FLOAT, DOUBLE, DATE, TIMESTAMP |
| **DROP TABLE** | `DROP TABLE 表名` | 删除表及其全部数据 |
| **INSERT** | `INSERT INTO 表名 VALUES (值, …), …` 或 `INSERT INTO 表名 SELECT …` | 支持多行插入和子查询 |
| **SELECT … INTO** | `SELECT … FROM … INTO 'file.csv'` | 导出查询结果为 CSV |
| **ALTER TABLE** | `ALTER TABLE 表名 ADD COLUMN 列名 类型` | 添加列（DROP+CREATE，不保留数据） |
| **TRUNCATE** | `TRUNCATE TABLE 表名` | 清空数据，保留表结构 |
| **DELETE** | `DELETE FROM 表名 [WHERE …]` | 全量重写（CoW） |
| **UPDATE** | `UPDATE 表名 SET 列 = 值, … [WHERE …]` | 全量重写（CoW） |
| **SELECT** | `SELECT [DISTINCT] … \| * FROM 表 [WHERE …] [ORDER BY …] [LIMIT n] [GROUP BY …]` | WHERE 支持 = != < <= > >= AND OR IN LIKE；聚合支持 COUNT/SUM/AVG/MIN/MAX |
| **SELECT 表达式** | `SELECT 1 + 2, 'hello', …` | 无 FROM 的表达式求值 |
| **SHOW** | `SHOW CREATE TABLE 表名` | 显示建表 DDL |
| **EXPLAIN** | `EXPLAIN SELECT …` | 显示查询计划：访问方法（索引扫描/全表扫描）、投影列 |
| **EXPLAIN** | `EXPLAIN INSERT/DELETE/UPDATE …` | 显示执行策略 |
| **CREATE INDEX** | `CREATE INDEX 名称 ON 表 (列) USING BTREE\|IVF` | 创建索引并全量构建 |
| **BUILD INDEX** | `BUILD INDEX 名称 ON 表` | 构建索引（增量自动 CHECKPOINT） |
| **REBUILD INDEX** | `REBUILD INDEX 名称 ON 表` | 全量重建索引 |
| **VACUUM INDEX** | `VACUUM INDEX ON 表` | 清理孤儿索引文件 |
| **DROP INDEX** | `DROP INDEX 名称` | 删除索引及数据 |
| **SET** | `SET debug = ON\|OFF` | 打印索引调试信息 |

### 元命令

| 命令 | 作用 |
|------|------|
| `\t` | 列出所有表 |
| `\d 表名` | 查看表结构和关联索引 |
| `\i` | 列出所有索引及 segment 详情 |
| `\reset` | 清空数据库（删所有表 + 索引 + 数据） |
| `\h` / `\?` | 显示帮助 |
| `\q` / `exit` / `quit` | 退出 |

### 数据类型映射

| SQL 类型 | Iceberg 类型 | 备注 |
|----------|-------------|------|
| INT / INTEGER | Int (32-bit) | |
| BIGINT | Long (64-bit) | |
| STRING / TEXT / VARCHAR | String | |
| BOOLEAN | Boolean | |
| FLOAT / REAL | Float (32-bit) | |
| DOUBLE | Double (64-bit) | |
| DATE | Date | |
| TIMESTAMP | Timestamp | |
| VECTOR(n) | String (JSON) | 浮点向量，存储为 `[1.0,2.0,...]` |

### 索引

基于 Apache Iceberg Puffin 格式的自定义二级索引（v6.0），索引文件存储在 `{table}/indices/` 目录，
通过 `statistics-files` 与表快照关联。支持 BTree（标量等值 + 范围）和 IVF（向量近似检索）。

```sql
CREATE INDEX idx_age ON users (age) USING BTREE;  -- 创建即全量构建
INSERT INTO users VALUES (4, 'Diana', 28);
BUILD INDEX idx_age ON users;             -- 增量 CHECKPOINT（只扫新文件）
SELECT * FROM users WHERE age = 30;       -- 等值 → 索引扫描
SELECT * FROM users WHERE age >= 20 AND age <= 30;  -- 范围 → 索引扫描
SELECT id, VEC_L2(emb, '[1,0,0]') AS dist FROM items ORDER BY dist;  -- IVF 向量检索
EXPLAIN SELECT * FROM users WHERE age = 30;  -- 查看访问方法（Index Scan / Full Table Scan）
\i                                       -- 列出所有索引及 segment 详情
DROP INDEX idx_age;
```

## 架构

```
SQL 输入 → sqlparser (AST) → 匹配 Statement → reader.rs / writer.rs
                                                    │
                           ┌────────────────────────┘
                           ▼
              MemoryCatalog（本地文件系统仓库）
              LocalFsStorage（file:///…）
              Iceberg Table（元数据 + Parquet 数据文件）
```

详见 [docs/architecture.md](docs/architecture.md)。

## 项目结构

```
src/
  main.rs
  error.rs

  cli/
    repl.rs      — REPL 交互循环
    meta.rs      — 元命令：\t、\d、\i、\reset、\h、\q

  sql/
    mod.rs       — SQL 解析与语句分发
    ddl.rs       — DDL：CREATE、DROP、TRUNCATE、ALTER
    dml.rs       — DML：DELETE、UPDATE（CoW 全量重写）
    writer.rs    — DML：INSERT 执行、Parquet 写入 + 事务提交
    reader.rs    — SELECT 查询 + 索引加速 + ORDER BY
    agg.rs       — 聚合：COUNT/SUM/AVG/MIN/MAX + GROUP BY
    index_cmd.rs — 索引：CREATE/BUILD/REBUILD/VACUUM/DROP
    explain.rs   — EXPLAIN 执行计划（访问方法、列存在性校验）
    expr.rs      — SELECT 表达式求值（无 FROM）

  core/
    db.rs        — DbContext：catalog、仓库、持久化
    filter.rs    — WHERE 引擎（AND/OR/IN/LIKE）
    table.rs     — ASCII 表格格式化输出
    types.rs     — SQL↔Iceberg↔Arrow 类型转换
    vector.rs    — 向量解析 + L2/Cosine 距离计算

crates/
  index_core/    — 索引核心库（BTree/IVF 数据结构、Puffin 读写）
  ice_index/     — FFI crate（cdylib/staticlib，供 C/C++ 调用）

tests/
  run.sh         — 集成测试脚本（SQL 输出 diff，支持单文件运行）
  test_*.sql     — SQL 测试用例
  test_*.expected— 期望输出（UUID/snap/bytes 已正则归一化）
```

## 测试

```bash
cargo test              # 76 个单元测试（64 主 crate + 12 index_core）
cargo build && bash tests/run.sh  # 17 个 SQL 集成测试（输出 diff 比对）
# 单文件调试：
bash tests/run.sh test_multi_index
```

## 依赖

| Crate | 版本 | 用途 |
|-------|------|------|
| [iceberg](https://crates.io/crates/iceberg) | 0.9 | Apache Iceberg 表格式 |
| [sqlparser](https://crates.io/crates/sqlparser) | 0.61 | SQL 解析（GenericDialect） |
| [arrow](https://crates.io/crates/arrow) | 57 | 内存列式数据 |
| [parquet](https://crates.io/crates/parquet) | 57 | Parquet 文件写入 |
| [rustyline](https://crates.io/crates/rustyline) | 15 | 交互式行编辑 |
| [tokio](https://crates.io/crates/tokio) | 1 | 异步运行时 |
| [futures](https://crates.io/crates/futures) | 0.3 | 异步流处理 |
| [uuid](https://crates.io/crates/uuid) | 1 | 文件名唯一标识 |
| [thiserror](https://crates.io/crates/thiserror) | 2 | 错误派生宏 |

## 许可

本项目用于学习目的。官方 Apache Iceberg Rust 实现见
[apache/iceberg-rust](https://github.com/apache/iceberg-rust)。
