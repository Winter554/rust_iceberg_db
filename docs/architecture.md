# 架构说明

## 总览

`rust_iceberg_db` 是一个单二进制文件 CLI 应用，在 Apache Iceberg Rust SDK 之上
封装了一层 SQL 接口。完全运行在本地文件系统上 —— 不需要服务器、网络端口或外部协调。

```
┌──────────────────────────────────────────────────┐
│                   终端                           │
│              (rustyline REPL)                    │
├──────────────────────────────────────────────────┤
│                 SQL 解析器                       │
│              (sqlparser 0.61)                    │
├──────────────────────────────────────────────────┤
│               命令执行器                         │
│    ┌──────────┬──────────┬──────────┬──────────┐ │
│    │ CREATE   │ INSERT   │ DELETE   │ SELECT   │ │
│    │ / DROP   │          │ / UPDATE │          │ │
│    └────┬─────┴────┬─────┴────┬─────┴────┬─────┘ │
│         │          │          │                  │
│    ┌────▼─────┐ ┌─▼──────┐ ┌─▼──────┐          │
│    │ Memory   │ │Parquet │ │ Table  │          │
│    │ Catalog  │ │ Writer │ │ Scan   │          │
│    └────┬─────┘ └────┬───┘ └────┬───┘          │
│         │          │          │                  │
│    ┌────▼──────────▼──────────▼────┐            │
│    │       本地文件系统             │            │
│    │   (LocalFsStorage + FileIO)   │            │
│    │   $HOME/warehouse (ext4)      │            │
│    └──────────────────────────────┘            │
│    ┌──────────────────────────────┐            │
│    │  index_core (Puffin 读写)     │            │
│    │  BTree / IVF 索引            │            │
│    └──────────────────────────────┘            │
└──────────────────────────────────────────────────┘
```

## 数据流

### 1. SQL 解析（`sql.rs`）

用户输入由 `sqlparser` 使用 `GenericDialect`（最宽松的方言）解析。
AST 按 `Statement` 变体进行匹配分发：

- `Statement::CreateTable(…)` → `ddl::execute_create()`
- `Statement::Drop { … }` → `ddl::execute_drop()`
- `Statement::Insert(…)` → `writer::execute_insert()`
- `Statement::Delete(…)` → `dml::execute_delete()`
- `Statement::Update(…)` → `dml::execute_update()`
- `Statement::Query(q)` → 有 FROM → `reader::execute_select()`，无 FROM → `expr::execute_expr_select()`
- 其他 → `DbError::UnsupportedSql`

### 源码组织

```
src/
  main.rs / error.rs           入口 + 错误

  cli/
    repl.rs                    REPL 交互循环
    meta.rs                    元命令（\t \d \h \q）

  sql/
    mod.rs                     分发逻辑
    ddl.rs                     CREATE TABLE / DROP TABLE / TRUNCATE / ALTER
    dml.rs                     DELETE / UPDATE（CoW 全量重写）
    writer.rs                  INSERT（Parquet 写入 + 事务提交）
    reader.rs                  SELECT … FROM … WHERE … LIMIT（含索引加速）
    agg.rs                     聚合：COUNT/SUM/AVG/MIN/MAX + GROUP BY
    index_cmd.rs               索引：CREATE/BUILD/REBUILD/VACUUM/DROP（v6.0 Puffin）
    explain.rs                 EXPLAIN 执行计划（访问方法、列存在性校验）
    expr.rs                    SELECT 表达式（无 FROM）

  core/
    db.rs                      数据库上下文 + 持久化 + ICE_WAREHOUSE 环境变量
    filter.rs                  WHERE 引擎（AND/OR/IN/LIKE）
    table.rs                   ASCII 表格输出
    types.rs                   SQL ↔ Iceberg ↔ Arrow 类型转换
    vector.rs                  向量解析 + L2/Cosine 距离计算

crates/
  index_core/                  索引核心库（BTree/IVF、Puffin 读写、Registry）
  ice_index/                   FFI cdylib/staticlib（供 C/C++ 嵌入调用）
```

### 2. DDL（`ddl.rs`）

#### CREATE TABLE

1. 遍历 SQL AST 中的列定义
2. 将每种 SQL 类型（`INT`、`STRING` 等）映射为 Iceberg `PrimitiveType`
3. 为每列构建 `NestedField`，字段 ID 自增（从 1 开始）
4. 通过 `Schema::builder()` 构建 Iceberg `Schema`
5. 使用格式版本 `V3` 构建 `TableCreation`
6. 调用 `catalog.create_table("default", creation)` — 元数据 JSON 持久化到仓库

#### DROP TABLE

1. 校验 `object_type` 为 `Table`
2. 检查表是否存在，不存在则报错
3. 调用 `catalog.drop_table(&ident)` — 删除元数据文件及表记录

### 3. INSERT（`writer.rs`）

1. 将 `VALUES` 子句解析为每行每列的字符串表示
2. 加载表并获取当前 Iceberg schema
3. 通过 `iceberg::arrow::schema_to_arrow_schema()` 将 Iceberg schema 转换为 Arrow schema
   （该函数会包含关键的 `PARQUET_FIELD_ID_META_KEY` 元数据，使 Arrow 列能关联回 Iceberg 字段 ID）
4. 从字面量值逐列构建 Arrow 数组：
   - 字符串 → `StringBuilder`
   - 整数 → `Int32Builder` / `Int64Builder`
   - 浮点 → `Float32Builder` / `Float64Builder`
   - 布尔 → `BooleanBuilder`
   - 所有类型均支持 `NULL`
5. 构造 Arrow `RecordBatch`
6. 通过 Iceberg writer 链写入：
   ```
   ParquetWriter → RollingFileWriter → DataFileWriter
   ```
7. Writer 生成 `Vec<DataFile>` — 描述已写入的 Parquet 文件元数据
8. 通过 `Transaction::fast_append().add_data_files(…)` 追加数据文件
9. 通过 catalog 提交事务 — 这会原子性地添加一个新快照（snapshot）

### 4. SELECT（`reader.rs`）

1. 从 SQL AST 中提取投影列（遇到 `*` 则加载表 schema 获取全部列名）
2. 同时提取 `WHERE` 子句中引用的列 — 即使不在最终输出中也需要扫描
3. **索引加速**（v6.0）：
   - `find_usable_index()` — 检测 WHERE 等值/范围条件是否命中 BTree 索引
   - `detect_and_use_ivf()` — 检测 ORDER BY VEC_L2/VEC_COSINE 是否命中 IVF 索引
   - 命中时直接从 Parquet 文件读取（跳过全表扫描 Iceberg API）
   - 命中后仍走 WHERE 后置过滤，确保正确性（索引只做文件级加速）
4. 无索引或索引不可用时：加载表，通过 `table.scan().select([...]).build()?.to_arrow().await?` 全表扫描
5. 从异步流中收集所有 Arrow `RecordBatch`
6. 应用 WHERE 后置过滤：
   - 遍历 SQL 表达式树，处理二元比较（`age > 25`、`name = 'Alice'`）
   - 对每个 RecordBatch 求值生成布尔掩码
   - 使用 `arrow::compute::filter_record_batch()` 过滤行
   - 通过分别计算掩码再用 `arrow::compute::and()` 合并来处理 `AND` 连接
7. 通过切片批次来施加 LIMIT，直到达到请求的行数
8. 如果扫描了仅用于 WHERE 的额外列，使用 `RecordBatch::project()` 将其移除
9. 格式化为带列标题的 ASCII 对齐表格

### 5. DELETE / UPDATE（`dml.rs`）

采用全量重写（Copy-on-Write）策略：

1. 扫描表中全部数据文件 → `Vec<RecordBatch>`
2. **DELETE**：通过 WHERE 引擎过滤掉匹配行 → 保留不匹配的行
3. **UPDATE**：找到匹配行 → 替换指定列的值 → 不匹配行保持不变
4. 将结果写入新 Parquet 文件（UUID 文件名，`sql::writer::write_batches_and_commit`）
5. 通过 DROP TABLE + CREATE TABLE + INSERT 原子替换旧数据

> 注：Iceberg SDK 0.9.x 无原生 overwrite 操作，因此采用 DROP+CREATE 方案。

### 6. 表达式求值（`expr.rs`）

`SELECT` 不带 `FROM` 时触发，递归求值表达式树：

- 字面量：整数（i64）、浮点（f64）、字符串、布尔、NULL
- 算术：`+ - * / %`，支持运算符优先级
- 一元负号
- 嵌套括号
- 类型提升：i64 → f64（混合运算时自动提升）

### 设计决策

| 决策 | 理由 |
|------|------|
| **后置 WHERE 过滤** | 比 Iceberg 原生谓词下推更简单；对于本地中小型数据完全够用 |
| **单命名空间 "default"** | 表引用更简洁（`users` 而非 `default.users`） |
| **GenericDialect** | 最宽松的 SQL 方言，接受常见语法而不强制严格规则 |
| **MemoryCatalog + 本地仓库** | 元数据以 JSON 持久化到 `$HOME/warehouse/`。简单，无需外部服务 |
| **Iceberg 格式 V3** | 最新格式，支持行级删除等高级特性 |
| **UUID 文件名前缀** | 确保多次 INSERT 及进程重启后文件名全局唯一，避免碰撞 |
| **WHERE 引擎（filter.rs）** | 独立模块，支持 = != < <= > >= AND OR IN LIKE |
| **warehouse 在 ext4** | 默认 `$HOME/warehouse`，避免 WSL 9p/NTFS I/O 问题（ICE_WAREHOUSE 可覆盖） |
| **索引读路径** | 通过 `statistics-files` → registry Puffin → segment 文件，索引与快照关联，不依赖目录扫描 |

## 仓库目录结构

创建 `users` 表、插入数据并构建索引后，仓库目录（`$HOME/warehouse`）如下：

```
warehouse/
└── default/                          # 命名空间 "default"
    ├── users/                        # 表目录
    │   ├── metadata/
    │   │   ├── 00000-….metadata.json     # 表元数据（schema、快照、分区配置）
    │   │   ├── 00001-….metadata.json     # INSERT 后更新（新快照）
    │   │   └── snap-….avro              # 快照 manifest 文件
    │   ├── data/                         # Parquet 数据文件
    │   │   └── <uuid>-00000.parquet
    │   └── indices/                      # 索引目录（v6.0：表级别）
    │       ├── idx_age_snap1001_seg0_v1.puffin # Segment 文件
    │       └── index_metadata_snap1001_v1.puffin  # 注册表文件
    └── products/                     # 另一个表
        ├── metadata/
        ├── data/
        └── indices/                  # 各自的索引目录，互不干扰
```

> v6.0 索引目录在表级别（非全局），不再使用 `.type` / `.uuid` / `.columns` 标记文件。
> 索引名、类型、UUID 记录在 Puffin blob 的 `properties` 中；索引列通过 `BlobMetadata.fields` (Iceberg field ID) 存储。

## 关键类型

### `DbContext`（`core::db`）

持有 `MemoryCatalog` 和 `FileIO` 实例。启动时按优先级 `ICE_WAREHOUSE` > `$HOME/warehouse` > `%USERPROFILE%/warehouse` > `./warehouse` 确定仓库路径，创建目录和默认命名空间，扫描已有表元数据重新注册。另外持有 `debug`（诊断输出）开关，通过 `SET debug = ON|OFF` 控制。

### `QueryResult`（`sql::mod`）

```rust
pub enum QueryResult {
    Created(String),      // CREATE TABLE — 表名
    Inserted(usize),      // INSERT — 写入行数
    Selected(String),     // SELECT — 格式化输出
    Message(String),      // 通用消息
}
```

### `DbError`（`error`）

通过 `thiserror` 统一包装 Iceberg、Arrow、I/O 和 SQL 解析错误。
实现 `From` trait，支持 `?` 运算符自动转换。

### Catalog 与事务流程

```
DbContext
  └── MemoryCatalog（实现 Catalog trait）
       ├── create_table()      → Table
       ├── load_table()        → Table
       ├── update_table()      → Table（由 Transaction::commit 调用）
       ├── register_table()    → Table（启动时恢复已有表）
       └── list_tables()       → Vec<TableIdent>

Transaction（用于 INSERT）
  Transaction::new(&table)
    → .fast_append()
        .add_data_files(data_files)
        .apply(tx)?
    → .commit(&catalog)  → 更新后的 Table
```

### 7. ORDER BY（`reader.rs`）

排序在扫描后、WHERE 过滤前执行。所有 batch 合并为单个 batch，
使用 `lexsort_to_indices` 多列排序 + `take_batch` 重排。

### 8. 聚合函数（`sql/agg.rs`）

支持 `COUNT / SUM / AVG / MIN / MAX`。有 `GROUP BY` 时按分组列排序，
遍历查找组边界，对每组独立计算聚合值。

### 9. EXPLAIN（`sql/explain.rs`）

生成查询计划文本（不实际执行），展示：
- **访问方法**：Index Scan（索引命中的列名、索引类型）或 Full Table Scan（原因说明）
- **投影列**：`SELECT *` 展开为具体字段名（从 table schema 解析）
- **表/列存在性校验**：不存在标注 ⚠ 警告

### 10. 自定义索引（`index_core` + `src/sql/index_cmd.rs`）v6.0

基于 Apache Iceberg Puffin 格式的自定义二级索引，支持 BTree（标量等值/范围）和 IVF（向量近似检索）。

**SQL 命令**：

| 命令 | 说明 |
|------|------|
| `CREATE INDEX name ON table (col) USING BTREE\|IVF` | 创建索引并全量构建（创建即构建） |
| `BUILD INDEX name ON table` | 构建索引（增量：新数据只写新 segment） |
| `REBUILD INDEX name ON table` | 全量重建（旧 segment 保留在磁盘供时间旅行） |
| `VACUUM INDEX ON table` | 清理孤儿 segment/registry 文件 |
| `SET debug = ON\|OFF` | 打印索引调试信息到 stderr（默认 OFF） |
| `DROP INDEX name` | 删除索引及所有文件 |

**核心设计**：

```
写路径: CREATE/BUILD/REBUILD INDEX → segment 文件 → registry 文件 → update_statistics
读路径: table.metadata().statistics_iter() → registry path → registry Puffin → segments → segment 文件 → 加速查询
```

- **注册表（Registry）**：`index_metadata_snap{id}_v{version}.puffin`，内含 `custom.idx.index-meta-v1` Blob（**不压缩**，JSON 可直接查看）
- **Segment**：`{idx_name}_snap{snap}_seg{id}_v{ver}.puffin`，内含 `custom.idx.btree-v1` / `custom.idx.ivf-flat-v1` Blob（Zstd 压缩）
- **COW**：每次 BUILD/REBUILD INDEX 生成新版本注册表 + 新 segment，原子切换 `statistics-files` 指针
- **增量 CHECKPOINT**：BUILD 比对当前数据文件与已有 coverage_files，仅扫描新增数据文件
- **全量重建**：REBUILD 忽略旧 segment，只引用新 segment（旧文件保留磁盘，供时间旅行）
- **孤儿清理**：VACUUM 扫描 indices/ 目录，删除不被当前 registry 引用的 .puffin 文件
- **重复检测**：CREATE INDEX 检查同名索引是否已存在
- **索引 UUID**：CREATE INDEX 时生成，registry 和 statistics-files blob metadata 中均记录
- **列标识**：索引列通过 `BlobMetadata.fields` (Iceberg field ID) 存储，schema 反查列名。索引命名为 `idx_{列名}` 约定
- **调试输出**：SET debug = ON 开启后，BUILD INDEX 在 stderr 输出详细诊断信息
- **ICE_WAREHOUSE**：环境变量可覆盖 warehouse 路径，测试隔离用 `/tmp/ice_test/warehouse`

**文件命名约定（v6.0）**：

| 文件类型 | 格式 | 示例 |
|---------|------|------|
| 注册表 | `index_metadata_snap{snap}_v{ver}.puffin` | `index_metadata_snap1001_v3.puffin` |
| Segment | `{idx_name}_snap{snap}_seg{id}_v{ver}.puffin` | `idx_age_snap1001_seg0_v1.puffin` |

**statistics-files 中的 blob metadata**：
```json
{
  "type": "custom.idx.index-meta-v1",
  "properties": {
    "index-name": "idx_age",
    "index-type": "BTREE",
    "index-uuid": "a1b2c3d4-..."
  }
}
```

## 后续改进方向

- **更丰富的 SQL**：JOIN、子查询
- **谓词下推**：使用 Iceberg 原生 `Expression` API 实现文件级过滤
- **Iceberg 原生 DELETE/UPDATE**：用 delete file 替代 CoW 全量重写（需 SDK 升级）
- **分区支持**：CREATE TABLE 中支持 `PARTITION BY`
- **更多数据类型**：`DECIMAL`、`BINARY`、嵌套类型（struct/list/map）
- **多命名空间**：`CREATE NAMESPACE`、`USE namespace`
- **CSV 导入**：`COPY … FROM 'file.csv'`
- **索引**：Position Delete 清理过期条目、非等值/非范围的复杂条件索引匹配
