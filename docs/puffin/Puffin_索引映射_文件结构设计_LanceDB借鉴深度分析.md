# Puffin 自定义索引映射管理、Puffin 文件结构设计 & LanceDB 索引设计借鉴深度分析

> **版本**: 1.0 | **日期**: 2026-06-10 | **基于**: Puffin v1 + Iceberg V2/V3 + Lance 索引体系

---

## 目录

- [第一部分：问题定义与核心挑战](#第一部分问题定义与核心挑战)
  - [1. 索引到 Parquet 文件的映射管理问题](#1-索引到-parquet-文件的映射管理问题)
  - [2. 回表（Row Lookup）实现问题](#2-回表row-lookup实现问题)
  - [3. 文件重写时的索引失效问题](#3-文件重写时的索引失效问题)
- [第二部分：Puffin 文件结构设计](#第二部分puffin-文件结构设计)
  - [4. 三层索引粒度设计](#4-三层索引粒度设计)
  - [5. Puffin Blob 类型体系设计](#5-puffin-blob-类型体系设计)
  - [6. 文件级索引映射 Puffin 结构](#6-文件级索引映射-puffin-结构)
  - [7. Row Group 级索引映射 Puffin 结构](#7-row-group-级索引映射-puffin-结构)
  - [8. 行级索引映射 Puffin 结构（Bitmap）](#8-行级索引映射-puffin-结构bitmap)
- [第三部分：LanceDB 索引设计借鉴](#第三部分lancedb-索引设计借鉴)
  - [9. LanceDB 核心设计模式提炼](#9-lancedb-核心设计模式提炼)
  - [10. fragment_bitmap → Iceberg 适配](#10-fragment_bitmap--iceberg-适配)
  - [11. RowAddress 体系 → Iceberg 适配](#11-rowaddress-体系--iceberg-适配)
  - [12. Fragment Reuse Index → Parquet 文件重写适配](#12-fragment-reuse-index--parquet-文件重写适配)
  - [13. 查询计划拆分 → Iceberg Scanner 适配](#13-查询计划拆分--iceberg-scanner-适配)
- [第四部分：完整设计方案](#第四部分完整设计方案)
  - [14. 端到端架构设计](#14-端到端架构设计)
  - [15. Puffin 文件目录结构](#15-puffin-文件目录结构)
  - [16. 关键数据结构定义](#16-关键数据结构定义)
  - [17. 索引生命周期管理](#17-索引生命周期管理)
- [附录](#附录)
  - [A. Lance vs Iceberg 索引设计对照表](#a-lance-vs-iceberg-索引设计对照表)
  - [B. 完整回表链路时序图](#b-完整回表链路时序图)

---

# 第一部分：问题定义与核心挑战

## 1. 索引到 Parquet 文件的映射管理问题

### 1.1 核心问题

在 Iceberg + Puffin 架构下构建自定义索引，面临三个根本性的映射管理问题：

```
┌─────────────────────────────────────────────────────────────────────┐
│                    索引映射管理的三个核心问题                          │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  问题 1: 哪些 Parquet 文件有索引？                                    │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  一个 Snapshot 可能有 10,000+ Parquet 文件                    │   │
│  │  索引可能只覆盖其中一部分（增量构建、部分列索引）                  │   │
│  │  查询时需要快速判断: 文件 X 的列 Y 是否有可用的索引？             │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  问题 2: 哪些 Parquet 文件需要走非索引读取？                          │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  有索引的文件 → 索引加速读取                                    │   │
│  │  无索引的文件 → 回退到全文件扫描                                 │   │
│  │  同一个查询可能需要混合两种路径:                                   │   │
│  │    3 个文件走 Bloom Filter 跳过                                  │   │
│  │    7 个文件走 Manifest min/max 过滤                              │   │
│  │    5 个文件既无索引也无统计 → 全扫描                               │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  问题 3: 索引对应 Parquet 文件行的记录（回表）                         │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  索引返回匹配的行（如 Bitmap 索引返回 row_ids）                  │   │
│  │  如何将这些 row_ids 映射到 Parquet 文件中的具体行？              │   │
│  │  如何高效地只读取匹配的行（而不是整个文件）？                       │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### 1.2 现有 Iceberg 机制的局限性

| 现有机制                                | 覆盖粒度        | 局限                              |
| ----------------------------------- | ----------- | ------------------------------- |
| Manifest min/max 统计                 | 文件级         | 只支持 min/max 范围过滤，不支持等值/IN/Bloom |
| Parquet Footer min/max              | Row Group 级 | 需打开 Parquet 文件才能读取              |
| Puffin deletion-vector-v1           | 文件级 → 行级    | 只标记删除行，非通用索引                    |
| Puffin apache-datasketches-theta-v1 | 表/分区级       | 只提供 NDV 估算，无法过滤具体值              |

**关键缺失**: 没有一种机制能将自定义索引（Bloom/Bitmap/BTree）与具体的 Parquet 文件及其内部行进行精确映射。

### 1.3 映射管理需要解决的三个维度

```
维度 1: 空间映射 (Index → File)
  "这个 Bloom Filter 覆盖了哪些 Parquet 文件？"

  文件 1 ────┐
  文件 2 ────┼──→ Bloom Filter (覆盖文件 1-5, 7) ──→ 等值查询加速
  文件 3 ────┤
  文件 4 ────┤
  文件 5 ────┘
  文件 6 ──── 无索引覆盖 → 全扫描

维度 2: 行映射 (Index → Row)
  "Bitmap 索引返回的 row_id=42 对应 Parquet 文件的第几行？"

  Bitmap Index:  city='Beijing' → row_ids {5, 23, 47, ...}
                                  │
                                  ▼
  Row Address Mapping:  row_id → (file_path, file_row_index)
                        row_id=5  → (part-001.parquet, row 5)
                        row_id=23 → (part-003.parquet, row 10)
                        row_id=47 → (part-007.parquet, row 2)

维度 3: 时效映射 (Index → Version)
  "这个索引是基于哪个 Snapshot 构建的？文件重写后索引还有效吗？"

  Snapshot S10 → 索引 A (覆盖文件 1-100)
  Snapshot S11 → 文件 5, 37, 82 被重写 → 索引 A 对这三个文件失效
               → 新索引 B (仅覆盖 5, 37, 82) ← 增量索引
```

---

## 2. 回表（Row Lookup）实现问题

### 2.1 什么是回表

"回表"是指索引返回逻辑行标识后，需要根据行标识定位到 Parquet 文件中的物理行进行数据读取的过程。

```
查询: SELECT * FROM t WHERE city = 'Beijing'

Bitmap 索引查询:
  city='Beijing' → RowAddressBitmap {row_id: 5, 23, 47, 89, ...}
                           │
                           ▼ 回表 (Row Lookup)
  ┌─────────────────────────────────────────────────────┐
  │ 需要读取的物理位置:                                    │
  │                                                       │
  │ part-001.parquet: rows [5, 89]                       │
  │ part-003.parquet: rows [10]  (row_id 23 在该文件中)    │
  │ part-007.parquet: rows [2]   (row_id 47 在该文件中)    │
  └─────────────────────────────────────────────────────┘
```

### 2.2 Iceberg 中的行寻址挑战

与 Lance 不同，Iceberg 使用 Parquet 作为底层存储格式，没有原生的稳定行地址概念：

| Lance                                            | Iceberg (Parquet)   |
| ------------------------------------------------ | ------------------- |
| `RowAddress = (fragment_id << 32) \| row_offset` | 无原生行地址              |
| 行地址直接编码物理位置，O(1) 查找                              | 需要通过文件路径 + 行号定位     |
| Stable Row ID 机制内建                               | 无稳定行 ID，文件重写后行位置变化  |
| Fragment 是原子单元                                   | Parquet 文件是原子单元     |
| Compaction 有 Fragment Reuse Index                | Compaction 无内建的行重映射 |

### 2.3 回表的三种实现策略

```
策略 A: 文件级回表（粗粒度）
  ┌──────────────────────────────────────────────────┐
  │ 索引只告诉"哪些文件可能包含目标行"                   │
  │ → 读取整个文件，在查询引擎中过滤                     │
  │ → 适合 Bloom Filter 类概率索引                     │
  │ → 实现简单，但读取了不需要的行                       │
  └──────────────────────────────────────────────────┘

策略 B: Row Group 级回表（中粒度）
  ┌──────────────────────────────────────────────────┐
  │ 索引告诉"文件 X 的 Row Group Y 包含目标行"          │
  │ → 只读取特定的 Row Group                          │
  │ → 需要索引记录 (file_path, row_group_index)       │
  │ → 适合 BTree / Zone Map 类索引                    │
  └──────────────────────────────────────────────────┘

策略 C: 行级回表（细粒度）
  ┌──────────────────────────────────────────────────┐
  │ 索引返回精确的行号集合                              │
  │ → 只读取包含目标行的 Page                           │
  │ → 需要索引记录 (file_path, row_index) 或行号位图    │
  │ → 适合 Bitmap 索引                                │
  │ → 实现最复杂，但 I/O 最小                           │
  └──────────────────────────────────────────────────┘
```

---

## 3. 文件重写时的索引失效问题

### 3.1 问题场景

Iceberg 表的数据文件会被重写（Compaction / UPDATE / DELETE），导致基于旧文件构建的索引失效：

```
Snapshot S10:
  Data Files:  F1.parquet, F2.parquet, F3.parquet
  Puffin:      bloom_for_F1_F2_F3.puffin  ← 索引覆盖 F1, F2, F3

Snapshot S11 (compaction: F1+F2 → F4):
  Data Files:  F4.parquet, F3.parquet
  Puffin:      bloom_for_F1_F2_F3.puffin  ← 对 F4 无效!
                ↑ old_bloom 对 F1, F2 的索引数据仍有价值
                  但对新文件 F4 无法直接使用
```

### 3.2 文件重写的三种触发场景

| 场景             | 触发条件    | 对索引的影响                                    |
| -------------- | ------- | ----------------------------------------- |
| **Compaction** | 小文件合并   | 旧文件被删除，新文件生成，索引全部失效                       |
| **UPDATE**     | 行级更新    | Copy-on-Write: 文件重写；Merge-on-Read: 追加删除文件 |
| **DELETE**     | 行级/条件删除 | 类似 UPDATE，可能重写或追加删除向量                     |

### 3.3 解决策略对比

| 策略            | 做法              | 优点             | 缺点         |
| ------------- | --------------- | -------------- | ---------- |
| **全量重建**      | 每次文件变更后重建全部索引   | 索引始终最新         | 写放大严重      |
| **增量追加**      | 只为新文件构建索引       | 无写放大           | 索引碎片化      |
| **推迟重映射**     | 保留旧索引 + 维护地址映射表 | 无写放大 + 查询可用    | 查询需额外查表    |
| **Stable ID** | 使用逻辑 ID，不依赖物理地址 | Compaction 无影响 | 需额外 lookup |

---

# 第二部分：Puffin 文件结构设计

## 4. 三层索引粒度设计

基于前面的问题分析，Puffin 索引需要支持三种粒度级别：

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Puffin 索引三层粒度架构                            │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  Layer 1: 表/分区级索引 (Table/Partition Level)                      │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Blob Type: apache-datasketches-theta-v1                      │   │
│  │  覆盖范围: 整个表或分区的所有数据文件                              │   │
│  │  用途: CBO (NDV 估算, JOIN 优化)                                │   │
│  │  映射方式: snapshot-id 绑定, 覆盖该快照的所有文件                  │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  Layer 2: 文件组级索引 (File Group Level)                             │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Blob Type: com.example.bloom-filter-v1                        │   │
│  │  覆盖范围: 一组特定的 Parquet 文件                               │   │
│  │  用途: 文件级过滤 (Skip File)                                   │   │
│  │  映射方式: blob.properties["referenced-files"] = [path1, path2] │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  Layer 3: 文件内行级索引 (Intra-File Row Level)                       │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Blob Type: com.example.bitmap-index-v1                        │   │
│  │  覆盖范围: 单个 Parquet 文件内的具体行                            │   │
│  │  用途: 行级精确过滤 + 回表定位                                   │   │
│  │  映射方式: blob.properties["referenced-data-file"] = path       │   │
│  │            + blob 数据内包含 (value → RowAddress) 映射          │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

## 5. Puffin Blob 类型体系设计

### 5.1 新增 Blob Type 规范

在 Puffin 现有内置类型基础上，定义一套自定义索引类型体系：

```
Puffin Blob Type 命名空间:
├── apache-datasketches-theta-v1     ← 内置: NDV 估算
├── deletion-vector-v1               ← 内置: 删除向量 (V3)
│
├── com.iceberg-index.bloom-v1       ← 新增: 文件组级 Bloom Filter
├── com.iceberg-index.bitmap-v1      ← 新增: 文件内行级 Bitmap 索引
├── com.iceberg-index.btree-v1       ← 新增: Row Group 级 BTree 索引
├── com.iceberg-index.zonemap-v1     ← 新增: Row Group 级 Zone Map
│
├── com.iceberg-index.filemap-v1     ← 新增: 索引文件映射元数据
├── com.iceberg-index.rowmap-v1      ← 新增: 行地址重映射表
└── com.iceberg-index.manifest-v1    ← 新增: 索引清单 (索引的索引)
```

### 5.2 索引能力矩阵

| Blob Type    | 粒度        | 过滤能力            | 回表粒度        | 适用列基数  | 索引大小估算          |
| ------------ | --------- | --------------- | ----------- | ------ | --------------- |
| `bloom-v1`   | 文件组       | EQ, IN          | 文件级         | >1000  | N×1 byte        |
| `bitmap-v1`  | 文件内行级     | EQ, IN, IS_NULL | 行级(精确)      | <10000 | N×distinct×1bit |
| `btree-v1`   | Row Group | Range, EQ       | Row Group 级 | 任意     | N×log(N)        |
| `zonemap-v1` | Row Group | Range           | Row Group 级 | 任意     | RG×16 bytes     |

## 6. 文件级索引映射 Puffin 结构

### 6.1 设计目标

将一个 Bloom Filter（或类似文件级索引）映射到一组具体的 Parquet 文件。

### 6.2 Blob Metadata 结构

```json
{
  "blobs": [
    {
      "type": "com.iceberg-index.bloom-v1",
      "fields": [1],
      "snapshot-id": 8027658604211071520,
      "sequence-number": 1,
      "offset": 4,
      "length": 12582912,
      "compression-codec": "zstd",
      "properties": {
        "fpp": "0.01",
        "num-hash-funcs": "7",
        "num-elements": "50000000",
        "indexed-files-count": "5000",
        "referenced-files": "s3://bucket/data/part-00001.parquet,s3://bucket/data/part-00002.parquet,...",
        "referenced-files-hash": "sha256:abc123..."
      }
    }
  ]
}
```

### 6.3 关键 Properties 说明

| Property                | 类型     | 必需  | 说明                               |
| ----------------------- | ------ | --- | -------------------------------- |
| `fpp`                   | string | ✅   | 误判率 (False Positive Probability) |
| `num-hash-funcs`        | string | ✅   | 哈希函数数量                           |
| `num-elements`          | string | ✅   | 索引覆盖的总行数                         |
| `indexed-files-count`   | string | ✅   | 覆盖的文件数量                          |
| `referenced-files`      | string | ✅   | 覆盖的文件路径列表（逗号分隔，或使用文件范围表示）        |
| `referenced-files-hash` | string | ✅   | 文件列表的哈希（用于快速校验）                  |

### 6.4 文件列表的紧凑表示

对于覆盖大量文件的情况（如 10,000+ 文件），全路径列表会过大。采用**文件范围表示**：

```
# 紧凑格式: 使用 manifest 中的文件序号范围
referenced-files-format: "manifest-range"
referenced-files: "manifest:snap-xxx-1-xxx.avro|file_range:5-5004"

# 或使用 Bloom Filter 自身判断某文件是否被覆盖
# (通过单独的 filemap-v1 blob)
```

### 6.5 文件级索引的 Blob 数据格式

```
bloom-v1 Blob 二进制布局:
┌──────────────────────────────────────────────────────────┐
│  Header (24 bytes)                                       │
│  ├── magic:     0xB100 (2 bytes, "B1")                   │
│  ├── version:   1 (2 bytes)                              │
│  ├── num_hashes: 7 (4 bytes LE)                          │
│  ├── bit_size:  100663296 (8 bytes LE)                   │
│  └── num_elements: 50000000 (8 bytes LE)                 │
├──────────────────────────────────────────────────────────┤
│  Bitset Data                                             │
│  └── ((bit_size + 63) / 64) × 8 bytes                   │
│      即 12,582,912 bytes (约 12MB)                       │
└──────────────────────────────────────────────────────────┘
```

## 7. Row Group 级索引映射 Puffin 结构

### 7.1 设计目标

将索引颗粒度细化到 Parquet 文件的 Row Group 级别。

### 7.2 Row Group 寻址方案

```
Parquet 文件: part-00001.parquet
┌─────────────────────────────────────────────┐
│ Row Group 0: rows 0 - 1023                  │  ← rg_index = 0
│ Row Group 1: rows 1024 - 2047               │  ← rg_index = 1
│ Row Group 2: rows 2048 - 3071               │  ← rg_index = 2
│ ...                                         │
│ Row Group N: rows N*1024 - (N+1)*1024-1     │
└─────────────────────────────────────────────┘

RowAddress = (file_path, rg_index, row_offset_within_rg)
             → 编码为 128-bit:
               file_id (32 bits) | rg_index (16 bits) | row_offset (16 bits) | reserved (64 bits)
```

### 7.3 BTree 索引 Blob 结构

```
com.iceberg-index.btree-v1 Blob 二进制布局:
┌──────────────────────────────────────────────────────────┐
│  File Manifest Section (文件→RG 映射表)                    │
│  ├── num_files:       5000 (4 bytes LE)                  │
│  └── for each file:                                       │
│       ├── file_path_hash:  u64 (8 bytes)                  │
│       ├── file_start_rg:   u16 (2 bytes)  ← 该文件第一个RG│
│       ├── file_rg_count:   u16 (2 bytes)                  │
│       └── file_path_len:   u16, file_path (变长)          │
├──────────────────────────────────────────────────────────┤
│  BTree Page Table (页表 — 常驻内存)                        │
│  ├── num_pages:       8192 (4 bytes LE)                  │
│  └── for each page:                                       │
│       ├── min_value:   (变长, 列类型决定)                  │
│       ├── max_value:   (变长, 列类型决定)                  │
│       └── page_offset: u32 (4 bytes LE, 数据页内的偏移)    │
├──────────────────────────────────────────────────────────┤
│  BTree Data Pages (数据页 — 按需从磁盘加载)                 │
│  └── for each page:                                       │
│       ├── num_entries: u16 (2 bytes)                     │
│       └── [entry] × num_entries:                          │
│            ├── value:      (变长, 排序的键)                │
│            └── row_addr:   u64 (8 bytes, RowAddress)      │
│                └── 编码: file_id(32) | rg_idx(16) |       │
│                          row_off(16)                      │
└──────────────────────────────────────────────────────────┘
```

### 7.4 BTree 查询流程

```
查询: WHERE age BETWEEN 25 AND 35

Step 1: 加载 Page Table → 内存 (常驻, O(log N_pages) 查找)
        → 确定候选页: [page_3, page_4, page_5]

Step 2: 按需加载候选页数据
        → 读取 page_3: 找到匹配的 (value, row_addr) 对

Step 3: 解析 row_addr → (file_path, rg_index, row_offset)
        → row_addr = 0x0005_0003_0042
          = file_id=5, rg_index=3, row_offset=66

Step 4: 只读取 part-00005.parquet 的 Row Group 3, Row 66
        → 使用 Parquet 的 ColumnIndex/OffsetIndex 定位
```

## 8. 行级索引映射 Puffin 结构（Bitmap）

### 8.1 与 Iceberg V3 删除向量的对比

| 维度                   | V3 deletion-vector-v1 | com.iceberg-index.bitmap-v1 |
| -------------------- | --------------------- | --------------------------- |
| 用途                   | 标记删除的行                | 标记特定值的行                     |
| 映射方式                 | 每个文件一个 bitmap         | 每个值一个 bitmap                |
| Blob 数量              | 每个数据文件一个 blob         | 每个列一个 blob (含多个值)           |
| referenced-data-file | 必需                    | 可选 (blob 内部管理映射)            |
| snapshot-id          | -1                    | 实际快照 ID                     |

### 8.2 Bitmap 索引 Blob 结构

```
com.iceberg-index.bitmap-v1 Blob 二进制布局:
┌──────────────────────────────────────────────────────────┐
│  Header                                                   │
│  ├── magic:           0xB200 (2 bytes, "B2")             │
│  ├── version:         1 (2 bytes)                        │
│  ├── num_values:      128 (4 bytes LE)  ← 不同值的数量    │
│  ├── total_rows:      50000000 (8 bytes LE)              │
│  └── compression:     1 (1 byte, 0=none, 1=Roaring)      │
├──────────────────────────────────────────────────────────┤
│  Value Directory (值目录 — 用于二分查找)                    │
│  └── for each value:                                      │
│       ├── value_hash:     u64 (8 bytes, XXH64 哈希)       │
│       ├── value_len:      u16 (2 bytes)                   │
│       ├── value_data:     (变长, 实际值)                    │
│       ├── bitmap_offset:  u32 (4 bytes, Bitmap 区域偏移)   │
│       └── bitmap_length:  u32 (4 bytes)                   │
├──────────────────────────────────────────────────────────┤
│  File Address Mapping (文件地址映射表)                      │
│  ├── num_files:       5000 (4 bytes LE)                  │
│  └── for each file:                                       │
│       ├── file_id:         u32 (4 bytes, 从0开始的序号)     │
│       ├── file_path_hash:  u64 (8 bytes)                  │
│       ├── file_path_len:   u16, file_path_str (变长)       │
│       ├── base_row_offset: u64 (8 bytes, 该文件的起始行号)    │
│       └── row_count:       u32 (4 bytes)                  │
├──────────────────────────────────────────────────────────┤
│  Bitmap Data Section (位图数据区)                           │
│  └── for each value:                                      │
│       └── Roaring Bitmap (序列化, 可变长度)                 │
│           └── 位图中的偏移 = file_row_address               │
│               = base_row_offset[file] + row_offset         │
│           该 bitmap 标记了"值为 X 的行有哪些"                  │
└──────────────────────────────────────────────────────────┘
```

### 8.3 Bitmap 索引的回表实现

```c
/**
 * Bitmap 索引回表 — 将全局行号映射到具体的 Parquet 文件行
 *
 * 核心数据结构: FileAddressMapping
 *   - 将每个文件的 base_row_offset 记录在案
 *   - 全局行号 global_row_id → (file_path, file_row_index)
 */
typedef struct {
    uint32_t file_id;           // 文件序号
    uint64_t file_path_hash;    // 路径哈希 (快速比较)
    char    *file_path;         // 完整路径
    uint64_t base_row_offset;   // 该文件的第一行对应的全局行号
    uint32_t row_count;         // 该文件的行数
} file_addr_entry_t;

typedef struct {
    file_addr_entry_t *entries;
    size_t             entry_count;
    // 加速查找: 按 base_row_offset 排序, 二分查找
    uint64_t          *base_offsets_sorted;  // 二分查找索引
} file_address_map_t;

/**
 * 核心回表函数: 全局行号 → (file_path, file_row_index)
 */
puffin_status_t bitmap_row_lookup(
    const file_address_map_t *map,
    uint64_t                   global_row_id,
    char                     **out_file_path,
    uint32_t                  *out_row_index)
{
    // Step 1: 二分查找包含该行号的文件
    //    条件: base_row_offset[f] <= global_row_id
    //         < base_row_offset[f] + row_count[f]
    size_t lo = 0, hi = map->entry_count;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (map->entries[mid].base_row_offset <= global_row_id) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }

    if (lo == 0) return PUFFIN_ERR_NOT_FOUND;
    size_t file_idx = lo - 1;

    file_addr_entry_t *entry = &map->entries[file_idx];
    uint64_t local_offset = global_row_id - entry->base_row_offset;

    if (local_offset >= entry->row_count)
        return PUFFIN_ERR_NOT_FOUND;

    *out_file_path = entry->file_path;
    *out_row_index = (uint32_t)local_offset;
    return PUFFIN_OK;
}

/**
 * 批量回表 — 将一组全局行号转换为 Parquet 文件读取计划
 *
 * 输出: 按文件分组的行号列表, 可直接生成 ScanTask
 */
typedef struct {
    char      *file_path;
    uint32_t  *row_indices;    // 该文件中需要读取的行号
    size_t     row_count;
} file_read_plan_t;

puffin_status_t bitmap_batch_row_lookup(
    const file_address_map_t *map,
    const uint64_t           *global_row_ids,
    size_t                    count,
    file_read_plan_t        **out_plans,
    size_t                   *out_plan_count)
{
    // Step 1: 按 file_idx 分组
    //   global_row_id → file_idx → 收集同文件的行号
    //
    // Step 2: 局部行号 = global_row_id - base_row_offset
    //
    // Step 3: 对 Parquet 文件, 行号 → (Row Group index, row_in_rg)
    //   rg_index = local_row / rows_per_rg
    //   row_in_rg = local_row % rows_per_rg
    //
    // Step 4: 生成文件读取计划
    //   只读包含目标行的 Row Group (利用 Parquet 的 OffsetIndex)
}
```

---

# 第三部分：LanceDB 索引设计借鉴

## 9. LanceDB 核心设计模式提炼

### 9.1 Lance 索引系统的六大核心模式

通过深入分析 LanceDB/Lance 的 Rust 源码，提炼出以下六大核心设计模式，可直接借鉴到 Iceberg + Puffin 架构：

```
┌─────────────────────────────────────────────────────────────────────┐
│              LanceDB 索引设计六大核心模式                              │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  模式 1: fragment_bitmap — 索引覆盖范围管理                           │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  每个索引段记录一个 Roaring Bitmap                             │   │
│  │  标记该索引覆盖了哪些 Fragment (数据片段)                        │   │
│  │  → 查询时快速判断: Fragment X 是否有可用索引?                   │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  模式 2: RowAddress = (fragment_id, row_offset) — 稳定行寻址          │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  使用 (fragment_id << 32) | row_offset 编码物理行地址           │   │
│  │  → O(1) 定位到任意行的物理位置                                   │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  模式 3: Fragment Reuse Index — Compaction 行重映射                   │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Compaction 后写轻量级重映射表                                 │   │
│  │  查询时通过重映射表转换旧地址→新地址                             │   │
│  │  → 避免索引全部重建的写放大                                      │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  模式 4: 查询计划拆分 (索引 + 回退)                                      │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  有索引覆盖的 Fragment → 索引加速查询                           │   │
│  │  无索引覆盖的 Fragment → 回退到全表扫描                          │   │
│  │  → 允许索引不完全覆盖 (Incomplete Coverage)                     │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  模式 5: 增量索引更新                                                  │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  新数据追加 → 增量构建索引段 (覆盖新 Fragment)                   │   │
│  │  旧数据不变 → 旧索引段保持不变                                    │   │
│  │  查询时合并所有段的搜索结果                                       │   │
│  │  → 无需全量重建, 支持频繁写入场景                                │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  模式 6: Stable Row ID — 逻辑/物理行地址分离                          │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  索引存储逻辑行 ID (StableRowId)                               │   │
│  │  RowIdIndex: StableRowId → 当前物理 RowAddress                 │   │
│  │  → Compaction 不影响索引有效性                                  │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

## 10. fragment_bitmap → Iceberg 适配

### 10.1 概念映射

| Lance 概念              | Iceberg 等价概念                 | 适配方案                         |
| --------------------- | ---------------------------- | ---------------------------- |
| Fragment              | Parquet Data File            | 每个 Parquet 文件对应一个 fragment   |
| fragment_id           | file_path (或 file_uuid)      | 使用文件路径的哈希作为 file_id          |
| fragment_bitmap       | file_bitmap (Roaring Bitmap) | 存放在 Puffin blob properties 中 |
| Manifest IndexSection | TableMetadata.statistics[]   | 索引发现通过 statistics 字段         |

### 10.2 适配方案：file_index_bitmap

```
Lance 模式:
  IndexMetadata.fragment_bitmap = RoaringBitmap {1, 2, 5, 7, 8}
  → "该索引覆盖 Fragment 1, 2, 5, 7, 8"

Iceberg 适配:
  Puffin Blob properties:
    "indexed-files-bitmap": "<base64 编码的 Roaring Bitmap>"
    "file-id-mapping":     "<blob offset → 文件 ID ↔ 文件路径映射表>"

  或更简单的形式:
    "indexed-file-ids":    "5-100,200-300"  ← 文件序号范围
    "referenced-manifest": "s3://.../manifest-xxx.avro"  ← 从 Manifest 获取文件列表
```

### 10.3 file_bitmap 的实现

```c
/**
 * 文件覆盖位图 — 标记索引覆盖了哪些 Parquet 文件
 *
 * 设计选择: 使用 Roaring Bitmap
 *   - 高效存储稀疏的文件 ID 集合
 *   - 支持快速集合运算 (并集/交集/差集)
 *   - 序列化后体积小
 *
 * 文件 ID 来源:
 *   - 方式 A: 使用 Manifest 中的文件序号 (需保证稳定)
 *   - 方式 B: 使用 file_path 的 XXH64 哈希
 *   - 方式 C: 额外维护 file_id → file_path 映射表
 *
 * 推荐: 方式 C — 显式维护映射表, 最稳定
 */

typedef struct {
    uint32_t    file_id;        // 稳定的文件序号
    uint64_t    file_path_hash; // 路径哈希 (快速查找)
    char       *file_path;      // 完整路径
    int64_t     file_size;      // 文件大小
    int64_t     row_count;      // 行数
} file_id_entry_t;

typedef struct {
    file_id_entry_t *entries;
    size_t           entry_count;
    roaring_t       *indexed_files;  // Roaring Bitmap: 哪些文件被索引覆盖
    int64_t          snapshot_id;    // 创建时的快照 ID
    int64_t          sequence_number;
} index_file_coverage_t;

/**
 * 查询时: 检查文件 X 是否被索引覆盖
 */
bool is_file_indexed(
    const index_file_coverage_t *coverage,
    uint32_t file_id)
{
    return roaring_bitmap_contains(coverage->indexed_files, file_id);
}

/**
 * 文件失效时: 从 bitmap 中移除特定文件
 * (文件被重写或删除后调用)
 */
void invalidate_file_from_index(
    index_file_coverage_t *coverage,
    uint32_t file_id)
{
    roaring_bitmap_remove(coverage->indexed_files, file_id);
}
```

### 10.4 索引发现流程

```
查询: SELECT * FROM t WHERE col = 42

Step 1: 加载 TableMetadata.statistics[]
        → 发现当前快照关联的 Puffin 文件

Step 2: 读取 Puffin Footer
        → 获取 blob-metadata[]
        → 匹配 type + fields

Step 3: 检查 file_bitmap
        对于每个候选文件:
          if (is_file_indexed(bloom_index, file_id)):
              → 使用 Bloom Filter 测试
          else:
              → 回退到全文件扫描 (或其他索引)

Step 4: 决策
        被 Bloom 过滤掉的文件 → CAN_SKIP
        未被过滤或无法判断的文件 → CAN_MATCH
```

## 11. RowAddress 体系 → Iceberg 适配

### 11.1 Lance RowAddress 分析

```
Lance RowAddress 编码 (64-bit):
  ┌──────────────────────┬──────────────────────┐
  │  fragment_id (32bit) │ row_offset (32bit)    │
  └──────────────────────┴──────────────────────┘

  优势:
  - O(1) 行定位: row_addr >> 32 → fragment_id
                 row_addr & 0xFFFFFFFF → row_offset
  - 支持 42 亿 fragments × 42 亿 rows per fragment
  - 直接编码物理位置, 无需查表
```

### 11.2 Iceberg 128-bit RowAddress 设计

由于 Iceberg 使用 Parquet 作为存储格式，没有原生 fragment，需要更丰富的地址编码：

```
Iceberg RowAddress 编码 (128-bit):
┌────────────┬──────────────┬──────────────────┬──────────────────────┐
│file_id     │ rg_index     │ row_in_rg        │ reserved             │
│(32 bits)   │ (16 bits)    │ (16 bits)        │ (64 bits)            │
└────────────┴──────────────┴──────────────────┴──────────────────────┘

  file_id (32 bits):   文件序号 (映射到 file_path)
  rg_index (16 bits):  Parquet Row Group 索引 (最多 65535 RGs per file)
  row_in_rg (16 bits): Row Group 内的行偏移 (最多 65535 rows per RG)
  reserved (64 bits):  保留 (可用于全局行号等扩展)

  → 支持 42 亿文件 × 65535 Row Groups × 65535 行 = 天文数字
  → 编码为 u128 或两个 u64 (方便 C 语言操作)
```

### 11.3 RowAddress ↔ Parquet 物理位置转换

```c
/**
 * Iceberg RowAddress 工具
 */
typedef struct {
    uint64_t high;  // file_id(32) | rg_index(16) | row_in_rg(16)
    uint64_t low;   // reserved (如用作全局行号)
} iceberg_rowaddr_t;

// file_id 的最大值
#define MAX_FILE_ID    0xFFFFFFFFULL
#define MAX_RG_INDEX   0xFFFF
#define MAX_ROW_IN_RG  0xFFFF

// 编码
static inline iceberg_rowaddr_t make_rowaddr(
    uint32_t file_id, uint16_t rg_index, uint16_t row_in_rg) {
    return (iceberg_rowaddr_t){
        .high = ((uint64_t)file_id << 32) |
                ((uint64_t)rg_index << 16) |
                (uint64_t)row_in_rg,
        .low = 0
    };
}

// 解码
static inline uint32_t rowaddr_file_id(iceberg_rowaddr_t addr) {
    return (uint32_t)(addr.high >> 32);
}
static inline uint16_t rowaddr_rg_index(iceberg_rowaddr_t addr) {
    return (uint16_t)((addr.high >> 16) & 0xFFFF);
}
static inline uint16_t rowaddr_row_in_rg(iceberg_rowaddr_t addr) {
    return (uint16_t)(addr.high & 0xFFFF);
}

/**
 * RowAddress → Parquet 物理行号
 *
 * Parquet 文件中行的物理位置:
 *   global_row_in_file = rg_index * rows_per_rg + row_in_rg
 *
 * 然后利用 Parquet 的 OffsetIndex 定位到具体的 Page
 */
static inline uint64_t rowaddr_to_parquet_row(iceberg_rowaddr_t addr) {
    return (uint64_t)rowaddr_rg_index(addr) * 1024  // 假设 1024 rows/RG
           + rowaddr_row_in_rg(addr);
}
```

### 11.4 RowAddress → 文件路径 映射表

```c
/**
 * file_id → file_path 映射表
 *
 * 存放在独立的 Puffin Blob (type: com.iceberg-index.filemap-v1) 中
 * 或作为每个索引 Blob 的 header 部分
 */
typedef struct {
    uint32_t file_id;
    uint64_t file_path_hash;     // XXH64(file_path)
    char     file_path[1024];    // 完整路径 (或相对路径)
    int64_t  file_size;          // 文件大小
    uint32_t row_count;          // 总行数
    uint16_t rg_count;           // Row Group 数量
    uint16_t rows_per_rg;       // 每 RG 行数
} file_info_t;

typedef struct {
    file_info_t *files;
    size_t       file_count;
    // 加速查找: 哈希表 (file_id → index)
    // 查找 file_id → files[hash_table[file_id]]
} file_registry_t;
```

## 12. Fragment Reuse Index → Parquet 文件重写适配

### 12.1 问题重述

Lance 的 Fragment Reuse Index (OFR Index) 解决了一个核心问题：**Compaction 后如何让旧索引继续工作**。

Iceberg 面临同样的问题：

- 数据文件被 Compaction 重写 (F1+F2 → F3)
- 旧文件 F1, F2 的索引用 RowAddress 指向 (F1, row_x)
- 新文件 F3 的物理行位置完全不同
- 如何避免索引全部重建？

### 12.2 适配方案：File Rewrite Index

借鉴 Lance 的 OFR Index 设计，为 Iceberg 创建 **文件重写索引 (File Rewrite Index)**：

```
┌─────────────────────────────────────────────────────────────────────┐
│                  File Rewrite Index 设计                              │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  Compaction 前:                                                      │
│    Data Files:   F1.parquet (1000 rows), F2.parquet (500 rows)       │
│    Index:        覆盖 F1, F2 的 Bloom Filter                          │
│    Index 内部:   行地址 = (F1, row_x) 或 (F2, row_y)                 │
│                                                                      │
│  Compaction 后:                                                      │
│    Data Files:   F3.parquet (1500 rows)  ← F1+F2 合并               │
│    Index:        仍然指向 (F1, row_x), (F2, row_y)  ← 地址失效!      │
│                                                                      │
│  File Rewrite Index:                                                 │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Puffin Blob: com.iceberg-index.rewritemap-v1                │   │
│  │                                                               │   │
│  │  version: 1                                                   │   │
│  │  source_files: ["part-001.parquet", "part-002.parquet"]       │   │
│  │  target_file:  "part-003.parquet"                             │   │
│  │                                                               │   │
│  │  Row Mapping (压缩格式):                                       │   │
│  │  ┌─────────────────┬───────────────────┐                     │   │
│  │  │ Old RowAddress  │ New RowAddress    │                     │   │
│  │  ├─────────────────┼───────────────────┤                     │   │
│  │  │ F1, row 0      │ F3, row 0         │                     │   │
│  │  │ F1, row 1      │ F3, row 1         │                     │   │
│  │  │ ...             │ ...               │                     │   │
│  │  │ F1, row 999    │ F3, row 999       │                     │   │
│  │  │ F2, row 0      │ F3, row 1000      │                     │   │
│  │  │ ...             │ ...               │                     │   │
│  │  │ F2, row 499    │ F3, row 1499      │                     │   │
│  │  └─────────────────┴───────────────────┘                     │   │
│  │                                                               │   │
│  │  存储优化: 使用区间映射 (Range Map) 代替逐行映射                │   │
│  │  ┌───────────────────────────────────────────────────────┐   │   │
│  │  │ [F1, 0..999]    → [F3, 0..999]        (连续映射)      │   │   │
│  │  │ [F2, 0..499]    → [F3, 1000..1499]    (连续映射)      │   │   │
│  │  └───────────────────────────────────────────────────────┘   │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
│  查询时:                                                              │
│    1. 旧索引返回 (F1, row 42)                                       │
│    2. 检查 Rewrite Index:                                            │
│       F1 已被重写到 F3                                                │
│       查找映射: (F1, 42) → (F3, 42)                                  │
│    3. 使用新地址读取 F3.parquet 的 row 42                            │
│                                                                      │
│  异步重映射 (后台):                                                    │
│    1. 加载旧索引                                                       │
│    2. 遍历索引中的所有 RowAddress                                      │
│    3. 通过 Rewrite Index 转换为新地址                                   │
│    4. 写入新的索引文件                                                  │
│    5. 更新 TableMetadata.statistics[]                                 │
│    6. 删除 Rewrite Index 条目 (已完成重映射)                            │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### 12.3 File Rewrite Index 的 Puffin Blob 结构

```json
{
  "blobs": [
    {
      "type": "com.iceberg-index.rewritemap-v1",
      "fields": [],
      "snapshot-id": 8027658604211071521,
      "sequence-number": 2,
      "offset": 4096,
      "length": 2048,
      "compression-codec": "lz4",
      "properties": {
        "rewrite-type": "compaction",
        "source-files": "s3://.../part-001.parquet,s3://.../part-002.parquet",
        "target-files": "s3://.../part-003.parquet",
        "affected-indexes": "com.iceberg-index.bloom-v1:uuid-abc123,com.iceberg-index.bitmap-v1:uuid-def456"
      }
    }
  ]
}
```

### 12.4 Rewrite Index 的二进制格式

```
com.iceberg-index.rewritemap-v1 二进制布局:
┌──────────────────────────────────────────────────────────┐
│  Header                                                   │
│  ├── magic:           0x5200 (2 bytes, "RM")             │
│  ├── version:         1 (2 bytes)                        │
│  ├── num_mappings:    2 (4 bytes LE)  ← 几个映射段       │
│  └── flags:           0 (4 bytes)      ← 保留            │
├──────────────────────────────────────────────────────────┤
│  Mapping Entries (映射条目 — 使用区间表示)                  │
│  └── for each mapping:                                    │
│       ├── source_file_hash:  u64 (8 bytes)               │
│       ├── source_start_row:  u32 (4 bytes)               │
│       ├── source_end_row:    u32 (4 bytes)               │
│       ├── target_file_hash:  u64 (8 bytes)               │
│       ├── target_start_row:  u32 (4 bytes)               │
│       └── source/target 文件路径: (变长字符串区域)          │
│           ├── source_file_path_len: u16                  │
│           ├── source_file_path:    (变长)                 │
│           ├── target_file_path_len: u16                  │
│           └── target_file_path:    (变长)                 │
└──────────────────────────────────────────────────────────┘
```

**区间映射的优化**：在典型的 Compaction 场景中（文件合并不改变行顺序），映射是连续的区间，用区间表示比逐行映射紧凑数千倍。

```
# 紧凑表示 (仅 52 bytes per mapping):
[F1, 0..999] → [F3, 0..999]       # 一行映射
[F2, 0..499] → [F3, 1000..1499]   # 一行映射

# 逐行表示 (1500 × 20 bytes = 30KB):
(F1, 0) → (F3, 0), (F1, 1) → (F3, 1), ...  # 1500行
```

## 13. 查询计划拆分 → Iceberg Scanner 适配

### 13.1 Lance 查询计划拆分回顾

Lance 的核心查询模式是"索引 + 回退"：

```
Scanner.split_plan():
  fragments[] ← 所有存活 Fragment
  indexable ← fragments ∩ index.fragment_bitmap  // 可走索引
  fallback  ← fragments \ index.fragment_bitmap  // 回退扫描

  plan = Union(
    IndexScan(index, indexable),   // 索引加速子计划
    FullScan(fallback)             // 回退全扫描子计划
  )
```

### 13.2 Iceberg Scanner 适配

```c
/**
 * Iceberg 适配: 索引感知的 Scanner
 *
 * 将候选文件列表拆分为三个子集, 生成混合查询计划
 */
typedef enum {
    SCAN_INDEX_BLOOM,     // Bloom Filter 加速
    SCAN_INDEX_BITMAP,    // Bitmap 精确行定位
    SCAN_INDEX_BTREE,     // BTree Row Group 级过滤
    SCAN_MANIFEST_STATS,  // Manifest min/max 统计裁剪
    SCAN_FALLBACK,        // 无索引可用, 全文件扫描
} scan_method_t;

typedef struct {
    char            *file_path;
    scan_method_t    method;
    // 索引加速的参数
    void            *index_state;       // 已加载的索引
    uint32_t        *target_row_ids;    // Bitmap 指定的精确行号
    size_t           target_row_count;
    // Row Group 级过滤
    uint16_t        *target_rgs;        // BTree 指定的 Row Group
    size_t           target_rg_count;
} file_scan_plan_t;

/**
 * 索引感知的扫描计划生成
 */
puffin_status_t puffin_build_index_aware_scan_plan(
    const data_file_t           *candidate_files,
    size_t                       candidate_count,
    const expression_t          *where_clause,
    const puffin_file_info_t     puffin_files[],   // 可用的 Puffin 文件
    size_t                       puffin_count,
    file_scan_plan_t           **out_plans,
    size_t                      *out_plan_count)
{
    // Step 1: 提取谓词并匹配索引
    indexable_predicate_t preds[64];
    size_t pred_count = puffin_extract_indexable_predicates(
        where_clause, preds, 64);

    // Step 2: 对每个候选文件确定最佳扫描方式
    file_scan_plan_t *plans = calloc(candidate_count, sizeof(*plans));

    for (size_t i = 0; i < candidate_count; i++) {
        plans[i].file_path = candidate_files[i].file_path;

        // 优先级: Bitmap > BTree > Bloom > Manifest Stats > Fallback
        scan_method_t best_method = SCAN_FALLBACK;

        // 检查 Bitmap 索引 (行级精确过滤)
        if (has_bitmap_index(puffin_files, puffin_count,
                             candidate_files[i], preds, pred_count)) {
            best_method = SCAN_INDEX_BITMAP;
            // 还可以获取精确行号
            // bitmap_get_matching_rows(index, preds, &target_row_ids);
            goto assign_method;
        }

        // 检查 BTree (Row Group 级)
        if (has_btree_index(puffin_files, puffin_count,
                            candidate_files[i], preds, pred_count)) {
            best_method = SCAN_INDEX_BTREE;
            goto assign_method;
        }

        // 检查 Bloom Filter (文件级)
        if (has_bloom_index(puffin_files, puffin_count,
                            candidate_files[i], preds, pred_count)) {
            best_method = SCAN_INDEX_BLOOM;
            goto assign_method;
        }

        // 检查 Manifest 统计
        if (manifest_stats_can_prune(candidate_files[i], preds, pred_count)) {
            best_method = SCAN_MANIFEST_STATS;
            goto assign_method;
        }

assign_method:
        plans[i].method = best_method;
    }

    *out_plans = plans;
    *out_plan_count = candidate_count;
    return PUFFIN_OK;
}

/**
 * 执行混合扫描
 */
puffin_status_t puffin_execute_hybrid_scan(
    file_scan_plan_t *plans,
    size_t            plan_count,
    record_batch_t  **out_results)
{
    // Step 1: 分组 — 按扫描方式分组, 同类批量处理
    //
    // Step 2: 并行执行
    //   - Bitmap 组: 精确行定位 → 只读目标 Page → 输出
    //   - BTree 组:   定位 Row Group → 读目标 RG → 过滤 → 输出
    //   - Bloom 组:   Bloom 测试 → CAN_SKIP(跳过) / CAN_MATCH(全读后过滤)
    //   - Manifest 组: min/max 测试 → 跳过 / 全读
    //   - Fallback 组: 全文件扫描
    //
    // Step 3: 合并所有组的输出 → Union

    return PUFFIN_OK;
}
```

### 13.3 混合查询计划示意

```
SELECT * FROM t WHERE city = 'Beijing' AND age BETWEEN 25 AND 35

查询计划 (混合):
═══════════════════════════════════════════════════════

  Union
  ├── BitmapScan (city='Beijing', files=3,9,15)
  │   └── 只读 Bitmap 指定的行 → 直接输出匹配行
  │
  ├── BTreeRange (age∈[25,35], files=1,2,5,7,8)
  │   └── 定位目标 Row Groups → 读 RG → 过滤 → 输出
  │
  ├── BloomFilter (city='Beijing', files=4,6,10,11,12)
  │   └── Bloom 测试:
  │       ├── files 4,11 → CAN_SKIP (Bloom: 确定不存在)
  │       └── files 6,10,12 → CAN_MATCH → 全读后过滤
  │
  ├── ManifestStats (age∈[25,35], files=13,14)
  │   └── min/max 测试:
  │       ├── file 13 → max(age)=20 < 25 → SKIP
  │       └── file 14 → min(age)=10, max(age)=60 → 全读
  │
  └── FullScan (files=16,17,18)  ← 无任何索引覆盖
      └── 全文件扫描 + 表达式过滤

  结果: 10000 候选文件 → 实际只需重度读取 ~30 个文件
```

---

# 第四部分：完整设计方案

## 14. 端到端架构设计

```
┌─────────────────────────────────────────────────────────────────────┐
│          Iceberg + Puffin 索引管理端到端架构                           │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │                  TableMetadata Layer                          │   │
│  │  ┌────────────────────────────────────────────────────────┐  │   │
│  │  │  statistics[]  → 发现所有 Puffin 文件                     │  │   │
│  │  │  ├── Puffin A: Bloom Filter (文件 1-5000, col=1)         │  │   │
│  │  │  ├── Puffin B: Bitmap Index (文件 1-5000, col=2)        │  │   │
│  │  │  ├── Puffin C: BTree Index (文件 100-200, col=3)        │  │   │
│  │  │  ├── Puffin D: Rewrite Map (F1+F2→F3 重映射)            │  │   │
│  │  │  └── Puffin E: File Registry (file_id→path 映射表)      │  │   │
│  │  └────────────────────────────────────────────────────────┘  │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                              │                                       │
│  ┌───────────────────────────▼──────────────────────────────────┐   │
│  │                  Puffin File Layer                            │   │
│  │                                                                │   │
│  │  Puffin A (Bloom):                    Puffin B (Bitmap):       │   │
│  │  ┌──────────────────────────┐        ┌──────────────────────┐ │   │
│  │  │ Blob: bloom-v1           │        │ Blob: bitmap-v1      │ │   │
│  │  │ ├── Bloom Filter BitSet  │        │ ├── Value Directory   │ │   │
│  │  │ └── properties:          │        │ ├── File Address Map  │ │   │
│  │  │     file_bitmap: {1..5000}│       │ └── Bitmap Section    │ │   │
│  │  └──────────────────────────┘        └──────────────────────┘ │   │
│  │                                                                │   │
│  │  Puffin D (Rewrite):                 Puffin E (Registry):      │   │
│  │  ┌──────────────────────────┐        ┌──────────────────────┐ │   │
│  │  │ Blob: rewritemap-v1      │        │ Blob: filemap-v1     │ │   │
│  │  │ ├── [F1,0..999]→[F3,0]   │        │ ├── file_id→path     │ │   │
│  │  │ └── [F2,0..499]→[F3,1000]│        │ └── 全局行号映射      │ │   │
│  │  └──────────────────────────┘        └──────────────────────┘ │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                              │                                       │
│  ┌───────────────────────────▼──────────────────────────────────┐   │
│  │                  Data File Layer (Parquet)                     │   │
│  │                                                                │   │
│  │  part-00001.parquet  part-00002.parquet  ...  part-05000.parquet│
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

## 15. Puffin 文件目录结构

```
warehouse/db/table/
├── metadata/
│   ├── v10.metadata.json              ← 表元数据 (含 statistics[])
│   ├── snap-xxx-10-xxx.avro           ← Manifest List
│   ├── manifest-xxx.avro              ← Manifest File
│   └── snap-xxx-10-abc.puffin         ← Puffin: Bloom + Bitmap 索引
│
├── data/
│   ├── part-00001.parquet
│   ├── part-00002.parquet
│   └── ...
│
└── puffin/                             ← 可选: 独立 Puffin 目录
    ├── indices/                        ← 索引 Puffin 文件
    │   ├── bloom_col1_snap10.puffin
    │   ├── bitmap_col2_snap10.puffin
    │   └── btree_col3_snap10.puffin
    ├── maps/                           ← 映射表 Puffin 文件
    │   ├── filemap_snap10.puffin       ← file_id ↔ file_path
    │   └── rewritemap_snap10_to_11.puffin
    └── registry.puffin                 ← 索引注册表 (索引的索引)
```

## 16. 关键数据结构定义

### 16.1 索引注册表 Blob

```json
{
  "blobs": [
    {
      "type": "com.iceberg-index.manifest-v1",
      "fields": [],
      "snapshot-id": 8027658604211071520,
      "sequence-number": 1,
      "offset": 4,
      "length": 4096,
      "compression-codec": "none",
      "properties": {
        "description": "索引注册表 — 记录所有活跃索引的元信息",
        "version": "1"
      }
    }
  ]
}
```

注册表 Blob 的二进制内容：

```
com.iceberg-index.manifest-v1 二进制:
┌──────────────────────────────────────────────────────────┐
│  num_indexes: 3 (4 bytes LE)                            │
│                                                          │
│  Index 1:                                                │
│  ├── index_uuid:      16 bytes                           │
│  ├── index_type:      "com.iceberg-index.bloom-v1"       │
│  ├── puffin_path:     "puffin/indices/bloom_col1.puffin" │
│  ├── fields:          [1]                                │
│  ├── snapshot_id:     8027658604211071520                │
│  ├── covered_files:   Roaring Bitmap                     │
│  ├── status:          0 (0=active, 1=stale, 2=rebuilding)│
│  └── created_at:      1718000000000                      │
│                                                          │
│  Index 2:                                                │
│  ├── ... (bitmap_col2)                                   │
│                                                          │
│  Index 3:                                                │
│  └── ... (btree_col3)                                    │
└──────────────────────────────────────────────────────────┘
```

### 16.2 索引状态机

```
索引生命周期状态机:
═══════════════════════════════════

    ┌──────────┐     build      ┌──────────┐
    │ CREATING │───────────────>│  ACTIVE  │
    └──────────┘                └────┬─────┘
                                    │
                    ┌───────────────┼───────────────┐
                    │               │               │
                    ▼               ▼               ▼
              ┌──────────┐  ┌──────────┐  ┌──────────────┐
              │  STALE   │  │REMAPPING │  │  REBUILDING  │
              │(部分失效) │  │(文件重写) │  │  (全量重建)   │
              └────┬─────┘  └────┬─────┘  └──────┬───────┘
                   │             │               │
                   └─────────────┼───────────────┘
                                 │
                                 ▼
                           ┌──────────┐
                           │ DELETED  │
                           └──────────┘
```

## 17. 索引生命周期管理

### 17.1 创建流程

```
ANALYZE TABLE → 索引创建:
═══════════════════════════════════

Step 1: 确定目标文件
  files[] ← 当前快照的所有数据文件

Step 2: 构建索引
  for each target_column:
    ├── 选择索引类型 (根据列基数、查询模式)
    ├── 读取列数据 → 构建索引结构
    └── 记录 file_bitmap (覆盖的文件集合)

Step 3: 写入 Puffin 文件
  ├── 索引 Blob 序列化 → PuffinWriter.add_blob()
  ├── File Registry Blob → add_blob()
  └── PuffinWriter.finish()

Step 4: 注册到 TableMetadata
  -> 更新 TableMetadata.statistics[]
  -> 添加快照关联
  -> Commit
```

### 17.2 增量更新流程

```
新数据写入 → 增量索引更新:
═══════════════════════════════════

Step 1: 识别新文件
  delta_files[] ← 新快照 - 旧快照的数据文件

Step 2: 构建增量索引
  for each index in registry:
    if index covers delta_files 的部分列:
      ├── 读取 delta_files 的列数据
      ├── 加载现有索引
      ├── 合并 (merge) 增量数据
      └── 写入新索引文件

Step 3: 更新索引注册表
  ├── 新索引的 file_bitmap = 旧_bitmap ∪ delta_file_ids
  ├── 旧索引标记为 STALE (部分)
  └── 更新 TableMetadata.statistics[]
```

### 17.3 Compaction 后处理

```
Compaction 触发 → 索引维护:
═══════════════════════════════════

Step 1: 检测重写文件
  old_files[] ← 被 Compaction 删除的文件
  new_file  ← 合并后的新文件

Step 2: 创建 Rewrite Map
  对于每个被影响的索引:
    ├── 创建 rewritemap-v1 Blob
    │   └── 记录 old_file_rows → new_file_rows 映射
    ├── 从索引的 file_bitmap 中移除 old_file_ids
    └── 索引状态 → REMAPPING

Step 3: 查询时自动重映射
  index 返回 old RowAddress
    → Rewrite Map 转译
    → new RowAddress
    → 读取新文件的正确行

Step 4: 异步后台重映射
  后台任务:
    ├── 加载受影响索引
    ├── 遍历所有 RowAddress
    ├── 通过 Rewrite Map 转换为新地址
    ├── 写入新索引文件
    ├── 更新索引注册表 (file_bitmap 添加 new_file_id)
    └── 删除 Rewrite Map (已不再需要)
```

### 17.4 索引清理策略

```
索引垃圾回收:
═══════════════════════════════════

触发条件:
  - 索引 file_bitmap 为空 (覆盖的所有文件都已删除)
  - 索引对应的 Snapshot 已过期 (超过 TTL)
  - 索引被全量重建后的旧版本

清理流程:
  1. 标记索引为 DELETED
  2. 从 TableMetadata.statistics[] 中移除
  3. 删除 Puffin 文件 (或标记为可删除)
  4. Commit 元数据变更
```

---

## 附录

### A. Lance vs Iceberg 索引设计对照表

| 设计维度              | Lance                             | Iceberg (当前) | Iceberg + Puffin (本文方案)               |
| ----------------- | --------------------------------- | ------------ | ------------------------------------- |
| **索引存储**          | `_indices/` 目录                    | 无            | Puffin 文件 (`.puffin`)                 |
| **索引发现**          | Manifest IndexSection             | 无            | TableMetadata.statistics[]            |
| **覆盖范围管理**        | fragment_bitmap (Roaring)         | 无            | file_bitmap (Roaring)                 |
| **行寻址**           | RowAddress (fragment_id, offset)  | 文件路径 + 行偏移   | 128-bit RowAddress (file_id, rg, row) |
| **稳定行 ID**        | StableRowID (u64)                 | 无            | 文件内行号 + Rewrite Map                   |
| **Compaction 处理** | OFR Index (Fragment Reuse)        | 全量重写         | File Rewrite Index (rewritemap-v1)    |
| **查询计划拆分**        | IndexScan + FullScan              | 无            | Bitmap/BTree/Bloom/Manifest/Fallback  |
| **增量索引**          | 支持 (新 Fragment → 新 Index Segment) | 需全量重建        | 支持 (新文件 → 新 Blob)                     |
| **索引合并**          | optimize() 合并 Index Segment       | —            | 后台异步合并 Puffin 文件                      |
| **垃圾回收**          | 基于 Manifest 版本引用                  | —            | 基于 Snapshot TTL + file_bitmap 有效性     |

### B. 完整回表链路时序图

```
SELECT * FROM t WHERE city = 'Beijing' AND age > 25

═══════════════════════════════════════════════════════════════

  Planner    TableMeta   PuffinFile   IndexCache   ParquetFile   Result
    │            │            │            │            │           │
    │ load meta  │            │            │            │           │
    │───────────>│            │            │            │           │
    │<───────────│            │            │            │           │
    │            │            │            │            │           │
    │ discover index files    │            │            │           │
    │───────────>│            │            │            │           │
    │ statistics[] → bloom + bitmap       │            │           │
    │<───────────│            │            │            │           │
    │            │            │            │            │           │
    │ load Footer              │            │            │           │
    │────────────────────────>│            │            │           │
    │<────────────────────────│            │            │           │
    │  blob-metadata + file_bitmap        │            │           │
    │            │            │            │            │           │
    │ FOR EACH file (10000 candidates):   │            │           │
    │   │        │            │            │            │           │
    │   ├── file has bitmap index?        │            │           │
    │   │   ├── file_id IN bitmap.file_bitmap → YES             │
    │   │   │   │            │            │            │           │
    │   │   │   │ load bitmap blob        │            │           │
    │   │   │   │────────────────────────>│            │           │
    │   │   │   │ bitmap.deserialize()    │            │           │
    │   │   │   │<────────────────────────│            │           │
    │   │   │   │            │            │            │           │
    │   │   │   │ bitmap.evaluate(EQ(city='Beijing'))           │
    │   │   │   │ → row_ids {5, 23, 47}   │            │           │
    │   │   │   │            │            │            │           │
    │   │   │   │ 回表: row_id → (file_path, row_index)        │           │
    │   │   │   │ ├── row_id=5  → part-001.parquet, row 5     │           │
    │   │   │   │ ├── row_id=23 → part-001.parquet, row 23    │           │
    │   │   │   │ └── row_id=47 → part-003.parquet, row 10    │           │
    │   │   │   │            │            │            │           │
    │   │   │   │ 读取精确行 (Page 级定位)    │           │           │
    │   │   │   │────────────────────────────────────>│           │
    │   │   │   │<────────────────────────────────────│           │
    │   │   │   │  rows [5,23,47]  ← 只读了 3 个 Page │           │
    │   │   │   │            │            │            │           │
    │   │   │   应用 age>25 过滤 → 最终 2 行            │           │
    │   │   │            │            │            │           │
    │   ├── file has bloom index?        │            │           │
    │   │   └── bloom.might_contain('Beijing') → CAN_SKIP  ← 跳过! │
    │   │            │            │            │            │           │
    │   ├── file has manifest stats?     │            │           │
    │   │   └── max(age)=20 < 25 → SKIP  ← 跳过!          │           │
    │   │            │            │            │            │           │
    │   └── no index → FullScan         │            │           │
    │                │            │            │            │           │
    │ UNION all results                 │            │           │
    │─────────────────────────────────────────────────────────────>│
    │<─────────────────────────────────────────────────────────────│
    │  Final Result (仅匹配的行)         │            │           │
```

---

> **文档版本**: 1.0 | **日期**: 2026-06-10
> 
> **相关文档**:
> 
> - [Apache Iceberg Puffin C++ 实现分析](./Apache_Iceberg_Puffin_自定义索引_C++实现分析.md)
> - [Apache Iceberg Puffin C 语言实现分析](./Apache_Iceberg_Puffin_自定义索引_C语言实现分析.md)
> - [Puffin 自定义索引创建与扫描流程深度分析](./Puffin_自定义索引_创建与扫描流程深度分析.md)
> - [LanceDB 架构分析](./LanceDB/LanceDB架构分析.md)
> - [Lance 表格式索引功能实现详细解析](./LanceDB/Lance表格式索引功能实现详细解析.md)
> - [Puffin Spec (官方)](https://github.com/apache/iceberg/blob/main/format/puffin-spec.md)
> - [Lance Indices Spec](http://lance.org/format/index/)
> - [Lance Row ID Lineage](https://lance.org/format/table/row_id_lineage/)







# 额外问题

## statistics里的blob metadata和puffin文件里blob metadata不一样吗

好问题。不一样，但高度相关。两者是摘要 vs 原文的关系：

  字段对比

  ┌───────────────────┬────────────────────────────────────┬───────────────────────┐
  │       字段        │     TableMetadata.statistics[]     │ Puffin Footer blobs[] │
  ├───────────────────┼────────────────────────────────────┼───────────────────────┤
  │ type              │ ✅ source-snapshot-id              │ ✅ snapshot-id        │
  ├───────────────────┼────────────────────────────────────┼───────────────────────┤
  │ 快照              │ ✅ source-snapshot-sequence-number │ ✅ sequence-number    │
  ├───────────────────┼────────────────────────────────────┼───────────────────────┤
  │ fields            │ ✅                                 │ ✅                    │
  ├───────────────────┼────────────────────────────────────┼───────────────────────┤
  │ properties        │ ✅ (摘要)                          │ ✅ (完整)             │
  ├───────────────────┼────────────────────────────────────┼───────────────────────┤
  │ offset            │ ❌ 没有                            │ ✅                    │
  ├───────────────────┼────────────────────────────────────┼───────────────────────┤
  │ length            │ ❌ 没有                            │ ✅                    │
  ├───────────────────┼────────────────────────────────────┼───────────────────────┤
  │ compression-codec │ ❌ 没有                            │ ✅                    │
  └───────────────────┴────────────────────────────────────┴───────────────────────┘

  本质区别

  Statistics 里的 blob-metadata —— 索引发现目录，告诉你"有什么"：

  // TableMetadata.statistics[].blob-metadata[]
  {
    "type": "apache-datasketches-theta-v1",
    "source-snapshot-id": 8027658604211071520,
    "fields": [1, 2],
    "properties": {"ndv": "5000000"}
  }
  // ↑ 没有 offset/length/compression — 你无法靠它读取数据

  Puffin Footer 里的 blobs[] —— 物理布局真相，告诉你"在哪读"：

  // Puffin File Footer.blobs[]
  {
    "type": "apache-datasketches-theta-v1",
    "snapshot-id": 8027658604211071520,
    "sequence-number": 1,
    "fields": [1, 2],
    "offset": 4,          // ← 关键！文件内偏移
    "length": 4096,       // ← 关键！压缩后长度
    "compression-codec": "zstd",  // ← 关键！如何解压
    "properties": {"ndv": "5000000"}
  }

  为何这样设计

  查询流程:
  ══════════════════════════════════

  Step 1: 读 TableMetadata.statistics[]  (已在内存/缓存)
          → 发现: "有个 Theta Sketch 覆盖 col 1,2"
          → 知道 puffin 文件路径, footer 大小

  Step 2: 读 Puffin Footer  (一次 IO, 从文件末尾读取 ~1KB)
  // Puffin File Footer.blobs[]
  {
    "type": "apache-datasketches-theta-v1",
    "snapshot-id": 8027658604211071520,
    "sequence-number": 1,
    "fields": [1, 2],
    "offset": 4,          // ← 关键！文件内偏移
    "length": 4096,       // ← 关键！压缩后长度
    "compression-codec": "zstd",  // ← 关键！如何解压
    "properties": {"ndv": "5000000"}
  }

  为何这样设计

  查询流程:
  ══════════════════════════════════

  Step 1: 读 TableMetadata.statistics[]  (已在内存/缓存)
          → 发现: "有个 Theta Sketch 覆盖 col 1,2"
          → 知道 puffin 文件路径, footer 大小

  Step 2: 读 Puffin Footer  (一次 IO, 从文件末尾读取 ~1KB)
          → 获取 offset=4, length=4096, compression=zstd
          → 现在知道"在哪读、读多长、如何解压"

  Step 3: 按 offset+length 读取 Blob 数据
          → fseek(4), fread(4096), zstd_decompress()

  设计意图：

- statistics[] 让你无需打开任何 Puffin 文件就能判断"这个索引我用不用得上"

- Footer 提供物理读取所需的最小信息，且 Footer 本身就很小（~1KB）

- 分离关注点：发现层 (TableMetadata) vs 物理层 (Puffin Footer)
  
  潜在的一致性问题
  
  两者可能不一致（虽然不应该），需要以 Puffin Footer 为准：
  
  // 总是以 Footer 为准！
  puffin_reader_read_footer(reader, &footer);
  // 使用 footer.metadata.blobs[i].offset/length 来读取
  // 不要用 statistics 里的信息来定位数据
  
  这也解释了为什么我之前的文章里把 file_bitmap 信息放在 blob properties 中是对的——因为 properties 在两个地方都有（statistics 里做发现，Footer 里做物理读取时验证）。
