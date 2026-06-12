# LanceDB 索引与 Fragment 关联管理

## 目录
1. [Fragment 概念回顾](#fragment-概念回顾)
2. [索引与 Fragment 的关联机制](#索引与-fragment-的关联机制)
3. [索引覆盖范围 (fragment_bitmap)](#索引覆盖范围-fragment_bitmap)
4. [数据变更对索引的影响](#数据变更对索引的影响)
5. [索引维护策略](#索引维护策略)
6. [LSM MemWAL 路径下的索引维护](#lsm-memwal-路径下的索引维护)
7. [Fragment 合并时的索引处理](#fragment-合并时的索引处理)
8. [索引管理的实际最佳实践](#索引管理的实际最佳实践)

---

## Fragment 概念回顾

### Fragment 是什么

Fragment 是 Lance 中数据的最小组织单元。每次写入操作会创建一个新的 Fragment：

```
版本 1 (初始写入 1000 行):
  fragments: [Fragment_1]     ← ✗ 无索引

版本 2 (追加 500 行):
  fragments: [Fragment_1, Fragment_2]   ← 索引覆盖 Fragment_1

版本 3 (追加 300 行):
  fragments: [Fragment_1, Fragment_2, Fragment_3]  ← 索引覆盖 [1, 2]
```

### Fragment 的生命周期

```
创建阶段:
  Write → 创建新 Fragment → 写入数据文件 → Commit Manifest

增长阶段:
  每次 Append/Add → 创建新 Fragment

优化阶段:
  Compact → 合并小 Fragment → 创建新的合并 Fragment
  Purge → 删除标记为删除的 Fragment

索引阶段:
  Create Index → 扫描所有 Fragment → 训练 → 记录覆盖的 Fragment
```

---

## 索引与 Fragment 的关联机制

### 关联方式

索引通过 Manifest 中的 `fragment_bitmap` 字段来记录它覆盖了哪些 Fragment：

```rust
// Manifest 中的 IndexMetadata (概念)
IndexMetadata {
    uuid: "abc-123",
    name: "vector_index",
    fragment_bitmap: [1, 2, 3],  // 覆盖 Fragment 1, 2, 3
}
```

### 关联的生命周期

```
创建索引时:
  IndexBuilder.await?
    ├─ 扫描所有现有 Fragment
    ├─ 训练索引
    └─ 设置 fragment_bitmap = [all_existing_fragment_ids]

新增数据后:
  table.add(new_data)
    ├─ 创建新 Fragment 4
    └─ 索引的 fragment_bitmap 不变，仍为 [1, 2, 3]

重建索引后:
  table.create_index(replace=true)
    ├─ 扫描 Fragment [1, 2, 3, 4]
    ├─ 重新训练
    └─ 新索引的 fragment_bitmap = [1, 2, 3, 4]
```

### 查询时的行为

```
查询时 Scanner 会:
1. 检查 Manifest 中的索引
2. 对于每个索引:
   - 索引覆盖的 Fragment → 使用索引加速
   - 索引未覆盖的 Fragment → 全量扫描 (flat search)

伪代码:
fn scan_with_index(query_vector) {
    let indexed_frags = fragments.filter(|f| index.covers(f.id));
    let unindexed_frags = fragments.filter(|f| !index.covers(f.id));

    results_from_index = index_search(query_vector, indexed_frags);
    results_from_flat = flat_search(query_vector, unindexed_frags);

    return merge_and_sort(results_from_index, results_from_flat);
}
```

---

## 索引覆盖范围 (fragment_bitmap)

### 统计信息背后的计算

```rust
// 当调用 index_stats() 时，Lance 内部执行:

fn compute_index_stats(index: &IndexMetadata, fragments: &[Fragment]) -> Stats {
    let mut indexed_rows = 0;
    let mut unindexed_rows = 0;

    for fragment in fragments {
        let rows = fragment.physical_rows;
        if index.fragment_bitmap.contains(fragment.id) {
            indexed_rows += rows;    // 被索引覆盖
        } else {
            unindexed_rows += rows;  // 未被索引覆盖
        }
    }

    Stats {
        num_indexed_rows: indexed_rows,
        num_unindexed_rows: unindexed_rows,
    }
}
```

### 覆盖范围场景

```
场景 1: 完全覆盖
  fragments: [1, 2, 3], index covers: [1, 2, 3]
  → num_indexed_rows = total_rows, num_unindexed_rows = 0

场景 2: 部分覆盖
  fragments: [1, 2, 3, 4], index covers: [1, 2, 3]
  → num_indexed_rows = rows[1..3], num_unindexed_rows = rows[4]

场景 3: 空覆盖 (刚创建空索引)
  fragments: [1, 2], index covers: [] (train=false)
  → num_indexed_rows = 0, num_unindexed_rows = total_rows

场景 4: Fragment 被删除
  fragments: [2, 3], index covers: [1, 2, 3] (fragment 1 已删除)
  → index 中的 fragment 1 条目被忽略 (只计算实际存在的 fragment)
  → num_indexed_rows = rows[2..3], num_unindexed_rows = 0 (如果 2,3 都在 bitmap 中)
```

---

## 数据变更对索引的影响

### 场景分析

#### 1. 追加数据 (Add/Append)

```
变更: table.add(new_data)
效果:
  - 创建新 Fragment
  - 索引的 fragment_bitmap 不变
  - num_indexed_rows 不变
  - num_unindexed_rows 增加 (新 Fragment 的行数)

查询性能影响:
  - 索引覆盖的 Fragment → 使用索引 (快)
  - 新 Fragment → 全量扫描 (慢)
  - 总体性能退化取决于新数据占比
```

#### 2. 删除数据 (Delete)

```
变更: table.delete("x > 100")
效果:
  - 数据被标记为删除 (deletion vector)
  - Fragment 仍然存在
  - 索引的 fragment_bitmap 不变
  - num_indexed_rows 不变

查询性能影响:
  - 搜索返回的结果中会排除已删除行
  - 索引扫描性能不受影响 (索引仍可用)
  - 定期 optimize purge 可以物理删除并回收空间
```

#### 3. 更新数据 (Update)

```
变更: table.update().set("x", 10).only_if("x > 100")
效果:
  - 创建新 Fragment (包含更新的行)
  - 旧 Fragment 中对应的行被标记为删除
  - 索引的 fragment_bitmap 不变
  - num_unindexed_rows 增加 (新 Fragment 的行数)

查询性能影响:
  - 类似追加数据的情况
  - 更新的行会被索引覆盖吗？取决于:
    - 如果新 Fragment ID 在 fragment_bitmap 中 → 是
    - 如果不在 → 否 (通常不在，因为是新 Fragment)
```

#### 4. Merge Insert

```
变更: table.merge_insert("id", new_data)
效果 (标准路径):
  - 类似于 Update 的效果
  - 创建新 Fragment
  - 已有 Fragment 中的旧版本被标记删除

效果 (LSM MemWAL 路径):
  - 写入 MemWAL shard (内存 + WAL)
  - MemWAL 层可以维护索引的实时更新 (如果配置了 maintained_indexes)
  - 定期 compact 将 MemWAL 数据写入新 Fragment
```

---

## 索引维护策略

### 策略 1: 定期重建 (Re-create)

```rust
// 当 num_unindexed_rows 达到阈值时重建索引
async fn maintain_index(table: &Table, index_name: &str, threshold: f64) -> Result<()> {
    if let Some(stats) = table.index_stats(index_name).await? {
        let total = stats.num_indexed_rows + stats.num_unindexed_rows;
        let unindexed_ratio = stats.num_unindexed_rows as f64 / total as f64;

        if unindexed_ratio > threshold {
            // 重建索引以覆盖所有数据
            // 注意：需要知道原始索引类型才能重建
            // 这里需要存储索引的原始配置
        }
    }
    Ok(())
}
```

### 策略 2: 增量索引更新 (未来功能)

```rust
// 目前 LanceDB 不自动更新已存在的索引
// 未来可能支持:
table.update_index("vector_idx").await?;
// 只对新 Fragment 的数据进行索引，不重建已有部分
```

### 策略 3: 使用 LSM 写入路径

```rust
// 设置 LSM 写入规格，MemWAL 层维护索引
table.set_lsm_write_spec(
    LsmWriteSpec::bucket("shard_key", 16)
        .with_maintained_indexes(["vector_idx"])
).await?;

// 后续 merge_insert 的写入会自动更新索引
table.merge_insert("id", new_data).execute().await?;
```

### 策略 4: 定期优化 (Compact + Re-index)

```rust
// 先合并小 Fragment
table.optimize(OptimizeAction::Compact {
    target_file_size: Some(1024 * 1024 * 256),  // 256MB
    ..Default::default()
}).await?;

// 然后清理已删除的行
table.optimize(OptimizeAction::Purge).await?;

// 最后重建索引（如果需要）
```

---

## LSM MemWAL 路径下的索引维护

### MemWAL 架构

```
┌────────────────────────────────────────────────────┐
│                   Merge Insert Request              │
└────────────────────┬───────────────────────────────┘
                     │
                     ▼
┌────────────────────────────────────────────────────┐
│              ShardRouter (按 shard_key 路由)         │
│    bucket("tenant_id", 16) → 决定写入哪个 shard     │
└────┬───────────┬───────────┬───────────────────────┘
     │           │           │
     ▼           ▼           ▼
┌─────────┐ ┌─────────┐ ┌─────────┐
│ Shard 0 │ │ Shard 1 │ │ Shard N │
│ WAL     │ │ WAL     │ │ WAL     │
│ +       │ │ +       │ │ +       │
│ Index*  │ │ Index*  │ │ Index*  │
└─────────┘ └─────────┘ └─────────┘
     │           │           │
     └───────────┴───────────┘
                 │ (定期 compact)
                 ▼
┌────────────────────────────────────────────────────┐
│              New Fragment (持久化)                   │
└────────────────────────────────────────────────────┘
```

*Index 维护仅在配置了 `maintained_indexes` 时启用

### LsmWriteSpec 配置

```rust
pub enum LsmWriteSpec {
    Bucket {
        column: String,               // 分片列
        num_buckets: u32,             // 桶数量 (1-1024)
        maintained_indexes: Vec<String>,  // MemWAL 维护的索引名
        writer_config_defaults: HashMap<String, String>,
    },
    Identity {
        column: String,               // 按原始值分片
        maintained_indexes: Vec<String>,
        writer_config_defaults: HashMap<String, String>,
    },
    Unsharded {
        maintained_indexes: Vec<String>,
        writer_config_defaults: HashMap<String, String>,
    },
}
```

### MemWAL 索引维护流程

```
1. 设置 LSM 写入规格:
   table.set_lsm_write_spec(
       LsmWriteSpec::bucket("tenant_id", 16)
           .with_maintained_indexes(["vector_idx"])
   ).await?;
   → 将配置写入表元数据

2. 执行 merge_insert:
   table.merge_insert("id", new_data).execute().await?;
   ├─ 路由到目标 ShardWriter (基于 tenant_id bucket)
   ├─ ShardWriter 写入 WAL:
   │   ├─ 追加行到 WAL 日志
   │   └─ 如果配置了 maintained_indexes:
   │       └─ 更新内存索引:
   │           └─ 将新向量添加到 IVF 分区 / BTree 节点
   └─ 返回结果

3. 查询时:
   table.query().nearest_to(vec).execute()
   ├─ Scanner 使用主索引 (disk based)
   └─ + MemWAL 层的内存索引 (如果有 maintained_indexes)
   → 结果包含最新写入的行

4. Compact:
   定期运行 compact 将 MemWAL 数据持久化
   ├─ 创建新 Fragment
   ├─ 重建磁盘索引（覆盖新 Fragment）
   └─ 清理 WAL
```

---

## Fragment 合并时的索引处理

### Compact 操作对索引的影响

```
压缩前:
  fragments: [1, 2, 3, 4, 5] (每个 Fragment 很小)
  index covers: [1, 2, 3, 4, 5]
  → num_indexed_rows = total, num_unindexed_rows = 0

Compact:
  table.optimize(OptimizeAction::Compact { ... })
  → 合并 Fragment 1-5 → 新 Fragment 6, 7
  → 标记 Fragment 1-5 为删除

压缩后 (purge 前):
  fragments: [1*, 2*, 3*, 4*, 5*, 6, 7]  (* = 已删除)
  index covers: [1, 2, 3, 4, 5]
  → num_indexed_rows = rows[1-5] (可能已全部标记删除)
  → num_unindexed_rows = rows[6-7] (所有新 Fragment)

Purge 后:
  fragments: [6, 7]
  index covers: [1, 2, 3, 4, 5]  ← 指向不存在的 Fragment!
  → 这些条目被静默忽略
  → num_indexed_rows = 0!
  → num_unindexed_rows = rows[6-7] (所有行)

此时需要重建索引!
```

### 推荐的 Compact + Re-index 流程

```rust
async fn smart_compact_and_reindex(table: &Table) -> Result<()> {
    // 1. 检查索引状态
    let indices = table.list_indices().await?;

    // 2. 执行 compact
    let stats = table.optimize(
        OptimizeAction::Compact {
            target_file_size: Some(256 * 1024 * 1024), // 256MB
            ..Default::default()
        }
    ).await?;
    println!("Compact: {:?}", stats);

    // 3. 清理已删除的 Fragment
    table.optimize(OptimizeAction::Purge).await?;

    // 4. 重建所有索引（因为 purge 后索引覆盖的 fragment 可能已不存在）
    for idx in &indices {
        // 注意：这里需要知道原始索引的配置才能重建
        // 实际应用中应保存索引创建时的配置
        table.create_index(&idx.columns, Index::Auto)
            .name(idx.name.clone())
            .replace(true)
            .execute()
            .await?;
    }
    Ok(())
}
```

---

## 索引管理的实际最佳实践

### 1. 监控索引覆盖率

```rust
async fn check_index_health(table: &Table) -> Result<()> {
    for idx in table.list_indices().await? {
        if let Some(stats) = table.index_stats(&idx.name).await? {
            let total = stats.num_indexed_rows + stats.num_unindexed_rows;
            let coverage = stats.num_indexed_rows as f64 / total as f64 * 100.0;
            println!(
                "Index '{}': {:.1}% coverage ({}/{} rows indexed)",
                idx.name, coverage, stats.num_indexed_rows, total
            );

            if coverage < 80.0 {
                println!("  → Consider rebuilding this index");
            }
        }
    }
    Ok(())
}
```

### 2. 定期维护计划

```
建议的维护周期:
  - 每 N 次写入 / 每 M 小时:
    1. check_index_health() → 检查覆盖率
    2. 如果 unindexed_ratio > 20%:
       - rebuild affected indexes
    3. 如果 fragment 数量 > 100 或 小 fragment 占比 > 30%:
       - compact fragments
       - purge deleted fragments
       - rebuild all indexes (因为 purge 会使旧索引失效)
```

### 3. 写入模式与索引策略

| 写入模式 | 推荐索引策略 |
|---------|-------------|
| 批量写入 (每日/每周) | 写入完成后重建索引 |
| 流式写入 (持续) | 使用 LSM MemWAL + maintained_indexes |
| 只追加 (append only) | 定期检查覆盖率和重建 |
| 更新频繁 | 使用 LSM MemWAL 路径 |
| 只读 | 只需初始创建索引即可 |

### 4. 使用 wait_for_index

```rust
// 确保索引完全构建完成再开始查询
table.create_index(&["vector"], Index::IvfPq(...))
    .wait_timeout(Duration::from_secs(600))
    .execute()
    .await?;

// 此时可以确保所有现有数据已被索引
```

### 5. LSM 写入的索引维护

```rust
// 对于高吞吐写入场景
// 1. 先创建基础索引
table.create_index(&["vector"], Index::IvfPq(...))
    .name("vector_idx")
    .execute()
    .await?;

// 2. 设置 LSM 写入，让 MemWAL 维护索引
table.set_lsm_write_spec(
    LsmWriteSpec::bucket("user_id", 32)
        .with_maintained_indexes(["vector_idx"])
).await?;

// 3. 后续 merge_insert 会自动维护索引
loop {
    let batch = receive_data().await;
    table.merge_insert("user_id", batch).execute().await?;
    // 索引自动更新，查询总是返回最新数据
}

// 4. 定期 compact
table.optimize(OptimizeAction::Compact { .. }).await?;
```
