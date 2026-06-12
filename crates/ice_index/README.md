# ice_index — C FFI 索引桥接层

## 编译库

```bash
cd crates/ice_index
cargo build --release
# 产物:
#   target/release/ice_index.dll    (Windows)
#   target/release/libice_index.so  (Linux)
#   target/release/libice_index.a   (静态库)
```

## 端到端 C 示例

### 1. 准备

```bash
mkdir example && cd example
cp ../target/release/libice_index.so .   # Linux
# 或 cp ../target/release/ice_index.dll . # Windows
cp ../ice_index.h .
```

### 2. 代码 (`main.c`)

```c
#include "ice_index.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main() {
    // ── 打开数据库 ──
    IceDb* db = ice_open("/tmp/demo_warehouse");
    if (!db) { fprintf(stderr, "open failed\n"); return 1; }

    // ── 创建索引: 为 users 表的 age 列建 BTree ──
    if (ice_btree_create(db, "users", "age") != 0) {
        fprintf(stderr, "create index failed: %s\n", ice_error(db));
        ice_close(db); return 1;
    }

    // ── 插入索引数据（模拟扫描了 2 个 parquet 文件） ──
    int64_t file1[]  = {25, 30, 25};
    int64_t file2[]  = {30, 35};
    ice_btree_insert_i64(db, "users", "age", file1, 3, "part-00001.parquet", 0);
    ice_btree_insert_i64(db, "users", "age", file2, 2, "part-00002.parquet", 3);

    // 字符串键示例
    const char* names[] = {"Alice", "Bob", "Carol"};
    ice_btree_insert_str(db, "users", "name", names, 3, "part-00001.parquet", 0);

    // ── 查询: WHERE age = 25 ──
    IceIndexEntry results[10];
    int n = ice_btree_search_i64(db, "users", "age", 25, results, 10);
    printf("age=25 → %d hits:\n", n);
    for (int i = 0; i < n; i++) {
        printf("  file=%.*s  offset=%llu\n",
            results[i].file_path_len, results[i].file_path,
            (unsigned long long)results[i].row_offset);
    }

    // ── 查询: WHERE name = 'Bob' ──
    n = ice_btree_search_str(db, "users", "name", "Bob", results, 10);
    printf("name='Bob' → %d hits:\n", n);
    for (int i = 0; i < n; i++)
        printf("  file=%.*s  offset=%llu\n",
            results[i].file_path_len, results[i].file_path,
            (unsigned long long)results[i].row_offset);

    // ── 查询不存在的值 → 0 hits，跳过全表扫描 ──
    n = ice_btree_search_i64(db, "users", "age", 99, results, 10);
    printf("age=99 → %d hits (skip scan)\n", n);

    // ── 向量距离 ──
    float a[] = {1.0f, 0.0f, 0.0f};
    float b[] = {0.0f, 1.0f, 0.0f};
    printf("L2([1,0,0], [0,1,0]) = %.4f\n", ice_vec_l2(a, b, 3));
    printf("cosine([1,0,0], [0,1,0]) = %.4f\n", ice_vec_cosine(a, b, 3));

    // ── 清理 ──
    ice_btree_drop(db, "users", "age");
    ice_close(db);
    return 0;
}
```

### 3. 编译 & 运行

```bash
# Linux
gcc -o demo main.c -L. -lice_index -lpthread -ldl -lm
LD_LIBRARY_PATH=. ./demo

# macOS
gcc -o demo main.c -L. -lice_index -lpthread -ldl -lm \
    -framework Security -framework CoreFoundation
DYLD_LIBRARY_PATH=. ./demo

# Windows (MSVC)
cl main.c /link ice_index.lib
ice_index.dll .\demo.exe
```

### 4. 输出

```
age=25 → 2 hits:
  file=part-00001.parquet  offset=0
  file=part-00001.parquet  offset=2
name='Bob' → 1 hits:
  file=part-00001.parquet  offset=1
age=99 → 0 hits (skip scan)
L2([1,0,0], [0,1,0]) = 2.0000
cosine([1,0,0], [0,1,0]) = 0.0000
```

## API 参考

| 函数 | 返回 | 说明 |
|------|------|------|
| `ice_open(path)` | `IceDb*` | 打开仓库，自动加载 `indices/` 下已有索引 |
| `ice_close(db)` | - | 关闭释放 |
| `ice_error(db)` | `const char*` | 最近一次错误信息 |
| `ice_btree_create(db,t,c)` | 0/-1 | 创建 BTree 索引 |
| `ice_btree_drop(db,t,c)` | 0/-1 | 删除索引 |
| `ice_btree_insert_i64` | 0/-1 | 插入整型键值 |
| `ice_btree_insert_str` | 0/-1 | 插入字符串键值 |
| `ice_btree_search_i64` | n | i64 等值查询，返回命中数 |
| `ice_btree_search_str` | n | 字符串等值查询 |
| `ice_vec_l2(a,b,dim)` | float | L2 距离平方和 |
| `ice_vec_cosine(a,b,dim)` | float | 余弦相似度 |
