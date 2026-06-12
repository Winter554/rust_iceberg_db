#!/bin/bash
# 集成测试：运行全部或指定 .sql 文件，输出与 .expected 比对。
# 用法：
#   bash tests/run.sh              # 运行全部测试
#   bash tests/run.sh test_index   # 只运行指定测试（不含路径和扩展名）
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
cargo build --quiet

PASS=0
FAIL=0

# 支持指定单个测试文件
if [ -n "$1" ]; then
    sql="tests/$1.sql"
    if [ ! -f "$sql" ]; then
        echo "ERROR: test file not found: $sql"
        exit 1
    fi
    SQL_FILES=("$sql")
else
    SQL_FILES=(tests/*.sql)
fi

for sql in "${SQL_FILES[@]}"; do
    expected="${sql%.sql}.expected"
    actual="/tmp/iceberg_test_actual.txt"

    # 用 Linux 原生临时目录 + 独立 warehouse（避免 WSL 9p/NTFS 问题 + 测试隔离）
    rm -rf /tmp/ice_test 2>/dev/null
    mkdir -p /tmp/ice_test
    export ICE_WAREHOUSE=/tmp/ice_test/warehouse
    (cd /tmp/ice_test && timeout 10 "$ROOT/target/debug/rust_iceberg_db" < "$ROOT/$sql" 2>/dev/null) \
        | sed '1,2d' \
        `# 去掉启动 banner（前两行）` \
        | sed -E 's/uuid=[a-f0-9-]+/uuid=XXXX/g' \
        `# UUID：索引 UUID、文件 UUID 等` \
        | sed -E 's/snap(shot )?[=]?[0-9]+/snapXXXX/g' \
        `# Snapshot ID：snap=1234567890 / snapshot 1234567890 / snap1234567890_v1.puffin` \
        | sed -E 's/[0-9]+ bytes/XXXX bytes/g' \
        `# 文件大小：raw bytes 输出（如 fs::metadata().len()）` \
        | sed -E 's/[0-9]+B/XXXXB/g' \
        `# 文件大小：format_bytes 的 B 分支` \
        | sed -E 's/[0-9]+\.[0-9]+[KM]B/XXXXB/g' \
        `# 文件大小：format_bytes 的 KB/MB 分支` \
        | sed 's/[[:space:]]*$//' \
        `# 去尾随空格：\d 输出使用 {:<12} 左对齐列宽产生的尾部 padding` \
        > "$actual"

    if [ ! -f "$expected" ]; then
        echo "SKIP: $sql (no .expected file)"
        continue
    fi

    if diff -q "$expected" "$actual" > /dev/null 2>&1; then
        echo "PASS: $sql"
        PASS=$((PASS + 1))
    else
        echo "FAIL: $sql"
        diff "$expected" "$actual" | head -20
        FAIL=$((FAIL + 1))
    fi
done

echo "=== $PASS passed, $FAIL failed ==="
[ "$FAIL" -eq 0 ]
