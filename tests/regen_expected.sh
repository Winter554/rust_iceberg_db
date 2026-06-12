#!/bin/bash
# 重新生成所有 .expected 文件
# 用法: bash tests/regen_expected.sh
set -e
BIN=/mnt/d/Projects/RustProjects/rust_iceberg_db/target/debug/rust_iceberg_db
for sql in tests/test_index.sql tests/test_index_range.sql tests/test_composite_index.sql \
           tests/test_rebuild_index.sql tests/test_vacuum_index.sql tests/test_auto_index.sql \
           tests/test_ivf_index.sql; do
    rm -rf /tmp/ice_test && mkdir -p /tmp/ice_test
    (cd /tmp/ice_test && timeout 10 "$BIN" < "/mnt/d/Projects/RustProjects/rust_iceberg_db/$sql" 2>/dev/null) \
        | sed 1,2d > "/mnt/d/Projects/RustProjects/rust_iceberg_db/${sql%.sql}.expected"
    echo "OK: ${sql%.sql}.expected"
done
