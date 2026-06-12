/*
 * ice_index — C FFI header
 *
 * 实例化模式: ice_open → 操作 → ice_close
 */

#ifndef ICE_INDEX_H
#define ICE_INDEX_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct IceDb IceDb;

typedef struct {
    uint8_t  file_path[256];
    uint32_t file_path_len;
    uint64_t row_offset;
} IceIndexEntry;

/* 生命周期 */
IceDb*  ice_open(const char* warehouse_path);
void    ice_close(IceDb* db);
const char* ice_error(IceDb* db);          /* 获取最近一次错误信息 */

/* BTree 标量索引 */
int32_t ice_btree_create(IceDb* db, const char* table, const char* col);
int32_t ice_btree_drop(IceDb* db, const char* table, const char* col);
int32_t ice_btree_insert_i64(IceDb* db, const char* table, const char* col,
    const int64_t* keys, int32_t count, const char* file_path, uint64_t base_offset);
int32_t ice_btree_insert_str(IceDb* db, const char* table, const char* col,
    const char** keys, int32_t count, const char* file_path, uint64_t base_offset);
int32_t ice_btree_search_i64(IceDb* db, const char* table, const char* col,
    int64_t key, IceIndexEntry* out, int32_t max_out);
int32_t ice_btree_search_str(IceDb* db, const char* table, const char* col,
    const char* key, IceIndexEntry* out, int32_t max_out);

/* 向量距离 */
float ice_vec_l2(const float* a, const float* b, int32_t dim);
float ice_vec_cosine(const float* a, const float* b, int32_t dim);

#ifdef __cplusplus
}
#endif
#endif
