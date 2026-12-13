#pragma once

#include <cassert>
#include <cstdint>
#include <cstring>

#include "memstore/data_item.h"
#include "memstore/mem_store.h"
#include "util/hash.h"

#define OFFSET_NOT_FOUND -1
#define OFFSET_FOUND 0
#define VERSION_TOO_OLD -2

#define SLOT_NOT_FOUND -1
#define SLOT_INV -2
#define SLOT_LOCKED -3
#define SLOT_FOUND 0

const int ITEM_NUM_PER_NODE = 15;

struct HashMeta {
  table_id_t table_id;
  uint64_t data_ptr;
  offset_t base_off;
  uint64_t bucket_num;
  size_t node_size;

  HashMeta(table_id_t table_id, uint64_t data_ptr, uint64_t bucket_num,
           size_t node_size, offset_t base_off)
      : table_id(table_id),
        data_ptr(data_ptr),
        base_off(base_off),
        bucket_num(bucket_num),
        node_size(node_size) {}
  HashMeta() {}
} Aligned8;

inline size_t HashNodeSize(size_t value_size) {
  return DataItemSize(value_size) * ITEM_NUM_PER_NODE + sizeof(uint64_t);
}

inline uint64_t* HashNodeNextPtr(uint64_t node_addr, size_t item_size) {
  return reinterpret_cast<uint64_t*>(node_addr + ITEM_NUM_PER_NODE * item_size);
}

inline uint64_t HashNodeNext(uint64_t node_addr, size_t item_size) {
  return *HashNodeNextPtr(node_addr, item_size);
}

inline uint64_t HashNodeNext(const char* node_addr, size_t item_size) {
  return HashNodeNext(reinterpret_cast<uint64_t>(node_addr), item_size);
}

inline DataItemHead* HashNodeItem(uint64_t node_addr, size_t item_size,
                                  size_t item_i) {
  return reinterpret_cast<DataItemHead*>(node_addr + item_i * item_size);
}

class HashStore {
 public:
  HashStore(table_id_t table_id, uint64_t bucket_num,
            MemStoreAllocParam* param);

  table_id_t GetTableID() const { return table_id; }
  offset_t GetBaseOff() const { return base_off; }
  uint64_t GetHashNodeSize() const { return hash_node_size; }
  uint64_t GetBucketNum() const { return bucket_num; }
  char* GetDataPtr() const { return data_ptr; }

  offset_t GetItemRemoteOffset(const void* item_ptr) const {
    return reinterpret_cast<uint64_t>(item_ptr) -
           reinterpret_cast<uint64_t>(region_start_ptr);
  }

  uint64_t TableSize() const { return table_size; }

  uint64_t GetHash(itemkey_t key) {
    return MurmurHash64A(key, 0xdeadbeef) % bucket_num;
  }

  DataItemHead* LocalGet(itemkey_t key);
  DataItemHead* LocalInsert(itemkey_t key, const DataItem& data_item,
                            MemStoreReserveParam* param);

 private:
  table_id_t table_id;
  offset_t base_off;
  uint64_t bucket_num;
  char* data_ptr;
  uint64_t node_num;
  size_t table_size;
  size_t data_item_size;
  size_t hash_node_size;
  char* region_start_ptr;
};

ALWAYS_INLINE DataItemHead* HashStore::LocalGet(itemkey_t key) {
  uint64_t node_addr = reinterpret_cast<uint64_t>(data_ptr) +
                       GetHash(key) * hash_node_size;
  while (node_addr != 0) {
    for (size_t item_i = 0; item_i < ITEM_NUM_PER_NODE; ++item_i) {
      DataItemHead* item = HashNodeItem(node_addr, data_item_size, item_i);
      if (item->valid && item->key == key) return item;
    }
    node_addr = HashNodeNext(node_addr, data_item_size);
  }
  return nullptr;
}

ALWAYS_INLINE DataItemHead* HashStore::LocalInsert(
    itemkey_t key, const DataItem& data_item, MemStoreReserveParam* param) {
  uint64_t node_addr = reinterpret_cast<uint64_t>(data_ptr) +
                       GetHash(key) * hash_node_size;
  uint64_t* next_ptr = nullptr;

  while (node_addr != 0) {
    for (size_t item_i = 0; item_i < ITEM_NUM_PER_NODE; ++item_i) {
      DataItemHead* item = HashNodeItem(node_addr, data_item_size, item_i);
      if (!item->valid) {
        memcpy(item, &data_item, data_item_size);
        item->valid = 1;
        return item;
      }
    }
    next_ptr = HashNodeNextPtr(node_addr, data_item_size);
    node_addr = *next_ptr;
  }

  const uint64_t new_node_addr =
      reinterpret_cast<uint64_t>(param->mem_store_reserve) +
      param->mem_store_reserve_offset;
  const uint64_t new_node_end = new_node_addr + hash_node_size;
  if (new_node_end > reinterpret_cast<uint64_t>(param->mem_store_end)) {
    RDMA_LOG(FATAL) << "Hash overflow reserve exhausted for table " << table_id;
  }
  assert(next_ptr != nullptr);
  param->mem_store_reserve_offset += hash_node_size;
  memset(reinterpret_cast<void*>(new_node_addr), 0, hash_node_size);
  *HashNodeNextPtr(new_node_addr, data_item_size) = 0;
  *next_ptr = new_node_addr;

  DataItemHead* new_item = HashNodeItem(new_node_addr, data_item_size, 0);
  memcpy(new_item, &data_item, data_item_size);
  new_item->valid = 1;
  ++node_num;
  return new_item;
}
