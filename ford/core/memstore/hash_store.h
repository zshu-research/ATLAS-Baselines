// Author: Ming Zhang, Lurong Liu
// Copyright (c) 2022

#pragma once

#include <cassert>

#include "memstore/data_item.h"
#include "memstore/mem_store.h"
#include "util/hash.h"

#define OFFSET_NOT_FOUND -1
#define OFFSET_FOUND 0
#define VERSION_TOO_OLD -2  // The new version < old version

#define SLOT_NOT_FOUND -1
#define SLOT_INV -2
#define SLOT_LOCKED -3
#define SLOT_FOUND 0

const int ITEM_NUM_PER_NODE = 15;

struct HashMeta {
  // To which table this hash store belongs
  table_id_t table_id;

  // Virtual address of the table, used to calculate the distance
  // between some HashNodes with the table for traversing
  // the linked list
  uint64_t data_ptr;

  // Offset of the table, relative to the RDMA local_mr
  offset_t base_off;

  // Total hash buckets
  uint64_t bucket_num;

  // Size of hash node
  size_t node_size;

  HashMeta(table_id_t table_id,
           uint64_t data_ptr,
           uint64_t bucket_num,
           size_t node_size,
           offset_t base_off) : table_id(table_id),
                                data_ptr(data_ptr),
                                base_off(base_off),
                                bucket_num(bucket_num),
                                node_size(node_size) {}
  HashMeta() {}
} Aligned8;

// // A hashnode is a bucket
// struct HashNode {
//   // A dataitem is a slot
//   // DataItem data_items[ITEM_NUM_PER_NODE];
//   HashNode* next;
// } Aligned8;

inline size_t HashNodeSize(size_t value_size) {
  return DataItemSize(value_size) * ITEM_NUM_PER_NODE + sizeof(void*);
}

inline uint64_t HashNodeNext(uint64_t node_addr, size_t item_size) {
  uint64_t next_ptr_addr = node_addr + (ITEM_NUM_PER_NODE * item_size);
  return *((uint64_t*)next_ptr_addr);
}

inline uint64_t HashNodeNext(char* node_addr, size_t item_size) {
  return HashNodeNext((uint64_t)node_addr, item_size);
}

inline uint64_t* HashNodeNextPtr(uint64_t node_addr, size_t item_size) {
  uint64_t next_ptr_addr = node_addr + (ITEM_NUM_PER_NODE * item_size);
  return (uint64_t*)next_ptr_addr;
}

inline DataItemHead* HashNodeItem(uint64_t node_addr, size_t item_size, size_t item_i) {
  uint64_t item_addr = node_addr + item_i * item_size;
  return (DataItemHead*)item_addr;
}

class HashStore {
 public:
  HashStore(table_id_t table_id, uint64_t bucket_num, MemStoreAllocParam* param);

  table_id_t GetTableID() const {
    return table_id;
  }

  offset_t GetBaseOff() const {
    return base_off;
  }

  uint64_t GetHashNodeSize() const {
    return hash_node_size;
  }

  uint64_t GetBucketNum() const {
    return bucket_num;
  }

  char* GetDataPtr() const {
    return data_ptr;
  }

  offset_t GetItemRemoteOffset(const void* item_ptr) const {
    return (uint64_t)item_ptr - (uint64_t)region_start_ptr;
  }

  uint64_t TableSize() const {
    return table_size;
  }

  uint64_t GetHash(itemkey_t key) {
    return MurmurHash64A(key, 0xdeadbeef) % bucket_num;
  }

  DataItemHead* LocalGet(itemkey_t key);

  DataItemHead* LocalInsert(itemkey_t key, const DataItem& data_item, MemStoreReserveParam* param);

  // DataItemHead* LocalPut(itemkey_t key, const DataItem& data_item, MemStoreReserveParam* param);

  // bool LocalDelete(itemkey_t key);

 private:
  // To which table this hash store belongs
  table_id_t table_id;

  // The offset in the RDMA region
  offset_t base_off;

  // Total hash buckets
  uint64_t bucket_num;

  // The point to value in the table
  char* data_ptr;

  // Total hash node nums
  uint64_t node_num;

  // The size of the entire hash table
  size_t table_size;

  size_t data_item_size;

  size_t hash_node_size;

  // Start of the memory region address, for installing remote offset for data item
  char* region_start_ptr;
};

ALWAYS_INLINE
DataItemHead* HashStore::LocalGet(itemkey_t key) {
  uint64_t hash = GetHash(key);
  uint64_t node_addr = (uint64_t)data_ptr + hash * hash_node_size;
  while (node_addr) {
    uint64_t node_next = HashNodeNext(node_addr, data_item_size);
    for (size_t item_i = 0; item_i < ITEM_NUM_PER_NODE; item_i++) {
      DataItemHead* data_item = HashNodeItem(node_addr, data_item_size, item_i);
      if (data_item->valid && data_item->key == key) {
        return data_item;
      }
    }
    node_addr = node_next;
  }
  return nullptr;  // failed to found one
}

ALWAYS_INLINE
DataItemHead* HashStore::LocalInsert(itemkey_t key, const DataItem& data_item, MemStoreReserveParam* param) {
  uint64_t hash = GetHash(key);
  uint64_t node_addr = (uint64_t)data_ptr + hash * hash_node_size;
  auto next_ptr = HashNodeNextPtr(node_addr, data_item_size);
  // Find
  while (node_addr) {
    uint64_t node_next = HashNodeNext(node_addr, data_item_size);
    for (size_t item_i = 0; item_i < ITEM_NUM_PER_NODE; item_i++) {
      DataItemHead* item = HashNodeItem(node_addr, data_item_size, item_i);
      if (!item->valid) {
        memcpy(item, &data_item, data_item_size);
        item->valid = 1;
        return item;
      }
    }
    if (!node_next) break;
    node_addr = node_next;
  }

  // Allocate
  // RDMA_LOG(INFO) << "Table " << table_id << " alloc a new bucket for key: " << key << ". Current slotnum/bucket: " << ITEM_NUM_PER_NODE;
  if ((uint64_t)param->mem_store_reserve + param->mem_store_reserve_offset + hash_node_size >
      (uint64_t)param->mem_store_end) {
    RDMA_LOG(FATAL) << "Hash overflow reserve exhausted for table " << table_id
                    << ", requested end offset: " << param->mem_store_reserve_offset + hash_node_size
                    << ", reserve capacity: "
                    << (uint64_t)param->mem_store_end - (uint64_t)param->mem_store_reserve;
  }
  uint64_t new_node_addr = (uint64_t)(param->mem_store_reserve + param->mem_store_reserve_offset);
  param->mem_store_reserve_offset += hash_node_size;
  memset((void *)new_node_addr, 0, hash_node_size);

  auto new_next_ptr = HashNodeNextPtr(new_node_addr, data_item_size);
  *new_next_ptr = 0;
  *next_ptr = new_node_addr;

  // new_node->data_items[0] = data_item;
  // new_node->data_items[0].valid = 1;
  DataItemHead* new_item = HashNodeItem(new_node_addr, data_item_size, 0);
  memcpy(new_item, &data_item, data_item_size);
  new_item->valid = 1;
  
  node_num++;
  return new_item;
}

// ALWAYS_INLINE
// DataItemHead* HashStore::LocalPut(itemkey_t key, const DataItem& data_item, MemStoreReserveParam* param) {
//   DataItemHead* res;
//   if ((res = LocalGet(key)) != nullptr) {
//     // KV pair has already exist, then update
//     *res = data_item;
//     return res;
//   }
//   // Insert
//   return LocalInsert(key, data_item, param);
// }

// ALWAYS_INLINE
// bool HashStore::LocalDelete(itemkey_t key) {
//   uint64_t hash = GetHash(key);
//   auto* node = (HashNode*)(hash * sizeof(HashNode) + data_ptr);
//   for (auto& data_item : node->data_items) {
//     if (data_item.valid && data_item.key == key) {
//       data_item.valid = 0;
//       return true;
//     }
//   }
//   node = node->next;
//   while (node) {
//     for (auto& data_item : node->data_items) {
//       if (data_item.valid && data_item.key == key) {
//         data_item.valid = 0;
//         return true;
//       }
//     }
//     node = node->next;
//   }
//   return false;  // Failed to find one to be deleted
// }
