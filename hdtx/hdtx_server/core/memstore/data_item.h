#pragma once

#include <cstring>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>

#include "base/common.h"
#include "util/debug.h"

struct __attribute__((packed)) DataItemHead {
  lock_t lock;
  table_id_t table_id;
  size_t value_size;  // The length of uint8* value
  itemkey_t key;
  // remote_offset records this item's offset in the remote memory region
  // it's helpful for addressing each filed in DataItem
  offset_t remote_offset;
  version_t version;
  uint8_t valid;  // 1: Not deleted, 0: Deleted
  uint8_t
      user_insert;  // 1: User insert operation, 0: Not user insert operation
};

const size_t DataItemHeadSize = sizeof(DataItemHead);

// Local objects retain maximum value capacity. The prefix must exactly match
// the packed representation stored in remote memory.
struct __attribute__((packed)) DataItem {
  lock_t lock;
  table_id_t table_id;
  size_t value_size;
  itemkey_t key;
  offset_t remote_offset;
  version_t version;
  uint8_t valid;
  uint8_t user_insert;
  uint8_t value[MAX_ITEM_SIZE];

  DataItem() {}
  // Build an empty item for fetching data from remote
  DataItem(table_id_t t, itemkey_t k)
      : lock(0),
        table_id(t),
        value_size(0),
        key(k),
        remote_offset(0),
        version(0),
        valid(1),
        user_insert(0) {}

  // For user insert item
  DataItem(table_id_t t, size_t s, itemkey_t k, version_t v, uint8_t ins)
      : lock(0),
        table_id(t),
        value_size(s),
        key(k),
        remote_offset(0),
        version(v),
        valid(1),
        user_insert(ins) {}

  // For server load data
  DataItem(table_id_t t, size_t s, itemkey_t k, uint8_t *d)
      : lock(0),
        table_id(t),
        value_size(s),
        key(k),
        remote_offset(0),
        version(0),
        valid(1),
        user_insert(0) {
    memcpy(value, d, s);
  }

  ALWAYS_INLINE
  uint64_t GetRemoteLockAddr() {
    return remote_offset;
  }

  ALWAYS_INLINE
  uint64_t GetRemoteLockAddr(offset_t remote_item_off) {
    return remote_item_off;
  }

  ALWAYS_INLINE
  uint64_t GetRemoteVersionAddr() {
    return remote_offset + sizeof(lock) + sizeof(table_id) +
           sizeof(value_size) + sizeof(key) + sizeof(remote_offset);
  }

  ALWAYS_INLINE
  uint64_t GetRemoteVersionAddr(offset_t remote_item_off) {
    return remote_item_off + sizeof(lock) + sizeof(table_id) +
           sizeof(value_size) + sizeof(key) + sizeof(remote_offset);
  }

  ALWAYS_INLINE
  void Debug(t_id_t tid) const {
    // For debug usage
    TLOG(INFO, tid) << "[Item debug] table id: " << this->table_id
                    << ", value size: " << this->value_size
                    << ", key: " << this->key
                    << ", remote offset: " << this->remote_offset
                    << ", version: " << this->version
                    << ", lock: " << (int)this->lock
                    << ", valid: " << (int)this->valid
                    << ", user insert: " << (int)this->user_insert << std::endl;
    //        TLOG(INFO, tid) << "Contents: 0x";
    //        int i = 0;
    //        for (; i < MAX_ITEM_SIZE - 1; i++) {
    //            TLOG(INFO, tid) << (int) value[i] << " ";
    //        }
    //        TLOG(INFO, tid) << (int) value[i] << " END\n\n";
  }
  ALWAYS_INLINE
  void Debug() const {
    // For debug usage
    RDMA_LOG(DBG) << "[Item debug] table id: " << this->table_id
                  << ", value size: " << this->value_size
                  << ", key: " << this->key
                  << ", remote offset: " << this->remote_offset
                  << ", version: " << this->version << ", lock: " << std::hex
                  << "0x" << this->lock << ", valid: " << std::dec
                  << (int)this->valid
                  << ", user insert: " << (int)this->user_insert;
  }
};

static_assert(offsetof(DataItem, value) == DataItemHeadSize,
              "DataItem prefix must match DataItemHead");
static_assert(sizeof(DataItem) % 8 == 0,
              "Local DataItem must include remote alignment padding");

inline size_t DataItemSize(size_t value_size) {
  return (DataItemHeadSize + value_size + 7) & ~size_t{7};
}

// The size of RDMA read, that is after write to emulate rdma flush
const size_t RFlushReadSize = 1;

using DataItemPtr = std::shared_ptr<DataItem>;
