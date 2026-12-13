#include "memstore/hash_store.h"

#include "base/workload.h"

HashStore::HashStore(table_id_t table_id, uint64_t bucket_num,
                     MemStoreAllocParam* param)
    : table_id(table_id),
      base_off(0),
      bucket_num(bucket_num),
      data_ptr(nullptr),
      node_num(0) {
  assert(bucket_num > 0);
  if (table_id >= WorkloadConfig::TABLE_VALUE_SIZE.size()) {
    RDMA_LOG(FATAL) << "Missing dynamic value size for table " << table_id;
  }

  const size_t value_size = WorkloadConfig::TABLE_VALUE_SIZE[table_id];
  data_item_size = DataItemSize(value_size);
  hash_node_size = HashNodeSize(value_size);
  table_size = bucket_num * hash_node_size;
  const size_t table_size_align = (table_size + 63) & ~size_t{63};
  region_start_ptr = param->mem_region_start;

  const uint64_t table_end =
      reinterpret_cast<uint64_t>(param->mem_store_start) +
      param->mem_store_alloc_offset + table_size_align;
  if (table_end > reinterpret_cast<uint64_t>(param->mem_store_reserve)) {
    RDMA_LOG(FATAL) << "Primary hash tables exceed the data region at table "
                    << table_id;
  }
  data_ptr = param->mem_store_start + param->mem_store_alloc_offset;
  param->mem_store_alloc_offset += table_size_align;
  base_off = reinterpret_cast<uint64_t>(data_ptr) -
             reinterpret_cast<uint64_t>(region_start_ptr);

  RDMA_LOG(INFO) << "Table " << table_id << " size: "
                 << table_size / 1024 / 1024 << " MB. Start address: 0x"
                 << std::hex << reinterpret_cast<uint64_t>(data_ptr)
                 << ", base_off: 0x" << base_off << std::dec
                 << ", value_size: " << value_size
                 << " B, item_size: " << data_item_size
                 << " B, bucket_size: " << hash_node_size << " B";
  memset(data_ptr, 0, table_size);
}
