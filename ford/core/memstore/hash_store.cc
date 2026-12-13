#include "memstore/hash_store.h"
#include "base/workload.h"

HashStore::HashStore(table_id_t table_id, uint64_t bucket_num, MemStoreAllocParam* param): table_id(table_id), base_off(0), bucket_num(bucket_num), data_ptr(nullptr), node_num(0) {
  assert(bucket_num > 0);
  
  data_item_size = DataItemSize(WorkloadConfig::TABLE_VALUE_SIZE[table_id]);
  hash_node_size = HashNodeSize(WorkloadConfig::TABLE_VALUE_SIZE[table_id]);
  table_size = (bucket_num) * hash_node_size;
  size_t table_size_align = align_to_64B(table_size);
  region_start_ptr = param->mem_region_start;
  if ((uint64_t)param->mem_store_start + param->mem_store_alloc_offset + table_size >
      (uint64_t)param->mem_store_reserve) {
    RDMA_LOG(FATAL) << "Primary hash tables exceed the 75% data region. Table " << table_id
                    << ", requested end offset: " << param->mem_store_alloc_offset + table_size
                    << ", primary capacity: "
                    << (uint64_t)param->mem_store_reserve - (uint64_t)param->mem_store_start;
  }
  data_ptr = param->mem_store_start + param->mem_store_alloc_offset;
  param->mem_store_alloc_offset += table_size_align;

  base_off = (uint64_t)data_ptr - (uint64_t)region_start_ptr;
  assert(base_off >= 0);

  RDMA_LOG(INFO) << "Table " << table_id << " size: " << table_size / 1024 / 1024
                  << " MB. Start address: " << std::hex << "0x" << (uint64_t)data_ptr
                  << ", End address: " << std::hex << "0x" << (uint64_t)data_ptr + table_size_align
                  << ", base_off: 0x" << base_off << ", bucket_size: " << std::dec << ITEM_NUM_PER_NODE * data_item_size << " B";
  assert(data_ptr != nullptr);
  memset(data_ptr, 0, table_size);
}
