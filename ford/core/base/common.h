// Author: Ming Zhang
// Copyright (c) 2022

#pragma once

#include <cstddef>  // For size_t
#include <cstdint>  // For uintxx_t

#include "flags.h"

// Global specification
using tx_id_t = uint64_t;     // Transaction id type
using t_id_t = uint32_t;      // Thread id type
using coro_id_t = int;        // Coroutine id type
using node_id_t = int;        // Machine id type
using mr_id_t = int;          // Memory region id type
using table_id_t = uint64_t;  // Table id type
using itemkey_t = uint64_t;   // Data item key type, used in DB tables
using offset_t = int64_t;     // Offset type. Usually used in remote offset for RDMA
using version_t = uint64_t;   // Version type, used in version checking
using lock_t = uint64_t;      // Lock type, used in remote locking

// Memory region ids for server's hash store buffer and undo log buffer
const mr_id_t SERVER_HASH_BUFF_ID = 97;
const mr_id_t SERVER_LOG_BUFF_ID = 98;

// Memory region ids for client's local_mr
const mr_id_t CLIENT_MR_ID = 100;

// Indicating that memory store metas have been transmitted
const uint64_t MEM_STORE_META_END = 0xE0FF0E0F;

// Node and thread conf
#ifndef BACKUP_DEGREE
#define BACKUP_DEGREE 0  // Default single-MN build.
#endif
#define MAX_REMOTE_NODE_NUM 100  // Max remote memory node number
#define MAX_DB_TABLE_NUM 15      // Max DB tables

static_assert(BACKUP_DEGREE > 0 || READ_BACKUP == 0,
              "READ_BACKUP requires at least one backup memory node");

// Data state
#define STATE_INVISIBLE 0x8000000000000000  // Data cannot be read
#define STATE_LOCKED 1                      // Data cannot be written. Used for serializing transactions
#define STATE_CLEAN 0

// Alias
#define Aligned8 __attribute__((aligned(8)))
#define ALWAYS_INLINE inline __attribute__((always_inline))
#define TID (std::this_thread::get_id())

// Helpful for improving condition prediction hit rate
#define unlikely(x) __builtin_expect(!!(x), 0)
#define likely(x) __builtin_expect(!!(x), 1)

constexpr uint64_t KB = 1024ull;
constexpr uint64_t MB = 1024ull * KB;
constexpr uint64_t GB = 1024ull * MB;

constexpr uint32_t MAX_RUN_TIME = 60;   // Run time (s)
constexpr uint32_t MAX_CORO_NUM = 20; 
constexpr uint32_t MAX_ATTEMPT_NUM = 8 * MB;
constexpr uint64_t POLL_ROUTINE_ID = 99;  // The poll coroutine ID

#define MAP_HUGE_2MB  (21 << MAP_HUGE_SHIFT)
#define HUGEPAGE_SIZE (2UL * 1024 * 1024)  // 2MB
#define HUGEPAGE_MASK (~(HUGEPAGE_SIZE - 1))
constexpr uint64_t MEM_BASE_ADDR = 0x10000000;
#define CACHE_LINE_SIZE (1UL * 64)        // 64 bytes
#define CACHE_LINE_MASK (~(CACHE_LINE_SIZE - 1))
inline size_t align_to_hugepage(size_t size) {
  return (size + HUGEPAGE_SIZE - 1) & HUGEPAGE_MASK;
}
inline size_t align_to_64B(size_t size) {
  return (size + CACHE_LINE_SIZE  - 1) & CACHE_LINE_MASK;
}

enum ConnType {
    IB,
    ROCE,
};

const uint8_t RDMA_CONN_TYPE = ROCE;
constexpr uint8_t RDMA_DEV_ID = 2;
constexpr char RDMA_DEV_NAME[32] = "mlx5_2";
constexpr uint8_t RDMA_PORT_ID = 1;
constexpr uint8_t RDMA_GID_ID = 1;
