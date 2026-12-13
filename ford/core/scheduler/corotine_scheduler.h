// Author: Ming Zhang
// Copyright (c) 2022

#pragma once
#include <deque>
#include <queue>
#include <list>
#include <unordered_map>

#include "base/common.h"
#include "rlib/rdma_ctrl.hpp"
#include "scheduler/coroutine.h"

using namespace rdmaio;

// Scheduling coroutines. Each txn thread only has ONE scheduler
class CoroutineScheduler {
 public:
  // The coro_num includes all the coroutines
  CoroutineScheduler(t_id_t thread_id, coro_id_t coro_num) {
    t_id = thread_id;
    pending_counts = new int[coro_num];
    pending_log_counts = new int[coro_num];
    coro_is_waiting = new bool[coro_num];
    for (coro_id_t c = 0; c < coro_num; c++) {
      pending_counts[c] = 0;
      pending_log_counts[c] = 0;
      coro_is_waiting[c] = false;
    }
    stat_cs_iops_count = 0;
    stat_rw_iops_count = 0;
    stat_band_count = 0;
  }
  ~CoroutineScheduler() {
    if (pending_counts) delete[] pending_counts;
    if (pending_log_counts) delete[] pending_log_counts;
    if (coro_is_waiting) delete[] coro_is_waiting;
  }

  // For RDMA requests
  void AddPendingQP(coro_id_t coro_id, RCQP* qp, uint32_t wr_count = 1);

  void AddPendingLogQP(coro_id_t coro_id, RCQP* qp);

  bool RDMABatch(coro_id_t coro_id, RCQP* qp, ibv_send_wr* send_sr, ibv_send_wr** bad_sr_addr, int doorbell_num);

  bool RDMABatchSync(coro_id_t coro_id, RCQP* qp, ibv_send_wr* send_sr, ibv_send_wr** bad_sr_addr, int doorbell_num);

  bool RDMAWrite(coro_id_t coro_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size);

  bool RDMAWrite(coro_id_t coro_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size, MemoryAttr& local_mr, MemoryAttr& remote_mr);

  bool RDMALog(coro_id_t coro_id, tx_id_t tx_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size);

  bool RDMARead(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size);

  // bool RDMAReadInv(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size);

  bool RDMAReadSync(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size);

  bool RDMACAS(coro_id_t coro_id, RCQP* qp, char* local_buf, uint64_t remote_offset, uint64_t compare, uint64_t swap);

  // For polling
  void PollCompletion();  // There is a coroutine polling ACKs

  size_t PollRegularCompletion();

  void PollLogCompletion();

  bool CheckLogAck(coro_id_t c_id);

  // For coroutine yield, used by transactions
  void Yield(coro_yield_t& yield, coro_id_t cid);

  // Append this coroutine to the tail of the yield-able coroutine list
  // Used by coroutine 0
  void AppendCoroutine(Coroutine* coro);

  // Start this coroutine. Used by coroutine 0
  void RunCoroutine(coro_yield_t& yield, Coroutine* coro);

 public:
  Coroutine coro_worker[MAX_CORO_NUM];
  Coroutine coro_master;
  std::queue<coro_id_t> coro_waiting_queue;

  uint64_t stat_rw_iops_count;
  uint64_t stat_cs_iops_count;
  uint64_t stat_band_count;

 private:
  struct PendingSend {
    coro_id_t coro_id;
    uint32_t wr_count;
  };

  struct QPState {
    std::deque<PendingSend> pending;
    size_t outstanding_wrs = 0;
  };

  void EnsureSendQueueCapacity(RCQP* qp, size_t required_wrs);

  t_id_t t_id;
  std::unordered_map<RCQP*, QPState> qp_states;
  std::list<RCQP*> pending_log_qps;

  // number of pending qps (i.e., the ack has not received) per coroutine
  int* pending_counts;

  // number of pending log qps (i.e., the ack has not received) per coroutine
  int* pending_log_counts;

  // True only while a worker coroutine has yielded for RDMA completions.
  bool* coro_is_waiting;
};

ALWAYS_INLINE
void CoroutineScheduler::AddPendingQP(coro_id_t coro_id, RCQP* qp,
                                      uint32_t wr_count) {
  QPState& state = qp_states[qp];
  state.pending.push_back(PendingSend{coro_id, wr_count});
  state.outstanding_wrs += wr_count;
  pending_counts[coro_id] += 1;
}

ALWAYS_INLINE
void CoroutineScheduler::EnsureSendQueueCapacity(RCQP* qp,
                                                 size_t required_wrs) {
  // Poll before the 8192-entry SQ reaches the requested 7K watermark.
  constexpr size_t kSafeOutstandingWrs =
      RCQPImpl::RC_SEND_POLL_WATERMARK;
  QPState& state = qp_states[qp];
  while (state.outstanding_wrs + required_wrs > kSafeOutstandingWrs) {
    if (PollRegularCompletion() == 0) {
      asm volatile("pause" ::: "memory");
    }
  }
}

ALWAYS_INLINE
void CoroutineScheduler::AddPendingLogQP(coro_id_t coro_id, RCQP* qp) {
  pending_log_qps.push_back(qp);
  pending_log_counts[coro_id] += 1;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMABatch(coro_id_t coro_id, RCQP* qp, ibv_send_wr* send_sr, ibv_send_wr** bad_sr_addr, int doorbell_num) {
  ibv_send_wr* curr_sr = send_sr;
  uint32_t wr_count = 0;
  while (curr_sr != NULL) {
    ++wr_count;
    if (curr_sr->opcode == IBV_WR_ATOMIC_CMP_AND_SWP) {
      stat_band_count += 8;
      stat_cs_iops_count += 1;
    } else {
      stat_band_count += curr_sr->sg_list[0].length;
      stat_rw_iops_count += 1;
    }
    curr_sr = curr_sr->next;
  } 
  
  EnsureSendQueueCapacity(qp, wr_count);
  send_sr[doorbell_num].wr_id = coro_id;
  auto rc = qp->post_batch(send_sr, bad_sr_addr);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: post batch fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  AddPendingQP(coro_id, qp, wr_count);
  return true;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMABatchSync(coro_id_t coro_id, RCQP* qp, ibv_send_wr* send_sr, ibv_send_wr** bad_sr_addr, int doorbell_num) {
  ibv_send_wr* curr_sr = send_sr;
  uint32_t wr_count = 0;
  while (curr_sr != NULL) {
    ++wr_count;
    if (curr_sr->opcode == IBV_WR_ATOMIC_CMP_AND_SWP) {
      stat_band_count += 8;
      stat_cs_iops_count += 1;
    } else {
      stat_band_count += curr_sr->sg_list[0].length;
      stat_rw_iops_count += 1;
    }
    curr_sr = curr_sr->next;
  } 
  
  EnsureSendQueueCapacity(qp, wr_count);
  send_sr[doorbell_num].wr_id = coro_id;
  auto rc = qp->post_batch(send_sr, bad_sr_addr);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: post batch fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  ibv_wc wc{};
  rc = qp->poll_till_completion(wc, no_timeout);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: poll batch fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  return true;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMAWrite(coro_id_t coro_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size) {
  stat_band_count += size;
  stat_rw_iops_count += 1;

  EnsureSendQueueCapacity(qp, 1);
  auto rc = qp->post_send(IBV_WR_RDMA_WRITE, wt_data, size, remote_offset, IBV_SEND_SIGNALED, coro_id);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: post write fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  AddPendingQP(coro_id, qp);
  return true;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMAWrite(coro_id_t coro_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size, MemoryAttr& local_mr, MemoryAttr& remote_mr) {
  stat_band_count += size;
  stat_rw_iops_count += 1;

  EnsureSendQueueCapacity(qp, 1);
  auto rc = qp->post_send_to_mr(local_mr, remote_mr, IBV_WR_RDMA_WRITE, wt_data, size, remote_offset, IBV_SEND_SIGNALED, coro_id);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: post write fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  AddPendingQP(coro_id, qp);
  return true;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMALog(coro_id_t coro_id, tx_id_t tx_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size) {
  stat_band_count += size;
  stat_rw_iops_count += 1;

  auto rc = qp->post_send(IBV_WR_RDMA_WRITE, wt_data, size, remote_offset, IBV_SEND_SIGNALED, coro_id);
  if (rc != SUCC) {
    RDMA_LOG(FATAL) << "client: post log fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id << ", txid = " << tx_id;
    return false;
  }
  AddPendingLogQP(coro_id, qp);
  return true;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMARead(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size) {
  stat_band_count += size;
  stat_rw_iops_count += 1;

  EnsureSendQueueCapacity(qp, 1);
  auto rc = qp->post_send(IBV_WR_RDMA_READ, rd_data, size, remote_offset, IBV_SEND_SIGNALED, coro_id);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: post read fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  AddPendingQP(coro_id, qp);
  return true;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMAReadSync(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size) {
  stat_band_count += size;
  stat_rw_iops_count += 1;

  EnsureSendQueueCapacity(qp, 1);
  auto rc = qp->post_send(IBV_WR_RDMA_READ, rd_data, size, remote_offset, IBV_SEND_SIGNALED, coro_id);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: post read fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  ibv_wc wc{};
  rc = qp->poll_till_completion(wc, no_timeout);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: poll read fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  return true;
}

ALWAYS_INLINE
bool CoroutineScheduler::RDMACAS(coro_id_t coro_id, RCQP* qp, char* local_buf, uint64_t remote_offset, uint64_t compare, uint64_t swap) {
  stat_band_count += 8;
  stat_cs_iops_count += 1;

  EnsureSendQueueCapacity(qp, 1);
  auto rc = qp->post_cas(local_buf, remote_offset, compare, swap, IBV_SEND_SIGNALED, coro_id);
  if (rc != SUCC) {
    RDMA_LOG(ERROR) << "client: post cas fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
    return false;
  }
  AddPendingQP(coro_id, qp);
  return true;
}

// For coroutine yield, used by transactions
ALWAYS_INLINE
void CoroutineScheduler::Yield(coro_yield_t& yield, coro_id_t cid) {
  if (unlikely(pending_counts[cid] == 0)) {
    return;
  }
  
  coro_is_waiting[cid] = true;
  yield(coro_master.func);
  coro_is_waiting[cid] = false;
}

// Start this coroutine. Used by coroutine 0 and Yield()
ALWAYS_INLINE
void CoroutineScheduler::RunCoroutine(coro_yield_t& yield, Coroutine* coro) {
  // RDMA_LOG(DBG) << "yield to coro: " << coro->coro_id;
  coro_is_waiting[coro->coro_id] = false;
  yield(coro->func);
}

// Append this coroutine to the tail of the yield-able coroutine list. Used by coroutine 0
ALWAYS_INLINE
void CoroutineScheduler::AppendCoroutine(Coroutine* coro) {
  // if (!coro->is_wait_poll) return;
  assert(coro->coro_id >= 0);
  // RDMA_LOG(DBG) << "push into queue coro: " << coro->coro_id;
  coro_waiting_queue.push(coro->coro_id);
}
