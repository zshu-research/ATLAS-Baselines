// Author: Ming Zhang
// Copyright (c) 2023

#pragma once

#include <cerrno>
#include <chrono>
#include <deque>
#include <unordered_map>

#include "base/common.h"
#include "rlib/logging.hpp"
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
    coro_is_waiting = new bool[coro_num];
    for (coro_id_t c = 0; c < coro_num; c++) {
      pending_counts[c] = 0;
      coro_is_waiting[c] = false;
    }
    stat_band_count = 0;
    stat_cs_iops_count = 0;
    stat_rw_iops_count = 0;
  }

  ~CoroutineScheduler() {
    if (pending_counts) {
      delete[] pending_counts;
    }
    if (coro_is_waiting) {
      delete[] coro_is_waiting;
    }
  }

  // For RDMA requests
  void AddPendingQP(coro_id_t coro_id, RCQP* qp, uint32_t wr_count = 1,
                    int first_opcode = -1, uint64_t first_remote_addr = 0,
                    int last_opcode = -1, uint64_t last_remote_addr = 0);

  void AddPendingLogQP(coro_id_t coro_id, RCQP* qp);

  void RDMABatch(coro_id_t coro_id, RCQP* qp, ibv_send_wr* send_sr, ibv_send_wr** bad_sr_addr, int piggyback_num);

  // bool RDMABatchSync(coro_id_t coro_id, RCQP* qp, ibv_send_wr* send_sr, ibv_send_wr** bad_sr_addr, int piggyback_num);

  bool RDMAWrite(coro_id_t coro_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size);

  // bool RDMAWrite(coro_id_t coro_id, RCQP* qp, char* wt_data, uint64_t remote_offset, size_t size, MemoryAttr& local_mr, MemoryAttr& remote_mr);

  void RDMARead(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size);

  // bool RDMARead(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size, MemoryAttr& local_mr, MemoryAttr& remote_mr);

  // bool RDMAReadInv(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size);

  // bool RDMAReadSync(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size);

  // bool RDMACAS(coro_id_t coro_id, RCQP* qp, char* local_buf, uint64_t remote_offset, uint64_t compare, uint64_t swap);

  // bool RDMAMaskedCAS(coro_id_t coro_id, RCQP* qp, char* local_buf, uint64_t remote_offset, uint64_t compare, uint64_t swap, uint64_t compare_mask, uint64_t swap_mask);

  // For polling
  size_t PollCompletion(t_id_t tid);  // There is a coroutine polling ACKs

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

  uint64_t stat_cs_iops_count;
  uint64_t stat_rw_iops_count;
  uint64_t stat_band_count;

 private:
  struct PendingSend {
    coro_id_t coro_id;
    uint32_t wr_count;
    int first_opcode;
    uint64_t first_remote_addr;
    int last_opcode;
    uint64_t last_remote_addr;
  };

  struct QPState {
    std::deque<PendingSend> pending;
    size_t outstanding_wrs = 0;
  };

  void EnsureSendQueueCapacity(RCQP* qp, size_t required_wrs);

  static constexpr uint64_t kBatchWrDebugBit = 1ull << 63;
  static constexpr uint64_t kBatchWrRemoteMask = (1ull << 48) - 1;

  ALWAYS_INLINE static uint64_t EncodeBatchWrId(coro_id_t coro_id,
                                                 int opcode,
                                                 uint64_t remote_addr) {
    return kBatchWrDebugBit |
           ((static_cast<uint64_t>(coro_id) & 0x7full) << 56) |
           ((static_cast<uint64_t>(opcode) & 0xffull) << 48) |
           (remote_addr & kBatchWrRemoteMask);
  }

  ALWAYS_INLINE static coro_id_t DecodeBatchWrCoro(uint64_t wr_id) {
    return static_cast<coro_id_t>((wr_id >> 56) & 0x7full);
  }

  t_id_t t_id;
  std::unordered_map<RCQP*, QPState> qp_states;

  // number of pending qps (i.e., the ack has not received) per coroutine
  int* pending_counts;
  bool* coro_is_waiting;
};

ALWAYS_INLINE
void CoroutineScheduler::AddPendingQP(coro_id_t coro_id, RCQP* qp,
                                      uint32_t wr_count, int first_opcode,
                                      uint64_t first_remote_addr,
                                      int last_opcode,
                                      uint64_t last_remote_addr) {
  QPState& state = qp_states[qp];
  state.pending.push_back(PendingSend{coro_id, wr_count, first_opcode,
                                      first_remote_addr, last_opcode,
                                      last_remote_addr});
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
    if (PollCompletion(t_id) == 0) {
      asm volatile("pause" ::: "memory");
    }
  }
}

ALWAYS_INLINE
void CoroutineScheduler::RDMABatch(coro_id_t coro_id, RCQP* qp, ibv_send_wr* send_sr, ibv_send_wr** bad_sr_addr, int piggyback_num) {
  ibv_send_wr* curr_sr = send_sr;
  uint32_t wr_count = 0;
  int first_opcode = -1;
  uint64_t first_remote_addr = 0;
  int last_opcode = -1;
  uint64_t last_remote_addr = 0;
  while (curr_sr != NULL) {
    const bool atomic = curr_sr->opcode == IBV_WR_ATOMIC_CMP_AND_SWP ||
                        curr_sr->opcode == IBV_WR_ATOMIC_FETCH_AND_ADD;
    const uint64_t remote_addr = atomic ? curr_sr->wr.atomic.remote_addr
                                        : curr_sr->wr.rdma.remote_addr;
    if (wr_count == 0) {
      first_opcode = curr_sr->opcode;
      first_remote_addr = remote_addr;
    }
    last_opcode = curr_sr->opcode;
    last_remote_addr = remote_addr;
    // Unsignaled WRs still generate a CQE on error. Give every WR enough
    // identity to report the exact failed operation instead of attributing
    // the CQE to whichever batch happens to be at the queue front.
    curr_sr->wr_id = EncodeBatchWrId(coro_id, curr_sr->opcode, remote_addr);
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
  
  // piggyback_num should be 1 less than the total number of batched reqs
  EnsureSendQueueCapacity(qp, wr_count);

  ibv_send_wr* remaining = send_sr;
  const auto retry_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(1);
  while (true) {
    int verbs_rc = 0;
    auto rc = qp->post_batch(remaining, bad_sr_addr, 0, &verbs_rc);
    if (rc == SUCC) {
      break;
    }
    // ibv_post_send may accept the prefix before bad_wr. Resume at the first
    // unposted WR so atomics and writes from the accepted prefix are not
    // duplicated.
    if (verbs_rc != ENOMEM || bad_sr_addr == nullptr ||
        *bad_sr_addr == nullptr ||
        std::chrono::steady_clock::now() >= retry_deadline) {
      RDMA_LOG(FATAL) << "client: unrecoverable post batch failure. verbs_rc="
                      << verbs_rc << ", tid=" << t_id
                      << ", coroid=" << coro_id;
    }
    remaining = *bad_sr_addr;
    if (PollCompletion(t_id) == 0) {
      asm volatile("pause" ::: "memory");
    }
  }
  AddPendingQP(coro_id, qp, wr_count, first_opcode, first_remote_addr,
               last_opcode, last_remote_addr);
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
  AddPendingQP(coro_id, qp, 1, IBV_WR_RDMA_WRITE, remote_offset,
               IBV_WR_RDMA_WRITE, remote_offset);
  return true;
}

ALWAYS_INLINE
void CoroutineScheduler::RDMARead(coro_id_t coro_id, RCQP* qp, char* rd_data, uint64_t remote_offset, size_t size) {
  stat_band_count += size;
  stat_rw_iops_count += 1;

  EnsureSendQueueCapacity(qp, 1);
  auto rc = qp->post_send(IBV_WR_RDMA_READ, rd_data, size, remote_offset, IBV_SEND_SIGNALED, coro_id);
  if (rc != SUCC) {
    RDMA_LOG(FATAL) << "client: post read fail. rc=" << rc << ", tid = " << t_id << ", coroid = " << coro_id;
  }
  AddPendingQP(coro_id, qp, 1, IBV_WR_RDMA_READ, remote_offset,
               IBV_WR_RDMA_READ, remote_offset);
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

ALWAYS_INLINE
size_t CoroutineScheduler::PollCompletion(t_id_t tid) {
  size_t completion_count = 0;
  for (auto& entry : qp_states) {
    RCQP* qp = entry.first;
    QPState& state = entry.second;
    while (!state.pending.empty()) {
      struct ibv_wc wc{};
    auto poll_result = qp->poll_send_completion(wc);  // The qp polls its own wc
      if (poll_result == 0) {
        break;
      }
      if (unlikely(poll_result < 0)) {
        RDMA_LOG(FATAL) << "ibv_poll_cq failed: rc=" << poll_result
                        << ", tid=" << tid;
      }
    if (unlikely(wc.status != IBV_WC_SUCCESS)) {
      TLOG(INFO, tid) << "Bad completion status: " << wc.status << " with error " << ibv_wc_status_str(wc.status) << ";@ node " << qp->idx_.node_id;
        const bool has_batch_debug_id =
            (wc.wr_id & kBatchWrDebugBit) != 0;
        RDMA_LOG(FATAL) << "unrecoverable completion status=" << wc.status
                        << " (" << ibv_wc_status_str(wc.status) << ")"
                        << ", opcode=" << wc.opcode
                        << ", vendor_err=0x" << std::hex << wc.vendor_err
                        << std::dec << ", wr_id=" << wc.wr_id
                        << ", remote_node=" << qp->idx_.node_id
                        << ", pending_batches=" << state.pending.size()
                        << ", outstanding_wrs=" << state.outstanding_wrs
                        << ", front_coro=" << state.pending.front().coro_id
                        << ", front_wr_count=" << state.pending.front().wr_count
                        << ", front_first_opcode="
                        << state.pending.front().first_opcode
                        << ", front_first_remote=0x" << std::hex
                        << state.pending.front().first_remote_addr << std::dec
                        << ", front_last_opcode="
                        << state.pending.front().last_opcode
                        << ", front_last_remote=0x" << std::hex
                        << state.pending.front().last_remote_addr << std::dec
                        << ", failed_batch_wr=" << has_batch_debug_id
                        << ", failed_opcode="
                        << (has_batch_debug_id
                                ? static_cast<int>((wc.wr_id >> 48) & 0xffull)
                                : -1)
                        << ", failed_remote=0x" << std::hex
                        << (has_batch_debug_id
                                ? (wc.wr_id & kBatchWrRemoteMask)
                                : 0)
                        << std::dec
                        << ", tid=" << tid;
    }
    auto coro_id = (wc.wr_id & kBatchWrDebugBit)
                       ? DecodeBatchWrCoro(wc.wr_id)
                       : static_cast<coro_id_t>(wc.wr_id);
      const PendingSend pending = state.pending.front();
      if (unlikely(coro_id != pending.coro_id)) {
        RDMA_LOG(FATAL) << "completion/pending mismatch: wc.coro=" << coro_id
                        << ", expected=" << pending.coro_id
                        << ", tid=" << tid;
      }
    assert(pending_counts[coro_id] > 0);
    pending_counts[coro_id] -= 1;
      assert(state.outstanding_wrs >= pending.wr_count);
      state.outstanding_wrs -= pending.wr_count;
      state.pending.pop_front();
    if (pending_counts[coro_id] == 0 && coro_is_waiting[coro_id]) {
      AppendCoroutine(&coro_worker[coro_id]);
    }
      ++completion_count;
    }
  }
  return completion_count;
}
