// Author: Ming Zhang
// Copyright (c) 2022

#include "scheduler/corotine_scheduler.h"

#include <cassert>

#include "util/debug.h"

void CoroutineScheduler::PollQueue(PendingQueueMap &pending, int *counts,
                                   bool wake_coroutine,
                                   const char *queue_name) {
  for (auto &entry : pending) {
    RCQP *qp = entry.first;
    auto &queue = entry.second;
    while (!queue.empty()) {
      struct ibv_wc wc {};
      const int poll_result = qp->poll_send_completion(wc);
      if (poll_result == 0) break;
      if (unlikely(poll_result < 0)) {
        RDMA_LOG(FATAL) << "ibv_poll_cq failed for " << queue_name
                        << ": rc=" << poll_result << ", tid=" << t_id
                        << ", remote_node=" << qp->idx_.node_id;
      }
      if (unlikely(wc.status != IBV_WC_SUCCESS)) {
        RDMA_LOG(FATAL) << "bad " << queue_name
                        << " completion: status=" << wc.status << " ("
                        << ibv_wc_status_str(wc.status) << "), tid=" << t_id
                        << ", remote_node=" << qp->idx_.node_id;
      }

      const PendingSend pending = queue.front();
      const coro_id_t expected_coro = pending.coro_id;
      const coro_id_t completed_coro = wc.wr_id;
      if (unlikely(completed_coro == 0 || completed_coro != expected_coro)) {
        RDMA_LOG(FATAL) << queue_name
                        << " completion/pending mismatch: wc.coro="
                        << completed_coro << ", expected=" << expected_coro
                        << ", tid=" << t_id
                        << ", remote_node=" << qp->idx_.node_id;
      }
      assert(counts[completed_coro] > 0);
      assert(outstanding_wrs[qp] >= pending.wr_count);
      counts[completed_coro] -= 1;
      outstanding_wrs[qp] -= pending.wr_count;
      queue.pop_front();
      if (wake_coroutine && counts[completed_coro] == 0) {
        AppendCoroutine(&coro_array[completed_coro]);
      }
    }
  }
}

void CoroutineScheduler::PollRegularCompletion() {
  PollQueue(pending_qps, pending_counts, true, "data");
}

void CoroutineScheduler::PollLogCompletion() {
  PollQueue(pending_log_qps, pending_log_counts, false, "log");
}

void CoroutineScheduler::PollCompletion() {
  PollRegularCompletion();
  PollLogCompletion();
}

bool CoroutineScheduler::CheckDataAck(coro_id_t c_id) {
  if (pending_counts[c_id] == 0) {
    return true;
  }
  PollRegularCompletion();
  return pending_counts[c_id] == 0;
}

bool CoroutineScheduler::CheckLogAck(coro_id_t c_id) {
  if (pending_log_counts[c_id] == 0) {
    return true;
  }
  PollLogCompletion();
  return pending_log_counts[c_id] == 0;
}

size_t CoroutineScheduler::PendingOperationCount() const {
  size_t count = 0;
  for (const auto &entry : pending_qps) count += entry.second.size();
  for (const auto &entry : pending_log_qps) count += entry.second.size();
  return count;
}

void CoroutineScheduler::DumpPendingState() const {
  RDMA_LOG(ERROR) << "scheduler shutdown timeout: tid=" << t_id
                  << ", active_coroutines=" << active_coroutines
                  << ", pending_operations=" << PendingOperationCount();
  for (const auto &entry : pending_qps) {
    if (!entry.second.empty()) {
      RDMA_LOG(ERROR) << "pending data QP: tid=" << t_id
                      << ", remote_node=" << entry.first->idx_.node_id
                      << ", count=" << entry.second.size()
                      << ", oldest_coro=" << entry.second.front().coro_id;
    }
  }
  for (const auto &entry : pending_log_qps) {
    if (!entry.second.empty()) {
      RDMA_LOG(ERROR) << "pending log QP: tid=" << t_id
                      << ", remote_node=" << entry.first->idx_.node_id
                      << ", count=" << entry.second.size()
                      << ", oldest_coro=" << entry.second.front().coro_id;
    }
  }
}
