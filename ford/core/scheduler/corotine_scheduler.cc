// Author: Ming Zhang
// Copyright (c) 2022

#include "scheduler/corotine_scheduler.h"

#include <cassert>

#include "util/debug.h"

size_t CoroutineScheduler::PollRegularCompletion() {
  size_t completion_count = 0;
  for (auto& entry : qp_states) {
    RCQP* qp = entry.first;
    QPState& state = entry.second;
    while (!state.pending.empty()) {
      struct ibv_wc wc{};
      auto poll_result = qp->poll_send_completion(wc);
      if (poll_result == 0) {
        break;
      }
      if (unlikely(poll_result < 0)) {
        RDMA_LOG(FATAL) << "ibv_poll_cq failed: rc=" << poll_result
                        << ", tid=" << t_id;
      }
      if (unlikely(wc.status != IBV_WC_SUCCESS)) {
        RDMA_LOG(FATAL) << "Bad completion status: " << wc.status
                        << " with error " << ibv_wc_status_str(wc.status)
                        << ";@ node " << qp->idx_.node_id
                        << ", tid=" << t_id;
      }

      const PendingSend pending = state.pending.front();
      auto coro_id = wc.wr_id;
      if (unlikely(coro_id != pending.coro_id)) {
        RDMA_LOG(FATAL) << "completion/pending mismatch: wc.coro=" << coro_id
                        << ", expected=" << pending.coro_id
                        << ", tid=" << t_id;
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

void CoroutineScheduler::PollLogCompletion() {
  for (auto it = pending_log_qps.begin(); it != pending_log_qps.end();) {
    RCQP* qp = *it;
    struct ibv_wc wc;
    auto poll_result = qp->poll_send_completion(wc);
    if (poll_result == 0) {
      it++;
      continue;
    }
    if (unlikely(wc.status != IBV_WC_SUCCESS)) {
      RDMA_LOG(EMPH) << "Bad completion status: " << wc.status << " with error " << ibv_wc_status_str(wc.status) << ";@ node " << qp->idx_.node_id;
      if (wc.status != IBV_WC_RETRY_EXC_ERR) {
        RDMA_LOG(EMPH) << "completion status != IBV_WC_RETRY_EXC_ERR. abort()";
        abort();
      } else {
        it++;
        continue;
      }
    }
    auto coro_id = wc.wr_id;
    assert(pending_log_counts[coro_id] > 0);
    pending_log_counts[coro_id] -= 1;
    it = pending_log_qps.erase(it);
  }
}

void CoroutineScheduler::PollCompletion() {
  PollRegularCompletion();
  PollLogCompletion();
}

bool CoroutineScheduler::CheckLogAck(coro_id_t c_id) {
  if (pending_log_counts[c_id] == 0) {
    return true;
  }
  PollLogCompletion();
  return pending_log_counts[c_id] == 0;
}
