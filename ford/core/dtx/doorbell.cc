// Author: Ming Zhang
// Copyright (c) 2022

#include "dtx/doorbell.h"

void LockReadBatch::SetLockReq(char* local_addr, uint64_t remote_off, uint64_t compare, uint64_t swap) {
  wr_count = 0;

#ifdef UNSAFE_MODE
  // sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  // sr[wr_count].wr.rdma.remote_addr = remote_off;
  // sge[wr_count].addr = (uint64_t)(&swap);
  // sge[wr_count].length = 8;
  // sr[wr_count].send_flags |= IBV_SEND_INLINE;
  // wr_count += 1;

  *(uint64_t *)local_addr = compare;
  // sr[wr_count].opcode = IBV_WR_RDMA_READ;
  // sr[wr_count].wr.rdma.remote_addr = remote_off;
  // sge[wr_count].addr = (uint64_t)local_addr;
  // sge[wr_count].length = 8;
  // wr_count += 1;
#else
  sr[wr_count].opcode = IBV_WR_ATOMIC_CMP_AND_SWP;
  sr[wr_count].wr.atomic.remote_addr = remote_off;
  sr[wr_count].wr.atomic.compare_add = compare;
  sr[wr_count].wr.atomic.swap = swap;
  sge[wr_count].length = sizeof(uint64_t);
  sge[wr_count].addr = (uint64_t)local_addr;
  wr_count += 1;
#endif
}

void LockReadBatch::SetReadReq(char* local_addr, uint64_t remote_off, size_t size) {
  sr[wr_count].opcode = IBV_WR_RDMA_READ;
  sr[wr_count].wr.rdma.remote_addr = remote_off;
  sge[wr_count].addr = (uint64_t)local_addr;
  sge[wr_count].length = size;
  wr_count += 1;
}

bool LockReadBatch::SendReqs(CoroutineScheduler* coro_sched, RCQP* qp, coro_id_t coro_id) {
  // sr[0] must be an atomic operation
  for (size_t i = 0; i < wr_count; i++) {
    if (sr[i].opcode == IBV_WR_ATOMIC_CMP_AND_SWP) {
      sr[i].wr.atomic.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.atomic.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    } else {
      sr[i].wr.rdma.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.rdma.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    }
    if (i != wr_count - 1) {
      sr[i].next = &sr[i + 1];
    }
  }
  sr[wr_count - 1].send_flags |= IBV_SEND_SIGNALED;
  if (!coro_sched->RDMABatch(coro_id, qp, &(sr[0]), &bad_sr, wr_count - 1)) return false;
  return true;
}

void WriteUnlockBatch::SetWritePrimaryReq(char* local_addr, uint64_t remote_off, size_t size) {
  wr_count = 0;

  sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  sr[wr_count].wr.rdma.remote_addr = remote_off;
  sge[wr_count].addr = (uint64_t)local_addr;
  sge[wr_count].length = size;
  if (size < 64) {
    sr[wr_count].send_flags |= IBV_SEND_INLINE;
  }
  wr_count += 1;
}

void WriteUnlockBatch::SetUnLockReq(char* local_addr, uint64_t remote_off) {
  sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  sr[wr_count].send_flags |= IBV_SEND_INLINE;
  sr[wr_count].wr.rdma.remote_addr = remote_off;
  sge[wr_count].addr = (uint64_t)local_addr;
  sge[wr_count].length = sizeof(uint64_t);
  wr_count += 1;
}

void WriteUnlockBatch::SetUnLockReq(char* local_addr, uint64_t remote_off, uint64_t compare, uint64_t swap) {
#ifdef UNSAFE_MODE
  // sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  // sr[wr_count].wr.rdma.remote_addr = remote_off;
  // sge[wr_count].addr = (uint64_t)(&swap);
  // sge[wr_count].length = 8;
  // sr[wr_count].send_flags |= IBV_SEND_INLINE;
  // wr_count += 1;

  *(uint64_t *)local_addr = compare;
  // sr[wr_count].opcode = IBV_WR_RDMA_READ;
  // sr[wr_count].wr.rdma.remote_addr = remote_off;
  // sge[wr_count].addr = (uint64_t)local_addr;
  // sge[wr_count].length = 8;
  // wr_count += 1;
#else
  sr[wr_count].opcode = IBV_WR_ATOMIC_CMP_AND_SWP;
  sr[wr_count].wr.atomic.remote_addr = remote_off;
  sr[wr_count].wr.atomic.compare_add = compare;
  sr[wr_count].wr.atomic.swap = swap;
  sge[wr_count].length = sizeof(uint64_t);
  sge[wr_count].addr = (uint64_t)local_addr;
  wr_count += 1;
#endif
}

bool WriteUnlockBatch::SendReqs(CoroutineScheduler* coro_sched, RCQP* qp, coro_id_t coro_id, int use_cas) {
  for (size_t i = 0; i < wr_count; i++) {
    if (sr[i].opcode == IBV_WR_ATOMIC_CMP_AND_SWP) {
      sr[i].wr.atomic.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.atomic.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    } else {
      sr[i].wr.rdma.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.rdma.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    }
    if (i != wr_count - 1) {
      sr[i].next = &sr[i + 1];
    }
  }
  sr[wr_count - 1].send_flags |= IBV_SEND_SIGNALED;
  if (!coro_sched->RDMABatch(coro_id, qp, &(sr[0]), &bad_sr, wr_count - 1)) return false;
  return true;
}

void InvisibleWriteBatch::SetInvisibleReq(char* local_addr, uint64_t remote_off, uint64_t compare, uint64_t swap) {
  wr_count = 0;

#ifdef UNSAFE_MODE
  // sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  // sr[wr_count].wr.rdma.remote_addr = remote_off;
  // sge[wr_count].addr = (uint64_t)(&swap);
  // sge[wr_count].length = 8;
  // sr[wr_count].send_flags |= IBV_SEND_INLINE;
  // wr_count += 1;

  *(uint64_t *)local_addr = compare;
  // sr[wr_count].opcode = IBV_WR_RDMA_READ;
  // sr[wr_count].wr.rdma.remote_addr = remote_off;
  // sge[wr_count].addr = (uint64_t)local_addr;
  // sge[wr_count].length = 8;
  // wr_count += 1;
#else
  sr[wr_count].opcode = IBV_WR_ATOMIC_CMP_AND_SWP;
  sr[wr_count].wr.atomic.remote_addr = remote_off;
  sr[wr_count].wr.atomic.compare_add = compare;
  sr[wr_count].wr.atomic.swap = swap;
  sge[wr_count].length = sizeof(uint64_t);
  sge[wr_count].addr = (uint64_t)local_addr;
  wr_count += 1;
#endif
}

void InvisibleWriteBatch::SetInvisibleReq(char* local_addr, uint64_t remote_off) {
  wr_count = 0;

  sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  sr[wr_count].send_flags |= IBV_SEND_INLINE;
  sr[wr_count].wr.rdma.remote_addr = remote_off;
  sge[wr_count].addr = (uint64_t)local_addr;
  sge[wr_count].length = sizeof(uint64_t);
  wr_count += 1;
}

void InvisibleWriteBatch::SetWriteRemoteReq(char* local_addr, uint64_t remote_off, size_t size) {
  sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  sr[wr_count].wr.rdma.remote_addr = remote_off;
  sge[wr_count].addr = (uint64_t)local_addr;
  sge[wr_count].length = size;
  if (size < 64) {
    sr[wr_count].send_flags |= IBV_SEND_INLINE;
  }
  wr_count += 1;
}

bool InvisibleWriteBatch::SendReqs(CoroutineScheduler* coro_sched, RCQP* qp, coro_id_t coro_id, int use_cas) {
  for (size_t i = 0; i < wr_count; i++) {
    if (sr[i].opcode == IBV_WR_ATOMIC_CMP_AND_SWP) {
      sr[i].wr.atomic.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.atomic.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    } else {
      sr[i].wr.rdma.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.rdma.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    }
    if (i != wr_count - 1) {
      sr[i].next = &sr[i + 1];
    }
  }
  sr[wr_count - 1].send_flags |= IBV_SEND_SIGNALED;
  if (!coro_sched->RDMABatch(coro_id, qp, &(sr[0]), &bad_sr, wr_count - 1)) return false;
  return true;
}

bool InvisibleWriteBatch::SendReqsSync(CoroutineScheduler* coro_sched, RCQP* qp, coro_id_t coro_id, int use_cas) {
  for (size_t i = 0; i < wr_count; i++) {
    if (sr[i].opcode == IBV_WR_ATOMIC_CMP_AND_SWP) {
      sr[i].wr.atomic.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.atomic.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    } else {
      sr[i].wr.rdma.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.rdma.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    }
    if (i != wr_count - 1) {
      sr[i].next = &sr[i + 1];
    }
  }
  sr[wr_count - 1].send_flags |= IBV_SEND_SIGNALED;
  if (!coro_sched->RDMABatchSync(coro_id, qp, &(sr[0]), &bad_sr, wr_count - 1)) return false;
  return true;
}

void WriteFlushBatch::SetWriteRemoteReq(char* local_addr, uint64_t remote_off, size_t size) {
  wr_count = 0;

  sr[wr_count].opcode = IBV_WR_RDMA_WRITE;
  sr[wr_count].wr.rdma.remote_addr = remote_off;
  sge[wr_count].addr = (uint64_t)local_addr;
  sge[wr_count].length = size;
  if (size < 64) {
    sr[wr_count].send_flags |= IBV_SEND_INLINE;
  }
  wr_count += 1;
}

void WriteFlushBatch::SetReadRemoteReq(char* local_addr, uint64_t remote_off, size_t size) {
  sr[wr_count].opcode = IBV_WR_RDMA_READ;
  sr[wr_count].wr.rdma.remote_addr = remote_off;
  sge[wr_count].addr = (uint64_t)local_addr;
  sge[wr_count].length = size;
  wr_count += 1;
}

bool WriteFlushBatch::SendReqs(CoroutineScheduler* coro_sched, RCQP* qp, coro_id_t coro_id, MemoryAttr& remote_mr) {
  for (size_t i = 0; i < wr_count; i++) {
    if (sr[i].opcode == IBV_WR_ATOMIC_CMP_AND_SWP) {
      sr[i].wr.atomic.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.atomic.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    } else {
      sr[i].wr.rdma.remote_addr += qp->remote_mr_.buf;
      sr[i].wr.rdma.rkey = qp->remote_mr_.key;
      sge[i].lkey = qp->local_mr_.key;
    }
    if (i != wr_count - 1) {
      sr[i].next = &sr[i + 1];
    }
  }
  sr[wr_count - 1].send_flags |= IBV_SEND_SIGNALED;
  if (!coro_sched->RDMABatch(coro_id, qp, &(sr[0]), &bad_sr, wr_count - 1)) return false;
  return true;
}

void InvisibleWriteFlushBatch::SetInvisibleReq(char* local_addr, uint64_t remote_off) {
  // Set invisible in a write way
  sr[0].opcode = IBV_WR_RDMA_WRITE;
  sr[0].send_flags |= IBV_SEND_INLINE;
  sr[0].wr.rdma.remote_addr = remote_off;
  sge[0].addr = (uint64_t)local_addr;
  sge[0].length = sizeof(uint64_t);
}

void InvisibleWriteFlushBatch::SetWriteRemoteReq(char* local_addr, uint64_t remote_off, size_t size) {
  sr[1].opcode = IBV_WR_RDMA_WRITE;
  sr[1].wr.rdma.remote_addr = remote_off;
  sge[1].addr = (uint64_t)local_addr;
  sge[1].length = size;
  if (size < 64) {
    sr[1].send_flags |= IBV_SEND_INLINE;
  }
}

void InvisibleWriteFlushBatch::SetReadRemoteReq(char* local_addr, uint64_t remote_off, size_t size) {
  sr[2].opcode = IBV_WR_RDMA_READ;
  sr[2].wr.rdma.remote_addr = remote_off;
  sge[2].addr = (uint64_t)local_addr;
  sge[2].length = size;
}

bool InvisibleWriteFlushBatch::SendReqs(CoroutineScheduler* coro_sched, RCQP* qp, coro_id_t coro_id, int use_cas) {
  if (use_cas) {
    // sr[0] must be an atomic operation
    sr[0].wr.atomic.remote_addr += qp->remote_mr_.buf;
    sr[0].wr.atomic.rkey = qp->remote_mr_.key;
  } else {
    sr[0].wr.rdma.remote_addr += qp->remote_mr_.buf;
    sr[0].wr.rdma.rkey = qp->remote_mr_.key;
  }
  sge[0].lkey = qp->local_mr_.key;

  sr[1].wr.rdma.remote_addr += qp->remote_mr_.buf;
  sr[1].wr.rdma.rkey = qp->remote_mr_.key;
  sge[1].lkey = qp->local_mr_.key;

  sr[2].wr.rdma.remote_addr += qp->remote_mr_.buf;
  sr[2].wr.rdma.rkey = qp->remote_mr_.key;
  sge[2].lkey = qp->local_mr_.key;

  if (!coro_sched->RDMABatch(coro_id, qp, &(sr[0]), &bad_sr, 2)) return false;
  return true;
}

void ComparatorUpdateRemote::SetInvisibleReq(char* local_addr, uint64_t remote_off) {
  // Set invisible in a write way
  sr[0].opcode = IBV_WR_RDMA_WRITE;
  sr[0].send_flags |= IBV_SEND_INLINE;
  sr[0].wr.rdma.remote_addr = remote_off;
  sge[0].addr = (uint64_t)local_addr;
  sge[0].length = sizeof(uint64_t);
}

void ComparatorUpdateRemote::SetWriteRemoteReq(char* local_addr, uint64_t remote_off, size_t size) {
  sr[1].opcode = IBV_WR_RDMA_WRITE;
  sr[1].wr.rdma.remote_addr = remote_off;
  sge[1].addr = (uint64_t)local_addr;
  sge[1].length = size;
  if (size < 64) {
    sr[1].send_flags |= IBV_SEND_INLINE;
  }
}

void ComparatorUpdateRemote::SetReleaseReq(char* local_addr, uint64_t remote_off) {
  sr[2].opcode = IBV_WR_RDMA_WRITE;
  sr[2].send_flags |= IBV_SEND_INLINE;
  sr[2].wr.rdma.remote_addr = remote_off;
  sge[2].addr = (uint64_t)local_addr;
  sge[2].length = sizeof(uint64_t);
}

bool ComparatorUpdateRemote::SendReqs(CoroutineScheduler* coro_sched, RCQP* qp, coro_id_t coro_id, int use_cas) {
  if (use_cas) {
    // sr[0] must be an atomic operation
    sr[0].wr.atomic.remote_addr += qp->remote_mr_.buf;
    sr[0].wr.atomic.rkey = qp->remote_mr_.key;
  } else {
    sr[0].wr.rdma.remote_addr += qp->remote_mr_.buf;
    sr[0].wr.rdma.rkey = qp->remote_mr_.key;
  }
  sge[0].lkey = qp->local_mr_.key;

  sr[1].wr.rdma.remote_addr += qp->remote_mr_.buf;
  sr[1].wr.rdma.rkey = qp->remote_mr_.key;
  sge[1].lkey = qp->local_mr_.key;

  sr[2].wr.rdma.remote_addr += qp->remote_mr_.buf;
  sr[2].wr.rdma.rkey = qp->remote_mr_.key;
  sge[2].lkey = qp->local_mr_.key;

  if (!coro_sched->RDMABatch(coro_id, qp, &(sr[0]), &bad_sr, 2)) return false;
  return true;
}