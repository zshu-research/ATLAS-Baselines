#pragma once

#include <infiniband/verbs.h>

#include <cstring>

#include "common/Type.h"
#include "rdma/RdmaBatch.h"
#include "util/Macros.h"

struct WriteRecordBatch {
    ibv_send_wr wrs[2];
    ibv_sge sges[2];
    ibv_send_wr* bad_wr;
    node_id_t nid;

    WriteRecordBatch() {}

    void WriteColumns(void* laddr, size_t sz, PoolPtr raddr) {
        // ASSERT(sz != 64, "Invalid size");
        this->nid = NodeId(raddr);
        ibv_sge& sge = sges[0];
        ibv_send_wr& wr = wrs[0];

        sge.addr = (uint64_t)laddr;
        sge.length = (uint32_t)sz;

        std::memset(&wr, 0, sizeof(wr));
        wr.wr.rdma.remote_addr = NodeAddress(raddr);
        wr.opcode = IBV_WR_RDMA_WRITE;
        // Not signal this element
        wr.send_flags = 0;

        wr.num_sge = 1;
        wr.sg_list = &sge;
    }

    void WriteSubversions(void* laddr, size_t sz, PoolPtr raddr) {
        // ASSERT(sz != 64, "Invalid size");
        this->nid = NodeId(raddr);
        ibv_sge& sge = sges[1];
        ibv_send_wr& wr = wrs[1];

        sge.addr = (uint64_t)laddr;
        sge.length = (uint32_t)sz;

        std::memset(&wr, 0, sizeof(wr));
        wr.wr.rdma.remote_addr = NodeAddress(raddr);
        wr.opcode = IBV_WR_RDMA_WRITE;
        // The last request should be signaled
        wr.send_flags = IBV_SEND_SIGNALED;

        if (sz < rdma::RdmaConfig::MaxDoorbellInlineSize) {
            wr.send_flags |= IBV_SEND_INLINE;
        }

        wr.num_sge = 1;
        wr.sg_list = &sge;
    }
};

struct LockReadBatch {
    node_id_t nid;

    void* lock_laddr;
    uint64_t compare;
    uint64_t swap;
    uint64_t mask;
    uint64_t lock_raddr;

    void* read_laddr;
    size_t read_size;
    uint64_t read_raddr;

    LockReadBatch() {}

    void LockColumns(void* laddr, uint64_t compare, uint64_t swap, uint64_t mask, PoolPtr raddr) {
        this->nid = NodeId(raddr);
        this->lock_laddr = laddr;
        this->compare = compare;
        this->swap = swap;
        this->mask = mask;
        this->lock_raddr = NodeAddress(raddr);
    }

    void ReadRecord(void* laddr, size_t sz, PoolPtr raddr) {
        this->nid = NodeId(raddr);
        this->read_laddr = laddr;
        this->read_size = sz;
        this->read_raddr = NodeAddress(raddr);
    }
};
