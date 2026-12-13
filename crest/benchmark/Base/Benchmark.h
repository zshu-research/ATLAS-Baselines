#pragma once

#include <pthread.h>
#include <sched.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "Base/BenchConfig.h"
#include "Base/Memcached.h"
#include "common/Config.h"
#include "common/Type.h"
#include "db/AddressCache.h"
#include "db/Db.h"
#include "mempool/BufferManager.h"
#include "mempool/Coroutine.h"
#include "mempool/Pool.h"
#include "mempool/PoolMeta.h"
#include "rdma/MemoryRegion.h"
#include "transaction/Txn.h"

struct BufferAllocationParam {
    char* log_buffer_base;
    size_t log_buffer_size;
    size_t log_size_per_thread;
    char* data_buffer_base;
    size_t data_buffer_size;
};

class Benchmark {
   public:
    static constexpr size_t kMaxThreadNum = 64;

    static constexpr size_t kMaxComputeNodeNum = 8;

    static constexpr size_t kMaxGlobalThreadNum = kMaxThreadNum * kMaxComputeNodeNum;

    static const int kRecordMax = 10000000;

    static bool CnScalingModeEnabled() {
        const char* mode = std::getenv("CN_SCALING_EVAL_MODE");
        return mode != nullptr && std::strcmp(mode, "cn_scaling") == 0;
    }

    uint64_t EffectiveMeasurementDurationUs(uint64_t observed_us) const {
        return config_.dura > 0
                   ? static_cast<uint64_t>(config_.dura) * 1000000ULL
                   : observed_us;
    }

   public:
    struct BenchmarkConfig {
        std::string workload;                   // name of the workload
        int thread_num;                         // number of threads to execute
        int coro_num;                           // number of coroutine for each thread
        int dura;                               // duration to run the benchmark (in seconds)
        int txn_num;                            // Execute #txn_num transactions
        NodeInitAttr node_init_attr;            // Information to start context on this Node
        std::vector<RemoteNodeAttr> pool_attr;  // Information to contact other nodes
        bool replay;
        void* workload_config;   // Workload-specific configuration
        std::string output_dir;  // Path to the output directory

        int NumOfMNs() const { return node_init_attr.num_mns; }

        int NumOfCNs() const { return node_init_attr.num_cns; }

        int ThreadPerCN() const { return thread_num; }

        node_id_t NodeId() const { return node_init_attr.nid; }
    };

    struct ThreadCtx {
        // Initialized by the base class
        ThreadId local_tid;
        ThreadId global_tid;
        Pool* pool;  // Thread local data
        // Pool* pools[8]; // Per-Coroutine Pool
        Statistics* stats;
        TimestampGenerator* ts_generator;
        BufferManager* buffer_manager;
        LogManager* txn_log[MAX_CORO_NUM];
        AddressCache* address_cache;
        BenchmarkConfig config;  // configuration for benchmarks
        RecordHandleDB* record_handle_db;

        // Initialize by the derived class
        Db* db;
        void* workload_ctx;
        std::thread* t;

        // pointer to an array recording the transaction each thread has tried
        uint64_t* tried_txn_count;

        // pointer to an array recording the transaction each thread has committed
        uint64_t* committed_txn_count;

        // Latency of the committed transactions
        uint64_t* committed_txn_lat;

        double* tried_txn_thpt;

        double* committed_txn_thpt;

        std::atomic<bool> signal_stop;

        int* txn_latency;

        int* txn_exec_latency;

        int* txn_validate_latency;

        int* txn_commit_latency;

        size_t latency_capacity;
        size_t latency_sample_count = 0;

        void RecordLatencySample(int latency, int exec_latency = 0,
                                 int validate_latency = 0,
                                 int commit_latency = 0) {
            if (latency_sample_count >= latency_capacity) {
                return;
            }
            const size_t id = latency_sample_count++;
            txn_latency[id] = latency;
            txn_exec_latency[id] = exec_latency;
            txn_validate_latency[id] = validate_latency;
            txn_commit_latency[id] = commit_latency;
        }

        void Join() { return t->join(); }

        void SignalStop() { signal_stop.store(true); }

        std::atomic<bool>* measurement_enabled;

        bool MeasureTransaction() const {
            return measurement_enabled->load(std::memory_order_acquire);
        }

        bool FinishMeasuredTransaction(bool began_measured) const {
            return began_measured &&
                   measurement_enabled->load(std::memory_order_acquire);
        }
    };

   public:
    Benchmark() = default;

    virtual ~Benchmark() {
        if (thread_ctxs_ != nullptr) {
            delete[] thread_ctxs_;
        }
        if (pool_ != nullptr) {
            delete pool_;
        }
        delete memcached_;
    }

    node_id_t MyNodeId() const { return config_.node_init_attr.nid; }

    // The base class initialization only do simple mempool initialization works
    virtual Status Initialize(const BenchmarkConfig& config);

    virtual void PrepareWorkloads() = 0;

    virtual Status Run() = 0;

    bool IsCN() const { return config_.node_init_attr.node_type == kCN; }

    bool IsMN() const { return config_.node_init_attr.node_type == kMN; }

    static void Poll(coro_yield_t& yield, ThreadCtx* t_ctx) {
        auto sched = t_ctx->pool->GetCoroSched();
        while (true) {
            coro_id_t coro_id = -1;
            sched->PollCompletionQueue(&coro_id);
            // Run the next coroutine
            Coroutine* next = sched->Head()->next_coro;
            if (next->coro_id != 0) {
                // Run the next coroutine
                sched->RunCoroutine(next, yield);
            }

            // If all coroutines are done, the poll coroutine should break:
            if (sched->CheckAllCoroutineFinished()) {
                break;
            }
        }
    }

    static void BindWorkerToCpu(ThreadCtx* t_ctx) {
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(t_ctx->local_tid, &cpuset);
        int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpuset), &cpuset);
        ASSERT(rc == 0, "Thread%lu bind to CPU%lu failed: %d", t_ctx->local_tid,
               t_ctx->local_tid, rc);
    }

    BufferAllocationParam ParseAllocationParam(const BenchmarkConfig& config,
                                               MemoryRegionToken mr_token);

    void RunStatsReporter(int sec);

    void ReportMergedThreadResults();

    void ResetBenchmarkStart();

    void WaitForWorkersReady();

    void WaitForBenchmarkStart();

    void RunDebugMode(Db* db) {
        INVARIANT(IsMN());
#if REPLICATION_EVAL
        for (int table_id = 0; table_id < db->GetTableNumber(); ++table_id) {
            DbTable* table = db->GetTable(table_id);
            ASSERT(table != nullptr, "CREST replication table is missing");
            const char* role =
                table->GetTableType() == TableType::PRIMARY ? "primary" :
                table->GetTableType() == TableType::BACKUP ? "backup" : "none";
            std::cout << "REPLICATION_EVAL_MN_LAYOUT schema=1 system=crest mn_id="
                      << config_.NodeId() << " workload=" << config_.workload
                      << " table=" << table_id << " role=" << role
                      << " population_bytes=" << table->GetTableSize()
                      << " replication_degree=2" << std::endl;
        }
#endif
        uint64_t arg_a;
        uint64_t arg_b;
        std::string cmd;
        while (true) {
            std::cout << "input your command:";
            std::cin >> cmd;
            if (cmd == "query") {
                std::cout << "input your argument: <table_id>, <key>\n";
                std::cin >> arg_a >> arg_b;
                TableId tbl_id = static_cast<TableId>(arg_a);
                RecordKey row_key = static_cast<RecordKey>(arg_b);
                if (tbl_id >= db->GetTableNumber()) {
                    std::cout << "TableId out of range" << std::endl;
                    continue;
                }
                std::cout << db->GetTable(tbl_id)->DataString(row_key) << std::endl;
#if REPLICATION_EVAL
            } else if (cmd == "o") {
                std::cin >> arg_a >> arg_b;
                TableId tbl_id = static_cast<TableId>(arg_a);
                RecordKey row_key = static_cast<RecordKey>(arg_b);
                ASSERT(tbl_id < db->GetTableNumber(), "CREST replication table id out of range");
                DbTable* table = db->GetTable(tbl_id);
                const char* role =
                    table->GetTableType() == TableType::PRIMARY ? "primary" :
                    table->GetTableType() == TableType::BACKUP ? "backup" : "none";
                std::cout << "REPLICATION_EVAL_REPLICA_ORACLE schema=1 system=crest mn_id="
                          << config_.NodeId() << " workload=" << config_.workload
                          << " table=" << tbl_id << " key=" << row_key
                          << " role=" << role << " "
                          << table->ReplicationRecordOracle(row_key) << std::endl;
#endif
            } else if (cmd == "log") {
                ThreadId tid = static_cast<ThreadId>(arg_a);
                coro_id_t cid = static_cast<coro_id_t>(arg_b);
                std::cout << restorer_->LogEntryToString(tid, cid) << std::endl;
            } else if (cmd == "quit") {
                break;
            }
        }
    }

   protected:
    ThreadCtx* thread_ctxs_ = nullptr;
    int thread_num_;
    uint64_t g_tried_txn_count[kMaxThreadNum][8];
    uint64_t g_committed_txn_count[kMaxThreadNum][8];
    uint64_t g_txn_lat[kMaxThreadNum][kRecordMax];
    double g_committed_txn_thpt[kMaxThreadNum], g_tried_txn_thpt[kMaxThreadNum];
    BenchmarkConfig config_;
    Pool* pool_ = nullptr;
    DbRestorer* restorer_ = nullptr;
    MemcachedWrapper* memcached_ = nullptr;
    BufferAllocationParam buf_allocate_param_;
    std::atomic<int> ready_worker_num_{0};
    std::atomic<bool> benchmark_start_{false};
    std::atomic<bool> measurement_enabled_{false};
    uint64_t replication_eval_warmup_start_realtime_ns_{0};
    uint64_t replication_eval_measurement_start_realtime_ns_{0};
    bool cn_scaling_eval_mode_{false};
    uint64_t cn_scaling_eval_measurement_start_realtime_ns_{0};
};
