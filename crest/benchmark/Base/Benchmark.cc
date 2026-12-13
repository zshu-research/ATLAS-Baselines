#include "Base/Benchmark.h"

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <unistd.h>

#include "common/Type.h"
#include "db/AddressCache.h"
#include "mempool/BufferManager.h"
#include "mempool/Coroutine.h"
#include "rdma/MemoryRegion.h"
#include "transaction/TimestampGen.h"
#include "transaction/Txn.h"

Status Benchmark::Initialize(const BenchmarkConfig &config) {
    // Store the configuration structs for further use
    config_ = config;
    thread_ctxs_ = new ThreadCtx[config.thread_num];
    thread_num_ = config.thread_num;
    std::memset(g_tried_txn_count, 0, sizeof(g_tried_txn_count));
    std::memset(g_committed_txn_count, 0, sizeof(g_committed_txn_count));

    // Configuration based on this benchmark runs on CN or MN:
    if (IsCN()) {
        // Create memcached wrapper to synchronize different CNs
        // For simplicity, we use the first memory node's IP address as the memcached server
        memcached_ = new MemcachedWrapper(config.node_init_attr.num_cns, config.NodeId(),
                                          config.pool_attr[0].ip, NodeInitAttr::MEMCACHED_PORT);

        // Create the Pool manager for each thread first
        rdma::Context *ctx =
            new rdma::Context(config.node_init_attr.devname, config.node_init_attr.ib_port,
                              config.node_init_attr.gid_idx);
        Status s = ctx->Init();
        ASSERT(s.ok(), "Create context failed");
        rdma::MemoryRegion *mr = new rdma::MemoryRegion(ctx, config.node_init_attr.mr_size);

        rdma::Context *curr_ctx = ctx;
        rdma::MemoryRegion *curr_mr = mr;

        char *buf_addr = (char *)mr->data();
        size_t buf_sz = mr->size();

        const int CtxSharedNum = 64;

        RecordHandleDB *record_handle_db = new RecordHandleDB(16);

        // The base initialization function only needs to create establish the RDMA connection
        for (int tid = 0; tid < config.thread_num; ++tid) {
            ThreadCtx *t_ctx = &thread_ctxs_[tid];

            t_ctx->stats = new Statistics();
            t_ctx->pool = new Pool(config.node_init_attr, t_ctx->stats);
            // All threads share the same local database
            t_ctx->record_handle_db = record_handle_db;
            t_ctx->measurement_enabled = &measurement_enabled_;

            // t_ctx->pool = new Pool(config.node_init_attr, t_ctx->stats);
            t_ctx->config = config;

            t_ctx->latency_capacity =
                std::max<size_t>(1, (config.txn_num + config.thread_num - 1) /
                                        config.thread_num);
            t_ctx->txn_latency = new int[t_ctx->latency_capacity]();
            t_ctx->txn_exec_latency = new int[t_ctx->latency_capacity]();
            t_ctx->txn_validate_latency = new int[t_ctx->latency_capacity]();
            t_ctx->txn_commit_latency = new int[t_ctx->latency_capacity]();

            // Even though we assign each thread with dedicated QueuePair, they still incurs the
            // implicit contention on the doorbell register and limits the concurrency, which is
            // confirmed by the ASPLOS'24 paper:
            //   * Scaling Up Memory Disaggregated Applications with Smart.
            // According to this paper, the default number of doorbell register allocated from one
            // ibv_context is 16, thus we only allow at most 16 threads to share the same
            // ibv_context. In this way, every thread can read-write a "private" doorbell register
            // and thus avoids contention. However, we find that such optimization has no effect on
            // the overall performance as the transactional system spent most of its time on
            // transaction logic, e.g., check lock results, execute transaction update, and so on.
            if (tid > 0 && tid % CtxSharedNum == 0) {
                curr_ctx =
                    new rdma::Context(config.node_init_attr.devname, config.node_init_attr.ib_port,
                                      config.node_init_attr.gid_idx);
                s = curr_ctx->Init();
                ASSERT(s.ok(), "Create context failed");
                curr_mr = new rdma::MemoryRegion(curr_ctx, buf_addr, buf_sz);
            }

            // CN threads build connection to all MNs
            s = t_ctx->pool->BuildConnection(curr_ctx, curr_mr, config.pool_attr, 1);
            ASSERT(s.ok(), "Thread%d build connection failed", tid);
#if REPLICATION_EVAL
            std::cout << "REPLICATION_EVAL_QP_READY schema=1 system=crest cn_id="
                      << config.NodeId() << " local_tid=" << tid
                      << " mn_data_qps=" << config.pool_attr.size() << std::endl;
#else
            if (CnScalingModeEnabled()) {
                std::cout << "CN_SCALING_EVAL_QP_READY schema=1 system=crest cn_id="
                          << config.NodeId() << " local_tid=" << tid
                          << " mn_data_qps=" << config.pool_attr.size() << std::endl;
            }
#endif

            t_ctx->local_tid = tid;
            t_ctx->global_tid = config.NodeId() * config.ThreadPerCN() + tid;
            CoroutineScheduler *sched =
                new CoroutineScheduler(t_ctx->local_tid, t_ctx->config.coro_num, t_ctx->stats);
            t_ctx->pool->SetCoroSched(sched);
        }

        // Just simply use one pool structure
        this->pool_ = thread_ctxs_[0].pool;

    } else if (IsMN()) {
        // For memory node, set the memcached server id to be itself
        memcached_ = new MemcachedWrapper(config.node_init_attr.num_cns, config.NodeId(),
                                          config.node_init_attr.ip, NodeInitAttr::MEMCACHED_PORT);
        // Initialize memcached value
        memcached_->ConnectToMemcached();
        memcached_->ResetServerNum();
        Pool *pool = new Pool(config.node_init_attr);
        Status s = pool->CreateLocalMemoryRegion();
        ASSERT(s.ok(), "MN initialize local memory region failed");
        LOG_INFO("Create memory region %#llx, size %lu GiB",
                 pool->GetLocalMemoryRegionToken().get_region_addr(),
                 pool->GetLocalMemoryRegionToken().get_region_size() / (1 << 30));
        this->pool_ = pool;
    }
    return Status::OK();
}

void Benchmark::ResetBenchmarkStart() {
    ready_worker_num_.store(0, std::memory_order_relaxed);
    benchmark_start_.store(false, std::memory_order_relaxed);
    measurement_enabled_.store(false, std::memory_order_relaxed);
#if !REPLICATION_EVAL
    cn_scaling_eval_mode_ = CnScalingModeEnabled();
#endif
}

void Benchmark::WaitForWorkersReady() {
    while (ready_worker_num_.load(std::memory_order_acquire) != thread_num_) {
        usleep(100);
    }

    const char* ready_path = std::getenv("BENCH_READY_FILE");
    const char* start_path = std::getenv("BENCH_START_FILE");
    if (ready_path == nullptr && start_path == nullptr) {
#if REPLICATION_EVAL
        ASSERT(false, "CREST replication evaluation requires a coordinated start barrier");
#else
        ASSERT(!cn_scaling_eval_mode_,
               "CREST CN-scaling evaluation requires a coordinated start barrier");
#endif
        benchmark_start_.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::seconds(2));
        measurement_enabled_.store(true, std::memory_order_release);
        return;
    }
    ASSERT(ready_path != nullptr && start_path != nullptr,
           "BENCH_READY_FILE and BENCH_START_FILE must be set together");

    {
        std::ofstream ready_file(ready_path, std::ios::trunc);
        ASSERT(ready_file.good(), "Cannot create benchmark ready file %s", ready_path);
        ready_file << getpid() << std::endl;
    }

    uint64_t start_time_ns = 0;
    while (start_time_ns == 0) {
        std::ifstream start_file(start_path);
        if (start_file) start_file >> start_time_ns;
        if (start_time_ns == 0) usleep(1000);
    }

    timespec start_time{
        .tv_sec = static_cast<time_t>(start_time_ns / 1000000000ULL),
        .tv_nsec = static_cast<long>(start_time_ns % 1000000000ULL),
    };
    int rc;
    do {
        rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &start_time, nullptr);
    } while (rc == EINTR);
    ASSERT(rc == 0, "clock_nanosleep benchmark barrier failed: %s", std::strerror(rc));
    benchmark_start_.store(true, std::memory_order_release);
#if REPLICATION_EVAL
    const char* mode = std::getenv("REPLICATION_EVAL_MODE");
    const char* warmup = std::getenv("REPLICATION_EVAL_WARMUP_SECONDS");
    const char* duration = std::getenv("REPLICATION_EVAL_RUN_SECONDS");
    ASSERT(mode != nullptr && std::strcmp(mode, "native_replication") == 0 &&
               warmup != nullptr && std::strcmp(warmup, "2") == 0 &&
               duration != nullptr && std::strcmp(duration, "60") == 0 &&
               config_.NumOfMNs() == 3 && config_.NumOfCNs() == 6,
           "CREST replication configuration is invalid");
    replication_eval_warmup_start_realtime_ns_ = start_time_ns;
    replication_eval_measurement_start_realtime_ns_ = start_time_ns + 2000000000ULL;
    timespec measurement_start{
        .tv_sec = static_cast<time_t>(
            replication_eval_measurement_start_realtime_ns_ / 1000000000ULL),
        .tv_nsec = static_cast<long>(
            replication_eval_measurement_start_realtime_ns_ % 1000000000ULL),
    };
    do {
        rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &measurement_start, nullptr);
    } while (rc == EINTR);
    ASSERT(rc == 0, "CREST replication warmup wait failed: %s", std::strerror(rc));
    measurement_enabled_.store(true, std::memory_order_release);
    LOG_INFO(
        "REPLICATION_EVAL_MEASUREMENT_START schema=1 system=crest cn_id=%u memory_nodes=3 "
        "replication_degree=2 workload=%s threads=%d command_coro_arg=%d "
        "warmup_seconds=2 duration_seconds=60 warmup_start_realtime_ns=%lu "
        "measurement_start_realtime_ns=%lu latency=committed_only",
        config_.NodeId(), config_.workload.c_str(), config_.thread_num,
        config_.coro_num, replication_eval_warmup_start_realtime_ns_,
        replication_eval_measurement_start_realtime_ns_);
#else
    if (cn_scaling_eval_mode_) {
        const char* warmup = std::getenv("CN_SCALING_EVAL_WARMUP_SECONDS");
        const char* duration = std::getenv("CN_SCALING_EVAL_RUN_SECONDS");
        ASSERT(warmup != nullptr && std::strcmp(warmup, "2") == 0 &&
                   duration != nullptr && std::strcmp(duration, "60") == 0 &&
                   config_.NumOfMNs() == 1 && config_.NumOfCNs() >= 1 &&
                   config_.NumOfCNs() <= kMaxComputeNodeNum && config_.dura == 60,
               "CREST CN-scaling configuration is invalid");
        cn_scaling_eval_measurement_start_realtime_ns_ = start_time_ns + 2000000000ULL;
        timespec measurement_start{
            .tv_sec = static_cast<time_t>(
                cn_scaling_eval_measurement_start_realtime_ns_ / 1000000000ULL),
            .tv_nsec = static_cast<long>(
                cn_scaling_eval_measurement_start_realtime_ns_ % 1000000000ULL),
        };
        do {
            rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &measurement_start, nullptr);
        } while (rc == EINTR);
        ASSERT(rc == 0, "CREST CN-scaling warmup wait failed: %s", std::strerror(rc));
        measurement_enabled_.store(true, std::memory_order_release);
        LOG_INFO(
            "CN_SCALING_EVAL_MEASUREMENT_START schema=1 system=crest cn_id=%u compute_nodes=%lu "
            "memory_nodes=1 workload=%s threads=%d command_coro_arg=%d "
            "warmup_seconds=2 duration_seconds=60 warmup_start_realtime_ns=%lu "
            "measurement_start_realtime_ns=%lu latency=committed_only",
            config_.NodeId(), config_.NumOfCNs(), config_.workload.c_str(),
            config_.thread_num, config_.coro_num, start_time_ns,
            cn_scaling_eval_measurement_start_realtime_ns_);
    } else {
        const uint64_t measurement_start_realtime_ns = start_time_ns + 2000000000ULL;
        timespec measurement_start{
            .tv_sec = static_cast<time_t>(measurement_start_realtime_ns / 1000000000ULL),
            .tv_nsec = static_cast<long>(measurement_start_realtime_ns % 1000000000ULL),
        };
        do {
            rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &measurement_start, nullptr);
        } while (rc == EINTR);
        ASSERT(rc == 0, "CREST warmup wait failed: %s", std::strerror(rc));
        measurement_enabled_.store(true, std::memory_order_release);
    }
#endif
}

void Benchmark::WaitForBenchmarkStart() {
    ready_worker_num_.fetch_add(1, std::memory_order_acq_rel);
    while (!benchmark_start_.load(std::memory_order_acquire)) {
        usleep(100);
    }
}

void Benchmark::RunStatsReporter(int sec) {
    uint64_t last_committed = 0, last_tried = 0;
#if REPLICATION_EVAL
    const uint64_t measurement_end_realtime_ns =
        replication_eval_measurement_start_realtime_ns_ + 60000000000ULL;
#else
    // Ticker for every one second
    Timer timer;
    timer.reset();
    const uint64_t cn_scaling_eval_measurement_end_realtime_ns =
        cn_scaling_eval_measurement_start_realtime_ns_ + 60000000000ULL;
#endif
    // Run for 60 seconds
    const int sleep_interval = 500;  // ms
#if REPLICATION_EVAL
    while (true) {
        timespec now;
        int rc = clock_gettime(CLOCK_REALTIME, &now);
        ASSERT(rc == 0, "CREST replication clock_gettime failed: %s", std::strerror(errno));
        const uint64_t now_ns =
            static_cast<uint64_t>(now.tv_sec) * 1000000000ULL + now.tv_nsec;
        if (now_ns >= measurement_end_realtime_ns) break;
        const uint64_t remaining_ns = measurement_end_realtime_ns - now_ns;
        const uint64_t sleep_ms =
            std::min<uint64_t>(sleep_interval, (remaining_ns + 999999ULL) / 1000000ULL);
        std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
#else
    while (true) {
        uint64_t sleep_for_ms = sleep_interval;
        if (cn_scaling_eval_mode_) {
            timespec now;
            int rc = clock_gettime(CLOCK_REALTIME, &now);
            ASSERT(rc == 0, "CREST CN-scaling clock_gettime failed: %s", std::strerror(errno));
            const uint64_t now_ns =
                static_cast<uint64_t>(now.tv_sec) * 1000000000ULL + now.tv_nsec;
            if (now_ns >= cn_scaling_eval_measurement_end_realtime_ns) break;
            const uint64_t remaining_ns = cn_scaling_eval_measurement_end_realtime_ns - now_ns;
            sleep_for_ms = std::min<uint64_t>(
                sleep_interval, (remaining_ns + 999999ULL) / 1000000ULL);
        } else if (timer.s_elapse() >= sec) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(sleep_for_ms));
#endif
        uint64_t curr_committed = 0, curr_tried = 0;
        for (int tid = 0; tid < thread_num_; ++tid) {
            curr_committed += g_committed_txn_count[tid][0];
            curr_tried += g_tried_txn_count[tid][0];
        }
        LOG_INFO(
            "Tried txn thpt: %.2lf KOPS, committed txn thpt: %.2lf KOPS, abort "
            "rate: %.2lf",
            (curr_tried - last_tried) / 1000.0 * ((double)1000 / sleep_interval),
            (curr_committed - last_committed) / 1000.0 * ((double)1000 / sleep_interval),
            1.0 - (double)curr_committed / curr_tried);
        last_committed = curr_committed;
        last_tried = curr_tried;
    }
#if REPLICATION_EVAL
    timespec measurement_end{
        .tv_sec = static_cast<time_t>(measurement_end_realtime_ns / 1000000000ULL),
        .tv_nsec = static_cast<long>(measurement_end_realtime_ns % 1000000000ULL),
    };
    int rc;
    do {
        rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &measurement_end, nullptr);
    } while (rc == EINTR);
    ASSERT(rc == 0, "CREST replication measurement-end wait failed: %s", std::strerror(rc));
    measurement_enabled_.store(false, std::memory_order_release);
    LOG_INFO(
        "REPLICATION_EVAL_MEASUREMENT_END schema=1 system=crest cn_id=%u "
        "measurement_end_realtime_ns=%lu",
        config_.NodeId(), measurement_end_realtime_ns);
#else
    if (cn_scaling_eval_mode_) {
        timespec measurement_end{
            .tv_sec = static_cast<time_t>(
                cn_scaling_eval_measurement_end_realtime_ns / 1000000000ULL),
            .tv_nsec = static_cast<long>(
                cn_scaling_eval_measurement_end_realtime_ns % 1000000000ULL),
        };
        int rc;
        do {
            rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &measurement_end, nullptr);
        } while (rc == EINTR);
        ASSERT(rc == 0, "CREST CN-scaling measurement-end wait failed: %s", std::strerror(rc));
        measurement_enabled_.store(false, std::memory_order_release);
        LOG_INFO(
            "CN_SCALING_EVAL_MEASUREMENT_END schema=1 system=crest cn_id=%u "
            "measurement_end_realtime_ns=%lu",
            config_.NodeId(), cn_scaling_eval_measurement_end_realtime_ns);
    } else {
        measurement_enabled_.store(false, std::memory_order_release);
    }
#endif
}

void Benchmark::ReportMergedThreadResults() {
    Statistics &stats = *thread_ctxs_[0].stats;
    for (int i = 1; i < thread_num_; ++i) {
        stats.Merge(thread_ctxs_[i].stats);
    }
    // Report overall throughput
    uint64_t all_tried = 0, all_committed = 0;
    double tried_thpt = 0.0, committed_thpt = 0.0;
    for (int i = 0; i < thread_num_; ++i) {
        all_tried += g_tried_txn_count[i][0];
        all_committed += g_committed_txn_count[i][0];
        tried_thpt += g_tried_txn_thpt[i];
        committed_thpt += g_committed_txn_thpt[i];
    }

    // Report overall latency
    std::vector<int> all_latency;
    std::vector<int> all_exec_latency;
    std::vector<int> all_validate_latency;
    std::vector<int> all_commit_latency;
    for (int i = 0; i < thread_num_; ++i) {
        ThreadCtx *t_ctx = &thread_ctxs_[i];
        const size_t latency_sample_count = t_ctx->latency_sample_count;
        ASSERT(latency_sample_count <= t_ctx->latency_capacity,
               "Latency sample capacity exceeded: samples=%zu capacity=%zu",
               latency_sample_count, t_ctx->latency_capacity);
        std::vector<int> txn_latency(t_ctx->txn_latency,
                                     t_ctx->txn_latency + latency_sample_count);
        all_latency.insert(all_latency.end(), txn_latency.begin(), txn_latency.end());

        std::vector<int> txn_exec_latency(t_ctx->txn_exec_latency,
                                          t_ctx->txn_exec_latency + latency_sample_count);
        all_exec_latency.insert(all_exec_latency.end(), txn_exec_latency.begin(),
                                txn_exec_latency.end());

        std::vector<int> txn_validate_latency(t_ctx->txn_validate_latency,
                                              t_ctx->txn_validate_latency + latency_sample_count);
        all_validate_latency.insert(all_validate_latency.end(), txn_validate_latency.begin(),
                                    txn_validate_latency.end());

        std::vector<int> txn_commit_latency(t_ctx->txn_commit_latency,
                                            t_ctx->txn_commit_latency + latency_sample_count);
        all_commit_latency.insert(all_commit_latency.end(), txn_commit_latency.begin(),
                                  txn_commit_latency.end());
    }
    ASSERT(!all_latency.empty(), "No committed transaction latency samples were recorded");
    std::sort(all_latency.begin(), all_latency.end());
    int avg_latency =
        std::accumulate(all_latency.begin(), all_latency.end(), static_cast<long long>(0)) /
        static_cast<long long>(all_latency.size());
    int p50_latency = all_latency[all_latency.size() * 0.5];
    int p90_latency = all_latency[all_latency.size() * 0.9];
    int p99_latency = all_latency[all_latency.size() * 0.99];
    int p999_latency = all_latency[all_latency.size() * 0.999];

    int avg_exec_latency = std::accumulate(all_exec_latency.begin(), all_exec_latency.end(),
                                           static_cast<long long>(0)) /
                           static_cast<long long>(all_exec_latency.size());
    int avg_validate_latency =
        std::accumulate(all_validate_latency.begin(), all_validate_latency.end(),
                        static_cast<long long>(0)) /
        static_cast<long long>(all_validate_latency.size());
    int avg_commit_latency = std::accumulate(all_commit_latency.begin(), all_commit_latency.end(),
                                             static_cast<long long>(0)) /
                             static_cast<long long>(all_commit_latency.size());

    const char* latency_path = std::getenv("BENCH_LATENCY_FILE");
    if (latency_path != nullptr && latency_path[0] != '\0') {
        std::ofstream output(latency_path, std::ios::binary | std::ios::trunc);
        ASSERT(output.good(), "Cannot create benchmark latency file %s", latency_path);
        constexpr char kMagic[8] = {'L', 'A', 'T', 'D', 'B', 'L', '1', '\0'};
        const uint64_t count = all_latency.size();
        output.write(kMagic, sizeof(kMagic));
        output.write(reinterpret_cast<const char*>(&count), sizeof(count));
        for (int latency : all_latency) {
            const double value = latency;
            output.write(reinterpret_cast<const char*>(&value), sizeof(value));
        }
        ASSERT(output.good(), "Cannot write benchmark latency file %s", latency_path);
    }

    if (!config_.output_dir.empty()) {
        // Create the output directory if not exists
        if (!std::filesystem::exists(config_.output_dir)) {
            std::filesystem::create_directories(config_.output_dir);
        }
        std::string res_file = config_.output_dir + "/results.txt";
        std::string detail_file = config_.output_dir + "/details.txt";

        std::ofstream res_of;
        res_of.open(res_file, std::ofstream::out | std::ofstream::app);
        res_of << "crest " << tried_thpt * 1000.0 << " " << committed_thpt * 1000.0 << " "
               << avg_latency << " " << p50_latency << " " << p90_latency << " " << p99_latency
               << " " << p999_latency << " " << avg_exec_latency << " " << avg_validate_latency
               << " " << avg_commit_latency << "\n";
        res_of.close();

        std::ofstream detail_of;
        detail_of.open(detail_file, std::ofstream::out | std::ofstream::app);
        detail_of << "[Threads: " << config_.thread_num << "  Coroutine: " << config_.coro_num
                  << " ]\n";
        detail_of << stats.ToString() << "\n\n\n";
        detail_of.close();
    }

    // Print to the console for illustration
    std::cout << stats.ToString() << "\n";
    std::cout << "Tried: " << all_tried << " Committed: " << all_committed << "\n";
    std::cout << "Tried Throughput: " << tried_thpt * 1000.0 << " KOPS, "
              << "Commit Troughput: " << committed_thpt * 1000.0 << " KOPS \n";

    std::cout << "Average latency: " << avg_latency << " us, "
              << "P50 latency: " << p50_latency << " us, "
              << "P90 latency: " << p90_latency << " us, "
              << "P99 latency: " << p99_latency << " us\n";
}

BufferAllocationParam Benchmark::ParseAllocationParam(const BenchmarkConfig &config,
                                                      MemoryRegionToken mr_token) {
    BufferAllocationParam param;
    size_t log_size_per_thread = LogManager::PER_COODINATOR_LOG_SIZE * 2 * config.coro_num;
    param.log_size_per_thread = log_size_per_thread;
    char *mr_addr = (char *)(mr_token.get_region_addr());
    param.log_buffer_size = log_size_per_thread * config.thread_num;
    param.log_buffer_base = mr_addr;
    param.data_buffer_size = mr_token.get_region_size() - param.log_buffer_size;
    param.data_buffer_base = mr_addr + param.log_buffer_size;
    this->buf_allocate_param_ = param;
    return param;
}
