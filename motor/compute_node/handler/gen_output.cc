// Author: Ming Zhang
// Copyright (c) 2023

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <climits>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fstream>
#include <iostream>
#include <mutex>
#include <thread>

#include "handler/handler.h"
#include "handler/worker.h"
#include "process/oplog.h"
#include "process/stat.h"
#include "util/json_config.h"
#include "base/timestamp.h"

///////////// For control and statistics ///////////////
TimeStampAllocator* global_timestamp;
std::atomic<uint64_t> connected_t_num;
std::atomic<uint64_t> connected_recovery_t_num;
std::atomic<bool> benchmark_start;
std::atomic<bool> benchmark_measurement_enabled{false};

std::vector<t_id_t> tid_vec;
std::vector<double> attemp_tp_vec;
std::vector<double> tp_vec;
std::vector<double> medianlat_vec;
std::vector<double> taillat_vec;
std::vector<double> latency_samples;
std::vector<double> cs_iops_tp_vec;
std::vector<double> rw_iops_tp_vec;
std::vector<double> band_tp_vec;
std::vector<uint64_t> total_try_times;
std::vector<uint64_t> total_commit_times;
std::vector<double> delta_usage;
#if MEMORY_ACCOUNTING
std::vector<uint64_t> memory_accounting_delta_bytes;
node_id_t memory_accounting_cn_id = -1;
#endif

// Get the frequency of accessing old versions
uint64_t access_old_version_cnt[MAX_TNUM_PER_CN];
uint64_t access_new_version_cnt[MAX_TNUM_PER_CN];

EventCount event_counter;
KeyCount key_counter;

// For crash recovery test
std::atomic<bool> to_crash[MAX_TNUM_PER_CN];
std::atomic<bool> report_crash[MAX_TNUM_PER_CN];
uint64_t try_times[MAX_TNUM_PER_CN];

std::atomic<bool> primary_fail;
std::atomic<bool> cannot_lock_new_primary;

std::atomic<bool> one_backup_fail;
std::atomic<bool> during_backup_recovery;

// For probing
std::atomic<int> probe_times;
std::atomic<bool> probe[MAX_TNUM_PER_CN];
std::vector<std::vector<TpProbe>> tp_probe_vec;
std::atomic<bool> is_running;

/////////////////////////////////////////////////////////

#if MEMORY_ACCOUNTING
uint32_t MemoryAccountingRunSeconds() {
  const char* mode = std::getenv("MEMORY_ACCOUNTING_MODE");
  const char* value = std::getenv("MEMORY_ACCOUNTING_RUN_SECONDS");
  if (mode == nullptr || strcmp(mode, "logical_bytes") != 0 ||
      value == nullptr || *value == '\0') {
    RDMA_LOG(FATAL)
        << "memory-accounting build requires MEMORY_ACCOUNTING_MODE=logical_bytes and "
        << "MEMORY_ACCOUNTING_RUN_SECONDS=60";
  }
  char* end = nullptr;
  errno = 0;
  unsigned long parsed = std::strtoul(value, &end, 10);
  if (errno != 0 || end == value || *end != '\0' || parsed != 60) {
    RDMA_LOG(FATAL) << "MEMORY_ACCOUNTING_RUN_SECONDS must equal 60";
  }
  return static_cast<uint32_t>(parsed);
}
#endif

void TimeStop(t_id_t thread_num_per_machine, int tp_probe_interval_us) {
  while (is_running) {
    usleep(tp_probe_interval_us);
    for (int i = 0; i < thread_num_per_machine; i++) {
      probe[i] = true;
    }
    probe_times++;
  }
}

uint64_t WaitForCoordinatedStart() {
  const char* ready_path = std::getenv("BENCH_READY_FILE");
  const char* start_path = std::getenv("BENCH_START_FILE");
  if (ready_path == nullptr && start_path == nullptr) {
    return 0;
  }
  if (ready_path == nullptr || start_path == nullptr) {
    RDMA_LOG(FATAL) << "BENCH_READY_FILE and BENCH_START_FILE must be set together";
  }

  {
    std::ofstream ready_file(ready_path, std::ios::trunc);
    if (!ready_file) {
      RDMA_LOG(FATAL) << "Cannot create benchmark ready file " << ready_path;
    }
    ready_file << getpid() << std::endl;
  }

  uint64_t start_time_ns = 0;
  while (start_time_ns == 0) {
    std::ifstream start_file(start_path);
    if (start_file) {
      start_file >> start_time_ns;
    }
    if (start_time_ns == 0) {
      usleep(1000);
    }
  }

  timespec start_time;
  start_time.tv_sec = static_cast<time_t>(start_time_ns / 1000000000ULL);
  start_time.tv_nsec = static_cast<long>(start_time_ns % 1000000000ULL);
  int rc;
  do {
    rc = clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &start_time, nullptr);
  } while (rc == EINTR);
  if (rc != 0) {
    RDMA_LOG(FATAL) << "clock_nanosleep benchmark barrier failed: " << rc;
  }
  return start_time_ns;
}

uint64_t ActivateMeasurement(uint64_t coordinated_start_realtime_ns) {
  uint64_t warmup_start_realtime_ns = coordinated_start_realtime_ns;
  if (coordinated_start_realtime_ns == 0) {
    timespec now{};
    clock_gettime(CLOCK_REALTIME, &now);
    warmup_start_realtime_ns =
        static_cast<uint64_t>(now.tv_sec) * 1000000000ULL + now.tv_nsec;
  }
  const uint64_t measurement_start_realtime_ns =
      warmup_start_realtime_ns + 2000000000ULL;
  timespec measurement_start{
      static_cast<time_t>(measurement_start_realtime_ns / 1000000000ULL),
      static_cast<long>(measurement_start_realtime_ns % 1000000000ULL)};
  int rc;
  do {
    rc = clock_nanosleep(
        CLOCK_REALTIME, TIMER_ABSTIME, &measurement_start, nullptr);
  } while (rc == EINTR);
  if (rc != 0) {
    RDMA_LOG(FATAL) << "warmup wait failed: " << rc;
  }
  benchmark_measurement_enabled.store(true, std::memory_order_release);
  return measurement_start_realtime_ns;
}

void WriteLatencySamples() {
  const char* path = std::getenv("BENCH_LATENCY_FILE");
  if (path == nullptr || path[0] == '\0') return;

  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output) {
    RDMA_LOG(FATAL) << "Cannot create benchmark latency file " << path;
  }
  constexpr char kMagic[8] = {'L', 'A', 'T', 'D', 'B', 'L', '1', '\0'};
  const uint64_t count = latency_samples.size();
  output.write(kMagic, sizeof(kMagic));
  output.write(reinterpret_cast<const char*>(&count), sizeof(count));
  if (count > 0) {
    output.write(reinterpret_cast<const char*>(latency_samples.data()),
                 count * sizeof(double));
  }
  if (!output) {
    RDMA_LOG(FATAL) << "Cannot write benchmark latency file " << path;
  }
}

void Handler::GenThreads(std::string bench_name) {
  WorkloadConfig::Initialize(bench_name);
  std::string config_filepath = "../../../config/cn_config.json";
  auto json_config = JsonConfig::load_file(config_filepath);
  auto client_conf = json_config.get("local_compute_node");
  node_id_t machine_num = (node_id_t)client_conf.get("machine_num").get_int64();
  node_id_t machine_id = (node_id_t)client_conf.get("machine_id").get_int64();
  t_id_t thread_num_per_machine = (t_id_t)client_conf.get("thread_num_per_machine").get_int64();
  const int coro_num = (int)client_conf.get("coroutine_num").get_int64();
#if REPLICATION_EVAL
  const char* replication_eval_mode = std::getenv("REPLICATION_EVAL_MODE");
  const char* replication_eval_warmup = std::getenv("REPLICATION_EVAL_WARMUP_SECONDS");
  const char* replication_eval_duration = std::getenv("REPLICATION_EVAL_RUN_SECONDS");
  if (replication_eval_mode == nullptr || strcmp(replication_eval_mode, "native_replication") != 0 ||
      replication_eval_warmup == nullptr || strcmp(replication_eval_warmup, "2") != 0 ||
      replication_eval_duration == nullptr || strcmp(replication_eval_duration, "60") != 0 ||
      BACKUP_NUM != 2) {
    RDMA_LOG(FATAL)
        << "replication build requires native_replication mode, BACKUP_NUM=2, "
           "2-second warmup, and 60-second measurement window";
  }
#endif
  benchmark_measurement_enabled.store(false, std::memory_order_release);
  int crash_tnum = 0;
#if MEMORY_ACCOUNTING
  const uint32_t memory_accounting_run_seconds = MemoryAccountingRunSeconds();
  memory_accounting_cn_id = machine_id;
  memory_accounting_delta_bytes.clear();
  RDMA_LOG(INFO) << "MEMORY_ACCOUNTING_RUNTIME"
                 << " schema=1"
                 << " mode=logical_bytes"
                 << " system=Motor"
                 << " duration_seconds=" << memory_accounting_run_seconds;
#endif

#if HAVE_COORD_CRASH
  crash_tnum = (int)client_conf.get("crash_tnum").get_int64();
#endif
  assert(machine_id >= 0 && machine_id < machine_num && thread_num_per_machine > 2 * crash_tnum);

  AddrCache* addr_caches = new AddrCache[thread_num_per_machine - crash_tnum];

  for (int i = 0; i < MAX_TNUM_PER_CN; i++) {
    access_old_version_cnt[i] = 0;
    access_new_version_cnt[i] = 0;
  }

  /*** Coordinator crash model
   * total: 40 threads
   * crash: 10 threads
   * ++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
   * |       20 good          |   10 will-crash    |   10 prepare   |
   * ++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
   */

#if HAVE_PRIMARY_CRASH
  primary_fail = false;
  cannot_lock_new_primary = false;
#endif

#if HAVE_BACKUP_CRASH
  one_backup_fail = false;
  during_backup_recovery = false;
#endif

#if HAVE_COORD_CRASH
  // Prepare crash info

  for (int i = 0; i < thread_num_per_machine; i++) {
    to_crash[i] = false;
    report_crash[i] = false;
  }
  memset((char*)try_times, 0, sizeof(try_times));
#endif

#if PROBE_TP
  probe_times = 0;
  for (int i = 0; i < thread_num_per_machine; i++) {
    probe[i] = false;
  }
  tp_probe_vec.resize(thread_num_per_machine);
#endif

  /* Start working */
  global_timestamp = new TimeStampAllocator();
  connected_t_num = 0;  // Sync all threads' RDMA QP connections
  connected_recovery_t_num = 0;
  benchmark_start = false;

  auto thread_arr = new std::thread[thread_num_per_machine];

  auto* global_meta_man = new MetaManager();
  RDMA_LOG(INFO) << "Alloc local memory: " << (size_t)(thread_num_per_machine * PER_THREAD_ALLOC_SIZE) / (1024 * 1024) << " MB. Waiting...";
  auto* global_rdma_region = new LocalRegionAllocator(global_meta_man, thread_num_per_machine);

  auto* global_delta_region = new RemoteDeltaRegionAllocator(global_meta_man, global_meta_man->remote_nodes);

  auto* global_locked_key_table = new LockedKeyTable[thread_num_per_machine * coro_num];

  auto* param_arr = new struct thread_params[thread_num_per_machine];

  TATP* tatp_client = nullptr;
  SmallBank* smallbank_client = nullptr;
  TPCC* tpcc_client = nullptr;

  if (bench_name == "tatp") {
    tatp_client = new TATP();
    total_try_times.resize(TATP_TX_TYPES, 0);
    total_commit_times.resize(TATP_TX_TYPES, 0);
  } else if (bench_name == "smallbank") {
    smallbank_client = new SmallBank();
    total_try_times.resize(SmallBank_TX_TYPES, 0);
    total_commit_times.resize(SmallBank_TX_TYPES, 0);
  } else if (bench_name == "tpcc") {
    tpcc_client = new TPCC();
    total_try_times.resize(TPCC_TX_TYPES, 0);
    total_commit_times.resize(TPCC_TX_TYPES, 0);
  } else if (bench_name == "micro") {
    total_try_times.resize(MICRO_TX_TYPES, 0);
    total_commit_times.resize(MICRO_TX_TYPES, 0);
  }

  RDMA_LOG(INFO) << "Running on isolation level: " << global_meta_man->iso_level;
  RDMA_LOG(INFO) << "Executing...";

  volatile bool should_stop = false;
  for (t_id_t i = 0; i < thread_num_per_machine - crash_tnum; i++) {
    param_arr[i].thread_local_id = i;
    param_arr[i].thread_global_id = (machine_id * thread_num_per_machine) + i;
    param_arr[i].coro_num = coro_num;
    param_arr[i].bench_name = bench_name;
    param_arr[i].global_meta_man = global_meta_man;
    param_arr[i].addr_cache = &(addr_caches[i]);
    param_arr[i].global_rdma_region = global_rdma_region;
    param_arr[i].global_delta_region = global_delta_region;
    param_arr[i].global_locked_key_table = global_locked_key_table;
    param_arr[i].running_tnum = thread_num_per_machine - crash_tnum;
    thread_arr[i] = std::thread(run_thread,
                                &param_arr[i],
                                tatp_client,
                                smallbank_client,
                                tpcc_client,
                                &(tp_probe_vec[i]),
                                &should_stop);

    /* Pin thread i to hardware thread i */
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(i, &cpuset);
    int rc = pthread_setaffinity_np(thread_arr[i].native_handle(), sizeof(cpu_set_t), &cpuset);
    if (rc != 0) {
      RDMA_LOG(WARNING) << "Error calling pthread_setaffinity_np: " << rc;
    }
  }

  while (connected_t_num != (thread_num_per_machine - crash_tnum)) {
    usleep(100);
  }
  RDMA_LOG(INFO) << "All local QPs are ready";
  const uint64_t coordinated_start_realtime_ns =
      WaitForCoordinatedStart();
  benchmark_start.store(true, std::memory_order_release);
  RDMA_LOG(INFO) << "Benchmark started";
#if REPLICATION_EVAL
  if (coordinated_start_realtime_ns == 0) {
    RDMA_LOG(FATAL) << "replication evaluation requires a coordinated start barrier";
  }
  const uint64_t measurement_start_realtime_ns =
      ActivateMeasurement(coordinated_start_realtime_ns);
  RDMA_LOG(INFO) << "REPLICATION_EVAL_MEASUREMENT_START"
                 << " schema=1 system=motor"
                 << " cn_id=" << machine_id
                 << " memory_nodes=" << (BACKUP_NUM + 1)
                 << " replication_degree=" << BACKUP_NUM
                 << " workload=" << bench_name
                 << " threads=" << thread_num_per_machine
                 << " command_coro_arg=" << coro_num
                 << " warmup_seconds=2 duration_seconds=60"
                 << " warmup_start_realtime_ns="
                 << coordinated_start_realtime_ns
                 << " measurement_start_realtime_ns="
                 << measurement_start_realtime_ns
                 << " latency=committed_only";
#else
  ActivateMeasurement(coordinated_start_realtime_ns);
#endif

#if PROBE_TP
  is_running = true;
  int tp_probe_inter_us = (int)client_conf.get("tp_probe_interval_ms").get_int64() * 1000;
  std::thread time_stop = std::thread(TimeStop, thread_num_per_machine, tp_probe_inter_us);
#endif

#if HAVE_PRIMARY_CRASH

  int crash_time_ms = (int)client_conf.get("crash_time_ms").get_int64();
  std::cerr << "sleeping " << (double)crash_time_ms / 1000.0 << " seconds..." << std::endl;
  usleep(crash_time_ms * 1000);

  std::cerr << "primary crashes!\n";

  primary_fail = true;
#endif

#if HAVE_BACKUP_CRASH
  int crash_time_ms = (int)client_conf.get("crash_time_ms").get_int64();
  std::cerr << "sleeping " << (double)crash_time_ms / 1000.0 << " seconds..." << std::endl;
  usleep(crash_time_ms * 1000);

  std::cerr << "backup crashes!\n";
  one_backup_fail = true;
#endif

#if HAVE_COORD_CRASH
  int crash_time_ms = (int)client_conf.get("crash_time_ms").get_int64();
  std::cerr << "sleeping " << (double)crash_time_ms / 1000.0 << " seconds..." << std::endl;
  usleep(crash_time_ms * 1000);

  // Make crash
  for (int k = thread_num_per_machine - crash_tnum - crash_tnum; k < thread_num_per_machine - crash_tnum; k++) {
    std::cerr << "Thread " << k << " should crash" << std::endl;
    to_crash[k] = true;
  }

  {
    // Print time
    time_t tt;
    struct timeval tv_;
    struct tm* timeinfo;
    long tv_ms = 0, tv_us = 0;
    char output[20];
    time(&tt);
    timeinfo = localtime(&tt);
    gettimeofday(&tv_, NULL);
    strftime(output, 20, "%Y-%m-%d %H:%M:%S", timeinfo);
    tv_ms = tv_.tv_usec / 1000;
    tv_us = tv_.tv_usec % 1000;
    printf("crash at :%s %ld:%ld\r\n", output, tv_ms, tv_us);
  }

  for (int crasher = thread_num_per_machine - crash_tnum - crash_tnum; crasher < thread_num_per_machine - crash_tnum; crasher++) {
    while (!report_crash[crasher])
      ;

    int i = crasher + crash_tnum;  // i is the recovery thread's id

    param_arr[i].thread_local_id = i;
    param_arr[i].thread_global_id = (machine_id * thread_num_per_machine) + i;
    param_arr[i].coro_num = coro_num;
    param_arr[i].bench_name = bench_name;
    param_arr[i].global_meta_man = global_meta_man;
    param_arr[i].addr_cache = &(addr_caches[crasher]);
    param_arr[i].global_rdma_region = global_rdma_region;
    param_arr[i].global_delta_region = global_delta_region;
    param_arr[i].global_locked_key_table = global_locked_key_table;
    param_arr[i].running_tnum = crash_tnum;
    thread_arr[i] = std::thread(recovery,
                                &param_arr[i],
                                tatp_client,
                                smallbank_client,
                                tpcc_client,
                                try_times[crasher],
                                &(tp_probe_vec[i]),
                                crasher);

    /* Pin thread i to hardware thread i */
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(i, &cpuset);
    int rc = pthread_setaffinity_np(thread_arr[i].native_handle(), sizeof(cpu_set_t), &cpuset);
    if (rc != 0) {
      RDMA_LOG(WARNING) << "Error calling pthread_setaffinity_np: " << rc;
    }
  }
#endif

#if MEMORY_ACCOUNTING
  usleep(memory_accounting_run_seconds * 1000000ULL);
#elif REPLICATION_EVAL
  usleep(60 * 1000000ULL);
  RDMA_LOG(INFO) << "REPLICATION_EVAL_MEASUREMENT_END"
                 << " schema=1 system=motor"
                 << " cn_id=" << machine_id
                 << " measurement_end_realtime_ns="
                 << (measurement_start_realtime_ns + 60000000000ULL);
#else
  usleep(MAX_RUN_TIME * 1000000ULL);
#endif
  benchmark_measurement_enabled.store(false, std::memory_order_release);
  should_stop = true;

  for (t_id_t i = 0; i < thread_num_per_machine; i++) {
    if (thread_arr[i].joinable()) {
      thread_arr[i].join();
      // RDMA_LOG(INFO) << "Thread " << i << " joins";
    }
  }

  WriteLatencySamples();

#if PROBE_TP
  is_running = false;
  if (time_stop.joinable()) {
    time_stop.join();
    // RDMA_LOG(INFO) << "timer thread joins";
  }
#endif

  RDMA_LOG(INFO) << "DONE";

  delete[] addr_caches;
  delete[] global_locked_key_table;
  delete[] param_arr;
  delete global_rdma_region;
  delete global_meta_man;
  if (tatp_client) delete tatp_client;
  if (smallbank_client) delete smallbank_client;
  if (tpcc_client) delete tpcc_client;
}

void Handler::OutputResult(std::string bench_name, std::string system_name) {
  RDMA_LOG(INFO) << "Generate results...";
  std::string results_cmd = "mkdir -p ../../../bench_results/" + bench_name;
  system(results_cmd.c_str());
  std::ofstream of, of_detail, of_delta_usage;
  std::string res_file = "../../../bench_results/" + bench_name + "/result.txt";
  std::string delta_usage_file = "../../../bench_results/" + bench_name + "/delta_usage.txt";

  of.open(res_file.c_str(), std::ios::app);
  of_delta_usage.open(delta_usage_file.c_str(), std::ios::app);

  double total_attemp_tp = 0;
  double total_tp = 0;
  double total_median = 0;
  double total_tail = 0;
  double total_band = 0;
  double total_cs_iops = 0;
  double total_rw_iops = 0;

  for (int i = 0; i < tid_vec.size(); i++) {
    total_attemp_tp += attemp_tp_vec[i];
    total_tp += tp_vec[i];
    total_median += medianlat_vec[i];
    total_tail += taillat_vec[i];
    total_band += band_tp_vec[i];
    total_cs_iops += cs_iops_tp_vec[i];
    total_rw_iops += rw_iops_tp_vec[i];
  }

  size_t thread_num = tid_vec.size();

  double avg_median = total_median / thread_num;
  double avg_tail = total_tail / thread_num;

  std::sort(medianlat_vec.begin(), medianlat_vec.end());
  std::sort(taillat_vec.begin(), taillat_vec.end());

  of << system_name << " " << total_attemp_tp / 1000 << " " << total_tp / 1000 << " " << avg_median << " " << avg_tail << " " << total_band / 1024 / 1024 << " " << total_cs_iops / 1000 << " " << total_rw_iops / 1000 << std::endl;
  of.close();

  std::ofstream of_abort_rate;
  std::string abort_rate_file = "../../../bench_results/" + bench_name + "/abort_rate.txt";
  of_abort_rate.open(abort_rate_file.c_str(), std::ios::app);
  of_abort_rate << system_name << " tx_type try_num commit_num abort_rate" << std::endl;
  if (bench_name == "tatp") {
    for (int i = 0; i < TATP_TX_TYPES; i++) {
      of_abort_rate << TATP_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;

      // Output the specific txn's abort rate
      std::string onetxn_abort_rate_file = "../../../bench_results/" + bench_name + "/" + TATP_TX_NAME[i] + "_abort_rate.txt";
      std::ofstream of_onetxn_abort_rate;
      of_onetxn_abort_rate.open(onetxn_abort_rate_file.c_str(), std::ios::app);
      of_onetxn_abort_rate << system_name << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }

  } else if (bench_name == "smallbank") {
    for (int i = 0; i < SmallBank_TX_TYPES; i++) {
      of_abort_rate << SmallBank_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;

      // Output the specific txn's abort rate
      std::string onetxn_abort_rate_file = "../../../bench_results/" + bench_name + "/" + SmallBank_TX_NAME[i] + "_abort_rate.txt";
      std::ofstream of_onetxn_abort_rate;
      of_onetxn_abort_rate.open(onetxn_abort_rate_file.c_str(), std::ios::app);
      of_onetxn_abort_rate << system_name << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }
  } else if (bench_name == "tpcc") {
    for (int i = 0; i < TPCC_TX_TYPES; i++) {
      of_abort_rate << TPCC_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;

      // Output the specific txn's abort rate
      std::string onetxn_abort_rate_file = "../../../bench_results/" + bench_name + "/" + TPCC_TX_NAME[i] + "_abort_rate.txt";
      std::ofstream of_onetxn_abort_rate;
      of_onetxn_abort_rate.open(onetxn_abort_rate_file.c_str(), std::ios::app);
      of_onetxn_abort_rate << system_name << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }
  } else if (bench_name == "micro") {
    for (int i = 0; i < MICRO_TX_TYPES; i++) {
      of_abort_rate << MICRO_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;

      // Output the specific txn's abort rate
      std::string onetxn_abort_rate_file = "../../../bench_results/" + bench_name + "/" + MICRO_TX_NAME[i] + "_abort_rate.txt";
      std::ofstream of_onetxn_abort_rate;
      of_onetxn_abort_rate.open(onetxn_abort_rate_file.c_str(), std::ios::app);
      of_onetxn_abort_rate << system_name << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }
  }

  of_abort_rate << std::endl;
  of_abort_rate.close();

  std::cout << system_name << " " << total_attemp_tp / 1000 << " " << total_tp / 1000 << " " << avg_median << " " << avg_tail << std::endl;

  double total_delta_usage_MB = 0;
  for (int i = 0; i < delta_usage.size(); i++) {
    total_delta_usage_MB += delta_usage[i];
  }

  std::cout << "TOTAL delta: " << total_delta_usage_MB << " MB"
            << ". AVG delta/thread: " << (double)total_delta_usage_MB / thread_num << " MB" << std::endl;

  of_delta_usage << system_name << " vnum: " << MAX_VCELL_NUM << " total_delta_usage_MB: " << total_delta_usage_MB << std::endl;
  of_delta_usage.close();

#if MEMORY_ACCOUNTING
  uint64_t memory_accounting_cn_delta_bytes = 0;
  for (uint64_t bytes : memory_accounting_delta_bytes) {
    memory_accounting_cn_delta_bytes += bytes;
  }
  std::cout << "MEMORY_ACCOUNTING_CN_END"
            << " schema=1"
            << " system=Motor"
            << " workload=" << bench_name
            << " cn_id=" << memory_accounting_cn_id
            << " maintained_versions=" << MAX_VCELL_NUM
            << " duration_seconds=60"
            << " worker_evidence=" << memory_accounting_delta_bytes.size()
            << " delta_bytes=" << memory_accounting_cn_delta_bytes
            << std::endl;
#endif

#if OUTPUT_EVENT_STAT

  std::ofstream of_event_count("../../../event_count.yml", std::ofstream::out);

  of_event_count << "Abort Rate for all txns" << std::endl;
  of_event_count << system_name << " tx_type try_num commit_num abort_rate" << std::endl;

  std::cout << std::endl;
  std::cout << "abort rate:" << std::endl;
  if (bench_name == "tatp") {
    for (int i = 0; i < TATP_TX_TYPES; i++) {
      of_event_count << TATP_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
      std::cout << TATP_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }
  } else if (bench_name == "smallbank") {
    for (int i = 0; i < SmallBank_TX_TYPES; i++) {
      of_event_count << SmallBank_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
      std::cout << SmallBank_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }
  } else if (bench_name == "tpcc") {
    for (int i = 0; i < TPCC_TX_TYPES; i++) {
      of_event_count << TPCC_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
      std::cout << TPCC_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }
  } else if (bench_name == "micro") {
    for (int i = 0; i < MICRO_TX_TYPES; i++) {
      of_event_count << MICRO_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
      std::cout << MICRO_TX_NAME[i] << " " << total_try_times[i] << " " << total_commit_times[i] << " " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
    }
  }

  event_counter.Output(of_event_count);

  of_event_count.close();
#endif

#if OUTPUT_KEY_STAT
  key_counter.Output();
#endif

#if PROBE_TP
  std::map<int, double> tp_time_figure;
  std::map<int, double> attemp_tp_time_figure;

  std::ofstream of_probe_tp;
  time_t rawtime;
  struct tm* ptminfo;
  time(&rawtime);
  ptminfo = localtime(&rawtime);
  std::string s;
  if (ptminfo->tm_mon + 1 < 10) {
    s = std::to_string(ptminfo->tm_year + 1900) + "-0" + std::to_string(ptminfo->tm_mon + 1) + "-" + std::to_string(ptminfo->tm_mday) + "@" + std::to_string(ptminfo->tm_hour) + ":" + std::to_string(ptminfo->tm_min) + ":" + std::to_string(ptminfo->tm_sec);
  } else {
    s = std::to_string(ptminfo->tm_year + 1900) + "-" + std::to_string(ptminfo->tm_mon + 1) + "-" + std::to_string(ptminfo->tm_mday) + "@" + std::to_string(ptminfo->tm_hour) + ":" + std::to_string(ptminfo->tm_min) + ":" + std::to_string(ptminfo->tm_sec);
  }

  std::string probe_file = "../../../bench_results/crash_tests/" + bench_name + "/tp_probe@" + system_name + "@" + s + ".txt";
  of_probe_tp.open(probe_file.c_str(), std::ios::out);
  for (int i = 0; i < tp_probe_vec.size(); i++) {
    for (int j = 0; j < tp_probe_vec[i].size(); j++) {
      // sum-up all threads' tp
      if (tp_time_figure.find(tp_probe_vec[i][j].ctr) == tp_time_figure.end()) {
        tp_time_figure[tp_probe_vec[i][j].ctr] = tp_probe_vec[i][j].tp;
      } else {
        tp_time_figure[tp_probe_vec[i][j].ctr] += tp_probe_vec[i][j].tp;
      }

      if (attemp_tp_time_figure.find(tp_probe_vec[i][j].ctr) == attemp_tp_time_figure.end()) {
        attemp_tp_time_figure[tp_probe_vec[i][j].ctr] = tp_probe_vec[i][j].attemp_tp;
      } else {
        attemp_tp_time_figure[tp_probe_vec[i][j].ctr] += tp_probe_vec[i][j].attemp_tp;
      }
    }
  }

  std::string config_filepath = "../../../config/cn_config.json";
  auto json_config = JsonConfig::load_file(config_filepath);
  auto client_conf = json_config.get("local_compute_node");
  int tp_probe_interval_ms = (int)client_conf.get("tp_probe_interval_ms").get_int64();

  int start_time = tp_time_figure.begin()->first;
  auto iter = tp_time_figure.end();
  iter--;
  int end_time = iter->first;

  for (int i = start_time; i <= end_time; i++) {
    auto iter = tp_time_figure.find(i);
    if (iter != tp_time_figure.end()) {
      of_probe_tp << iter->first * tp_probe_interval_ms << " " << iter->second / 1000.0 << std::endl;
    } else {
      of_probe_tp << i << " " << 0 << std::endl;
    }
  }

  of_probe_tp.close();
#endif
}
