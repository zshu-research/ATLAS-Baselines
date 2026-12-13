// Author: Ming Zhang
// Copyright (c) 2022

#include "server.h"
#include "base/common.h"
#include "base/workload.h"

#include <stdlib.h>
#include <unistd.h>
#include <algorithm>
#include <iomanip>
#include <sstream>
#include <string>
#include <thread>
#include <cassert>

#include "util/json_config.h"
#include "base/workload.h"

#if REPLICATION_EVAL
namespace {
std::string ReplicationTableIds(const std::vector<HashStore*>& tables) {
  std::ostringstream out;
  if (tables.empty()) return "none";
  for (size_t i = 0; i < tables.size(); ++i) {
    if (i) out << ",";
    out << tables[i]->GetTableID();
  }
  return out.str();
}

uint64_t ReplicationFnv1a(const void* data, size_t size) {
  const auto* bytes = static_cast<const uint8_t*>(data);
  uint64_t hash = 1469598103934665603ULL;
  for (size_t i = 0; i < size; ++i) {
    hash ^= bytes[i];
    hash *= 1099511628211ULL;
  }
  return hash;
}
}  // namespace
#endif

void Server::AllocMem() {
  int port_flag = PROT_READ | PROT_WRITE;
  int mm_flag   = MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | MAP_HUGE_2MB;

  RDMA_LOG(INFO) << "Start allocating memory...";
  if (use_pm) {
    pm_file_fd = open(pm_file.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666);
    if (pm_file_fd < 0) {
      printf("open file failed, %s\n", strerror(errno));
    }
    // 0x80003 = MAP_SHARED_VALIDATE | MAP_SYNC. Some old kernel does not have linux/mman.h: MAP_SHARED_VALIDATE, MAP_SYNC
    hash_buffer = (char*)mmap(0, hash_buf_size, PROT_READ | PROT_WRITE, 0x80003, pm_file_fd, 0);
    assert(hash_buffer);
    RDMA_LOG(INFO) << "Alloc PM data region success!";
  } else {
    hash_buffer = (char*)mmap(0, align_to_hugepage(hash_buf_size), port_flag, mm_flag, -1, 0);
    if (hash_buffer == MAP_FAILED || hash_buffer == NULL) {
      printf("not enough huge-page memory\n");
    }
    assert(hash_buffer);
    RDMA_LOG(INFO) << "Alloc DRAM data region success!";
  }
  offset_t reserve_start = hash_buf_size * 0.75;  // reserve 1/4 for hash conflict in case of full bucket
  hash_reserve_buffer = hash_buffer + reserve_start;
  log_buffer = (char*)mmap(0, align_to_hugepage(log_buf_size), port_flag, mm_flag, -1, 0);
  if (log_buffer == MAP_FAILED || log_buffer == NULL) {
    printf("not enough huge-page memory\n");
  }
  assert(log_buffer);
}

void Server::InitMem() {
  RDMA_LOG(INFO) << "Start initializing memory...";
  memset(hash_buffer, 0, hash_buf_size);
  RDMA_LOG(INFO) << "Total Hash Buffer Start address: " << std::hex << "0x" << (uint64_t)hash_buffer
                  << ", End address: " << std::hex << "0x" << (uint64_t)hash_buffer + hash_buf_size;
  memset(log_buffer, 0, log_buf_size);
  RDMA_LOG(INFO) << "Total Log Buffer Start address: " << std::hex << "0x" << (uint64_t)log_buffer
                  << ", End address: " << std::hex << "0x" << (uint64_t)log_buffer + log_buf_size;
  RDMA_LOG(INFO) << "Initialize memory success!";
}

void Server::InitRDMA() {
  /************************************* RDMA+PM Initialization ***************************************/
  RDMA_LOG(INFO) << "Start initializing RDMA...";
  rdma_ctrl = std::make_shared<RdmaCtrl>(server_node_id, local_port);
  RdmaCtrl::DevIdx idx{.dev_id = RDMA_DEV_ID, .port_id = RDMA_PORT_ID};
  rdma_ctrl->open_thread_local_device(idx);
  RDMA_ASSERT(
      rdma_ctrl->register_memory(SERVER_HASH_BUFF_ID, hash_buffer, hash_buf_size, rdma_ctrl->get_device()) == true);
  RDMA_ASSERT(
      rdma_ctrl->register_memory(SERVER_LOG_BUFF_ID, log_buffer, log_buf_size, rdma_ctrl->get_device()) == true);
  RDMA_LOG(INFO) << "Register memory success!";
}

// All servers need to load data
void Server::LoadData(node_id_t machine_id,
                      node_id_t machine_num,  // number of memory nodes
                      std::string& workload) {
  /************************************* Load Data ***************************************/
  RDMA_LOG(INFO) << "Start loading database data...";
  // Init tables
  MemStoreAllocParam mem_store_alloc_param(hash_buffer, hash_buffer, 0, hash_reserve_buffer);
  MemStoreReserveParam mem_store_reserve_param(hash_reserve_buffer, 0, hash_buffer + hash_buf_size);
  if (workload == "TATP") {
    tatp_server = new TATP();
    tatp_server->LoadTable(machine_id, machine_num, &mem_store_alloc_param, &mem_store_reserve_param);
  } else if (workload == "SmallBank") {
    smallbank_server = new SmallBank();
    smallbank_server->LoadTable(machine_id, machine_num, &mem_store_alloc_param, &mem_store_reserve_param);
  } else if (workload == "TPCC") {
    tpcc_server = new TPCC();
    tpcc_server->LoadTable(machine_id, machine_num, &mem_store_alloc_param, &mem_store_reserve_param);
  } else if (workload == "MICRO") {
    micro_server = new MICRO();
    micro_server->LoadTable(machine_id, machine_num, &mem_store_alloc_param, &mem_store_reserve_param);
  }
  RDMA_LOG(INFO) << "Loading table successfully!";
}

void Server::CleanTable() {
  if (tatp_server) {
    delete tatp_server;
    RDMA_LOG(INFO) << "delete tatp tables";
  }

  if (smallbank_server) {
    delete smallbank_server;
    RDMA_LOG(INFO) << "delete smallbank tables";
  }

  if (tpcc_server) {
    delete tpcc_server;
    RDMA_LOG(INFO) << "delete tpcc tables";
  }
}

void Server::CleanQP() {
  rdma_ctrl->destroy_rc_qp();
}

void Server::SendMeta(node_id_t machine_id, std::string& workload, size_t compute_node_num) {
  // Prepare hash meta
  char* hash_meta_buffer = nullptr;
  size_t total_meta_size = 0;
  PrepareHashMeta(machine_id, workload, &hash_meta_buffer, total_meta_size);
  assert(hash_meta_buffer != nullptr);
  assert(total_meta_size != 0);

  // Send memory store meta to all the compute nodes via TCP
  SendHashMeta(hash_meta_buffer, total_meta_size, compute_node_num);
  free(hash_meta_buffer);
}

void Server::PrepareHashMeta(node_id_t machine_id, std::string& workload, char** hash_meta_buffer, size_t& total_meta_size) {
  // Get all hash meta
  std::vector<HashMeta*> primary_hash_meta_vec;
  std::vector<HashMeta*> backup_hash_meta_vec;
  std::vector<HashStore*> all_priamry_tables;
  std::vector<HashStore*> all_backup_tables;

  if (workload == "TATP") {
    all_priamry_tables = tatp_server->GetPrimaryHashStore();
    all_backup_tables = tatp_server->GetBackupHashStore();
  } else if (workload == "SmallBank") {
    all_priamry_tables = smallbank_server->GetPrimaryHashStore();
    all_backup_tables = smallbank_server->GetBackupHashStore();
  } else if (workload == "TPCC") {
    all_priamry_tables = tpcc_server->GetPrimaryHashStore();
    all_backup_tables = tpcc_server->GetBackupHashStore();
  } else if (workload == "MICRO") {
    all_priamry_tables = micro_server->GetPrimaryHashStore();
    all_backup_tables = micro_server->GetBackupHashStore();
  }

  for (auto& hash_table : all_priamry_tables) {
    auto* hash_meta = new HashMeta(hash_table->GetTableID(),
                                   (uint64_t)hash_table->GetDataPtr(),
                                   hash_table->GetBucketNum(),
                                   hash_table->GetHashNodeSize(),
                                   hash_table->GetBaseOff());
    primary_hash_meta_vec.emplace_back(hash_meta);
  }
  for (auto& hash_table : all_backup_tables) {
    auto* hash_meta = new HashMeta(hash_table->GetTableID(),
                                   (uint64_t)hash_table->GetDataPtr(),
                                   hash_table->GetBucketNum(),
                                   hash_table->GetHashNodeSize(),
                                   hash_table->GetBaseOff());
    backup_hash_meta_vec.emplace_back(hash_meta);
  }

  int hash_meta_len = sizeof(HashMeta);
  size_t primary_hash_meta_num = primary_hash_meta_vec.size();
  RDMA_LOG(INFO) << "primary hash meta num: " << primary_hash_meta_num;
  size_t backup_hash_meta_num = backup_hash_meta_vec.size();
  RDMA_LOG(INFO) << "backup hash meta num: " << backup_hash_meta_num;
#if REPLICATION_EVAL
  size_t primary_bytes = 0;
  size_t backup_bytes = 0;
  for (auto* table : all_priamry_tables) primary_bytes += table->TableSize();
  for (auto* table : all_backup_tables) backup_bytes += table->TableSize();
  std::cout << "REPLICATION_EVAL_MN_LAYOUT schema=1 system=ford mn_id=" << machine_id
            << " workload=" << workload
            << " primary_tables=" << ReplicationTableIds(all_priamry_tables)
            << " backup_tables=" << ReplicationTableIds(all_backup_tables)
            << " primary_population_bytes=" << primary_bytes
            << " backup_population_bytes=" << backup_bytes
            << " replication_degree=" << BACKUP_DEGREE << std::endl;
#endif
  total_meta_size = sizeof(primary_hash_meta_num) + sizeof(backup_hash_meta_num) + sizeof(machine_id) + primary_hash_meta_num * hash_meta_len + backup_hash_meta_num * hash_meta_len + sizeof(MEM_STORE_META_END);
  *hash_meta_buffer = (char*)malloc(total_meta_size);

  char* local_buf = *hash_meta_buffer;

  // Fill primary hash meta
  *((size_t*)local_buf) = primary_hash_meta_num;
  local_buf += sizeof(primary_hash_meta_num);
  *((size_t*)local_buf) = backup_hash_meta_num;
  local_buf += sizeof(backup_hash_meta_num);
  *((node_id_t*)local_buf) = machine_id;
  local_buf += sizeof(machine_id);
  for (size_t i = 0; i < primary_hash_meta_num; i++) {
    memcpy(local_buf + i * hash_meta_len, (char*)primary_hash_meta_vec[i], hash_meta_len);
  }
  local_buf += primary_hash_meta_num * hash_meta_len;
  // Fill backup hash meta
  for (size_t i = 0; i < backup_hash_meta_num; i++) {
    memcpy(local_buf + i * hash_meta_len, (char*)backup_hash_meta_vec[i], hash_meta_len);
  }
  local_buf += backup_hash_meta_num * hash_meta_len;
  // EOF
  *((uint64_t*)local_buf) = MEM_STORE_META_END;
}

void Server::SendHashMeta(char* hash_meta_buffer, size_t& total_meta_size, size_t& compute_node_num) {
  //> Using TCP to send hash meta
  /* --------------- Initialize socket ---------------- */
  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(local_meta_port);    // change host little endian to big endian
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);  // change host "0.0.0.0" to big endian
  int listen_socket = socket(AF_INET, SOCK_STREAM, 0);

  // The port can be used immediately after restart
  int on = 1;
  setsockopt(listen_socket, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));

  if (listen_socket < 0) {
    RDMA_LOG(ERROR) << "Server creates socket error: " << strerror(errno);
    close(listen_socket);
    return;
  }
  RDMA_LOG(INFO) << "Server creates socket success";
  if (bind(listen_socket, (const struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
    RDMA_LOG(ERROR) << "Server binds socket error: " << strerror(errno);
    close(listen_socket);
    return;
  }
  RDMA_LOG(INFO) << "Server binds socket success";
  int max_listen_num = 24;
  if (listen(listen_socket, max_listen_num) < 0) {
    RDMA_LOG(ERROR) << "Server listens error: " << strerror(errno);
    close(listen_socket);
    return;
  }

  RDMA_LOG(INFO) << "Server listening...";
  printf("[END]\n");

  for (size_t index = 0; index < compute_node_num; index++) {
    int from_client_socket = accept(listen_socket, NULL, NULL);
    // int from_client_socket = accept(listen_socket, (struct sockaddr*) &client_addr, &client_socket_length);
    if (from_client_socket < 0) {
      RDMA_LOG(ERROR) << "Server accepts error: " << strerror(errno);
      close(from_client_socket);
      close(listen_socket);
      return;
    }
    RDMA_LOG(INFO) << "Server accepts success";

    /* --------------- Sending hash metadata ----------------- */
    auto retlen = send(from_client_socket, hash_meta_buffer, total_meta_size, 0);
    if (retlen < 0) {
      RDMA_LOG(ERROR) << "Server sends hash meta error: " << strerror(errno);
      close(from_client_socket);
      close(listen_socket);
      return;
    }
    RDMA_LOG(INFO) << "Server sends hash meta success";
    size_t recv_ack_size = 100;
    char* recv_buf = (char*)malloc(recv_ack_size);
    recv(from_client_socket, recv_buf, recv_ack_size, 0);
    if (strcmp(recv_buf, "[ACK]hash_meta_received_from_client") != 0) {
      std::string ack(recv_buf);
      RDMA_LOG(ERROR) << "Client receives hash meta error. Received ack is: " << ack;
    }

    free(recv_buf);
    close(from_client_socket);
  }
  close(listen_socket);
}

#if REPLICATION_EVAL
void Server::OutputReplicationOracle() {
  HashStore* table = nullptr;
  const char* role = "missing";
  if (micro_server != nullptr) {
    for (auto* candidate : micro_server->GetPrimaryHashStore()) {
      if (candidate->GetTableID() == 0) {
        table = candidate;
        role = "primary";
      }
    }
    for (auto* candidate : micro_server->GetBackupHashStore()) {
      if (candidate->GetTableID() == 0) {
        table = candidate;
        role = "backup";
      }
    }
  }
  DataItemHead* item = table == nullptr ? nullptr : table->LocalGet(0);
  if (item == nullptr) {
    std::cout << "REPLICATION_EVAL_REPLICA_ORACLE schema=1 system=ford mn_id="
              << server_node_id
              << " workload=MICRO table=0 key=0 role=" << role
              << " found=0" << std::endl;
    return;
  }
  const auto* value = reinterpret_cast<const uint8_t*>(item) + DataItemHeadSize;
  const uint64_t digest = ReplicationFnv1a(value, item->value_size);
  std::cout << "REPLICATION_EVAL_REPLICA_ORACLE schema=1 system=ford mn_id="
            << server_node_id
            << " workload=MICRO table=0 key=0 role=" << role
            << " found=1 valid=" << static_cast<unsigned>(item->valid)
            << " version=" << item->version
            << " value_size=" << item->value_size
            << " value_digest=" << std::hex << std::setw(16)
            << std::setfill('0') << digest << std::dec << std::setfill(' ')
            << " lock=" << item->lock << std::endl;
}
#endif

bool Server::Run() {
  // Now server just waits for user typing quit to finish
  // Server's CPU is not used during one-sided RDMA requests from clients
  printf("====================================================================================================\n");
  printf(
      "Server now runs as a disaggregated mode. No CPU involvement during RDMA-based transaction processing\n"
      "Type c to run another round, type q if you want to exit :)\n");
  while (true) {
    char ch;
    scanf("%c", &ch);
    if (ch == 'q') {
      return false;
    } else if (ch == 'c') {
      return true;
#if REPLICATION_EVAL
    } else if (ch == 'o') {
      OutputReplicationOracle();
#endif
    } else {
      printf("Type c to run another round, type q if you want to exit :)\n");
    }
    usleep(2000);
  }
}

void CheckBenchName(std::string& workload) {
  std::string low_str = workload;
  std::transform(low_str.begin(), low_str.end(), low_str.begin(), ::tolower);

  if (low_str == "tatp") {
    workload = "TATP";
    if (MAX_ITEM_SIZE != 40) {
      assert(0);
    }
  } else if (low_str == "smallbank") {
    workload = "SmallBank";
    if (MAX_ITEM_SIZE != 8) {
      assert(0);
    }
  } else if (low_str == "tpcc") {
    workload = "TPCC";
    if (MAX_ITEM_SIZE != 664) {
      assert(0);
    }
  } else if (low_str == "micro") {
    workload = "MICRO";
    if (MAX_ITEM_SIZE != 40) {
      assert(0);
    }
  }
  RDMA_LOG(INFO) << "Current workload " << workload <<", MAX_ITEM_SIZE " << MAX_ITEM_SIZE;
}

int main(int argc, char* argv[]) {
  if (argc != 2) {
    std::cerr << "./motor_mempool <benchmark_name>" << std::endl;
    return 0;
  }

  std::string config_filepath = "../../../config/memory_node_config.json";
  std::string new_workload = std::string(argv[1]);
#if !REPLICATION_EVAL
  std::string sed_command = "sed -i '11c \"workload\": \"" + new_workload + "\"' " + config_filepath;
  system(sed_command.c_str());
#endif

  // Configure of this server
  auto json_config = JsonConfig::load_file(config_filepath);

  auto local_node = json_config.get("local_memory_node");
  node_id_t machine_num = (node_id_t)local_node.get("machine_num").get_int64();
  node_id_t machine_id = (node_id_t)local_node.get("machine_id").get_int64();
  assert(machine_id >= 0 && machine_id < machine_num);
  int local_port = (int)local_node.get("local_port").get_int64();
  int local_meta_port = (int)local_node.get("local_meta_port").get_int64();
  int use_pm = (int)local_node.get("use_pm").get_int64();
  std::string pm_root = local_node.get("pm_root").get_str();
  std::string workload = local_node.get("workload").get_str();
#if REPLICATION_EVAL
  workload = new_workload;
#endif
  WorkloadConfig::Initialize(workload);
  CheckBenchName(workload);
  auto mem_size_GB = local_node.get("mem_size_GB").get_uint64();
  auto log_buf_size_GB = local_node.get("log_buf_size_GB").get_uint64();

  auto compute_nodes = json_config.get("remote_compute_nodes");
  auto compute_node_ips = compute_nodes.get("compute_node_ips");  // Array
  size_t compute_node_num = compute_node_ips.size();

  // std::string pm_file = pm_root + "pm_node" + std::to_string(machine_id); // Use fsdax
  std::string pm_file = pm_root;  // Use devdax
  size_t mem_size = (size_t)1024 * 1024 * 1024 * mem_size_GB;
  size_t hash_buf_size = mem_size;  // Currently, we support the hash structure
  size_t log_buf_size = (size_t)1024 * 1024 * 1024 * log_buf_size_GB;

  auto server = std::make_shared<Server>(machine_id, local_port, local_meta_port, hash_buf_size, log_buf_size, use_pm, pm_file, mem_size);
  server->AllocMem();
  server->InitMem();
  server->LoadData(machine_id, machine_num, workload);
  server->SendMeta(machine_id, workload, compute_node_num);
  server->InitRDMA();
  bool run_next_round = server->Run();

  // Continue to run the next round. RDMA does not need to be inited twice
  while (run_next_round) {
    server->InitMem();
    server->CleanTable();
    server->CleanQP();
    server->LoadData(machine_id, machine_num, workload);
    server->SendMeta(machine_id, workload, compute_node_num);
    run_next_round = server->Run();
  }

  // Stat the cpu utilization
  auto pid = getpid();
  std::string copy_cmd = "cp /proc/" + std::to_string(pid) + "/stat ./";
  system(copy_cmd.c_str());

  copy_cmd = "cp /proc/uptime ./";
  system(copy_cmd.c_str());
  return 0;
}
