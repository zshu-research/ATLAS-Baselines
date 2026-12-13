#include "base/workload.h"

#include <cstdlib>
#include <iostream>

#include "micro/micro_db.h"
#include "smallbank/smallbank_db.h"
#include "tatp/tatp_db.h"
#include "tpcc/tpcc_db.h"

std::vector<size_t> WorkloadConfig::TABLE_VALUE_SIZE;
std::string WorkloadConfig::CUR_WORKLOAD;

void WorkloadConfig::Initialize(const std::string& workload) {
  CUR_WORKLOAD = workload;

  if (workload == "TPCC" || workload == "tpcc") {
    TABLE_VALUE_SIZE = {
        sizeof(tpcc_warehouse_val_t),     sizeof(tpcc_district_val_t),
        sizeof(tpcc_customer_val_t),      sizeof(tpcc_history_val_t),
        sizeof(tpcc_new_order_val_t),     sizeof(tpcc_order_val_t),
        sizeof(tpcc_order_line_val_t),    sizeof(tpcc_item_val_t),
        sizeof(tpcc_stock_val_t),         sizeof(tpcc_customer_index_val_t),
        sizeof(tpcc_order_index_val_t)};
  } else if (workload == "TATP" || workload == "tatp") {
    TABLE_VALUE_SIZE = {
        sizeof(tatp_sub_val_t), sizeof(tatp_sec_sub_val_t),
        sizeof(tatp_specfac_val_t), sizeof(tatp_accinf_val_t),
        sizeof(tatp_callfwd_val_t)};
  } else if (workload == "SmallBank" || workload == "smallbank") {
    TABLE_VALUE_SIZE = {sizeof(smallbank_savings_val_t),
                        sizeof(smallbank_checking_val_t)};
  } else if (workload == "MICRO" || workload == "micro") {
    TABLE_VALUE_SIZE = {sizeof(micro_val_t)};
  } else {
    std::cerr << "Unknown workload for dynamic HDTX layout: " << workload
              << std::endl;
    std::abort();
  }
}
