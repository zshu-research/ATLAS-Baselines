// Author: Ming Zhang
// Copyright (c) 2023

#pragma once

#include <vector>
#include <string>

#include "flags.h"
#include "micro/micro_table.h"
#include "smallbank/smallbank_table.h"
#include "tatp/tatp_table.h"
#include "tpcc/tpcc_table.h"

class WorkloadConfig {
 public:
  static std::vector<size_t> TABLE_VALUE_SIZE;
  static std::vector<size_t> SLOT_NUM;
  static std::vector<size_t> ATTR_BAR_SIZE;
  static std::vector<int> ATTRIBUTE_NUM;
  static std::vector<std::vector<int>> ATTR_SIZE;
  static std::string CUR_WORKLOAD;
      
 public:
  static void Initialize(const std::string& workload);
  
};