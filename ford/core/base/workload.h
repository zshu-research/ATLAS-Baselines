// Author: Ming Zhang
// Copyright (c) 2023

#pragma once

#include <vector>
#include <string>

#include "flags.h"
#include "micro/micro_db.h"
#include "smallbank/smallbank_db.h"
#include "tatp/tatp_db.h"
#include "tpcc/tpcc_db.h"

class WorkloadConfig {
 public:
  static std::vector<size_t> TABLE_VALUE_SIZE;
  static std::string CUR_WORKLOAD;
      
 public:
  static void Initialize(const std::string& workload);
};