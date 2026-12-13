#pragma once

#include <cstddef>
#include <string>
#include <vector>

class WorkloadConfig {
 public:
  static std::vector<size_t> TABLE_VALUE_SIZE;
  static std::string CUR_WORKLOAD;

  static void Initialize(const std::string& workload);
};
