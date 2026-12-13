// Author: Ming Zhang
// Copyright (c) 2022

#include "worker/handler.h"

// Entrance to run threads that spawn coroutines as coordinators to run distributed transactions
int main(int argc, char* argv[]) {
  // e.g. ./run_micro <thread_num> <coroutine_num> <access_pattern> <skewness> <write_ratio>
  if (argc != 6) {
    std::cerr << "./run_micro <thread_num> <coroutine_num> <access_pattern> <skewness> <write_ratio>" << std::endl;
    return 0;
  }
  Handler* handler = new Handler();
  handler->ConfigureComputeNodeForMICRO(argc, argv);
  handler->GenThreadsForMICRO();
  handler->OutputResult("micro", "FORD");
  printf("[END]\n");
}
