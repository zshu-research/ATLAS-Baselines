// Author: Ming Zhang
// Copyright (c) 2023

#pragma once

/*********************** Configure workload **********************/
// #define WORKLOAD_TPCC 1
// #define WORKLOAD_TATP 0
// #define WORKLOAD_SmallBank 0
// #define WORKLOAD_MICRO 0

// #if WORKLOAD_TPCC
// #define MAX_VALUE_SIZE 664
// #define MAX_VCELL_NUM 4

// #elif WORKLOAD_TATP
// #define MAX_VALUE_SIZE 40
// #define MAX_VCELL_NUM 2

// #elif WORKLOAD_SmallBank
// #define MAX_VALUE_SIZE 8
// #define MAX_VCELL_NUM 3

// #elif WORKLOAD_MICRO
// #define MAX_VALUE_SIZE 40
// #define MAX_VCELL_NUM 4
// #endif

#define bitmap_t uint8_t

#define LargeAttrBar 0

/*********************** Some limits, change them as needed **********************/
#define MAX_REMOTE_NODE_NUM 100  
#define MAX_TNUM_PER_CN 100
#define MAX_CLIENT_NUM_PER_MN 576  // 8 CNs * 64 workers, with headroom
#ifndef BACKUP_NUM
#define BACKUP_NUM 0  // Default single-MN build.
#endif

#define MAX_DB_TABLE_NUM 15 
#define MAX_ATTRIBUTE_NUM_PER_TABLE 20

/*********************** Options **********************/
#define EARLY_ABORT 1
#define PRINT_HASH_META 0
#define OUTPUT_EVENT_STAT 0
#define OUTPUT_KEY_STAT 0

/*********************** Crash test only **********************/
#define PROBE_TP 0  // Probing throughput during execution
#define HAVE_COORD_CRASH 0
#define HAVE_PRIMARY_CRASH 0
#define HAVE_BACKUP_CRASH 0
#define CRASH_TABLE_ID 2
#define PRIMARY_CRASH -33
#define BACKUP_CRASH -13

#define MAX_VALUE_SIZE 664

#ifdef TXN_VCELL_1
    #define MAX_VCELL_NUM 1
#elif defined(TXN_VCELL_2)
    #define MAX_VCELL_NUM 2
#elif defined(TXN_VCELL_3)
    #define MAX_VCELL_NUM 3
#elif defined(TXN_VCELL_4)
    #define MAX_VCELL_NUM 4
#elif defined(TXN_VCELL_5)
    #define MAX_VCELL_NUM 5
#elif defined(TXN_VCELL_6)
    #define MAX_VCELL_NUM 6
#elif defined(TXN_VCELL_7)
    #define MAX_VCELL_NUM 7
#elif defined(TXN_VCELL_8)
    #define MAX_VCELL_NUM 8
#else
    #define MAX_VCELL_NUM 2
#endif

// #define UNSAFE_MODE 1
