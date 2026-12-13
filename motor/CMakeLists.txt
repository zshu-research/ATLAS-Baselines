# Author: Ming Zhang
# Copyright (c) 2023

cmake_minimum_required(VERSION 3.3)

project(Motor)

set(CMAKE_CXX_STANDARD 11)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wno-unused-result -fPIC")

if(CMAKE_BUILD_TYPE STREQUAL "Release")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -DNDEBUG")
else()
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O0 -DDEBUG -g")
endif()

option(MEMORY_ACCOUNTING
    "Collect exact logical base and retained-delta bytes for memory accounting" OFF)
if(MEMORY_ACCOUNTING)
    add_definitions(-DMEMORY_ACCOUNTING=1)
else()
    add_definitions(-DMEMORY_ACCOUNTING=0)
endif()

option (TXN_VCELL_1 "Vcell Number 1" OFF)
option (TXN_VCELL_2 "Vcell Number 2" OFF)
option (TXN_VCELL_3 "Vcell Number 3" OFF)
option (TXN_VCELL_4 "Vcell Number 4" OFF)
option (TXN_VCELL_5 "Vcell Number 5" OFF)
option (TXN_VCELL_6 "Vcell Number 6" OFF)
option (TXN_VCELL_7 "Vcell Number 7" OFF)
option (TXN_VCELL_8 "Vcell Number 8" OFF)

remove_definitions(-DTXN_VCELL_1)
remove_definitions(-DTXN_VCELL_2)
remove_definitions(-DTXN_VCELL_3)
remove_definitions(-DTXN_VCELL_4)
remove_definitions(-DTXN_VCELL_5)
remove_definitions(-DTXN_VCELL_6)
remove_definitions(-DTXN_VCELL_7)
remove_definitions(-DTXN_VCELL_8)

if(TXN_VCELL_1)
    add_definitions(-DTXN_VCELL_1)
elseif(TXN_VCELL_2)
    add_definitions(-DTXN_VCELL_2)
elseif(TXN_VCELL_3)
    add_definitions(-DTXN_VCELL_3)
elseif(TXN_VCELL_4)
    add_definitions(-DTXN_VCELL_4)
elseif(TXN_VCELL_5)
    add_definitions(-DTXN_VCELL_5)
elseif(TXN_VCELL_6)
    add_definitions(-DTXN_VCELL_6)
elseif(TXN_VCELL_7)
    add_definitions(-DTXN_VCELL_7)
elseif(TXN_VCELL_8)
    add_definitions(-DTXN_VCELL_8)
endif()


include_directories(
    txn
    workload
    thirdparty
    compute_node
)

add_subdirectory(thirdparty/rlib)

add_subdirectory(txn)

add_subdirectory(workload)

add_subdirectory(compute_node) # Dep list: rlib->motor->workload_db+_txn->handler

add_subdirectory(memory_node) # Dep list: rlib->workload_db->server
