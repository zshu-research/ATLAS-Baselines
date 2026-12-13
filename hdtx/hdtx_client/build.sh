#!/bin/bash

set -euo pipefail

# Author: Ming Zhang
# Copyright (c) 2022

BUILD_TARGET=client
BUILD_TYPE=Release

while getopts "sd" arg
do
  case $arg in
    s)
      echo "building server";
      BUILD_TARGET="server";
      ;;
    d)
      BUILD_TYPE=Debug;
      ;;
    ?)
      echo "unkonw argument"
  exit 1
  ;;
  esac
done

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "${SCRIPT_DIR}"

if [[ -d build ]]; then
  echo "Build directory exists";
else
  echo "Create build directory";
  mkdir build
fi

cmake -S . -B build -DCMAKE_BUILD_TYPE="${BUILD_TYPE}"

if [ "${BUILD_TARGET}" == "server" ];then
  echo "------------------- building server ------------------"
  cmake --build build --target mem_pool -j32
else
  echo "------------------- building client + server ------------------"
  cmake --build build -j32
fi
echo "-------------------- build finish ----------------------"
