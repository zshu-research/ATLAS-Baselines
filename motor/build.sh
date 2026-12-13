#!/bin/bash

# Author: Ming Zhang
# Copyright (c) 2023

if [[ -d build ]]; then
  echo "Remove existing build directory";
  rm -rf build
fi

BUILD_TARGET=client
BUILD_TYPE=Release
VCELL_NUM="2"

while getopts "sdv:" arg
do
  case $arg in
    s)
      echo "building server";
      BUILD_TARGET="server";
      ;;
    d)
      BUILD_TYPE=Debug;
      ;;
    v)
      VCELL_NUM=$OPTARG
      if [[ ! $VCELL_NUM =~ ^[1-8]$ ]]; then
        echo "VCELL number must be between 1 and 8"
        exit 1
      fi
      echo "Setting VCELL number to $VCELL_NUM"
      ;;
    ?)
      echo "unknown argument"
  exit 1
  ;;
  esac
done

echo "Create build directory";
mkdir build
CMAKE_CMD="cmake -DCMAKE_BUILD_TYPE=${BUILD_TYPE} ../"
CMAKE_CMD="${CMAKE_CMD} -DTXN_VCELL_${VCELL_NUM}=on"

echo ${CMAKE_CMD}
cd ./build
${CMAKE_CMD}

if [ "${BUILD_TARGET}" == "server" ];then
  echo "------------------- building server ------------------"
  make motor_mempool -j32
else
  echo "------------------- building client + server ------------------"
  make -j32
fi
echo "-------------------- build finish ----------------------"