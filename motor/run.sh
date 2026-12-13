#!/bin/sh

workload=$1
tn=$2
cn=$3
iso=$4

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$script_dir/build/compute_node/run" || exit 1
./run "$workload" "$tn" "$cn" "$iso"
