#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Device and filesystem ceiling of one BENCH_ROOT (brief §5.2): O_DIRECT fio on a
# file inside the root, at the matrix's object sizes and concurrencies.
# Usage: fio_ceiling.sh <root> <outdir> [runtime_s]
set -euo pipefail
root=$1; out=$2; rt=${3:-4}
dir="$root/fio-$(date +%s)"
mkdir -p "$dir" "$out"
trap 'rm -rf "$dir"' EXIT
size=16g
# Lay the read file out once (also the write target).
fio --name=prep --directory="$dir" --filename=f --size=$size --bs=4m --rw=write \
    --direct=1 --ioengine=psync --output-format=json --output="$out/prep.json" >/dev/null
for rw in write read; do
  for bs in 64k 1m 4m 16m; do
    for jobs in 1 4 16 64; do
      if [ "$rw" = write ] && [ "$jobs" = 4 ]; then continue; fi  # bound the bytes written
      fio --name="$rw-$bs-j$jobs" --directory="$dir" --filename=f --size=$size \
          --bs=$bs --rw=rand$rw --direct=1 --ioengine=psync --numjobs=$jobs \
          --group_reporting --time_based --runtime=$rt --ramp_time=1 \
          --output-format=json --output="$out/$rw-$bs-j$jobs.json" >/dev/null
    done
  done
done
