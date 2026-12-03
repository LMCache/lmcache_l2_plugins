# SPDX-License-Identifier: Apache-2.0
"""Payload checks per core: the engine's CRC-32 and XXH3-128 over
DRAM-resident buffers (one fused pass per object). Prints JSON lines.

    taskset -c 4 python tools/manifest_fs_bench/checksum_bench.py
"""

# Standard
import json
import mmap
import os
import platform
import time

# Third Party
import lmcache_manifest_fs_native as native

TOTAL = 4 << 30  # larger than every cache: each object comes from DRAM


def run(fn, mv, size, reps=3):
    n = TOTAL // size
    best = None
    for _ in range(reps):
        t = time.perf_counter()
        c0 = time.process_time()
        for i in range(n):
            fn(mv[i * size : (i + 1) * size], (1, 2, i), 4096 * i, b"k" * 16, size, 7)
        wall, cpu = time.perf_counter() - t, time.process_time() - c0
        best = min(best or wall, wall)
    gib = n * size / (1 << 30)
    return gib / best, cpu / gib


def main():
    buf = mmap.mmap(-1, TOTAL)
    step = 1 << 26
    for off in range(0, TOTAL, step):
        buf[off : off + step] = os.urandom(step)
    mv = memoryview(buf)
    meta = {
        "cpu": platform.processor() or platform.machine(),
        "engine": native.__version__,
    }
    for size in (64 << 10, 1 << 20, 4 << 20, 16 << 20, 64 << 20):
        row = {"size": size, **meta}
        row["native_gibps"], row["native_cpu_s_per_gib"] = run(
            native.payload_checks, mv, size
        )
        print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
