# manifest_fs: results on a 4-node cluster

One cluster and a synthetic workload, measured 2026-12-01 to 2026-12-04: an
indication of where the design helps, not a guarantee for another setup.

- Four aarch64 client nodes and three storage servers on 100 GbE: two for data
  with two NVMe SSDs each, one for metadata.
- pNFS flex files (no replication), CephFS 19.2.3 (two replicas) and GlusterFS
  11.1 (two replicas and an arbiter).
- Code: the throughput and latency runs used the Python plugin as merged in #10
  (`9cd404b`).

## Throughput

Stores plus loads of all four nodes in GiB/s, as
manifest_fs / `fs_native` / `nixl_store_dynamic`. The load drives the L2 adapters
directly in 128 MiB batches, and every node loads objects stored by all four.
All three use `O_DIRECT`. Mean of 2 runs.

| Filesystem | Object | 20 % stores | 40 % | 60 % | 80 % |
|---|---|---|---|---|---|
| pNFS | 4 MiB | 15.6 / 9.4 / 4.9 | 12.2 / 6.0 / 3.6 | 9.5 / 4.5 / 2.8 | 7.7 / 3.4 / 2.3 |
| pNFS | 8 MiB | 16.2 / 14.0 / 9.6 | 12.5 / 9.1 / 6.9 | 9.5 / 6.7 / 5.3 | 7.5 / 5.2 / 4.3 |
| pNFS | 16 MiB | 15.8 / 15.5 / 14.7 | 12.1 / 10.8 / 10.4 | 9.0 / 7.8 / 7.8 | 7.0 / 5.9 / 6.0 |
| pNFS | 32 MiB | 13.8 / 14.7 / 14.2 | 10.9 / 10.9 / 10.7 | 8.4 / 8.0 / 8.2 | 6.6 / 6.1 / 6.4 |
| CephFS | 4 MiB | 7.5 / 6.4 / 7.4 | 5.1 / 4.4 / 5.2 | 4.0 / 3.3 / 4.0 | 3.1 / 2.5 / 3.1 |
| CephFS | 8 MiB | 7.4 / 6.3 / 3.0 | 5.5 / 4.4 / 1.9 | 4.1 / 3.0 / 1.4 | 3.4 / 2.5 / 1.0 |
| CephFS | 16 MiB | 7.4 / 6.5 / 3.2 | 5.3 / 4.6 / 2.1 | 4.1 / 3.4 / 1.5 | 3.3 / 2.7 / 1.1 |
| CephFS | 32 MiB | 6.5 / 6.5 / 3.4 | 4.8 / 4.7 / 2.1 | 3.7 / 3.4 / 1.6 | 2.9 / 2.7 / 1.2 |
| GlusterFS | 4 MiB | 6.7 / 3.5 / 1.4 | 5.5 / 2.2 / 1.0 | 4.5 / 1.6 / 0.7 | 4.1 / 1.1 / 0.6 |
| GlusterFS | 8 MiB | 7.0 / 4.5 / 1.8 | 5.5 / 3.0 / 1.4 | 4.7 / 2.2 / 1.0 | 4.2 / 1.7 / 0.8 |
| GlusterFS | 16 MiB | 6.1 / 5.2 / 2.1 | 5.1 / 3.9 / 1.7 | 4.6 / 3.1 / 1.4 | 4.1 / 2.5 / 1.2 |
| GlusterFS | 32 MiB | 5.8 / 5.1 / 2.1 | 5.0 / 4.2 / 1.8 | 4.5 / 3.4 / 1.6 | 3.9 / 2.9 / 1.4 |

manifest_fs is highest in 46 of 48 cells. The exceptions are pNFS at 32 MiB with
20 % stores and CephFS at 4 MiB with 40 % stores.

### Without replication

Same load with 16 MiB objects, in the same order of adapters. The lead over
`fs_native` is not explained by replication: it grows without it.

| Filesystem | Stores | Replicated | Not replicated |
|---|---|---|---|
| CephFS | 50 % | 4.7 / 3.9 / 1.7 | 9.1 / 7.2 / 2.4 |
| CephFS | 100 % | 2.8 / 2.3 / 1.0 | 6.7 / 4.8 / 1.4 |
| GlusterFS | 50 % | 4.7 / 3.4 / 1.5 | 6.7 / 4.3 / 1.6 |
| GlusterFS | 100 % | 3.6 / 2.1 / 1.0 | 5.9 / 2.7 / 1.1 |

## Latency

- **Same offered load** (8 MiB objects, 20 and 50 % stores): manifest_fs's median
  store latency was about half of `fs_native`'s or less on all three
  filesystems. Its p99 load latency was about 1.5x `fs_native`'s in one case,
  CephFS at 4 GiB/s with 20 % stores.
- **Serving replay** (four LMCache MP servers on pNFS, no model inference, not
  saturated): median lookup 6 ms against 57 ms with `fs_native`, median request
  48 ms against 101-103 ms. When the servers are saturated, the request rates
  are close.

## Crash and restart

An owner is killed with `kill -9` during stores and restarted, 30 times per
filesystem, while other nodes read its pool (8 MiB objects). **This ran with
fixes that are not merged**: `e07e629`, branch `manifest-fs/python-fixes-v2` of
the contributor's fork.

| Filesystem | Acknowledged stores | Lost | Wrong bytes | Restart p50 | Readers catch up p50 |
|---|---|---|---|---|---|
| pNFS | 2230 | 0 | 0 | 0.79 s | 1.29 s |
| CephFS | 1418 | 0 | 0 | 0.70 s | 1.64 s |

With the same code on pNFS, a restarted server saw four pools of 1 TiB each
(128k objects per pool) again after 3.6 s (one run).

## Corruption (single host)

Run on one host with a local NVMe SSD, not on the cluster. Stored 8 MiB objects
were modified on disk (bit flips, a 32-bit burst, a zeroed block, truncation,
another object's bytes, an earlier version of the same key) and loaded again:
6,108 corruptions, all of them misses, no wrong bytes returned.
