# Rust port of `lmcache_l2_plugins`: task brief for the coding agent

You are rewriting the storage engine of the L2 adapter plugins in `LMCache/lmcache_l2_plugins` in Rust.

The plan is one rewrite and one cutover. When the port is done the engine is Rust only: no Python engine kept beside it, no runtime switch between engines, no fallback. Until the cutover (the swap) the product keeps running the Python engine, which is also your oracle.

The port is done when all four hold, each shown by evidence:

1. **Faster on real devices.** Measured on the storage listed in §0, the Rust engine is never worse than the current Python implementation, and it is better where software, not the device, is the limit (§6.3).
2. **Same functionality.** Every behaviour of the current implementation is preserved (§6.1).
3. **Same connectivity.** Everything that connects to it keeps working unchanged: LMCache's plugin loader and controllers, existing `--l2-adapter` JSON, the on-disk format, pools and peers written by the Python version, status and listing consumers, CI and e2e (§6.2).
4. **One engine.** The Python engine is gone from the tree and nothing can select it (§6.2, C7).

Work empirically. A performance claim counts only if a result file from a real device backs it. When a measurement contradicts your expectation, the measurement wins.

The Python code and its tests are the specification of behaviour. This brief says how to work and what must not change. If the two conflict, ask. Before raising or updating any PR, pass the local gate in `PR_VALIDATION_RULES.md`.

## 0. Inputs

Filled in by the user. If a required line is empty, ask before doing anything else.

```text
PLUGINS_REPO  = <checkout of LMCache/lmcache_l2_plugins; say which remote is the fork>      (required)
LMCACHE_SRC   = <checkout of LMCache/LMCache, branch dev>                                   (required)
BENCH_ROOTS   = <label | directory you may write to | what it is>, one per line             (required)
                  nfs42    | /mnt/nfs/l2bench   | NFS 4.2, sync export from hostB, NVMe-backed
                  nvme-xfs | /mnt/nvme1/l2bench | xfs on a local NVMe SSD
PEER_HOSTS    = <ssh-reachable hosts that mount the same shared BENCH_ROOT>                 (optional)
PRIVILEGED_OK = <privileged commands you may run: drop_caches, perf, cpupower, ...>         (default: none)
WRITE_BUDGET  = <bytes you may write per device over the whole task>                        (default: ask at 1 TiB)
CHUNK_BYTES   = <size of one KV chunk for the model actually served>                        (optional)
LANGUAGE      = Rust (PyO3 + maturin), following LMCACHE_SRC/rust/raw_block
```

A real device is a directory on a filesystem backed by physical SSDs: a real shared-filesystem mount, or a local NVMe filesystem. tmpfs, `/dev/shm`, loop devices, container overlay filesystems and virtual disks are fine for unit tests and never count as evidence for §6.3. `manifest_fs` exists for shared filesystems, so at least one root should be one. A local NVMe filesystem is a useful second root: there the device, not the network, sets the ceiling.

## 1. What you are porting

State of `PLUGINS_REPO` at commit `9cd404b` (2026-12-01). Re-check against the checkout you are given.

| Plugin | In Python today | Already native | This task |
|---|---|---|---|
| `manifest_fs` | `adapter.py` (695 lines), `pool.py` (1283), `peers.py` (544), `format.py` (445): owner pool, manifest log, rotation, eviction, recovery, peer tailing, validated reads, every thread pool | only the CRC (`isal`) and XXH3 (`xxhash`) calls | Engine rewritten in Rust; the Python engine is deleted at the swap. The main work. |
| `autumn` | `adapter.py` (488): config, key bucketing, a thread pool and completion list around `autumn.BatchClient`, an asyncio loop for deletes | the `autumn-rs` client, which does the I/O with the GIL released | Already a Rust engine under a Python shell. Measure first (§7). |

Three facts shape the work.

**How it is loaded.** Users configure `{"type": "plugin", "module_path": "lmcache_l2_plugins.manifest_fs", "class_name": "ManifestFsL2Adapter", ...}`. LMCache's loader (`LMCACHE_SRC/lmcache/v1/distributed/l2_adapters/plugin_l2_adapter.py`) requires that class to subclass `L2AdapterInterface` and finds `ManifestFsL2AdapterConfig` by name. So "Rust only" means the engine. The adapter class LMCache loads stays in Python, as a thin shell that holds no storage logic.

**`native_plugin` is not an option for `manifest_fs`.** That adapter type hands a 6-method connector only storage-key strings and buffers. It has no path for the layout fingerprint taken from `MemoryObj.metadata`, for evictions the pool does by itself, for replaying recovered objects to listeners, for `list_l2_keys`, for the pool's status fields, or for tags that follow `shared`. It adds client-side locking and capacity accounting the plugin deliberately does without, and it would change every user's JSON.

**The authors already looked at a native data plane.** The design doc (`docs/design/manifest_fs/shared-l2.md`, §11) reports that with the CRC taken out for the measurement, the Python path's CPU cost was within 0.002 to 0.017 s/GiB of `fs_native`'s C++ path. Their conclusion: the checksum, which is already native, is the cost, not Python. A like-for-like rewrite of the data path will probably tie. The wins have to come from specific places, and Phase 1 exists to find them before you write engine code.

## 2. Rules

**R1. Never wrong bytes.** The plugin has one safety property (design doc §0, §5): a load never returns bytes that are not the object stored under that key. Every own and peer read validates exact length, layout fingerprint and both payload checks. No option, build flag or fast path skips a check. A miss may leave garbage in the destination buffer; nothing outside it is written.

**R2. On-disk format 2 is frozen.** Supers, log blocks, records, file names, the lock file, the O_DIRECT probe block and the payload checks stay byte-identical. Two things depend on it:

- Upgrade. A shared namespace upgrades one server at a time, so Rust servers have to read pools the Python release wrote, and follow Python peers, while the fleet is mixed.
- Rollback. With no Python engine left in the tree, the only way back is to pin the last Python release, and it has to open pools Rust wrote.

A pool of another format version is refused at start in both directions, so a format change would break both. If you believe one is needed, stop and ask. `format.py` is the reference until the swap. Before it is deleted, what it knows is frozen into golden vectors and golden pools (`PR_VALIDATION_RULES.md`, §5).

**R3. The public surface does not change.** Module path, class names, config fields with their defaults and validation errors, `help()`, the constructor signature and exception types (`PoolBusyError`, `PoolCorruptError`, `MountRefusedError`, with the same names and base class), the semantics of every `L2AdapterInterface` method, `report_status()` keys and types, `list_l2_keys` order and cursor format, miss-reason names, logger names. No new adapter param is needed for this port. New status keys are allowed if they are additive.

**R4. One engine, one swap.** There is no adapter param, environment variable or import fallback that selects an engine, at any point. Until the swap the product runs the Python engine, and the Rust engine is built and tested in the tree but reachable only from tests and the harness. The swap is one PR: it wires the shell to Rust and deletes the Python engine in the same change. After it, the reference is the last Python release, pinned, and the frozen oracle.

**R5. Caller buffers.** Store and load tasks receive raw L1 memory. The engine must not touch a task's buffers once that task's completion is visible. `close()` waits its bounded time for running tasks; if one is still in the filesystem it raises, as today, because LMCache then keeps L1 allocated instead of freeing memory under live I/O (`storage_manager.py`, "Leaving L1 open"). Across the FFI boundary a mistake here is a use-after-free, not a wrong answer.

**R6. Tests are the contract.** Do not delete, skip, loosen or rewrite an assertion to get a pass. Every existing test ends up in the test map (Phase 0). Most of them reach inside the Python engine and cannot survive the swap as written: port each one while the Python engine still exists, and show it passing there before the Rust engine has to pass it.

**R7. Fair comparison.** The baseline is the Python engine at the pinned commit with the `manifest_fs` extra installed, so `isal` and `xxhash` are present (the README puts the CRC at about 3x slower without `isal`). Same LMCache build, adapter params, durability (`sync_log`), O_DIRECT, validation, host and namespace state on both sides. Compare default against default and best-tuned against best-tuned. Never change a benchmark parameter for one side only.

**R8. Testbed safety.** Write only under the `BENCH_ROOTS` directories, in subdirectories you create, and delete only what you created. No `mkfs`, `blkdiscard`, `nvme format`, `fstrim`, raw block-device writes, mount changes or service restarts. Run privileged commands only if `PRIVILEGED_OK` lists them. Track bytes written per device against `WRITE_BUDGET`.

**R9. Repository hygiene.** Read `AGENTS.md` in both repos and follow them. Work on a branch and commit locally with `git commit -s`. Do not push, open a pull request or publish a package unless the user says so. Keep SPDX headers and the repo's ruff and isort settings.

**R10. Report what you measured.** Say what was measured, on what, and what was not. A cell where Rust does not win is a result to report with its profile, not something to tune the benchmark around.

## 3. Design constraints

### 3.1 The split

The Python shell keeps:

- the config class and the `L2AdapterInterface` subclass;
- `encode_storage_key` / `decode_storage_key`. The key codec belongs to LMCache and has to track its versions. The engine treats storage keys as opaque UTF-8 strings of at most `MAX_KEY_BYTES` (3987);
- `fmt_fingerprint`. It hashes a Python `repr()` of shapes, `str(dtype)` and the format enum. Compute it in Python, cache it per layout, pass the 64-bit value down;
- the three event notifiers from `lmcache.v1.platform.create_event_notifier()`, whose fds go down to the engine;
- construction of `Bitmap`, `L2StoreResult` and `KeyListPage`, and the listener and event-bus calls.

The Rust engine takes everything in `pool.py` and `peers.py`, plus format encode/decode, checksums, indexes, all I/O and all threads. It also exposes an offline reader (super, log records, key hash) for the e2e probe and for tools.

After the swap `pool.py`, `peers.py` and `format.py` are gone. What the shell still needs from `format.py` (the fingerprint function, the three exception classes) moves into the shell.

The boundary between shell and engine is designed once, in Python, before any Rust (Phase 3, step 0): plain data in and out, no shared mutable objects, side effects as an explicit event stream.

The engine does not import or link LMCache internals. The plugin must keep working with the declared floor (`lmcache>=0.5.7`), the latest PyPI release including prereleases (what CI installs) and `dev` HEAD (what the e2e builds).

### 3.2 Format details that are easy to get wrong

- `key_hash` is BLAKE2b with `digest_size=16`. That is a parameter of the hash, not BLAKE2b-512 truncated.
- The XXH3-128 digest is stored as the 16 bytes python-xxhash `digest()` returns (big-endian), seed 0, over the 64-byte identity seed followed by the payload.
- The payload CRC is zlib CRC-32 continued from the CRC of the identity seed. Block CRCs are zlib CRC-32 over the padded body. Not CRC-32C.
- Structs are little-endian and unpadded: super 96 bytes, block header 26, PUT 79 plus the key, DROP 17, DEL 41. A record never spans blocks; a batch starts a new block.
- The owner lock is a POSIX `fcntl` record lock (what `fcntl.lockf` takes) on the `lock` file. Use the same kind, so a Python owner and a Rust owner exclude each other during an upgrade; `flock` or OFD locks would not. Closing any fd of that file drops the lock, which is why readers never open it.
- The in-process ownership guard (`pool._owned`) exists because fcntl locks do not conflict inside one process. Until the swap both engines can be loaded in one process (tests, the harness), so the guard must cover both.

Generate golden vectors from `format.py` and check them in. Fuzz the Rust decoders against `format.py`: same accept or reject decision, same records, never a panic. Both happen while `format.py` exists; the vectors outlive it.

### 3.3 Syscalls and durable ordering

Start from the Python engine's exact sequence: open flags, `pwritev` / `preadv` with a bounce buffer only for the last partial block, `ftruncate` preallocation, where `fdatasync` and the directory `fsync` happen, what is closed before what is unlinked. The order of durable steps is the crash-consistency argument (design doc §4, §4.1, §7, §8), and the filesystems in the README were validated against these calls.

Prove equivalence: run the same scripted scenario on both engines under `strace -f` and diff the per-file sequence of writes, syncs, truncates and unlinks.

Every deviation (io_uring, `fallocate`, other sync flags, fewer threads) is a separate change with its own measurement and its own argument for why NFS, CephFS, Lustre and GlusterFS still behave. The design doc records alternatives that were tried and dropped, RWF_DSYNC among them (§4).

### 3.4 Concurrency and liveness

Whatever threading or I/O engine you choose, these stay true and stay tested:

- lookups touch memory only and never wait on I/O;
- own loads never queue behind stores;
- one hung peer delays only itself and holds at most `io_threads - 1` read slots; further reads of it miss as `busy`;
- `load_priority` limits object writes while object reads are in flight;
- each peer refreshes independently, and discovery runs off the tick;
- a lookup miss nudges a refresh without waiting for it;
- `close()` is bounded.

If you use io_uring, re-prove the hung-mount tests. On network and FUSE filesystems its requests may run on kernel worker threads, so neither the gain nor the isolation is a given.

Release the GIL for all I/O, hashing, index work and waiting. Enter Python from engine threads only to deliver notifications and log records, through the existing logger names.

Notification order is part of the contract:

- a store's `_notify_keys_stored` (accounting, listeners, event bus) runs before that task's completion is visible;
- a drop or delete is never reported before the store of the same object;
- own loads report `_notify_keys_accessed` before they complete;
- recovered objects are announced once, after `set_backend_identity`, and replayed to each listener registered later;
- a raising listener loses no result.

A panic or internal error fails the affected tasks (store not ok, load and lookup bits clear), signals their event fds, logs, and turns `is_healthy` false if the engine cannot continue. It never hangs a task, aborts the server or strands a buffer.

### 3.5 Test seams

The tests reach inside Python, and none of it reaches Rust:

- they monkeypatch the I/O helpers and syscalls: `fmt.pwrite_full`, `fmt.write_super`, `fmt.open_file`, `fmt.read_super`, `fmt.probe_direct`, `os.fdatasync`, `os.fsync`, `os.close`, `os.unlink`, `os.listdir`, `os.ftruncate`, `os.makedirs`, `fcntl.lockf`, `write_object`, `read_object`;
- they monkeypatch a few internals: `fmt.encode_put`, `fmt.encode_drop`, `fmt.O_DIRECT`, `threading.Thread.start`, `OwnerPool._commit`, `OwnerPool._evict_one`. Grep `monkeypatch.setattr` in `tests/manifest_fs` for the full list;
- they set `pool.fault_hook` at five crash points: `store.after_data`, `store.after_put`, `rotate.log_written`, `rotate.background_written`, `drop.after_record`;
- they shrink `LOG_MIN_BLOCKS`, `ROTATE_RETRY_S`, `BACKGROUND_ROTATE_KEYS`, `LIVE_CHUNK`, `CLOSE_LOG_WAIT_S` and `CLOSE_WAIT_S`;
- the power-loss helpers in `tests/manifest_fs/manifest_fs_helpers.py` record each write's pre-image before the write and each `fdatasync` after it returns, then revert unsynced sectors.

Design one internal syscall layer in the engine up front, with:

- a test-only fault plan: fail the Nth call of an operation on a matching file with a given errno; return a short write; block until released; apply the write, then report failure;
- the same five crash points;
- the same journal of pre-images and returned syncs;
- test-settable constants.

The test-facing side is one fault API that both engines implement during the port: the Python side with the monkeypatches the tests use today, the Rust side with the syscall layer. Ported tests use only that API, so each one can be shown to pass on the Python engine before the Rust engine exists.

The seam is armed only by an explicit call from the test process. No environment variable, nothing reachable from adapter config.

### 3.6 Packaging

- There is no fallback. After the swap the `manifest_fs` extra cannot work without the engine wheel, and a platform without a prebuilt wheel cannot install the plugin. Target manylinux x86_64 and aarch64, CPython 3.11 and later, one abi3 wheel per architecture if the buffer-protocol use allows it. List the supported platforms in the README and test a clean install on each, with no Rust toolchain present.
- Default layout: `lmcache-l2-plugins` stays a pure-Python wheel that holds the shell and builds from its sdist without a Rust toolchain. The engine is its own crate and wheel in the same repo, laid out like `LMCACHE_SRC/rust/raw_block` (PyO3, the `extension-module` feature off for `cargo test`, maturin), and becomes a required dependency of the `manifest_fs` extra through `plugin.toml`. That keeps `autumn` installs free of a Rust build.
- The shell pins the engine version exactly and checks it at import. Two wheels can drift apart; a mismatch has to fail with a clear message, not misbehave.
- The alternative is to build the whole distribution with maturin. It removes the version coupling and changes every plugin's install. Propose it only if the maintainers prefer it.
- Release order: the engine wheel is published before the plugin release that depends on it. Until then CI builds the engine wheel in the same workflow and makes it resolvable for `verify_package` and the e2e.
- `plugin.toml` accepts only `dependencies` and `[verification]`.
- Add CI jobs for the crate: format, clippy, tests, wheels for both architectures. Existing jobs keep passing.
- Edits to shared build, CI and publishing files, the name of the engine distribution and the release plan need maintainer sign-off. Make them on the branch, list them in the report, publish nothing.

## 4. Phases

This is a multi-day task. Keep state in files, not in your context:

- `docs/design/manifest_fs/native-port.md`: contract inventory, test map, design, results summary;
- `PORT_LOG.md` at the repo root: dated entries of what was done, what was measured (with result file paths), what was decided and why, what is next. It is a working file and stays out of the final PR.

Read both at the start of every session.

### Phase 0: read and inventory (no code)

Read, in full: both `AGENTS.md` files; the plugin README and design doc; the four `manifest_fs` sources; `tests/manifest_fs`; `.github/e2e`; the developer guide under `docs/source/developer_guide`. In `LMCACHE_SRC`: `l2_adapters/base.py`, `plugin_l2_adapter.py`, `native_connector_l2_adapter.py`, `docs/design/v1/distributed/l2_adapters/{overall,plugin}.md`, the store, prefetch and eviction controllers, how `storage_manager.py` builds, identifies and closes adapters, and `rust/raw_block` for this project's Rust conventions.

Write into `native-port.md`:

- **Contract inventory.** Every externally observable behaviour as a numbered item with its source (code line, test name or design-doc section): config, constructor errors, each interface method, notification order, status keys, close semantics, on-disk format, start and recovery, failure handling, limits.
- **Test map.** Each of the 196 test functions in `tests/manifest_fs`, marked `kept` (already drives the public interface and runs unchanged), `ported` (rewritten against the engine boundary or the public interface with the fault API; name the new test) or `retired` (tests a Python implementation detail with no observable behaviour; say what covers the behaviour now).

Exit: nothing in the inventory or the map is marked unknown.

### Phase 1: baseline and profile on the real devices (no engine code)

1. Build the driver (§5.6) and run the full matrix (§5.7) on the Python engine on every `BENCH_ROOT`. Run the A/A pass (§5.4).
2. Profile the Python engine: `lmcache bench l2 --flamegraph on --flamegraph-mode on-cpu,off-cpu,gil`, plus `perf stat` if allowed.
3. Confirm or refute each hypothesis below with data. They come from the design doc's own numbers and are not established for your testbed.

| # | Hypothesis | Source |
|---|---|---|
| H1 | Each payload is hashed in two passes (CRC, then XXH3). At 4 MiB and above the second pass reads from DRAM again. One pass in cache-sized chunks cuts checksum CPU. | `format.payload_checks_parts` |
| H2 | Python's cyclic GC scanning the index stalls stores: about 170 ms at 300k keys, up to about 540 ms at 1M. An index in Rust removes that. | design §4.1 |
| H3 | Rotation is slow and fights for the GIL: 1.08 s at 300k keys and 3.5 s at 1M under the lock, or 0.64 s and 2.4 s of background write. | design §4.1 |
| H4 | Index memory: about 170 bytes per peer entry (212 bytes of RSS measured); the own index is a dict of dataclass and str per key. | design §6 |
| H5 | One thread per object read or write (`io_threads` = 64) and three task pools cost context switches and GIL handoffs at small objects and high task rates. | `adapter.py`, `pool.py` |
| H6 | Per-task Python overhead on submit and completion (memoryview casts, struct packing, futures) limits tasks/s. | `adapter.py` |
| H7 | Peer refresh parses in Python and polls `N x (2 x min(N, 16) + 1)` small reads per tick. | design §1.2 |
| H8 | Start: replay time and memory at millions of keys. | `pool._replay` |

Exit: baseline tables and profiles are in `native-port.md`; each cell is classified device-bound or software-bound (§5.2); there is a ranked list of where Rust can win and by roughly how much. If the list is empty, stop and report (§8).

### Phase 2: design

Add to `native-port.md`: engine architecture, the boundary and FFI surface, threading, the I/O plan, the seam design (§3.5), packaging (§3.6), dependencies with licenses. Post a summary to the user and continue unless they object or a §8 item is open.

### Phase 3: build the engine in slices

Order:

0. Python only, before any Rust: first the PR gate and differential harness from `PR_VALIDATION_RULES.md`, then the engine boundary inside the existing adapter, with the Python engine behind it. Each is its own behaviour-preserving PR.
1. Format and checksums: pure functions, golden vectors, decoder fuzzing, a checksum microbenchmark against `isal` + `xxhash` on the real CPUs.
2. Reader: discovery, log tailing, peer index, validated peer reads. A Python owner with a Rust reader exercises on-disk compatibility from the first week.
3. Owner data path: placement, object writes, group commit, own loads, delete.
4. Log rotation (synchronous and background), eviction, start and replay, fencing, error paths.
5. The whole engine behind the boundary: task plumbing, completions, notifications, status, close.

Slices 1 to 5 land in the tree unused by the product. Until the swap the Rust engine is reachable only from tests and the harness.

Before each slice, the tests for its behaviours are ported and pass on the Python engine. After each slice:

- that slice's tests pass on both engines;
- the differential run (§6.1 F2) is extended to cover it;
- the three-cell smoke A/B (§5.7) runs on a real root and goes into `PORT_LOG.md`.

A regression against the baseline is fixed, or explained by a profile, before the next slice starts.

### Phase 4: verify (§6.1, §6.2, §6.4)

### Phase 5: full matrix and tuning (§6.3)

Tune only with a profile in hand. Try I/O-engine changes (§3.3) here, one at a time, each kept only if it wins on the real devices and passes the blocked-I/O tests.

### Phase 6: packaging, CI, docs

Build the engine wheels, add the crate's CI jobs, update the plugin README (config table, status, install, supported platforms), finish `native-port.md`, and build the docs with warnings as errors.

### Phase 7: the swap

Everything before this left the product on Python. Follow the swap checklist in `PR_VALIDATION_RULES.md` (§11): freeze the oracle and pin the reference, rehearse upgrade and rollback on a real shared root, run the shadow soak, then raise one PR that wires the shell to Rust and deletes the Python engine, its coupled tests and `format.py`. The user signs off before it is raised.

### Phase 8: final report (§9)

## 5. Measuring on real devices

### 5.1 Fingerprint every run

Store next to each result: commit SHAs of both repos, engine and its version, Python, `isal` and `xxhash` versions, kernel, CPU model and governor, NUMA layout and pinning, `findmnt -T <root>` (filesystem type and mount options), and the backing device's model, firmware, capacity and fill level. For a network filesystem add the server, its backing device and the link speed.

### 5.2 Know the ceiling

Before any A/B on a root, measure the device and filesystem ceiling with `fio` on a file inside that root: O_DIRECT, the same block sizes and queue depths as the matrix. A cell where both engines sit at the ceiling is device-bound. Throughput will tie there, and CPU-seconds per GiB and tail latency are what you compare. Make sure the matrix also has software-bound cells: small objects, many tasks in flight, large indexes.

### 5.3 Runs

- The two engines run from two environments: the Python reference wheel and the Rust candidate. There is no switch inside one install.
- A fresh namespace directory per run.
- At least 5 runs per engine per cell, interleaved (Python, Rust, Python, Rust, ...) in one session, so drift, SSD state and temperature hit both sides.
- Each run long enough to get past warm-up: several seconds and many rounds, not single rounds.
- Store and load in separate processes when cold loads and recovery should be in the picture.
- Size `capacity_gb` so the whole key set fits and the largest object is allowed (`capacity / (open_segments + 2) / 2`). Otherwise you are benchmarking eviction and misses.
- Check every run: all store tasks ok, load hits equal the expected count, verification on (`--no-skip-verify`) for at least one run per cell. A run with unexpected misses is discarded and investigated, not averaged.

### 5.4 Noise and verdicts

For each cell the noise band `b` is the spread of the Python runs: `(max - min) / median`.

- **Not worse:** the Rust median is within `b` of the Python median, or on the good side.
- **Better:** the Rust median beats the Python median by more than `b`.
- If `b` exceeds 10 %, the cell is too noisy to judge. Fix the setup (pinning, longer runs, a quieter host) before using it.

Run one full A/A pass first, Python against Python, to confirm the harness itself shows no difference.

### 5.5 Metrics

Throughput (GiB/s) and tasks/s; per-task latency p50, p99, p99.9 and max; CPU-seconds per GiB (user plus system, whole process); context switches; peak RSS and RSS per indexed key; thread and fd counts; pool open (replay) time; rotation duration and the worst store stall across it; time from a store's acknowledgment in pool A to a lookup hit in pool B.

### 5.6 Tools

- `lmcache bench l2` for the standard store, lookup and load cells, with `--format json --output`.
- A small driver of your own under `tools/manifest_fs_bench/`, using only the adapter's public interface, for what that tool does not do: concurrent store and load, per-task latency histograms, large-index and peer scenarios, kill-and-restart loops.

Commit the driver. Keep raw results out of git and reference them from the report. The Python baseline cannot be rerun easily after the swap, so archive its raw results with their fingerprints before it.

### 5.7 Matrix, per `BENCH_ROOT`

Do not run a cross product.

| Set | What |
|---|---|
| A | Size x concurrency sweep at defaults, for store and own load: 64 KiB, 1 MiB, 4 MiB, 16 MiB, 64 MiB (and `CHUNK_BYTES`) x 1, 4, 16, 64 tasks in flight, 32 keys per task. |
| B | One factor at a time around 4 MiB and 4 in flight: 1 key per task; `sync_log: false`; `load_priority: false`; lookup at hit rates 0, 0.5 and 1; each engine's best `num_workers`, `io_threads` and `open_segments`. |
| C | Loads under store pressure: load latency while stores saturate the pool (design §5.1). |
| D | Scale: 300k, 1M and 5M live keys of one block each. Store latency across a rotation, rotation time, reopen time, RSS per key. |
| E | Peers: 2, 8 and 32 pools in one namespace as separate processes, and across `PEER_HOSTS` if given. Time to visibility, peer-load throughput and latency, CPU of an idle fleet's refresh, reader RSS per key. |
| F | Through LMCache: `lmcache server` with the adapter, the repo's e2e cases with `MANIFEST_FS_ROOT` on the real root, and a store, clear L1, retrieve loop timed end to end. |
| G | Soak: at least 2 hours of mixed store, load and delete with random `kill -9` and restarts, and a second pool reading as a peer. Every loaded object is compared with what was stored. |

Smoke set for Phase 3: store and load at 4 MiB with 4 in flight, and store at 64 KiB with 16 in flight.

## 6. Gates

All of these except C7 are met before the swap PR is raised. C7 is what the swap PR itself delivers.

### 6.1 Functionality

| # | Gate |
|---|---|
| F1 | The test map is complete. Every `kept` and `ported` test passes on both engines. Every `retired` test names what covers its behaviour now. |
| F2 | Differential testing: random sequences of store, load, delete, list, close, reopen and crash-at-point run on both engines from the same seed give the same results and the same listener events, and each engine's files decode with `format.py`. At least 10^6 operations with no divergence. Extend `test_random_operations_match_a_model` rather than inventing a second model. |
| F3 | Crash and power loss: the crash-point and power-loss tests pass on Rust. A `kill -9` loop of at least 500 kills on a real root recovers every acknowledged store, keeps acknowledged deletes deleted, and loads byte-exact. |
| F4 | Blocked I/O: the hung own store, hung peer, hung log write and close-with-stuck-task tests pass through the Rust seams. |
| F5 | Soak G passes with zero wrong bytes and flat fd, thread and RSS counts. |

### 6.2 Connectivity

| # | Gate |
|---|---|
| C1 | Existing `--l2-adapter` JSON works unchanged, and no new field is required. |
| C2 | Upgrade and rollback on one namespace on a real shared root, with the last Python release as the other side. A Rust owner opens a pool the Python release wrote. A fleet of at least 3 upgrades one server at a time, with Rust readers following Python owners and Python readers following Rust owners in between. The Python release reopens a pool Rust wrote. Every object is intact at each step and no files are left over. |
| C3 | Exclusion: a live owner under either version makes the other fail with `PoolBusyError`. |
| C4 | LMCache integration on the declared floor (the oldest PyPI release matching `lmcache>=0.5.7`), the latest PyPI release including prereleases, and `dev` HEAD: plugin loader, unit tests, `.github/e2e/manifest_fs` (one server and cross-server), and an `lmcache bench l2` round trip with verification. A failure the Python engine also has on that version is recorded as pre-existing. |
| C5 | `report_status()` keys and types, `list_l2_keys` pages and cursors, `get_usage()`, and listener and event-bus sequences equal the Python engine's on the same scenario. |
| C6 | `python -m build` still yields a pure wheel from the sdist with no Rust toolchain. `build_support.verify_package` and `.github/tests` pass. The engine wheel builds for both architectures and installs cleanly with no Rust toolchain present. Docs build with `-W`. |
| C7 | After the swap: `pool.py`, `peers.py` and `format.py` are gone, and nothing in the tree, the wheels or the config can select or import a Python engine. |

### 6.3 Performance, on every `BENCH_ROOT`

| # | Gate |
|---|---|
| P1 | Not worse in any cell of sets A to F on throughput, p50, p99, CPU-seconds per GiB and peak RSS. |
| P2 | Better in: (a) the software-bound cells of set A; (b) CPU-seconds per GiB for store and load at 4 MiB and above; (c) p99 and max store latency at 1M live keys across a rotation; (d) pool reopen time at 1M keys; (e) RSS per indexed key, own and peer. |
| P3 | End to end through `lmcache server` (set F): not worse. |

If a P2 row cannot be met after profiling, stop and report with the profiles (§8). Do not relax the row, shrink the matrix or retune the baseline downward.

### 6.4 Rust code quality

| # | Gate |
|---|---|
| Q1 | `cargo clippy -- -D warnings` is clean. `unsafe` appears only for raw buffers and syscalls, each block with a SAFETY comment. |
| Q2 | The stress and blocked-I/O tests pass under AddressSanitizer and ThreadSanitizer builds. |
| Q3 | No panic crosses the FFI boundary or kills a worker silently. Tested with injected panics. |
| Q4 | New dependencies are few, pinned and Apache-2.0-compatible, listed with their licenses in the design doc. |

## 7. `autumn`

`autumn` is already in the shape `manifest_fs` ends in: a Rust engine under a Python shell. `AutumnL2Adapter` rides `NativeConnectorL2Adapter`, and its I/O runs inside the `autumn-rs` Rust client with the GIL released. What is left in Python is key bucketing, a thread pool, a completion list and an asyncio loop for deletes. Do not start on it until `manifest_fs` has passed §6.

1. Measure on a real cluster (the README's live test: `AUTUMN_MANAGER`, optionally `AUTUMN_TRANSPORT=ucx` and `AUTUMN_CREDENTIAL_FILE`), over TCP and over UCX: `lmcache bench l2` cells with `--flamegraph-mode gil,on-cpu`. Quantify the Python shim's share of CPU time and of tail latency.
2. If that share is inside the noise band of the end-to-end numbers, write it up and stop. There is nothing to win, and the contract with the vendor client is better left in Python.
3. Otherwise propose a Rust connector that keeps the same JSON, key layout (`{namespace}/{h}/lmcache/{storage_key}`), UCX arena registration, TTL, delete semantics and status, with the gate structure of §6 on the real cluster. The plugin has an outside maintainer, so the proposal goes to the user before any code.

If no cluster is available, report `autumn` as not measured.

## 8. Stop and ask

- `BENCH_ROOTS` is missing or not on real devices, or a needed privileged action is not in `PRIVILEGED_OK`.
- Any change to the on-disk format, or any non-additive change to config, status, errors or events.
- A behaviour of the Python engine that looks like a bug. Default: keep it, record it, ask.
- Phase 1 finds no place where Rust can win, or a gate cannot be met after two profile-guided attempts.
- You are about to exceed `WRITE_BUDGET`.
- Before pushing, opening a PR or publishing, and always before raising the swap PR.

For everything else: decide, write the decision and its reason in `PORT_LOG.md`, continue.

## 9. Final report

- A verdict per gate, each with the result files behind it.
- An environment table per `BENCH_ROOT`, with the measured ceilings.
- Baseline against Rust per cell: medians, noise band, verdict, device-bound or software-bound.
- Where the time went: before and after profiles, and which of H1 to H8 held.
- Test map summary: counts of `kept`, `ported` and `retired`, and the new tests.
- Every deviation from the Python engine's syscall sequence, with its reason and evidence.
- What was frozen from the Python engine and where it lives, and the pinned reference release.
- What was not measured or not done: multi-host, other filesystems, the other CPU architecture.
- Decisions that need sign-off (§3.6), and bytes written per device.

## Appendix: commands

```bash
# Environment. Skip what the host already has.
python3.12 -m venv .venv && . .venv/bin/activate && pip install uv
uv pip install torch --index-url https://download.pytorch.org/whl/cpu   # or the host's GPU build
uv pip install -r "$LMCACHE_SRC/requirements/build.txt"
NO_GPU_EXT=1 uv pip install --no-build-isolation "$LMCACHE_SRC"   # CPU native extensions are needed: not NO_NATIVE_EXT=1
uv pip install -e "$PLUGINS_REPO[manifest_fs,test]" pytest-timeout

# Unit tests. They use /dev/shm when it supports O_DIRECT, which is fine for tests only.
pytest tests/manifest_fs

# e2e on a real root: one server, then two servers reading each other's pools.
MANIFEST_FS_ROOT=<root>/e2e bash .github/e2e/common_scripts/run.sh .github/e2e/manifest_fs

# One bench cell. --l1-align-bytes 4096 is required: the adapter refuses smaller L1 alignment.
# Run the same command in the reference environment and in the candidate environment.
lmcache bench l2 \
  --l2-adapter '{"type":"plugin","module_path":"lmcache_l2_plugins.manifest_fs","class_name":"ManifestFsL2Adapter","adapter_params":{"root":"<root>/ns-001","pool_id":"bench-a","capacity_gb":64}}' \
  --l1-align-bytes 4096 --data-size-kb 4096 --num-keys 32 --in-flight 4 \
  --rounds 20 --warmup-rounds 2 --no-skip-verify \
  --format json --output <results>/A-4m-if4.python.1.json

# Where the time goes.
lmcache bench l2 --l2-adapter '<same JSON>' --l1-align-bytes 4096 --data-size-kb 4096 \
  --flamegraph on --flamegraph-mode on-cpu,off-cpu,gil
```
