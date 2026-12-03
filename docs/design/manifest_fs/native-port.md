# manifest_fs Rust engine

The `manifest_fs` engine (pool, peers, task engine) rewritten in Rust,
`lmcache-manifest-fs-native`, behind the unchanged Python adapter. One
rewrite, one cutover: the Python engine (`pool.py`, `peers.py`,
`format.py`, last at `9cd404b`) was the product and the oracle until the
swap; the swap wires the adapter to Rust and deletes it, after its answers
were frozen in `tests/manifest_fs/golden/`. There is no engine param,
environment variable or fallback. On-disk format 2 is unchanged, so pools
of either version share one root during an upgrade and the last Python
release can reopen Rust's pools (rollback). How the work is done and validated:
[NATIVE_PORT_INSTRUCTIONS.md](../../../NATIVE_PORT_INSTRUCTIONS.md) (the
brief) and [PR_VALIDATION_RULES.md](../../../PR_VALIDATION_RULES.md) (the
local PR gate).

This file holds the contract inventory, the test map, the design and the
results. Dated progress is in `PORT_LOG.md` (a working file, not part of the
change). The format, ordering and fencing it implements are those of
[shared-l2.md](shared-l2.md).

**Problem.** The Python engine's costs that grow with load are software:
per-object checksum passes, the index as Python objects (cyclic GC pauses,
memory per key), rotation under the GIL, a thread per object I/O, per-task
Python overhead, and peer-log parsing in Python. The numbers in
[shared-l2.md](shared-l2.md) suggest these, but they are hypotheses on this
testbed until the phase 1 profiles confirm or refute them (§7).

**Constraints.** Never return wrong bytes (every read validates length,
layout fingerprint and both payload checks); format 2 unchanged, with
`format.py` as its reference; the public surface unchanged except additions;
the swap merged only after every gate passes (§1 lists those still open); a task's
buffers untouched once its completion is visible; pools of both engines on
one root.

**Alternatives.** Tuning the Python engine (GC thresholds, fewer threads)
leaves the GIL on every task and rotation. Native checksums alone (slice 1
by itself) remove one cost but keep the index, rotation and task overhead in
Python. A C extension would differ from LMCache's convention, a PyO3 crate
like `rust/raw_block`. Chosen: the whole engine native behind the Python
shell, so the shell keeps LMCache types and the engine runs without the GIL.

**Validation.** The test map (§3) carries every test of the Python engine
to the Rust engine (kept, ported or retired); its answers on 11 pool states,
a decoder fuzz corpus and 170 layout fingerprints are frozen and checked;
the gates (§1) add differential runs, crash loops, soaks, cross-version
fleets and measurements on the real devices.

## 1. Status

The swap is built and committed on the local branch `manifest-fs-rust-swap`
and not raised: the adapter runs on the Rust engine only (`native.py` imports
it strictly and checks its version), `pool.py`, `peers.py`, `format.py` and
the Rust-specific shell are deleted, and the `manifest_fs` extra pins the
engine wheel. Not built: `tools/pr_gate`, the differential harness, the
Python side of the fault API, and a published engine wheel (CI builds it
from `rust/manifest_fs_native`, §4.8). Several gates below are not met; the
swap PR waits for them and for the user (brief §8).

| Gate | State | Evidence |
|---|---|---|
| F1 test map | the map is complete (§3) and every kept test and every port passes on the Rust engine; not met as V22 states it: the ports were never run on a Python side of one fault API | §3; `pytest tests/manifest_fs`: 301 passed on `/dev/shm`; `test_engine_map.py` |
| F2 differential 10^6 ops | not started; the Python engine's answers are frozen instead (11 golden pool states read offline, as a peer and after recovery; the fuzz corpus; fingerprints), and Rust matches all of them | `test_golden_pools.py`, `test_native_format.py` |
| F3 crash and power loss | crash-point and power-loss tests pass, each crash point shown reached; the 500-kill loop on a real root is not run | `test_crash`, `test_native_crash_seams` |
| F4 blocked I/O | the hung own store, hung peer, hung log write and close-with-stuck-task tests pass through the I/O hook | `test_native_*_seams` |
| F5 soak G | not started | |
| C1–C6 | partly: the plugin wheel is pure Python and builds from its sdist without Rust; the engine wheel installs through the extra in a clean environment; pools written by the Python engine read identically on Rust (golden pools); pools the Rust engine wrote (closed, and killed) read identically on the `9cd404b` Python engine as owner and as peer, and Rust reads what that engine appended (one-host check). The 3-server upgrade and rollback rehearsal is not run | §7 |
| E2E | met on one host: the repo server e2e, and vLLM and SGLang serving through an LMCache MP server with this L2 (cold, L1 control, L1 cleared, restart) | §7 |
| P1–P3 | not started (fio ceilings measured, `results/phase1/fio`) | |
| Q1 clippy, SAFETY | met: `cargo clippy --all-targets -- -D warnings` clean; `clippy::undocumented_unsafe_blocks` denied in `Cargo.toml` | |
| Q2 ASan/TSan | not started | |
| Q3 panics | panics are caught at every thread and FFI boundary and tested by injection through the I/O hook (`("panic", msg)`); a sweep over every boundary is not done | §4.6 |
| Q4 dependencies | met | §5 |
| C7 one engine | met: no Python engine module, no engine field or status key, the extra pins the version the shell checks, a missing or other engine fails at import | `test_one_engine.py` |

## 2. Contract inventory

Every behaviour of the Python `manifest_fs` engine that a caller (LMCache), an
operator, another process sharing `root`, or the files on disk can observe.
The Rust engine must reproduce each item or list it in §6 (Differences).

Conventions:

- Sources: `adapter.py`, `pool.py`, `peers.py`, `format.py`, `__init__.py` are
  under `lmcache_l2_plugins/manifest_fs/`; `base.py` is LMCache
  `lmcache/v1/distributed/l2_adapters/base.py` (`L2AdapterInterface`);
  `design §n (Lx-y)` is `docs/design/manifest_fs/shared-l2.md`; `README` is
  `lmcache_l2_plugins/manifest_fs/README.md`. Line numbers are of the current
  tree.
- Tests (in `tests/manifest_fs/`): `A:` test_manifest_fs_adapter, `P:`
  test_pool, `R:` test_peers, `C:` test_crash, `F:` test_format. "untested"
  means no test in these five modules checks it.
- A fact read from the code that no test pins down says so ("read" and a
  date), with its lines.
- No engine selection exists (K8, K73; `test_one_engine.py`).

### 2.1 Config

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K1 | `ManifestFsL2AdapterConfig` (subclass of `L2AdapterConfigBase`) and `ManifestFsL2Adapter` are exported from `lmcache_l2_plugins.manifest_fs` (`__all__`). LMCache's `plugin` loader finds the config by the `<class_name>Config` convention and calls `from_dict(adapter_params)`. Only `from_dict` validates (`__init__` does not). Unknown keys in `adapter_params` are ignored silently. | `__init__.py:5-10`; adapter.py:147-207; LMCache `plugin_l2_adapter.py` `_create_plugin_adapter`, `_resolve_config_class` | A:test_loader_builds_the_typed_config (loader path); unknown keys untested |
| K2 | `root` (str, required): must be a non-empty `str`, else `ValueError("root must be a non-empty path")`. Existence, absoluteness and filesystem type are not checked here. | adapter.py:184-186 | A:test_invalid_config_is_rejected (missing, `""`) |
| K3 | `pool_id` (str, required): must fullmatch `[A-Za-z0-9][A-Za-z0-9._-]{0,62}` (1 to 63 characters, first one alphanumeric), else `ValueError("pool_id is required: 1-63 characters of [A-Za-z0-9._-], unique in the namespace")`. Uniqueness across servers is not checked (a duplicate is the two-owners case, K121). | adapter.py:69, 187-192 | A:test_invalid_config_is_rejected (missing, `a/b`, `-a`, 64 chars); A:test_config_defaults (`pool.1_a-b` accepted) |
| K4 | `capacity_gb` (float, required): key absent gives `ValueError("capacity_gb is required")`; a value that is not int or float, is a bool, or is <= 0 gives `ValueError("capacity_gb must be a positive number")`. Stored as `float`; the pool capacity is `int(capacity_gb * 2**30)` bytes. | adapter.py:114-120, 193-198, 300 | A:test_invalid_config_is_rejected (missing, 0, `"1"`); A:test_config_defaults (0.5) |
| K5 | `refresh_ms` (int, default 200), `num_workers` (int, default 4), `open_segments` (int, default 16), `io_threads` (int, default 64), all through `_positive(..., int)`: not int/float, a bool, or <= 0 gives `ValueError("<name> must be a positive number")`; a non-integral float gives `ValueError("<name> must be an integer")`; an integral float (e.g. `200.0`) is accepted and converted to `int`. | adapter.py:114-120, 199-202 | A:test_invalid_config_is_rejected (refresh_ms 1.5, -1; num_workers 0, True; open_segments 0); A:test_config_defaults (200, 4); A:test_open_segments_defaults_to_16; io_threads default and validation untested |
| K6 | `miss_refresh_ms` (int, default 20) through `_nonnegative`: must be an `int` (not bool, and not a float even if integral) >= 0, else `ValueError("miss_refresh_ms must be a non-negative integer")`. 0 turns the miss-triggered refresh off (K31). Note the asymmetry with K5: `20.0` is refused here, accepted for `refresh_ms`. | adapter.py:130-134, 203 | untested |
| K7 | `sync_log` (bool, default true) and `load_priority` (bool, default true): must be exactly a `bool`, else `ValueError("<name> must be true or false")`. | adapter.py:123-127, 204-205 | untested (validation and defaults); behaviour: K95, K129 |
| K8 | No `engine` field and no engine choice of any kind: an `engine` key in `adapter_params` selects nothing (unknown keys are ignored), and no JSON `module_path`/`class_name` builds the Rust engine (R4, C1, C7). | adapter.py `__new__`; adapter_native.py `__init__` | test_one_engine (all four tests) |
| K9 | `help()` returns a text that starts `manifest_fs L2 adapter config fields:` and has one `- <field> (<type>): ...` line for root, pool_id, capacity_gb, refresh_ms, num_workers, open_segments, io_threads, load_priority, sync_log, miss_refresh_ms, engine, ending with `Set shared: true on the outer plugin entry when several servers mount the same root.` It states the largest object as `capacity / (open_segments + 2) / 2`. | adapter.py:209-244 | A:test_help_names_every_field (checks only root, pool_id, capacity_gb, refresh_ms, num_workers) |
| K10 | Fields of the outer `type: plugin` entry are LMCache's: `shared: true` reaches the adapter only through `set_backend_identity(name, shared=True)` (K46, K47); no `eviction` block is needed (the adapter declares capacity 0, K45). Doc drift: the README field table omits `engine`, and README "How it works" says objects go to "one of `num_workers` open segment files" (it is `open_segments`). | README:43-76, 100-102; design §2 (L54-64) | A:test_memory_tags_follow_shared |

### 2.2 Constructor

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K11 | `ManifestFsL2Adapter(config, l1_memory_desc=None, **_kwargs)`; extra keyword arguments are ignored. First step: if `l1_memory_desc` is given and `align_bytes < 4096`, `ValueError("manifest_fs uses O_DIRECT and needs l1 align_bytes >= 4096, got <n>")`, before anything is opened. | adapter.py:269-295 | A:test_small_l1_alignment_is_refused_with_o_direct |
| K12 | Construction order: (1) `OwnerPool(root, pool_id, capacity_bytes, streams=open_segments, write_threads=io_threads, sync_log, load_priority)` opens and recovers the pool (K97-K103); (2) `PeerSet(root, pool_id, refresh_ms/1000, max_reads=io_threads, nudge_s=miss_refresh_ms/1000, gate=pool.gate)` starts the refresh loop thread; (3) three event notifiers (store, lookup, load) from `create_event_notifier()` (eventfd on Linux, else a pipe); (4) `L2AdapterInterface.__init__(max_capacity_bytes=0)`; (5) the task and read executors (K18); (6) INFO `Created manifest_fs L2 adapter: root=%s pool_id=%s capacity=%d bytes`. Nothing is reported to listeners or usage accounting here (recovered objects wait for K47). | adapter.py:296-378 | A:test_recovered_usage_is_counted_once_with_identity (usage 0 after construction) |
| K13 | A failure in steps (1)-(3) unwinds what was opened, newest first: the notifiers created so far are closed, `PeerSet.close()` (refresh threads end), `OwnerPool.close()` (lock and in-process ownership released); the original exception propagates. The same pool id opens again at once. | adapter.py:296-321 | A:test_a_failed_constructor_releases_what_it_opened |
| K14 | OwnerPool errors, propagated unchanged by the adapter: `ValueError("capacity_bytes is too small for <streams> streams")` when `capacity // (open_segments + 2)` rounded down to 4096 is below 16384 (before any file is touched); `PoolBusyError("<dir> is owned in this process")` (same real path already owned in this process); `PoolBusyError("<dir> is owned by a live server")` (`lockf` EAGAIN or EACCES); `MountRefusedError("<dir> has no O_DIRECT")` (EINVAL opening `super` with O_DIRECT, or from the O_DIRECT probe); `MountRefusedError("this platform has no O_DIRECT")` (`os.O_DIRECT` missing); `PoolCorruptError` for a super of another format version (message of K85) or a malformed log (`"<log name>: <ValueError text>"`); any other `OSError` (e.g. `OSError(EIO, "O_DIRECT probe read back wrong bytes")`, `FileNotFoundError` from `makedirs` after 3 tries, ENOSPC writing the first log). The three named errors subclass `RuntimeError` and are defined in `format.py`. The explicit version check at pool.py:747-751 is unreachable in practice, as `Super.decode` already raises (format.py:243-247). | pool.py:377-381, 427-455, 730-751, 802-816; format.py:75-84, 243-247, 438-445 | P:test_capacity_too_small_for_the_streams_is_refused; P:test_a_second_owner_in_this_process_is_busy_until_close; P:test_a_live_owner_refuses_a_second_one; P:test_o_direct_einval_is_refused; P:test_a_super_open_without_o_direct_is_refused; P:test_a_platform_without_o_direct_is_refused; P:test_unknown_format_version_refuses_to_start; P:test_a_malformed_log_refuses_to_start |
| K15 | Any exception after in-process ownership was taken (opening `lock` or `super`, or anything in the start) closes the log, super and lock fds (lock last) and releases the in-process ownership before it propagates, so a retry in the same process is not `PoolBusyError`. | pool.py:430-455, 1244-1256 | P:test_a_transient_super_open_error_does_not_leave_the_pool_owned; P:test_o_direct_einval_is_refused; P:test_a_live_owner_refuses_a_second_one |
| K16 | A `lockf` failure other than EAGAIN or EACCES (ENOSYS, EOPNOTSUPP, ENOLCK, ...) is only WARNING `manifest_fs: no fcntl lock on %s (%s)`; the start goes on (the lock is for liveness only). | pool.py:731-737 | P:test_mount_without_fcntl_locks_still_starts |
| K17 | What a start creates or touches: `<root>/pools/<pool_id>/` (`makedirs`; on FileNotFoundError it lists `<root>` and retries, 3 tries in all); `lock` (O_RDWR, O_CREAT, mode 0644, no O_DIRECT); `super` (O_RDWR, O_CREAT, O_DIRECT, 0644); the O_DIRECT probe block at offset 8192 of `super`; a new compacted log `log.<E>.<nonce>.0` and a `super` copy naming it (K102); leftover removal (K101). | pool.py:279-293, 427-452, 730-800; format.py:433-445 | P:test_a_start_survives_another_client_creating_the_pools_dir; P:test_start_writes_a_compacted_log_and_removes_what_it_does_not_name |
| K18 | Threads (names are observable; tests find the refresh loop by name): executors `lmcache-manifest-fs` (store tasks, num_workers), `lmcache-manifest-fs-own-load` (num_workers), `lmcache-manifest-fs-peer` (peer-load tasks, io_threads), `lmcache-manifest-fs-read` (io_threads), `lmcache-manifest-fs-peer-read` (io_threads), `lmcache-manifest-fs-write` (pool writers, io_threads); daemon threads `manifest-fs-refresh` (one loop), `manifest-fs-discover`, `manifest-fs-refresh-<peer pool_id>` (one per peer, created on first kick), `lmcache-manifest-fs-rotate` (background rotation). Executor threads start lazily on submit. | adapter.py:341-367; pool.py:414-417, 1160-1165; peers.py:171-175, 225-228, 268-273 | A:test_a_failed_constructor_releases_what_it_opened; A:test_close_runs_every_step_even_if_one_raises; A:test_open_segments_sets_the_pool_streams_apart_from_the_workers |

### 2.3 Interface methods

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K19 | Task ids come from one counter shared by store, lookup and load: consecutive ints from 0, allocated under the adapter lock. After close every `submit_*` raises `RuntimeError("manifest_fs adapter is closed")`. A submit that races a concurrent close can instead raise the executor's `RuntimeError("cannot schedule new futures after shutdown")` (its id is then consumed). | adapter.py:625-641 | A:test_close_raises_again_until_the_stuck_store_returns (submit after close); id sequence and the race untested |
| K20 | `submit_store_task(keys, objects)` returns a task id; the task runs on the store executor. Per key: storage key `encode_storage_key(key)`, key hash BLAKE2b-128 of it (K92), payload `memoryview(obj.byte_array).cast("B")`, layout fingerprint of `obj.metadata` (K93). | adapter.py:400-408, 657-669 | A:test_mixed_chunk_sizes_roundtrip |
| K21 | Store result `L2StoreResult(ok, nbytes)`. `ok` is true iff every key was already in the own index (skipped, counts as stored, 0 bytes) or was newly published. `nbytes` is the sum of the unpadded payload lengths of newly published objects; a failed result encodes -1 (`bytes_transferred()` 0) even when a prefix was published. Any exception in the task (key/object list lengths differ, K22 checks) gives `L2StoreResult(False, 0)` and logs `manifest_fs store task %d failed` with traceback; a stored or dropped report that raises does not fail it (K56). | adapter.py:657-677; pool.py:466-543; LMCache internal_api.py:211-236 | A:test_mixed_chunk_sizes_roundtrip (re-store ok); A:test_oversized_object_fails_the_task; P:test_existing_keys_are_skipped; `nbytes` value untested |
| K22 | Checks before anything is placed or written, any one failing the whole batch: a zero-length object, `ValueError("empty object")`; an object above `max_object_bytes` (K125), `ValueError("object of %d bytes exceeds max_object_bytes %d")`; a storage key above 3987 UTF-8 bytes, `ValueError("storage key longer than %d bytes")`. Neither sets `log_error`. | pool.py:489-499 | P:test_oversized_object_fails_the_whole_batch; P:test_overlong_key_fails_the_batch_without_fencing; P:test_an_empty_object_is_refused_before_anything_is_written; A:test_oversized_object_fails_the_task |
| K23 | While `log_error` is set, a store first tries a new log (rate-limited, K109); if that fails, or the pool is closed, it returns `([], False)` before writing data or dropping a segment. A closed or superseded (K103) pool returns `([], False)` from placement. | pool.py:500-514 | P:test_a_store_fails_fast_while_no_log_can_be_started; P:test_a_store_that_outlives_close_writes_nothing |
| K24 | Concurrent stores of one key: the first to place it publishes it; a concurrent store leaves it out and returns ok=False, so no store is acknowledged before its object is published (if the first store's write fails, neither acknowledges it). One PUT results. | pool.py:519-522; design §8 (L423-425) | P:test_concurrent_stores_of_one_key_publish_it_once; P:test_a_key_whose_first_store_fails_is_acknowledged_by_nobody |
| K25 | A store that needs a new segment beyond capacity evicts (K27) and places again; if nothing can drop, the items not yet placed fail (ok=False) while the ones placed are written and published (a prefix). The next store drops more and succeeds. | pool.py:510-541 | P:test_a_batch_larger_than_the_free_space_stores_a_prefix; P:test_stores_into_a_full_pool_always_make_room |
| K26 | The objects of one batch (more than one) are written in parallel on the writer executor, through the LoadFirst gate (K129), and published by one group commit only after every write returned. A write that raised or never ran is not published; a write `OSError` seals its segment (K107) and fails the task while the other objects publish. Group commit: batches waiting for the log go into one append and one sync. | pool.py:574-619, 913-953 | P:test_the_objects_of_one_batch_are_written_at_once; P:test_data_write_failure_fails_only_its_batch_in_a_group; P:test_concurrent_stores_share_one_append; P:test_failed_write_seals_its_segment |
| K27 | Eviction (a side effect of stores): a placement that would take the sum of segment sizes above `capacity_bytes` drops the oldest segment (pool segment order: creation order while running, first-PUT order after a replay) that is neither open for appends nor has a store between placement and publish; one drop at a time; a placer that sees another's drop since its failed placement places again instead of dropping. Reads and hits do not change the order (FIFO by segment). A store whose keys are all indexed drops nothing. | pool.py:847-869, 1224-1242; design §7 (L325-361) | P:test_the_oldest_segment_drops_first_whatever_was_read; P:test_a_segment_with_a_store_in_flight_is_never_dropped; P:test_two_stores_that_need_one_new_segment_drop_one; P:test_a_store_of_indexed_keys_only_drops_nothing; P:test_used_bytes_never_exceed_the_capacity |
| K28 | A drop: the segment's keys leave the index, `dropped_segments` += 1, a DROP record is committed (always fdatasync'd), the owner's fd on it is closed, the file is unlinked only if the DROP was published and the owner is not superseded (else a restart reclaims it), then the dropped keys are reported deleted with their alloc sizes. | pool.py:1258-1283 | A:test_dropped_segments_are_reported_and_usage_follows_the_pool; P:test_sync_log_off_still_syncs_a_drop_before_its_segment_goes; P:test_a_drop_that_outlives_close_leaves_its_segment; P:test_a_drop_whose_owner_turns_out_superseded_leaves_its_segment; C:test_crash_after_a_drop_record_finishes_the_drop_at_start |
| K29 | `pop_completed_store_tasks()` returns and clears every completed store result (`dict[task id, L2StoreResult]`). A queued task cancelled by close never appears (K57). | adapter.py:410-414 | A: every store via the `store()` helper |
| K30 | `submit_lookup_and_lock_task(keys, group_layout_descs)` runs in the caller's thread, memory only: bit i is set if key i is in the own index, else if any indexed peer table lists it (a hint, not validated). `group_layout_descs` is ignored. Nothing is locked; a key can drop before its load. The result is visible and the lookup fd signalled before the call returns. An exception logs `manifest_fs lookup task %d failed` and the partial bitmap is delivered. | adapter.py:420-432, 679-695; peers.py:177-183 | A:test_mixed_chunk_sizes_roundtrip; A:test_delete_notifies_each_deleted_key_once; A:test_hung_peer_loads_leave_own_stores_and_loads_running (peer hint) |
| K31 | A lookup with any miss calls `PeerSet.nudge()`, which only sets an event: the refresh loop then kicks each idle, non-failed peer whose last refresh started at least `miss_refresh_ms` ago, at most one such pass per `miss_refresh_ms`. The lookup itself stays a miss. `miss_refresh_ms` 0 disables it. | adapter.py:690-691; peers.py:244-260, 326-338 | R:test_a_lookup_miss_refreshes_peers_before_the_next_tick; R:test_a_miss_storm_refreshes_each_peer_once_per_interval (PeerSet level); adapter wiring untested |
| K32 | `query_lookup_and_lock_result(task_id)` pops: returns the bitmap once, then `None`; `None` for an unknown id. | adapter.py:434-437 | A: `lookup()` helper; second query untested |
| K33 | `submit_unlock(keys)` does nothing and returns `None` (no locks exist), also after close. | adapter.py:439-440 | A:test_delete_notifies_each_deleted_key_once; A:test_mixed_chunk_sizes_roundtrip |
| K34 | `submit_load_task(keys, objects)`: in the caller's thread, if every key is in the own index the task is own-only and runs on the own-load executor; else it runs on the peer-load executor. Own loads never queue behind store tasks or peer loads. | adapter.py:446-458 | A:test_an_own_load_does_not_wait_for_a_store_task; A:test_hung_peer_loads_leave_own_stores_and_loads_running |
| K35 | Per key, at run time: a key in the own index is read from the own pool only (no fallback to a peer on a miss); in an own-only task a key no longer indexed misses as `absent` without touching any peer file; otherwise peers that list it are tried in discovery order until one validates. | adapter.py:707-724; peers.py:185-213 | A:test_own_only_load_of_a_key_deleted_before_it_runs_misses; R:test_a_peer_read_that_fails_falls_back_to_another |
| K36 | A read is accepted only if the destination length equals the entry's length (else `length`), the destination fingerprint equals the entry's (else `fmt`), `preadv` returned exactly `alloc` bytes (else `short`; `OSError` EINVAL gives `einval`, any other `OSError` `errno`) and CRC32 and XXH3-128 over M and the payload equal the entry's (else `crc`). Bytes outside the destination are never written; after a miss the destination may hold partial or foreign bytes. | pool.py:159-210 | P:test_load_requires_exact_length_and_fingerprint; A:test_wrong_layout_or_larger_buffer_is_a_miss; P:test_load_never_writes_past_the_object; P:test_truncated_object_is_a_short_read; P:test_corruption_is_a_miss_and_self_heals; `einval` untested |
| K37 | Miss counting: each missed key of a load adds 1 to `misses[reason]`. Reasons: `absent` (own-only key gone, or no peer lists it), `busy` (K117, or the PeerSet is closing), `errno` (own or peer segment cannot be opened, e.g. dropped, or a read `OSError` other than EINVAL), `einval`, `length`, `fmt`, `short`, `crc`, `error` (in a task of several keys, a per-key read that raised or never ran; ERROR `manifest_fs: a load read did not complete: %r`). For a peer key the reason is that of the last peer that listed it. Lookups count nothing. A task-level exception (lists of different lengths, or the only key's read raising) counts nothing, logs `manifest_fs load task %d failed`, and delivers an all-zero bitmap (or the bits set so far). | adapter.py:653-655, 697-749; pool.py:627-635; peers.py:185-213 | A:test_wrong_layout_or_larger_buffer_is_a_miss (`{"length": 1, "fmt": 2, "absent": 1}`); A:test_corrupt_own_object_is_a_miss_and_is_deleted (`{"crc": 1}`); A:test_own_only_load_of_a_key_deleted_before_it_runs_misses (`{"absent": 1}`); R:test_blocked_peer_reads_are_capped (`busy`); `error`, `einval`, reason precedence untested |
| K38 | The keys of a task of more than one key are read in parallel, one call per key, on `lmcache-manifest-fs-read` (own-only tasks) or `lmcache-manifest-fs-peer-read`; the task completes only after every call ended (`run_all`). A one-key task reads inline on its task thread. | adapter.py:726-740; pool.py:213-267 | A:test_mixed_chunk_sizes_roundtrip; P:test_run_all_returns_only_after_every_call_ended; P:test_run_all_returns_when_queued_calls_are_cancelled; P:test_run_all_waits_for_running_calls_before_an_interrupt; P:test_run_all_does_not_run_a_call_whose_submit_failed |
| K39 | Self-heal: an own key that misses with `short` or `crc` is discarded if its index entry is still the one read (a DEL of that entry is committed) and is reported deleted with its alloc size; a newer entry of the key is left alone. Other reasons delete nothing; peer entries are never deleted. | adapter.py:714-719; pool.py:637-649 | A:test_corrupt_own_object_is_a_miss_and_is_deleted; P:test_discard_removes_only_the_current_entry; C:test_put_whose_data_never_landed_is_dropped_on_first_load |
| K40 | After a load, the keys loaded from the own pool (only those) are reported accessed (`on_l2_keys_accessed` and `L2_KEYS_ACCESSED`); peer hits are not. A raising access listener is caught (`manifest_fs: access listener failed`) and the result is still delivered. | adapter.py:705, 741-754 | A:test_a_raising_access_listener_does_not_lose_the_load_result; own-only filter untested |
| K41 | `query_load_result(task_id)` pops: the bitmap once, then `None`; `None` while the task runs. | adapter.py:460-463 | A: `load()` helper; second query untested |
| K42 | `delete(keys)` runs in the caller's thread: own keys leave the index (input keys collapse by key hash; keys not in the own index, including peers' keys, are ignored), one group commit of a DEL per removed entry (the caller waits for the log lock and, with `sync_log`, the fdatasync), then the removed keys are reported deleted with their alloc sizes. A failed DEL append is only logged (K113). Space returns when the segment drops; loads in flight still validate. After close it still updates the in-memory index and reports, but writes nothing (`_commit_locked` skips a closed pool, pool.py:924-936; read 2026-12-03). | adapter.py:501-508; pool.py:651-668 | A:test_delete_notifies_each_deleted_key_once; P:test_delete_returns_indexed_keys_and_is_replayed; P:test_failed_del_append_still_deletes; P:test_deleted_space_returns_only_when_its_segment_drops |
| K43 | `list_l2_keys(model_name=None, page_size=500, cursor=None)` lists own live objects only, sorted by (segment epoch, segment number, segment nonce, offset); entry `KeyEntry(key=decoded_key.to_encoded_object_key(), size_bytes=alloc)` (padded size); `model_name` filters on the decoded key's `model_name`. A key stored, deleted and stored again is listed once. Memory only. | adapter.py:109-111, 510-549; pool.py:670-679 | A:test_list_l2_keys_pages_in_store_order; A:test_a_key_stored_again_after_a_delete_is_listed_once; P:test_a_key_stored_twice_into_one_segment_is_listed_once |
| K44 | Paging: `next_page_token` is `"<epoch>.<n>.<nonce>.<offset>"` (decimal ints) of the page's last entry, set only if at least one more matching entry exists (no empty trailing page; the last page has `None`). The next call returns entries strictly after that tuple. `page_size <= 0` gives `ValueError("page_size must be positive (got %d)")`; a cursor with a part that is not an int gives `ValueError("malformed cursor %r")`. Any number of int parts is accepted and compared as a tuple (e.g. `"3"` skips epochs below 3), and `""` means from the start. Each call sorts a fresh snapshot of the live set. | adapter.py:526-549 | A:test_list_l2_keys_pages_in_store_order (token regex `\d+\.\d+\.\d+\.\d+`, `"bogus"`, `page_size=0`); short or empty cursors untested |
| K45 | `get_usage()` is the base class's: `total_bytes_used` = alloc sizes reported stored minus reported deleted (equal to the sum of K43 sizes once identity is set), `total_capacity_bytes` 0, `usage_fraction` -1.0, per-`cache_salt` buckets; `supports_global_eviction` is False. Recovered objects count only from K47. | adapter.py:324; base.py:537-555, 597-622 | A:test_loader_builds_the_typed_config; A:test_dropped_segments_are_reported_and_usage_follows_the_pool; A:test_delete_notifies_each_deleted_key_once; A:test_recovered_usage_is_counted_once_with_identity |
| K46 | `get_memory_tags()` is `(STORAGE, LOCAL)` until `set_backend_identity(..., shared=True)` makes it `(STORAGE, REMOTE)`; every call of `set_backend_identity` resets the tags, repeats included. | adapter.py:334, 469-482 | A:test_memory_tags_follow_shared |
| K47 | `set_backend_identity(name, shared=False)`: an empty name raises the base `ValueError("backend name must be non-empty")`; it records name and shared, sets the tags, and on its first call only announces every recovered live object (oldest segment first) through `_notify_keys_stored`: usage accounting, listeners, and an `L2_KEYS_STORED` event carrying `backend` and `shared`. | adapter.py:473-488; base.py:388-406, 416-459 | A:test_recovered_usage_is_counted_once_with_identity |
| K48 | `register_listener(listener)` adds it and at once replays the current live own objects to that listener only (`on_l2_keys_stored(keys, sizes)`, oldest segment first; no accounting, no event). A listener registered before the first `set_backend_identity` gets the recovered keys twice (replay, then announcement) (read from adapter.py 2026-12-03; LMCache sets the identity first). | adapter.py:490-495 | A:test_recovered_usage_is_counted_once_with_identity (registered after identity); double replay untested |
| K49 | `submit_touch(keys)` is the base class's: `on_l2_keys_accessed` and `L2_KEYS_ACCESSED`; eviction ignores it (FIFO). | base.py:408-414 | untested |
| K50 | `get_store_event_fd()`, `get_lookup_and_lock_event_fd()`, `get_load_event_fd()` return the fds of three distinct notifiers; each is signalled once per completed task of its kind (not after close) and closed by `close()`. | adapter.py:316-320, 384-394, 675-677, 693-695, 755-758 | A: `wait_fd()` in every data-path test; A:test_close_runs_every_step_even_if_one_raises (closed); distinctness untested |

### 2.4 Notification order

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K51 | Store, all before the task completes (a report may run on the thread of another operation, K52): drops that its own placement caused are reported deleted first (K28); after the publish, the new keys are reported stored (accounting, then listeners, then `L2_KEYS_STORED`) with alloc sizes; then, under the adapter lock in one step, the result is inserted and the store fd signalled, so a poller woken by the fd always finds the result. | adapter.py:670-677; pool.py:523-541 | P:test_a_drop_is_never_reported_before_its_stores (pool level); order against the fd untested |
| K52 | Index changes are reported in the order they happen. Each one is queued under the index lock as it is made (a store's keys when its commit indexes them, a delete's or a self-heal's and a drop's when their keys leave the index) and the queue is reported in that order: stores through `on_stored`, deletes and self-heals through `on_deleted`, drops through `on_dropped`. So a drop is never reported before the stores into its segment (a store reports before it releases its segments, which cannot drop until then), and a delete or self-heal of a key is never reported before the store it undoes: listeners end with the key gone and usage follows the index. One reporter at a time (a reentrant lock) reports everything queued so far, so an operation's own changes are reported before it returns, possibly on the thread of another operation. A callback must not store, nor wait on a thread that stores. At `9cd404b` deletes and self-heals were not ordered with a store of the same key between its publish and its report (difference 12). | pool.rs `report`, `commit`, `delete`, `discard`, `drop_segment`; adapter.py:384-392; design §7 (L342-346) | P:test_a_drop_is_never_reported_before_its_stores; P:test_a_delete_is_never_reported_before_the_store_it_undoes; A:test_a_delete_during_a_store_is_reported_after_it |
| K53 | Load: a self-heal deletion is reported through `on_deleted` (K52) during the reads, before its `discard` returns; then the accessed report (K40); then the result is inserted and the load fd signalled under the adapter lock. Every read of the task has returned before the result is visible. The load listener reports accessed keys only: its `deleted` callback of `9cd404b` is gone (difference 12). | engine.rs `load_one`, `run_load`; pool.rs `discard`; adapter.py:159-168 | A:test_corrupt_own_object_is_a_miss_and_is_deleted; A:test_a_raising_access_listener_does_not_lose_the_load_result; P:test_a_delete_is_never_reported_before_the_store_it_undoes (self-heal after its store) |
| K54 | Lookup: the nudge, then the result and the lookup fd signal, all before `submit_lookup_and_lock_task` returns. | adapter.py:430-432, 679-695 | A: `lookup()` helper |
| K55 | `delete()`: index removal, DEL committed, deleted report, all before it returns. Drop: index removal, DROP committed, fd closed, unlink, deleted report. Keys leave the index (lookups miss) before their record is written. | adapter.py:501-508; pool.py:651-668, 1258-1283 | A:test_delete_notifies_each_deleted_key_once |
| K56 | Listener errors: a stored, deleted or dropped report that raises is logged (ERROR `manifest_fs: reporting <kind> keys failed`, kind `stored`, `deleted` or `dropped`) and fails no operation: the store, delete or load keeps its result, and later changes are still reported, in order (the reporter may be running for another thread's operation). The accessed report is guarded as before (K40). The announcement of `set_backend_identity` (K47) is not guarded: a listener that raises there propagates to its caller (read from pybind.rs `announce` and adapter.py:545-555 on 2026-12-03). Accounting is updated before listeners run in all cases. At `9cd404b` a raising stored or dropped listener failed the store task after its objects were published, and a raising deleted listener during self-heal failed the load task or that key (difference 12). | pool.rs `report`; pybind.rs `announce`; adapter.py:384-392, 545-555; base.py:423-424, 500-521 | P:test_a_failing_callback_fails_no_operation_and_loses_no_report (a raising stored callback, pool level); raising deleted and dropped callbacks, and the adapter level, untested |
| K57 | After close, a task that completes still records its result but signals no fd; a task cancelled in the queue by close records no result at all. | adapter.py:595-597, 675-677, 694-695, 757-758 | untested |
| K58 | Events carry the `backend` and `shared` of `set_backend_identity`; anything reported before it carries backend `""`. | base.py:137-140, 445-531 | A:test_recovered_usage_is_counted_once_with_identity (backend `"plugin"`, shared True) |

### 2.5 Status keys

`report_status()` returns, in this key order:

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K59 | `is_healthy` (bool) = `log_error is None and not closed`. Failed or blocked peers, misses and `sealed` do not affect it. An owner found superseded by a background rotation's switch keeps `log_error` None, so it stays healthy while every store fails (read from pool.py:513, 1116-1121, 1191-1196 on 2026-12-03); a superseded state found by a synchronous rotation sets `log_error`. | adapter.py:561; pool.py:1116-1121, 1175-1199, 964-981 | A:test_loader_builds_the_typed_config; A:test_log_error_reports_unhealthy_until_a_new_log_works; superseded case untested |
| K60 | `type` = `"manifest_fs"`. | adapter.py:562 | A:test_loader_builds_the_typed_config |
| K61 | `log_error` (str or None): None while the log is writable; else `"append failed: <OSError>"`, `"rotation failed: <OSError>"` or `"super write failed; the current log is unknown"`; cleared when a new log is named. | pool.py:391, 943, 979, 1129, 1144 | A:test_log_error_reports_unhealthy_until_a_new_log_works; P:test_stores_fail_until_a_rotation_works; P:test_a_super_write_that_landed_but_failed_loses_no_acknowledged_put |
| K62 | `objects` (int): own index size. | pool.py:686 | A:test_dropped_segments_are_reported_and_usage_follows_the_pool |
| K63 | `segments` (int): segments in the pool's list (open ones and ones whose keys were all deleted included, until dropped or removed). | pool.py:687 | P:test_oversized_object_fails_the_whole_batch; C:test_crash_at_each_ordering_step (`_named_files_only`) |
| K64 | `used_bytes` (int): sum of segment sizes: an open segment counts its full planned size, a sealed one max(bytes placed, 4096), a replayed one its file size; deleted objects count until their segment drops; never above `capacity_bytes`. | pool.py:688, 833-835, 855-864, 871-878 | A:test_dropped_segments_are_reported_and_usage_follows_the_pool; P:test_used_bytes_never_exceed_the_capacity; P:test_deleted_space_returns_only_when_its_segment_drops; P:test_failed_writes_count_only_what_they_placed |
| K65 | `dropped_segments` (int): drops since this start, counted also when the DROP record could not be published. | pool.py:426, 1269 | A:test_dropped_segments_are_reported_and_usage_follows_the_pool; P:test_the_oldest_segment_drops_first_whatever_was_read; unpublished-DROP count untested |
| K66 | `sealed` (int): open segments sealed after a failed write since this start. | pool.py:426, 871-878 | P:test_failed_write_seals_its_segment; P:test_failed_writes_count_only_what_they_placed |
| K67 | `peers` (int): indexed peer pools (at most 32). | peers.py:291 | R:test_new_pool_dirs_are_discovered_every_discover_ticks; R:test_the_first_32_pools_by_name_are_indexed_and_the_rest_counted |
| K68 | `peer_entries` (int): entries over all peer tables. | peers.py:292 | R:test_peer_reads_validated_bytes_and_sees_deletes; R:test_a_peer_of_another_format_fails_once |
| K69 | `peers_failed` (list of str, sorted): pool ids of peers failed closed (K116). | peers.py:293 | R:test_malformed_log_fails_only_that_peer_until_a_newer_super; R:test_unknown_format_version_fails_the_peer; R:test_a_peer_of_another_format_fails_once |
| K70 | `peers_not_indexed` (int): pool directories found beyond `MAX_PEERS`. | peers.py:289, 294 | R:test_the_first_32_pools_by_name_are_indexed_and_the_rest_counted |
| K71 | `peers_refreshing` (int): peers with a refresh in progress; one that stays counted is blocked in a syscall. | peers.py:295-296 | R:test_blocked_peer_does_not_stall_the_others; R:test_blocked_first_open_does_not_stall_the_others; R:test_a_refresh_thread_that_cannot_start_leaves_the_peer_idle |
| K72 | `misses` (dict of str to int): a copy of the load-miss counters (K37); only reasons seen appear; `{}` at start; never reset. | adapter.py:340, 557-564 | A:test_loader_builds_the_typed_config; A:test_wrong_layout_or_larger_buffer_is_a_miss |
| K73 | No `engine` status key: `report_status()` has the Python engine's keys only (R3, C5). | adapter.py `report_status` | O:test_an_engine_field_in_the_config_does_not_select_an_engine |
| K74 | `report_status()` works after close (is_healthy False, the other metrics still reported) and never does I/O. | adapter.py:555-566; pool.py:681-690; peers.py:285-297 | A:test_loader_builds_the_typed_config |

### 2.6 Close semantics

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K75 | First `close()`: mark closed (new submits raise, K19); shut down the store, own-load and peer-load executors with `cancel_futures=True` (queued tasks are dropped: no result, no signal, their buffers never touched); shut down the two read executors without cancelling (reads a running task queued still run); wait at most `CLOSE_WAIT_S` (30.0 s, module attribute) for the tasks still running. | adapter.py:71-72, 590-604 | A:test_close_returns_while_a_store_hangs; A:test_close_returns_while_a_peer_load_hangs |
| K76 | Then cleanup steps, each run even if an earlier one raised (ExitStack; on the Rust engine also if the wait raised, difference 7). Registered as load fd, lookup fd, store fd, pool, peers, they run in reverse: `PeerSet.close`, `OwnerPool.close`, store fd, lookup fd, load fd. If any raises, the last exception raised propagates (earlier ones chained) and this call skips the stuck-task check. | adapter.py:605-614 | A:test_close_runs_every_step_even_if_one_raises (each step ran; order untested) |
| K77 | If a task is still running after the wait: `RuntimeError("manifest_fs: %d tasks still in the filesystem at close")`. Such a task may still read or write its L1 buffers, so the caller must not free them (LMCache then keeps L1); its thread can delay process exit. | adapter.py:584-589, 615-619 | A:test_close_returns_while_a_store_hangs; A:test_close_returns_while_a_peer_load_hangs |
| K78 | Concurrent and repeated calls are serialized; only the first cleans up. A later call raises the same `RuntimeError` while a task the first call left running still runs, and returns once all are done. If the first call's cleanup raised, a retry does not redo it. | adapter.py:577-594, 615-619 | A:test_close_raises_again_until_the_stuck_store_returns |
| K79 | Buffers: a task's result becomes visible only after every write or read of its keys returned; the engine never touches a task's L1 buffers after that. A store that outlives close publishes nothing (no PUT, no DROP, ok False) and keeps its segment's fd open until its write returns, so the fd number is not reused under it. | adapter.py:726-740; pool.py:597-619, 699-704, 929-936, 1233-1234 | A:test_close_returns_while_a_store_hangs; P:test_a_store_that_outlives_close_writes_nothing; P:test_a_store_that_outlives_close_drops_nothing |
| K80 | `OwnerPool.close()` (idempotent): fails writes waiting for a gate slot with `OSError(ESHUTDOWN, "manifest_fs pool closed")`; closes segment fds no writer uses (errors logged); joins the background rotation thread at most `CLOSE_LOG_WAIT_S` (5.0 s; that thread later removes its unnamed log); takes the log lock within 5.0 s and releases ownership (closes log, super, then lock fd; drops the in-process guard), else WARNING `manifest_fs: a log write is stuck; the pool stays owned`, and the stuck commit releases ownership when it returns (until then a new owner in this process gets `PoolBusyError`). No clean-close mark is written: the next start is a crash recovery. | pool.py:105-109, 692-724, 913-922, 1200-1202, 1244-1256 | P:test_close_does_not_wait_for_a_hung_log_write; P:test_close_during_a_background_rotation_removes_its_log; P:test_close_while_a_background_rotation_starts; P:test_closing_the_gate_fails_writes_waiting_for_a_slot; P:test_a_segment_fd_that_fails_to_close_still_releases_the_pool; P:test_an_error_closing_the_log_still_releases_the_pool; P:test_a_stuck_commit_that_fails_after_close_still_releases_the_pool; P:test_a_second_owner_in_this_process_is_busy_until_close |
| K81 | `PeerSet.close()`: stops and joins the refresh loop (a tick in progress takes up to about 2 x refresh_ms), wakes reads waiting for a slot (they miss `busy`), closes idle peers' fds and joins their threads, leaves a blocked refresh thread to close its fds when its syscall returns, joins discovery at most refresh_ms. Adapter close is bounded by about `CLOSE_WAIT_S` + 3 x refresh_ms + 2 x `CLOSE_LOG_WAIT_S`, but not for a hang that starts during close (`os.close` on FUSE, a peer thread that looked idle). | adapter.py:571-576; peers.py:299-320 | R:test_blocked_peer_does_not_stall_the_others; R:test_blocked_pool_listing_does_not_stall_the_peers; R:test_blocked_first_open_does_not_stall_the_others |

### 2.7 On-disk format (format 2)

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K82 | Layout: `<root>/pools/<pool_id>/` holds `lock`, `super`, `seg.<e>.<nonce>.<n>`, `log.<e>.<nonce>.<n>`; `<e>` decimal epoch, `<nonce>` 16 lowercase hex digits, `<n>` decimal. Names match `seg\.(\d+)\.([0-9a-f]{16})\.(\d+)` and `log\.(\d+)\.([0-9a-f]{16})\.(\d+)`; other names in the directory are never touched. A pool is its directory. Files are created with mode 0644. | format.py:5-13, 69-72, 149-156, 433-435; design §3 (L66-96) | F:test_file_names_roundtrip_through_their_patterns; P:test_file_names_are_never_reused_across_restarts |
| K83 | Constants: `BLOCK` 4096, `FORMAT_VERSION` 2, `SUPER_MAGIC` `b"DFSPSUP3"` (kept across formats, so another format's super is refused, not taken for absent), `LOG_MAGIC` `b"DFSL"`, record types PUT 1, DROP 2, DEL 3. All integers little-endian, no struct padding. | format.py:42-51 | F:test_a_super_of_another_format_is_refused_not_ignored |
| K84 | Sealed block: body zero-padded to 4092 bytes, then the CRC32 (IEEE, zlib-compatible; ISA-L or zlib give the same values) of those 4092 bytes as u32. A block whose CRC fails (torn, zero, unwritten) is invalid. | format.py:53-54, 87-89, 131-146 | F:test_crc_matches_zlib_including_seeds; F:test_log_blocks_roundtrip_and_stop_at_first_invalid_block |
| K85 | `super`: copies at offsets 0 and 4096, probe block at 8192 (`b"DFSPROBE"` then zeros, rewritten every start). A copy is `<8sIQIQ64s>` (96 bytes): magic, version u32, seq u64, epoch u32, nonce u64, log name (UTF-8, NUL-padded to 64), sealed. A write goes to slot `seq % 2` and is fdatasync'd. On read, CRC-invalid or foreign-magic copies are ignored; the right magic with version not 2 raises `PoolCorruptError("pool of manifest_fs format %d, this is format %d: remove it or use another root")`; valid copies are ordered newest first by (epoch, seq). | format.py:55, 211-275, 438-445 | F:test_super_newest_valid_copy_wins; F:test_a_super_of_another_format_is_refused_not_ignored; P:test_unknown_format_version_refuses_to_start |
| K86 | Log block: header `<4sIQQH>` (26 bytes): `b"DFSL"`, epoch u32, nonce u64, block number u64, record count u16; then records; sealed. Valid only if the CRC holds and magic, epoch and nonce equal those of the super that names the log and the block number equals its position. A log ends at its first invalid block (the zero tail of preallocation ends it). Records never span blocks; each append starts a new block; `pack_blocks` refuses an oversized record with `ValueError("record too large for one block: %d")`. | format.py:62, 302-375, 378-414 | F:test_log_blocks_roundtrip_and_stop_at_first_invalid_block; F:test_read_log_stops_at_the_first_invalid_block; F:test_longest_key_fits_one_block_and_longer_records_are_refused; P:test_torn_last_log_block_loses_only_that_batch |
| K87 | Records: PUT `<B16sIQIQQQI16sH>` (79 bytes: type, key hash, segment epoch u32, nonce u64, number u32, offset u64, length u64, fmt_fp u64, crc u32, digest 16 bytes, key length u16) followed by the storage key in UTF-8; DROP `<BIQI>` (17 bytes: type, segment); DEL `<B16sIQIQ>` (41 bytes: type, key hash, segment, offset). A DEL removes a key only if its current entry is at that (segment, offset); a DROP removes every key whose entry is in that segment. In a valid block, an unknown type, a key past the block end or a truncated struct is `ValueError` (`unknown record type %d`, `key runs past the block end`, `malformed log block %d: ...`): fail closed. | format.py:63-67, 278-299, 331-375 | F:test_unknown_record_type_fails_closed; F:test_a_last_put_whose_key_runs_past_the_block_fails_closed; F:test_record_overrunning_its_block_fails_closed; P:test_a_later_copy_survives_an_earlier_del_on_replay |
| K88 | Log lifecycle: a rotation names `log.<E>.<nonce>.<n>` (n = 0 at each start, +1 per rotation) and writes the compacted live index (PUTs only, oldest segment first), then any catch-up records, preallocates it with ftruncate to max(4096, 8 x compacted blocks) blocks, fdatasyncs it and fsyncs the directory, and only then writes `super` (seq + 1) naming it. Appends go to the next block and never past the preallocated size (a rotation comes first), and never after a failed append. The previous log (named by the other super copy) is kept until the next rotation; the one before it is unlinked. | pool.py:983-1031, 1077-1154; design §4 (L98-128), §4.1 | P:test_size_rotation_replaces_the_log_and_names_increase; P:test_rotation_inside_a_group_append_keeps_every_key; P:test_a_new_log_name_is_synced_before_super_names_it; P:test_rotations_keep_every_published_key_under_concurrent_stores |
| K89 | Background rotation: from `BACKGROUND_ROTATE_KEYS` (4096) live keys, the commit that takes the log to 3/4 of its size starts `lmcache-manifest-fs-rotate`, which writes the next log from an index snapshot while appends go on; at the switch the records appended meanwhile go to the new log, which is then named. A commit that finds the log full waits for that write and switches. A failed write removes the new log and keeps the current one, without `log_error`; the next try is at least `ROTATE_RETRY_S` later. Files and replay outcome are those of a synchronous rotation. | pool.py:56-59, 954-962, 1156-1202; design §4.1 (L130-211) | P:test_background_rotation_keeps_what_the_old_log_took_meanwhile; P:test_a_full_log_finishes_the_background_rotation; P:test_a_failed_background_write_keeps_the_current_log; P:test_background_rotation_sees_a_multi_key_delete_whole; C:test_crash_in_a_background_rotation_keeps_what_was_acknowledged |
| K90 | Segments: preallocated by ftruncate to their planned size when the start that owns them first opens them; objects at increasing 4096-aligned offsets from 0, each taking `alloc = round_up(length, 4096)` bytes; payload only (no header); the rest of the last block is zero; each range written once by one `pwritev` and never rewritten. A short write is `OSError(EIO, "short write: %d of %d bytes")`. Segments of earlier starts are opened read-only. | pool.py:142-156, 847-869, 880-907; format.py:159-178, 417-421; design §3, §5 | P:test_last_block_padding_is_zero_after_a_longer_tail; F:test_entry_alloc_is_the_padded_payload; P:test_mixed_sizes_in_one_batch_roundtrip; P:test_roundtrip_with_o_direct_on_a_disk_backed_dir |
| K91 | Payload checks: M = `<8sIQIQ16sQQ>` (64 bytes): `b"MFSOBJ2\0"`, segment epoch u32, nonce u64, number u32, offset u64, key hash, length u64, fmt_fp u64. `crc` = CRC32 of M continued over the payload (equal to CRC32 of M followed by the payload); `digest` = XXH3-128 of M followed by the payload, as python-xxhash `digest()` returns it (16 bytes, canonical big-endian; verify the Rust crate's byte order). Padding is not covered. | format.py:56-61, 181-208 | F:test_payload_checks_bind_bytes_to_what_and_where_they_are; F:test_payload_checks_of_parts_equal_the_whole; F:test_zero_and_shifted_payloads_do_not_validate; P:test_foreign_bytes_over_an_object_never_validate; P:test_the_same_key_written_for_another_place_is_a_miss |
| K92 | Key hash: BLAKE2b with a 16-byte digest of the UTF-8 of `encode_storage_key(key)`. Indexes, records and M use the hash; the storage key is kept only in PUT records and the owner's index. | format.py:92-94; adapter.py:105-106 | indirect (every roundtrip) |
| K93 | Layout fingerprint: BLAKE2b with an 8-byte digest of the UTF-8 of Python `repr((2, [tuple(int(d) for d in s) for s in shapes], [str(d) for d in dtypes], int(metadata.fmt.value)))`, read as a little-endian u64; `shapes`/`dtypes` fall back to `[shape]`/`[dtype]` when None. The repr text (e.g. `(2, [(2, 16, 64, 8)], ['torch.float16'], <fmt>)`, one-element tuples as `(5,)`) is part of the format and must be reproduced byte for byte. Serde settings of equal output size are not distinguished. | format.py:97-118 | F:test_fmt_fingerprint_separates_layouts_of_equal_length; A:test_wrong_layout_or_larger_buffer_is_a_miss |
| K94 | O_DIRECT: every pool file except `lock` is opened with O_DIRECT (readers O_RDONLY); metadata buffers are page-aligned anonymous mmaps; object I/O uses the L1 buffer directly for whole blocks and a per-thread 4 KiB bounce buffer for the tail; L1 alignment >= 4096 is required (K11). Nobody may open pool files buffered (design §9). | format.py:121-123, 433-435; pool.py:76-85, 142-210; design §9 (L427-440) | P:test_roundtrip_with_o_direct_on_a_disk_backed_dir; P:test_load_never_writes_past_the_object; R:test_reader_opens_peer_files_read_only |
| K95 | Durability: segment data is never synced; each PUT/DEL append is fdatasync'd when `sync_log` (one per group commit); an append that holds a DROP is always synced; a new log, the pool directory (before `super` names the log) and every `super` write are synced whatever `sync_log` is. | pool.py:983-998, 1077-1098, 1100-1123; format.py:270-275; design §4 (L107-127) | P:test_data_is_never_synced_and_every_append_is; P:test_sync_log_off_skips_the_append_sync_only; P:test_sync_log_off_still_syncs_a_drop_before_its_segment_goes; P:test_a_new_log_name_is_synced_before_super_names_it |
| K96 | Field widths: epoch and segment number are u32 (packing fails beyond 2^32 - 1), nonce is 63 random bits in a u64, block number u64, key length u16 but capped at `MAX_KEY_BYTES` = 4092 - 26 - 79 = 3987. | format.py:55-67; pool.py:779 | F:test_longest_key_fits_one_block_and_longer_records_are_refused (key); overflow untested |

### 2.8 Start and recovery

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K97 | Fencing: a second `OwnerPool` on the same real directory in one process is `PoolBusyError` (fcntl locks never conflict within a process); close or a failed start releases the guard. Across processes: `lockf` with `LOCK_EX` and `LOCK_NB` on `lock`, taken without waiting; readers never open `lock` (closing any fd of the locked file would drop the lock). | pool.py:72-73, 428-441, 730-737 | P:test_a_second_owner_in_this_process_is_busy_until_close; R:test_the_owner_lock_survives_a_reader_of_the_same_pool; P:test_a_live_owner_refuses_a_second_one |
| K98 | Epoch, nonce, seq: each start takes epoch = 1 + max(0, epochs of valid super copies, epochs in seg/log file names) and a fresh random 63-bit nonce, so no file name repeats, also with both copies torn; seq continues from the replayed copy (0 if none) and the start's first log is named with seq + 1. A new pool starts at epoch 1, seq 1. | pool.py:752-782, 1025-1031 | P:test_file_names_are_never_reused_across_restarts; P:test_both_super_copies_torn_starts_above_every_epoch_on_disk; R:test_recreated_pool_is_read_after_an_estale_reopen |
| K99 | Replay: of the valid copies (newest first), the first whose log name is non-empty and whose log opens is replayed from block 0. PUT indexes the key only if its segment file is in the directory listing (a later PUT replaces it); DEL as in K87; DROP removes the segment's keys. Segment sizes come from `stat`. A malformed valid block is `PoolCorruptError`; a torn last block loses only that batch. | pool.py:762-775, 802-841 | P:test_warm_restart_recovers_exactly_the_published_keys; P:test_restart_with_another_capacity_and_streams_keeps_every_object; P:test_torn_last_log_block_loses_only_that_batch; P:test_a_malformed_log_refuses_to_start; P:test_random_operations_match_a_model |
| K100 | Fallback: if the newest copy's log does not open (FileNotFoundError), the older copy's log is replayed and no file is removed (the newer log may reappear). If no copy's log opens, the pool starts empty and removes nothing; the next start's replay of the new log collects the leftovers (`_replay(collect=True)`, pool.py:802-840; read 2026-12-03). | pool.py:762-790 | P:test_a_newest_super_whose_log_is_gone_falls_back_to_the_older_copy; P:test_a_fallback_start_keeps_the_files_only_the_newer_log_names; P:test_a_restart_that_cannot_read_the_newest_super_replays_the_previous_log |
| K101 | Leftover removal at start, before the new log is written (so a full mount has room for it): with no valid super copy, every segment and every log file is unlinked; when the newest copy was replayed, segments its log does not name and every log but the replayed one are unlinked. The replayed log stays as the previous log until the first later rotation. Files of a crashed start (a log it never named) go too. | pool.py:783-790, 836-840, 1147-1151 | P:test_both_super_copies_torn_starts_an_empty_pool; P:test_start_writes_a_compacted_log_and_removes_what_it_does_not_name; C:test_crash_at_each_ordering_step; C:test_crash_after_a_drop_record_finishes_the_drop_at_start |
| K102 | Every start ends with a rotation: a compacted log of the replayed index named in `super`, then INFO `manifest_fs: pool %s epoch %d: %d objects in %d segments`. Restart is immediate (no lease wait). Acknowledged stores and deletes survive kill -9; writes never published are lost; with `sync_log` off or on power loss, a prefix of the log survives and no wrong bytes are served. | pool.py:791-800; design §8 (L363-386) | C:test_kill_9_mid_store_recovers_a_prefix; C:test_crash_at_each_ordering_step; C:test_power_loss_may_lose_but_never_returns_wrong_bytes |
| K103 | Superseded owner: before naming a new log the owner rereads `super`; if its epoch is higher, the owner becomes superseded (`OSError(ESTALE, "superseded by epoch %d")` inside the rotation): it never writes `super` again, acknowledges no later commit, drops no segment and unlinks no dropped file. A window remains (a successor that starts between the reread and the write). | pool.py:1116-1121, 504-514, 932-936, 957, 970, 1233-1234, 1280; design §8 (L393-401) | P:test_a_superseded_owner_never_overwrites_the_new_super; P:test_no_put_is_acknowledged_once_a_background_switch_saw_a_later_owner; P:test_a_superseded_owner_drops_nothing; P:test_a_drop_whose_owner_turns_out_superseded_leaves_its_segment |
| K104 | Peer discovery: the refresh loop's first tick runs refresh_ms after construction (until then no peer is known; a nudge does not discover). `<root>/pools` is listed on the first tick and every `DISCOVER_TICKS` (10) after, on its own thread joined at most refresh_ms, skipped while a previous listing still runs. Every entry but the own pool id becomes a peer (any name, a non-directory too; its refreshes then fail and are logged): sorted by name at the first listing, then in the order found, up to `MAX_PEERS` (32); later ones are counted (`peers_not_indexed`) with WARNING `manifest_fs: more than %d peers; %s is not indexed`. A missing pools directory is not an error. A removed pool directory stays indexed until the reader restarts. | peers.py:215-242, 326-338, 392-418; design §6 (L271-277) | R:test_new_pool_dirs_are_discovered_every_discover_ticks; R:test_a_namespace_without_pools_yet_is_not_an_error; R:test_the_first_32_pools_by_name_are_indexed_and_the_rest_counted; R:test_reader_skips_its_own_pool; R:test_blocked_pool_listing_does_not_stall_the_peers |
| K105 | Peer refresh: each tick kicks up to `PEERS_PER_TICK` (16) idle peers round-robin, each on its own thread, and waits for them at most refresh_ms; a peer whose refresh has not returned is skipped. The next tick is scheduled refresh_ms after the previous one ended. A refresh reads `super` (newest valid copy) and ignores it if torn, without a log, or older by (epoch, seq) than the newest followed; if the log name changed it reads the new log from block 0 into a fresh table one block at a time and swaps; else it applies the new blocks up to the first invalid one (PUT adds; DEL as in K87; DROP removes the keys and closes the reader's fd on that segment). A missing `super` is retried once after listing the peer directory. | peers.py:215-242, 262-283, 326-355, 420-498 | R:test_peer_reads_validated_bytes_and_sees_deletes; R:test_peer_log_switch_rebuilds_off_the_tick; R:test_reader_ignores_a_super_that_moves_back; R:test_a_rebuild_applies_a_log_of_many_blocks_one_block_at_a_time; R:test_peer_without_a_log_yet_is_skipped; R:test_a_missing_super_is_looked_up_again_after_listing_its_dir; R:test_same_key_in_two_pools_tables_never_merge; R:test_a_later_copy_survives_an_earlier_del_on_a_reader; `PEERS_PER_TICK` untested |
| K106 | Peer files are opened read-only with O_DIRECT (no write caps held). A peer read opens and caches one fd per segment, closed when the segment's DROP is applied, on a rebuild if the segment is no longer live, on failure or close; an fd opened while its segment dropped is closed at once and the read misses `errno`. | peers.py:470-517, 450-456, 519-544; design §6 (L284, L317) | R:test_reader_opens_peer_files_read_only; R:test_a_segment_dropped_while_its_file_opens_is_not_kept_open; R:test_a_stale_entry_after_a_drop_misses_or_reads_the_right_bytes |

### 2.9 Failure handling

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K107 | Data write failure (any `OSError`: EIO, ENOSPC, short write, ESHUTDOWN from a closing gate): ERROR with traceback `manifest_fs: segment write failed; sealing it`; the segment is sealed (nothing new placed there, objects already placed finish, it counts only bytes placed so far, at least 4096, `sealed` += 1); that object is not published; the task fails. A segment that is not open and holds nothing published when its last writer returns is removed and unlinked, so failed stores use no capacity. | pool.py:585-594, 545-572, 871-878; design §4 (L102-106) | P:test_failed_write_seals_its_segment; P:test_failed_writes_count_only_what_they_placed; P:test_a_batch_whose_every_write_fails_leaves_no_segment_behind |
| K108 | ENOSPC on data: a drop happens before the new segment is written, so a full filesystem can still fail a store after a drop; a long ENOSPC never makes failed stores push published segments out. | design §7 (L332-334, L355-357) | P:test_a_long_enospc_keeps_every_published_object; P:test_failed_writes_count_only_what_they_placed |
| K109 | Log append failure (`OSError`, e.g. EIO, ENOSPC, EDQUOT, ETIMEDOUT, short write): ERROR with traceback `manifest_fs: log append failed; starting a new log`, `log_error = "append failed: <err>"`; every batch of that group fails and is never indexed or replayed; that log is never appended to again; a new log is tried at once, then at most every `ROTATE_RETRY_S` (1.0 s) by each commit or store; stores fail until one works; reads go on. A background rotation that finishes meanwhile also clears it. | pool.py:924-944, 964-981; design §8 (L410-420) | P:test_failed_group_append_fails_every_batch_and_starts_a_new_log; P:test_failed_log_append_moves_to_a_new_log_without_the_batch; P:test_stores_fail_until_a_rotation_works; P:test_a_rotation_failing_once_fails_its_batch_only; A:test_log_error_reports_unhealthy_until_a_new_log_works |
| K110 | Failure writing a new log (synchronous rotation): the new log is closed and unlinked; `log_error = "rotation failed: <err>"`; ERROR with traceback `manifest_fs: log rotation failed; stores fail until one works`. | pool.py:964-981, 1094-1097 | P:test_stores_fail_until_a_rotation_works (`where="log"`) |
| K111 | `super` write failure (which may have landed): `log_error = "super write failed; the current log is unknown"` set before the new log's fd is closed; the new log is kept as unsettled; the owner rereads `super` and keeps only the unsettled log it names (all kept if the reread fails); stores fail until a later rotation names a log, which unlinks every unsettled log. At most one unsettled log beside the current and previous ones. | pool.py:1122-1138, 1152-1154, 1208-1222 | P:test_a_super_write_that_landed_but_failed_loses_no_acknowledged_put; P:test_repeated_failed_super_writes_keep_at_most_one_unsettled_log; P:test_a_failed_close_after_a_landed_super_still_stops_acknowledging; P:test_stores_fail_until_a_rotation_works (`where="super"`) |
| K112 | After a failed append, a background rotation in progress is abandoned (never named; its thread removes its log) and the recovery rotation snapshots the index again without waiting for it. | pool.py:1009-1016, 1183-1202 | P:test_append_error_recovery_does_not_wait_for_a_hung_background_write; P:test_a_failed_del_append_does_not_switch_to_a_log_that_has_the_key |
| K113 | DEL append failure: the key stays deleted in memory and after a restart if the DEL landed, else it comes back after a restart with its own valid bytes; the failure is logged and sets `log_error` (K109). | pool.py:651-668; design §8 (L421-422) | P:test_failed_del_append_still_deletes |
| K114 | Unlink and fd-close errors never fail an operation: unlink errors are logged `manifest_fs: cannot remove %s` (ENOENT silent) and the file is garbage for the next start; fd-close errors are logged (`manifest_fs: closing fd %d failed`, `closing a segment failed`, `closing a dropped segment failed`) and the other fds still close. | pool.py:296-303, 705-709, 1273-1277; format.py:424-430 | P:test_an_unlink_error_on_the_old_log_does_not_fail_stores; P:test_an_unlink_error_on_a_dropped_segment_does_not_fail_the_store; R:test_a_failing_close_of_one_peer_fd_still_closes_the_others; R:test_a_rebuild_whose_old_log_fails_to_close_follows_the_new_log |
| K115 | Peer refresh `OSError`: with errno in `REOPEN_ERRNOS` (ESTALE, ENOENT, EBADF) the peer's fds are closed and its position forgotten (reopened, and its log reread from block 0, on the next refresh; a recreated pool at epoch 1 is followed). Any `OSError` is logged with traceback `manifest_fs: refresh of %s failed` only when its text differs from the last one; the peer's table keeps serving. | peers.py:39, 459-464, 528-544 | R:test_recreated_pool_is_read_after_an_estale_reopen; R:test_one_broken_peer_does_not_stall_the_others |
| K116 | Peer fail-closed: a malformed valid log block (`ValueError`), a super of another format (`PoolCorruptError`) or any other exception in a refresh empties the peer's table (its keys miss), closes its segment fds, lists it in `peers_failed`, logs ERROR `manifest_fs: peer %s fails closed: %s` once (no traceback per tick; an unexpected exception type also logs one `manifest_fs: refresh of %s failed` traceback); it is read again (INFO `manifest_fs: reading peer %s again`) only once its owner writes a super with a newer (epoch, seq). Nudges skip failed peers; ticks still poll them. | peers.py:342-355, 433-447, 465-468, 519-526 | R:test_malformed_log_fails_only_that_peer_until_a_newer_super; R:test_unknown_format_version_fails_the_peer; R:test_a_peer_of_another_format_fails_once; R:test_a_failed_peer_keeps_no_segment_open; R:test_one_broken_peer_does_not_stall_the_others |
| K117 | Peer read cap: at most max(1, io_threads - 1) reads in flight per peer; a further read waits at most 1.0 s (`busy_wait_s`, not configurable) for a slot, then misses `busy` and marks the peer stalled; while stalled, reads at the cap miss `busy` at once; the mark clears when one of its reads returns. | peers.py:136-160, 357-386 | R:test_blocked_peer_reads_are_capped; R:test_reads_past_the_cap_of_a_healthy_peer_wait_for_a_slot |
| K118 | Hung I/O isolation: a blocked refresh, first `super` open or pools listing delays only that peer (which keeps serving its last table) or discovery; peer loads stuck on one pool hold at most io_threads - 1 peer threads (two hung pools, or io_threads 1, can take them all); own stores and own loads keep their own threads; a hang of the own pool's files blocks its stores. | peers.py:215-242; adapter.py:341-367; design §6 (L289-316), §8 (L402-409) | R:test_blocked_peer_does_not_stall_the_others; R:test_blocked_first_open_does_not_stall_the_others; R:test_blocked_pool_listing_does_not_stall_the_peers; A:test_hung_peer_loads_leave_own_stores_and_loads_running; A:test_an_own_load_does_not_wait_for_a_store_task |
| K119 | Stale or early peer entries: an entry of a dropped segment reads that object's bytes through a held fd or misses (`errno` on ENOENT/ESTALE, `crc` on other bytes); a PUT seen before its data landed misses, then hits once it lands. Peer reads never self-heal. | peers.py:185-213; design §5 (L213-256), §6 | R:test_a_stale_entry_after_a_drop_misses_or_reads_the_right_bytes; R:test_put_visible_before_its_data_is_a_miss_then_a_hit; R:test_churn_race_never_returns_wrong_bytes; R:test_sigstopped_reader_misses_or_reads_the_right_bytes; R:test_power_loss_under_a_reader_never_returns_wrong_bytes |
| K120 | An own read whose segment dropped or whose pool closed meanwhile misses `errno`; an fd opened for a segment that dropped during the open is closed, not cached. | pool.py:627-635, 880-907 | P:test_a_segment_dropped_while_its_file_opens_is_not_cached; P:test_own_reads_racing_stores_and_drops_never_return_wrong_bytes |
| K121 | Safety property S: no load returns bytes other than those stored under its key (barring a collision of both checks on accidental damage); misses, duplicates and losses after failures are allowed. Two owners of one pool whose locks do not reach each other cost misses and space only. The checks are not a MAC. | design §0 (L6-16), §5, §8 (L387-392), §10 (L449-451) | P:test_two_owners_of_one_pool_never_mix_bytes; R:test_two_owners_of_one_pool_give_readers_right_bytes_or_misses; C:test_power_loss_may_lose_but_never_returns_wrong_bytes; P:test_random_operations_match_a_model; R:test_two_processes_two_pools_cross_read |
| K122 | Thread start failures: a refresh thread that cannot start leaves the peer idle, retried on a later kick (`manifest_fs: cannot start a refresh thread`); a background rotation thread that cannot start is logged (`manifest_fs: cannot start a background rotation`) and the log later rotates synchronously; a read or write whose submit fails is that key's failure and never runs later. | peers.py:262-283; pool.py:1166-1170, 240-247 | R:test_a_refresh_thread_that_cannot_start_leaves_the_peer_idle; P:test_run_all_does_not_run_a_call_whose_submit_failed; background thread case untested |
| K123 | Test seam (never set in production): `pool.fault_hook(point)` is called at `store.after_data`, `store.after_put`, `rotate.log_written`, `rotate.background_written`, `drop.after_record`; tests kill or hang the process there. | pool.py:61-69, 610, 617, 1115, 1178, 1272 | C:test_crash_at_each_ordering_step; C:test_crash_in_a_background_rotation_keeps_what_was_acknowledged; C:test_power_loss_may_lose_but_never_returns_wrong_bytes; A:test_close_returns_while_a_store_hangs |

### 2.10 Limits and constants

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K124 | Segment size: `segment_bytes` = clamp(round_up(capacity // 128, 4096), 64 MiB, 1 GiB) (`SEGMENTS_PER_POOL` 128, `MIN_SEGMENT_BYTES`, `MAX_SEGMENT_BYTES`); `max_segment_bytes` = capacity // (open_segments + 2) rounded down to 4096; a new segment is min(max(segment_bytes, 4 x object alloc), max_segment_bytes), and at least the object's alloc. | pool.py:45-47, 377-379, 852-857 | P:test_segment_size_follows_the_capacity; P:test_segments_fit_the_objects_within_the_bounds |
| K125 | `max_object_bytes` = max_segment_bytes // 8192 x 4096 (two of the largest fit a segment), about capacity / (open_segments + 2) / 2; the start needs max_segment_bytes >= 16384. Example: 6 MiB, 4 streams give 1 MiB segments and 512 KiB objects. | pool.py:379-384 | A:test_oversized_object_fails_the_task; P:test_capacity_too_small_for_the_streams_is_refused |
| K126 | `MAX_KEY_BYTES` 3987 UTF-8 bytes of storage key; objects of 0 bytes are refused. | format.py:66-67; pool.py:489-499 | F:test_longest_key_fits_one_block_and_longer_records_are_refused; P:test_an_empty_object_is_refused_before_anything_is_written |
| K127 | `open_segments` (= streams): segments open for appends at once; every object of every store takes the next slot round-robin (one shared counter); independent of `num_workers`. | pool.py:411, 423, 853-865 | P:test_stores_go_round_robin_over_the_streams; A:test_open_segments_sets_the_pool_streams_apart_from_the_workers |
| K128 | Thread counts: `num_workers` store task threads plus `num_workers` own-load task threads; `io_threads` each for peer-load tasks, own-load reads, peer-load reads and batch writes, and the per-peer read cap (io_threads - 1). Peers add one refresh thread each (at most 32), plus the loop and discovery threads. | adapter.py:341-367; pool.py:414-419; peers.py:159 | A:test_open_segments_sets_the_pool_streams_apart_from_the_workers (num_workers); io_threads untested at adapter level |
| K129 | LoadFirst: writes allowed at once "many" = io_threads; while any object data read (own or peer, not the slot wait) is in flight, "few" = max(2, io_threads // 8), clamped to [1, io_threads]; `load_priority` false makes few = many. Waiting writes recheck every 0.1 s. | pool.py:88-139, 418-419; design §5.1 (L258-267) | P:test_load_first_limits_writes_only_while_reads_run; P:test_load_priority_off_never_limits_writes; P:test_closing_the_gate_fails_writes_waiting_for_a_slot |
| K130 | Reader constants: tick period refresh_ms, `PEERS_PER_TICK` 16, `MAX_PEERS` 32, `DISCOVER_TICKS` 10, `busy_wait_s` 1.0, nudge interval miss_refresh_ms, `REOPEN_ERRNOS` {ESTALE, ENOENT, EBADF}, packed peer entry `<IQIQQQI16s>` (60 bytes per key, about 170 bytes of memory per entry per the README). | peers.py:33-39, 118-163; README:141 | R:test_new_pool_dirs_are_discovered_every_discover_ticks; R:test_the_first_32_pools_by_name_are_indexed_and_the_rest_counted; `PEERS_PER_TICK` and memory untested |
| K131 | Log constants: `LOG_MIN_BLOCKS` 1024 (smallest log 4 x 1024 blocks, 16 MiB), `BACKGROUND_ROTATE_KEYS` 4096, background trigger at 3/4 of the log, `LIVE_CHUNK` 256 records per packing chunk, `ROTATE_RETRY_S` 1.0, `CLOSE_LOG_WAIT_S` 5.0. Tests patch these module attributes. | pool.py:48-59, 954-962, 1090 | P: many tests patch them (e.g. P:test_size_rotation_replaces_the_log_and_names_increase, P:test_close_does_not_wait_for_a_hung_log_write) |
| K132 | Adapter constants: `CLOSE_WAIT_S` 30.0 (tests patch it), minimum L1 alignment 4096, `pool_id` pattern (K3), default `list_l2_keys` page size 500. | adapter.py:69-72, 513 | A:test_close_returns_while_a_store_hangs and the other close tests (patch `CLOSE_WAIT_S`) |
| K133 | Scale limits stated by the design: one model layout and one serde config per namespace; more than 32 servers need one namespace per model or rack; segment eviction FIFO (hits keep nothing); one copy per owner, no dedup; remote hits are invisible to the owner; `clear()` (weight update) not implemented. | design §1.2, §2, §7, §10 (L442-460); README:150-158 | untested (by nature) |

### 2.11 Logging

| K | Behaviour | Source | Checked by |
|---|---|---|---|
| K134 | Loggers: importing `adapter.py` calls LMCache `init_logger("lmcache_l2_plugins.manifest_fs")` (from `lmcache.v1.common.logging`, else `lmcache.logging` before 0.5.9rc1), which gives the package logger LMCache's handler and level and `propagate = False`; modules log through children `lmcache_l2_plugins.manifest_fs.adapter`, `.pool`, `.peers`, `.format`. | adapter.py:50-67; pool.py:41; peers.py:31; format.py:40; LMCache common/logging.py:72-99 | untested |
| K135 | INFO: `Created manifest_fs L2 adapter: root=%s pool_id=%s capacity=%d bytes` (adapter.py:373-378); `manifest_fs: pool %s epoch %d: %d objects in %d segments` (pool.py:794-800); `manifest_fs: reading peer %s again` (peers.py:437). | as listed | untested |
| K136 | WARNING: `manifest_fs: no fcntl lock on %s (%s)` (pool.py:737); `manifest_fs: a log write is stuck; the pool stays owned` (pool.py:723); `manifest_fs: more than %d peers; %s is not indexed` (peers.py:411-415, once per pool id); additive (native port): `manifest_fs: engine auto: the native engine is not installed (%s); using the Python engine` (adapter.py:97-101, once per process). | as listed | untested |
| K137 | ERROR without traceback: `manifest_fs: a load read did not complete: %r` (adapter.py:736); `manifest_fs: a batch write did not complete: %r` (pool.py:604); `manifest_fs: peer %s fails closed: %s` (peers.py:526, once per failure). | as listed | R:test_a_peer_of_another_format_fails_once (fails once, no per-tick `refresh of a failed` traceback) |
| K138 | ERROR with traceback (`logger.exception`), adapter: `manifest_fs store task %d failed` (673), `manifest_fs lookup task %d failed` (689), `manifest_fs load task %d failed` (749), `manifest_fs: access listener failed` (754). | adapter.py | untested |
| K139 | ERROR with traceback, pool: `manifest_fs: cannot remove %s` (303), `manifest_fs: segment write failed; sealing it` (592), `manifest_fs: closing a segment failed` (709), `manifest_fs: log append failed; starting a new log` (941), `manifest_fs: log rotation failed; stores fail until one works` (976-978), `manifest_fs: cannot start a background rotation` (1169), `manifest_fs: background log rotation failed` (1180), `manifest_fs: naming a new log failed` (1198), `manifest_fs: closing a dropped segment failed` (1277). | pool.py | untested |
| K140 | ERROR with traceback, peers and format: `manifest_fs: cannot start a refresh thread` (peers.py:277), `manifest_fs: refresh tick failed` (340), `manifest_fs: refresh of %s failed` (352, and 464 only when the error text changed), `manifest_fs: cannot list the pools of %s` (396), `manifest_fs: closing fd %d failed` (format.py:430). | peers.py; format.py | R:test_a_peer_of_another_format_fails_once (negative check only) |

### 2.12 Gaps

Behaviours above that no test in the five modules checks:

1. Config validation and defaults of `io_threads`, `miss_refresh_ms`, `sync_log`, `load_priority` (K5-K7), including the `20.0` asymmetry of K6; unknown `adapter_params` keys ignored (K1); `help()` text for six of its eleven fields (K9).
2. Task id sequence shared by all task kinds, and a submit racing close (K19).
3. Store result byte count (sum of unpadded lengths of newly published objects; -1 on failure) (K21).
4. The adapter's lookup-miss nudge (only `PeerSet.nudge` is tested directly) (K31).
5. Results returned exactly once: a second `query_lookup_and_lock_result` / `query_load_result` gives `None` (K32, K41).
6. Miss reasons `error` and `einval`, and which reason wins across several peers (K36, K37).
7. Accessed notifications only for own hits, none for peer hits (K40).
8. `delete()` after close, with duplicate keys, and blocking on a stuck log write (K42).
9. Cursor edge cases: fewer than four parts, empty string, negative parts (K44).
10. A listener registered before `set_backend_identity` receiving recovered keys twice (K48).
11. `submit_touch` (K49); event fd distinctness and one signal per task (K50).
12. Order of stored notification against result and fd signal; drops from a store's own placement reported before its stores (K51).
13. Raising deleted or dropped callbacks, and a raising listener at the adapter level (K56); only a raising stored callback is tested, at the pool level.
14. Queued tasks cancelled at close leave no result; completions after close do not signal (K57); events before identity carry backend `""` (K58).
15. `is_healthy` staying true for an owner superseded through a background switch (K59); `dropped_segments` counting an unpublished DROP (K65).
16. Close step order (reverse of registration) and which exception propagates when several steps raise (K76); the overall close time bound (K81).
17. Field-width overflow (epoch or segment number beyond u32) (K96).
18. Start with no openable log in any super copy: starts empty, removes nothing (K100).
19. `PEERS_PER_TICK` round-robin and the tick period measured from the end of the previous tick (K105, K130); peer index memory per entry (K130).
20. A background rotation thread that cannot start (K122).
21. Logger names, handler setup and every log message except the absence of a per-tick traceback for a failed peer (K134-K140).
22. Doc drift: README says objects go to `num_workers` open segments (it is `open_segments`)  (K10).

## 3. Test map

Every test function the Python engine's suite had (frozen in
`tests/manifest_fs/test_map.json`) is one of:

- **kept**: drives the public interface and runs unchanged on the Rust
  engine (format helpers through `diskfmt.py`, test constants through
  `engines.py`);
- **ported**: reached inside the Python engine (`format`/`os`/`fcntl`
  functions, `threading.Thread.start`, methods). A test of the same name in
  `test_native_*_seams.py` keeps every assertion and injects the same fault
  through the Rust engine's seams (§4.7); for `test_format`, the named
  golden-vector, frozen-corpus and Rust tests hold the Rust codec to
  `format.py`'s answers. Open (V22): the ports never ran through one fault
  API that the Python engine implemented too;
- **retired**: checks a Python detail with no observable behaviour; the
  reason is given.

The source is `tests/manifest_fs/engines.py`; `test_engine_map.py` fails if
a test is added, renamed or left out, if a port has no original, or if this
table differs from the map (regenerate with the command in that test).

<!-- test-map:begin -->
196 test functions: 101 kept, 94 ported, 1 retired.

| module | test | kind | Rust engine coverage |
|---|---|---|---|
| test_crash | `test_kill_9_mid_store_recovers_a_prefix` | kept | same test |
| test_crash | `test_crash_at_each_ordering_step` | kept | same test |
| test_crash | `test_crash_in_a_background_rotation_keeps_what_was_acknowledged` | kept | same test |
| test_crash | `test_crash_after_a_drop_record_finishes_the_drop_at_start` | kept | same test |
| test_crash | `test_put_whose_data_never_landed_is_dropped_on_first_load` | ported | test_native_crash_seams::test_put_whose_data_never_landed_is_dropped_on_first_load |
| test_crash | `test_power_loss_may_lose_but_never_returns_wrong_bytes` | ported | test_native_crash_seams::test_power_loss_may_lose_but_never_returns_wrong_bytes |
| test_format | `test_crc_matches_zlib_including_seeds` | ported | rust checks::tests::crc_matches_zlib |
| test_format | `test_payload_checks_bind_bytes_to_what_and_where_they_are` | ported | test_native_format::test_golden_vectors_match_format_py_and_native, test_native_format::test_payload_checks_random_sizes |
| test_format | `test_payload_checks_of_parts_equal_the_whole` | ported | rust checks::tests::fused_equals_parts |
| test_format | `test_zero_and_shifted_payloads_do_not_validate` | ported | test_native_format::test_payload_checks_random_sizes; reads of zeros: test_native_peers_seams::test_put_visible_before_its_data_is_a_miss_then_a_hit |
| test_format | `test_entry_alloc_is_the_padded_payload` | ported | rust format::tests::sizes |
| test_format | `test_a_super_of_another_format_is_refused_not_ignored` | ported | test_native_format::test_super_decode_differential_fuzz |
| test_format | `test_log_blocks_roundtrip_and_stop_at_first_invalid_block` | ported | rust format::tests::roundtrip_blocks, test_native_format::test_parse_block_differential_fuzz |
| test_format | `test_read_log_stops_at_the_first_invalid_block` | ported | test_native_format::test_parse_block_differential_fuzz |
| test_format | `test_unknown_record_type_fails_closed` | ported | test_native_format::test_parse_block_differential_fuzz |
| test_format | `test_a_last_put_whose_key_runs_past_the_block_fails_closed` | ported | test_native_format::test_parse_block_differential_fuzz |
| test_format | `test_record_overrunning_its_block_fails_closed` | ported | test_native_format::test_parse_block_differential_fuzz |
| test_format | `test_longest_key_fits_one_block_and_longer_records_are_refused` | ported | test_native_format::test_pack_blocks_matches_and_rejects_like_format_py |
| test_format | `test_super_newest_valid_copy_wins` | ported | rust format::tests::super_newest_valid_copy_wins |
| test_format | `test_fmt_fingerprint_separates_layouts_of_equal_length` | ported | test_native_format::test_the_cached_layout_fingerprint_is_format_py_s (format.py's frozen fingerprints) |
| test_format | `test_file_names_roundtrip_through_their_patterns` | ported | rust format::tests::names, test_native_format::test_golden_vectors_match_format_py_and_native |
| test_manifest_fs_adapter | `test_loader_builds_the_typed_config` | kept | same test |
| test_manifest_fs_adapter | `test_invalid_config_is_rejected` | kept | same test |
| test_manifest_fs_adapter | `test_config_defaults` | kept | same test |
| test_manifest_fs_adapter | `test_help_names_every_field` | kept | same test |
| test_manifest_fs_adapter | `test_small_l1_alignment_is_refused_with_o_direct` | kept | same test |
| test_manifest_fs_adapter | `test_mixed_chunk_sizes_roundtrip` | kept | same test |
| test_manifest_fs_adapter | `test_wrong_layout_or_larger_buffer_is_a_miss` | kept | same test |
| test_manifest_fs_adapter | `test_corrupt_own_object_is_a_miss_and_is_deleted` | kept | same test |
| test_manifest_fs_adapter | `test_oversized_object_fails_the_task` | kept | same test |
| test_manifest_fs_adapter | `test_delete_notifies_each_deleted_key_once` | kept | same test |
| test_manifest_fs_adapter | `test_dropped_segments_are_reported_and_usage_follows_the_pool` | kept | same test |
| test_manifest_fs_adapter | `test_list_l2_keys_pages_in_store_order` | kept | same test |
| test_manifest_fs_adapter | `test_memory_tags_follow_shared` | kept | same test |
| test_manifest_fs_adapter | `test_recovered_usage_is_counted_once_with_identity` | kept | same test |
| test_manifest_fs_adapter | `test_log_error_reports_unhealthy_until_a_new_log_works` | ported | test_native_adapter_seams::test_log_error_reports_unhealthy_until_a_new_log_works |
| test_manifest_fs_adapter | `test_close_raises_again_until_the_stuck_store_returns` | kept | same test |
| test_manifest_fs_adapter | `test_close_returns_while_a_store_hangs` | kept | same test |
| test_manifest_fs_adapter | `test_hung_peer_loads_leave_own_stores_and_loads_running` | ported | test_native_adapter_seams::test_hung_peer_loads_leave_own_stores_and_loads_running |
| test_manifest_fs_adapter | `test_close_returns_while_a_peer_load_hangs` | ported | test_native_adapter_seams::test_close_returns_while_a_peer_load_hangs |
| test_manifest_fs_adapter | `test_own_only_load_of_a_key_deleted_before_it_runs_misses` | ported | test_native_adapter_seams::test_own_only_load_of_a_key_deleted_before_it_runs_misses |
| test_manifest_fs_adapter | `test_a_failed_constructor_releases_what_it_opened` | kept | same test |
| test_manifest_fs_adapter | `test_close_runs_every_step_even_if_one_raises` | ported | test_native_adapter_seams::test_close_runs_every_step_even_if_one_raises |
| test_manifest_fs_adapter | `test_a_key_stored_again_after_a_delete_is_listed_once` | kept | same test |
| test_manifest_fs_adapter | `test_a_raising_access_listener_does_not_lose_the_load_result` | kept | same test |
| test_manifest_fs_adapter | `test_an_own_load_does_not_wait_for_a_store_task` | kept | same test |
| test_manifest_fs_adapter | `test_open_segments_defaults_to_16` | kept | same test |
| test_manifest_fs_adapter | `test_open_segments_sets_the_pool_streams_apart_from_the_workers` | ported | test_native_adapter_seams::test_open_segments_sets_the_pool_streams_apart_from_the_workers |
| test_peers | `test_new_pool_dirs_are_discovered_every_discover_ticks` | ported | test_native_peers_seams::test_new_pool_dirs_are_discovered_every_discover_ticks |
| test_peers | `test_a_namespace_without_pools_yet_is_not_an_error` | kept | same test |
| test_peers | `test_peer_reads_validated_bytes_and_sees_deletes` | kept | same test |
| test_peers | `test_put_visible_before_its_data_is_a_miss_then_a_hit` | ported | test_native_peers_seams::test_put_visible_before_its_data_is_a_miss_then_a_hit |
| test_peers | `test_a_stale_entry_after_a_drop_misses_or_reads_the_right_bytes` | kept | same test |
| test_peers | `test_a_rebuild_applies_a_log_of_many_blocks_one_block_at_a_time` | ported | test_native_peers_seams::test_a_rebuild_applies_a_log_of_many_blocks_one_block_at_a_time |
| test_peers | `test_peer_log_switch_rebuilds_off_the_tick` | kept | same test |
| test_peers | `test_reader_skips_its_own_pool` | kept | same test |
| test_peers | `test_same_key_in_two_pools_tables_never_merge` | kept | same test |
| test_peers | `test_malformed_log_fails_only_that_peer_until_a_newer_super` | kept | same test |
| test_peers | `test_unknown_format_version_fails_the_peer` | kept | same test |
| test_peers | `test_peer_without_a_log_yet_is_skipped` | kept | same test |
| test_peers | `test_reader_ignores_a_super_that_moves_back` | kept | same test |
| test_peers | `test_a_peer_read_that_fails_falls_back_to_another` | ported | test_native_peers_seams::test_a_peer_read_that_fails_falls_back_to_another |
| test_peers | `test_two_owners_of_one_pool_give_readers_right_bytes_or_misses` | kept | same test |
| test_peers | `test_one_broken_peer_does_not_stall_the_others` | ported | test_native_peers_seams::test_one_broken_peer_does_not_stall_the_others |
| test_peers | `test_blocked_peer_does_not_stall_the_others` | ported | test_native_peers_seams::test_blocked_peer_does_not_stall_the_others |
| test_peers | `test_blocked_pool_listing_does_not_stall_the_peers` | ported | test_native_peers_seams::test_blocked_pool_listing_does_not_stall_the_peers |
| test_peers | `test_reader_opens_peer_files_read_only` | kept | same test |
| test_peers | `test_blocked_first_open_does_not_stall_the_others` | ported | test_native_peers_seams::test_blocked_first_open_does_not_stall_the_others |
| test_peers | `test_blocked_peer_reads_are_capped` | ported | test_native_peers_seams::test_blocked_peer_reads_are_capped |
| test_peers | `test_reads_past_the_cap_of_a_healthy_peer_wait_for_a_slot` | ported | test_native_peers_seams::test_reads_past_the_cap_of_a_healthy_peer_wait_for_a_slot |
| test_peers | `test_a_segment_dropped_while_its_file_opens_is_not_kept_open` | ported | test_native_peers_seams::test_a_segment_dropped_while_its_file_opens_is_not_kept_open |
| test_peers | `test_recreated_pool_is_read_after_an_estale_reopen` | ported | test_native_peers_seams::test_recreated_pool_is_read_after_an_estale_reopen |
| test_peers | `test_the_first_32_pools_by_name_are_indexed_and_the_rest_counted` | kept | same test |
| test_peers | `test_a_later_copy_survives_an_earlier_del_on_a_reader` | kept | same test |
| test_peers | `test_two_processes_two_pools_cross_read` | kept | same test |
| test_peers | `test_churn_race_never_returns_wrong_bytes` | kept | same test |
| test_peers | `test_sigstopped_reader_misses_or_reads_the_right_bytes` | ported | test_peers::test_sigstopped_reader_misses_or_reads_the_right_bytes (its child built the Python PeerSet and patched peers.read_object; now it pauses the engine's segment pread through the I/O hook) |
| test_peers | `test_power_loss_under_a_reader_never_returns_wrong_bytes` | kept | same test |
| test_peers | `test_a_failed_peer_keeps_no_segment_open` | kept | same test |
| test_peers | `test_a_failing_close_of_one_peer_fd_still_closes_the_others` | ported | test_native_peers_seams::test_a_failing_close_of_one_peer_fd_still_closes_the_others |
| test_peers | `test_a_rebuild_whose_old_log_fails_to_close_follows_the_new_log` | ported | test_native_peers_seams::test_a_rebuild_whose_old_log_fails_to_close_follows_the_new_log |
| test_peers | `test_the_owner_lock_survives_a_reader_of_the_same_pool` | kept | same test |
| test_peers | `test_a_peer_of_another_format_fails_once` | kept | same test |
| test_peers | `test_a_lookup_miss_refreshes_peers_before_the_next_tick` | kept | same test |
| test_peers | `test_a_miss_storm_refreshes_each_peer_once_per_interval` | ported | test_native_peers_seams::test_a_miss_storm_refreshes_each_peer_once_per_interval |
| test_peers | `test_a_refresh_thread_that_cannot_start_leaves_the_peer_idle` | ported | test_native_peers_seams::test_a_refresh_thread_that_cannot_start_leaves_the_peer_idle |
| test_peers | `test_a_missing_super_is_looked_up_again_after_listing_its_dir` | ported | test_native_peers_seams::test_a_missing_super_is_looked_up_again_after_listing_its_dir |
| test_pool | `test_mixed_sizes_in_one_batch_roundtrip` | kept | same test |
| test_pool | `test_roundtrip_with_o_direct_on_a_disk_backed_dir` | kept | same test |
| test_pool | `test_existing_keys_are_skipped` | kept | same test |
| test_pool | `test_oversized_object_fails_the_whole_batch` | kept | same test |
| test_pool | `test_overlong_key_fails_the_batch_without_fencing` | kept | same test |
| test_pool | `test_load_requires_exact_length_and_fingerprint` | kept | same test |
| test_pool | `test_load_never_writes_past_the_object` | kept | same test |
| test_pool | `test_corruption_is_a_miss_and_self_heals` | kept | same test |
| test_pool | `test_truncated_object_is_a_short_read` | kept | same test |
| test_pool | `test_foreign_bytes_over_an_object_never_validate` | kept | same test |
| test_pool | `test_the_same_key_written_for_another_place_is_a_miss` | kept | same test |
| test_pool | `test_last_block_padding_is_zero_after_a_longer_tail` | kept | same test |
| test_pool | `test_delete_returns_indexed_keys_and_is_replayed` | kept | same test |
| test_pool | `test_own_reads_racing_stores_and_drops_never_return_wrong_bytes` | kept | same test |
| test_pool | `test_segment_size_follows_the_capacity` | kept | same test |
| test_pool | `test_segments_fit_the_objects_within_the_bounds` | kept | same test |
| test_pool | `test_capacity_too_small_for_the_streams_is_refused` | kept | same test |
| test_pool | `test_stores_go_round_robin_over_the_streams` | kept | same test |
| test_pool | `test_failed_write_seals_its_segment` | ported | test_native_pool_seams::test_failed_write_seals_its_segment |
| test_pool | `test_the_oldest_segment_drops_first_whatever_was_read` | kept | same test |
| test_pool | `test_deleted_space_returns_only_when_its_segment_drops` | kept | same test |
| test_pool | `test_two_owners_of_one_pool_never_mix_bytes` | kept | same test |
| test_pool | `test_a_live_owner_refuses_a_second_one` | ported | test_native_pool_seams::test_a_live_owner_refuses_a_second_one |
| test_pool | `test_mount_without_fcntl_locks_still_starts` | ported | test_native_pool_seams::test_mount_without_fcntl_locks_still_starts |
| test_pool | `test_o_direct_einval_is_refused` | ported | test_native_pool_seams::test_o_direct_einval_is_refused |
| test_pool | `test_unknown_format_version_refuses_to_start` | kept | same test |
| test_pool | `test_both_super_copies_torn_starts_an_empty_pool` | kept | same test |
| test_pool | `test_warm_restart_recovers_exactly_the_published_keys` | kept | same test |
| test_pool | `test_restart_with_another_capacity_and_streams_keeps_every_object` | kept | same test |
| test_pool | `test_start_writes_a_compacted_log_and_removes_what_it_does_not_name` | kept | same test |
| test_pool | `test_torn_last_log_block_loses_only_that_batch` | kept | same test |
| test_pool | `test_file_names_are_never_reused_across_restarts` | kept | same test |
| test_pool | `test_random_operations_match_a_model` | kept | same test |
| test_pool | `test_concurrent_stores_share_one_append` | ported | test_native_pool_seams::test_concurrent_stores_share_one_append |
| test_pool | `test_failed_group_append_fails_every_batch_and_starts_a_new_log` | ported | test_native_pool_seams::test_failed_group_append_fails_every_batch_and_starts_a_new_log |
| test_pool | `test_data_write_failure_fails_only_its_batch_in_a_group` | ported | test_native_pool_seams::test_data_write_failure_fails_only_its_batch_in_a_group |
| test_pool | `test_rotation_inside_a_group_append_keeps_every_key` | ported | test_native_pool_seams::test_rotation_inside_a_group_append_keeps_every_key |
| test_pool | `test_rotations_keep_every_published_key_under_concurrent_stores` | kept | same test |
| test_pool | `test_size_rotation_replaces_the_log_and_names_increase` | kept | same test |
| test_pool | `test_background_rotation_keeps_what_the_old_log_took_meanwhile` | kept | same test |
| test_pool | `test_a_full_log_finishes_the_background_rotation` | ported | test_native_pool_seams::test_a_full_log_finishes_the_background_rotation |
| test_pool | `test_a_failed_background_write_keeps_the_current_log` | ported | test_native_pool_seams::test_a_failed_background_write_keeps_the_current_log |
| test_pool | `test_close_during_a_background_rotation_removes_its_log` | kept | same test |
| test_pool | `test_background_rotation_sees_a_multi_key_delete_whole` | ported | test_native_pool_seams::test_background_rotation_sees_a_multi_key_delete_whole |
| test_pool | `test_a_failed_del_append_does_not_switch_to_a_log_that_has_the_key` | ported | test_native_pool_seams::test_a_failed_del_append_does_not_switch_to_a_log_that_has_the_key |
| test_pool | `test_no_put_is_acknowledged_once_a_background_switch_saw_a_later_owner` | ported | test_native_pool_seams::test_no_put_is_acknowledged_once_a_background_switch_saw_a_later_owner |
| test_pool | `test_close_while_a_background_rotation_starts` | ported | test_native_pool_seams::test_close_while_a_background_rotation_starts |
| test_pool | `test_a_failed_close_after_a_landed_super_still_stops_acknowledging` | ported | test_native_pool_seams::test_a_failed_close_after_a_landed_super_still_stops_acknowledging |
| test_pool | `test_append_error_recovery_does_not_wait_for_a_hung_background_write` | ported | test_native_pool_seams::test_append_error_recovery_does_not_wait_for_a_hung_background_write |
| test_pool | `test_failed_log_append_moves_to_a_new_log_without_the_batch` | ported | test_native_pool_seams::test_failed_log_append_moves_to_a_new_log_without_the_batch |
| test_pool | `test_failed_del_append_still_deletes` | ported | test_native_pool_seams::test_failed_del_append_still_deletes |
| test_pool | `test_a_rotation_failing_once_fails_its_batch_only` | ported | test_native_pool_seams::test_a_rotation_failing_once_fails_its_batch_only |
| test_pool | `test_stores_fail_until_a_rotation_works` | ported | test_native_pool_seams::test_stores_fail_until_a_rotation_works |
| test_pool | `test_a_super_write_that_landed_but_failed_loses_no_acknowledged_put` | ported | test_native_pool_seams::test_a_super_write_that_landed_but_failed_loses_no_acknowledged_put |
| test_pool | `test_data_is_never_synced_and_every_append_is` | ported | test_native_pool_seams::test_data_is_never_synced_and_every_append_is |
| test_pool | `test_a_size_rotation_keeps_the_batch_it_follows` | kept | same test |
| test_pool | `test_an_unlink_error_on_the_old_log_does_not_fail_stores` | ported | test_native_pool_seams::test_an_unlink_error_on_the_old_log_does_not_fail_stores |
| test_pool | `test_an_unlink_error_on_a_dropped_segment_does_not_fail_the_store` | ported | test_native_pool_seams::test_an_unlink_error_on_a_dropped_segment_does_not_fail_the_store |
| test_pool | `test_a_store_that_outlives_close_writes_nothing` | kept | same test |
| test_pool | `test_both_super_copies_torn_starts_above_every_epoch_on_disk` | kept | same test |
| test_pool | `test_discard_removes_only_the_current_entry` | kept | same test |
| test_pool | `test_a_later_copy_survives_an_earlier_del_on_replay` | kept | same test |
| test_pool | `test_a_malformed_log_refuses_to_start` | kept | same test |
| test_pool | `test_a_segment_with_a_store_in_flight_is_never_dropped` | kept | same test |
| test_pool | `test_failed_writes_count_only_what_they_placed` | ported | test_native_pool_seams::test_failed_writes_count_only_what_they_placed |
| test_pool | `test_a_long_enospc_keeps_every_published_object` | ported | test_native_pool_seams::test_a_long_enospc_keeps_every_published_object |
| test_pool | `test_close_does_not_wait_for_a_hung_log_write` | ported | test_native_pool_seams::test_close_does_not_wait_for_a_hung_log_write |
| test_pool | `test_a_store_that_outlives_close_drops_nothing` | kept | same test |
| test_pool | `test_a_superseded_owner_never_overwrites_the_new_super` | kept | same test |
| test_pool | `test_a_new_log_name_is_synced_before_super_names_it` | ported | test_native_pool_seams::test_a_new_log_name_is_synced_before_super_names_it |
| test_pool | `test_a_second_owner_in_this_process_is_busy_until_close` | kept | same test |
| test_pool | `test_concurrent_stores_of_one_key_publish_it_once` | kept | same test |
| test_pool | `test_a_key_whose_first_store_fails_is_acknowledged_by_nobody` | ported | test_native_pool_seams::test_a_key_whose_first_store_fails_is_acknowledged_by_nobody |
| test_pool | `test_a_batch_larger_than_the_free_space_stores_a_prefix` | kept | same test |
| test_pool | `test_used_bytes_never_exceed_the_capacity` | kept | same test |
| test_pool | `test_a_failed_segment_preallocation_leaks_no_fd` | ported | test_native_pool_seams::test_a_failed_segment_preallocation_leaks_no_fd |
| test_pool | `test_a_segment_dropped_while_its_file_opens_is_not_cached` | ported | test_native_pool_seams::test_a_segment_dropped_while_its_file_opens_is_not_cached |
| test_pool | `test_a_transient_super_open_error_does_not_leave_the_pool_owned` | ported | test_native_pool_seams::test_a_transient_super_open_error_does_not_leave_the_pool_owned |
| test_pool | `test_a_drop_is_never_reported_before_its_stores` | kept | same test |
| test_pool | `test_a_batch_whose_every_write_fails_leaves_no_segment_behind` | ported | test_native_pool_seams::test_a_batch_whose_every_write_fails_leaves_no_segment_behind |
| test_pool | `test_a_restart_that_cannot_read_the_newest_super_replays_the_previous_log` | kept | same test |
| test_pool | `test_stores_into_a_full_pool_always_make_room` | kept | same test |
| test_pool | `test_a_store_of_indexed_keys_only_drops_nothing` | kept | same test |
| test_pool | `test_a_superseded_owner_drops_nothing` | kept | same test |
| test_pool | `test_a_platform_without_o_direct_is_refused` | retired | retired: checks format.O_DIRECT unset, a platform the Rust engine (Linux only, where O_DIRECT exists) cannot run on; a filesystem refusing O_DIRECT is test_native_pool_seams::test_a_super_open_without_o_direct_is_refused |
| test_pool | `test_a_newest_super_whose_log_is_gone_falls_back_to_the_older_copy` | kept | same test |
| test_pool | `test_a_fallback_start_keeps_the_files_only_the_newer_log_names` | ported | test_native_pool_seams::test_a_fallback_start_keeps_the_files_only_the_newer_log_names |
| test_pool | `test_repeated_failed_super_writes_keep_at_most_one_unsettled_log` | ported | test_native_pool_seams::test_repeated_failed_super_writes_keep_at_most_one_unsettled_log |
| test_pool | `test_a_key_stored_twice_into_one_segment_is_listed_once` | kept | same test |
| test_pool | `test_a_segment_fd_that_fails_to_close_still_releases_the_pool` | ported | test_native_pool_seams::test_a_segment_fd_that_fails_to_close_still_releases_the_pool |
| test_pool | `test_a_stuck_commit_that_fails_after_close_still_releases_the_pool` | ported | test_native_pool_seams::test_a_stuck_commit_that_fails_after_close_still_releases_the_pool |
| test_pool | `test_a_drop_that_outlives_close_leaves_its_segment` | ported | test_native_pool_seams::test_a_drop_that_outlives_close_leaves_its_segment |
| test_pool | `test_a_drop_whose_owner_turns_out_superseded_leaves_its_segment` | ported | test_native_pool_seams::test_a_drop_whose_owner_turns_out_superseded_leaves_its_segment |
| test_pool | `test_two_stores_that_need_one_new_segment_drop_one` | ported | test_native_pool_seams::test_two_stores_that_need_one_new_segment_drop_one |
| test_pool | `test_an_error_closing_the_log_still_releases_the_pool` | ported | test_native_pool_seams::test_an_error_closing_the_log_still_releases_the_pool |
| test_pool | `test_a_super_open_without_o_direct_is_refused` | ported | test_native_pool_seams::test_a_super_open_without_o_direct_is_refused |
| test_pool | `test_a_store_fails_fast_while_no_log_can_be_started` | ported | test_native_pool_seams::test_a_store_fails_fast_while_no_log_can_be_started |
| test_pool | `test_a_start_survives_another_client_creating_the_pools_dir` | ported | test_native_pool_seams::test_a_start_survives_another_client_creating_the_pools_dir |
| test_pool | `test_the_objects_of_one_batch_are_written_at_once` | ported | test_native_pool_seams::test_the_objects_of_one_batch_are_written_at_once |
| test_pool | `test_run_all_returns_only_after_every_call_ended` | ported | rust: iopool.rs::run_all_returns_only_after_every_call_ended |
| test_pool | `test_run_all_returns_when_queued_calls_are_cancelled` | ported | rust: iopool.rs::cancel_queued_reports_cancelled |
| test_pool | `test_run_all_waits_for_running_calls_before_an_interrupt` | ported | test_native_pool_seams::test_run_all_waits_for_running_calls_before_an_interrupt |
| test_pool | `test_run_all_does_not_run_a_call_whose_submit_failed` | ported | rust: iopool.rs::a_call_whose_submit_failed_never_runs |
| test_pool | `test_an_empty_object_is_refused_before_anything_is_written` | kept | same test |
| test_pool | `test_sync_log_off_skips_the_append_sync_only` | ported | test_native_pool_seams::test_sync_log_off_skips_the_append_sync_only |
| test_pool | `test_sync_log_off_still_syncs_a_drop_before_its_segment_goes` | ported | test_native_pool_seams::test_sync_log_off_still_syncs_a_drop_before_its_segment_goes |
| test_pool | `test_load_first_limits_writes_only_while_reads_run` | ported | test_native_pool_seams::test_load_first_limits_writes_only_while_reads_run |
| test_pool | `test_load_priority_off_never_limits_writes` | kept | same test |
| test_pool | `test_closing_the_gate_fails_writes_waiting_for_a_slot` | ported | test_native_pool_seams::test_closing_the_gate_fails_writes_waiting_for_a_slot |
<!-- test-map:end -->

## 4. Design

### 4.1 Split

```
LMCache ── ManifestFsL2Adapter (adapter.py, unchanged surface)
             │                 keys → bytes, fmt fingerprints, LMCache result
             │                 types, listeners, event-fd objects, close order
           native.py           strict import and version check; OwnerPool/
             │                 PeerSet wrappers; log sink; pool guard;
             │                 read_pool (offline reader); errors.py: types
             ▼  PyO3 (abi3, CPython ≥ 3.11)
           lmcache_manifest_fs_native  (rust/manifest_fs_native)
             engine.rs   tasks, completion tables, miss counters, eventfds
             pool.rs     owner pool: placement, writes, group commit, rotation,
                         eviction, start/replay, fencing, own reads
             peers.rs    discovery, log tailing, peer index, validated reads
             format.rs   format 2 codec;  checks.rs  CRC-32, XXH3-128, BLAKE2b
             sys.rs      every syscall, through the test hook
             iopool.rs   named thread pools;  sync.rs  Event, timed locks
             log.rs      records to the Python loggers;  testing.rs  seams
```

The shell keeps what touches LMCache types and Python objects; the engine
does everything per object and per task without the GIL. Module and class
names, config fields and their errors, `help()`, exception types, status
keys, list order and cursors, miss-reason names and logger names are the
Python adapter's (R3). Three additions came with difference 14 (§6): the
config field `max_task_age_s`, the status key `expired_stores` and the
miss reason `expired`. `PoolBusyError`,
`PoolCorruptError` and `MountRefusedError` moved from `format.py` to
`errors.py` (re-exported by `adapter.py`), and `fmt_fingerprint` into
`adapter.py`, unchanged; `native.read_pool(pool_dir)` replaces replaying a
pool with `format.py` (the server e2e probe uses it). Until the swap a
Rust-specific shell, built only through a private constructor argument,
stood beside the adapter; the swap made it the adapter and removed the
argument.

### 4.2 FFI surface

`OwnerPool(root, pool_id, capacity_bytes, streams, write_threads, sync_log,
load_priority, guard)`, `PeerSet(root, own_pool_id, refresh_s, start,
max_reads, busy_wait_s, nudge_s, gate)` and `LoadFirst` mirror the Python
classes; `Engine(pool, peers, num_workers, io_threads, store_fd, lookup_fd,
load_fd, max_task_age_s)` takes encoded keys, buffer-protocol objects and
fingerprints. The pool reports index changes through the callbacks of
`set_on_stored`, `set_on_deleted` and `set_on_dropped` (K52) and gives the
live objects in place of the changes not reported yet through
`announce(cb)`; `OwnerPool.store`, `OwnerPool.read` and `PeerSet.read`
take an optional `deadline`, a `time.monotonic()` time (difference 14):

| call | does |
|---|---|
| `submit_store(skeys, objs, fps)` / `submit_failed_store(why)` | queue a store task / complete one as failed (prep error in the shell) |
| `lookup(skeys, n, failed)` | lookup task, completed before it returns |
| `submit_load(skeys, objs, fps, listener)` / `submit_failed_load(n, why)` | queue a load task (`listener.accessed(indexes)` reports its own hits) / complete one as failed |
| `pop_store()`, `query_lookup(tid)`, `query_load(tid)` | completions |
| `misses()`, `begin_close()`, `shutdown_and_wait(s)`, `stuck()` | status and close |

Errors map to the Python types: `ValueError`, `OSError(errno, msg[,
filename])`, `PoolBusyError`, `PoolCorruptError`, `MountRefusedError`; a
panic becomes `RuntimeError("manifest_fs native engine panicked: …")`.

### 4.3 Threads and the GIL

Thread pools by name, as in the Python engine: `lmcache-manifest-fs` (store
tasks), `lmcache-manifest-fs-own-load`, `lmcache-manifest-fs-peer` (task
threads, `num_workers` / `io_threads`), `lmcache-manifest-fs-read`,
`lmcache-manifest-fs-peer-read` (object reads), `lmcache-manifest-fs-write`
(object writes), `lmcache-manifest-fs-rotate` (background rotation),
`manifest-fs-refresh` (the peer loop), `manifest-fs-refresh-<pool>` (one per
peer) and `manifest-fs-discover`.

Calls that may wait (on the log, eviction, I/O or the load-first gate)
release the GIL; calls that take only leaf locks keep it. Native threads
take the GIL only to run a Python callback (listeners, the log sink, the
pool guard, test hooks).

### 4.4 Buffers and completion (R5)

A task takes a buffer export of each object (`PyObject_GetBuffer`,
`PyBUF_ND`, writable for loads) and keeps it until completion. A task's
completion is published, table entry first and then the eventfd write,
only after every read and write of its buffers returned; the engine never
touches them again. The exports go to a graveyard that the bindings empty
while holding the GIL. `close()` stops accepting tasks, waits at most
`CLOSE_WAIT_S` and raises `RuntimeError` if a task is still in the
filesystem; after `begin_close` no eventfd is written, so the shell closes
them.

### 4.5 I/O plan

The same syscalls in the same order as the Python engine: `O_DIRECT`
`pread`/`pwrite` of page-aligned buffers, `fdatasync` of the log per group
commit (`sync_log`), the super written to block `seq % 2` and synced,
`lockf` record locks (so owners of both engines exclude each other),
`ftruncate` preallocation, `unlink` of dropped segments and old logs. The
payload checks run in one fused pass over 4 KiB chunks (CRC-32 and
XXH3-128) instead of two passes. Changes to the I/O engine (io_uring,
batching) are deferred to tuning (phase 5) and are each kept only if they
win on the real devices.

### 4.6 Panics

`panic = "unwind"`. Every PyO3 entry point runs under `catch_unwind` and
returns `RuntimeError`; every engine thread catches a panic of its job and
turns it into that job's failure (a task fails, a peer refresh marks the
peer failed and is logged), so no panic crosses FFI or ends a worker
silently.

### 4.7 Test seams

Armed only by an explicit test call (`testing_set_io_hook`,
`testing_set_fault_hook`, `testing_set_constant`, `testing_set_journal`),
never by an environment variable or config; `native.py` clears them at
exit. Unarmed, a syscall's hook and a crash point each cost one relaxed
atomic load.

- **I/O hook** on every syscall (`open`, `close`, `pwrite`, `pread`,
  `fdatasync`, `fsync`, `ftruncate`, `stat`, `unlink`, `listdir`, `mkdir`,
  `lockf`, `thread_start`) and on named points (`commit:put|del|drop`,
  `encode_put:<key>`, `encode_drop`, `write_super:<log>`, `makedirs:<path>`,
  `log_block:<n>`, `kick:<pool>`). The hook returns nothing, or `("fail",
  errno)`, `("after", errno)` (the call runs, then fails), `("short", n)`,
  `("skip",)` (a write reports success without writing), `("then", fn)` or
  `("panic", msg)`; raising `OSError` fails the call before it runs.
  `tests/manifest_fs/native_seams.IoPlan` builds rules on it (fail, block,
  count, call).
- **Fault points**: the five crash points of `pool.fault_hook`
  (`store.after_data`, `store.after_put`, `rotate.log_written`,
  `rotate.background_written`, `drop.after_record`).
- **Journal**: the power-loss record of every write's pre-image and every
  sync, in the Python child's format.
- **Constants**: the test-settable constants of `pool.py`/`peers.py`; the
  test process forwards assignments of the Python names to them.
- **Live threads**: engine threads are listed from spawn to exit
  (`testing_live_threads`), since `threading.enumerate` cannot see them.

### 4.8 Packaging

`rust/manifest_fs_native` builds the engine wheel
`lmcache-manifest-fs-native` (maturin, abi3 for CPython 3.11 and later,
Linux x86_64, glibc 2.34 or later as built here). The plugin wheel stays
pure Python; the `manifest_fs` extra in `plugin.toml` requires the engine
at the exact version `native.py` checks on import (`ENGINE_VERSION`), and
there is no fallback, so a platform without an engine wheel cannot use the
plugin. CI builds the engine wheel from the checkout and installs through
`UV_FIND_LINKS` (`test.yml`, the `build` job of `package.yml`) or
`--find-links` (the `l2-e2e` job, from the `manifest-fs-engine` artifact).
The engine is not on PyPI: until it is, `verify-published` cannot install
the extra from the index. Publishing it (the PyPI project, a manylinux
build for older glibc, the release order with the plugin) needs maintainer
sign-off (brief §3.6).

## 5. Dependencies and licenses

Direct dependencies, pinned exactly in `Cargo.toml`; the rest are their
dependencies or build-time only (`Cargo.lock`). All are compatible with
Apache-2.0.

| crate | version | license | why |
|---|---|---|---|
| pyo3 | 0.24.2 | MIT OR Apache-2.0 | Python bindings |
| libc | 0.2.191 | MIT OR Apache-2.0 | syscalls |
| crc32fast | 1.5.6 | MIT OR Apache-2.0 | CRC-32 (zlib's) |
| twox-hash | 2.1.5 | MIT | XXH3-128 |
| blake2b_simd | 1.0.5 | MIT | BLAKE2b-16 key hash |
| arrayvec 0.7.9, cfg-if 1.0.5, once_cell 1.21.4, portable-atomic 1.15.0, memoffset 0.9.1, indoc 2.0.8, unindent 0.2.4, heck 0.5.0, proc-macro2 1.0.107, quote 1.0.47, syn 2.0.119, rustversion 1.0.23, pyo3-ffi/-build-config/-macros/-macros-backend 0.24.2, autocfg 1.5.1 | | MIT and/or Apache-2.0 | transitive or build-time |
| constant_time_eq | 0.4.2 | CC0-1.0 OR MIT-0 OR Apache-2.0 | transitive (blake2b_simd) |
| target-lexicon | 0.13.6 | Apache-2.0 WITH LLVM-exception | build-time (pyo3) |
| unicode-ident | 1.0.27 | (MIT OR Apache-2.0) AND Unicode-3.0 | build-time (syn) |

## 6. Differences from the Python engine

With no Python engine after the swap, each difference is either fixed, or
kept with a reason and, where the Python behaviour looks like a bug, the
user's decision (brief §8).

| # | Difference | Status |
|---|---|---|
| 1 | Log records from Rust code carry `native.py` as their pathname and line, and their `exc_info` is `NativeEngineError(text)` instead of the original exception and traceback. Logger names and messages are the Python engine's. | kept: no Python exception exists to attach |
| 2 | A load task with an object the shell cannot prepare (no buffer export) failed as a whole; the Python engine misses only that key when the task has more than one. | fixed: such an object is an `error` miss of its key only (K37); `test_a_load_misses_only_the_objects_it_cannot_read_into` passes on both the Rust engine and `9cd404b` |
| 3 | File names with non-ASCII digits are not taken for segment or log names, and names that are not UTF-8 are skipped; the Python engine's `\d` and `int()` accept Unicode digits. | open: looks like a Python bug; ask |
| 4 | A start whose new epoch would pass 2^32 - 1 fails with `ValueError("epoch out of range for the format")`; the Python engine fails encoding that super, with `struct.error`. | open: looks like a Python bug; ask |
| 5 | Engine threads do not appear in `threading.enumerate()`; tests use the live-thread registry (§4.7). | kept: not part of the contract |
| 6 | The tests' "super write that landed but then failed" is injected as a failing `fdatasync` of the super. | test seam only |
| 7 | If the close-time shutdown and wait raises (a panic turned into `RuntimeError`; the Python executors' shutdown does not raise), the cleanup steps (K76) still run and the error propagates, so the pool is released. | kept: an error path only the Rust engine has; `test_close_releases_the_pool_even_if_the_engine_shutdown_raises` |
| 8 | A superseded owner read `super` only before naming a new log, so until its next log switch an eviction could commit a DROP and unlink a segment its successor had replayed; the successor's keys in it then missed (K28, K103). The owner now also reads `super` before a DROP commits: if a later epoch is there it is superseded, the DROP is not committed and the file stays. The window between the read and the write remains. | fixed (`251fc05`): P:test_a_zombie_finds_its_successor_before_a_drop |
| 9 | Readers accepted what no writer produces: a PUT of zero length, with an unaligned offset or with an extent past 2^63, a stored key that does not hash to its key hash, a `super` naming a log of another epoch or nonce (or a path), and non-canonical `seg.`/`log.` file names (K82, K85, K87, K99, K116). These are now refused as malformed, so a damaged or foreign pool fails closed; a running owner that finds such a `super` copy before a DROP or a log switch fails that commit as an I/O error and publishes and removes nothing. What owners write is unchanged (format 2). The oracle changed with it (V21): `golden/fuzz.json` and the one non-canonical name in `golden/format2.tsv` were made again with the fixed `format.py` (`e07e629`, on `9cd404b`, not in this tree), and `fuzzgen.py` now also generates PUTs and supers an owner writes, so the accept paths are still fuzzed (`golden/inputs.py`). | fixed (`5e3b83d`): Rust `format::tests::names_and_entries_no_writer_produces_fail_closed`; P:test_a_malformed_super_fails_a_drop_closed; test_native_format (accepted PUTs and supers are reached) |
| 10 | Stores, deletes and drops made before `set_backend_identity` were reported as they happened and counted again by its announcement of the live objects, so usage could exceed what the pool holds (K45, K47, K58). The adapter now reports nothing before the identity is set; the one announcement stands for that period. | fixed (`704c602`): A:test_changes_before_the_identity_are_counted_once |
| 11 | A log read doubled its size without a bound while every block was valid: replaying a long log allocated up to twice its size, and a read beyond 0x7ffff000 bytes returns short, which ends a replay, so a restart replaying a log larger than 2 GiB lost the entries past it (K99, K105). Reads double up to `READ_MAX_BLOCKS` (2048 blocks, 8 MiB; a constant tests may set, K131). | fixed (`445d256`): test_native_pool_seams::test_read_blocks_bounds_each_read_and_reads_the_whole_log |
| 12 | Notification order and listener errors (K21, K51 to K53, K56): index changes are queued under the index lock and reported in order, deletes and self-heals through `on_deleted` (new; the load listener's `deleted` callback is gone); the announcement of recovered objects takes its snapshot in place of the changes not reported yet (`OwnerPool.announce`), so a store or delete in flight when the identity is set is counted once; a report that raises is logged and fails no operation. | fixed (`f0ee688`): P:test_a_delete_is_never_reported_before_the_store_it_undoes; P:test_a_failing_callback_fails_no_operation_and_loses_no_report; A:test_a_delete_during_a_store_is_reported_after_it; A:test_a_store_in_flight_at_the_identity_is_counted_once; Rust `sync::rlock_tests` |
| 13 | A store that found the pool full evicted unless a segment had dropped since its failed placement (K27). Room also comes back when another store's failed batch seals its segment or removes the empty segment it left; the store now places again then too, instead of dropping a published segment it did not need to. | fixed (`315761b`): test_native_pool_seams::test_room_a_failed_store_gives_back_is_used_before_evicting |
| 14 | L1 buffer lifetime (K79): LMCache holds a task's L1 buffers for a TTL (read 300 s for stores, write 600 s for loads) and may reuse them afterwards without telling the adapter; a store that ran later published whatever the buffers then held under its keys, with checks that match, and a load wrote into another object's buffer. A task's age now counts from submit against `max_task_age_s` (a new config field, default 240; K5, K9). A store past it publishes nothing and seals the segments it placed into; one that starts past it places, drops and writes nothing; both count in `expired_stores` (a new status key after `sealed`; K73). Each read into L1, own or from a peer, checks the age right before it is issued and misses with the new reason `expired` (K37); a peer read that expired tries no further peer. `sync::monotonic()` is `CLOCK_MONOTONIC` itself, so a deadline taken with Python's `time.monotonic()` compares with it. Numeric config fields refuse NaN and infinity (K4, K5). Not covered: one read into L1 blocked longer than the margin, and buffers LMCache frees before the TTL (shared-l2.md §10). | fixed (`86daf3c`): A:test_a_store_that_outlives_its_buffers_publishes_nothing; A:test_a_load_past_its_task_age_leaves_l1_untouched; test_native_pool_seams::test_a_store_past_its_deadline_drops_and_writes_nothing, ::test_a_store_expiring_after_placement_leaves_no_capacity_held, ::test_a_read_past_its_deadline_leaves_dst_untouched |

Differences 8 to 14 are defects of the `9cd404b` engine that the port had
carried over: seven fixes by Daegyu Han (PR 14 review), taken by
cherry-pick on the user's word, 2026-12-03. Where a K row of §2 says
otherwise, the difference holds; K21, K51 to K53 and K56 are rewritten to
it. The same fixes for the Python engine are at `e07e629` on `9cd404b`,
outside this tree.

### Open questions (brief §8)

Python behaviours that look like bugs, or that conflict with the brief.
Until the user decides, the Rust engine keeps the Python behaviour.

1. Decided, difference 12: a stored listener that raised after a store was
   published made the task report failure, as LMCache's
   `_notify_keys_stored` calls listeners unguarded, inside `pool.store`.
   Such a report is now logged and loses no result (K56), as the brief
   asks ("a raising listener loses no result").
2. An owner superseded during a background rotation keeps `log_error`
   None, so `is_healthy` stays true while every store fails (K59).
3. A listener registered before `set_backend_identity` gets the recovered
   keys twice (K48); LMCache sets the identity first.
4. Differences 3 and 4 above (Unicode-digit file names; epoch overflow
   raising `struct.error`).
5. After a restart, evicting or deleting keys recovered from disk logs
   LMCache's `L2 adapter byte accounting underflow` warning: the deleted
   sizes are reported to the base class, which never counted the
   recovered keys. Both engines do it (seen with `9cd404b` and this
   engine on the same pool, §7).

## 7. Results

Functional, on one host (8x RTX PRO 6000, `nvme3n1` xfs at
`/mnt/nvme3p2/l2bench`), with the wheels built from the swap branch. No
performance comparison yet; device ceilings (fio, `O_DIRECT`) are in
`results/phase1/fio`.

Every run below is of `8372d36`, before differences 8 to 14 (§6). None was
repeated on this host with them. For that tree Daegyu Han reports the
build and `pytest tests/manifest_fs` passing on aarch64 (319 passed; PR 14
review).

| Run | Result |
|---|---|
| `pytest tests/manifest_fs` (`/dev/shm`) | 301 passed (in the copy `verify_package` runs, the 2 checks of the checkout skip) |
| `cargo test --release --no-default-features` | 15 unit and 1 golden-vector test passed |
| `.github/e2e/manifest_fs` from a staging directory, installed wheels, in the vLLM and the SGLang environments | 2 passed in each (store, clear L1, retrieve with identical checksums; cross-server retrieve) |
| vLLM 0.34.0, Qwen3-0.6B, `LMCacheMPConnector`, prefix caching off, LMCache MP server 0.5.10.dev15, chunk 256 | 8 prompts of about 1450 tokens: cold stores 40 chunks (40 objects on disk, read back by `native.read_pool`); after L1 is cleared all 40 load from the pool, 0 misses; a new server on the same pool recovers 40 objects in 16 segments and loads all 40; greedy answers over KV from the pool equal those over the same KV from L1 |
| SGLang 1.0.0, same model and server, `--enable-lmcache`, radix cache flushed before each phase | the same: 40 stored, 40 loaded after L1 is cleared and after a restart, 0 misses, answers equal the L1 control |
| Rollback, one host, through the adapter (6 MiB pools, logs rotating every 4 blocks, 64 KiB objects): the Rust engine writes pool `clean` (200 keys, evictions, deletes, closed) and pool `crashed` (120 keys, killed without close); the `9cd404b` Python engine reads them, then appends 64 keys to `clean`; the Rust engine reopens it | the Python engine lists the same live keys (34 and 76) and loads every one byte-identical, as owner, after recovering the killed pool, and as a peer; the Rust engine then lists the same 58 live keys and loads them all, as owner and as peer |

Greedy answers over cached KV differ from the cold run on 3 of 8 prompts
with vLLM and with SGLang, identically with KV from L1 and from the pool:
a prefill over cached KV runs other kernel shapes than one full prefill. The serving
and rollback harnesses are not part of this tree.

## 8. Rule table

Corrections and the rules they became (`PR_VALIDATION_RULES.md` V51, V52).
Read at the start of every session and before raising a PR.

| Rule | Enforced by | From |
|---|---|---|
| No engine param, environment variable or import fallback | `tests/manifest_fs/test_one_engine.py` (no Python engine module; an `engine` field selects nothing; the extra pins the version the shell checks; a missing or other engine fails at import) | user, 2026-12-03: "remove python fallback" |
| Every test function is in the map as kept, ported or retired; the map in this file equals the code's | `tests/manifest_fs/test_engine_map.py` | brief Phase 0, V23 |
| Every `unsafe` block has its own SAFETY comment | `clippy::undocumented_unsafe_blocks = "deny"` in `Cargo.toml` | Q1 |
| `Event::set` releases every waiter present, as `threading.Event` does | Rust test `sync::event_tests::one_set_releases_every_waiter_even_if_one_clears_first` (fails on the old loop, passes on the fix) | hang found in the full run, 2026-12-03 |
| A test that waits on threads synchronizes on their state, never on a sleep, and fails on a timeout instead of hanging | the same test (waits until both threads are inside `wait`; `recv_timeout`) | that test hung once with a 1 ms sleep, 2026-12-03 |
| The shell's fingerprint cache never merges two layouts | `test_native_format::test_the_cached_layout_fingerprint_is_format_py_s` | R1 |
| A kept test patches nothing the engine cannot see (Python `os`, `fcntl`, the format helpers); such a test is ported to the I/O hook | `test_engine_map::test_no_kept_test_patches_what_the_engine_cannot_see` | 14 such tests were mapped as kept (12 found before the swap, 2 at it), 2026-12-03 |
| A crash test shows that its crash point was reached | `test_native_crash_seams::test_crash_at_each_ordering_step_reaches_its_point` | `test_crash_at_each_ordering_step[rotate.log_written-rotate]` passed without reaching it, 2026-12-03 |
| A crash child that dies on an engine thread stops its main thread before it prints what must survive | `manifest_fs_helpers.POWER_CHILD` (`gate()`); 80 runs of the case that failed 1 in 40 | engine calls run without the GIL, so the main thread's next delete could land after the snapshot, 2026-12-03 |

## 9. PR series

The order of `PR_VALIDATION_RULES.md` V2; each PR at most 1500 changed
lines (V5), a draft, raised only with the user's word.

| Step | PR | State |
|---|---|---|
| 0 | `tools/pr_gate`, the differential harness (lanes `ref`, `cand`, `aa`, `product`; channels), these two rule files | rule files written; gate and harness not built |
| 1 | the engine boundary inside the adapter, the Python engine behind it; the fault API with its Python side; the ported tests on it, green on Python | not started |
| 2 | format and checksums, golden vectors, decoder fuzz | committed locally |
| 3–6 | reader; owner data path; rotation, eviction, start, fencing; the whole engine behind the boundary | committed locally as one series, to be re-cut into PRs within budget |
| swap | wire the adapter to Rust, delete the Python engine, its coupled tests and `format.py` (V45 checklist) | built and committed locally on `manifest-fs-rust-swap`; not raised: it waits for the gates in §1 and the user |
