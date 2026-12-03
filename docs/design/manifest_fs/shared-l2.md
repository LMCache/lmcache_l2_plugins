# manifest_fs: a shared L2 namespace on a POSIX distributed filesystem

Design of the `manifest_fs` plugin (`lmcache_l2_plugins/manifest_fs/`). User-facing
setup is in the plugin README.

## 0. Premise

- A KV object is immutable and recomputable: one storage key names one byte
  string under one model and serde config (LMCache keys hash the token
  prefix), and a lost object is a recompute.
- So discovery delay, misses, duplicate copies and losses after failures are
  acceptable. **Returning bytes that are not the object stored under the
  requested key is not.** That is the only safety property (S), and every
  mechanism below either serves S or is there for liveness.
- Weight updates under unchanged keys (RL training) break the first point;
  §10 covers them.

## 1. Scope

- One namespace `root` on a POSIX DFS. Every LMCache MP server owns one pool,
  is its only writer, and reads every other pool directly. No RPCs between
  servers, no core changes, Python only (`isal` optional for a faster CRC).
- Not a replacement for `fs_native` on a node-local disk.

### 1.1 Why a separate adapter

The file tiers that can sit on the same DFS are `fs_native` and the NIXL store
adapters (LMCache dev: `fs/connector.cpp`, `fs_native_l2_adapter.py`,
`nixl_store_l2_adapter.py`, `nixl_store_agents/file_dynamic_nixl_store_agent.py`):

| | fs_native | nixl_store (pool mode) | nixl_store_dynamic | manifest_fs |
|---|---|---|---|---|
| Sharing between servers | any server reads any key: the path comes from the key | none: the index is in process memory and each start creates new files | as fs_native | each server owns one pool and reads the others through their manifests |
| Index and metadata | the directory is the index: `stat` per exists, create + rename per store, open + close per load | in-memory dict, lost on restart | the directory is the index, plus a NIXL file registration per object | in-memory index from tailing each pool's manifest; no metadata calls on store, load or lookup; survives restarts |
| Consistency | write-once files published by rename | one process | as fs_native | write-once segments published by a manifest record; every read validated (§5) |

In `fs_native` and `nixl_store_dynamic` the namespace is the index, so every
store, load and exists is a filesystem metadata call and cross-client
visibility follows the client's metadata caches. Avoiding that needs a second
on-disk format with its own index and validated reads: a second adapter
behind one name. `nixl_store`'s pool mode avoids per-key files but is a
single-process tier, and sharing it would tie a POSIX DFS tier to NIXL.

### 1.2 What it costs

| cost | size (one host, NFS 4.2 knfsd on tmpfs, 4 stores in flight; §12) |
|---|---|
| CRC on every store and load | the main client CPU cost: 83 to 90 % of the CPU difference to `fs_native` at 16 MiB objects, 64 to 73 % at 4 MiB; client CPU per GiB is 1.3 to 2.0x `fs_native`'s |
| Manifest polling | `N x (2 x min(N, 16) + 1)` small reads per `refresh_ms` over N servers |
| Whole-segment FIFO eviction | L2 token hit rate 0.1 to 1.8 points below per-object LRU, up to 3.6 with 8x larger segments (simulation, §7) |
| One synced 4 KiB manifest append per group commit | within noise on NFS 4.2 and GlusterFS |
| Copies | one per owner, no dedup |

## 2. LMCache integration

- `shared: true` on the outer `type: plugin` entry sets the tags to
  `(STORAGE, REMOTE)`; one shared plugin per fleet (every plugin reports the
  backend name `"plugin"`).
- The pool evicts by itself (§7): the adapter declares `max_capacity_bytes = 0`
  to LMCache, so no eviction controller drives it, and reports dropped keys
  with `_notify_keys_deleted`. `delete()` (coordinator or controller) removes
  own keys at once; their bytes stay until their segment drops.
- Each owner sees only its own loads as hits; remote hits are invisible to it.
  The same key may be stored in several pools.

## 3. Layout

```
<root>/pools/<id>/lock                  empty; the owner's fcntl lock (readers never open it)
<root>/pools/<id>/super                 two 4 KiB copies: version, seq, epoch, nonce, log name
<root>/pools/<id>/seg.<e>.<nonce>.<n>   segment files, preallocated, each byte range written once
<root>/pools/<id>/log.<e>.<nonce>.<n>   manifest: sealed 4 KiB blocks of PUT, DEL, DROP records
```

- `<e>` is the owner's epoch (previous + 1 at every start) and `<nonce>` a random
  63-bit number of that start, so no segment or log name is ever used twice,
  even by two owners of one pool that started at the same epoch.
- Object: its payload alone, one `pwritev(payload[:aligned], tail bounce)`,
  padded to 4 KiB; the PUT carries two checks of it, both bound to its
  identity M = (segment, offset, key hash, length, layout fingerprint): CRC32
  seeded with M, and XXH3-128 of M followed by the payload. With no header in
  front, a payload whose size is a multiple of a filesystem's I/O unit (a 4
  MiB RADOS object, a 1 MiB rsize) starts and ends on unit boundaries when the
  objects before it in its segment do too (segments start at offset 0); a
  4 KiB header made every such object span one more unit (format 1: CephFS
  4 MiB loads 34 % below fs_native, 14 % without the header, across nodes).
- Every super and log block ends with a CRC, so torn or unwritten (zero)
  metadata blocks are invalid (objects are checked as a whole, §5). A log block also carries the epoch and nonce of
  the start that wrote it and its block number; a start rewrites its log
  only by naming a new one in `super`, and an old log is never appended to
  after a failed append, so a block of another start or position is invalid.
- Segment size: `capacity / 128`, clamped to [64 MiB, 1 GiB], at least four
  objects of the size being stored and at most `capacity / (streams + 2)`.
  `streams` segments (one per I/O worker) are open for appends at once; objects
  go round-robin, because a server may serialize writes to one file (§12: a
  single open segment cost 28 % of store throughput on knfsd).

## 4. Store

1. Place each object of the batch at the next offset of the next open
   segment (under the pool lock; no allocator, no free list).
2. Compute the payload's two checks and write the object. A failed or short
   write **seals** its segment: nothing new is placed in it (objects already
   placed there still finish), the failed object is not published, and the
   segment counts only the bytes placed in it, so failed stores do not use
   up the capacity.
3. Append PUT records for the written objects and `fdatasync` the log, one
   append for every batch waiting (group commit). `sync_log: false` skips
   that sync (a cache can recompute what it loses): an acknowledged store
   then survives an owner crash, as its bytes reached the server, but a
   storage server crash or power loss may keep only a prefix of the log;
   a torn or lost block stops replay and readers there, so each entry is
   kept or lost whole and S is unaffected. Rotation, the super and the
   directory are synced either way. (RWF_DSYNC was tried and
   dropped: the Linux NFS O_DIRECT path and FUSE can report such a write as
   done without a failed sync, and a refused flag is no proof that nothing
   was written.)
4. Index the objects; the store is acknowledged.

Data is never synced: a reader that sees a PUT before the data landed reads
bytes that fail the checks (a miss, §5), and a power loss under a synced PUT
leaves a key whose first load fails and deletes it. A failed log append is
never followed by another append to that log (its next block may have
landed): commits try to start a new log, at most once a second, and fail
until one is written (§8); while that fails, stores fail before writing any
data. The log is preallocated to 8x its compacted start (at least 4096
blocks) and then rotated: a compacted log of the live index is written under
a new name and named in `super` (§4.1).

### 4.1 Log rotation

A compacted log holds one PUT per live key, so writing it takes time
proportional to the live set (about 1 s for 300k keys on a local NVMe disk,
seconds at millions). Done under the log lock, it stalls every store's
commit for that long. So from `BACKGROUND_ROTATE_KEYS` (4096) live keys on,
the commit that takes the log past 3/4 of its size starts a rotation thread
and returns:

1. **Start** (log lock held, the commit's PUTs already indexed): name the next
   log `L'` and its `super` (`seq + 1`), and copy the index and the segment
   order under the pool lock (a C-level dict copy: about 21 ms at 1M keys).
   From here every append to the current log `L` that succeeds is also kept
   in memory, in order (the catch-up list).
2. **Write** (no log lock; stores keep appending to `L`): pack the copy's
   PUTs, oldest segment first, `LIVE_CHUNK` records at a time (yielding the
   GIL between chunks), write `L'`, preallocate it, `fdatasync` it and the
   directory.
3. **Switch** (log lock held): append the catch-up list to `L'` and
   `fdatasync` it; reread `super` (a later epoch: stop, as in §8); write and
   sync `super` naming `L'`; append to `L'` from now on. This holds the lock
   for one small write, two syncs and the `super` write.

The copy is the index at one instant, as a synchronous rotation reads it:
every PUT appended so far is indexed (they are indexed under the log lock),
and a delete or drop takes all its keys out of the index at once, so the
copy has all or none of them, also while its DEL or DROP still waits for
the log. `L'` is then the copy followed by every record `L` took after it,
in `L`'s order. A delete or drop that was out of the index but not yet
appended at step 1 is applied early, whole, as in a synchronous rotation.
(A read of the index in chunks without one copy was tried first: it could
see one key of a multi-key delete and not the other, a state no prefix of
the log produces.) A segment dropped during step 2 has its DROP in the
catch-up list, so its file is unlinked only after a synced DROP in `L`,
and `L'` drops it too.

A commit that finds `L` full while step 2 runs waits for the write, then
does step 3 itself, so `L` is never appended to past its size and the work
is not repeated; if the write failed it rotates synchronously as below. A
failed write removes `L'` and leaves `L` current, with no `log_error`; the
next try is at least `ROTATE_RETRY_S` later. A failed step 3 is handled as a
synchronous rotation's (§8: removed before naming; kept as unsettled and
`log_error` after a failed `super` write). After a failed append
(`log_error`) `L'` is removed, not named: the failed batch may be a DEL
whose key is out of the index but still in `L'`'s copy; the recovery
rotation does not wait for `L'` (its write may hang), copies the index
again and rotates at once, and the thread removes `L'` when it ends. A
failed `super` write records `log_error` and the unsettled log before it
closes `L'`, so a failing close cannot skip them. A switch that finds a later epoch in
`super` marks the owner superseded, and from then on no commit is
acknowledged (its records would go to a log nobody follows). `close()` waits
up to `CLOSE_LOG_WAIT_S` for the thread (`_bg` is set only after the thread
started), which stops at its next chunk; a thread that ends after `close()` removes `L'`, which nothing
names. Smaller pools, the start and rotations after an error do steps 1 to 3
in one go under the log lock.

*Crash ordering.* `super` names `L'` only after all of `L'`, the compacted
part and the catch-up, is synced and its name is durable; until then
`super` names `L`, which holds every acknowledged record, and the next start
replays `L` and removes `L'` like any log it does not name. After the
`super` write, `L'` holds every acknowledged record: PUTs and DELs before
step 1 through the index, later ones through the catch-up list (synced
there even with `sync_log: false`). Readers follow `super` and read `L'`
from block 0, as for any rotation. Tests crash at `rotate.background_written`
(after step 2) and `rotate.log_written` (after the catch-up is synced,
before `super`), and simulate power loss at both.

*Cost* (`tools/manifest_fs_matrix/rotbench.py`, ext4 on NVMe, 1-block
objects, 4 threads storing batches of 32, 2 cores of a loaded host; store
p50 9 to 11 ms):

| live keys | synchronous: rotation under the lock / overlapping stores max | background: index copy + locked switch / write / overlapping stores p50, p99 |
|---|---|---|
| 300k | 1.08 s / 1.33 s | 7 + 6 ms / 0.64 s / 11 ms, 38 ms |
| 1M | 3.5 s / 4.3 s | 21 + 8 ms / 2.4 s / 11 ms, 42 ms |

Stores overlapping the write are slower because the packing competes for
the GIL; it buckets keys only (bytes), as a tuple per key made the cyclic
garbage collector rescan millions of objects (p99 200 to 440 ms). That
collector, scanning the index itself, still pauses single stores (170 ms
at 300k keys, gone with `gc.freeze()`; up to about 540 ms at 1M), with or
without a rotation.

## 5. Validated read and why S holds

Accept a read only if it returns `alloc` bytes and both checks of the payload,
computed with the identity M the index entry names, equal the entry's.

*Argument.* An entry names segment s, offset o and length n. The byte range
[o, o + n) of s is written once, by the start that s's name carries,
before its PUT exists, and never again: placement only moves forward, a sealed
segment is never written, a restarted owner never appends to an old segment,
and names are never reused. So any version of those bytes a read can return is
either that object's bytes or bytes that were never a complete write of them:
zeros, a hole, a partial or late write, a reader-side stale cache, a stale
replica, corruption, or another object's bytes. Where those bytes differ from
the object's (a hole read before an all-zero payload landed equals it, and
returns the right bytes), they fail the checks unless both collide: CRC32 detects every error burst up to 32 bits in
the payload, and XXH3-128, prefixed with M, makes any other accidental
difference (a zeroed or torn block, a whole foreign object) pass with
probability about 2^-128 in the model of an ideal 128-bit digest. Neither
check suffices alone. XXH3 is not ideal: where a lane's input matches its
secret in the low 32 bits, its multiply term vanishes, and two bit flips in
such lanes of one block can cancel; the CRC detects every error of up to
three bits. A CRC32 alone passes a whole foreign object with probability
2^-32 per read, which a fleet reaches. The bound
is for accidental damage only: a writer that crafts payloads for a known M
can make both match (§10: neither check is a MAC). If s was dropped, the read
fails (ENOENT, ESTALE) or returns s's bytes through a held fd; a handle that
came to refer to another file returns bytes written for another M, which
fail the checks. Hence S, with nothing assumed of the filesystem's
visibility, ordering or locking. Format 1 carried a 4 KiB header per object
instead of binding M into a 128-bit digest; a pool of another format version
is refused at start in both directions (a format 1 owner refuses a format 2
pool, and the reverse), and a reader fails such a peer once. The super's
magic is kept across formats, so its copies are never taken for absent ones
and the pool's files never for leftovers.

What validation costs is the two checks (§1.2; XXH3 is faster than the
CRC: 36 and 48 GiB/s per core for 4 MiB on aarch64). They are kept deliberately:
dropping it (and syncing data before the PUT instead) would make S depend on
an honest `fdatasync`, no reader-side caching and no stale replicas, which
GlusterFS with default volume options, AFR heal windows and lying device
flushes all violate; §11.

Own reads are validated the same way; an own object that fails with `short`
or `crc` is deleted (self-heal).

### 5.1 Loads first

A load is on a request's critical path; a store is not. On one filesystem's
bandwidth, `io_threads` object writes in flight queue the loads behind them
(pNFS, 16 batches in flight per instance: load p50 30 to 210 ms). While any
object data read runs (own or peer, not the wait for a peer slot), at most
`io_threads / 8` (at least 2) object writes run at once; stores keep going.
Writes already running finish; closing the pool fails writes still waiting
for a slot. Loads of own keys also run on task threads of their own, never
behind store tasks. `load_priority: false` turns the limit off.

## 6. Readers

- **Discovery:** readers list `<root>/pools` on a separate thread every 10
  ticks; a pool is its directory. A pool directory an operator removes stays
  indexed until the reader restarts (its reads then miss).
- **At most 32 indexed pools:** the first 32 found other than the reader's
  own (by name at the first listing, then in the order they appear); later
  ones are counted (`peers_not_indexed`). A stopped pool keeps its slot and
  its objects stay readable until its segments go.
- **Refresh** (every `refresh_ms`, at most 16 peers per tick, round-robin):
  read `super`; if its `(epoch, seq)` is older than the newest followed (a late
  write of an older start), ignore it; if the log name changed, read the new
  log from block 0 into a fresh table and swap; else read the new blocks to the
  first invalid one and apply them (PUT adds; DEL removes the entry it names,
  so it cannot remove a later copy of the key; DROP removes the segment's keys
  and closes its fd, since an unlinked file holds space while open). A
  malformed valid block fails that peer until its owner writes a newer
  `super`. Malformed means anything no writer produces: an unknown record,
  a key past the block end, a PUT of zero length, an unaligned offset or an
  extent past 2^63, or a stored key that does not hash to its key hash. A
  `super` naming a log of another epoch or nonce, and file names other than
  the canonical `seg.`/`log.` names, are refused the same way. A pool directory removed and recreated under the same id is
  picked up by readers that get ESTALE (NFS) or restart; others keep missing
  its keys.
- **One refresh thread per peer.** The tick kicks up to 16 idle peers, waits
  for them at most `refresh_ms` and skips a peer whose last refresh has not
  returned, so a peer whose files block (a partitioned owner's caps, a hung
  `hard` mount) delays only itself.
- **Refresh on demand.** A lookup that misses any key sets an event; the
  refresh loop wakes and kicks every idle, non-failed peer whose last
  refresh started more than `miss_refresh_ms` ago (default 20), through the
  same per-peer thread as the tick. The lookup only sets the event and never
  waits, so the miss is still a miss and the keys a peer has just published
  are found by the next lookup instead of after the next tick. Misses
  within `miss_refresh_ms` of the last such pass do nothing, so a miss
  storm costs at most one refresh per peer per `miss_refresh_ms`; an idle
  fleet keeps the `refresh_ms` polling only. A refresh that finds nothing
  new reads the super and one log block.
- **Peer reads** run on their own executor (loads of own keys only never use
  it): at most `io_threads - 1` reads (at least 1) run on one peer; a further
  read waits up to 1 s for a slot and then misses (`busy`); after such a
  timeout the peer counts as stalled and its reads at the cap miss at once
  until one of its reads returns. Loads of a busy but healthy peer therefore
  queue rather than miss, and one hung pool leaves a thread for the others
  and holds no thread per key, but two hung pools, or `io_threads = 1`, can
  take every peer thread. The objects of one store batch, and the keys of
  one load task, run in parallel; the batch is published, and the task
  completes, only after every one of them returned; own stores and own loads keep running either way. A load task
  holds own and peer keys together when any of its keys is a peer's, so a
  hung peer can delay the own keys of that task. A peer whose log fails to
  parse is closed: its keys miss and its segment fds are released until its
  `super` changes.
- Peer files are opened read-only (no write caps held by readers). The index
  stores one packed entry per key (about 170 bytes).
- A new log is applied to the fresh table one block at a time, as it is
  parsed. Parsing the whole log first left its records' memory, about 400
  bytes per entry, with the allocator after they were freed
  (`tools/manifest_fs_matrix/indexmem.py`: 595 instead of 212 bytes of RSS
  per entry).

## 7. Eviction

- When a store needs a new segment that would take the pool above
  `capacity`, the oldest segment that is neither open nor being written is
  dropped first (one at a time): DROP is appended, the owner closes its fd
  and unlinks the file, and the dropped keys are reported to LMCache. The
  file is unlinked only if the DROP was published and no later start owns
  the pool (else a restart reclaims it). A drop happens before the new
  segment is written, so on a full filesystem a drop can still be followed
  by an ENOSPC store. If no
  segment can drop (all are in use by stores), the objects that do not fit
  fail the task; LMCache retries them later. A batch of keys that are all
  stored already drops nothing.
- Index changes are reported to LMCache in the order they happen: each
  store, delete, self-heal and drop queues its keys as it changes the index,
  and the queue is reported in order before the call returns (a store before
  its segments can drop). So LMCache never sees a key deleted or dropped
  before its store, and usage follows the index.
- A store that finds the pool full places again, instead of dropping, when
  room came back meanwhile: a drop, or a failed batch of another store that
  sealed its segment or removed the empty segment it left.
- This is FIFO at segment granularity, and hits do not keep an object. In a
  trace simulation of 4 servers with random routing (simulation script and
  results in the PR; Mooncake toolagent and conversation, Bailian traceA and
  coder; L2 capacity 5 to 40 % of the unique chunks), its L2 token hit rate
  was 0.1 to 1.8 points below per-object LRU with segments of 32 chunks, and
  up to 3.6 points below with segments of 256 chunks (fewer per pool). Copying objects hit since they
  were written forward before a drop brought it within -0.28 to +0.15 points
  at 60 or more segments per pool, at write amplification 1.03 to 1.12; it
  is left for a follow-up, as it adds a read and a nested store to every
  drop and races with deletes.
- Space: `capacity` counts whole segments, including the open ones and the
  bytes of deleted objects until their segment drops. A segment left with
  nothing published (failed writes) is removed when its last writer returns.
  An unlinked segment still open on a reader (a partitioned or stuck one)
  holds its space on the filesystem until that reader closes it or is
  evicted, so leave free space for `store bandwidth x eviction time of a
  lost client`.

## 8. Start, restart and failures

- **Start:** take the fcntl lock on `lock` without waiting (another live
  owner: `PoolBusyError`; no locks on the mount: a warning, as the lock is only
  for liveness), probe O_DIRECT (`MountRefusedError` if EINVAL), new epoch and
  nonce (above every epoch named on disk, also when both `super` copies are
  torn), replay the newest log by `(epoch, seq)` (PUT, DEL, DROP), keep
  entries whose segment file exists, write a compacted log and a `super`
  naming it (other logs are unlinked before it is written, so a full mount
  has room for it), unlink segments the log does not name. If the newest
  copy's log does not open, the older copy's log is replayed and nothing is
  removed, as the newer log may still appear. The lock is taken without
  waiting; the start's filesystem calls can still block on a hung mount.
- **kill -9:** the dead process's lock goes with it; the next start replays
  the synced log at once. Writes that never got a PUT are lost.
- **Node loss:** the dead client's lock stays until the filesystem expires it
  (the NFSv4 lease, a CephFS session timeout, a Lustre client eviction: tens
  of seconds to minutes); until then a start elsewhere fails with
  `PoolBusyError` and is retried by whatever restarts the server.
- **Power loss:** synced log records survive; unsynced data may not. A
  surviving PUT over lost data fails validation on its first load and is
  deleted. The pool directory is synced after a new log is created, before
  `super` names it; if the filesystem still loses that name, the next start
  finds no log and starts empty.
- **Two owners of one pool:** a second `OwnerPool` of the same directory in
  one process fails with `PoolBusyError` (fcntl locks never conflict within a
  process). Across clients whose fcntl locks do not reach each other:
  each writes its own segments and logs; readers follow whichever `super`
  is newer, and either may drop the other's segments. That costs misses and
  space, never wrong bytes (§5).
- **Zombie owner** (stopped, then resumed after another start took over): it
  appends to its own segments and old log, which readers no longer follow;
  its new objects are lost, not mixed. Before it writes `super`, and before
  it commits a `DROP` (whose segment file it then unlinks), it reads `super`;
  if a later epoch is there it stops storing and dropping for good, and the
  segment stays for the successor that may index it. That narrows but does
  not close the window: a successor that starts between the read and the
  write can have its `super` copy overwritten or a replayed segment dropped;
  readers and the next start then follow the zombie's log, or the dropped
  keys miss, which costs misses, never wrong bytes.
- **Hung peer pool:** only the reads of that pool fail (§6). A hang of the
  own pool's files blocks its stores. Adapter `close()` waits `CLOSE_WAIT_S`
  for stuck tasks, then raises; a store still writing keeps its segment's fd
  open until it returns and publishes nothing. A log write stuck past
  `CLOSE_LOG_WAIT_S` keeps the log and `super` fds, and with them the pool,
  until it returns: a new owner in the same process gets `PoolBusyError`
  until then. `close()` itself can still block in a filesystem call (closing
  an fd on a hung mount) after its wait expired.
- **Log errors:** after a failed append the log is never appended to again
  (its next block may have landed); each commit first tries to start a new
  log (at most once a second; a background rotation that finishes meanwhile
  also counts, §4.1), and stores fail until one does (`log_error` in
  the status). A failure while writing `super` during a rotation leaves it
  unknown which log a restart follows, so the new log is kept and stores fail
  until a later rotation succeeds. After such a failure the owner rereads
  `super` and keeps only the log it names now. Each rotation keeps the
  previous log, as the other `super` copy names it: a start replays the
  newest copy whose log opens, so a newer copy that names a missing log
  falls back to the older one instead of starting empty.
- **Delete errors:** a DEL that cannot be written is logged; after a restart
  the key is back with its own valid bytes.
- **Concurrent stores of one key:** the first publishes it; the others leave
  it out and fail their task until then, so a store is never acknowledged
  before its object is published.

## 9. Filesystem requirements

1. O_DIRECT works on the mount (start fails otherwise) and nobody opens pool
   files with buffered I/O: a client page cache can hold stale pages that
   validation then rejects on every read, which costs hits.
2. A returned write becomes visible to other clients eventually, also through
   fds they hold open. Until then their reads miss (data) or they see the
   object later (log).
3. fcntl locks are only for liveness (one owner per pool); cluster-wide locks
   avoid the double-owner case of §8.

Nothing else is assumed for S. The README gives per-filesystem settings that
keep hits high (NFS `sync` exports and 4.x, GlusterFS volume options that
disable client caching, Lustre `flock`).

## 10. Limits and follow-ups

- **L1 buffer lifetime:** LMCache holds a task's L1 buffers for a TTL (read
  300 s for stores, write 600 s for loads) and may reuse them after it,
  without telling the adapter. A store whose writes end after
  `max_task_age_s` (default 240, counted from submit) publishes nothing,
  since its payloads may then have been read from another object's bytes,
  and seals the segments it placed into (counted in `expired_stores`); one
  that starts late places, drops and writes nothing. Each read into L1
  checks the age right before it is issued, so a load past it reads nothing
  more (a miss, reason `expired`). Not covered: a single read into L1
  blocked longer than the margin, and buffers LMCache frees before the TTL
  (a prefetch it aborts, a store controller it closes, with adapter tasks
  still running). Closing those needs LMCache to cancel a task or to hold
  its buffers until it ends.
- **Weight updates (`clear()`):** not implemented. Under a weight update an
  old object is wrong KV even though it validates. The preferred fix is a
  weight version in the LMCache key (cache salt or model id per step), which
  needs no revocation; otherwise readers need a bounded-staleness view of a
  namespace generation (a freshness rule like the one this design removed).
- Neither check is a MAC: anyone who can write `root` can inject
  KV that validates. One namespace per tenant. A 64-bit check would make a
  false accept 2^-64 at about 1.5x the CPU (§11).
- Hit feedback: remote hits do not keep an object across its segment's drop;
  a reader-appended hit record would recover the 2 to 3 points both owner-only
  designs lose against a global view (simulation).
- One model layout and one serde config per namespace (the layout
  fingerprint cannot see serde settings). More than 32 servers: one namespace
  per model or rack.
- Server-side state grows with segments: every reader may hold an fd per
  segment it read from (NFSv4 open state, CephFS caps). Segments are at least
  64 MiB for that reason.

## 11. Alternatives considered

- **Best-fit extents reused in place** (an earlier design of this plugin).
  Reusing a byte range makes every read a race with its reuse, so it needs a
  grace period before reuse, a reader freshness rule, held-fd visibility
  bounds for the manifest, writer fencing by lock, lease and epoch, a wait of
  half a lease before replaying after an unclean stop, and runtime checks of
  those filesystem properties. On the same host and bench its throughput and
  CPU were equal to this design's, and its object LRU was 0.1 to 1.8 points
  above segment FIFO (§7); it was dropped for its protocol, about 1.7x
  the code.
- **Drop the CRC, sync data before the PUT and delay first use by δ:**
  rejected, as S would then rest on filesystem behaviour that is commonly
  violated (§5).
- **Commit watermark in `super`:** unnecessary here; log blocks are
  write-once and sealed, and a stale manifest only delays hits.
- **crc32c instead of crc32:** 1.3 to 1.55x less CPU on aarch64, but a format
  change and, for zero-copy hashing of L1 buffers, a new LGPL dependency.
- **Native data plane:** with the CRC removed for measurement, the Python
  path's CPU was within 0.002 to 0.017 s/GiB of `fs_native`'s C++ path; the
  CRC (already native, ISA-L) is the cost, not Python.

## 12. Evidence

- Unit tests (`tests/manifest_fs`), including crash at each ordering step,
  simulated power loss, two owners, store/drop races with real threads, and
  hung-peer isolation; CI runs them and an e2e with one and two LMCache
  servers on a local filesystem.
- Throughput and CPU, one host, NFS 4.2 knfsd on tmpfs, 4 stores in flight,
  medians of 3 (this design vs the best-fit design): store 3.99 vs 3.79 GiB/s
  (4 MiB) and 4.44 vs 4.50 (16 MiB) at RTT 0; 2.14 vs 2.15 and 2.79 vs 2.82 at
  RTT 1 ms; loads and CPU per GiB equal within noise.
- Multi-client correctness on one host (four clients in network namespaces;
  Lustre with one server and four client VMs), run by hand with a harness
  kept outside this PR (a separate branch of the contributor's fork): see
  the PR for the per-filesystem table.
- Everything was measured on one host; multi-node behaviour is not measured.
