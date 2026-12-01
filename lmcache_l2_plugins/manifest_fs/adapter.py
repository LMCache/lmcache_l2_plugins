# SPDX-License-Identifier: Apache-2.0
"""
LMCache L2 adapter plugin for one shared namespace on a POSIX distributed
filesystem.

Every LMCache MP server owns one pool under ``root`` and is its only writer
(``pool.py``): objects go into segment files that are never rewritten, and
every load is validated (CRC32 and XXH3-128 of the payload, bound to the
object's identity), so a late, lost or foreign byte becomes a miss, never
wrong KV (barring a collision of both checks on accidental damage).
The design is in
``docs/design/manifest_fs/shared-l2.md``.
"""

# Future
from __future__ import annotations

# Standard
from concurrent.futures import Future, ThreadPoolExecutor, wait
from contextlib import ExitStack
from typing import TYPE_CHECKING, Any, Callable, Optional
import logging
import re
import threading

if TYPE_CHECKING:
    from lmcache.v1.distributed.internal_api import (
        L1MemoryDesc,
        L2AdapterListener,
    )
    from lmcache.v1.memory_management import MemoryObj

# Third Party
from lmcache.lmcache_native import Bitmap
from lmcache.v1.distributed.api import (
    KeyEntry,
    KeyListPage,
    MemoryLayoutDesc,
    MemoryResidency,
    MemorySegment,
    MemoryTags,
    ObjectKey,
)
from lmcache.v1.distributed.internal_api import L2StoreResult
from lmcache.v1.distributed.key_codec import decode_storage_key, encode_storage_key
from lmcache.v1.distributed.l2_adapters.base import L2AdapterInterface, L2TaskId
from lmcache.v1.distributed.l2_adapters.config import L2AdapterConfigBase
from lmcache.v1.platform import create_event_notifier

# LMCache #6781 (c4bab3479, first released in v0.5.9rc1) moved logging to
# lmcache.v1.common.logging; the releases before it, which the >=0.5.7 pin
# allows, only have lmcache.logging.
try:
    # Third Party
    from lmcache.v1.common.logging import init_logger
except ImportError:
    # Third Party
    from lmcache.logging import init_logger

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs.peers import PeerSet
from lmcache_l2_plugins.manifest_fs.pool import OwnerPool, run_all

# One handler for the package; pool.py and peers.py log through children.
init_logger("lmcache_l2_plugins.manifest_fs")
logger = logging.getLogger(__name__)

_POOL_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")
_MIN_L1_ALIGN = 4096
# How long close() waits for running tasks before it gives up on them.
CLOSE_WAIT_S = 30.0


def _hash(key: ObjectKey) -> bytes:
    return fmt.key_hash(encode_storage_key(key))


def _order(e: fmt.Entry) -> tuple[int, int, int, int]:
    """Listing order and cursor: segment (epoch, number, nonce), then offset."""
    return (e.seg[0], e.seg[2], e.seg[1], e.off)


def _positive(d: dict, name: str, default: Any, kind: type) -> Any:
    value = d.get(name, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ValueError("%s must be a positive number" % name)
    if kind is int and value != int(value):
        raise ValueError("%s must be an integer" % name)
    return kind(value)


def _bool(d: dict, name: str, default: bool) -> bool:
    value = d.get(name, default)
    if not isinstance(value, bool):
        raise ValueError("%s must be true or false" % name)
    return value


def _nonnegative(d: dict, name: str, default: int) -> int:
    value = d.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("%s must be a non-negative integer" % name)
    return value


class ManifestFsL2AdapterConfig(L2AdapterConfigBase):
    """Config for the manifest_fs L2 adapter; ``help()`` lists the fields."""

    def __init__(
        self,
        root: str,
        pool_id: str,
        capacity_gb: float,
        refresh_ms: int = 200,
        num_workers: int = 4,
        open_segments: int = 16,
        io_threads: int = 64,
        miss_refresh_ms: int = 20,
        sync_log: bool = True,
        load_priority: bool = True,
    ) -> None:
        super().__init__()
        self.root = root
        self.pool_id = pool_id
        self.capacity_gb = capacity_gb
        self.refresh_ms = refresh_ms
        self.num_workers = num_workers
        self.open_segments = open_segments
        self.io_threads = io_threads
        self.miss_refresh_ms = miss_refresh_ms
        self.sync_log = sync_log
        self.load_priority = load_priority

    @classmethod
    def from_dict(cls, d: dict) -> "ManifestFsL2AdapterConfig":
        """Parse and validate the adapter's JSON fields.

        Raises:
            ValueError: A field is missing or invalid.
        """
        root = d.get("root")
        if not isinstance(root, str) or not root:
            raise ValueError("root must be a non-empty path")
        pool_id = d.get("pool_id")
        if not isinstance(pool_id, str) or not _POOL_ID.fullmatch(pool_id):
            raise ValueError(
                "pool_id is required: 1-63 characters of [A-Za-z0-9._-], "
                "unique in the namespace"
            )
        if "capacity_gb" not in d:
            raise ValueError("capacity_gb is required")
        return cls(
            root=root,
            pool_id=pool_id,
            capacity_gb=_positive(d, "capacity_gb", None, float),
            refresh_ms=_positive(d, "refresh_ms", 200, int),
            num_workers=_positive(d, "num_workers", 4, int),
            open_segments=_positive(d, "open_segments", 16, int),
            io_threads=_positive(d, "io_threads", 64, int),
            miss_refresh_ms=_nonnegative(d, "miss_refresh_ms", 20),
            sync_log=_bool(d, "sync_log", True),
            load_priority=_bool(d, "load_priority", True),
        )

    @classmethod
    def help(cls) -> str:
        """Return the field list shown by ``--l2-adapter`` help."""
        return (
            "manifest_fs L2 adapter config fields:\n"
            "- root (str): namespace directory on the shared filesystem "
            "(required)\n"
            "- pool_id (str): this server's pool name, unique in the "
            "namespace (required)\n"
            "- capacity_gb (float): pool capacity in GiB; the oldest segments "
            "are dropped when a new one would exceed it (required)\n"
            "- refresh_ms (int): peer refresh period (default 200)\n"
            "- num_workers (int): store and own-load task threads of this "
            "pool (default 4)\n"
            "- open_segments (int): segments open for appends at once; objects "
            "go round-robin over them (default 16); the largest object is "
            "capacity / (open_segments + 2) / 2\n"
            "- io_threads (int): reads and writes of one batch in flight at "
            "once, and the task threads for loads from other pools; one "
            "other pool may have io_threads - 1 reads in flight "
            "(default 64)\n"
            "- load_priority (bool): while loads read, at most an eighth of "
            "io_threads object writes run (default true)\n"
            "- sync_log (bool): fdatasync each manifest append (default true); "
            "off, a storage server crash can lose recently acknowledged stores "
            "(whole entries, never wrong bytes)\n"
            "- miss_refresh_ms (int): a lookup miss refreshes the other pools "
            "not refreshed within this time, at most once per this time (0: "
            "only every refresh_ms; default 20)\n"
            "Set shared: true on the outer plugin entry when several "
            "servers mount the same root."
        )


class ManifestFsL2Adapter(L2AdapterInterface):
    """L2 adapter over a manifest_fs pool.

    Loaded through LMCache's ``plugin`` adapter type, which builds the config
    with ``ManifestFsL2AdapterConfig.from_dict(adapter_params)``.
    """

    def __init__(
        self,
        config: ManifestFsL2AdapterConfig,
        l1_memory_desc: "Optional[L1MemoryDesc]" = None,
        **_kwargs: Any,
    ) -> None:
        """Open and recover the pool, then start the I/O workers.

        Args:
            config: The adapter's fields.
            l1_memory_desc: The L1 arena; with O_DIRECT its alignment must be
                at least 4096 bytes.

        Raises:
            ValueError: The L1 alignment is too small for O_DIRECT, or the
                geometry is invalid.
            RuntimeError: The pool cannot be opened: another live server
                owns it (``PoolBusyError``; after a crash, until the
                filesystem releases the dead client's lock), it is corrupt,
                or the mount has no O_DIRECT.
            OSError: The filesystem refused O_DIRECT or an I/O failed.
        """
        if l1_memory_desc is not None and l1_memory_desc.align_bytes < _MIN_L1_ALIGN:
            raise ValueError(
                "manifest_fs uses O_DIRECT and needs l1 align_bytes >= %d, got %d"
                % (_MIN_L1_ALIGN, l1_memory_desc.align_bytes)
            )
        with ExitStack() as undo:  # releases what was opened if a step fails
            self._pool = OwnerPool(
                config.root,
                config.pool_id,
                capacity_bytes=int(config.capacity_gb * (1 << 30)),
                streams=config.open_segments,
                write_threads=config.io_threads,
                sync_log=config.sync_log,
                load_priority=config.load_priority,
            )
            undo.callback(self._pool.close)
            self._peers = PeerSet(
                config.root,
                config.pool_id,
                config.refresh_ms / 1000,
                max_reads=config.io_threads,
                nudge_s=config.miss_refresh_ms / 1000,
                gate=self._pool.gate,
            )
            undo.callback(self._peers.close)
            self._store_efd = create_event_notifier()
            undo.callback(self._store_efd.close)
            self._lookup_efd = create_event_notifier()
            undo.callback(self._lookup_efd.close)
            self._load_efd = create_event_notifier()
            undo.pop_all()
        # The pool evicts by itself (whole segments), so LMCache's eviction
        # controller is given no capacity to drive; it learns of drops here.
        super().__init__(max_capacity_bytes=0)
        # Both come from the pool in index order: a segment drops only after
        # the stores into it were reported.
        self._pool.on_stored = lambda skeys, sizes: self._notify_keys_stored(
            [decode_storage_key(s) for s in skeys], sizes
        )
        self._pool.on_dropped = lambda skeys, sizes: self._notify_keys_deleted(
            [decode_storage_key(s) for s in skeys], sizes
        )
        self._announced = False  # recovered objects, once the identity is set
        self._tags = MemoryTags(MemorySegment.STORAGE, MemoryResidency.LOCAL)
        self._lock = threading.Lock()
        self._next_task_id: L2TaskId = 0
        self._completed_store: dict[L2TaskId, L2StoreResult] = {}
        self._completed_lookup: dict[L2TaskId, Bitmap] = {}
        self._completed_load: dict[L2TaskId, Bitmap] = {}
        self._misses: dict[str, int] = {}
        self._workers = ThreadPoolExecutor(
            max_workers=config.num_workers, thread_name_prefix="lmcache-manifest-fs"
        )
        # Loads of own keys run apart from stores, so a load never queues
        # behind store tasks waiting on their writes.
        self._own_load_workers = ThreadPoolExecutor(
            max_workers=config.num_workers,
            thread_name_prefix="lmcache-manifest-fs-own-load",
        )
        # Loads that touch other pools run apart, so a hung peer cannot take
        # the threads this pool's stores and loads need. As many as reads may
        # run on one peer plus one (PeerSet's cap): a hung peer leaves one.
        self._peer_workers = ThreadPoolExecutor(
            max_workers=config.io_threads,
            thread_name_prefix="lmcache-manifest-fs-peer",
        )
        # The keys of one load task are read at once, each on its own thread
        # (one network round trip per key otherwise); tasks with peer keys
        # use their own threads, as their task threads do.
        self._load_io = ThreadPoolExecutor(
            max_workers=config.io_threads,
            thread_name_prefix="lmcache-manifest-fs-read",
        )
        self._peer_load_io = ThreadPoolExecutor(
            max_workers=config.io_threads,
            thread_name_prefix="lmcache-manifest-fs-peer-read",
        )
        self._tasks: set[Future] = set()  # submitted, not yet finished
        self._closed = False
        self._stuck: set[Future] = set()  # still running when close() returned
        # Serializes close() calls; not _lock, which _task_done takes.
        self._close_lock = threading.Lock()
        logger.info(
            "Created manifest_fs L2 adapter: root=%s pool_id=%s capacity=%d bytes",
            config.root,
            config.pool_id,
            self._pool.capacity_bytes,
        )

    # ------------------------------------------------------------------
    # Event fds
    # ------------------------------------------------------------------

    def get_store_event_fd(self) -> int:
        """Return the fd signalled when store tasks complete."""
        return self._store_efd.fileno()

    def get_lookup_and_lock_event_fd(self) -> int:
        """Return the fd signalled when lookup tasks complete."""
        return self._lookup_efd.fileno()

    def get_load_event_fd(self) -> int:
        """Return the fd signalled when load tasks complete."""
        return self._load_efd.fileno()

    # ------------------------------------------------------------------
    # Store
    # ------------------------------------------------------------------

    def submit_store_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        """Store objects; the task fails unless every new object is published.

        Keys already in the pool are skipped and count as stored. An object
        larger than the pool's ``max_object_bytes`` fails the whole task.
        """
        return self._submit(self._workers, self._run_store, keys, objects)

    def pop_completed_store_tasks(self) -> dict[L2TaskId, L2StoreResult]:
        """Return and forget the completed store tasks."""
        with self._lock:
            done, self._completed_store = self._completed_store, {}
        return done

    # ------------------------------------------------------------------
    # Lookup and lock
    # ------------------------------------------------------------------

    def submit_lookup_and_lock_task(
        self, keys: list[ObjectKey], group_layout_descs: dict[int, MemoryLayoutDesc]
    ) -> L2TaskId:
        """Look keys up in the own pool, then in the other pools' indexes.

        Lookups touch memory only, so they run inline: a store stuck on a
        hung mount cannot delay them. Nothing is locked: a key can still drop
        before its load, which then misses. A key found only in a peer pool
        is a hint that the load validates.
        """
        tid = self._new_task_id()
        self._run_lookup(tid, keys)
        return tid

    def query_lookup_and_lock_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a lookup task's bitmap once, or None while it runs."""
        with self._lock:
            return self._completed_lookup.pop(task_id, None)

    def submit_unlock(self, keys: list[ObjectKey]) -> None:
        """Do nothing: lookups take no locks."""

    # ------------------------------------------------------------------
    # Load
    # ------------------------------------------------------------------

    def submit_load_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        """Load into ``objects``; a key loads only if it validates exactly.

        Own keys are read from this pool; others from a peer that lists
        them. An own key that fails validation is a miss (and is deleted);
        there is no fallback to another copy. A task with any key
        not in this pool runs on the threads for other pools.
        """
        own = all(self._pool.lookup(_hash(k)) is not None for k in keys)
        workers = self._own_load_workers if own else self._peer_workers
        return self._submit(workers, self._run_load, keys, objects, own)

    def query_load_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a load task's bitmap once, or None while it runs."""
        with self._lock:
            return self._completed_load.pop(task_id, None)

    # ------------------------------------------------------------------
    # Identity, tags, listeners
    # ------------------------------------------------------------------

    def get_memory_tags(self) -> MemoryTags:
        """Return ``(STORAGE, REMOTE)`` when shared, else ``(STORAGE, LOCAL)``."""
        return self._tags

    def set_backend_identity(self, name: str, shared: bool = False) -> None:
        """Record the identity, set the tags, then account recovered objects.

        Recovered objects are counted and announced once, here, so their
        events carry the backend identity. Listeners registered later get a
        replay in ``register_listener``.
        """
        super().set_backend_identity(name, shared)
        residency = MemoryResidency.REMOTE if shared else MemoryResidency.LOCAL
        self._tags = MemoryTags(MemorySegment.STORAGE, residency)
        if self._announced:  # LMCache sets the identity once; guard a repeat
            return
        self._announced = True
        keys, sizes = self._live_keys()
        if keys:
            self._notify_keys_stored(keys, sizes)

    def register_listener(self, listener: L2AdapterListener) -> None:
        """Register ``listener`` and replay the live objects to it, oldest first."""
        super().register_listener(listener)
        keys, sizes = self._live_keys()
        if keys:
            listener.on_l2_keys_stored(keys, sizes)

    # ------------------------------------------------------------------
    # Eviction and listing
    # ------------------------------------------------------------------

    def delete(self, keys: list[ObjectKey]) -> None:
        """Delete own objects (space returns when their segment drops)."""
        by_hash = {_hash(k): k for k in keys}
        gone = self._pool.delete(list(by_hash))
        if gone:
            self._notify_keys_deleted(
                [by_hash[k] for k, _, _ in gone], [e.alloc for _, e, _ in gone]
            )

    def list_l2_keys(
        self,
        model_name: Optional[str] = None,
        page_size: int = 500,
        cursor: Optional[str] = None,
    ) -> KeyListPage:
        """List own objects, oldest segment first.

        Args:
            model_name: Restrict to keys of this model.
            page_size: Entries per page.
            cursor: ``next_page_token`` of the previous page.

        Raises:
            ValueError: ``page_size`` is not positive or ``cursor`` is malformed.
        """
        if page_size <= 0:
            raise ValueError("page_size must be positive (got %d)" % page_size)
        try:
            after = tuple(int(x) for x in cursor.split(".")) if cursor else ()
        except ValueError:
            raise ValueError("malformed cursor %r" % cursor) from None
        entries: list[KeyEntry] = []
        last = None
        for _, skey, e in sorted(self._pool.live(), key=lambda x: _order(x[2])):
            if _order(e) <= after:
                continue
            key = decode_storage_key(skey)
            if model_name is not None and key.model_name != model_name:
                continue
            if len(entries) == page_size:
                return KeyListPage(
                    entries=tuple(entries),
                    next_page_token=".".join(map(str, last)),
                )
            entries.append(
                KeyEntry(key=key.to_encoded_object_key(), size_bytes=e.alloc)
            )
            last = _order(e)
        return KeyListPage(entries=tuple(entries), next_page_token=None)

    # ------------------------------------------------------------------
    # Status and cleanup
    # ------------------------------------------------------------------

    def report_status(self) -> dict:
        """Return health, pool metrics and misses by reason."""
        status = {**self._pool.status(), **self._peers.status()}
        with self._lock:
            misses = dict(self._misses)
        return {
            "is_healthy": status["log_error"] is None and not self._closed,
            "type": "manifest_fs",
            **status,
            "misses": misses,
        }

    def close(self) -> None:
        """Cancel queued tasks, close the pool, release fds.

        Running tasks get ``CLOSE_WAIT_S`` to finish. Close then goes on
        either way, so a store or load stuck on a hung file cannot block it,
        plus up to about ``3 x refresh_ms`` for the peers. A hang that begins
        during close is not bounded: ``os.close`` can block on FUSE, and
        closing the peers can wait for a refresh thread that looked idle.

        The first call does the cleanup; a concurrent call waits for it. A
        later call does not redo the cleanup: it raises again while a task
        the first call left running is still running, and returns once all
        of them are done (LMCache retries a close that raised). If the
        cleanup itself raised (an I/O error closing the pool), a retry
        returns without finishing it.

        Raises:
            RuntimeError: A task was still running after the wait. It may
                still read or write L1 buffers, so the caller must not free
                them (LMCache's StorageManager then leaves L1 open). Such a
                thread also delays process exit until its syscall returns.
        """
        with self._close_lock:
            with self._lock:
                first = not self._closed
                self._closed = True
            if first:
                self._workers.shutdown(wait=False, cancel_futures=True)
                self._own_load_workers.shutdown(wait=False, cancel_futures=True)
                self._peer_workers.shutdown(wait=False, cancel_futures=True)
                # Reads queued by a running task still run: that task gets
                # CLOSE_WAIT_S below, as before its keys were read in parallel.
                self._load_io.shutdown(wait=False)
                self._peer_load_io.shutdown(wait=False)
                with self._lock:  # after shutdown: no task can be added any more
                    running = list(self._tasks)
                self._stuck = wait(running, timeout=CLOSE_WAIT_S).not_done
                # Each step runs even if an earlier one raised.
                with ExitStack() as steps:
                    for step in (
                        self._load_efd.close,
                        self._lookup_efd.close,
                        self._store_efd.close,
                        self._pool.close,
                        self._peers.close,
                    ):
                        steps.callback(step)
            stuck = [f for f in self._stuck if not f.done()]
        if stuck:
            raise RuntimeError(
                "manifest_fs: %d tasks still in the filesystem at close" % len(stuck)
            )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _new_task_id(self) -> L2TaskId:
        with self._lock:
            if self._closed:
                raise RuntimeError("manifest_fs adapter is closed")
            tid = self._next_task_id
            self._next_task_id += 1
            return tid

    def _submit(
        self, workers: ThreadPoolExecutor, run: Callable[..., None], *args: Any
    ) -> L2TaskId:
        tid = self._new_task_id()
        with self._lock:  # with the add, so close() sees every submitted task
            fut = workers.submit(run, tid, *args)
            self._tasks.add(fut)
        fut.add_done_callback(self._task_done)
        return tid

    def _task_done(self, fut: Future) -> None:
        with self._lock:
            self._tasks.discard(fut)

    def _live_keys(self) -> tuple[list[ObjectKey], list[int]]:
        live = self._pool.live()
        return [decode_storage_key(s) for _, s, _ in live], [
            e.alloc for _, _, e in live
        ]

    def _miss(self, reason: str) -> None:
        with self._lock:
            self._misses[reason] = self._misses.get(reason, 0) + 1

    def _run_store(
        self, tid: L2TaskId, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> None:
        ok = False
        nbytes = 0
        try:
            items = []
            for key, obj in zip(keys, objects, strict=True):
                skey = encode_storage_key(key)
                view = memoryview(obj.byte_array).cast("B")
                items.append(
                    (fmt.key_hash(skey), skey, view, fmt.fmt_fingerprint(obj.metadata))
                )
            stored, ok = self._pool.store(items)  # reports them via on_stored
            nbytes = sum(e.length for _, e in stored)
        except Exception:
            logger.exception("manifest_fs store task %d failed", tid)
        with self._lock:
            self._completed_store[tid] = L2StoreResult(ok, nbytes)
            if not self._closed:  # close() closes the fd once _closed is set
                self._store_efd.notify()

    def _run_lookup(self, tid: L2TaskId, keys: list[ObjectKey]) -> None:
        bitmap = Bitmap(len(keys))
        try:
            for i, key in enumerate(keys):
                khash = _hash(key)
                if self._pool.lookup(khash) is not None:
                    bitmap.set(i)
                elif self._peers.lookup(khash):
                    bitmap.set(i)
        except Exception:
            logger.exception("manifest_fs lookup task %d failed", tid)
        if bitmap.popcount() < len(keys):
            self._peers.nudge()  # keys a peer just published: before the next tick
        with self._lock:
            self._completed_lookup[tid] = bitmap
            if not self._closed:
                self._lookup_efd.notify()

    def _run_load(
        self,
        tid: L2TaskId,
        keys: list[ObjectKey],
        objects: list[MemoryObj],
        own_only: bool,
    ) -> None:
        bitmap = Bitmap(len(keys))
        loaded: list[ObjectKey] = []

        def load(key: ObjectKey, obj: MemoryObj) -> tuple[Optional[str], bool]:
            """Read one key: (miss reason or None, whether it was own)."""
            khash = _hash(key)
            e = self._pool.lookup(khash)
            dst = memoryview(obj.byte_array).cast("B")
            fp = fmt.fmt_fingerprint(obj.metadata)
            if e is not None:
                reason = self._pool.read(khash, e, dst, fp)
                if reason in ("short", "crc"):
                    # Self-heal: the stored bytes are not this object.
                    if self._pool.discard(khash, e) is not None:
                        self._notify_keys_deleted([key], [e.alloc])
                return reason, True
            if own_only:
                # Gone since submit: this task runs on the own pool's
                # threads, which never wait on another pool's files.
                return "absent", False
            return self._peers.read(khash, dst, fp), False

        try:
            pairs = list(zip(keys, objects, strict=True))
            if len(pairs) > 1:
                # Every read has returned before the task completes: its L1
                # buffers may be reused from then on. A read that raised or
                # never ran is a miss of its key only.
                io = self._load_io if own_only else self._peer_load_io
                results = []
                for r in run_all(io, lambda kv: load(*kv), pairs):
                    if isinstance(r, BaseException):
                        logger.error("manifest_fs: a load read did not complete: %r", r)
                        r = ("error", False)
                    results.append(r)
            else:
                results = [load(key, obj) for key, obj in pairs]
            for i, (reason, own) in enumerate(results):
                if reason is None:
                    bitmap.set(i)
                    if own:
                        loaded.append(keys[i])
                else:
                    self._miss(reason)
        except Exception:
            logger.exception("manifest_fs load task %d failed", tid)
        if loaded:
            try:
                self._notify_keys_accessed(loaded)
            except Exception:  # a listener's error must not lose the result
                logger.exception("manifest_fs: access listener failed")
        with self._lock:
            self._completed_load[tid] = bitmap
            if not self._closed:
                self._load_efd.notify()
