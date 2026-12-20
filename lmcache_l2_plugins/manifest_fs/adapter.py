# SPDX-License-Identifier: Apache-2.0
"""
LMCache L2 adapter plugin for one shared namespace on a POSIX distributed
filesystem.

Every LMCache MP server owns one pool under ``root`` and is its only writer:
objects go into segment files that are never rewritten, and every load is
validated (CRC32 and XXH3-128 of the payload, bound to the object's
identity), so a late, lost or foreign byte becomes a miss, never wrong KV
(barring a collision of both checks on accidental damage). The design is in
``docs/design/manifest_fs/shared-l2.md``.

This module is the Python shell: config, the ``L2AdapterInterface`` methods,
key encoding, layout fingerprints, the event notifiers and every listener or
event-bus call. The engine (the pool, the peers, the on-disk format, all I/O,
the task threads and the completion tables) is the Rust extension
``lmcache_manifest_fs_native`` (``native.py``); it signals the notifiers'
fds itself and hands results back as plain values the shell turns into
``L2StoreResult`` and ``Bitmap``.
"""

# Future
from __future__ import annotations

# Standard
from contextlib import ExitStack
from typing import TYPE_CHECKING, Any, Optional
import hashlib
import logging
import math
import re
import threading
import traceback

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
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.errors import (  # noqa: F401 (public names)
    MountRefusedError,
    PoolBusyError,
    PoolCorruptError,
)

# One handler for the package; the engine logs through its children
# (``.pool``, ``.peers``).
init_logger("lmcache_l2_plugins.manifest_fs")
logger = logging.getLogger(__name__)

_POOL_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")
_MIN_L1_ALIGN = 4096
# How long close() waits for running tasks before it gives up on them.
CLOSE_WAIT_S = 30.0
# On-disk format version; part of every layout fingerprint.
FORMAT_VERSION = 2


def fmt_fingerprint(metadata: Any) -> int:
    """Return the 64-bit fingerprint of a MemoryObj's layout metadata.

    Hashes the per-group shapes and dtypes L1 allocates with (falling back to
    the single ``shape``/``dtype`` when the lists are unset) and the memory
    format, so two objects of equal length but different layout differ.
    Under a serde wrapper the adapter sees only the serialized ``uint8``
    buffer, so serde settings of equal output size (fp8 ``e4m3fn`` vs
    ``e5m2``) are not told apart: a namespace needs one serde config.
    """
    shapes = metadata.shapes if metadata.shapes is not None else [metadata.shape]
    dtypes = metadata.dtypes if metadata.dtypes is not None else [metadata.dtype]
    text = repr(
        (
            FORMAT_VERSION,
            [tuple(int(d) for d in s) for s in shapes],
            [str(d) for d in dtypes],
            int(metadata.fmt.value),
        )
    )
    digest = hashlib.blake2b(text.encode(), digest_size=8).digest()
    return int.from_bytes(digest, "little")


# Layout fingerprints by layout (shapes, dtypes, memory format): computing
# one costs a repr and a BLAKE2b per object otherwise.
_FP_CACHE: dict = {}
_FP_CACHE_MAX = 4096


def fingerprint(metadata: Any) -> int:
    """``fmt_fingerprint(metadata)``, cached per layout.

    The cache key holds the very values the fingerprint hashes, so equal keys
    have equal fingerprints; a layout with unhashable fields is not cached.
    """
    shapes, dtypes = metadata.shapes, metadata.dtypes
    try:
        key = (
            tuple(shapes) if shapes is not None else (None, metadata.shape),
            tuple(dtypes) if dtypes is not None else (None, metadata.dtype),
            metadata.fmt,
        )
        fp = _FP_CACHE.get(key)
    except TypeError:
        return fmt_fingerprint(metadata)
    if fp is None:
        fp = fmt_fingerprint(metadata)
        if len(_FP_CACHE) >= _FP_CACHE_MAX:
            _FP_CACHE.clear()
        _FP_CACHE[key] = fp
    return fp


# What the engine raises for a buffer it cannot take (its own errors are
# RuntimeError).
_BUFFER_ERRORS = (BufferError, TypeError, ValueError)


def _why(err: BaseException) -> str:
    return "".join(traceback.format_exception_only(type(err), err)).strip()


def _notify_fd(notifier: Any) -> int:
    """The fd the engine writes to signal ``notifier``."""
    get = getattr(notifier, "notify_fileno", None)
    return get() if get is not None else notifier.fileno()


class _LoadListener:
    """What a load task reports back: accessed own keys."""

    __slots__ = ("adapter", "keys")

    def __init__(self, adapter: "ManifestFsL2Adapter", keys: list) -> None:
        self.adapter, self.keys = adapter, keys

    def accessed(self, idx: list) -> None:
        self.adapter._notify_keys_accessed([self.keys[i] for i in idx])


def _hash(key: ObjectKey) -> bytes:
    return native.key_hash(encode_storage_key(key))


def _order(e: native.Entry) -> tuple[int, int, int, int]:
    """Listing order and cursor: segment (epoch, number, nonce), then offset."""
    return (e.seg[0], e.seg[2], e.seg[1], e.off)


def _positive(d: dict, name: str, default: Any, kind: type) -> Any:
    value = d.get(name, default)
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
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
        max_task_age_s: float = 240.0,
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
        self.max_task_age_s = max_task_age_s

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
            max_task_age_s=_positive(d, "max_task_age_s", 240.0, float),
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
            "- max_task_age_s (float): a store publishes nothing and a load "
            "reads nothing into L1 once its task is this old, as LMCache may "
            "then reuse the task's L1 buffers; keep it below the L1 "
            "read_ttl_seconds, 300 by default (default 240)\n"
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
        """Open and recover the pool, then start the engine's workers.

        Args:
            config: The adapter's fields.
            l1_memory_desc: The L1 arena; with O_DIRECT its alignment must be
                at least 4096 bytes.

        Raises:
            ValueError: The L1 alignment is too small for O_DIRECT, or the
                geometry is invalid.
            RuntimeError: The pool cannot be opened: another live server
                owns it (``PoolBusyError``; after a crash, until the
                filesystem releases the dead client's lock), it is corrupt
                (``PoolCorruptError``), or the mount has no O_DIRECT
                (``MountRefusedError``).
            OSError: The filesystem refused O_DIRECT or an I/O failed.
            ImportError: The engine wheel is missing or of another version.
        """
        if l1_memory_desc is not None and l1_memory_desc.align_bytes < _MIN_L1_ALIGN:
            raise ValueError(
                "manifest_fs uses O_DIRECT and needs l1 align_bytes >= %d, got %d"
                % (_MIN_L1_ALIGN, l1_memory_desc.align_bytes)
            )
        n = native.setup()
        with ExitStack() as undo:  # releases what was opened if a step fails
            self._pool = native.OwnerPool(
                config.root,
                config.pool_id,
                capacity_bytes=int(config.capacity_gb * (1 << 30)),
                streams=config.open_segments,
                write_threads=config.io_threads,
                sync_log=config.sync_log,
                load_priority=config.load_priority,
            )
            undo.callback(self._pool.close)
            self._peers = native.PeerSet(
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
            undo.callback(self._load_efd.close)
            self._engine = n.Engine(
                self._pool._n,
                self._peers._n,
                config.num_workers,
                config.io_threads,
                _notify_fd(self._store_efd),
                _notify_fd(self._lookup_efd),
                _notify_fd(self._load_efd),
                config.max_task_age_s,
            )
            undo.pop_all()
        # The pool evicts by itself (whole segments), so LMCache's eviction
        # controller is given no capacity to drive; it learns of drops here.
        super().__init__(max_capacity_bytes=0)
        # All come from the pool in index order: a key's deletion is never
        # reported before its store.
        self._pool.on_stored = lambda skeys, sizes: self._notify_keys_stored(
            [decode_storage_key(s) for s in skeys], sizes
        )
        self._pool.on_deleted = self._pool.on_dropped = lambda skeys, sizes: (
            self._notify_keys_deleted([decode_storage_key(s) for s in skeys], sizes)
        )
        self._announced = False  # recovered objects, once the identity is set
        self._tags = MemoryTags(MemorySegment.STORAGE, MemoryResidency.LOCAL)
        # Serializes close() calls.
        self._close_lock = threading.Lock()
        logger.info(
            "Created manifest_fs L2 adapter: root=%s pool_id=%s capacity=%d bytes",
            config.root,
            config.pool_id,
            self._pool.capacity_bytes,
        )

    @property
    def _closed(self) -> bool:
        return self._engine.closed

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
        # Objects that cannot be prepared fail the task (as when the Python
        # engine's task raised); the engine's own errors reach the caller.
        try:
            skeys, bufs, fps = [], [], []
            for key, obj in zip(keys, objects, strict=True):
                skeys.append(encode_storage_key(key))
                bufs.append(obj.byte_array)
                fps.append(fingerprint(obj.metadata))
        except Exception as e:
            return self._engine.submit_failed_store(_why(e))
        try:
            return self._engine.submit_store(skeys, bufs, fps)
        except _BUFFER_ERRORS as e:  # a buffer the engine cannot take
            return self._engine.submit_failed_store(_why(e))

    def pop_completed_store_tasks(self) -> dict[L2TaskId, L2StoreResult]:
        """Return and forget the completed store tasks."""
        return {
            tid: L2StoreResult(ok, nbytes)
            for tid, ok, nbytes in self._engine.pop_store()
        }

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
        skeys = []
        try:
            for key in keys:
                skeys.append(encode_storage_key(key))
        except Exception as e:
            return self._engine.lookup(skeys, len(keys), _why(e))
        return self._engine.lookup(skeys)

    def query_lookup_and_lock_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a lookup task's bitmap once, or None while it runs."""
        return _bitmap(self._engine.query_lookup(task_id))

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
        skeys = [encode_storage_key(k) for k in keys]
        try:
            pairs = list(zip(keys, objects, strict=True))
        except ValueError as e:
            return self._engine.submit_failed_load(len(keys), _why(e))
        bufs, fps = [], []
        for _, obj in pairs:
            try:
                buf, fp = obj.byte_array, fingerprint(obj.metadata)
            except Exception as e:  # fails this key's read only (K37)
                buf, fp = repr(e), 0
            bufs.append(buf)
            fps.append(fp)
        listener = _LoadListener(self, list(keys))
        try:
            return self._engine.submit_load(skeys, bufs, fps, listener)
        except _BUFFER_ERRORS as e:  # e.g. a read-only buffer
            return self._engine.submit_failed_load(len(keys), _why(e))

    def query_load_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a load task's bitmap once, or None while it runs."""
        return _bitmap(self._engine.query_load(task_id))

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

        def announce(live: list) -> None:
            # In place of the changes not reported yet: a store or delete in
            # flight is counted once, in the snapshot or after it.
            self._announced = True
            if live:
                self._notify_keys_stored(
                    [decode_storage_key(s) for _, s, _ in live],
                    [e.alloc for _, _, e in live],
                )

        self._pool.announce(announce)

    def register_listener(self, listener: L2AdapterListener) -> None:
        """Register ``listener`` and replay the live objects to it, oldest first."""
        super().register_listener(listener)
        keys, sizes = self._live_keys()
        if keys:
            listener.on_l2_keys_stored(keys, sizes)

    # Changes before the identity is set are in its one announcement of the
    # live objects; reporting them as well would count them twice.
    def _notify_keys_stored(self, keys: list[ObjectKey], sizes: list[int]) -> None:
        if self._announced:
            super()._notify_keys_stored(keys, sizes)

    def _notify_keys_deleted(self, keys: list[ObjectKey], sizes: list[int]) -> None:
        if self._announced:
            super()._notify_keys_deleted(keys, sizes)

    def _notify_keys_accessed(self, keys: list[ObjectKey]) -> None:
        if self._announced:
            super()._notify_keys_accessed(keys)

    # ------------------------------------------------------------------
    # Eviction and listing
    # ------------------------------------------------------------------

    def delete(self, keys: list[ObjectKey]) -> None:
        """Delete own objects (space returns when their segment drops)."""
        # Reported through on_deleted, in index order.
        self._pool.delete(list(dict.fromkeys(_hash(k) for k in keys)))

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
        misses = self._engine.misses()
        return {
            "is_healthy": status["log_error"] is None and not self._engine.closed,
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
            if self._engine.begin_close():
                # Each step runs even if an earlier one, or the wait, raised.
                with ExitStack() as steps:
                    for step in (
                        self._load_efd.close,
                        self._lookup_efd.close,
                        self._store_efd.close,
                        self._pool.close,
                        self._peers.close,
                    ):
                        steps.callback(step)
                    # Queued tasks are cancelled; running ones get CLOSE_WAIT_S.
                    self._engine.shutdown_and_wait(CLOSE_WAIT_S)
            stuck = self._engine.stuck()
        if stuck:
            raise RuntimeError(
                "manifest_fs: %d tasks still in the filesystem at close" % stuck
            )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _live_keys(self) -> tuple[list[ObjectKey], list[int]]:
        live = self._pool.live()
        return [decode_storage_key(s) for _, s, _ in live], [
            e.alloc for _, _, e in live
        ]


def _bitmap(result: Optional[tuple[int, list[int]]]) -> Bitmap | None:
    if result is None:
        return None
    n, idx = result
    bitmap = Bitmap(n)
    for i in idx:
        bitmap.set(i)
    return bitmap
