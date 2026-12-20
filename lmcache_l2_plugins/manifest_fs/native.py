# SPDX-License-Identifier: Apache-2.0
"""The manifest_fs engine: the Rust extension ``lmcache_manifest_fs_native``.

The engine (format, checksums, indexes, all I/O and all threads) is the
separate distribution ``lmcache-manifest-fs-native``, a required dependency
of the ``manifest_fs`` extra: there is no other engine and no fallback. Its
version is pinned exactly; importing this module with the engine missing or
of another version fails with a message that says which. This module gives
the engine's pool and peer set Python interfaces (``Entry`` values,
attributes, the in-process ownership guard), routes the engine's log records
to the package's loggers, and raises the exceptions of ``errors.py``.
"""

# Future
from __future__ import annotations

# Standard
from dataclasses import dataclass
from typing import Any, Callable, Optional
import atexit
import logging
import threading

# First Party
from lmcache_l2_plugins.manifest_fs.errors import (
    MountRefusedError,
    PoolBusyError,
    PoolCorruptError,
)

# The engine release this shell is built for (``plugin.toml`` pins the same).
ENGINE_VERSION = "0.1.0"

try:
    # Third Party
    import lmcache_manifest_fs_native as _native
except ImportError as err:
    raise ImportError(
        "manifest_fs needs its engine, lmcache-manifest-fs-native==%s "
        "(installed with lmcache-l2-plugins[manifest_fs]): %s" % (ENGINE_VERSION, err)
    ) from err
if _native.__version__ != ENGINE_VERSION:
    raise ImportError(
        "manifest_fs needs lmcache-manifest-fs-native==%s, but %s is installed"
        % (ENGINE_VERSION, _native.__version__)
    )

BLOCK = 4096
key_hash: Callable[[str], bytes] = _native.key_hash


class NativeEngineError(Exception):
    """An error the engine reported in a log record."""


def module() -> Any:
    """The engine's extension module."""
    return _native


def _sink(level: int, name: str, msg: str, exc: Optional[str]) -> None:
    logger = logging.getLogger(name)
    if not logger.isEnabledFor(level):
        return
    if exc is None:
        logger.log(level, msg)
    else:
        err = NativeEngineError(exc)
        logger.log(level, msg, exc_info=(NativeEngineError, err, None))


_setup_lock = threading.Lock()
_set_up = False


def _teardown() -> None:
    # Engine threads may outlive the interpreter's finalization: from here
    # their records go to stderr and no hook calls into Python.
    _native.set_log_sink(None)
    _native.testing_set_fault_hook(None)
    _native.testing_set_io_hook(None)


def setup() -> Any:
    """Connect the engine to this process once; returns it."""
    global _set_up
    with _setup_lock:
        if not _set_up:
            _native.set_error_types(PoolBusyError, PoolCorruptError, MountRefusedError)
            _native.set_log_sink(_sink)
            atexit.register(_teardown)
            _set_up = True
    return _native


# The pool directories this process owns: fcntl locks never conflict inside
# one process, so a second owner here is refused by this set instead.
_owned: set = set()
_owned_lock = threading.Lock()


class _Owned:
    """The in-process ownership guard the engine calls."""

    @staticmethod
    def claim(real_dir: str) -> bool:
        with _owned_lock:
            if real_dir in _owned:
                return False
            _owned.add(real_dir)
            return True

    @staticmethod
    def release(real_dir: str) -> None:
        with _owned_lock:
            _owned.discard(real_dir)


@dataclass(frozen=True, slots=True)
class Entry:
    """Where one object lives and its two payload checks."""

    seg: tuple  # (epoch, nonce, number)
    off: int
    length: int
    fmt_fp: int
    crc: int  # CRC32 seeded with the object's identity
    digest: bytes  # XXH3-128 of the identity and the payload

    @property
    def alloc(self) -> int:
        """Bytes the object takes in its segment: its padded payload."""
        return -(-self.length // BLOCK) * BLOCK


def to_entry(t: tuple) -> Entry:
    seg, off, length, fp, crc, digest = t
    return Entry(tuple(seg), off, length, fp, crc, digest)


def from_entry(e: Entry) -> tuple:
    return (tuple(e.seg), e.off, e.length, e.fmt_fp, e.crc, bytes(e.digest))


class _BgView:
    """A background rotation: its log ``name`` and ``thread`` (``join``,
    ``is_alive``)."""

    def __init__(self, handle: Any) -> None:
        self.name = handle.name
        self.thread = handle


class OwnerPool:
    """``pool.OwnerPool`` on the native engine (same constructor, methods,
    attributes and exceptions)."""

    def __init__(
        self,
        root: str,
        pool_id: str,
        capacity_bytes: int,
        streams: int = 4,
        write_threads: Optional[int] = None,
        sync_log: bool = True,
        load_priority: bool = True,
    ) -> None:
        n = setup()
        self._n = n.OwnerPool(
            root,
            pool_id,
            capacity_bytes,
            streams,
            write_threads,
            sync_log,
            load_priority,
            _Owned,
        )
        self.root, self.pool_id, self.dir = root, pool_id, self._n.dir
        self.capacity_bytes = self._n.capacity_bytes
        self.segment_bytes = self._n.segment_bytes
        self.max_segment_bytes = self._n.max_segment_bytes
        self.max_object_bytes = self._n.max_object_bytes
        self.sync_log = sync_log
        self.gate = self._n.gate
        # Called with (storage keys, sizes) of keys indexed (on_stored), and
        # of keys unindexed by a delete or a self-heal (on_deleted) or by a
        # segment drop (on_dropped), in the order the index changed.
        self._on_stored: Optional[Callable[[list, list], None]] = None
        self._on_deleted: Optional[Callable[[list, list], None]] = None
        self._on_dropped: Optional[Callable[[list, list], None]] = None

    @property
    def epoch(self) -> int:
        return self._n.epoch

    @property
    def log_error(self) -> Optional[str]:
        return self._n.log_error

    @property
    def on_stored(self) -> Optional[Callable[[list, list], None]]:
        return self._on_stored

    @on_stored.setter
    def on_stored(self, cb: Optional[Callable[[list, list], None]]) -> None:
        self._on_stored = cb
        self._n.set_on_stored(cb)

    @property
    def on_deleted(self) -> Optional[Callable[[list, list], None]]:
        return self._on_deleted

    @on_deleted.setter
    def on_deleted(self, cb: Optional[Callable[[list, list], None]]) -> None:
        self._on_deleted = cb
        self._n.set_on_deleted(cb)

    @property
    def on_dropped(self) -> Optional[Callable[[list, list], None]]:
        return self._on_dropped

    @on_dropped.setter
    def on_dropped(self, cb: Optional[Callable[[list, list], None]]) -> None:
        self._on_dropped = cb
        self._n.set_on_dropped(cb)

    def store(
        self, items: list, deadline: Optional[float] = None
    ) -> tuple[list[tuple[int, Entry]], bool]:
        stored, ok = self._n.store(items, deadline)
        return [(i, to_entry(t)) for i, t in stored], ok

    def lookup(self, khash: bytes) -> Optional[Entry]:
        t = self._n.lookup(khash)
        return None if t is None else to_entry(t)

    def read(
        self,
        khash: bytes,
        e: Entry,
        dst: Any,
        fmt_fp: int,
        deadline: Optional[float] = None,
    ) -> Optional[str]:
        return self._n.read(khash, from_entry(e), dst, fmt_fp, deadline)

    def discard(self, khash: bytes, e: Entry) -> Optional[str]:
        return self._n.discard(khash, from_entry(e))

    def delete(self, khashes: list) -> list[tuple[bytes, Entry, str]]:
        return [(k, to_entry(t), s) for k, t, s in self._n.delete(list(khashes))]

    def live(self) -> list[tuple[bytes, str, Entry]]:
        return [(k, s, to_entry(t)) for k, s, t in self._n.live()]

    def announce(self, cb: Callable[[list[tuple[bytes, str, Entry]]], None]) -> None:
        """Call ``cb`` with ``live()`` in place of the changes not reported yet.

        Under the reporter's lock, so the changes queued so far are those the
        snapshot holds, and every later one is reported after ``cb``.
        """
        self._n.announce(lambda live: cb([(k, s, to_entry(t)) for k, s, t in live]))

    def status(self) -> dict:
        return self._n.status()

    def close(self) -> None:
        self._n.close()

    # Views the tests take of the engine's internals.

    @property
    def _bg(self) -> Optional[_BgView]:
        handle = self._n.background()
        return None if handle is None else _BgView(handle)

    @property
    def _superseded(self) -> int:
        return self._n.superseded


class PeerSet:
    """``peers.PeerSet`` on the native engine."""

    def __init__(
        self,
        root: str,
        own_pool_id: str,
        refresh_s: float,
        start: bool = True,
        max_reads: int = 4,
        busy_wait_s: float = 1.0,
        nudge_s: float = 0.02,
        gate: Any = None,
    ) -> None:
        n = setup()
        self._n = n.PeerSet(
            root, own_pool_id, refresh_s, start, max_reads, busy_wait_s, nudge_s, gate
        )
        self.root, self.own, self.refresh_s = root, own_pool_id, refresh_s

    def lookup(self, khash: bytes) -> bool:
        return self._n.lookup(khash)

    def read(
        self, khash: bytes, dst: Any, fmt_fp: int, deadline: Optional[float] = None
    ) -> Optional[str]:
        return self._n.read(khash, dst, fmt_fp, deadline)

    def tick(self) -> None:
        self._n.tick()

    def nudge(self) -> None:
        self._n.nudge()

    def status(self) -> dict:
        return self._n.status()

    def close(self) -> None:
        self._n.close()

    # Views the tests take of the engine's internals.

    def _nudge_pass(self) -> None:
        self._n.nudge_pass()

    def _snapshot(self) -> list:
        return self._n.snapshot()

    def _kick(self, peer: Any) -> bool:
        return self._n.kick(peer)


def read_pool(pool_dir: str) -> list[tuple[bytes, str, Entry]]:
    """The engine's offline reader: ``(key_hash, storage_key, entry)`` of each
    live object in the pool directory ``pool_dir``, as its current log says.

    Reads files only (no lock, no writes, no recovery), so it can look at a
    pool another server owns; that pool may show a prefix of what its owner
    acknowledged.
    """
    return [(k, s, to_entry(t)) for k, s, t in _native.read_pool(pool_dir)]
