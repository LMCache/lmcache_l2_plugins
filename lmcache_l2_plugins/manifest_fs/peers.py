# SPDX-License-Identifier: Apache-2.0
"""The reader side of a manifest_fs namespace: discovery, log tailing, peer reads.

Every server reads every other pool without locks or RPCs. It tails each
peer's manifest log into a per-peer index and validates every object it
reads (``pool.read_object``). Segments are never rewritten, so an index entry
that is old names bytes that are still that object's or gone: no freshness
check is needed. Each peer is refreshed on its own thread, and the pools
directory is listed on another, so a call that blocks on one pool's files (a
partitioned owner's caps or locks, a hung mount) delays only that pool (design
``docs/design/manifest_fs/shared-l2.md`` section 6).
"""

# Future
from __future__ import annotations

# Standard
from typing import Optional
import errno
import logging
import os
import struct
import threading
import time

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs.format import Entry, SegId
from lmcache_l2_plugins.manifest_fs.pool import LoadFirst, read_object

logger = logging.getLogger(__name__)

_ENT = struct.Struct("<IQIQQQI16s")  # segment, offset, length, fmt_fp, crc, digest

PEERS_PER_TICK = 16
MAX_PEERS = 32
# The pools directory is listed on the first tick and every this many after.
DISCOVER_TICKS = 10
REOPEN_ERRNOS = frozenset({errno.ESTALE, errno.ENOENT, errno.EBADF})


class _Table:
    """One peer's index, ``key_hash -> packed entry``, and each segment's keys."""

    def __init__(self) -> None:
        self.index: dict[bytes, bytes] = {}
        self.by_seg: dict[SegId, list[bytes]] = {}

    def apply(self, recs: list[tuple]) -> list[SegId]:
        """Apply log records; returns the segments they drop."""
        dropped = []
        for rec in recs:
            if rec[0] == fmt.REC_PUT:
                e = rec[2]
                self.index[rec[1]] = _ENT.pack(
                    *e.seg, e.off, e.length, e.fmt_fp, e.crc, e.digest
                )
                self.by_seg.setdefault(e.seg, []).append(rec[1])
            elif rec[0] == fmt.REC_DEL:
                e = self.get(rec[1])
                if e is not None and (e.seg, e.off) == rec[2:4]:
                    del self.index[rec[1]]
            elif rec[0] == fmt.REC_DROP:
                dropped.append(rec[1])
                for k in self.by_seg.pop(rec[1], []):
                    e = self.get(k)
                    if e is not None and e.seg == rec[1]:
                        del self.index[k]
        return dropped

    def get(self, khash: bytes) -> Optional[Entry]:
        v = self.index.get(khash)
        if v is None:
            return None
        f = _ENT.unpack(v)
        return Entry(f[0:3], f[3], f[4], f[5], f[6], bytes(f[7]))


class _Peer:
    """Refresh state of one peer pool.

    ``lock`` guards ``table`` and ``data_fds``; ``PeerSet._lock`` guards
    ``reads``; the rest is touched only by the peer's refresh thread.
    """

    def __init__(self, root: str, pool_id: str) -> None:
        self.pool_id = pool_id
        # A read waited busy_wait_s for a slot in vain; cleared when one of
        # its reads returns (PeerSet._lock).
        self.stalled = False
        self.dir = os.path.join(root, "pools", pool_id)
        self.lock = threading.Lock()
        self.table = _Table()
        self.seq_seen = (0, 0)  # (epoch, seq) of the newest super followed
        self.log_name = ""
        self.log_fd = -1
        self.next_block = 0
        self.super_fd = -1
        self.data_fds: dict[SegId, int] = {}
        self.worker: Optional[threading.Thread] = None
        self.kick = threading.Event()  # set by the tick or a nudge: refresh once
        self.idle = threading.Event()  # clear while a refresh runs
        self.idle.set()
        self.kicked_at = 0.0  # monotonic start of the last refresh asked for
        self.reads = 0  # loads in flight
        self.failed: Optional[str] = None
        self.last_error = ""


class PeerSet:
    """Read-only view of every other pool in the namespace.

    Thread safety: ``lookup``, ``read`` and ``status`` may be called from any
    thread. The tick (one thread, or the caller of ``tick``) discovers pools and
    kicks each peer's own refresh thread; only that thread mutates the peer.
    """

    def __init__(
        self,
        root: str,
        own_pool_id: str,
        refresh_s: float,
        start: bool = True,
        max_reads: int = 4,
        busy_wait_s: float = 1.0,
        nudge_s: float = 0.02,
        gate: Optional[LoadFirst] = None,
    ) -> None:
        """Start tailing the namespace's pools.

        Args:
            root: Namespace directory.
            own_pool_id: This server's pool, never read as a peer.
            refresh_s: Tick period; each tick polls up to 16 peers.
            start: Start the refresh thread (tests call ``tick`` by hand).
            max_reads: The caller's I/O threads for peer loads. At most
                ``max_reads - 1`` reads (at least 1) run on one peer, so
                reads blocked on one peer's files cannot take every thread.
            nudge_s: A lookup miss refreshes each idle peer whose last refresh
                started at least this long ago (``nudge``), so keys a peer
                just published are found before the next tick; a miss storm
                costs at most one refresh per peer per ``nudge_s``. 0 turns
                it off.
            gate: The own pool's ``LoadFirst``: a data read counts as a load
                (not the wait for a slot).
            busy_wait_s: How long a read waits for one of those slots before
                it misses as ``busy``. A busy but healthy peer frees a slot
                within one read; a hung one holds the waiting thread at most
                this long.
        """
        self.root = root
        self.own = own_pool_id
        self.refresh_s = refresh_s
        self._peers: list[_Peer] = []
        self._unindexed: set[str] = set()  # pools beyond MAX_PEERS
        self._cursor = 0
        self._ticks = 0
        self._lock = threading.Lock()
        self._max_reads = max(1, max_reads - 1)
        self._busy_wait_s = busy_wait_s
        self._nudge_s = nudge_s
        self._nudged_at = 0.0
        self._gate = gate
        # Set by a lookup miss, served by the refresh loop: lookups never wait
        # and every kick happens on that one thread (or a test's tick).
        self._wake = threading.Event()
        self._slot_freed = threading.Condition(self._lock)
        self._discoverer: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        if start:
            self._thread = threading.Thread(
                target=self._loop, name="manifest-fs-refresh", daemon=True
            )
            self._thread.start()

    def lookup(self, khash: bytes) -> bool:
        """Whether a peer lists ``khash``: a hint, nothing is pinned."""
        for peer in self._snapshot():
            with peer.lock:
                if khash in peer.table.index:
                    return True
        return False

    def read(self, khash: bytes, dst: memoryview, fmt_fp: int) -> Optional[str]:
        """Validated read of a peer object into ``dst``.

        Returns:
            None on success, else the miss reason: ``absent``, ``busy`` (too
            many stuck peer reads), ``errno`` (its segment is gone) or a
            reason of ``read_object``.
        """
        reason = "absent"
        for peer in self._snapshot():
            with peer.lock:
                e = peer.table.get(khash)
            if e is None:
                continue
            if not self._enter_read(peer):
                reason = "busy"  # earlier reads held every slot past the wait
                continue
            try:
                try:
                    fd = self._data_fd(peer, e.seg)
                except OSError:
                    reason = "errno"  # dropped meanwhile; another peer may have it
                    continue
                reason = read_object(fd, khash, e, dst, fmt_fp, self._gate)
            finally:
                self._exit_read(peer)
            if reason is None:
                return None
        return reason

    def tick(self) -> None:
        """Discover new pools, then refresh up to 16 peers round-robin.

        The directory listing and each refresh run on their own threads; the
        tick waits for each at most ``refresh_s`` and skips one whose previous
        run has not returned, so a blocked listing or peer delays the others by
        one ``refresh_s`` at most.
        """
        due = self._ticks % DISCOVER_TICKS == 0
        if due and (self._discoverer is None or not self._discoverer.is_alive()):
            self._discoverer = threading.Thread(
                target=self._discover_logged, name="manifest-fs-discover", daemon=True
            )
            self._discoverer.start()
            self._discoverer.join(self.refresh_s)
        peers = self._snapshot()
        kicked = []
        if peers:
            n = min(len(peers), PEERS_PER_TICK)
            for i in range(n):
                peer = peers[(self._cursor + i) % len(peers)]
                if self._kick(peer):  # else still blocked: only this peer is late
                    kicked.append(peer)
            self._cursor = (self._cursor + n) % len(peers)
        deadline = time.monotonic() + self.refresh_s
        for peer in kicked:
            peer.idle.wait(max(0.0, deadline - time.monotonic()))
        self._ticks += 1

    def nudge(self) -> None:
        """A lookup missed: ask the refresh loop for a refresh of the peers not
        refreshed within ``nudge_s``. Only sets an event: never waits."""
        if self._nudge_s > 0:
            self._wake.set()

    def _nudge_pass(self) -> None:
        """On the refresh loop: kick each idle, non-failed peer whose last
        refresh started ``nudge_s`` ago or more; at most one pass per
        ``nudge_s``, so a miss storm costs one refresh per peer per interval."""
        now = time.monotonic()
        if now - self._nudged_at < self._nudge_s:
            return
        self._nudged_at = now
        for peer in self._snapshot():
            if peer.failed is None and now - peer.kicked_at >= self._nudge_s:
                self._kick(peer)

    def _kick(self, peer: _Peer) -> bool:
        """Start one refresh of ``peer`` on its thread; False if one runs or
        the thread cannot start (the peer stays idle and is retried)."""
        if self._stop.is_set() or not peer.idle.is_set():
            return False
        if peer.worker is None:
            worker = threading.Thread(
                target=self._work,
                args=(peer,),
                name="manifest-fs-refresh-%s" % peer.pool_id,
                daemon=True,  # may sit in a syscall that never returns
            )
            try:
                worker.start()
            except RuntimeError:  # no thread left: try again on a later tick
                logger.exception("manifest_fs: cannot start a refresh thread")
                return False
            peer.worker = worker
        peer.idle.clear()
        peer.kicked_at = time.monotonic()
        peer.kick.set()
        return True

    def status(self) -> dict:
        """Return reader metrics for ``report_status``."""
        peers = self._snapshot()
        with self._lock:
            not_indexed = len(self._unindexed)
        return {
            "peers": len(peers),
            "peer_entries": sum(len(p.table.index) for p in peers),
            "peers_failed": sorted(p.pool_id for p in peers if p.failed),
            "peers_not_indexed": not_indexed,
            # A peer that stays here is blocked in a syscall on its files.
            "peers_refreshing": sum(1 for p in peers if not p.idle.is_set()),
        }

    def close(self) -> None:
        """Stop refreshing and close every peer fd.

        Does not wait for a refresh or listing that is blocked: its
        thread closes the fds when the syscall returns.
        """
        self._stop.set()
        self._wake.set()  # the refresh loop sees _stop at once
        with self._slot_freed:  # reads waiting for a slot miss now
            self._slot_freed.notify_all()
        if self._thread is not None:
            self._thread.join()
        for peer in self._snapshot():
            if peer.worker is None:
                self._close_peer(peer)
                continue
            idle = peer.idle.is_set()
            peer.kick.set()  # the worker sees _stop, closes the peer and exits
            if idle:
                peer.worker.join()
        if self._discoverer is not None:
            self._discoverer.join(self.refresh_s)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _loop(self) -> None:
        next_tick = time.monotonic() + self.refresh_s
        while not self._stop.is_set():
            woke = self._wake.wait(max(0.0, next_tick - time.monotonic()))
            if self._stop.is_set():
                break
            try:
                if woke:
                    self._wake.clear()
                    self._nudge_pass()
                if time.monotonic() >= next_tick:
                    self.tick()
                    next_tick = time.monotonic() + self.refresh_s
            except Exception:
                logger.exception("manifest_fs: refresh tick failed")

    def _work(self, peer: _Peer) -> None:
        """One peer's refresh thread: one refresh per kick until close."""
        while True:
            peer.kick.wait()
            peer.kick.clear()
            if self._stop.is_set():
                break
            try:
                self._refresh(peer)
            except Exception as err:
                logger.exception("manifest_fs: refresh of %s failed", peer.pool_id)
                self._fail(peer, repr(err))
            peer.idle.set()
        self._close_peer(peer)

    def _enter_read(self, peer: _Peer) -> bool:
        """Register a peer read; False if the peer stays at its cap.

        One peer may have at most ``max_reads - 1`` reads in flight, so a
        peer that hangs leaves a thread for the others. At the cap the read
        waits up to ``busy_wait_s`` for a slot: reads of a healthy peer
        finish within that, so more concurrent loads than slots queue
        instead of missing. Once a wait timed out the peer counts as stalled:
        further reads at its cap miss at once, until one of its reads returns,
        so a hung peer holds no thread per key.
        """
        deadline = time.monotonic() + self._busy_wait_s
        with self._slot_freed:
            while peer.reads >= self._max_reads:
                left = deadline - time.monotonic()
                if peer.stalled or left <= 0 or self._stop.is_set():
                    if left <= 0:
                        peer.stalled = True
                    return False
                self._slot_freed.wait(left)
            if self._stop.is_set():  # closed while a slot came free
                return False
            peer.reads += 1
            return True

    def _exit_read(self, peer: _Peer) -> None:
        with self._slot_freed:
            peer.reads -= 1
            peer.stalled = False
            self._slot_freed.notify_all()

    def _snapshot(self) -> list[_Peer]:
        with self._lock:
            return list(self._peers)

    def _discover_logged(self) -> None:
        try:
            self._discover()
        except OSError:
            logger.exception("manifest_fs: cannot list the pools of %s", self.root)

    def _discover(self) -> None:
        """Index new pool directories, the first ``MAX_PEERS`` by name."""
        try:
            ids = sorted(os.listdir(os.path.join(self.root, "pools")))
        except FileNotFoundError:
            return  # no pool was opened in this namespace yet
        with self._lock:
            known = {p.pool_id for p in self._peers}
            for pid in ids:
                if pid == self.own or pid in known or pid in self._unindexed:
                    continue
                if len(self._peers) >= MAX_PEERS:
                    self._unindexed.add(pid)
                    logger.warning(
                        "manifest_fs: more than %d peers; %s is not indexed",
                        MAX_PEERS,
                        pid,
                    )
                    continue
                self._peers.append(_Peer(self.root, pid))
                known.add(pid)

    def _refresh(self, peer: _Peer) -> None:
        try:
            if peer.super_fd < 0:
                path = os.path.join(peer.dir, "super")
                try:
                    peer.super_fd = fmt.open_file(path, os.O_RDONLY)
                except FileNotFoundError:
                    # Looked up before its owner created it, the name may stay
                    # absent in this client's cache for up to a minute (NFS
                    # negative dentries); listing the directory refreshes it.
                    os.listdir(peer.dir)
                    peer.super_fd = fmt.open_file(path, os.O_RDONLY)
            sb = fmt.read_super(peer.super_fd)
            if peer.failed is not None:
                if sb is None or (sb.epoch, sb.seq) <= peer.seq_seen:
                    return
                # The owner wrote a newer super (a restart or a new log): retry.
                logger.info("manifest_fs: reading peer %s again", peer.pool_id)
                peer.failed = None
                peer.log_name = ""
            if sb is None or not sb.log_name or (sb.epoch, sb.seq) < peer.seq_seen:
                # Torn, no log yet, or a late write of an older start: an old
                # log only gets no more records, so keep the current one.
                return
            peer.seq_seen = (sb.epoch, sb.seq)
            if sb.version != fmt.FORMAT_VERSION:
                self._fail(peer, "unknown format version %d" % sb.version)
                return
            if sb.log_name != peer.log_name:
                self._rebuild(peer, sb)
                return
            recs, nxt = fmt.read_log(peer.log_fd, sb, peer.next_block, keys=False)
            with peer.lock:
                gone = peer.table.apply(recs)
                fds = [peer.data_fds.pop(s) for s in gone if s in peer.data_fds]
            for fd in fds:
                os.close(fd)  # an unlinked segment holds space while it is open
            peer.next_block = nxt
            peer.last_error = ""
        except OSError as err:
            if err.errno in REOPEN_ERRNOS:
                self._close_peer(peer)
            if str(err) != peer.last_error:  # a gone pool would log every tick
                peer.last_error = str(err)
                logger.exception("manifest_fs: refresh of %s failed", peer.pool_id)
        except (ValueError, fmt.PoolCorruptError) as err:
            # A log that does not parse, or a pool of another format version:
            # once, not every tick.
            self._fail(peer, str(err))

    def _rebuild(self, peer: _Peer, sb: fmt.Super) -> None:
        """Read a peer's new log from its start into a fresh table, then swap."""
        try:
            fd = fmt.open_file(os.path.join(peer.dir, sb.log_name), os.O_RDONLY)
        except OSError:
            return  # rotated again meanwhile: the next refresh reads the new name
        table = _Table()

        def apply(block, n: int) -> Optional[list]:
            # One block at a time: a whole log of parsed records would leave
            # several times the table's size to the allocator.
            recs = fmt.parse_block(block, sb, n, keys=False)
            return None if recs is None else table.apply(recs)

        try:
            _, nxt = fmt.read_blocks(fd, 0, apply)
        except BaseException:
            os.close(fd)
            raise
        live = {_ENT.unpack(v)[:3] for v in table.index.values()}
        with peer.lock:
            peer.table = table
            stale = [s for s in peer.data_fds if s not in live]
            fds = [peer.data_fds.pop(s) for s in stale]
        if peer.log_fd >= 0:
            fds.append(peer.log_fd)
        # The new state first: a failed close must not lose the new log fd.
        peer.log_fd, peer.log_name, peer.next_block = fd, sb.log_name, nxt
        fmt.close_fds(fds)

    def _data_fd(self, peer: _Peer, seg: SegId) -> int:
        with peer.lock:
            fd = peer.data_fds.get(seg)
        if fd is not None:
            return fd
        # Open outside the lock: lookups take it, and an open can hang on a
        # hard mount.
        new = fmt.open_file(os.path.join(peer.dir, fmt.seg_name(seg)), os.O_RDONLY)
        with peer.lock:
            # Closed, or its DROP was applied while it was opened: keeping
            # the fd would pin an unlinked file.
            gone = self._stop.is_set() or seg not in peer.table.by_seg
            fd = new if gone else peer.data_fds.setdefault(seg, new)
        if gone or fd != new:
            os.close(new)
        if gone:
            raise OSError(errno.EBADF, "peer set is closed or segment dropped")
        return fd

    def _fail(self, peer: _Peer, why: str) -> None:
        if peer.failed is None:
            with peer.lock:
                peer.table = _Table()  # its keys miss from now
                fds, peer.data_fds = list(peer.data_fds.values()), {}
            fmt.close_fds(fds)  # or they would keep dropped segments on disk
            peer.failed = why
            logger.error("manifest_fs: peer %s fails closed: %s", peer.pool_id, why)

    def _close_peer(self, peer: _Peer) -> None:
        """Drop a peer's fds; it is reopened (and its log reread) on demand.

        The files may be another pool's after reopening: a recreated pool
        restarts at epoch 1.
        """
        peer.seq_seen = (0, 0)
        with peer.lock:
            fds, peer.data_fds = list(peer.data_fds.values()), {}
            peer.log_name = ""  # forces a rebuild after reopening
        if peer.log_fd >= 0:
            fds.append(peer.log_fd)
            peer.log_fd = -1
        if peer.super_fd >= 0:
            fds.append(peer.super_fd)
            peer.super_fd = -1
        fmt.close_fds(fds)
