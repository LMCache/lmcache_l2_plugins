# SPDX-License-Identifier: Apache-2.0
"""Read-only peers: discovery, log tailing, per-peer indexes, isolation of
blocked or broken peers, races and crashes under a reader."""

# Standard
from dataclasses import replace
import errno
import fcntl
import os
import random
import shutil
import signal
import struct
import subprocess
import sys
import threading
import time

# Third Party
from manifest_fs_helpers import (
    HERE,
    QUARTER,
    SEG,
    crash_child,
    item,
    make_pool,
    payload,
    power_loss,
    power_loss_child,
    read_journal,
    read_super_of,
    seg_path,
    size_of,
)
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs import peers as peers_mod
from lmcache_l2_plugins.manifest_fs import pool as pool_mod
from lmcache_l2_plugins.manifest_fs.peers import PeerSet

# Generous: a loaded 2-vCPU CI runner can stall a thread for seconds. Hangs
# that tests inject last HANG_S, far longer than any bound they assert.
WAIT_S = 60.0
HANG_S = 120.0


def _owner(root, pool_id, **kw):
    return make_pool(root, pool_id=pool_id, **kw)


def _reader(root, pool_id="r", **kw):
    # refresh_s bounds how long tick() waits for the peer refresh threads.
    return PeerSet(root, pool_id, 1.0, start=False, **kw)


def _wait_until(cond, timeout: float = WAIT_S) -> None:
    """Poll ``cond`` until it holds; fail after ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, "condition not met in %.0f s" % timeout
        time.sleep(0.01)


def _settle(peers):
    """Tick until no peer refresh is still running (log rebuilds take longer)."""
    peers.tick()
    _wait_until(lambda: not peers.status()["peers_refreshing"])
    peers.tick()


def _read(peers, it):
    dst = payload(it[2].nbytes, 0)
    reason = peers.read(it[0], dst, it[3])
    return reason, bytes(dst)


def _rotate(pool, root):
    """Make ``pool`` rotate its log (same epoch, a new log name).

    A log rotates only when an append would pass its preallocated size, so
    the pool must have been opened with a small ``pool_mod.LOG_MIN_BLOCKS``.
    """
    name = read_super_of(root, pool.pool_id).log_name
    for i in range(50):
        pool.store([item(90_000 + i, 100)])
        pool.delete([item(90_000 + i, 1)[0]])
        if read_super_of(root, pool.pool_id).log_name != name:
            return
    raise AssertionError("the log did not rotate")


def _write_super(root, pool_id, sb):
    """Write a super copy as a stray writer would."""
    fd = fmt.open_file(os.path.join(root, "pools", pool_id, "super"), os.O_RDWR)
    try:
        fmt.write_super(fd, sb)
    finally:
        os.close(fd)


def _inode_of_super(root, pool_id):
    return os.stat(os.path.join(root, "pools", pool_id, "super")).st_ino


def _refresh_threads():
    return [
        t for t in threading.enumerate() if t.name.startswith("manifest-fs-refresh-")
    ]


def _open_fds():
    return len(os.listdir("/proc/self/fd"))


def _fds_on(name):
    out = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            if name in os.readlink("/proc/self/fd/" + fd):
                out.append(fd)
        except OSError:
            pass
    return out


# --------------------------------------------------------------------------
# Discovery
# --------------------------------------------------------------------------


def test_new_pool_dirs_are_discovered_every_discover_ticks(root, monkeypatch):
    """The pools directory is listed on the first tick and every
    DISCOVER_TICKS ticks after, not on every tick."""
    a = _owner(root, "a")
    pools = os.path.join(root, "pools")
    listings = []
    real = os.listdir

    def counting(path="."):
        if os.path.realpath(path) == os.path.realpath(pools):
            listings.append(path)
        return real(path)

    monkeypatch.setattr(os, "listdir", counting)
    peers = _reader(root)
    peers.tick()
    assert peers.status()["peers"] == 1 and len(listings) == 1
    b = _owner(root, "b")
    y = item(2, 9000)
    b.store([y])
    for _ in range(peers_mod.DISCOVER_TICKS - 1):
        peers.tick()
    assert peers.status()["peers"] == 1 and len(listings) == 1
    peers.tick()  # tick DISCOVER_TICKS: listed again
    _settle(peers)
    assert peers.status()["peers"] == 2 and len(listings) == 2
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()
    b.close()


def test_a_namespace_without_pools_yet_is_not_an_error(root):
    peers = _reader(root)
    _settle(peers)
    assert peers.status()["peers"] == 0
    a = _owner(root, "a")
    x = item(1, 100)
    a.store([x])
    for _ in range(peers_mod.DISCOVER_TICKS):
        peers.tick()
    _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


# --------------------------------------------------------------------------
# Tailing and validated reads
# --------------------------------------------------------------------------


def test_peer_reads_validated_bytes_and_sees_deletes(root):
    a = _owner(root, "a")
    peers = _reader(root)
    x, y = item(1, 9000), item(2, 70_000)
    a.store([x, y])
    assert _read(peers, x)[0] == "absent"  # not refreshed yet
    _settle(peers)
    assert peers.lookup(x[0])
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    assert _read(peers, (x[0], x[1], x[2], 8))[0] == "fmt"
    a.delete([x[0]])
    _settle(peers)
    assert not peers.lookup(x[0])
    assert _read(peers, x)[0] == "absent"
    st = peers.status()
    assert (st["peers"], st["peer_entries"], st["peers_failed"]) == (1, 1, [])
    peers.close()
    a.close()


@pytest.mark.parametrize("torn", [False, True])
def test_put_visible_before_its_data_is_a_miss_then_a_hit(root, monkeypatch, torn):
    """Data is not synced before its PUT, so a peer can read the PUT while
    the range still holds zeros, or (``torn``) only its first block landed
    (write-behind on the owner's client); that read is a miss, never wrong
    bytes, and once the write lands the same entry is a hit."""
    a = _owner(root, "a")
    peers = _reader(root)
    held = []
    real = fmt.pwrite_full

    def write_behind(fd, bufs, off, n):
        if "/seg." in os.readlink("/proc/self/fd/%d" % fd):
            held.append((fd, [bytes(b) for b in bufs], off, n))
        else:
            real(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", write_behind)
    x = item(2, 9000)
    assert a.store([x])[1]
    monkeypatch.setattr(fmt, "pwrite_full", real)
    _settle(peers)
    assert peers.lookup(x[0])
    ((fd, bufs, off, n),) = held
    buf = fmt.aligned_buffer(n)
    buf[:] = b"".join(bufs)
    if torn:  # the first block lands, the rest of the payload does not
        real(fd, [memoryview(buf)[: fmt.BLOCK]], off, fmt.BLOCK)
    reason, got = _read(peers, x)
    assert reason == "crc" and got != bytes(x[2])
    real(fd, [buf], off, n)  # the writeback lands
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_a_stale_entry_after_a_drop_misses_or_reads_the_right_bytes(root):
    """A reader that has not seen the DROP yet still holds the dropped
    segment's entries; they read that object's bytes or miss. The DROP then
    removes them and closes the reader's fd on the unlinked file."""
    a = _owner(root, "a")
    peers = _reader(root)
    first = [item(i, QUARTER) for i in range(4)]
    a.store(first)
    seg1 = fmt.seg_name(a.lookup(first[0][0]).seg)
    _settle(peers)
    assert _read(peers, first[0]) == (None, bytes(first[0][2]))  # opens seg1
    for i in range(4, 13):  # the thirteenth needs a fourth segment: one drops
        assert a.store([item(i, QUARTER)])[1]
    assert a.lookup(first[2][0]) is None  # seg1 dropped and unlinked
    reason, data = _read(peers, first[2])
    assert reason is not None or data == bytes(first[2][2])
    assert reason in (None, "errno")
    _settle(peers)
    assert _read(peers, first[2])[0] == "absent"
    assert _fds_on(seg1) == []
    assert _read(peers, item(8, QUARTER)) == (None, bytes(item(8, QUARTER)[2]))
    peers.close()
    a.close()


def test_a_rebuild_applies_a_log_of_many_blocks_one_block_at_a_time(root, monkeypatch):
    owner = _owner(root, "a")
    items = [item(i, 100) for i in range(300)]
    for i in range(0, 300, 30):
        owner.store(items[i : i + 30])
    owner.delete([items[0][0]])
    batches = []
    apply = peers_mod._Table.apply
    monkeypatch.setattr(
        peers_mod._Table,
        "apply",
        lambda self, recs: batches.append(len(recs)) or apply(self, recs),
    )
    peers = _reader(root)
    try:
        _settle(peers)
        # Never the whole log at once: each call is one 4 KiB block.
        assert sum(1 for n in batches if n) > 5 and max(batches) < 60
        assert peers.status()["peer_entries"] == 299
        assert not peers.lookup(items[0][0])
        assert all(peers.lookup(it[0]) for it in items[1:])
        assert _read(peers, items[1]) == (None, bytes(items[1][2]))
    finally:
        peers.close()
        owner.close()


@pytest.mark.parametrize("event", ["rotate", "restart"])
def test_peer_log_switch_rebuilds_off_the_tick(root, monkeypatch, event):
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # small logs: _rotate
    a = _owner(root, "a")
    peers = _reader(root)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)
    if event == "rotate":
        _rotate(a, root)
    else:
        a.close()
        a = _owner(root, "a")
    y = item(2, 9000)
    a.store([y])
    peers.tick()  # the rebuild runs on this peer's refresh thread only

    def rebuilt():
        if peers.status()["peer_entries"] == 2 and _read(peers, y)[0] is None:
            return True
        _settle(peers)
        return False

    _wait_until(rebuilt)
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_reader_skips_its_own_pool(root):
    a = _owner(root, "a")
    peers = _reader(root, pool_id="a")
    a.store([item(1, 100)])
    _settle(peers)
    assert peers.status()["peers"] == 0
    peers.close()
    a.close()


def test_same_key_in_two_pools_tables_never_merge(root):
    """A DEL removes only its own pool's object; a DEL and a new PUT of the
    same key between two refreshes leave the new object listed."""
    a, c = _owner(root, "a"), _owner(root, "c")
    peers = _reader(root)
    k_a = item(1, 9000)
    k_c = (k_a[0], k_a[1], payload(9000, 77), k_a[3])  # same key, other bytes
    a.store([k_a])
    c.store([k_c])
    _settle(peers)
    assert _read(peers, k_a) == (None, bytes(k_a[2]))  # name order: a first
    a.delete([k_a[0]])
    _settle(peers)
    assert _read(peers, k_c) == (None, bytes(k_c[2]))
    c.delete([k_c[0]])
    k_c2 = (k_a[0], k_a[1], payload(9000, 78), k_a[3])
    c.store([k_c2])
    _settle(peers)
    assert _read(peers, k_c2) == (None, bytes(k_c2[2]))
    peers.close()
    a.close()
    c.close()


def _append_raw(root, pool_id, records):
    """Append ``records`` as one block at the end of a pool's current log."""
    sb = read_super_of(root, pool_id)
    fd = os.open(os.path.join(root, "pools", pool_id, sb.log_name), os.O_RDWR)
    try:
        _, nxt = fmt.read_log(fd, sb, 0)
        os.pwrite(fd, fmt.pack_blocks(records, sb, nxt), nxt * fmt.BLOCK)
    finally:
        os.close(fd)


def test_malformed_log_fails_only_that_peer_until_a_newer_super(root, monkeypatch):
    """A valid log block with an unknown record type fails its peer closed:
    its keys miss, the other peers go on; once the owner writes a newer super
    (here a new log), the peer is read again."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # small logs: _rotate
    a, b = _owner(root, "a"), _owner(root, "b")
    peers = _reader(root)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    b.store([y])
    _settle(peers)
    _append_raw(root, "a", [b"\x05" + bytes(15)])
    _settle(peers)
    assert peers.status()["peers_failed"] == ["a"]
    assert not peers.lookup(x[0]) and _read(peers, x)[0] == "absent"
    a.store([item(3, 100)])
    _settle(peers)
    assert not peers.lookup(item(3, 1)[0])  # same super: still failed
    assert _read(peers, y) == (None, bytes(y[2]))
    _rotate(a, root)
    _settle(peers)
    assert peers.status()["peers_failed"] == []
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, item(3, 100)) == (None, bytes(item(3, 100)[2]))
    peers.close()
    a.close()
    b.close()


def test_unknown_format_version_fails_the_peer(root):
    a = _owner(root, "a")
    peers = _reader(root)
    a.store([item(1, 100)])
    _settle(peers)
    sb = read_super_of(root)
    _write_super(root, "a", replace(sb, seq=sb.seq + 1, version=sb.version + 1))
    _settle(peers)
    assert peers.status()["peers_failed"] == ["a"]
    assert not peers.lookup(item(1, 1)[0])
    peers.close()
    a.close()


def test_peer_without_a_log_yet_is_skipped(root):
    """A pool directory without a super, or whose super names no log yet,
    is not an error."""
    os.makedirs(os.path.join(root, "pools", "bare"))
    os.makedirs(os.path.join(root, "pools", "empty"))
    fd = os.open(os.path.join(root, "pools", "empty", "super"), os.O_RDWR | os.O_CREAT)
    fmt.write_super(fd, fmt.Super(seq=1, epoch=1, nonce=7, log_name=""))
    os.close(fd)
    a = _owner(root, "a")
    peers = _reader(root)
    x = item(1, 100)
    a.store([x])
    _settle(peers)
    st = peers.status()
    assert (st["peers"], st["peers_failed"]) == (3, [])
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


@pytest.mark.parametrize("damage", ["older", "torn"])
def test_reader_ignores_a_super_that_moves_back(root, monkeypatch, damage):
    """A late write of an older super copy over the newest slot, or a torn
    newest copy, leaves the older copy (lower seq) as the newest valid one:
    the reader keeps its table instead of rebuilding from the old log, and
    follows the owner again at its next rotation."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # small logs: _rotate
    a = _owner(root, "a")
    peers = _reader(root)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    _rotate(a, root)
    a.store([y])
    _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    sb = read_super_of(root)
    if damage == "older":
        _write_super(root, "a", replace(sb, seq=sb.seq - 2, log_name="log.0"))
    else:
        path = os.path.join(root, "pools", "a", "super")
        with open(path, "r+b") as f:
            f.seek((sb.seq % 2) * fmt.BLOCK + 100)
            f.write(b"\xff" * 16)
    assert read_super_of(root).seq < sb.seq
    _settle(peers)
    assert peers.status()["peers_failed"] == []
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    _rotate(a, root)
    z = item(3, 9000)
    a.store([z])
    _settle(peers)
    assert _read(peers, z) == (None, bytes(z[2]))
    peers.close()
    a.close()


@pytest.mark.parametrize("broken", ["a-open", "b-open", "a-corrupt"])
def test_a_peer_read_that_fails_falls_back_to_another(root, monkeypatch, broken):
    """A segment that cannot be opened, or a copy that fails validation, in
    one peer is a miss there; the read goes on to the next peer listing it."""
    a, b = _owner(root, "a"), _owner(root, "b")
    x = item(1, 9000)
    a.store([x])
    b.store([x])
    peers = _reader(root)
    try:
        _settle(peers)
        pid, how = broken.split("-")
        if how == "open":
            real = fmt.open_file
            bad = os.path.join(root, "pools", pid, "seg.")

            def fail_one(path, flags):
                if path.startswith(bad):
                    raise OSError(errno.EIO, "injected")
                return real(path, flags)

            monkeypatch.setattr(fmt, "open_file", fail_one)
        else:
            e = a.lookup(x[0])
            with open(seg_path(a, e), "r+b") as f:
                f.seek(e.off + 10)
                f.write(b"\x99")
        assert _read(peers, x) == (None, bytes(x[2]))
    finally:
        peers.close()
        a.close()
        b.close()


def test_two_owners_of_one_pool_give_readers_right_bytes_or_misses(root, monkeypatch):
    """Locks that do not reach (one process here): each owner writes its own
    segments, so a reader of that pool never gets mixed bytes."""
    a = _owner(root, "a")
    with monkeypatch.context() as m:  # as on two clients: no in-process guard
        m.setattr(pool_mod, "_owned", set())
        b = make_pool(root)
    peers = _reader(root)
    items = [item(i, 6000 + i) for i in range(40)]
    for i, it in enumerate(items):
        (a if i % 2 else b).store([it])
    _settle(peers)
    got = 0
    for it in items:
        reason, data = _read(peers, it)
        if reason is None:
            got += 1
            assert data == bytes(it[2])
    assert got > 0
    peers.close()
    a.close()
    b.close()


# --------------------------------------------------------------------------
# Peer failures stay local to that peer
# --------------------------------------------------------------------------


def test_one_broken_peer_does_not_stall_the_others(root, monkeypatch):
    """An unexpected error refreshing one peer fails that peer only."""
    bad, good = _owner(root, "bad"), _owner(root, "good")
    peers = _reader(root)
    x = item(1, 9000)
    good.store([x])
    bad_ino = _inode_of_super(root, "bad")
    real = fmt.read_super

    def broken(fd):
        if os.fstat(fd).st_ino == bad_ino:
            raise RuntimeError("malformed peer")
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", broken)
    for _ in range(3):
        _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))
    assert peers.status()["peers_failed"] == ["bad"]
    monkeypatch.undo()
    peers.close()
    bad.close()
    good.close()


def test_blocked_peer_does_not_stall_the_others(root, monkeypatch):
    """A refresh that never returns (a partitioned owner's caps, a hung mount)
    leaves the other peers refreshing; the blocked peer keeps serving its last
    index (its segments are immutable), and close() neither waits for it nor
    leaks its thread or fds."""
    blk, good = _owner(root, "blk"), _owner(root, "good")
    x, y = item(1, 9000), item(2, 9000)
    good.store([x])
    blk.store([y])
    fds = _open_fds()
    peers = _reader(root)
    _settle(peers)
    blk_ino = _inode_of_super(root, "blk")
    release = threading.Event()
    real = fmt.read_super

    def hang(fd):
        if os.fstat(fd).st_ino == blk_ino:
            release.wait(HANG_S)
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", hang)
    for i in range(4):
        z = item(10 + i, 9000)
        good.store([z])
        peers.tick()
        assert _read(peers, z) == (None, bytes(z[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    assert peers.status()["peers_refreshing"] == 1
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4  # not the HANG_S block
    assert len(_refresh_threads()) == 1  # the blocked one, until its syscall returns
    release.set()
    _wait_until(lambda: not _refresh_threads())
    assert _open_fds() == fds
    blk.close()
    good.close()


def test_blocked_pool_listing_does_not_stall_the_peers(root, monkeypatch):
    """A listing of the pools directory that never returns (a partitioned
    client's caps or tokens on the shared directory) delays only discovery:
    every known peer keeps refreshing, ticks keep their period, and close()
    returns."""
    a, b = _owner(root, "a"), _owner(root, "b")
    a.store([item(1, 9000)])
    b.store([item(2, 9000)])
    peers = _reader(root)
    _settle(peers)
    pools = os.path.realpath(os.path.join(root, "pools"))
    release = threading.Event()
    real = os.listdir

    def blocking(path="."):
        if os.path.realpath(path) == pools:
            release.wait(HANG_S)
        return real(path)

    monkeypatch.setattr(os, "listdir", blocking)
    for i in range(2 * peers_mod.DISCOVER_TICKS):
        xa, xb = item(10 + i, 9000), item(40 + i, 9000)
        a.store([xa])
        b.store([xb])
        t0 = time.monotonic()
        peers.tick()
        # One refresh_s (1 s) for the blocked listing, once; then none.
        # The bound only tells that wait apart from the HANG_S block.
        assert time.monotonic() - t0 < WAIT_S / 4
        assert _read(peers, xa) == (None, bytes(xa[2]))
        assert _read(peers, xb) == (None, bytes(xb[2]))
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4
    release.set()
    monkeypatch.undo()
    a.close()
    b.close()


def test_reader_opens_peer_files_read_only(root):
    """A reader holds no write-open fd on files it only reads (a peer's
    super, log and segments), so it holds no write caps or tokens that
    another client's metadata call would have to wait for."""
    a = _owner(root, "a")
    x = item(1, 9000)
    a.store([x])
    a.close()  # the owner's own fds would be shared with the reader here
    peers = _reader(root)
    _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))  # opens the segment
    seen = 0
    for name in os.listdir("/proc/self/fd"):
        try:
            target = os.readlink("/proc/self/fd/" + name)
        except OSError:
            continue
        if target.startswith(os.path.realpath(root)):
            seen += 1
            flags = fcntl.fcntl(int(name), fcntl.F_GETFL)
            assert flags & os.O_ACCMODE == os.O_RDONLY, target
    assert seen >= 3  # super, log, segment
    peers.close()


def test_blocked_first_open_does_not_stall_the_others(root, monkeypatch):
    """A first open of one peer's super that hangs (a reader starting while
    that owner is partitioned) blocks only that peer: other pools are still
    discovered and read, and close() returns."""
    blk, good = _owner(root, "blk"), _owner(root, "good")
    x = item(1, 9000)
    good.store([x])
    blk_super = os.path.realpath(os.path.join(root, "pools", "blk", "super"))
    release = threading.Event()
    real = fmt.open_file

    def hang(path, flags):
        if os.path.realpath(path) == blk_super:
            release.wait(HANG_S)
        return real(path, flags)

    monkeypatch.setattr(fmt, "open_file", hang)
    blk.close()  # stopped, or another client: only the reader's open hangs
    fds = _open_fds()
    peers = _reader(root)
    peers.tick()
    late = _owner(root, "late")  # appears while blk's open hangs
    y = item(2, 9000)
    late.store([y])
    for _ in range(peers_mod.DISCOVER_TICKS + 1):
        peers.tick()
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    assert peers.status()["peers_refreshing"] == 1
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4  # not the HANG_S block
    release.set()
    _wait_until(lambda: not _refresh_threads())
    late.close()
    assert _open_fds() == fds
    good.close()


def test_blocked_peer_reads_are_capped(root, monkeypatch):
    """One peer may have at most max_reads - 1 reads in flight, of any age,
    so a peer that hangs leaves a thread for the others: past the cap its
    loads miss as busy after the slot wait, and a healthy peer still reads."""
    blk, good = _owner(root, "blk"), _owner(root, "good")
    x, y = item(1, 9000), item(2, 9000)
    good.store([x])
    blk.store([y])
    peers = PeerSet(root, "r", 0.05, start=False, max_reads=4, busy_wait_s=0.2)
    _settle(peers)
    release = threading.Event()
    entered = threading.Semaphore(0)
    real = peers_mod.read_object

    def hang(*args):
        if threading.current_thread().name.startswith("hang"):
            entered.release()
            release.wait(HANG_S)
        return real(*args)

    monkeypatch.setattr(peers_mod, "read_object", hang)
    results = []
    hung = []
    for i in range(3):
        hung.append(
            threading.Thread(
                target=lambda: results.append(_read(peers, y)), name="hang-%d" % i
            )
        )
        hung[-1].start()
        assert entered.acquire(timeout=WAIT_S)
    t0 = time.monotonic()
    assert _read(peers, y)[0] == "busy"  # 3 in flight on blk: the cap
    assert 0.2 <= time.monotonic() - t0 < WAIT_S  # after the slot wait, bounded
    time.sleep(0.1)  # longer than refresh_s: still only blk's cap applies
    t0 = time.monotonic()
    assert _read(peers, y)[0] == "busy"
    assert time.monotonic() - t0 < 0.1  # stalled: no wait per further key
    assert _read(peers, x) == (None, bytes(x[2]))  # a healthy peer reads
    release.set()
    for t in hung:
        t.join()
    assert results == [(None, bytes(y[2]))] * 3
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    blk.close()
    good.close()


def test_reads_past_the_cap_of_a_healthy_peer_wait_for_a_slot(root, monkeypatch):
    """More concurrent loads of one healthy peer than its slots: the extra
    read waits for a slot and hits instead of missing as busy."""
    a = _owner(root, "a")
    x = item(1, 9000)
    a.store([x])
    peers = PeerSet(root, "r", 0.05, start=False, max_reads=4, busy_wait_s=WAIT_S)
    _settle(peers)
    gate = threading.Event()
    entered = threading.Semaphore(0)
    real = peers_mod.read_object

    def slow(*args):
        if threading.current_thread().name.startswith("slow"):
            entered.release()
            gate.wait(HANG_S)
        return real(*args)

    monkeypatch.setattr(peers_mod, "read_object", slow)
    results = []
    slow_threads = [
        threading.Thread(
            target=lambda: results.append(_read(peers, x)), name="slow-%d" % i
        )
        for i in range(3)
    ]
    for th in slow_threads:
        th.start()
        assert entered.acquire(timeout=WAIT_S)
    extra = []
    th4 = threading.Thread(target=lambda: extra.append(_read(peers, x)))
    th4.start()
    time.sleep(0.2)
    assert not extra  # at the cap: waiting, not refused
    gate.set()
    for th in slow_threads + [th4]:
        th.join(WAIT_S)
    assert results == [(None, bytes(x[2]))] * 3
    assert extra == [(None, bytes(x[2]))]
    peers.close()
    a.close()


def test_a_segment_dropped_while_its_file_opens_is_not_kept_open(root, monkeypatch):
    """A peer read opens a segment while the refresh applies its DROP: the
    new fd is closed (it would pin the unlinked file) and the read misses."""
    a = _owner(root, "a")
    peers = _reader(root)
    first = [item(i, QUARTER) for i in range(4)]
    a.store(first)
    seg1 = fmt.seg_name(a.lookup(first[0][0]).seg)
    _settle(peers)
    real = fmt.open_file

    def drop_meanwhile(path, flags):
        fd = real(path, flags)
        if path.endswith(seg1):
            for i in range(4, 13):  # the owner drops seg1 ...
                a.store([item(i, QUARTER)])
            _settle(peers)  # ... and this reader applies the DROP
        return fd

    monkeypatch.setattr(fmt, "open_file", drop_meanwhile)
    assert _read(peers, first[0])[0] == "errno"
    monkeypatch.undo()
    assert _fds_on(seg1) == []
    assert _read(peers, first[0])[0] == "absent"
    peers.close()
    a.close()


def test_recreated_pool_is_read_after_an_estale_reopen(root, monkeypatch):
    """A recreated pool restarts at epoch 1, seq 1: a reopen after ESTALE (an
    NFS client's view of the replaced files) must not compare it with the old
    pool's epoch and seq."""
    a = _owner(root, "a")
    for _ in range(4):
        a.close()
        a = _owner(root, "a")  # the old pool's epoch and seq are ahead
    peers = _reader(root)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    _settle(peers)
    assert _read(peers, x)[0] is None
    a.close()
    shutil.rmtree(os.path.join(root, "pools", "a"))
    crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(2, 9000)])
        pool.close()
        """,
    )
    real, raised = fmt.read_super, []

    def estale_once(fd):
        if not raised:
            raised.append(fd)
            raise OSError(errno.ESTALE, "stale file handle")
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", estale_once)
    for _ in range(5):
        _settle(peers)
    assert raised and _read(peers, y) == (None, bytes(y[2]))
    peers.close()


def test_the_first_32_pools_by_name_are_indexed_and_the_rest_counted(root, monkeypatch):
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 64)  # 34 pools stay cheap
    ids = [f"p{i:02d}" for i in range(peers_mod.MAX_PEERS + 2)]
    pools = {}
    for i, pid in reversed(list(enumerate(ids))):  # created out of name order
        pool, it = _owner(root, pid), item(i + 1, 100)
        pool.store([it])
        pools[pid] = (pool, it)
    peers = _reader(root)
    try:
        _settle(peers)
        indexed = {pid for pid, (_, it) in pools.items() if peers.lookup(it[0])}
        assert indexed == set(ids[: peers_mod.MAX_PEERS])
        st = peers.status()
        assert (st["peers"], st["peers_not_indexed"]) == (peers_mod.MAX_PEERS, 2)
        pools[ids[0]][0].close()  # a stopped pool keeps its slot
        late, z = _owner(root, "a-late"), item(999, 100)  # sorts first
        late.store([z])
        pools["a-late"] = (late, z)
        for _ in range(peers_mod.DISCOVER_TICKS):
            peers.tick()
        _settle(peers)
        assert peers.lookup(pools[ids[0]][1][0])
        assert not peers.lookup(z[0]) and not peers.lookup(pools[ids[-1]][1][0])
        assert peers.status()["peers_not_indexed"] == 3
    finally:
        peers.close()
        for pid, (pool, _) in pools.items():
            if pid != ids[0]:
                pool.close()


def test_a_later_copy_survives_an_earlier_del_on_a_reader(root):
    """A DEL names its entry: tailed after a newer PUT of the same key, it
    leaves the newer copy listed; a DEL of the current entry removes it."""
    a = _owner(root, "a")
    peers = _reader(root)
    x = item(1, 9000)
    old = a.store([x])[0][0][1]
    a.delete([x[0]])
    new = a.store([x])[0][0][1]
    _settle(peers)
    _append_raw(root, "a", [fmt.encode_del(x[0], old)])
    _settle(peers)
    assert peers.lookup(x[0]) and _read(peers, x) == (None, bytes(x[2]))
    _append_raw(root, "a", [fmt.encode_del(x[0], new)])
    _settle(peers)
    assert not peers.lookup(x[0])
    peers.close()
    a.close()


# --------------------------------------------------------------------------
# Two processes, races with real time, crashes under a reader
# --------------------------------------------------------------------------


CHILD = """
import sys
sys.path.insert(0, %(here)r)
import torch
from test_manifest_fs_adapter import Arena, key, make_adapter, store
arena = Arena()
adapter = make_adapter(%(root)r, arena.desc(), pool_id="writer", refresh_ms=50)
keys = [key(i) for i in range(4)]
objs = [arena.obj((2, 16, 64, 8), fill=i + 0.25) for i in range(4)]
assert store(adapter, keys, objs)
print("stored", flush=True)
sys.stdin.readline()
adapter.delete([keys[0]])
print("deleted", flush=True)
sys.stdin.readline()
adapter.close()
"""


def test_two_processes_two_pools_cross_read(root):
    """A second server process reads the first one's pool, then sees a delete."""
    # Third Party
    from test_manifest_fs_adapter import Arena, key, load, lookup, make_adapter
    import torch

    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    child = subprocess.Popen(
        [sys.executable, "-c", CHILD % {"here": HERE, "root": root}],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    )
    reader = None
    try:
        assert child.stdout.readline().strip() == "stored"
        arena = Arena()
        reader = make_adapter(root, arena.desc(), pool_id="reader", refresh_ms=50)
        keys = [key(i) for i in range(4)]
        _wait_until(lambda: lookup(reader, keys) == [True] * 4)
        dst = [arena.obj((2, 16, 64, 8)) for _ in keys]
        assert load(reader, keys, dst) == [True] * 4
        for i, d in enumerate(dst):
            assert torch.all(d.tensor == i + 0.25)
        assert reader.report_status()["peers"] == 1
        child.stdin.write("\n")
        child.stdin.flush()
        assert child.stdout.readline().strip() == "deleted"
        _wait_until(lambda: lookup(reader, keys[:1]) == [False])
        got = load(reader, keys, [arena.obj((2, 16, 64, 8)) for _ in keys])
        assert got == [False, True, True, True]
        assert reader.get_usage().total_bytes_used == 0  # peers are not counted
        assert reader.report_status()["peers_failed"] == []
    finally:
        if reader is not None:
            reader.close()
        child.stdin.write("\n")
        child.stdin.close()
        assert child.wait(timeout=30) == 0


def _versioned(k: int, v: int, n: int = 6000) -> tuple:
    """Item for key ``k`` whose bytes encode (k, v), so any mix-up is visible."""
    it = item(k, n)
    data = struct.pack("<QQ", k, v) + random.Random(k * 1_000_003 + v).randbytes(n - 16)
    buf = payload(n, 0)
    buf[:] = data
    return it[0], it[1], buf, it[3]


def _check(k: int, data: bytes) -> bool:
    kk, v = struct.unpack_from("<QQ", data)
    return kk == k and data == bytes(_versioned(k, v, len(data))[2])


def test_churn_race_never_returns_wrong_bytes(root):
    """Real threads: an owner re-storing every key under new versions as fast
    as it can, dropping segments all the time, raced by readers on a fast
    refresh; every accepted read is exact."""
    owner = _owner(root, "a")
    peers = PeerSet(root, "r", 0.003, start=True)
    keys, size = 8, SEG // 16
    stop = threading.Event()
    counts = {"ok": 0, "wrong": 0}
    reasons: dict = {}

    def churn():
        v = 0
        owner.store([_versioned(k, 0, size) for k in range(keys)])
        while not stop.is_set():
            v += 1
            for k in range(keys):
                owner.delete([item(k, 1)[0]])
                owner.store([_versioned(k, v, size)])

    def reader(seed):
        rng = random.Random(seed)
        while not stop.is_set():
            k = rng.randrange(keys)
            dst = payload(size, 0)
            reason = peers.read(item(k, 1)[0], dst, 7)
            if reason is None:
                counts["ok"] += 1
                counts["wrong"] += not _check(k, bytes(dst))
            else:
                reasons[reason] = reasons.get(reason, 0) + 1

    ts = [threading.Thread(target=churn)] + [
        threading.Thread(target=reader, args=(s,)) for s in range(3)
    ]
    for t in ts:
        t.start()
    time.sleep(3)
    stop.set()
    for t in ts:
        t.join(30)
    peers.close()
    owner.close()
    print("reads", counts, "misses", reasons)
    assert counts["wrong"] == 0 and counts["ok"] > 0
    assert owner.status()["dropped_segments"] > 0


SIGSTOP_READER = """
import os, sys, time
sys.path.insert(0, %(here)r)
from manifest_fs_helpers import QUARTER, item, payload
from lmcache_l2_plugins.manifest_fs import peers as peers_mod
from lmcache_l2_plugins.manifest_fs.peers import PeerSet
peers = PeerSet(%(root)r, "r", 0.02, start=True)
x = item(1, QUARTER)
while peers.read(x[0], payload(x[2].nbytes, 0), 7) is not None:
    time.sleep(0.02)
real = peers_mod.read_object
def pause(*args):
    peers_mod.read_object = real
    print("resolved", flush=True)
    sys.stdin.readline()  # the parent answers at once, then stops us
    return real(*args)
peers_mod.read_object = pause
dst = payload(x[2].nbytes, 0)
reason = peers.read(x[0], dst, 7)
print("result", reason, bytes(dst) == bytes(x[2]), flush=True)
peers.close()
"""


def test_sigstopped_reader_misses_or_reads_the_right_bytes(root):
    """A reader process stopped right before its read while the owner drops
    the object's segment and fills new ones never accepts other bytes."""
    owner = _owner(root, "a")
    x = item(1, QUARTER)
    owner.store([x])
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    code = SIGSTOP_READER % {"here": HERE, "root": root}
    child = subprocess.Popen(
        [sys.executable, "-c", code],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        assert child.stdout.readline().strip() == "resolved"
        os.kill(child.pid, signal.SIGSTOP)
        child.stdin.write("\n")
        child.stdin.flush()
        for i in range(2, 14):
            owner.store([item(i, QUARTER)])
        assert owner.lookup(x[0]) is None  # its segment was dropped
        os.kill(child.pid, signal.SIGCONT)
        out = child.stdout.readline().split()
        assert out[0] == "result", out
        assert out[1] != "None" or out[2] == "True", out
        assert child.wait(timeout=30) == 0
    finally:
        if child.poll() is None:
            os.kill(child.pid, signal.SIGCONT)
            child.kill()
        owner.close()


@pytest.mark.parametrize("p_lose", [0.3, 1.0])
def test_power_loss_under_a_reader_never_returns_wrong_bytes(root, tmp_path, p_lose):
    """A reader applied PUTs, DELs and DROPs that the owner then loses to a
    power loss. Before the owner restarts, after it recovers and while it
    stores and drops more, every peer read that succeeds is byte-exact."""
    journal = str(tmp_path / "journal")
    nops = 80
    _, live = power_loss_child(root, journal, "never", 0, nops)
    peers = _reader(root)
    _settle(peers)

    def check(upto, expect_hits=False):
        ok = 0
        for i in range(upto):
            it = item(i, size_of(i))
            reason, got = _read(peers, it)
            if reason is None:
                assert got == bytes(it[2]), (p_lose, i)
                ok += 1
        assert ok or not expect_hits
        return ok

    assert check(nops) == len(live)  # nothing lost yet
    power_loss(read_journal(journal), root, root, p_lose, seed=0)
    check(nops)  # the reader still holds entries the owner lost
    owner = make_pool(root)
    check(nops)
    _settle(peers)
    check(nops)
    for i in range(nops, nops + 40):
        owner.store([item(i, size_of(i))])
        if i % 2:
            owner.delete([item(i - 1, 1)[0]])
        check(i + 1)  # between refreshes: entries of dropped segments
        _settle(peers)
    assert owner.status()["dropped_segments"] > 0
    check(nops + 40, expect_hits=True)
    peers.close()
    owner.close()


def test_a_failed_peer_keeps_no_segment_open(root):
    """A malformed log fails the peer and closes its segment fds, which
    would otherwise keep dropped segments on disk."""
    a = _owner(root, "a")
    peers = _reader(root)
    x = item(1, 9000)
    a.store([x])
    seg = fmt.seg_name(a.lookup(x[0]).seg)
    _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))  # opens the segment
    a.close()  # its own fds would hide the reader's here
    assert _fds_on(seg)
    _append_raw(root, "a", [b"\x05" + bytes(15)])
    _settle(peers)
    assert peers.status()["peers_failed"] == ["a"]
    assert _fds_on(seg) == []
    peers.close()


def _raise_on_close(monkeypatch, match):
    """``os.close`` really closes, then raises EIO once for a path with ``match``."""
    real, failed = os.close, []

    def close(fd):
        try:
            hit = match in os.readlink("/proc/self/fd/%d" % fd)
        except OSError:
            hit = False
        real(fd)  # Linux frees the fd even when close reports an error
        if hit and not failed:
            failed.append(fd)
            raise OSError(errno.EIO, "x")

    monkeypatch.setattr(os, "close", close)
    return failed


def test_a_failing_close_of_one_peer_fd_still_closes_the_others(root, monkeypatch):
    a = _owner(root, "a", capacity_bytes=4 * SEG, streams=2)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    a.store([y])  # round-robin: another segment
    assert a.lookup(x[0]).seg != a.lookup(y[0]).seg
    a.close()
    peers = _reader(root)
    _settle(peers)
    assert _read(peers, x)[0] is None and _read(peers, y)[0] is None
    pdir = os.path.realpath(os.path.join(root, "pools", "a"))
    assert len(_fds_on(pdir + "/seg.")) == 2
    failed = _raise_on_close(monkeypatch, "/seg.")
    peers.close()
    monkeypatch.undo()
    assert failed and _fds_on(pdir + "/") == []


def test_a_rebuild_whose_old_log_fails_to_close_follows_the_new_log(root, monkeypatch):
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # small logs: _rotate
    a = _owner(root, "a")
    peers = _reader(root)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)
    old = read_super_of(root).log_name
    _rotate(a, root)
    with monkeypatch.context() as m:
        failed = _raise_on_close(m, "/" + old)
        _settle(peers)  # rebuilds from the new log, then closes the old fd
        assert failed
    for i in range(3):  # the peer still tails the new log
        y = item(10 + i, 9000)
        a.store([y])
        _settle(peers)
        assert _read(peers, y) == (None, bytes(y[2]))
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_the_owner_lock_survives_a_reader_of_the_same_pool(root):
    """The lock is on its own file, which readers never open: a PeerSet of
    this process opening and closing pool a's files keeps a's lock, so another
    process still finds a busy."""
    a = make_pool(root)
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 1.0, start=False)
    peers.tick()
    peers.tick()
    peers.close()  # opened and closed a's super and log
    assert "lock" in os.listdir(a.dir)
    out = crash_child(
        root,
        """
        try:
            make_pool(root)
            print("opened")
        except fmt.PoolBusyError:
            print("busy")
        """,
    )
    assert out.split() == ["busy"]
    a.close()


def test_a_peer_of_another_format_fails_once(root, caplog):
    """A pool whose super has another format version is failed once (its keys
    miss), not logged with a traceback on every refresh."""
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    with open(os.path.join(a.dir, "super"), "r+b") as f:
        body = fmt._SUPER.pack(fmt.SUPER_MAGIC, 1, 9, 1, 1, b"log.1.0000000000000001.0")
        block = fmt.seal(body)
        f.seek(0)
        f.write(block)
        f.seek(fmt.BLOCK)
        f.write(block)
    peers = _reader(root)
    for _ in range(5):
        peers.tick()
        time.sleep(0.06)
    st = peers.status()
    assert st["peers_failed"] == ["a"] and st["peer_entries"] == 0
    assert sum("refresh of a failed" in r.getMessage() for r in caplog.records) == 0
    peers.close()
    a.close()


def test_a_lookup_miss_refreshes_peers_before_the_next_tick(root):
    """With a long refresh period, a key a peer publishes after the reader
    indexed it is found right after a lookup misses it (the nudge wakes the
    refresh loop), not one period later; nudge itself never waits."""
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 30.0, nudge_s=0.02)
    _settle(peers)  # discovered and indexed (the loop only waits for 30 s)
    x = item(2, 9000)
    assert a.store([x])[1]
    assert not peers.lookup(x[0])
    t0 = time.monotonic()
    while not peers.lookup(x[0]) and time.monotonic() - t0 < 5:
        s = time.monotonic()
        peers.nudge()
        assert time.monotonic() - s < 0.01  # a signal, no waiting
        time.sleep(0.005)
    assert peers.lookup(x[0]) and time.monotonic() - t0 < 1.0  # not 30 s
    peers.close()
    a.close()


def test_a_miss_storm_refreshes_each_peer_once_per_interval(root):
    """Nudge passes closer than nudge_s apart kick nothing."""
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 30.0, start=False, nudge_s=0.05)
    _settle(peers)
    kicked = []
    real = peers._kick
    peers._kick = lambda p: (kicked.append(p.pool_id), real(p))[1]
    t0 = time.monotonic()
    while time.monotonic() - t0 < 0.5:
        peers._nudge_pass()
        time.sleep(0.001)
    assert 1 <= len(kicked) <= 0.5 / 0.05 + 2
    peers.close()
    a.close()


def test_a_refresh_thread_that_cannot_start_leaves_the_peer_idle(root, monkeypatch):
    """No thread left: the kick fails, the peer stays idle (not stuck as
    refreshing) and a later kick starts it."""
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 30.0, start=False)
    peers.tick()  # discovers; the first kick may already start a thread
    _wait_until(lambda: not peers.status()["peers_refreshing"])
    peer = peers._snapshot()[0]
    peer.worker = None
    real_start = threading.Thread.start
    monkeypatch.setattr(
        threading.Thread,
        "start",
        lambda self: (_ for _ in ()).throw(RuntimeError("no thread")),
    )
    assert not peers._kick(peer)
    assert peer.idle.is_set() and peer.worker is None
    monkeypatch.setattr(threading.Thread, "start", real_start)
    assert peers._kick(peer)
    _wait_until(lambda: peer.idle.is_set())
    peers.close()
    a.close()


def test_a_missing_super_is_looked_up_again_after_listing_its_dir(root, monkeypatch):
    """A super not found on open is retried once after listing its pool
    directory (which refreshes an NFS client's cached absence)."""
    os.makedirs(os.path.join(root, "pools", "b"))
    reader = PeerSet(root, "a", 0.05, start=False)
    listed = []
    real_listdir = os.listdir

    def spy(path):
        listed.append(path)
        return real_listdir(path)

    monkeypatch.setattr(peers_mod.os, "listdir", spy)
    reader.tick()
    assert os.path.join(root, "pools", "b") in listed
    reader.close()
