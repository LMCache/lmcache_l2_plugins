# SPDX-License-Identifier: Apache-2.0
"""Crash recovery: kill -9 mid-store, every ordering step, power loss."""

# Standard
import os
import signal
import subprocess
import sys

# Third Party
from manifest_fs_helpers import (
    HERE,
    QUARTER,
    crash_child,
    item,
    key_index,
    make_pool,
    pool_files,
    power_loss,
    power_loss_child,
    read_back,
    read_journal,
    read_super_of,
    size_of,
)
import pytest


def _named_files_only(root, pool):
    """Right after a start: the new log (the super's) and at most the replayed
    one, and only the segments the replayed log names."""
    logs = pool_files(root, kind="log.")
    assert read_super_of(root).log_name in logs and len(logs) <= 2
    assert len(pool_files(root, kind="seg.")) == pool.status()["segments"]


CHILD = """
import os, sys
sys.path.insert(0, %r)
from manifest_fs_helpers import item, make_pool
pool = make_pool(%r, capacity_bytes=32 << 20)
i = 0
while True:
    if pool.store([item(i, 1000 + (i * 7919) %% 200_000)])[1]:
        print("put", i, flush=True)
    if i %% 5 == 4:
        for k, _, _ in pool.delete([item(i - 3, 1)[0]]):
            print("del", i - 3, flush=True)
    i += 1
"""


def test_kill_9_mid_store_recovers_a_prefix(root):
    """Every acknowledged store survives, every acknowledged delete stays
    deleted, and everything recovered loads byte-exact."""
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    proc = subprocess.Popen(
        [sys.executable, "-c", CHILD % (HERE, root)],
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    )
    acked_put, acked_del = set(), set()
    assert proc.stdout is not None
    for line in proc.stdout:
        op, i = line.split()
        (acked_put if op == "put" else acked_del).add(int(i))
        if len(acked_put) >= 60:
            proc.send_signal(signal.SIGKILL)
            break
    proc.wait()
    for line in proc.stdout:  # acknowledged before the kill landed
        op, i = line.split()
        (acked_put if op == "put" else acked_del).add(int(i))
    pool = make_pool(root, capacity_bytes=32 << 20)
    recovered = {key_index(s) for _, s, _ in pool.live()}
    # A delete issued just before the kill may be durable but unacknowledged.
    top = max(acked_put) + 2
    tried_del = {j - 3 for j in range(top) if j % 5 == 4}
    assert acked_put - tried_del <= recovered, sorted(acked_put - recovered)
    assert recovered <= set(range(top)) - acked_del
    for i in recovered:
        it = item(i, 1000 + (i * 7919) % 200_000)
        assert read_back(pool, it) == (None, bytes(it[2]))
    _named_files_only(root, pool)
    pool.close()


@pytest.mark.parametrize(
    "point, action, b_survives",
    [
        ("store.after_data", "store", False),
        ("store.after_put", "store", True),
        ("rotate.log_written", "rotate", True),
        ("rotate.log_written", "restart", True),
    ],
)
def test_crash_at_each_ordering_step(root, point, action, b_survives):
    """A crash at any step leaves the old or the new state, never a mix; the
    next start removes the files the crash left behind."""
    crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(1, 9000)])
        if %(action)r != "store":
            pool.store([item(2, 7000)])
        def die(p):
            if p == %(point)r:
                os._exit(9)
        if %(action)r == "restart":
            pool.close()
            pool_mod.fault_hook = die
            make_pool(root)
        pool_mod.fault_hook = die
        if %(action)r == "store":
            pool.store([item(2, 7000)])
        else:
            pool_mod.LOG_MIN_BLOCKS = 1  # the next appends rotate the log
            for i in range(10, 20):
                pool.store([item(i, 100)])
        """
        % {"point": point, "action": action},
    )
    pool = make_pool(root)
    a, b = item(1, 9000), item(2, 7000)
    assert read_back(pool, a) == (None, bytes(a[2]))
    if b_survives:
        assert read_back(pool, b) == (None, bytes(b[2]))
    else:
        assert read_back(pool, b)[0] == "absent"
    _named_files_only(root, pool)
    pool.close()


@pytest.mark.parametrize("point", ["rotate.background_written", "rotate.log_written"])
def test_crash_in_a_background_rotation_keeps_what_was_acknowledged(root, point):
    """Killed once the new log is written, or after the records the old log
    took meanwhile were appended to it but before super names it: the next
    start replays the old log, with every acknowledged store and delete."""
    out = crash_child(
        root,
        """
        import threading, time
        pool_mod.LOG_MIN_BLOCKS = 16  # 64-block logs, rotated from block 48
        pool_mod.BACKGROUND_ROTATE_KEYS = 0
        pool = make_pool(root)
        written, go = threading.Event(), threading.Event()
        def hook(p):
            if p == "rotate.background_written":
                written.set()
                go.wait()
            if p == %(point)r and go.is_set():
                print("dead", flush=True)
                os._exit(9)
        pool_mod.fault_hook = hook
        i = 0
        while pool._bg is None:  # until the background rotation starts
            assert pool.store([item(i, 100)])[1]
            print("put", i, flush=True)
            i += 1
        assert written.wait(10)
        for j in range(1000, 1004):
            assert pool.store([item(j, 100)])[1]
            print("put", j, flush=True)
        assert pool.delete([item(1000, 1)[0]])
        print("del", 1000, flush=True)
        go.set()
        time.sleep(10)
        """
        % {"point": point},
    )
    lines = [ln.split() for ln in out.splitlines()]
    assert lines[-1] == ["dead"]
    puts = {int(ln[1]) for ln in lines if ln[0] == "put"}
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == puts - {1000}
    for i in puts - {1000}:
        assert read_back(pool, item(i, 100)) == (None, bytes(item(i, 100)[2]))
    _named_files_only(root, pool)
    pool.close()


def test_crash_after_a_drop_record_finishes_the_drop_at_start(root):
    """The DROP is durable but the segment was not unlinked: the next start
    unlinks it, its objects stay gone, the rest load."""
    crash_child(
        root,
        """
        pool = make_pool(root)
        for i in range(12):  # three full segments: the capacity
            pool.store([item(i, QUARTER)])
        def die(p):
            if p == "drop.after_record":
                os._exit(9)
        pool_mod.fault_hook = die
        pool.store([item(12, QUARTER)])  # a fourth would not fit: drops one
        """,
    )
    assert len(pool_files(root, kind="seg.")) == 3  # the dropped one is still there
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(range(4, 12))
    for i in range(4, 12):
        assert read_back(pool, item(i, QUARTER)) == (None, bytes(item(i, QUARTER)[2]))
    assert len(pool_files(root, kind="seg.")) == 2
    _named_files_only(root, pool)
    pool.close()


def test_put_whose_data_never_landed_is_dropped_on_first_load(root):
    """Data is not synced before its PUT, so a crash can leave a PUT over a
    range that holds zeros; the recovered entry is a miss, its self-heal
    deletes it for good, and its neighbours still load."""
    crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(3, 5000)])
        real = fmt.pwrite_full
        def drop_data(fd, bufs, off, n):
            if "/seg." not in os.readlink("/proc/self/fd/%d" % fd):
                real(fd, bufs, off, n)
        fmt.pwrite_full = drop_data  # the writeback never happens
        assert pool.store([item(2, 9000)])[1]
        """,
    )
    pool = make_pool(root)
    b, c = item(2, 9000), item(3, 5000)
    e = pool.lookup(b[0])
    assert e is not None  # the PUT survived
    assert read_back(pool, b)[0] == "crc"
    assert pool.discard(b[0], e) == b[1]  # the self-heal of a load
    assert read_back(pool, c) == (None, bytes(c[2]))
    pool.close()
    pool = make_pool(root)
    assert pool.lookup(b[0]) is None
    pool.close()


# --------------------------------------------------------------------------
# Simulated power loss: kill -9, then drop any subset of the unsynced writes
# --------------------------------------------------------------------------


@pytest.mark.parametrize("sync_log", [True, False])
@pytest.mark.parametrize(
    "point, nth, background",
    [
        ("store.after_data", 50, False),
        ("store.after_put", 50, False),
        ("rotate.log_written", 12, False),
        ("drop.after_record", 2, False),
        ("never", 0, False),  # the child runs to the end and exits without close
        ("rotate.background_written", 6, True),
        ("rotate.log_written", 6, True),
        ("store.after_put", 50, True),
    ],
)
def test_power_loss_may_lose_but_never_returns_wrong_bytes(
    root, tmp_path, point, nth, sync_log, background
):
    """kill -9 at each ordering step, then drop any subset of the unsynced
    writes (sector granular, any order); with ``sync_log`` off the appends
    are unsynced too, so more is lost, never anything wrong. Every load that
    succeeds returns exactly the bytes stored for its key, also after the
    recovered pool stores and drops more; with nothing dropped, every key the pool had
    published is recovered and loads."""
    journal = str(tmp_path / "journal")
    nops = 80
    acked, live = power_loss_child(
        root, journal, point, nth, nops, sync_log, background
    )
    assert len(acked) > 20
    records = read_journal(journal)
    lost_total = 0
    for p_lose in (0.0, 0.3, 1.0):
        for seed in range(3 if p_lose else 1):
            dst = str(tmp_path / ("pl_%g_%d" % (p_lose, seed)))
            power_loss(records, root, dst, p_lose, seed)
            pool = make_pool(dst)
            ok, missed = set(), set()
            for i in range(nops):
                reason, got = read_back(pool, item(i, size_of(i)))
                if reason is None:
                    assert got == bytes(item(i, size_of(i))[2]), (p_lose, i)
                    ok.add(i)
                elif reason != "absent":
                    missed.add(i)
            if p_lose == 0.0:  # a plain kill -9 loses nothing published
                assert live <= ok, sorted(live - ok)
                assert missed == set()
            lost_total += len(live - ok)
            # Store until the pool drops a segment (how full the recovered
            # pool is depends on what the simulated loss kept).
            end = nops
            while pool.status()["dropped_segments"] == 0 and end < nops + 200:
                pool.store([item(end, size_of(end))])
                if end % 2:
                    pool.delete([item(end - 1, 1)[0]])
                end += 1
            assert pool.status()["dropped_segments"] > 0
            for i in range(end):
                reason, got = read_back(pool, item(i, size_of(i)))
                if reason is None:
                    assert got == bytes(item(i, size_of(i))[2]), (p_lose, i)
            pool.close()
    assert lost_total > 0  # the simulation did drop published objects
