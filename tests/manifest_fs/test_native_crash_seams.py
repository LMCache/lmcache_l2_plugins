# SPDX-License-Identifier: Apache-2.0
"""Ports of the ``test_crash.py`` tests that patched the Python engine.

Where the original child replaced ``format.pwrite_full`` and
``os.fdatasync`` to journal writes or to drop data, this one uses the
engine's journal (``testing_set_journal``, the same record format) or its
I/O hook; the scenario and every assertion are the original's. The map is
``test_map.json``.
"""

# Third Party
from manifest_fs_helpers import (
    POWER_CHILD,
    crash_child,
    item,
    make_pool,
    power_loss,
    read_back,
    read_journal,
    size_of,
)
from test_crash import _named_files_only
import pytest

NATIVE_POWER_CHILD = POWER_CHILD  # journals through the engine


def _power_loss_child(root, journal, point, nth, nops, sync_log, background):
    """``manifest_fs_helpers.power_loss_child`` with the native journal."""
    out = crash_child(
        root,
        NATIVE_POWER_CHILD
        % {
            "journal": journal,
            "point": point,
            "nth": nth,
            "nops": nops,
            "sync_log": sync_log,
            "background": background,
        },
    )
    lines = [ln.split() for ln in out.splitlines() if ln]
    acked = {int(ln[1]) for ln in lines if ln[0] == "put"}
    (live,) = [{int(i) for i in ln[1:]} for ln in lines if ln[0] == "live"]
    return acked, live


def test_put_whose_data_never_landed_is_dropped_on_first_load(root):
    """Data is not synced before its PUT, so a crash can leave a PUT over a
    range that holds zeros; the recovered entry is a miss, its self-heal
    deletes it for good, and its neighbours still load."""
    crash_child(
        root,
        """
        from lmcache_l2_plugins.manifest_fs import native as _native
        pool = make_pool(root)
        pool.store([item(3, 5000)])
        def drop_data(op, path, offset, n):
            if op == "pwrite" and "/seg." in path:
                return ("skip",)  # the writeback never happens
            return None
        _native.module().testing_set_io_hook(drop_data)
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
    acked, live = _power_loss_child(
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


@pytest.mark.parametrize(
    "point, action, b_survives",
    [
        ("store.after_data", "store", False),
        ("store.after_put", "store", True),
        ("rotate.log_written", "rotate", True),
        ("rotate.log_written", "restart", True),
    ],
)
def test_crash_at_each_ordering_step_reaches_its_point(root, point, action, b_survives):
    """``test_crash::test_crash_at_each_ordering_step``, with each crash
    point shown reached. There the rotate case sets ``LOG_MIN_BLOCKS`` once
    the log exists, whose size is fixed when it is created: no rotation
    runs, and the child exits 9 at its end, so the case passed untested."""
    out = crash_child(
        root,
        """
        if %(action)r == "rotate":
            pool_mod.LOG_MIN_BLOCKS = 1  # a log created small: appends rotate it
        pool = make_pool(root)
        pool.store([item(1, 9000)])
        if %(action)r != "store":
            pool.store([item(2, 7000)])
        def die(p):
            if p == %(point)r:
                print("died at", p, flush=True)
                os._exit(9)
        if %(action)r == "restart":
            pool.close()
            pool_mod.fault_hook = die
            make_pool(root)
        pool_mod.fault_hook = die
        if %(action)r == "store":
            pool.store([item(2, 7000)])
        else:
            for i in range(10, 20):
                pool.store([item(i, 100)])
        """
        % {"point": point, "action": action},
    )
    assert out.split() == ["died", "at", point]
    pool = make_pool(root)
    a, b = item(1, 9000), item(2, 7000)
    assert read_back(pool, a) == (None, bytes(a[2]))
    if b_survives:
        assert read_back(pool, b) == (None, bytes(b[2]))
    else:
        assert read_back(pool, b)[0] == "absent"
    _named_files_only(root, pool)
    pool.close()
