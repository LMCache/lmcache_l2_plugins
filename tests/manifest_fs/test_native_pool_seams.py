# SPDX-License-Identifier: Apache-2.0
"""Native ports of the ``test_pool.py`` tests that patched the Python engine.

Each test here is the ``test_pool.py`` test of the same name with its fault
injected through the native I/O hook (``io_plan``) instead of a patched
Python function; the scenario and every assertion are the original's. The
map is in ``engines.PYTHON_ONLY``.
"""

# Standard
import errno
import os
import threading
import time

# Third Party
from diskfmt import BLOCK, PoolBusyError
from engines import pool_mod
from manifest_fs_helpers import (
    QUARTER,
    SEG,
    item,
    key_index,
    make_pool,
    payload,
    pool_files,
    read_back,
    read_super_of,
)
from native_seams import LOCK, LOG
from native_seams import SEG as SEG_FILE
from native_seams import SUPER, in_rotation_thread, thread_name
from test_pool import (
    _at_most_two_logs,
    _block_background_rotation,
    _fds_in,
    _fill,
    _fill_until,
    _found_after_fallback,
    _logged_keys,
    _rotated_once,
)
import diskfmt as fmt
import native_seams
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import native


def _in_thread(name):
    return lambda: threading.current_thread().name == name


def _super_names(plan, mark=0):
    """Log names of the super writes the engine started since call ``mark``."""
    return [
        c[1].split(":", 1)[1]
        for c in plan.calls[mark:]
        if c[0] == "point" and c[1].startswith("write_super:")
    ]


def test_failed_write_seals_its_segment(root, io_plan):
    pool = make_pool(root)
    a = item(1, 9000)
    pool.store([a])
    first = pool.lookup(a[0])
    io_plan.fail("pwrite", None, errno.EIO, msg="injected")  # the next write
    assert pool.store([item(2, 9000)]) == ([], False)
    stored, ok = pool.store([item(3, 9000)])
    assert ok and stored[0][1].seg != first.seg  # never written into the sealed one
    assert pool.status()["sealed"] == 1 and pool.log_error is None
    assert read_back(pool, a) == (None, bytes(a[2]))
    pool.close()


def test_a_live_owner_refuses_a_second_one(root, monkeypatch, io_plan):
    a = make_pool(root)
    busy = io_plan.fail("lockf", LOCK, errno.EAGAIN, msg="busy", times=None)
    monkeypatch.setattr(pool_mod, "_owned", set())  # reach the fcntl lock
    with pytest.raises(PoolBusyError):
        make_pool(root)
    monkeypatch.undo()
    io_plan.remove(busy)
    a.store([item(1, 100)])
    a.close()
    b = make_pool(root)  # the refused start left nothing behind
    assert read_back(b, item(1, 100)) == (None, bytes(item(1, 100)[2]))
    b.close()


def test_o_direct_einval_is_refused(root, io_plan):
    refuse = io_plan.fail(
        "pwrite", SUPER, errno.EINVAL, at=2 * BLOCK, msg="no O_DIRECT", times=None
    )
    with pytest.raises(fmt.MountRefusedError, match="O_DIRECT"):
        make_pool(root)
    assert pool_files(root) == []
    io_plan.remove(refuse)
    make_pool(root).close()


def _grouped_stores(pool, plan, batches, during_check=None):
    """``test_pool._grouped_stores`` on the native engine: the first store's
    PUT append is held until every other store queued its batch. Returns the
    results, the log write count and the index of the first call after the
    stores."""
    leading = threading.Event()
    gate = {"first": True}
    counts = {"log": 0}

    def on_log(op, path, offset, length):
        counts["log"] += 1
        if gate["first"]:
            gate["first"] = False
            leading.set()
            deadline = time.monotonic() + 30
            while pool._n.pending_batches() < len(batches) - 1:
                assert time.monotonic() < deadline
                time.sleep(0.001)
            if during_check is not None:
                during_check()
        return None

    rule = plan.call("pwrite", LOG, on_log, times=None)
    results: list = [None] * len(batches)

    def run(i):
        results[i] = pool.store(batches[i])

    first = threading.Thread(target=run, args=(0,), name="s0")
    first.start()
    assert leading.wait(30)  # s0 leads the first group
    rest = [
        threading.Thread(target=run, args=(i,), name="s%d" % i)
        for i in range(1, len(batches))
    ]
    for t in rest:
        t.start()
    for t in [first] + rest:
        t.join(30)
    plan.remove(rule)
    return results, counts, len(plan.calls)


def test_concurrent_stores_share_one_append(root, io_plan):
    """Group commit: stores waiting for the log are published by one append."""
    pool = make_pool(root)
    batches = [[item(10 * i + j, 3000 + i) for j in range(1 + i % 3)] for i in range(8)]
    results, counts, _ = _grouped_stores(pool, io_plan, batches)
    assert counts == {"log": 2}
    for b, (stored, ok) in zip(batches, results, strict=True):
        assert ok and [i for i, _ in stored] == list(range(len(b)))
    every = [it for b in batches for it in b]
    assert {k for k, _, _ in pool.live()} == {it[0] for it in every}
    pool.close()
    pool = make_pool(root)  # replay: no PUT lost or doubled
    assert sorted(k for k, _, _ in pool.live()) == sorted(it[0] for it in every)
    for it in every:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_failed_group_append_fails_every_batch_and_starts_a_new_log(root, io_plan):
    """The failed group's blocks may have landed, so the owner moves to a new
    log (no block number is written twice) without those PUTs."""
    pool = make_pool(root)
    batches = [[item(i, 3000)] for i in range(6)]
    mark = []

    def second_append_lands_then_fails():
        mark.append(len(io_plan.calls))  # log writes from the second group's on
        io_plan.after("pwrite", LOG, errno.ENOSPC, msg="x", first=True)

    old_log = read_super_of(root).log_name
    results, _, end = _grouped_stores(
        pool, io_plan, batches, during_check=second_append_lands_then_fails
    )
    log_writes = [
        c[1]
        for c in io_plan.calls[mark[0] : end]
        if c[0] == "pwrite" and LOG.search(c[1])
    ]
    assert results[0][1]  # the first group was appended before the failure
    assert all(r == ([], False) for r in results[1:])
    assert pool.log_error is None and read_super_of(root).log_name != old_log
    assert {k for k, _, _ in pool.live()} == {batches[0][0][0]}
    later = item(50, 3000)
    assert pool.store([later])[1]
    broken = log_writes[0]
    assert broken.endswith(old_log) and log_writes.count(broken) == 1
    pool.close()
    pool = make_pool(root)
    assert {k for k, _, _ in pool.live()} == {batches[0][0][0], later[0]}
    pool.close()


def test_data_write_failure_fails_only_its_batch_in_a_group(root, io_plan):
    pool = make_pool(root)
    bad = item(99, 5000)
    batches = [[item(0, 3000)], [item(1, 3000), bad], [item(2, 3000)], [item(3, 3000)]]
    failed = []

    def fail_bad(op, path, offset, n):
        # The bad object is the only one of 5000 bytes: the one 8 KiB write.
        if n == 2 * BLOCK and not failed:
            failed.append(path)
            raise OSError(errno.ENOSPC, "x")
        return None

    failing = io_plan.call("pwrite", SEG_FILE, fail_bad, times=None)
    results, _, _ = _grouped_stores(pool, io_plan, batches)
    io_plan.remove(failing)
    assert [r[1] for r in results] == [True, False, True, True]
    assert [i for i, _ in results[1][0]] == [0]  # the good object still publishes
    assert pool.log_error is None
    assert {k for k, _, _ in pool.live()} == {b[0][0] for b in batches}
    pool.close()


def test_rotation_inside_a_group_append_keeps_every_key(root, monkeypatch, io_plan):
    """A group that does not fit the log rotates it and lands in the new one."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    pool = make_pool(root)
    first = [[item(i, 100)] for i in range(2)]
    for b in first:
        assert pool.store(b)[1]
    # 200 records of ~170 B take about 9 blocks: more than the log holds.
    batches = [[item(1000 + 10 * i + j, 100) for j in range(10)] for i in range(20)]
    seq = read_super_of(root).seq
    results, _, _ = _grouped_stores(pool, io_plan, batches)
    assert all(ok for _, ok in results)
    assert read_super_of(root).seq > seq
    every = [it for b in first + batches for it in b]
    assert {k for k, _, _ in pool.live()} == {it[0] for it in every}
    pool.close()
    pool = make_pool(root)
    assert sorted(k for k, _, _ in pool.live()) == sorted(it[0] for it in every)
    pool.close()


def test_a_full_log_finishes_the_background_rotation(root, monkeypatch):
    """A commit that finds the log full while the new one is still being
    written waits for that write and switches to it: no second rewrite."""
    written, go = _block_background_rotation(monkeypatch)
    pool = make_pool(root)
    old = read_super_of(root).log_name
    stored = _fill_until(pool, written)
    threading.Timer(0.3, go.set).start()
    stored += [i for i in range(200, 220) if pool.store([item(i, 100)])[1]]
    assert len(stored) == len(set(stored)) and stored[-1] == 219
    nums = [int(fmt.LOG_NAME.fullmatch(n)[3]) for n in (old, pool._n.current_log())]
    assert nums[1] == nums[0] + 1 and read_super_of(root).log_name != old
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored)
    pool.close()
    _at_most_two_logs(root)


def test_a_failed_background_write_keeps_the_current_log(root, monkeypatch, io_plan):
    """The new log cannot be written: it is removed, stores go on in the
    current log, and a later rotation switches."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    old = read_super_of(root).log_name
    rule = io_plan.fail(
        "pwrite",
        lambda p: "/log." in p and not p.endswith(old),
        errno.ENOSPC,
        msg="full",
    )
    assert all(pool.store([item(i, 100)])[1] for i in range(80))
    failed = rule.paths
    assert failed and pool.log_error is None
    assert read_super_of(root).log_name != old
    pool.close()
    assert not os.path.exists(failed[0])
    _at_most_two_logs(root)
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(range(80))
    pool.close()


def test_background_rotation_sees_a_multi_key_delete_whole(root, monkeypatch, io_plan):
    """delete([a, b]) takes both keys out of the index at once; a rotation
    that runs while its DEL waits for the log names a log with both or
    neither, never a state no prefix of the log produces."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    monkeypatch.setattr(pool_mod, "LIVE_CHUNK", 1)
    pool = make_pool(root)
    a, b = item(0, 100), item(1, 100)
    assert pool.store([a])[1] and pool.store([b])[1]
    release, bg = threading.Event(), []
    stall_dels = io_plan.call(
        "point", "commit:del", lambda *_: (release.wait(10), None)[1], times=None
    )
    deleter = threading.Thread(target=pool.delete, args=([a[0], b[0]],))

    def encode(*_):
        if not bg:
            bg.append(pool._bg)
            deleter.start()
            while pool.lookup(b[0]) is not None:
                time.sleep(0.01)
        return None

    io_plan.call("point", "encode_put:" + a[1], encode, when=in_rotation_thread)
    old = read_super_of(root).log_name
    i = 2
    while pool._bg is None:  # up to 3/4 of the log: the rotation starts
        assert pool.store([item(i, 100)])[1]
        i += 1
    deadline = time.monotonic() + 10
    while not bg:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    bg[0].thread.join(10)
    assert read_super_of(root).log_name != old
    keys = _logged_keys(root)
    assert (a[0] in keys) == (b[0] in keys)
    release.set()
    deleter.join(10)
    assert stall_dels.hits >= 1
    assert not {a[0], b[0]} & _logged_keys(root)
    pool.close()


def test_no_put_is_acknowledged_once_a_background_switch_saw_a_later_owner(
    root, monkeypatch, io_plan
):
    """A store writing while the background switch finds a later epoch in
    super must not publish to the old log and report success."""
    written, go = _block_background_rotation(monkeypatch)
    pool = make_pool(root)
    _fill_until(pool, written)
    t = pool._bg.thread
    late = item(500, 100)
    hold = io_plan.block("pwrite", SEG_FILE)  # the late store's data write
    writing, finish = hold.entered, hold.release
    result = []
    store = threading.Thread(target=lambda: result.append(pool.store([late])))
    store.start()
    assert writing.wait(10)
    sb = read_super_of(root)
    later = fmt.Super(sb.seq + 1, sb.epoch + 1, 1, fmt.log_name(sb.epoch + 1, 1, 1))
    fd = fmt.open_file(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    try:
        fmt.write_super(fd, later)
    finally:
        os.close(fd)
    go.set()
    t.join(10)
    finish.set()
    store.join(10)
    assert result == [([], False)]
    pool.close()


def test_close_while_a_background_rotation_starts(root, monkeypatch, io_plan):
    """close() between the rotation's start and its thread's start() must
    not fail (a thread cannot be joined before it started)."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    pool = make_pool(root)
    errors, closers = [], []

    def close():
        try:
            pool.close()
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    def start(*_):
        if not closers:
            closers.append(threading.Thread(target=close))
            closers[0].start()
            time.sleep(0.3)  # close() runs meanwhile
        return None

    io_plan.call("thread_start", "lmcache-manifest-fs-rotate", start, times=None)
    i = 0
    while not closers:
        pool.store([item(i, 100)])
        i += 1
        assert i < 100
    closers[0].join(10)
    assert errors == [] and not closers[0].is_alive()
    pool = make_pool(root)  # the pool was released
    pool.close()


def test_a_failed_close_after_a_landed_super_still_stops_acknowledging(
    root, monkeypatch, io_plan
):
    """The background switch's super write lands but reports EIO, and closing
    the new log fails too: stores must still stop being acknowledged in the
    old log, which readers and a restart no longer follow."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    pool = make_pool(root)
    failed = []
    mark = len(io_plan.calls)

    def landed(*_):  # write_super's sync: the super landed
        if in_rotation_thread():
            failed.append(_super_names(io_plan, mark)[-1])
            return ("after", errno.EIO)
        return None

    def close(*_):
        if in_rotation_thread() and failed and len(failed) == 1:
            failed.append("close")
            raise OSError(errno.EIO, "close")
        return None

    io_plan.call("fdatasync", SUPER, landed, times=None)
    io_plan.call("close", None, close, times=None)
    stored = []
    while pool._bg is None:
        stored.append(len(stored))
        assert pool.store([item(stored[-1], 100)])[1]
    pool._bg.thread.join(10)
    assert failed[1:] == ["close"] and read_super_of(root).log_name == failed[0]
    assert pool.log_error is not None
    late = item(500, 100)
    if pool.store([late])[1]:  # only after a rotation named a newer log
        stored.append(500)
    monkeypatch.undo()
    io_plan.rules.clear()
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored)
    pool.close()


def test_append_error_recovery_does_not_wait_for_a_hung_background_write(
    root, monkeypatch, io_plan
):
    """The background log's sync hangs; an append to the current log fails.
    The recovery rotates from the index at once instead of waiting for a log
    it would not name; the hung thread later removes its log."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    sync = io_plan.block("fdatasync", None, when=in_rotation_thread, times=None)
    hung, release = sync.entered, sync.release
    stored = []
    while pool._bg is None:
        stored.append(len(stored))
        assert pool.store([item(stored[-1], 100)])[1]
    t = pool._bg.thread
    assert hung.wait(10)
    current = read_super_of(root).log_name
    hung_log = pool._bg.name
    io_plan.after("pwrite", LOG, errno.ENOSPC, msg="x")  # the next log write
    result = []
    store = threading.Thread(target=lambda: result.append(pool.store([item(99, 100)])))
    store.start()
    store.join(5)
    try:
        assert result == [([], False)]  # returned while the write still hangs
        assert pool.log_error is None
        assert read_super_of(root).log_name not in (current, hung_log)
        assert pool.store([item(100, 100)])[1]
    finally:
        release.set()
        t.join(10)
        store.join(10)
    assert hung_log not in pool_files(root, kind="log.")
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored) | {100}
    pool.close()


@pytest.mark.parametrize("err", [errno.ENOSPC, errno.EDQUOT, errno.ETIMEDOUT])
def test_failed_log_append_moves_to_a_new_log_without_the_batch(root, io_plan, err):
    """Blocks of a failed append may have landed; the owner never writes after
    them, and the batch it reported failed never comes back."""
    pool = make_pool(root)
    old = item(200, 100)
    pool.store([old])
    batch = [item(i, 100) for i in range(60)]
    io_plan.after("pwrite", LOG, err, msg="log write")
    assert pool.store(batch) == ([], False)
    assert pool.log_error is None
    assert pool.store([item(100, 100)])[1]
    pool.close()
    pool = make_pool(root)
    assert {k for k, _, _ in pool.live()} == {old[0], item(100, 1)[0]}
    pool.close()


def test_a_rotation_failing_once_fails_its_batch_only(root, monkeypatch, io_plan):
    """The append landed but the size rotation after it failed: the batch is
    reported failed and is in no later log; the retry rotation succeeds."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    pool = make_pool(root)
    assert pool.store([item(0, 100)])[1]
    rule = io_plan.fail("point", "write_super:", errno.EIO, msg="x")
    results = [pool.store([item(i, 100)]) for i in range(1, 8)]
    failed = rule.paths
    assert failed and pool.log_error is None
    ok = {i + 1 for i, r in enumerate(results) if r[1]}
    assert len(ok) == 6  # one store saw the failed rotation
    live = {key_index(s) for _, s, _ in pool.live()}
    assert live == {0} | ok
    pool.close()
    io_plan.rules.clear()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == live
    pool.close()


@pytest.mark.parametrize("where", ["log", "super"])
def test_stores_fail_until_a_rotation_works(root, monkeypatch, io_plan, where):
    """After a failed append the broken log is never appended to again: each
    commit first tries a new log (which cannot be written, ENOSPC, or named,
    EIO on the super), and stores fail with ``log_error`` set until one
    works; then they succeed and a restart recovers every published key."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)  # retry on every commit
    pool = make_pool(root)
    assert pool.store([item(0, 100)])[1]
    current = read_super_of(root).log_name
    mark = len(io_plan.calls)
    if where == "log":
        io_plan.fail(
            "pwrite",
            lambda p: "/log." in p and not p.endswith("/" + current),
            errno.ENOSPC,
            msg="full",
            times=None,
        )
    else:
        io_plan.fail("point", "write_super:", errno.EIO, msg="x", times=None)
    results = [pool.store([item(i, 100)])[1] for i in range(1, 8)]
    to_current = [
        c[2]
        for c in io_plan.calls[mark:]
        if c[0] == "pwrite" and c[1].endswith("/" + current)
    ]
    assert results[:3] == [True] * 3 and results[3:] == [False] * 4  # log full
    assert pool.log_error and pool.status()["log_error"] == pool.log_error
    assert len(to_current) == len(set(to_current)) == 3  # no block twice
    assert read_super_of(root).log_name == current
    if where == "log":  # never named: removed
        assert pool_files(root, kind="log.") == [current]
    else:  # the super write may have landed: kept until a restart settles it
        assert current in pool_files(root, kind="log.")
    io_plan.rules.clear()
    assert pool.store([item(10, 100)])[1]  # its commit starts a new log first
    assert pool.log_error is None and read_super_of(root).log_name != current
    live = {key_index(s) for _, s, _ in pool.live()}
    assert live == {0, 1, 2, 3, 10}
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == live
    _at_most_two_logs(root)
    pool.close()


def test_a_super_write_that_landed_but_failed_loses_no_acknowledged_put(
    root, monkeypatch, io_plan
):
    """The super naming a new log (the current one is full) is written, then
    reports EIO, twice: a restart may follow either log, so the new one is
    kept and stores fail (log_error) until a later rotation succeeds; after a
    restart every acknowledged key is present."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 4)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    mark = len(io_plan.calls)
    failed = []

    def landed(*_):  # the compaction's, then the first retry's
        if len(failed) < 2:
            failed.append(_super_names(io_plan, mark)[-1])
            return ("after", errno.EIO)
        return None

    io_plan.call("fdatasync", SUPER, landed, times=None)
    results = [pool.store([item(i, 100)])[1] for i in range(30)]
    assert len(failed) == 2 and pool.log_error is None
    assert results.count(False) == 1  # the store whose commit saw the retry fail
    # Kept while unsettled, removed once a later rotation named a newer log.
    assert not set(failed) & set(pool_files(root, kind="log."))
    acked = {i for i, ok in enumerate(results) if ok}
    assert {key_index(s) for _, s, _ in pool.live()} == acked
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == acked
    _at_most_two_logs(root)
    pool.close()


def test_data_is_never_synced_and_every_append_is(root, io_plan):
    """No store syncs a segment; each PUT and DEL append is synced once."""
    pool = make_pool(root, capacity_bytes=5 * SEG, streams=3)
    mark = len(io_plan.calls)
    batch = [item(i, 70_000) for i in range(4)]  # round-robin over the streams
    assert pool.store(batch)[1]
    assert pool.store([item(9, 5000)])[1]
    pool.delete([batch[0][0]])
    synced = [
        c[1].rsplit("/", 1)[1] for c in io_plan.calls[mark:] if c[0] == "fdatasync"
    ]
    assert synced == [read_super_of(root).log_name] * 3
    pool.close()


def test_an_unlink_error_on_the_old_log_does_not_fail_stores(
    root, monkeypatch, io_plan
):
    """An old log that cannot be unlinked (EACCES, EBUSY on NFS) is garbage
    for the next start; it must not fail the published batch or fence."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    pool = make_pool(root)
    io_plan.fail("unlink", "/log.", errno.EACCES, msg="denied", times=None)
    results = [pool.store([item(i, 100)])[1] for i in range(8)]
    assert all(results) and pool.log_error is None
    pool.close()


def test_an_unlink_error_on_a_dropped_segment_does_not_fail_the_store(root, io_plan):
    pool = make_pool(root)
    dropped = []
    pool.on_dropped = lambda skeys, sizes: dropped.extend(skeys)
    io_plan.fail("unlink", "/seg.", errno.EBUSY, msg="silly rename", times=None)
    _fill(pool, 0, 12)
    assert pool.store([item(12, QUARTER)])[1]  # drops the first segment
    assert sorted(key_index(s) for s in dropped) == [0, 1, 2, 3]
    pool.close()


def _fail_segment_writes(plan, err=errno.ENOSPC):
    return plan.fail("pwrite", SEG_FILE, err, times=None)


def test_failed_writes_count_only_what_they_placed(root, io_plan):
    """A store failing with ENOSPC seals a segment that holds next to
    nothing; it must not count as a full segment and evict published ones."""
    pool = make_pool(root)
    _fill(pool, 0, 5)  # one full segment, one open with one object
    rule = _fail_segment_writes(io_plan)
    for i in range(100, 103):
        assert pool.store([item(i, 9000)]) == ([], False)
    io_plan.remove(rule)
    st = pool.status()
    assert st["dropped_segments"] == 0 and st["sealed"] == 3
    assert pool.store([item(200, QUARTER)])[1]  # writes work again
    assert pool.status()["dropped_segments"] == 0
    for i in [*range(5), 200]:
        assert read_back(pool, item(i, QUARTER)) == (None, bytes(item(i, QUARTER)[2]))
    pool.close()


def test_a_long_enospc_keeps_every_published_object(root, io_plan):
    pool = make_pool(root)
    _fill(pool, 0, 7)  # 3.5 MiB published
    rule = _fail_segment_writes(io_plan)
    for i in range(100, 120):
        assert pool.store([item(i, QUARTER)]) == ([], False)
    io_plan.remove(rule)
    st = pool.status()
    assert st["dropped_segments"] == 0 and st["segments"] == 2  # empty ones went
    for i in range(7):
        assert read_back(pool, item(i, QUARTER))[0] is None
    names = os.listdir(pool.dir)
    assert sum(1 for n in names if fmt.SEG_NAME.fullmatch(n)) == 2
    assert pool.store([item(200, 9000)])[1]  # writes work again
    pool.close()


def test_close_does_not_wait_for_a_hung_log_write(root, monkeypatch, io_plan):
    """A commit stuck in the log write holds the log lock; close() gives up
    after CLOSE_LOG_WAIT_S. The pool stays owned (its log and super fds open,
    so their numbers go to no other file) until the stuck commit returns and
    releases it; then a new owner opens and finds every acknowledged key."""
    monkeypatch.setattr(pool_mod, "CLOSE_LOG_WAIT_S", 0.2)
    pool = make_pool(root)
    pdir = os.path.realpath(pool.dir)
    x, z = item(1, 9000), item(3, 9000)
    pool.store([x])
    hang = io_plan.block("pwrite", LOG, when=_in_thread("s"), times=None)
    entered, release = hang.entered, hang.release
    result = []
    t = threading.Thread(target=lambda: result.append(pool.store([z])), name="s")
    t.start()
    assert entered.wait(10)
    t0 = time.monotonic()
    pool.close()
    assert time.monotonic() - t0 < 5
    with pytest.raises(PoolBusyError):
        make_pool(root)
    assert _fds_in(pdir)  # the log and super stay open
    release.set()
    t.join(10)
    assert not t.is_alive() and _fds_in(pdir) == []
    pool = make_pool(root)
    assert read_back(pool, x) == (None, bytes(x[2]))
    if result[0][1]:  # acknowledged: it must be there
        assert read_back(pool, z) == (None, bytes(z[2]))
    pool.close()


def test_a_new_log_name_is_synced_before_super_names_it(root, io_plan):
    pool = make_pool(root)
    order = [
        ("fsync", c[1]) if c[0] == "fsync" else ("super", c[1].split(":", 1)[1])
        for c in io_plan.calls
        if c[0] == "fsync" or (c[0] == "point" and c[1].startswith("write_super:"))
    ]
    pdir = os.path.realpath(pool.dir)
    i = order.index(("super", read_super_of(root).log_name))
    assert ("fsync", pdir) in order[:i]
    pool.close()


def test_a_key_whose_first_store_fails_is_acknowledged_by_nobody(root, io_plan):
    pool = make_pool(root)
    x = item(1, 9000)
    # Hold the first store between placement and write, then fail its write.
    slow = io_plan.block_then_fail(
        "pwrite", SEG_FILE, errno.ENOSPC, msg="full", when=_in_thread("s")
    )
    io_plan.fail(
        "pwrite", SEG_FILE, errno.ENOSPC, msg="full", when=_in_thread("s"), times=None
    )
    entered, release = slow.entered, slow.release
    result = []
    t = threading.Thread(target=lambda: result.append(pool.store([x])), name="s")
    t.start()
    assert entered.wait(10)
    assert pool.store([x]) == ([], False)
    release.set()
    t.join(10)
    assert result == [([], False)] and pool.lookup(x[0]) is None
    assert pool.store([x])[1] and read_back(pool, x) == (None, bytes(x[2]))
    pool.close()


def test_a_failed_segment_preallocation_leaks_no_fd(root, io_plan):
    pool = make_pool(root)
    before = len(os.listdir("/proc/self/fd"))
    rule = io_plan.fail("ftruncate", "/seg.", errno.ENOSPC, msg="full", times=None)
    for i in range(3):
        assert pool.store([item(i, 9000)]) == ([], False)
    io_plan.remove(rule)
    assert len(os.listdir("/proc/self/fd")) == before
    assert pool.store([item(9, 9000)])[1]
    pool.close()


def test_a_segment_dropped_while_its_file_opens_is_not_cached(root, io_plan):
    """An own read opens a segment that drops meanwhile: the fd is closed,
    not cached (it would pin the unlinked file), and the read misses."""
    pool = make_pool(root)
    _fill(pool, 0, 4)
    pool.close()
    pool = make_pool(root)  # no segment fd open yet
    e = pool.lookup(item(0, 1)[0])
    name = fmt.seg_name(e.seg)
    io_plan.then("open", "/" + name, lambda: _fill(pool, 10, 9))  # drops it
    assert pool.read(item(0, 1)[0], e, payload(QUARTER, 0), 7) == "errno"
    assert pool.lookup(item(0, 1)[0]) is None
    assert not any(
        name in os.readlink("/proc/self/fd/" + fd)
        for fd in os.listdir("/proc/self/fd")
        if os.path.islink("/proc/self/fd/" + fd)
    )
    pool.close()


def test_a_transient_super_open_error_does_not_leave_the_pool_owned(root, io_plan):
    io_plan.fail("open", SUPER, errno.EIO, msg="transient")
    with pytest.raises(OSError):
        make_pool(root)
    make_pool(root).close()


def test_a_batch_whose_every_write_fails_leaves_no_segment_behind(root, io_plan):
    """Segments a failed batch placed into and left (all its writes failed,
    nothing published) are removed: used bytes and files are as before."""
    pool = make_pool(root)
    _fill(pool, 0, 4)  # one full segment
    used, files = pool.status()["used_bytes"], pool_files(root, kind="seg.")
    rule = _fail_segment_writes(io_plan)
    batch = [item(100 + i, QUARTER) for i in range(8)]  # would span 2 segments
    assert pool.store(batch) == ([], False)
    io_plan.remove(rule)
    assert pool.status()["used_bytes"] == used
    assert pool_files(root, kind="seg.") == files
    assert pool.store(batch)[1]
    pool.close()


def test_a_fallback_start_keeps_the_files_only_the_newer_log_names(
    root, monkeypatch, io_plan
):
    """An object acknowledged after the rotation is named only by the newer
    log. When that log's open fails once (ENOENT, a stale view), the start
    falls back to the older copy but removes no segment and no log, so the
    object's bytes are still on disk."""
    pool, keys, older, newer = _rotated_once(root, monkeypatch)
    z = item(77, 9000)
    assert pool.store([z])[1]
    z_seg = fmt.seg_name(pool.lookup(z[0]).seg)
    pool.close()
    before = set(pool_files(root))
    assert z_seg in before and newer in before
    rule = io_plan.fail("open", "/" + newer, errno.ENOENT, msg="stale view")
    pool = make_pool(root)
    assert rule.hits == 1
    _found_after_fallback(pool, keys)
    assert before <= set(pool_files(root))
    pool.close()


def test_repeated_failed_super_writes_keep_at_most_one_unsettled_log(
    root, monkeypatch, io_plan
):
    """Each failed super write may name its log; the pool rereads super and
    keeps only the one it names, so failures in a row leave at most that one
    beside the current and previous logs; a later rotation settles it."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    rule = io_plan.after("fdatasync", SUPER, errno.EIO, msg="x", times=5)
    results = []
    for i in range(20):
        results.append(pool.store([item(i, 100)])[1])
        assert len(pool_files(root, kind="log.")) <= 3
    assert rule.hits == 5 and pool.log_error is None
    acked = {i for i, ok in enumerate(results) if ok}
    assert acked and {key_index(s) for _, s, _ in pool.live()} == acked
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == acked
    pool.close()


def test_a_segment_fd_that_fails_to_close_still_releases_the_pool(root, io_plan):
    pool = make_pool(root)
    pool.store([item(1, 9000)])
    # Linux frees the fd even when close reports an error.
    rule = io_plan.after("close", "/seg.", errno.EIO, msg="x")
    pool.close()
    io_plan.remove(rule)
    assert rule.hits == 1
    make_pool(root).close()


def test_a_stuck_commit_that_fails_after_close_still_releases_the_pool(
    root, monkeypatch, io_plan
):
    monkeypatch.setattr(pool_mod, "CLOSE_LOG_WAIT_S", 0.2)
    pool = make_pool(root)
    pdir = os.path.realpath(pool.dir)
    hang = io_plan.block_then_fail(
        "pwrite", LOG, errno.EIO, msg="x", when=_in_thread("s"), times=None
    )
    entered, release = hang.entered, hang.release
    result = []
    t = threading.Thread(
        target=lambda: result.append(pool.store([item(1, 9000)])), name="s"
    )
    t.start()
    assert entered.wait(10)
    pool.close()
    with pytest.raises(PoolBusyError):
        make_pool(root)
    release.set()
    t.join(10)
    assert result == [([], False)] and _fds_in(pdir) == []
    make_pool(root).close()


def _hold_drops(plan, on_drop=None):
    """``test_pool._hold_drops``: hold the next eviction right before its
    DROP is committed; returns ``(entered, release)``."""
    entered, release = threading.Event(), threading.Event()

    def hold(*_):
        if not entered.is_set():
            entered.set()
            if on_drop is not None:
                on_drop()
            release.wait(30)
        return None

    plan.call("point", "encode_drop", hold, times=None)
    return entered, release


def test_a_drop_that_outlives_close_leaves_its_segment(root, io_plan):
    """The DROP of an eviction paused across close() is never published, so
    its file stays: the next owner still indexes and reads those keys."""
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full
    victim = fmt.seg_name(pool.lookup(item(0, 1)[0]).seg)
    entered, release = _hold_drops(io_plan)
    t = threading.Thread(target=lambda: pool.store([item(12, QUARTER)]))
    t.start()
    assert entered.wait(10)
    pool.close()
    nxt = make_pool(root)
    release.set()
    t.join(10)
    assert victim in pool_files(root, kind="seg.")
    for i in range(4):
        assert read_back(nxt, item(i, QUARTER)) == (None, bytes(item(i, QUARTER)[2]))
    nxt.close()


def test_a_drop_whose_owner_turns_out_superseded_leaves_its_segment(
    root, monkeypatch, io_plan
):
    """A later start of the pool appears before a zombie's DROP is committed
    (into the zombie's own, by then unlinked, log); the zombie learns of the
    successor before it unlinks the file, so the file stays and the
    successor, which indexes the segment, reads its keys."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # small logs
    small = SEG // 16 - BLOCK  # 16 objects per segment: plenty to delete
    a = make_pool(root)
    _fill(a, 0, 48, small)  # full
    victim = fmt.seg_name(a.lookup(item(0, 1)[0]).seg)
    others = []

    def open_successor():
        with monkeypatch.context() as m:  # as on two clients
            m.setattr(pool_mod, "_owned", set())
            others.append(make_pool(root))

    entered, release = _hold_drops(io_plan, open_successor)
    release.set()  # only the successor's start is needed before the DROP

    def learn_of_successor(point):
        # The DROP is committed: append until the zombie's log is full; its
        # rotation finds the successor's epoch in super.
        if point == "drop.after_record":
            for k in range(47, 16, -1):
                a.delete([item(k, 1)[0]])
                if a.log_error is not None:
                    return

    monkeypatch.setattr(pool_mod, "fault_hook", learn_of_successor)
    a.store([item(100, small)])
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    assert entered.is_set() and others and a.log_error is not None
    b = others[0]
    assert read_super_of(root).epoch == b.epoch  # a did not overwrite it
    assert victim in pool_files(root, kind="seg.")
    for i in range(16):
        assert read_back(b, item(i, small)) == (None, bytes(item(i, small)[2]))
    a.close()
    b.close()


def test_an_error_closing_the_log_still_releases_the_pool(root, io_plan):
    pool = make_pool(root)
    pdir = os.path.realpath(pool.dir)
    pool.store([item(1, 9000)])
    # Linux frees the fd even when close reports an error.
    rule = io_plan.after("close", LOG, errno.EIO, msg="x")
    pool.close()
    io_plan.remove(rule)
    assert rule.hits == 1 and _fds_in(pdir) == []
    make_pool(root).close()


def test_a_super_open_without_o_direct_is_refused(root, io_plan):
    rule = io_plan.fail("open", SUPER, errno.EINVAL, msg="no O_DIRECT", times=None)
    with pytest.raises(fmt.MountRefusedError):
        make_pool(root)
    io_plan.remove(rule)
    make_pool(root).close()


def test_a_store_fails_fast_while_no_log_can_be_started(root, monkeypatch, io_plan):
    """With the log broken and every rotation failing, a store fails before
    it writes a segment byte or drops a segment; once a new log can be
    started, stores succeed again."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full: a store of a new segment would drop one
    broken = io_plan.fail("point", "write_super:", errno.EIO, msg="x", times=None)
    for i in range(20, 40):  # until the log is full and its rotation fails
        if not pool.store([item(i, 100)])[1]:
            break
    assert pool.log_error is not None
    dropped = pool.status()["dropped_segments"]
    segs = pool_files(root, kind="seg.")
    mark = len(io_plan.calls)
    for i in range(50, 55):
        assert pool.store([item(i, QUARTER)]) == ([], False)
    seg_writes = [
        c[2] for c in io_plan.calls[mark:] if c[0] == "pwrite" and "/seg." in c[1]
    ]
    assert seg_writes == [] and pool.status()["dropped_segments"] == dropped
    assert pool_files(root, kind="seg.") == segs
    io_plan.remove(broken)
    assert pool.store([item(60, QUARTER)])[1]
    assert pool.log_error is None
    pool.close()


def test_a_start_survives_another_client_creating_the_pools_dir(root, io_plan):
    """Two servers starting at once in a fresh namespace: the other client's
    mkdir of ``pools`` can make ours fail with ENOENT once (a stale cached
    absence on NFS); the start retries and opens the pool."""

    def racing(*_):
        os.makedirs(os.path.join(root, "pools"), exist_ok=True)  # the other client
        raise FileNotFoundError(2, "No such file or directory")

    io_plan.call("point", "makedirs:", racing)
    pool = make_pool(root)
    calls = io_plan.ops("point", "makedirs:")
    assert len(calls) == 2
    assert pool.store([item(1, 9000)])[1]
    pool.close()


def test_the_objects_of_one_batch_are_written_at_once(root, io_plan):
    """A batch's objects go to the filesystem in parallel (one round trip per
    object would serialize them) and are still published by one append."""
    p = make_pool(root, capacity_bytes=12 * SEG, streams=4)
    items = [item(i, 9000) for i in range(4)]
    in_write = []
    peak = []
    lock = threading.Lock()

    def slow(*_):
        with lock:
            in_write.append(1)
            peak.append(len(in_write))
        time.sleep(0.2)
        with lock:
            in_write.pop()
        return None

    io_plan.call("pwrite", SEG_FILE, slow, times=None)
    mark = len(io_plan.calls)
    stored, ok = p.store(items)
    appends = [c for c in io_plan.calls[mark:] if c[:2] == ("point", "commit:put")]
    assert ok and len(stored) == 4
    assert max(peak) > 1  # written concurrently
    assert len(appends) == 1  # one publish for the batch
    for it in items:
        assert read_back(p, it) == (None, bytes(it[2]))
    p.close()


def test_sync_log_off_still_syncs_a_drop_before_its_segment_goes(root, io_plan):
    """sync_log=False: a DROP append is synced before its segment is unlinked."""
    pool = make_pool(root, sync_log=False)
    mark = len(io_plan.calls)
    for i in range(40):  # 6 MiB pool of 2 MiB segments: drops
        assert pool.store([item(i, 300_000)])[1]
    assert pool.status()["dropped_segments"] > 0
    events = [
        ("sync" if c[0] == "fdatasync" else "unlink", os.path.basename(c[1]))
        for c in io_plan.calls[mark:]
        if c[0] in ("fdatasync", "unlink")
    ]
    seg_unlinks = [
        k for k, e in enumerate(events) if e[0] == "unlink" and e[1].startswith("seg.")
    ]
    assert seg_unlinks
    for k in seg_unlinks:
        assert any(e == "sync" and n.startswith("log.") for e, n in events[:k])
    pool.close()


# ----------------------------------------------------------------------
# Tests the map first listed as kept, whose faults were Python patches
# (``fcntl``, ``fmt.pwrite_full``, ``os.fdatasync``, ``_evict_one``, the
# Python helpers ``run_all`` and ``LoadFirst``): in the Rust lane the patch
# never reached the engine. Each port injects the same fault through the
# Rust engine's hook, with every assertion.
# ----------------------------------------------------------------------


@pytest.mark.parametrize("err", [errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOLCK])
def test_mount_without_fcntl_locks_still_starts(root, io_plan, err):
    """A lock is liveness only: two owners waste space and miss, never mix."""
    rule = io_plan.fail("lockf", None, err, times=None)
    pool = make_pool(root)
    assert rule.hits  # the lock was tried and refused
    it = item(1, 5000)
    assert pool.store([it])[1] and read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_a_failed_del_append_does_not_switch_to_a_log_that_has_the_key(
    root, monkeypatch, io_plan
):
    """The background log was packed with a key; its DEL append fails. The
    recovery rotation must not switch to that log: the key stays deleted."""
    written, go = _block_background_rotation(monkeypatch)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    stored = _fill_until(pool, written)
    current = read_super_of(root).log_name
    rule = io_plan.fail(
        "pwrite", lambda p: p.endswith("/" + current), errno.ENOSPC, times=None
    )
    threading.Timer(0.3, go.set).start()  # the recovery waits for the write
    assert [k for k, _, _ in pool.delete([item(0, 1)[0]])] == [item(0, 1)[0]]
    io_plan.remove(rule)
    assert rule.hits  # the DEL append to the current log failed
    assert pool.log_error is None and pool.lookup(item(0, 1)[0]) is None
    assert item(0, 1)[0] not in _logged_keys(root)
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored) - {0}
    pool.close()


def test_sync_log_off_skips_the_append_sync_only(root, io_plan):
    """sync_log=False: no fdatasync per PUT or DEL append; a rotation still
    syncs its new log."""
    pool = make_pool(root, sync_log=False)
    before = len(io_plan.ops("fdatasync"))
    assert pool.store([item(i, 5000) for i in range(3)])[1]
    pool.delete([item(0, 1)[0]])
    assert io_plan.ops("fdatasync")[before:] == []
    assert read_back(pool, item(1, 5000)) == (None, bytes(item(1, 5000)[2]))
    pool.close()


def test_two_stores_that_need_one_new_segment_drop_one(root, io_plan):
    """Both fail placement in a full pool before either evicts; the second to
    evict sees the first one's drop and places again instead of dropping."""
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full: the next segment needs a drop
    both = threading.Barrier(2, timeout=10)

    def evict_after_both_failed(op, path, offset, length):
        both.wait()

    rule = io_plan.call("point", "evict", fn=evict_after_both_failed, times=2)
    results = {}
    ts = [
        threading.Thread(
            target=lambda i=i: results.update({i: pool.store([item(20 + i, QUARTER)])}),
            name="s%d" % i,
        )
        for i in range(2)
    ]
    for t in ts:
        t.start()
    for t in ts:
        t.join(30)
    assert rule.hits == 2  # both reached eviction before either evicted
    assert all(r[1] for r in results.values())
    assert pool.status()["dropped_segments"] == 1
    pool.close()


def test_room_a_failed_store_gives_back_is_used_before_evicting(root, io_plan):
    """A store that finds the pool full while another store's failed batch
    still holds a new segment places into the room that batch gives back,
    instead of dropping a published segment."""
    pool = make_pool(root)
    _fill(pool, 0, 8)  # two full segments; the third is free
    # a's writes run on the engine's write threads; big's on the caller's.
    held = io_plan.block_then_fail(
        "pwrite",
        SEG_FILE,
        errno.ENOSPC,
        times=None,
        when=lambda: (thread_name() or "").startswith("lmcache-manifest-fs-write"),
    )
    batch = [item(100, SEG // 2), item(101, QUARTER)]
    a = threading.Thread(target=pool.store, args=(batch,))
    a.start()
    assert held.entered.wait(10)  # a's new segment takes the free third

    def evict_after_a(op, path, offset, length):
        held.release.set()
        a.join(10)  # a sealed and removed its segment meanwhile

    io_plan.call("point", "evict", fn=evict_after_a)
    big = item(200, SEG // 2)  # does not fit after a's batch
    assert pool.store([big])[1]
    assert not a.is_alive()
    assert pool.status()["dropped_segments"] == 0
    for i in range(8):
        assert read_back(pool, item(i, QUARTER))[0] is None
    assert read_back(pool, big) == (None, bytes(big[2]))
    pool.close()


def test_run_all_waits_for_running_calls_before_an_interrupt(root, io_plan):
    """An interrupt of the caller while a call runs is raised only after the
    call ended (its buffers are still in use until then): a store's object
    write, held in the engine, while the caller gets SIGINT."""
    # Standard
    import signal

    pool = make_pool(root, streams=3, capacity_bytes=5 * SEG)
    # Held on an engine write thread: the hook's Python code would take the
    # interrupt itself on the caller's thread.
    rule = io_plan.block("pwrite", SEG_FILE, when=lambda: thread_name() is not None)
    ended = threading.Event()

    def interrupt():
        assert rule.entered.wait(10)
        os.kill(os.getpid(), signal.SIGINT)
        time.sleep(0.3)
        ended.set()
        # From here no hook runs Python on the caller's thread, which would
        # take the interrupt itself; production has no hook.
        native_seams.arm(None)
        rule.release.set()

    t = threading.Thread(target=interrupt)
    t.start()
    with pytest.raises(KeyboardInterrupt):
        pool.store([item(i, 70_000) for i in range(4)])
        time.sleep(5)  # the interrupt is raised by now, or the test fails
    assert rule.hits and ended.is_set()
    t.join(10)
    pool.close()


def test_load_first_limits_writes_only_while_reads_run():
    """While a read is in flight at most ``few`` writes run; without reads up
    to ``many``; writes waiting for a slot go on when the read ends."""
    gate = native.module().LoadFirst(8, 2)
    running, peak, lock = [0], [0], threading.Lock()
    release = threading.Event()

    def writer():
        gate.write_begin()
        with lock:
            running[0] += 1
            peak[0] = max(peak[0], running[0])
        release.wait(5)
        with lock:
            running[0] -= 1
        gate.write_end()

    gate.read_begin()
    ts = [threading.Thread(target=writer) for _ in range(6)]
    for t in ts:
        t.start()
    time.sleep(0.3)
    assert running[0] == 2  # the others wait while the read runs
    gate.read_end()
    time.sleep(0.3)
    assert running[0] == 6  # no read: up to many
    release.set()
    for t in ts:
        t.join(5)
    assert peak[0] == 6 and running[0] == 0


def test_closing_the_gate_fails_writes_waiting_for_a_slot():
    gate = native.module().LoadFirst(1, 1)
    gate.read_begin()
    gate.write_begin()  # takes the only slot
    errs = []

    def waiter():
        try:
            gate.write_begin()
        except OSError as e:
            errs.append(e.errno)

    t = threading.Thread(target=waiter)
    t.start()
    time.sleep(0.2)
    assert t.is_alive()
    gate.close()
    t.join(2)
    assert not t.is_alive() and errs == [errno.ESHUTDOWN]


def test_failed_del_append_still_deletes(root, io_plan):
    """The DEL may have landed: the key stays deleted, now and after restart."""
    pool = make_pool(root)
    a, b = item(1, 5000), item(2, 5000)
    pool.store([a, b])
    rule = io_plan.after("pwrite", LOG, errno.ENOSPC)  # lands, then fails
    assert [k for k, _, _ in pool.delete([a[0]])] == [a[0]]
    assert rule.hits == 1
    assert pool.lookup(a[0]) is None and pool.log_error is None
    pool.close()
    pool = make_pool(root)
    assert {k for k, _, _ in pool.live()} == {b[0]}
    pool.close()


def test_read_blocks_bounds_each_read_and_reads_the_whole_log(
    root, monkeypatch, io_plan
):
    """``test_format.py``'s test of ``read_blocks``, through the engine's log
    reader (replay, peers and the offline reader all read logs with it):
    reads double only up to READ_MAX_BLOCKS, and a log longer than the
    largest read is read in full, in reads no larger than the bound."""
    monkeypatch.setattr(pool_mod, "READ_MAX_BLOCKS", 4)
    pdir = os.path.join(root, "pools", "a")
    os.makedirs(pdir)
    sb = fmt.Super(1, 3, 0x4D, fmt.log_name(3, 0x4D, 0))
    keys = ["m@%d@" % i + "x" * (fmt.MAX_KEY_BYTES - 6) for i in range(23)]
    recs = [
        fmt.encode_put(
            fmt.key_hash(k),
            fmt.Entry((3, 0x4D, 1), i * BLOCK, 100, 7, 0, bytes(16)),
            k,
        )
        for i, k in enumerate(keys)
    ]
    data = fmt.pack_blocks(recs, sb, 0)
    assert len(data) == 23 * BLOCK  # the longest key: one PUT per block
    with open(os.path.join(pdir, sb.log_name), "wb") as f:
        f.write(data + bytes(4 * BLOCK))
    fd = fmt.open_file(os.path.join(pdir, "super"), os.O_RDWR | os.O_CREAT)
    try:
        fmt.write_super(fd, sb)
    finally:
        os.close(fd)
    got = native.read_pool(pdir)
    assert [s for _, s, _ in got] == keys
    sizes = [c[3] for c in io_plan.ops("pread", LOG)]
    assert max(sizes) == 4 * BLOCK and sum(sizes) >= 24 * BLOCK


def test_a_store_past_its_deadline_drops_and_writes_nothing(root, io_plan):
    """A store that starts after its deadline fails at once: it drops no
    published segment for room and writes nothing."""
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full: the next segment would need a drop
    mark = len(io_plan.calls)
    late = time.monotonic() - 1
    assert pool.store([item(100, QUARTER)], late) == ([], False)
    assert pool.status()["dropped_segments"] == 0
    assert [c for c in io_plan.calls[mark:] if c[0] == "pwrite"] == []
    for i in range(12):
        assert read_back(pool, item(i, QUARTER))[0] is None
    pool.close()


def test_a_store_expiring_after_placement_leaves_no_capacity_held(root, io_plan):
    """A batch whose deadline passes after it placed its objects writes and
    publishes nothing, and seals what it placed into: the empty segment is
    removed, so it holds no capacity until the next drop. (The Python test
    moved a patched clock past the deadline after the start check; here the
    start of the first write thread outlasts it.)"""
    pool = make_pool(root)
    io_plan.call(
        "thread_start",
        "lmcache-manifest-fs-write",
        fn=lambda *a: time.sleep(0.5),
    )
    deadline = time.monotonic() + 0.2
    assert pool.store([item(i, QUARTER) for i in range(4)], deadline) == ([], False)
    assert io_plan.ops("pwrite", SEG_FILE) == []
    st = pool.status()
    assert st["expired_stores"] == 1
    assert st["segments"] == 0 and st["used_bytes"] == 0
    for i in range(4):  # the same keys store normally afterwards
        assert pool.store([item(i, QUARTER)])[1]
    pool.close()


def test_a_read_past_its_deadline_leaves_dst_untouched(root, io_plan):
    """The deadline is checked right before the read into ``dst``, after a
    slow open of the segment (own and peer reads both go through
    read_object)."""
    pool = make_pool(root)
    it = item(1, QUARTER)
    ((_, e),) = pool.store([it])[0]
    pool.close()
    pool = make_pool(root)  # no cached fd: the read opens the segment
    slow = io_plan.call("open", SEG_FILE, fn=lambda *a: time.sleep(0.3))
    dst = memoryview(bytearray(b"\x07" * QUARTER))
    deadline = time.monotonic() + 0.1  # passes during the open
    assert pool.read(it[0], e, dst, 7, deadline) == "expired"
    assert slow.hits == 1
    assert bytes(dst) == b"\x07" * QUARTER
    assert pool.read(it[0], e, dst, 7, time.monotonic() + 60) is None
    pool.close()
