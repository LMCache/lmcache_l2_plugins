# SPDX-License-Identifier: Apache-2.0
"""Native ports of the ``test_manifest_fs_adapter.py`` tests that patched the
Python engine.

Each test here is the adapter test of the same name with its fault injected
through the native I/O hook (``io_plan``) or the native classes instead of a
patched Python function or attribute; the scenario and every assertion are
the original's. The map is in ``engines.PYTHON_ONLY``.
"""

# Standard
import os
import threading
import time

# Third Party
from engines import native_threads, pool_mod
from test_manifest_fs_adapter import (
    Arena,
    _close_within,
    _wait_peer_lookup,
    key,
    load,
    make_adapter,
    store,
)
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import adapter as adapter_mod
from lmcache_l2_plugins.manifest_fs import native


def _refresh_loops():
    return native_threads(lambda n: n == "manifest-fs-refresh")


def test_log_error_reports_unhealthy_until_a_new_log_works(root, monkeypatch, io_plan):
    """A pool whose manifest log cannot be written stops storing and says
    so; once a new log can be started, it stores and is healthy again."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    arena = Arena()
    adapter = make_adapter(root, arena.desc(), num_workers=1)
    broken = io_plan.fail(
        "point", "write_super:", 5, msg="super not writable", times=None
    )
    try:
        assert adapter.report_status()["is_healthy"]
        for i in range(10):
            store(adapter, [key(i)], [arena.obj((4, 256))])
        status = adapter.report_status()
        assert not status["is_healthy"] and status["log_error"]
        assert not store(adapter, [key(99)], [arena.obj((4, 256))])
        io_plan.remove(broken)
        assert store(adapter, [key(100)], [arena.obj((4, 256))])
        assert adapter.report_status()["is_healthy"]
    finally:
        monkeypatch.undo()
        io_plan.rules.clear()
        adapter.close()


def _hang_peer_reads(plan, peer_pool):
    """Block every read of ``peer_pool``'s objects until the returned event
    is set (the Python engine's tests patched ``peers.read_object``)."""
    entered, release = threading.Semaphore(0), threading.Event()

    def hang(*_):
        entered.release()
        release.wait(30)
        return None

    plan.call("pread", "/pools/%s/seg." % peer_pool, hang, times=None)
    return entered, release


def test_hung_peer_loads_leave_own_stores_and_loads_running(root, io_plan):
    """Loads stuck on another pool's file take none of the threads this
    pool's stores and loads run on."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", refresh_ms=50)
    # refresh_ms far above the gap between the two loads below: neither may
    # count as stuck (and be refused as busy) before both are in the hook.
    # Three peer threads: two loads may hang on one peer (max_reads - 1).
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=1000, num_workers=3)
    release = None
    try:
        peer_keys = [key(1)]
        assert store(a, peer_keys, [arena.obj((2, 8, 256, 8), fill=1.0)])
        _wait_peer_lookup(b, peer_keys)
        entered, release = _hang_peer_reads(io_plan, "a")
        for _ in range(2):  # both load threads, inside the uncapped window
            b.submit_load_task(peer_keys, [arena.obj((2, 8, 256, 8))])
        assert entered.acquire(timeout=10) and entered.acquire(timeout=10)
        own = [key(2)]
        assert store(b, own, [arena.obj((2, 8, 256, 8), fill=2.0)])
        assert load(b, own, [arena.obj((2, 8, 256, 8))]) == [True]
    finally:
        if release is not None:
            release.set()
        b.close()
        a.close()


def test_close_returns_while_a_peer_load_hangs(root, monkeypatch, io_plan):
    """A load stuck on a peer's file does not block close; close raises, as
    the load may still write its L1 buffer."""
    monkeypatch.setattr(adapter_mod, "CLOSE_WAIT_S", 0.5)
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", refresh_ms=50)
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=50)
    release = None
    try:
        keys = [key(1)]
        assert store(a, keys, [arena.obj((2, 8, 256, 8), fill=1.0)])
        _wait_peer_lookup(b, keys)
        entered, release = _hang_peer_reads(io_plan, "a")
        b.submit_load_task(keys, [arena.obj((2, 8, 256, 8))])
        assert entered.acquire(timeout=10)
        raised = _close_within(b, 5)
        assert len(raised) == 1 and isinstance(raised[0], RuntimeError)
    finally:
        if release is not None:
            release.set()
        a.close()


def test_own_only_load_of_a_key_deleted_before_it_runs_misses(root, io_plan):
    """A load submitted with every key in this pool runs on this pool's
    threads; a key deleted before it runs misses as absent and never reads
    another pool's files from those threads, even if a peer has it."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", refresh_ms=50, num_workers=1)
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=50)
    release = None
    try:
        k = [key(1)]
        assert store(b, k, [arena.obj((2, 8, 256, 8), fill=1.0)])
        assert store(a, k, [arena.obj((2, 8, 256, 8), fill=1.0)])
        mark = len(io_plan.calls)  # reads of b's objects from here are peer reads
        assert store(a, [key(2)], [arena.obj((2, 8, 256, 8), fill=2.0)])
        hang_once = io_plan.block("pread", "/pools/a/seg.")
        entered, release = hang_once.entered, hang_once.release
        # holds a's only own-load thread
        a.submit_load_task([key(2)], [arena.obj((2, 8, 256, 8))])
        assert entered.wait(10)
        tid = a.submit_load_task(k, [arena.obj((2, 8, 256, 8))])  # own: queued
        a.delete(k)
        release.set()
        deadline = time.monotonic() + 10
        while (bitmap := a.query_load_result(tid)) is None:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert not bitmap.test(0)
        assert a.report_status()["misses"] == {"absent": 1}
        peer_reads = [
            c
            for c in io_plan.calls[mark:]
            if c[0] == "pread" and "/pools/b/seg." in c[1]
        ]
        assert peer_reads == []
    finally:
        if release is not None:
            release.set()
        a.close()
        b.close()


def test_close_runs_every_step_even_if_one_raises(root, monkeypatch):
    old = set(_refresh_loops())
    adapter = make_adapter(root)
    (loop,) = set(_refresh_loops()) - old
    fds = [
        adapter.get_store_event_fd(),
        adapter.get_lookup_and_lock_event_fd(),
        adapter.get_load_event_fd(),
    ]
    real = native.OwnerPool.close

    def close_then_raise(self):
        real(self)
        raise OSError(5, "injected")

    monkeypatch.setattr(native.OwnerPool, "close", close_then_raise)
    with pytest.raises(OSError):
        adapter.close()
    monkeypatch.undo()
    for fd in fds:  # the event fds were closed
        with pytest.raises(OSError):
            os.fstat(fd)
    deadline = time.monotonic() + 10
    while loop.is_alive():  # the peers were closed too
        assert time.monotonic() < deadline
        time.sleep(0.01)
    make_adapter(root).close()


def test_open_segments_sets_the_pool_streams_apart_from_the_workers(root):
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", num_workers=2, open_segments=8)
    try:
        assert a._pool._n.streams() == 8
        assert a._engine.num_workers == 2
    finally:
        a.close()
    b = make_adapter(root, arena.desc(), pool_id="b", num_workers=3, open_segments=5)
    try:
        assert b._pool._n.streams() == 5
    finally:
        b.close()
