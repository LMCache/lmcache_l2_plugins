# SPDX-License-Identifier: Apache-2.0
"""
Tests for the manifest_fs L2 adapter plugin through LMCache's plugin loader.

Every adapter is built the way ``lmcache server`` builds it: from an
``--l2-adapter`` JSON of type ``plugin``.
"""

# Standard
import argparse
import json
import mmap
import os
import re
import select
import threading
import time

# Third Party
from engines import native_threads, pool_mod
from lmcache.v1.distributed.api import (
    MemoryLayoutDesc,
    MemoryResidency,
    MemorySegment,
    ObjectKey,
)
from lmcache.v1.distributed.internal_api import L1MemoryDesc
from lmcache.v1.distributed.l2_adapters import create_l2_adapter
from lmcache.v1.distributed.l2_adapters.config import (
    add_l2_adapters_args,
    parse_args_to_l2_adapters_config,
)
from lmcache.v1.memory_management import (
    MemoryFormat,
    MemoryObjMetadata,
    TensorMemoryObj,
)
from lmcache.v1.mp_observability.event_bus import get_event_bus
from lmcache.v1.platform import consume_fd
import diskfmt as fmt
import pytest
import torch

# First Party
from lmcache_l2_plugins.manifest_fs import (
    ManifestFsL2Adapter,
    ManifestFsL2AdapterConfig,
)
from lmcache_l2_plugins.manifest_fs import adapter as adapter_mod

_EMPTY_LAYOUT = MemoryLayoutDesc(shapes=[], dtypes=[])
GiB = 1 << 30


class Arena:
    """A page-aligned L1 stand-in handing out 4 KiB-aligned memory objects."""

    def __init__(self, size: int = 16 << 20) -> None:
        self._mm = mmap.mmap(-1, size)
        self.tensor = torch.frombuffer(self._mm, dtype=torch.uint8)
        self._next = 0

    def reset(self) -> None:
        """Reuse the arena from its start (earlier objects are overwritten)."""
        self._next = 0

    def desc(self, align: int = 4096) -> L1MemoryDesc:
        return L1MemoryDesc(
            ptr=self.tensor.data_ptr(), size=self.tensor.nbytes, align_bytes=align
        )

    def obj(
        self, shape, dtype=torch.float16, fill: float = 0.0, fmt=MemoryFormat.KV_2LTD
    ):
        nbytes = torch.Size(shape).numel() * dtype.itemsize
        start = self._next
        self._next += -(-nbytes // 4096) * 4096 + 4096  # one guard page each
        raw = self.tensor[start : start + nbytes].view(dtype)
        raw.fill_(fill)
        meta = MemoryObjMetadata(
            shape=torch.Size(shape),
            dtype=dtype,
            address=start,
            phy_size=nbytes,
            fmt=fmt,
            ref_count=1,
            shapes=[torch.Size(shape)],
            dtypes=[dtype],
        )
        return TensorMemoryObj(raw, meta, parent_allocator=None)


def key(i: int, model: str = "org/model") -> ObjectKey:
    return ObjectKey(
        chunk_hash=ObjectKey.IntHash2Bytes((i * 0x9E3779B1) & 0xFFFFFFFF),
        model_name=model,
        kv_rank=0,
    )


def plugin_json(**fields) -> str:
    return json.dumps(
        {
            "type": "plugin",
            "module_path": "lmcache_l2_plugins.manifest_fs",
            "class_name": "ManifestFsL2Adapter",
            "adapter_params": fields,
        }
    )


def make_adapter(root, l1=None, **fields) -> ManifestFsL2Adapter:
    # 6 MiB over 4 streams: 1 MiB segments, objects up to 508 KiB.
    params = dict(root=root, pool_id="a", capacity_gb=6 / 1024, open_segments=4)
    params.update(fields)
    parser = add_l2_adapters_args(argparse.ArgumentParser())
    args = parser.parse_args(["--l2-adapter", plugin_json(**params)])
    (cfg,) = parse_args_to_l2_adapters_config(args).adapters
    adapter = create_l2_adapter(cfg, l1)
    assert isinstance(adapter, ManifestFsL2Adapter)
    return adapter


def wait_fd(fd: int) -> None:
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    assert poll.poll(10_000)
    try:
        consume_fd(fd)
    except BlockingIOError:
        pass


def store(adapter, keys, objs) -> bool:
    tid = adapter.submit_store_task(keys, objs)
    wait_fd(adapter.get_store_event_fd())
    return adapter.pop_completed_store_tasks()[tid].is_successful()


def lookup(adapter, keys) -> list[bool]:
    tid = adapter.submit_lookup_and_lock_task(keys, {0: _EMPTY_LAYOUT})
    wait_fd(adapter.get_lookup_and_lock_event_fd())
    bitmap = adapter.query_lookup_and_lock_result(tid)
    return [bitmap.test(i) for i in range(len(keys))]


def load(adapter, keys, objs) -> list[bool]:
    tid = adapter.submit_load_task(keys, objs)
    wait_fd(adapter.get_load_event_fd())
    bitmap = adapter.query_load_result(tid)
    return [bitmap.test(i) for i in range(len(keys))]


def list_all(adapter) -> list:
    page = adapter.list_l2_keys(page_size=7)
    out = list(page.entries)
    while page.next_page_token is not None:
        page = adapter.list_l2_keys(page_size=7, cursor=page.next_page_token)
        out += page.entries
    return out


class Recorder:
    def __init__(self) -> None:
        self.stored: list = []
        self.deleted: list = []

    def on_l2_keys_stored(self, keys, sizes):
        self.stored += list(zip(keys, sizes, strict=True))

    def on_l2_keys_accessed(self, keys):
        pass

    def on_l2_keys_deleted(self, keys):
        self.deleted += keys


# =============================================================================
# Config
# =============================================================================


def test_loader_builds_the_typed_config(root):
    adapter = make_adapter(root, refresh_ms=50, num_workers=2)
    try:
        status = adapter.report_status()
        assert status["type"] == "manifest_fs" and status["is_healthy"]
        assert status["log_error"] is None and status["misses"] == {}
        assert not adapter.supports_global_eviction  # the pool evicts itself
    finally:
        adapter.close()
    assert not adapter.report_status()["is_healthy"]  # closed


@pytest.mark.parametrize(
    "fields",
    [
        {"pool_id": "a", "capacity_gb": 1},
        {"root": "", "pool_id": "a", "capacity_gb": 1},
        {"root": "/x", "capacity_gb": 1},
        {"root": "/x", "pool_id": "a/b", "capacity_gb": 1},
        {"root": "/x", "pool_id": "-a", "capacity_gb": 1},
        {"root": "/x", "pool_id": "a" * 64, "capacity_gb": 1},
        {"root": "/x", "pool_id": "a"},
        {"root": "/x", "pool_id": "a", "capacity_gb": 0},
        {"root": "/x", "pool_id": "a", "capacity_gb": "1"},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "refresh_ms": 1.5},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "refresh_ms": -1},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "num_workers": 0},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "num_workers": True},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "open_segments": 0},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "max_task_age_s": 0},
        # NaN and inf would turn the task-age check off.
        {
            "root": "/x",
            "pool_id": "a",
            "capacity_gb": 1,
            "max_task_age_s": float("nan"),
        },
        {
            "root": "/x",
            "pool_id": "a",
            "capacity_gb": 1,
            "max_task_age_s": float("inf"),
        },
        {"root": "/x", "pool_id": "a", "capacity_gb": float("nan")},
    ],
)
def test_invalid_config_is_rejected(fields):
    with pytest.raises(ValueError):
        ManifestFsL2AdapterConfig.from_dict(fields)


def test_config_defaults():
    cfg = ManifestFsL2AdapterConfig.from_dict(
        {"root": "/x", "pool_id": "pool.1_a-b", "capacity_gb": 0.5}
    )
    assert (cfg.capacity_gb, cfg.refresh_ms, cfg.num_workers) == (0.5, 200, 4)


def test_help_names_every_field():
    text = ManifestFsL2AdapterConfig.help()
    for field in ("root", "pool_id", "capacity_gb", "refresh_ms", "num_workers"):
        assert field in text


def test_small_l1_alignment_is_refused_with_o_direct(root):
    arena = Arena(1 << 20)
    with pytest.raises(ValueError, match="align_bytes"):
        make_adapter(root, arena.desc(align=64))
    make_adapter(root, arena.desc(align=4096)).close()  # the pool was released


# =============================================================================
# Data path
# =============================================================================


def test_mixed_chunk_sizes_roundtrip(root):
    """Two chunk sizes and an unfull tail in one batch, loaded byte-exact."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    shapes = [(2, 16, 128, 8), (2, 32, 128, 8), (2, 5, 128, 8)]
    keys = [key(i) for i in range(3)]
    objs = [arena.obj(s, fill=i + 1.5) for i, s in enumerate(shapes)]
    try:
        assert store(adapter, keys, objs)
        assert store(adapter, keys, objs)  # already stored: skipped, still ok
        assert lookup(adapter, keys + [key(9)]) == [True, True, True, False]
        adapter.submit_unlock(keys)
        dst = [arena.obj(s) for s in shapes]
        assert load(adapter, keys, dst) == [True] * 3
        for a, b in zip(objs, dst, strict=True):
            assert torch.equal(a.tensor, b.tensor)
    finally:
        adapter.close()


def test_wrong_layout_or_larger_buffer_is_a_miss(root):
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    try:
        assert store(adapter, [key(1)], [arena.obj((2, 16, 64, 8), fill=3.0)])
        bigger = arena.obj((2, 17, 64, 8))
        permuted = arena.obj((2, 64, 16, 8))  # same length, other layout
        other_dtype = arena.obj((2, 16, 64, 8), dtype=torch.bfloat16)
        assert (
            load(adapter, [key(1)] * 3, [bigger, permuted, other_dtype]) == [False] * 3
        )
        assert load(adapter, [key(2)], [arena.obj((2, 16, 64, 8))]) == [False]
        misses = adapter.report_status()["misses"]
        assert misses == {"length": 1, "fmt": 2, "absent": 1}
        assert load(adapter, [key(1)], [arena.obj((2, 16, 64, 8))]) == [True]
    finally:
        adapter.close()


def test_corrupt_own_object_is_a_miss_and_is_deleted(root):
    """Self-heal: the load deletes the own object that failed validation and
    tells LMCache, so its usage and listeners follow."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    rec = Recorder()
    adapter.set_backend_identity("plugin")
    adapter.register_listener(rec)
    try:
        assert store(adapter, [key(1)], [arena.obj((2, 16, 64, 8), fill=3.0)])
        pdir = os.path.join(root, "pools", "a")
        (seg,) = [n for n in os.listdir(pdir) if fmt.SEG_NAME.fullmatch(n)]
        with open(os.path.join(pdir, seg), "r+b") as f:
            f.seek(7)  # the only object, at offset 0
            f.write(b"\x01")
        assert load(adapter, [key(1)], [arena.obj((2, 16, 64, 8))]) == [False]
        assert adapter.report_status()["misses"] == {"crc": 1}
        assert rec.deleted == [key(1)]
        assert adapter.get_usage().total_bytes_used == 0
        assert lookup(adapter, [key(1)]) == [False]
        assert load(adapter, [key(1)], [arena.obj((2, 16, 64, 8))]) == [False]
        assert rec.deleted == [key(1)]  # reported once
    finally:
        adapter.close()


def test_oversized_object_fails_the_task(root):
    arena = Arena(4 << 20)
    adapter = make_adapter(root, arena.desc())
    try:
        assert not store(adapter, [key(1)], [arena.obj((2, 1032, 64, 2))])  # 516 KiB
        assert lookup(adapter, [key(1)]) == [False]
        assert store(
            adapter, [key(2)], [arena.obj((2, 1024, 64, 2))]
        )  # 512 KiB, the max
    finally:
        adapter.close()


def test_delete_notifies_each_deleted_key_once(root):
    """Delete forgets own keys, also ones a lookup just found: lookups lock
    nothing, and the bytes stay until the segment drops, so a load already
    in flight still validates."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    rec = Recorder()
    adapter.set_backend_identity("plugin")
    adapter.register_listener(rec)
    try:
        keys = [key(1), key(2)]
        assert store(adapter, keys, [arena.obj((4, 1024)), arena.obj((4, 1024))])
        assert adapter.get_usage().total_bytes_used == 2 * 2 * 4096
        assert lookup(adapter, [key(1)]) == [True]
        adapter.delete(keys + [key(3)])
        assert rec.deleted == keys
        adapter.delete(keys)
        assert rec.deleted == keys
        adapter.submit_unlock([key(1)])  # a no-op
        assert adapter.get_usage().total_bytes_used == 0
        assert lookup(adapter, keys) == [False, False]
    finally:
        adapter.close()


def test_a_store_that_outlives_its_buffers_publishes_nothing(root, monkeypatch):
    """LMCache may reuse a store's L1 buffers once its read TTL lapses: a
    store whose writes end after max_task_age_s publishes nothing, so no key
    names bytes another object may have put in those buffers."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc(), max_task_age_s=0.2)
    main = threading.current_thread()

    def hook(point):
        if point == "store.after_data" and threading.current_thread() is not main:
            time.sleep(0.4)  # the writes end past the deadline

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    try:
        assert not store(adapter, [key(1)], [arena.obj((4, 1024))])
        assert lookup(adapter, [key(1)]) == [False]
        monkeypatch.setattr(pool_mod, "fault_hook", None)
        assert store(adapter, [key(2)], [arena.obj((4, 1024))])  # in time
    finally:
        adapter.close()


def test_a_load_past_its_task_age_leaves_l1_untouched(root):
    """A load that starts after max_task_age_s reads nothing into its L1
    buffer, which LMCache may have given to another object, and misses."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    try:
        assert store(adapter, [key(1)], [arena.obj((4, 1024), fill=1.0)])
        # Every task is past its age at start.
        adapter._engine.set_max_task_age_s(-1.0)
        dst = arena.obj((4, 1024), fill=7.0)
        assert load(adapter, [key(1)], [dst]) == [False]
        assert bool((dst.tensor == 7.0).all())
    finally:
        adapter.close()


def test_a_delete_during_a_store_is_reported_after_it(root, monkeypatch):
    """A delete between a store's publish and its report is reported after
    that store: listeners and usage end with the key gone."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    rec = Recorder()
    adapter.set_backend_identity("plugin")
    adapter.register_listener(rec)
    published, deleted = threading.Event(), threading.Event()
    main = threading.current_thread()

    def hook(point):
        if point == "store.after_put" and threading.current_thread() is not main:
            published.set()
            assert deleted.wait(10)

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    try:
        tid = adapter.submit_store_task([key(1)], [arena.obj((4, 1024))])
        assert published.wait(10)
        adapter.delete([key(1)])
        deleted.set()
        wait_fd(adapter.get_store_event_fd())
        assert adapter.pop_completed_store_tasks()[tid].is_successful()
        assert [k for k, _ in rec.stored] == [key(1)] and rec.deleted == [key(1)]
        assert adapter.get_usage().total_bytes_used == 0
    finally:
        deleted.set()
        adapter.close()


def test_dropped_segments_are_reported_and_usage_follows_the_pool(root):
    """The pool drops whole segments by itself; the adapter reports each
    dropped key, so LMCache's usage always equals the listed objects."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    rec = Recorder()
    adapter.set_backend_identity("plugin")
    adapter.register_listener(rec)
    keys = [key(i) for i in range(60)]
    try:
        for k in keys:
            assert store(adapter, [k], [arena.obj((2, 32, 128, 8))])
            arena.reset()
        status = adapter.report_status()
        assert status["dropped_segments"] > 0 and rec.deleted
        assert set(rec.deleted) < set(keys)
        listed = list_all(adapter)
        assert len(listed) == status["objects"] == len(keys) - len(rec.deleted)
        assert adapter.get_usage().total_bytes_used == sum(e.size_bytes for e in listed)
        assert status["used_bytes"] <= 6 * 1024 * 1024  # never above capacity
        assert lookup(adapter, rec.deleted[:1]) == [False]
    finally:
        adapter.close()


def test_list_l2_keys_pages_in_store_order(root):
    arena = Arena()
    # One open segment: segment order is store order.
    adapter = make_adapter(root, arena.desc(), num_workers=1, open_segments=1)
    try:
        keys = [key(i) for i in range(5)] + [key(9, model="other")]
        for k in keys:
            assert store(adapter, [k], [arena.obj((4, 256))])
        page = adapter.list_l2_keys(model_name="org/model", page_size=2)
        seen = list(page.entries)
        while page.next_page_token is not None:
            assert re.fullmatch(r"\d+\.\d+\.\d+\.\d+", page.next_page_token)
            page = adapter.list_l2_keys(
                model_name="org/model", page_size=2, cursor=page.next_page_token
            )
            seen += page.entries
        assert [e.key for e in seen] == [k.to_encoded_object_key() for k in keys[:5]]
        assert {e.size_bytes for e in seen} == {4096}
        assert len(list_all(adapter)) == 6
        with pytest.raises(ValueError):
            adapter.list_l2_keys(cursor="bogus")
        with pytest.raises(ValueError):
            adapter.list_l2_keys(page_size=0)
    finally:
        adapter.close()


# =============================================================================
# Identity, tags, usage
# =============================================================================


@pytest.mark.parametrize(
    "shared, residency",
    [(True, MemoryResidency.REMOTE), (False, MemoryResidency.LOCAL)],
)
def test_memory_tags_follow_shared(root, shared, residency):
    adapter = make_adapter(root)
    try:
        adapter.set_backend_identity("plugin", shared=shared)
        tags = adapter.get_memory_tags()
        assert tags.segment == MemorySegment.STORAGE and tags.residency == residency
    finally:
        adapter.close()


def test_recovered_usage_is_counted_once_with_identity(root, monkeypatch):
    """Warm restart counts recovered bytes exactly once, events carry the
    backend name, and a listener registered later gets a replay."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    adapter.set_backend_identity("plugin")
    keys = [key(i) for i in range(3)]
    assert store(adapter, keys, [arena.obj((2, 8, 256, 8)) for _ in keys])
    expected = adapter.get_usage().total_bytes_used
    assert expected > 0
    adapter.close()

    events = []
    adapter = make_adapter(root, arena.desc())
    try:
        assert adapter.get_usage().total_bytes_used == 0  # nothing in __init__
        # The adapter publishes on the process-wide bus.
        monkeypatch.setattr(get_event_bus(), "publish", events.append)
        adapter.set_backend_identity("plugin", shared=True)
        adapter.set_backend_identity("plugin", shared=True)  # announced once
        assert adapter.get_usage().total_bytes_used == expected
        assert [e.metadata["backend"] for e in events] == ["plugin"]
        assert events[0].metadata["shared"] is True
        rec = Recorder()
        adapter.register_listener(rec)
        assert [k for k, _ in rec.stored] == keys
        assert sum(s for _, s in rec.stored) == expected
        assert adapter.get_usage().total_bytes_used == expected
        dst = [arena.obj((2, 8, 256, 8)) for _ in keys]
        assert load(adapter, keys, dst) == [True] * 3
    finally:
        adapter.close()


def test_changes_before_the_identity_are_counted_once(root):
    """Deletes and stores that land before set_backend_identity are part of
    the one announcement: usage is what the pool holds, never less or twice."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    keys = [key(i) for i in range(3)]
    assert store(adapter, keys, [arena.obj((2, 8, 256, 8)) for _ in keys])
    adapter.close()

    adapter = make_adapter(root, arena.desc())
    try:
        adapter.delete([keys[0]])
        assert store(adapter, [keys[1], key(9)], [arena.obj((2, 8, 256, 8))] * 2)
        adapter.set_backend_identity("plugin")
        rec = Recorder()
        adapter.register_listener(rec)
        assert sorted(k.chunk_hash for k, _ in rec.stored) == sorted(
            k.chunk_hash for k in (keys[1], keys[2], key(9))
        )
        assert adapter.get_usage().total_bytes_used == sum(s for _, s in rec.stored)
    finally:
        adapter.close()


def test_a_store_in_flight_at_the_identity_is_counted_once(root, monkeypatch):
    """A store published before set_backend_identity and reported after it
    is counted once: in the announcement, not again by its own report."""
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    published, identified = threading.Event(), threading.Event()
    main = threading.current_thread()

    def hook(point):
        if point == "store.after_put" and threading.current_thread() is not main:
            published.set()
            assert identified.wait(10)

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    try:
        tid = adapter.submit_store_task([key(1)], [arena.obj((4, 1024))])
        assert published.wait(10)
        adapter.set_backend_identity("plugin")
        identified.set()
        wait_fd(adapter.get_store_event_fd())
        assert adapter.pop_completed_store_tasks()[tid].is_successful()
        live = sum(e.alloc for _, _, e in adapter._pool.live())
        assert live > 0 and adapter.get_usage().total_bytes_used == live
    finally:
        identified.set()
        adapter.close()


# =============================================================================
# Hung tasks and close
# =============================================================================


def _close_within(adapter, timeout_s: float) -> list:
    """Run close in a thread; return what it raised ([] if it returned)."""
    raised: list = []

    def run():
        try:
            adapter.close()
        except Exception as err:  # noqa: BLE001 - returned to the test
            raised.append(err)

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(timeout_s)
    assert not t.is_alive(), "close did not return"
    return raised


def _hang_at(monkeypatch, point):
    """Block the first store at fault ``point`` until the returned event is set."""
    entered, release = threading.Event(), threading.Event()

    def hang(p):
        if p == point:
            entered.set()
            release.wait(30)

    monkeypatch.setattr(pool_mod, "fault_hook", hang)
    return entered, release


def test_close_raises_again_until_the_stuck_store_returns(root, monkeypatch):
    """LMCache retries a close that raised: a concurrent or repeat close
    raises while the stuck store still runs and returns once it finished."""
    monkeypatch.setattr(adapter_mod, "CLOSE_WAIT_S", 0.5)
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    entered, release = _hang_at(monkeypatch, "store.after_data")
    adapter.submit_store_task([key(1)], [arena.obj((2, 8, 256, 8))])
    assert entered.wait(10)
    raised: list = []
    closers = [
        threading.Thread(target=lambda: raised.extend(_close_within(adapter, 10)))
        for _ in range(2)
    ]
    for t in closers:
        t.start()
    for t in closers:
        t.join(15)
    raised += _close_within(adapter, 10)
    assert len(raised) == 3 and all(isinstance(e, RuntimeError) for e in raised)
    with pytest.raises(RuntimeError):
        adapter.submit_store_task([key(2)], [arena.obj((2, 8, 256, 8))])
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    release.set()
    deadline = time.monotonic() + 10
    while _close_within(adapter, 10):
        assert time.monotonic() < deadline
        time.sleep(0.05)


def test_close_returns_while_a_store_hangs(root, monkeypatch):
    """A store stuck in the filesystem delays close by CLOSE_WAIT_S; close
    then raises, so the caller keeps L1, and the store publishes nothing."""
    monkeypatch.setattr(adapter_mod, "CLOSE_WAIT_S", 0.5)
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    entered, release = _hang_at(monkeypatch, "store.after_data")
    adapter.submit_store_task([key(1)], [arena.obj((2, 8, 256, 8))])
    assert entered.wait(10)
    t0 = time.monotonic()
    raised = _close_within(adapter, 10)
    assert time.monotonic() - t0 < 5.0
    assert len(raised) == 1 and isinstance(raised[0], RuntimeError)
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    release.set()
    deadline = time.monotonic() + 10
    while _close_within(adapter, 10):  # until the stuck store has returned
        assert time.monotonic() < deadline
        time.sleep(0.05)
    adapter = make_adapter(root, arena.desc())
    try:
        assert lookup(adapter, [key(1)]) == [False]
    finally:
        adapter.close()


def _wait_peer_lookup(adapter, keys):
    deadline = time.monotonic() + 10
    while lookup(adapter, keys) != [True] * len(keys):
        assert time.monotonic() < deadline
        time.sleep(0.05)


def _refresh_loops():
    return native_threads(lambda n: n == "manifest-fs-refresh")


def test_a_failed_constructor_releases_what_it_opened(root, monkeypatch):
    """An error after the pool and peers were opened unwinds them: the pool
    of the same id opens again and no refresh thread is left."""
    before = len(_refresh_loops())
    real, calls = adapter_mod.create_event_notifier, []

    def second_fails():
        calls.append(1)
        if len(calls) == 2:
            raise OSError(24, "too many open files")
        return real()

    monkeypatch.setattr(adapter_mod, "create_event_notifier", second_fails)
    with pytest.raises(OSError):
        make_adapter(root)
    monkeypatch.undo()
    deadline = time.monotonic() + 10
    while len(_refresh_loops()) > before:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    make_adapter(root).close()  # the pool lock was released


def test_a_key_stored_again_after_a_delete_is_listed_once(root):
    arena = Arena()
    adapter = make_adapter(root, arena.desc(), num_workers=1)
    try:
        for _ in range(2):
            assert store(adapter, [key(1)], [arena.obj((4, 256))])
            adapter.delete([key(1)])
        assert store(adapter, [key(1)], [arena.obj((4, 256))])
        assert [e.key for e in list_all(adapter)] == [key(1).to_encoded_object_key()]
    finally:
        adapter.close()


def test_a_raising_access_listener_does_not_lose_the_load_result(root):
    class Raising(Recorder):
        def on_l2_keys_accessed(self, keys):
            raise RuntimeError("listener bug")

    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    adapter.register_listener(Raising())
    try:
        assert store(adapter, [key(1)], [arena.obj((2, 8, 256, 8), fill=2.0)])
        dst = arena.obj((2, 8, 256, 8))
        assert load(adapter, [key(1)], [dst]) == [True]
        assert torch.all(dst.tensor == 2.0)
        assert load(adapter, [key(1)], [arena.obj((2, 8, 256, 8))]) == [True]
    finally:
        adapter.close()


def test_an_own_load_does_not_wait_for_a_store_task(root, monkeypatch):
    """Own loads run on their own task threads: a store task stuck between
    its writes and its publish leaves them running."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", num_workers=1)
    release = None
    try:
        assert store(a, [key(1)], [arena.obj((2, 8, 256, 8), fill=1.0)])
        entered, release = _hang_at(monkeypatch, "store.after_data")
        a.submit_store_task([key(2)], [arena.obj((2, 8, 256, 8))])  # holds a's thread
        assert entered.wait(10)
        tid = a.submit_load_task([key(1)], [arena.obj((2, 8, 256, 8))])
        deadline = time.monotonic() + 10
        while (bitmap := a.query_load_result(tid)) is None:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert bitmap.test(0)
    finally:
        if release is not None:
            release.set()
        a.close()


def test_open_segments_defaults_to_16(root):
    cfg = ManifestFsL2AdapterConfig.from_dict(
        {"root": root, "pool_id": "a", "capacity_gb": 1}
    )
    assert cfg.open_segments == 16


class _ReadOnly:
    """A memory object no load can write into: a read-only buffer."""

    def __init__(self, obj) -> None:
        self.metadata = obj.metadata
        self.byte_array = bytes(obj.byte_array)


class _NoBuffer:
    """A memory object whose buffer cannot be had."""

    def __init__(self, obj) -> None:
        self.metadata = obj.metadata

    @property
    def byte_array(self):
        raise RuntimeError("no buffer")


def test_a_load_misses_only_the_objects_it_cannot_read_into(root):
    """K37: in a task of several keys, an object that cannot be read into
    is an ``error`` miss of its key only, and the others load; a task of
    that object alone fails as a whole and counts no miss."""
    arena = Arena()
    a = make_adapter(root, arena.desc())
    try:
        src = [arena.obj((2, 8, 256, 8), fill=float(i + 1)) for i in range(3)]
        keys = [key(i) for i in range(3)]
        assert store(a, keys, src)
        for bad in (_ReadOnly, _NoBuffer):
            dst = [arena.obj((2, 8, 256, 8)) for _ in range(3)]
            assert load(a, keys, [dst[0], bad(dst[1]), dst[2]]) == [True, False, True]
            assert torch.equal(dst[0].tensor, src[0].tensor)
            assert torch.equal(dst[2].tensor, src[2].tensor)
        assert a.report_status()["misses"] == {"error": 2}
        for bad in (_ReadOnly, _NoBuffer):
            assert load(a, [keys[1]], [bad(arena.obj((2, 8, 256, 8)))]) == [False]
        assert a.report_status()["misses"] == {"error": 2}
        assert load(a, keys[1:2], [dst[1]]) == [True]  # the key itself is fine
    finally:
        a.close()


class _ShutdownRaises:
    """The engine, except that its close-time shutdown raises."""

    def __init__(self, engine) -> None:
        self._engine = engine

    def shutdown_and_wait(self, wait_s):
        raise RuntimeError("shutdown failed")

    def __getattr__(self, name):
        return getattr(self._engine, name)


def test_close_releases_the_pool_even_if_the_engine_shutdown_raises(root):
    """K76: each cleanup step runs even if the engine's shutdown raised, so
    the pool is released and the same pool id opens again."""
    a = make_adapter(root)
    engine = a._engine
    a._engine = _ShutdownRaises(engine)
    try:
        with pytest.raises(RuntimeError, match="shutdown failed"):
            a.close()
        make_adapter(root).close()
    finally:
        engine.shutdown_and_wait(0)
