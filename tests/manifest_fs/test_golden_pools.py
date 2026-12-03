# SPDX-License-Identifier: Apache-2.0
"""The Rust engine reads the pools the Python engine wrote as it did.

``golden/pools/*.tar.gz`` are pool directories the Python engine left
(cleanly closed, killed at each crash point, with an unsettled log,
superseded, with peers); ``golden/pools.json`` holds what the Python engine
read from each (``golden/inputs.py`` rebuilds the inputs). These expectations
come from the Python engine and are never regenerated from the Rust engine.
"""

# Standard
import hashlib
import json
import mmap
import os
import sys
import tarfile

# Third Party
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import native

HERE = os.path.dirname(os.path.abspath(__file__))
GOLDEN = os.path.join(HERE, "golden")
sys.path.insert(0, GOLDEN)
# Third Party
from inputs import READER, golden_payload  # noqa: E402

with open(os.path.join(GOLDEN, "pools.json")) as _f:
    FROZEN = json.load(_f)
STATES = sorted(FROZEN["states"])
SEG = 2 << 20  # the geometry the Python engine used: 6 MiB, one stream


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _khash(i: int) -> bytes:
    return native.module().key_hash("m@0@0@%064x" % i)


def _entry(e) -> list:
    if hasattr(e, "seg"):
        e = (e.seg, e.off, e.length, e.fmt_fp, e.crc, e.digest)
    seg, off, length, fp, crc, digest = e
    return [list(seg), off, length, fp, crc, bytes(digest).hex()]


def _read(n: int, read) -> list:
    dst = mmap.mmap(-1, max(n + 4096, 4096))
    view = memoryview(dst)[:n]
    reason = read(view)
    return [reason, None if reason is not None else _sha(bytes(view))]


def _unpack(state: str, root: str) -> dict:
    want = FROZEN["states"][state]
    path = os.path.join(GOLDEN, "pools", state + ".tar.gz")
    with open(path, "rb") as f:
        assert _sha(f.read()) == want["sha256"], "golden pool %s changed" % state
    with tarfile.open(path) as tar:
        tar.extractall(root, filter="data")
    return want


def test_the_golden_pools_were_frozen_from_the_python_engine():
    assert FROZEN["engine"].startswith("python")
    assert len(FROZEN["commit"]) == 40
    assert {s for s in STATES if s.startswith("crash_")} == {
        "crash_store_after_data",
        "crash_store_after_put",
        "crash_rotate_log_written",
        "crash_rotate_background_written",
        "crash_drop_after_record",
    }
    got = golden_payload(1, 1000)
    assert len(got) == 1000 and got[:491] == got[509:]


@pytest.mark.parametrize("state", STATES)
def test_the_offline_reader_lists_what_format_py_replayed(state, root):
    want = _unpack(state, root)
    for pid in want["pool_ids"]:
        got = native.module().read_pool(os.path.join(root, "pools", pid))
        assert [[k.hex(), s, _entry(e)] for k, s, e in got] == want["offline"][pid]


@pytest.mark.parametrize("state", STATES)
def test_a_peer_reads_what_the_python_engine_read(state, root):
    want = _unpack(state, root)
    peers = native.PeerSet(root, READER, 0.05, start=False)
    try:
        peers.tick()
        got = {}
        for i, n, fp in want["candidates"]:
            k = _khash(i)
            got[str(i)] = [peers.lookup(k)] + _read(
                n, lambda v, k=k, fp=fp: peers.read(k, v, fp)
            )
    finally:
        peers.close()
    assert got == want["peer"]
    for i, n, _fp in want["candidates"]:  # and a hit is the stored bytes
        if got[str(i)][2] is not None:
            assert got[str(i)][2] == _sha(golden_payload(i, n))


@pytest.mark.parametrize("state", STATES)
def test_recovery_holds_and_reads_what_the_python_engine_did(state, root):
    want = _unpack(state, root)
    for pid in want["pool_ids"]:
        pool = native.OwnerPool(root, pid, capacity_bytes=3 * SEG, streams=1)
        try:
            reads = {}
            for i, n, fp in want["candidates"]:
                k = _khash(i)
                e = pool.lookup(k)
                if e is None:
                    reads[str(i)] = ["absent", None]
                else:
                    reads[str(i)] = _read(
                        n, lambda v, k=k, e=e, fp=fp, pool=pool: pool.read(k, e, v, fp)
                    )
            live = sorted([k.hex(), s, _entry(e)] for k, s, e in pool.live())
            names = os.listdir(pool.dir)
        finally:
            pool.close()
        rec = want["recovered"][pid]
        assert reads == rec["reads"]
        assert live == rec["live"]
        assert sorted(n for n in names if native.module().is_seg_name(n)) == rec["segs"]
        assert sum(1 for n in names if native.module().is_log_name(n)) == rec["logs"]
