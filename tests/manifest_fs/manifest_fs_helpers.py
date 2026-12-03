# SPDX-License-Identifier: Apache-2.0
"""Helpers for the manifest_fs tests: small pools, payloads, crashes, simulated
power loss."""

# Standard
import mmap
import os
import random
import shutil
import struct
import subprocess
import sys
import textwrap

# Third Party
import diskfmt as fmt

# First Party
from lmcache_l2_plugins.manifest_fs.native import OwnerPool

MiB = 1 << 20
HERE = os.path.dirname(os.path.abspath(__file__))
# make_pool's default geometry: capacity / (streams + 2) gives 2 MiB segments,
# and the oldest segment drops once a third one is placed (6 MiB > 90 %).
SEG = 2 * MiB
QUARTER = SEG // 4  # four objects of this size fill a segment


def make_pool(root: str, pool_id: str = "a", **kw) -> OwnerPool:
    """Open a small pool: one stream, 6 MiB in 2 MiB segments (see ``SEG``)."""
    args = dict(capacity_bytes=3 * SEG, streams=1)
    args.update(kw)
    return OwnerPool(root, pool_id, **args)


def payload(n: int, seed: int, aligned: bool = True) -> memoryview:
    """Deterministic bytes; page-aligned unless ``aligned`` is False."""
    data = random.Random(seed).randbytes(n)
    if not aligned:
        return memoryview(bytearray(b"\0" + data))[1:]
    mm = mmap.mmap(-1, max(fmt.round_up(n, mmap.PAGESIZE), mmap.PAGESIZE))
    mm[:n] = data
    return memoryview(mm)[:n]


def skey_of(i: int) -> str:
    return "m@0@0@%064x" % i


def key_index(skey: str) -> int:
    """Inverse of ``skey_of``."""
    return int(skey.rsplit("@", 1)[1], 16)


def item(i: int, n: int, fp: int = 7, aligned: bool = True):
    """A store item ``(key_hash, storage_key, payload, fmt_fp)`` for key ``i``."""
    skey = skey_of(i)
    return fmt.key_hash(skey), skey, payload(n, i, aligned), fp


def read_back(pool: OwnerPool, it, fp=None) -> tuple:
    """Read an item back into a fresh buffer: ``(reason, bytes)``."""
    khash, _, src, item_fp = it
    e = pool.lookup(khash)
    if e is None:
        return "absent", None
    dst = payload(src.nbytes, 0)
    reason = pool.read(khash, e, dst, item_fp if fp is None else fp)
    return reason, bytes(dst)


def seg_path(pool: OwnerPool, e: fmt.Entry) -> str:
    return os.path.join(pool.dir, fmt.seg_name(e.seg))


def read_super_of(root: str, pool_id: str = "a") -> fmt.Super:
    fd = os.open(os.path.join(root, "pools", pool_id, "super"), os.O_RDONLY)
    try:
        return fmt.read_super(fd)
    finally:
        os.close(fd)


def pool_files(root: str, pool_id: str = "a", kind: str = "") -> list:
    """Sorted names of a pool's ``seg.`` and ``log.`` files (or one ``kind``)."""
    names = os.listdir(os.path.join(root, "pools", pool_id))
    return sorted(
        n
        for n in names
        if (fmt.SEG_NAME.fullmatch(n) or fmt.LOG_NAME.fullmatch(n))
        and n.startswith(kind)
    )


def crash_child(root: str, body: str, timeout: float = 120) -> str:
    """Run ``body`` in a child process that then dies with ``os._exit(9)``.

    The child sees ``root``, these helpers and ``pool_mod``; nothing it opened
    is closed cleanly, as after ``kill -9``. Returns its stdout.
    """
    code = (
        "import os, sys\n"
        "sys.path.insert(0, %r)\n"
        "from manifest_fs_helpers import *\n"
        "from engines import pool_mod\n"
        "root = %r\n"
        % (HERE, root)
        + textwrap.dedent(body)
        + "\nsys.stdout.flush()\nos._exit(9)\n"
    )
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    out = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )
    assert out.returncode == 9, out.stderr
    return out.stdout


# Simulated power loss: kill -9, then drop any subset of the unsynced writes.

POWER_CHILD = """
import random, struct, threading
import diskfmt as fmt

from lmcache_l2_plugins.manifest_fs import native as _native
_native.module().testing_set_journal(%(journal)r)
pool_mod.LOG_MIN_BLOCKS = 4  # rotate every few appends
if %(background)s:  # rotate on a thread from 3/4 of the log
    pool_mod.BACKGROUND_ROTATE_KEYS = 0
hits = {}
deleting = set()  # deletes started: one in flight may land unacknowledged
stop, parked = threading.Event(), threading.Event()


def live():
    keys = [key_index(s) for _, s, _ in pool.live()]
    print("live", *[k for k in keys if k not in deleting], flush=True)


def die(point):
    hits[point] = hits.get(point, 0) + 1
    if (point, hits[point]) == (%(point)r, %(nth)d):
        if threading.current_thread() is not threading.main_thread():
            # The engine runs the main thread's next store or delete without
            # the GIL: let it finish the one it is in and park, so what
            # live() prints is what the pool holds when it dies.
            stop.set()
            parked.wait(5)  # it may be waiting for this thread instead
        live()
        os._exit(9)


def gate():
    if stop.is_set():
        parked.set()
        threading.Event().wait()  # until die() kills the process


pool = make_pool(root, sync_log=%(sync_log)s)
pool_mod.fault_hook = die
rng = random.Random(1)
alive = []
for i in range(%(nops)d):
    gate()
    if pool.store([item(i, size_of(i))])[1]:
        print("put", i, flush=True)
    alive.append(i)
    if len(alive) > 6:
        j = alive.pop(rng.randrange(len(alive)))
        gate()
        deleting.add(j)
        pool.delete([item(j, 1)[0]])
live()
"""


def read_journal(path: str) -> list:
    """Parse a power-loss journal: ``[("w", path, off, pre_image) | ("s", path)]``."""
    out = []
    with open(path, "rb") as f:
        data = f.read()
    pos = 0
    while pos < len(data):
        kind, plen, off, n = struct.unpack_from("<BHQI", data, pos)
        pos += struct.calcsize("<BHQI")
        p = data[pos : pos + plen].decode()
        pos += plen
        if kind == 0:
            out.append(("w", p, off, data[pos : pos + n]))
            pos += n
        else:
            out.append(("s", p))
    return out


def power_loss(
    journal: list, src_root: str, dst_root: str, p_lose: float, seed: int
) -> None:
    """Simulate a power loss of the pool in ``src_root``, written to ``dst_root``.

    Copies the pool, then reverts each 512 B sector of every unsynced write to
    its pre-image with probability ``p_lose``, newest write first, so a sector
    ends at some version it really had. Synced writes are kept.
    ``dst_root == src_root`` drops them in place, under open readers.
    """
    if dst_root != src_root:
        shutil.copytree(src_root, dst_root)
    last_sync = {}
    for n, r in enumerate(journal):
        if r[0] == "s":
            last_sync[r[1]] = n
    rng = random.Random(seed)
    for n in range(len(journal) - 1, -1, -1):
        r = journal[n]
        if r[0] != "w" or last_sync.get(r[1], -1) > n:
            continue
        _, path, off, pre = r
        dst = dst_root + path[len(src_root) :]
        if not os.path.exists(dst):  # a file the child already unlinked
            continue
        fd = os.open(dst, os.O_RDWR)
        try:
            for s in range(0, len(pre), 512):
                if rng.random() < p_lose:
                    os.pwrite(fd, pre[s : s + 512], off + s)
        finally:
            os.close(fd)


def size_of(i: int) -> int:
    """Object size of key ``i`` in the power-loss workload."""
    return 1000 + (i * 7919) % 200_000


def power_loss_child(
    root: str,
    journal: str,
    point: str,
    nth: int,
    nops: int,
    sync_log: bool = True,
    background: bool = False,
):
    """Run the power-loss workload in a child that journals every write.

    The child stores ``nops`` keys (sizes ``size_of``) in a ``make_pool``
    pool, so old segments drop, deletes, and rotates its log every few
    appends (on a thread if ``background``); before each ``pwrite_full`` it
    appends the pre-image to ``journal``, after each returned ``fdatasync``
    a sync record. It dies at the ``nth`` hit of fault ``point`` (or at the end).

    Returns:
        ``(acked, live)``: key indexes whose store returned ok, and the keys
        the pool indexed when it died (each one published and synced).
    """
    out = crash_child(
        root,
        POWER_CHILD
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
