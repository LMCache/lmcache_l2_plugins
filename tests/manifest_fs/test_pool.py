# SPDX-License-Identifier: Apache-2.0
"""Owner pool: store, validated read, delete, segments and drops, replay, the
manifest log (group commit, rotation, failures)."""

# Standard
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
import errno
import os
import random
import secrets
import threading
import time

# Third Party
from manifest_fs_helpers import (
    QUARTER,
    SEG,
    MiB,
    crash_child,
    item,
    key_index,
    make_pool,
    payload,
    pool_files,
    read_back,
    read_super_of,
    seg_path,
)
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs import pool as pool_mod
from lmcache_l2_plugins.manifest_fs.format import BLOCK, PoolBusyError, PoolCorruptError

SIZES = [1, 4095, 4096, 4097, 70_000, 128 * 1024, 200_000]


def _poke(pool, e, offset, data):
    """Overwrite bytes of an object on disk, as a stray writer would."""
    fd = os.open(seg_path(pool, e), os.O_RDWR)
    try:
        os.pwrite(fd, data, e.off + offset)
    finally:
        os.close(fd)


def _fill(pool, first, n, size=QUARTER):
    """Store keys ``first .. first + n - 1`` one per batch; all must publish."""
    for i in range(first, first + n):
        assert pool.store([item(i, size)])[1]


# --------------------------------------------------------------------------
# Store and validated read
# --------------------------------------------------------------------------


def test_mixed_sizes_in_one_batch_roundtrip(root):
    pool = make_pool(root)
    items = [item(i, n) for i, n in enumerate(SIZES)]
    stored, ok = pool.store(items)
    assert ok and [i for i, _ in stored] == list(range(len(SIZES)))
    for it in items:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_roundtrip_with_o_direct_on_a_disk_backed_dir(tmp_path):
    """On a disk filesystem O_DIRECT enforces alignment, which tmpfs does not:
    stores from page-aligned (L1) buffers, reads and a replay all work."""
    try:
        pool = make_pool(str(tmp_path))
    except fmt.MountRefusedError:
        pytest.skip("tmp_path refuses O_DIRECT, which manifest_fs requires")
    items = [item(i, n) for i, n in enumerate(SIZES)]
    stored, ok = pool.store(items)
    assert ok and len(stored) == len(SIZES)
    pool.close()
    pool = make_pool(str(tmp_path))
    for it in items:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_existing_keys_are_skipped(root):
    pool = make_pool(root)
    it = item(1, 5000)
    assert len(pool.store([it])[0]) == 1
    assert pool.store([it]) == ([], True)
    stored, ok = pool.store([item(2, 100), it])
    assert ok and [i for i, _ in stored] == [0]
    pool.close()


def test_oversized_object_fails_the_whole_batch(root):
    pool = make_pool(root)
    with pytest.raises(ValueError):
        pool.store([item(1, 100), item(2, pool.max_object_bytes + 1)])
    assert pool.lookup(item(1, 100)[0]) is None
    assert pool.status()["segments"] == 0  # nothing was placed
    big = item(3, pool.max_object_bytes)
    assert pool.store([big])[1]
    assert read_back(pool, big) == (None, bytes(big[2]))
    pool.close()


def test_overlong_key_fails_the_batch_without_fencing(root):
    """A key too long for one log block is refused before any write."""
    pool = make_pool(root)
    khash, _, src, fp = item(1, 100)
    long_key = "m@0@0@" + "x" * fmt.MAX_KEY_BYTES
    with pytest.raises(ValueError):
        pool.store([(khash, long_key, src, fp)])
    assert pool.log_error is None and pool.lookup(khash) is None
    assert pool.store([item(2, 100)])[1]
    pool.close()


def test_load_requires_exact_length_and_fingerprint(root):
    """A larger destination or another layout is a miss, not a partial load."""
    pool = make_pool(root)
    it = item(1, 10_000, fp=11)
    pool.store([it])
    e = pool.lookup(it[0])
    assert pool.read(it[0], e, payload(10_000 + 4096, 0), 11) == "length"
    assert pool.read(it[0], e, payload(10_000, 0), 12) == "fmt"
    assert read_back(pool, it) == (None, bytes(it[2]))  # nothing was deleted
    pool.close()


def test_load_never_writes_past_the_object(root):
    """The tail goes through a bounce buffer; the L1 neighbour is intact."""
    pool = make_pool(root)
    it = item(1, 9000)
    pool.store([it])
    arena = payload(3 * BLOCK, 99)
    before = bytes(arena[9000:])
    dst = arena[:9000]
    assert pool.read(it[0], pool.lookup(it[0]), dst, 7) is None
    assert bytes(dst) == bytes(it[2])
    assert bytes(arena[9000:]) == before
    pool.close()


@pytest.mark.parametrize(
    "where, expect",
    [
        (0, "crc"),  # first payload byte
        (9000 - 1, "crc"),  # last payload byte, in the bounced tail
        (5000, "crc"),  # middle of the payload
    ],
)
def test_corruption_is_a_miss_and_self_heals(root, where, expect):
    """Any flipped byte under a valid PUT is a miss; the read deletes nothing,
    ``discard`` deletes the entry, also across a restart."""
    pool = make_pool(root)
    it, other = item(1, 9000), item(2, 9000)
    pool.store([it, other])
    e = pool.lookup(it[0])
    fd = os.open(seg_path(pool, e), os.O_RDWR)
    old = os.pread(fd, 1, e.off + where)
    os.pwrite(fd, bytes([old[0] ^ 0x5A]), e.off + where)
    os.close(fd)
    assert read_back(pool, it)[0] == expect
    assert pool.lookup(it[0]) == e
    assert pool.discard(it[0], e) == it[1]
    assert pool.lookup(it[0]) is None and pool.discard(it[0], e) is None
    assert read_back(pool, other) == (None, bytes(other[2]))
    pool.close()
    pool = make_pool(root)
    assert pool.lookup(it[0]) is None and pool.lookup(other[0]) is not None
    pool.close()


def test_truncated_object_is_a_short_read(root):
    pool = make_pool(root)
    it = item(1, 9000)
    pool.store([it])
    e = pool.lookup(it[0])
    os.truncate(seg_path(pool, e), e.off + BLOCK)
    assert read_back(pool, it)[0] == "short"
    assert pool.discard(it[0], e) == it[1] and pool.lookup(it[0]) is None
    pool.close()


@pytest.mark.parametrize("partial", [False, True])
def test_foreign_bytes_over_an_object_never_validate(root, partial):
    """Another object's bytes landing over this one (a late or misdirected
    write: whole, or only a middle block) are a miss: both payload checks
    name the segment, offset, key, length and format they were written for."""
    pool = make_pool(root)
    x, y = item(1, 3 * BLOCK), item(2, 3 * BLOCK)
    pool.store([x, y])
    ex, ey = pool.lookup(x[0]), pool.lookup(y[0])
    fd = os.open(seg_path(pool, ex), os.O_RDONLY)
    stale = os.pread(fd, ex.alloc, ex.off)
    os.close(fd)
    if partial:
        _poke(pool, ey, 2 * BLOCK, stale[2 * BLOCK : 3 * BLOCK])
        assert read_back(pool, y)[0] == "crc"
    else:
        _poke(pool, ey, 0, stale)
        assert read_back(pool, y)[0] == "crc"
    assert read_back(pool, x) == (None, bytes(x[2]))
    pool.close()


def test_the_same_key_written_for_another_place_is_a_miss(root):
    """This key's payload, as it would be written at another offset (a late
    write of an earlier store of the same key), never validates here."""
    pool = make_pool(root)
    it = item(1, 9000)
    pool.store([it])
    e = pool.lookup(it[0])
    moved = replace(e, off=e.off + BLOCK)
    crc, digest = fmt.payload_checks(
        it[2], moved.seg, moved.off, it[0], e.length, e.fmt_fp
    )
    assert crc != e.crc and digest != e.digest
    pool.close()


def test_last_block_padding_is_zero_after_a_longer_tail(root):
    """The padding after an object's last bytes never holds another object's."""
    pool = make_pool(root)
    stored, ok = pool.store([item(1, 4096 + 4000), item(2, 4096 + 10)])
    assert ok and len(stored) == 2
    e = pool.lookup(item(2, 1)[0])
    with open(seg_path(pool, e), "rb") as f:
        f.seek(e.off + 4096)
        last = f.read(BLOCK)
    assert last[10:] == bytes(BLOCK - 10)
    for it in (item(1, 4096 + 4000), item(2, 4096 + 10)):
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_delete_returns_indexed_keys_and_is_replayed(root):
    pool = make_pool(root)
    x, y = item(1, 9000), item(2, 9000)
    pool.store([x, y])
    gone = pool.delete([x[0], item(3, 1)[0]])
    assert [(k, s) for k, _, s in gone] == [(x[0], x[1])]
    assert pool.delete([x[0]]) == []
    assert pool.lookup(x[0]) is None
    pool.close()
    pool = make_pool(root)  # the DEL is replayed
    assert pool.lookup(x[0]) is None
    assert read_back(pool, y) == (None, bytes(y[2]))
    pool.close()


def test_own_reads_racing_stores_and_drops_never_return_wrong_bytes(root):
    """Real threads: stores that drop segments, deletes and own reads; every
    accepted read is byte-exact."""
    pool = make_pool(root)
    stop = threading.Event()
    wrong, hits = [], [0]
    size = SEG // 8

    def writer():
        rng = random.Random(2)
        i = 0
        while not stop.is_set():
            pool.store([item(i, size + i % 5)])
            if rng.random() < 0.2:
                pool.delete([item(rng.randrange(i + 1), 1)[0]])
            i += 1

    def reader(seed):
        rng = random.Random(seed)
        while not stop.is_set():
            k = rng.randrange(0, 300)
            reason, data = read_back(pool, item(k, size + k % 5))
            if reason is None:
                hits[0] += 1
                if data != bytes(item(k, size + k % 5)[2]):
                    wrong.append(k)

    ts = [threading.Thread(target=writer)] + [
        threading.Thread(target=reader, args=(s,)) for s in range(3)
    ]
    for t in ts:
        t.start()
    time.sleep(2)
    stop.set()
    for t in ts:
        t.join(30)
    assert wrong == [] and hits[0] > 0
    assert pool.status()["dropped_segments"] > 0
    pool.close()


# --------------------------------------------------------------------------
# Segments: sizing, placement, drops
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "capacity, streams, seg_bytes",
    [
        (3 * SEG, 1, 64 * MiB),  # capacity / 128 below the 64 MiB floor
        (1 << 30, 4, 64 * MiB),
        (64 << 30, 4, 512 * MiB),  # capacity / 128
        (512 << 30, 4, 1 << 30),  # capped at 1 GiB
    ],
)
def test_segment_size_follows_the_capacity(root, capacity, streams, seg_bytes):
    pool = make_pool(root, capacity_bytes=capacity, streams=streams)
    assert pool.segment_bytes == seg_bytes
    assert pool.max_segment_bytes == capacity // (streams + 2) // BLOCK * BLOCK
    assert pool.max_object_bytes == pool.max_segment_bytes // (2 * BLOCK) * BLOCK
    pool.close()


def test_segments_fit_the_objects_within_the_bounds(root):
    """A segment is ``segment_bytes``, at least four of its first object, at
    most ``capacity / (streams + 2)``; it holds two of the largest objects."""
    pool = make_pool(root, capacity_bytes=1 << 30, streams=4)
    small, big = item(1, 9000), item(2, 20 * MiB)
    assert pool.store([small])[1]
    assert os.path.getsize(seg_path(pool, pool.lookup(small[0]))) == 64 * MiB
    assert pool.store([big])[1]  # round-robin: the next stream's segment
    e = pool.lookup(big[0])
    assert os.path.getsize(seg_path(pool, e)) == 4 * e.alloc
    for it in (small, big):
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()
    pool = make_pool(os.path.join(root, "other"))  # 2 MiB segments
    largest = [item(10 + i, pool.max_object_bytes) for i in range(2)]
    assert pool.store(largest)[1]
    segs = {pool.lookup(it[0]).seg for it in largest}
    assert len(segs) == 1
    assert os.path.getsize(seg_path(pool, pool.lookup(largest[0][0]))) == SEG
    for it in largest:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_capacity_too_small_for_the_streams_is_refused(root):
    with pytest.raises(ValueError):
        make_pool(root, capacity_bytes=6 * 4 * BLOCK - 1, streams=4)


def test_stores_go_round_robin_over_the_streams(root):
    pool = make_pool(root, capacity_bytes=5 * SEG, streams=3)
    items = [item(i, 9000) for i in range(6)]
    segs = [pool.store([it])[0][0][1].seg for it in items]
    assert len(set(segs)) == 3 and segs[:3] == segs[3:]
    for it in items:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_failed_write_seals_its_segment(root, monkeypatch):
    pool = make_pool(root)
    a = item(1, 9000)
    pool.store([a])
    first = pool.lookup(a[0])
    real, calls = fmt.pwrite_full, []

    def fail_once(fd, bufs, off, total):
        if not calls:
            calls.append(off)
            raise OSError(errno.EIO, "injected")
        return real(fd, bufs, off, total)

    monkeypatch.setattr(fmt, "pwrite_full", fail_once)
    assert pool.store([item(2, 9000)]) == ([], False)
    stored, ok = pool.store([item(3, 9000)])
    assert ok and stored[0][1].seg != first.seg  # never written into the sealed one
    assert pool.status()["sealed"] == 1 and pool.log_error is None
    assert read_back(pool, a) == (None, bytes(a[2]))
    pool.close()


def test_the_oldest_segment_drops_first_whatever_was_read(root):
    """Eviction is FIFO by segment and runs only when a new segment would
    not fit the capacity: reads keep nothing."""
    pool = make_pool(root)
    dropped = []
    pool.on_dropped = lambda ks, ns: dropped.extend(zip(ks, ns, strict=True))
    first = [item(i, QUARTER) for i in range(4)]
    assert pool.store(first)[1]
    seg1 = pool.lookup(first[0][0]).seg
    for _ in range(3):
        assert read_back(pool, first[1]) == (None, bytes(first[1][2]))
    _fill(pool, 4, 8)  # a second and a third segment: 6 MiB, the capacity
    assert pool.status()["dropped_segments"] == 0
    _fill(pool, 12, 1)  # a fourth would not fit: the oldest segment goes
    st = pool.status()
    assert (st["dropped_segments"], st["segments"]) == (1, 3)
    assert st["used_bytes"] <= pool.capacity_bytes
    assert sorted(key_index(s) for s, _ in dropped) == [0, 1, 2, 3]
    assert {n for _, n in dropped} == {QUARTER}
    assert fmt.seg_name(seg1) not in pool_files(root)
    pool.close()
    pool = make_pool(root)  # the DROP is replayed
    assert {key_index(s) for _, s, _ in pool.live()} == set(range(4, 13))
    pool.close()


def test_deleted_space_returns_only_when_its_segment_drops(root):
    pool = make_pool(root)
    dropped = []
    pool.on_dropped = lambda skeys, sizes: dropped.extend(skeys)
    _fill(pool, 0, 4)
    used = pool.status()["used_bytes"]
    pool.delete([item(0, 1)[0]])
    assert pool.status()["used_bytes"] == used
    _fill(pool, 4, 9)
    assert sorted(key_index(s) for s in dropped) == [1, 2, 3]  # 0 was deleted
    assert pool.status()["used_bytes"] <= 3 * SEG
    pool.close()


def test_two_owners_of_one_pool_never_mix_bytes(root, monkeypatch):
    """Locks that do not reach (here: one process): each owner writes its own
    segments; reads, then a restart, give the right bytes or misses."""
    a = make_pool(root)
    with monkeypatch.context() as m:  # as on two clients: no in-process guard
        m.setattr(pool_mod, "_owned", set())
        b = make_pool(root)
    items = [item(i, 6000 + i) for i in range(40)]
    for i, it in enumerate(items):
        assert (a if i % 2 else b).store([it])[1]
    a.close()
    b.close()
    pool = make_pool(root)
    got = 0
    for it in items:
        reason, data = read_back(pool, it)
        if reason is None:
            got += 1
            assert data == bytes(it[2])
    assert got >= 20  # at least the owner that wrote the super last
    pool.close()


def test_a_live_owner_refuses_a_second_one(root, monkeypatch):
    a = make_pool(root)

    def busy(fd, op, *args):  # the lock of another process
        raise OSError(errno.EAGAIN, "busy")

    monkeypatch.setattr(pool_mod.fcntl, "lockf", busy)
    monkeypatch.setattr(pool_mod, "_owned", set())  # reach the fcntl lock
    with pytest.raises(PoolBusyError):
        make_pool(root)
    monkeypatch.undo()
    a.store([item(1, 100)])
    a.close()
    b = make_pool(root)  # the refused start left nothing behind
    assert read_back(b, item(1, 100)) == (None, bytes(item(1, 100)[2]))
    b.close()


@pytest.mark.parametrize("err", [errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOLCK])
def test_mount_without_fcntl_locks_still_starts(root, monkeypatch, err):
    """A lock is liveness only: two owners waste space and miss, never mix."""

    def no_locks(fd, cmd, *args):
        raise OSError(err, os.strerror(err))

    monkeypatch.setattr(pool_mod.fcntl, "lockf", no_locks)
    pool = make_pool(root)
    it = item(1, 5000)
    assert pool.store([it])[1] and read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_o_direct_einval_is_refused(root, monkeypatch):
    def refuse(fd, offset):
        raise OSError(errno.EINVAL, "no O_DIRECT")

    monkeypatch.setattr(fmt, "probe_direct", refuse)
    with pytest.raises(fmt.MountRefusedError, match="O_DIRECT"):
        make_pool(root)
    assert pool_files(root) == []
    monkeypatch.undo()
    make_pool(root).close()  # the super fd was released


def test_unknown_format_version_refuses_to_start(root):
    make_pool(root).close()
    sb = read_super_of(root)
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    fmt.write_super(fd, replace(sb, seq=sb.seq + 1, version=fmt.FORMAT_VERSION + 1))
    os.close(fd)
    with pytest.raises(PoolCorruptError):
        make_pool(root)


def test_both_super_copies_torn_starts_an_empty_pool(root):
    """With no valid super copy there is no log to replay: the pool starts
    empty under fresh names, and never serves an old object."""
    pool = make_pool(root)
    old = item(1, 5000)
    pool.store([old])
    old_seg = fmt.seg_name(pool.lookup(old[0]).seg)
    pool.close()
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    os.pwrite(fd, bytes(2 * BLOCK), 0)
    os.close(fd)
    pool = make_pool(root)
    assert pool.live() == [] and read_back(pool, old)[0] == "absent"
    new = item(2, 5000)
    pool.store([new])
    assert fmt.seg_name(pool.lookup(new[0]).seg) != old_seg
    assert read_back(pool, new) == (None, bytes(new[2]))
    pool.close()


# --------------------------------------------------------------------------
# Restart and replay
# --------------------------------------------------------------------------


def test_warm_restart_recovers_exactly_the_published_keys(root):
    pool = make_pool(root)
    items = [item(i, n) for i, n in enumerate(SIZES)]
    pool.store(items)
    pool.delete([items[0][0], items[3][0]])
    epoch = pool.epoch
    pool.close()
    pool = make_pool(root)
    assert pool.epoch == epoch + 1
    want = {it[0] for j, it in enumerate(items) if j not in (0, 3)}
    assert {k for k, _, _ in pool.live()} == want
    for j, it in enumerate(items):
        if j in (0, 3):
            assert read_back(pool, it)[0] == "absent"
        else:
            assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_restart_with_another_capacity_and_streams_keeps_every_object(root):
    pool = make_pool(root)
    items = [item(i, n) for i, n in enumerate(SIZES)]
    pool.store(items)
    pool.close()
    pool = make_pool(root, capacity_bytes=10 * SEG, streams=3)
    for it in items:
        assert read_back(pool, it) == (None, bytes(it[2]))
    more = [item(100 + i, 9000) for i in range(3)]
    assert pool.store(more)[1]
    pool.close()
    pool = make_pool(root)
    for it in items + more:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_start_writes_a_compacted_log_and_removes_what_it_does_not_name(root):
    """A start replays only the log its super names, writes a compacted log
    (live PUTs only), then removes older logs, a newer log a crashed start
    left behind, and segments that log no longer names."""
    pool = make_pool(root)
    keep, gone = item(1, 9000), item(2, 9000)
    pool.store([keep, gone])
    pool.delete([gone[0]])
    named = fmt.seg_name(pool.lookup(keep[0]).seg)
    pool.close()
    pdir = os.path.join(root, "pools", "a")
    sb = read_super_of(root)
    replayed = sb.log_name
    stray_nonce = secrets.randbits(63)
    orphan_seg = fmt.seg_name((sb.epoch, stray_nonce, 1))
    with open(os.path.join(pdir, orphan_seg), "wb") as f:
        f.write(b"\x5a" * (4 * BLOCK))
    # A newer log that is valid on its own but never named by the super.
    newer = fmt.Super(sb.seq + 1, sb.epoch + 1, stray_nonce, "")
    newer_name = fmt.log_name(newer.epoch, newer.nonce, 0)
    other = item(3, 9000)
    e = fmt.Entry((newer.epoch, stray_nonce, 1), 0, 9000, 7, 0, bytes(16))
    with open(os.path.join(pdir, newer_name), "wb") as f:
        f.write(fmt.pack_blocks([fmt.encode_put(other[0], e, other[1])], newer, 0))
    with open(os.path.join(pdir, fmt.log_name(0, stray_nonce, 3)), "wb") as f:
        f.write(b"\xff" * BLOCK)
    pool = make_pool(root)
    sb = read_super_of(root)
    # The replayed log stays one rotation: the other super copy names it.
    assert pool_files(root) == sorted([named, replayed, sb.log_name])
    assert pool.lookup(other[0]) is None
    assert read_back(pool, keep) == (None, bytes(keep[2]))
    fd = os.open(os.path.join(pdir, sb.log_name), os.O_RDONLY)
    recs, _ = fmt.read_log(fd, sb, 0)
    os.close(fd)
    assert [(r[0], r[1]) for r in recs] == [(fmt.REC_PUT, keep[0])]
    pool.close()


def test_torn_last_log_block_loses_only_that_batch(root):
    """A torn final block ends the log; earlier batches survive."""
    crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(1, 5000)])
        pool.store([item(2, 5000)])
        """,
    )
    sb = read_super_of(root)
    fd = os.open(os.path.join(root, "pools", "a", sb.log_name), os.O_RDWR)
    _, nxt = fmt.read_log(fd, sb, 0)
    os.pwrite(fd, b"\xff" * 16, (nxt - 1) * BLOCK + 1000)
    os.close(fd)
    pool = make_pool(root)
    assert [k for k, _, _ in pool.live()] == [item(1, 5000)[0]]
    pool.close()


def test_file_names_are_never_reused_across_restarts(root):
    """Every start has a new epoch and nonce, so no segment or log name comes
    back, even after an older super overwrote both copies."""
    seen = set()
    for i in range(3):
        out = crash_child(
            root,
            """
            pool = make_pool(root)
            pool.store([item(%d, 100)])
            print(" ".join(fmt.seg_name(e.seg) for _, _, e in pool.live()))
            print(read_super_of(root).log_name)
            """
            % i,
        )
        seen |= set(out.split())
    assert len(seen) == 3 + 3
    sb = read_super_of(root)
    stale = replace(sb, epoch=1, seq=sb.seq + 10)
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    for copy in (0, 1):
        os.pwrite(fd, replace(stale, seq=stale.seq + copy).encode(), copy * BLOCK)
    os.close(fd)
    pool = make_pool(root)
    pool.store([item(99, 100)])
    assert fmt.seg_name(pool.lookup(item(99, 1)[0]).seg) not in seen
    assert read_super_of(root).log_name not in seen
    pool.close()


def test_random_operations_match_a_model(root):
    """Property test over stores, deletes, hits, segment drops and restarts:
    the index always equals the model, and every key in it loads exactly."""
    rng = random.Random(5)
    model: dict = {}

    def open_pool():
        p = make_pool(root)
        p.on_dropped = lambda skeys, sizes: [model.pop(key_index(s)) for s in skeys]
        return p

    pool = open_pool()
    n = 0
    for _ in range(300):
        op = rng.random()
        if op < 0.5:
            batch = [item(n + j, rng.choice(SIZES + [QUARTER])) for j in range(3)]
            n += 3
            stored, ok = pool.store(batch)
            assert ok
            model.update({key_index(batch[i][1]): batch[i] for i, _ in stored})
        elif op < 0.7 and model:
            victims = rng.sample(sorted(model), min(len(model), rng.randint(1, 3)))
            for _, _, s in pool.delete([model[v][0] for v in victims]):
                del model[key_index(s)]
        elif op < 0.95 and model:
            k = rng.choice(sorted(model))
            assert read_back(pool, model[k]) == (None, bytes(model[k][2]))
        else:
            pool.close()
            pool = open_pool()
        assert {key_index(s) for _, s, _ in pool.live()} == set(model)
    assert pool.status()["dropped_segments"] > 0
    for it in model.values():
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


# --------------------------------------------------------------------------
# Manifest log: group commit, rotation, failures
# --------------------------------------------------------------------------


def _is_log(fd, *_):
    return "/log." in os.readlink("/proc/self/fd/%d" % fd)


def _grouped_stores(pool, monkeypatch, batches, during_check=None):
    """Store ``batches`` from one thread each, all but the first in one group.

    The first store's PUT append blocks, holding the log lock, until every
    other store has queued its batch for the next group commit;
    ``during_check`` runs at that point, before that append. Returns the
    ``store`` result per batch and how many log writes the stores made.
    """
    leading = threading.Event()
    gate = {"first": True}
    counts = {"log": 0}
    real_pwrite = fmt.pwrite_full

    def pwrite_full(fd, *args):
        if _is_log(fd):
            counts["log"] += 1
            if gate["first"]:
                gate["first"] = False
                leading.set()
                # No public signal for "queued for the log": wait on the
                # pending group itself, so the test does not race a sleep.
                deadline = time.monotonic() + 30
                while len(pool._pending) < len(batches) - 1:  # noqa: SLF001
                    assert time.monotonic() < deadline
                    time.sleep(0.001)
                if during_check is not None:
                    during_check()
        return real_pwrite(fd, *args)

    monkeypatch.setattr(fmt, "pwrite_full", pwrite_full)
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
    monkeypatch.setattr(fmt, "pwrite_full", real_pwrite)
    return results, counts


def test_concurrent_stores_share_one_append(root, monkeypatch):
    """Group commit: stores waiting for the log are published by one append."""
    pool = make_pool(root)
    batches = [[item(10 * i + j, 3000 + i) for j in range(1 + i % 3)] for i in range(8)]
    results, counts = _grouped_stores(pool, monkeypatch, batches)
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


def test_failed_group_append_fails_every_batch_and_starts_a_new_log(root, monkeypatch):
    """The failed group's blocks may have landed, so the owner moves to a new
    log (no block number is written twice) without those PUTs."""
    pool = make_pool(root)
    batches = [[item(i, 3000)] for i in range(6)]
    real = fmt.pwrite_full
    log_writes = []

    def second_append_lands_then_fails():
        def wrapper(fd, bufs, offset, total):
            real(fd, bufs, offset, total)
            if _is_log(fd):
                # From the second group's append on.
                log_writes.append(os.readlink("/proc/self/fd/%d" % fd))
                if len(log_writes) == 1:
                    raise OSError(errno.ENOSPC, "x")

        monkeypatch.setattr(fmt, "pwrite_full", wrapper)

    old_log = read_super_of(root).log_name
    results, _ = _grouped_stores(
        pool, monkeypatch, batches, during_check=second_append_lands_then_fails
    )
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


def test_data_write_failure_fails_only_its_batch_in_a_group(root, monkeypatch):
    pool = make_pool(root)
    bad = item(99, 5000)
    batches = [[item(0, 3000)], [item(1, 3000), bad], [item(2, 3000)], [item(3, 3000)]]
    real, failed = pool_mod.write_object, []

    def fail_bad(fd, khash, *args):
        if khash == bad[0] and not failed:
            failed.append(khash)
            raise OSError(errno.ENOSPC, "x")
        return real(fd, khash, *args)

    monkeypatch.setattr(pool_mod, "write_object", fail_bad)
    results, _ = _grouped_stores(pool, monkeypatch, batches)
    assert [r[1] for r in results] == [True, False, True, True]
    assert [i for i, _ in results[1][0]] == [0]  # the good object still publishes
    assert pool.log_error is None
    assert {k for k, _, _ in pool.live()} == {b[0][0] for b in batches}
    pool.close()


def test_rotation_inside_a_group_append_keeps_every_key(root, monkeypatch):
    """A group that does not fit the log rotates it and lands in the new one."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    pool = make_pool(root)
    first = [[item(i, 100)] for i in range(2)]
    for b in first:
        assert pool.store(b)[1]
    # 200 records of ~170 B take about 9 blocks: more than the log holds.
    batches = [[item(1000 + 10 * i + j, 100) for j in range(10)] for i in range(20)]
    seq = read_super_of(root).seq
    results, _ = _grouped_stores(pool, monkeypatch, batches)
    assert all(ok for _, ok in results)
    assert read_super_of(root).seq > seq
    every = [it for b in first + batches for it in b]
    assert {k for k, _, _ in pool.live()} == {it[0] for it in every}
    pool.close()
    pool = make_pool(root)
    assert sorted(k for k, _, _ in pool.live()) == sorted(it[0] for it in every)
    pool.close()


@pytest.mark.parametrize("background", [False, True])
def test_rotations_keep_every_published_key_under_concurrent_stores(
    root, monkeypatch, background
):
    """Also with background rotations, which the full 4-block logs mostly
    make a commit wait for and finish."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # start with small logs
    if background:
        monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    pool = make_pool(root, capacity_bytes=16 * SEG)
    mine: dict = {0: [], 10_000: []}
    seq = read_super_of(root).seq

    def writer(base):
        for i in range(150):
            it = item(base + i, 1000 + i)
            if pool.store([it])[0]:
                mine[base].append(it)
            if i % 10 == 9:
                pool.delete([mine[base].pop(-5)[0]])

    threads = [threading.Thread(target=writer, args=(b,)) for b in mine]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    published = mine[0] + mine[10_000]
    # Thread scheduling determines how many stores share a log append.
    assert read_super_of(root).seq - seq >= 2
    live = {k for k, _, _ in pool.live()}
    assert live == {it[0] for it in published}
    pool.close()
    pool = make_pool(root, capacity_bytes=16 * SEG)
    assert {k for k, _, _ in pool.live()} == live
    for it in published[::10]:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_size_rotation_replaces_the_log_and_names_increase(root, monkeypatch):
    """The log rotates when an append would pass its preallocated size; the
    previous log stays (the other super copy names it), the one before goes,
    and log names never go back."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 4)
    pool = make_pool(root)
    names = [read_super_of(root).log_name]
    for i in range(40):
        pool.store([item(i, 100)])
        pool.delete([item(i, 100)[0]])
        name = read_super_of(root).log_name
        if name != names[-1]:
            names.append(name)
        assert pool_files(root, kind="log.") == sorted(set(names[-2:]))
    assert len(names) >= 3
    nums = [int(fmt.LOG_NAME.fullmatch(n)[3]) for n in names]
    assert nums == sorted(set(nums))
    pool.close()


def _block_background_rotation(monkeypatch):
    """Background rotations (64-block logs, from the 48th block) stop once
    their log is written, until ``go`` is set."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    written, go = threading.Event(), threading.Event()

    def hook(point):
        if point == "rotate.background_written":
            written.set()
            assert go.wait(10)

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    return written, go


def _fill_until(pool, event, first=0):
    """Store one key per batch until a background rotation starts, then wait
    for ``event``; returns their indexes. (Storing until ``event`` could fill
    the log first while the rotation thread waits for the GIL.)"""
    stored = []
    while pool._bg is None:
        assert pool.store([item(first + len(stored), 100)])[1]
        stored.append(first + len(stored))
        assert len(stored) < 100
    assert event.wait(10)
    return stored


def test_background_rotation_keeps_what_the_old_log_took_meanwhile(root, monkeypatch):
    """While the new log is written (here: held), stores, deletes and drops go
    on in the old log; the switch appends them to the new log, so the pool
    and a restart see exactly the acknowledged state."""
    written, go = _block_background_rotation(monkeypatch)
    pool = make_pool(root, capacity_bytes=3 * SEG)
    old = read_super_of(root).log_name
    stored = _fill_until(pool, written)
    t = pool._bg.thread
    # Not blocked by the rewrite: two quarter-segment objects per store drop
    # segments (and with them the small keys stored so far), one is deleted.
    big = [item(1000 + i, QUARTER) for i in range(16)]
    for i in range(0, 16, 2):
        assert pool.store(big[i : i + 2])[1]
    pool.delete([big[15][0]])
    assert pool.status()["dropped_segments"] > 0
    assert read_super_of(root).log_name == old
    go.set()
    t.join(10)
    assert read_super_of(root).log_name != old and pool.log_error is None
    live = {key_index(s) for _, s, _ in pool.live()}
    assert 1015 not in live and {1012, 1013, 1014} <= live
    assert live <= set(stored) | {1000 + i for i in range(15)}
    pool.close()
    pool = make_pool(root, capacity_bytes=3 * SEG)
    assert {key_index(s) for _, s, _ in pool.live()} == live
    for i in live - set(stored):
        assert read_back(pool, big[i - 1000]) == (None, bytes(big[i - 1000][2]))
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
    nums = [int(fmt.LOG_NAME.fullmatch(n)[3]) for n in (old, pool._sb.log_name)]
    assert nums[1] == nums[0] + 1 and read_super_of(root).log_name != old
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored)
    pool.close()
    _at_most_two_logs(root)


def test_a_failed_background_write_keeps_the_current_log(root, monkeypatch):
    """The new log cannot be written: it is removed, stores go on in the
    current log, and a later rotation switches."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    old = read_super_of(root).log_name
    real, failed = fmt.pwrite_full, []

    def fail_first_new_log(fd, bufs, offset, total):
        path = os.readlink("/proc/self/fd/%d" % fd)
        if "/log." in path and not path.endswith(old) and not failed:
            failed.append(path)
            raise OSError(errno.ENOSPC, "full")
        return real(fd, bufs, offset, total)

    monkeypatch.setattr(fmt, "pwrite_full", fail_first_new_log)
    assert all(pool.store([item(i, 100)])[1] for i in range(80))
    assert failed and pool.log_error is None
    assert read_super_of(root).log_name != old
    pool.close()
    assert not os.path.exists(failed[0])
    _at_most_two_logs(root)
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(range(80))
    pool.close()


def test_close_during_a_background_rotation_removes_its_log(root, monkeypatch):
    """close() waits for the rotation thread only briefly; the thread then
    removes the log it wrote, which nothing names."""
    written, go = _block_background_rotation(monkeypatch)
    monkeypatch.setattr(pool_mod, "CLOSE_LOG_WAIT_S", 0.2)
    pool = make_pool(root)
    current = read_super_of(root).log_name
    stored = _fill_until(pool, written)
    t = pool._bg.thread
    pool.close()
    go.set()
    t.join(10)
    assert pool_files(root, kind="log.") == [current]
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored)
    pool.close()


def _logged_keys(root):
    """Keys a replay of the log ``super`` names indexes (as peers see them)."""
    sb = read_super_of(root)
    fd = fmt.open_file(os.path.join(root, "pools", "a", sb.log_name), os.O_RDONLY)
    try:
        recs, _ = fmt.read_log(fd, sb, 0)
    finally:
        os.close(fd)
    index = {}
    for r in recs:
        if r[0] == fmt.REC_PUT:
            index[r[1]] = r[2]
        elif r[0] == fmt.REC_DEL:
            if r[1] in index and (index[r[1]].seg, index[r[1]].off) == r[2:4]:
                del index[r[1]]
        else:
            index = {k: e for k, e in index.items() if e.seg != r[1]}
    return set(index)


def test_background_rotation_sees_a_multi_key_delete_whole(root, monkeypatch):
    """delete([a, b]) takes both keys out of the index at once; a rotation
    that runs while its DEL waits for the log names a log with both or
    neither, never a state no prefix of the log produces."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    monkeypatch.setattr(pool_mod, "LIVE_CHUNK", 1)
    pool = make_pool(root)
    a, b = item(0, 100), item(1, 100)
    assert pool.store([a])[1] and pool.store([b])[1]
    real_commit, real_encode = pool._commit, fmt.encode_put
    release, bg = threading.Event(), []

    def stall_dels(batch):
        if batch.recs and batch.recs[0][0] == fmt.REC_DEL:
            assert release.wait(10)
        real_commit(batch)

    def encode(khash, e, skey):
        if khash == a[0] and threading.current_thread().name.endswith("rotate"):
            if not bg:
                bg.append(threading.current_thread())
                deleter.start()
                while pool.lookup(b[0]) is not None:
                    time.sleep(0.01)
        return real_encode(khash, e, skey)

    deleter = threading.Thread(target=pool.delete, args=([a[0], b[0]],))
    monkeypatch.setattr(pool, "_commit", stall_dels)
    monkeypatch.setattr(fmt, "encode_put", encode)
    old = read_super_of(root).log_name
    i = 2
    while pool._bg is None:  # up to 3/4 of the log: the rotation starts
        assert pool.store([item(i, 100)])[1]
        i += 1
    deadline = time.monotonic() + 10
    while not bg:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    bg[0].join(10)
    assert read_super_of(root).log_name != old
    keys = _logged_keys(root)
    assert (a[0] in keys) == (b[0] in keys)
    release.set()
    deleter.join(10)
    assert not {a[0], b[0]} & _logged_keys(root)
    pool.close()


def test_a_failed_del_append_does_not_switch_to_a_log_that_has_the_key(
    root, monkeypatch
):
    """The background log was packed with a key; its DEL append fails. The
    recovery rotation must not switch to that log: the key stays deleted."""
    written, go = _block_background_rotation(monkeypatch)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    stored = _fill_until(pool, written)
    current = read_super_of(root).log_name
    real = fmt.pwrite_full

    def fail_current(fd, bufs, offset, total):
        if os.readlink("/proc/self/fd/%d" % fd).endswith("/" + current):
            raise OSError(errno.ENOSPC, "x")
        return real(fd, bufs, offset, total)

    monkeypatch.setattr(fmt, "pwrite_full", fail_current)
    threading.Timer(0.3, go.set).start()  # the recovery waits for the write
    assert [k for k, _, _ in pool.delete([item(0, 1)[0]])] == [item(0, 1)[0]]
    monkeypatch.setattr(fmt, "pwrite_full", real)
    assert pool.log_error is None and pool.lookup(item(0, 1)[0]) is None
    assert item(0, 1)[0] not in _logged_keys(root)
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored) - {0}
    pool.close()


def test_no_put_is_acknowledged_once_a_background_switch_saw_a_later_owner(
    root, monkeypatch
):
    """A store writing while the background switch finds a later epoch in
    super must not publish to the old log and report success."""
    written, go = _block_background_rotation(monkeypatch)
    pool = make_pool(root)
    _fill_until(pool, written)
    t = pool._bg.thread
    late = item(500, 100)
    real_write, writing, finish = (
        pool_mod.write_object,
        threading.Event(),
        threading.Event(),
    )

    def hold(fd, khash, *args):
        if khash == late[0]:
            writing.set()
            assert finish.wait(10)
        return real_write(fd, khash, *args)

    monkeypatch.setattr(pool_mod, "write_object", hold)
    result = []
    store = threading.Thread(target=lambda: result.append(pool.store([late])))
    store.start()
    assert writing.wait(10)
    sb = read_super_of(root)
    later = fmt.Super(sb.seq + 1, sb.epoch + 1, 1, sb.log_name)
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


def test_close_while_a_background_rotation_starts(root, monkeypatch):
    """close() between the rotation's start and its thread's start() must
    not fail (a thread cannot be joined before it started)."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    pool = make_pool(root)
    real_start, errors, closers = threading.Thread.start, [], []

    def close():
        try:
            pool.close()
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    def start(self):
        if self.name == "lmcache-manifest-fs-rotate" and not closers:
            closers.append(threading.Thread(target=close))
            real_start(closers[0])
            time.sleep(0.3)  # close() runs meanwhile
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", start)
    i = 0
    while not closers:
        pool.store([item(i, 100)])
        i += 1
        assert i < 100
    closers[0].join(10)
    assert errors == [] and not closers[0].is_alive()
    pool = make_pool(root)  # the pool was released
    pool.close()


def _in_rotation_thread():
    return threading.current_thread().name == "lmcache-manifest-fs-rotate"


def test_a_failed_close_after_a_landed_super_still_stops_acknowledging(
    root, monkeypatch
):
    """The background switch's super write lands but reports EIO, and closing
    the new log fails too: stores must still stop being acknowledged in the
    old log, which readers and a restart no longer follow."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    pool = make_pool(root)
    real_super, real_close, failed = fmt.write_super, os.close, []

    def land_then_fail(fd, sb):
        real_super(fd, sb)
        if _in_rotation_thread():
            failed.append(sb.log_name)
            raise OSError(errno.EIO, "x")

    def close(fd):
        if _in_rotation_thread() and failed and len(failed) == 1:
            failed.append("close")
            raise OSError(errno.EIO, "close")
        real_close(fd)

    monkeypatch.setattr(fmt, "write_super", land_then_fail)
    monkeypatch.setattr(os, "close", close)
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
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(stored)
    pool.close()


def test_append_error_recovery_does_not_wait_for_a_hung_background_write(
    root, monkeypatch
):
    """The background log's sync hangs; an append to the current log fails.
    The recovery rotates from the index at once instead of waiting for a log
    it would not name; the hung thread later removes its log."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 16)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    real_sync, hung, release = os.fdatasync, threading.Event(), threading.Event()

    def sync(fd):
        if _in_rotation_thread():
            hung.set()
            assert release.wait(20)
        real_sync(fd)

    monkeypatch.setattr(os, "fdatasync", sync)
    stored = []
    while pool._bg is None:
        stored.append(len(stored))
        assert pool.store([item(stored[-1], 100)])[1]
    t = pool._bg.thread
    assert hung.wait(10)
    current = read_super_of(root).log_name
    hung_log = pool._bg.name
    _land_then_fail(monkeypatch, OSError(errno.ENOSPC, "x"))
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


def _land_then_fail(monkeypatch, err):
    """Make the next log write land, then raise ``err`` as if it had not."""
    real = fmt.pwrite_full
    state = {"done": False}

    def wrapper(fd, bufs, offset, total):
        real(fd, bufs, offset, total)
        if not state["done"] and _is_log(fd):
            state["done"] = True
            raise err

    monkeypatch.setattr(fmt, "pwrite_full", wrapper)


@pytest.mark.parametrize("err", [errno.ENOSPC, errno.EDQUOT, errno.ETIMEDOUT])
def test_failed_log_append_moves_to_a_new_log_without_the_batch(root, monkeypatch, err):
    """Blocks of a failed append may have landed; the owner never writes after
    them, and the batch it reported failed never comes back."""
    pool = make_pool(root)
    old = item(200, 100)
    pool.store([old])
    batch = [item(i, 100) for i in range(60)]
    _land_then_fail(monkeypatch, OSError(err, "log write"))
    assert pool.store(batch) == ([], False)
    assert pool.log_error is None
    assert pool.store([item(100, 100)])[1]
    pool.close()
    pool = make_pool(root)
    assert {k for k, _, _ in pool.live()} == {old[0], item(100, 1)[0]}
    pool.close()


def test_failed_del_append_still_deletes(root, monkeypatch):
    """The DEL may have landed: the key stays deleted, now and after restart."""
    pool = make_pool(root)
    a, b = item(1, 5000), item(2, 5000)
    pool.store([a, b])
    _land_then_fail(monkeypatch, OSError(errno.ENOSPC, "x"))
    assert [k for k, _, _ in pool.delete([a[0]])] == [a[0]]
    assert pool.lookup(a[0]) is None and pool.log_error is None
    pool.close()
    pool = make_pool(root)
    assert {k for k, _, _ in pool.live()} == {b[0]}
    pool.close()


def test_a_rotation_failing_once_fails_its_batch_only(root, monkeypatch):
    """The append landed but the size rotation after it failed: the batch is
    reported failed and is in no later log; the retry rotation succeeds."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    pool = make_pool(root)
    assert pool.store([item(0, 100)])[1]
    real, failed = fmt.write_super, []

    def fail_once(fd, sb):
        if not failed:
            failed.append(sb)
            raise OSError(errno.EIO, "x")
        real(fd, sb)

    monkeypatch.setattr(fmt, "write_super", fail_once)
    results = [pool.store([item(i, 100)]) for i in range(1, 8)]
    assert failed and pool.log_error is None
    ok = {i + 1 for i, r in enumerate(results) if r[1]}
    assert len(ok) == 6  # one store saw the failed rotation
    live = {key_index(s) for _, s, _ in pool.live()}
    assert live == {0} | ok
    pool.close()
    monkeypatch.undo()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == live
    pool.close()


@pytest.mark.parametrize("where", ["log", "super"])
def test_stores_fail_until_a_rotation_works(root, monkeypatch, where):
    """After a failed append the broken log is never appended to again: each
    commit first tries a new log (which cannot be written, ENOSPC, or named,
    EIO on the super), and stores fail with ``log_error`` set until one
    works; then they succeed and a restart recovers every published key."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)  # retry on every commit
    pool = make_pool(root)
    assert pool.store([item(0, 100)])[1]
    current = read_super_of(root).log_name
    real_write, real_super = fmt.pwrite_full, fmt.write_super
    to_current = []

    def fail_new_log(fd, bufs, offset, total):
        path = os.readlink("/proc/self/fd/%d" % fd)
        if path.endswith("/" + current):
            to_current.append(offset)
        elif "/log." in path and where == "log":
            raise OSError(errno.ENOSPC, "full")
        return real_write(fd, bufs, offset, total)

    def fail_super(fd, sb):
        raise OSError(errno.EIO, "x")

    monkeypatch.setattr(fmt, "pwrite_full", fail_new_log)
    if where == "super":
        monkeypatch.setattr(fmt, "write_super", fail_super)
    results = [pool.store([item(i, 100)])[1] for i in range(1, 8)]
    assert results[:3] == [True] * 3 and results[3:] == [False] * 4  # log full
    assert pool.log_error and pool.status()["log_error"] == pool.log_error
    assert len(to_current) == len(set(to_current)) == 3  # no block twice
    assert read_super_of(root).log_name == current
    if where == "log":  # never named: removed
        assert pool_files(root, kind="log.") == [current]
    else:  # the super write may have landed: kept until a restart settles it
        assert current in pool_files(root, kind="log.")
    monkeypatch.setattr(fmt, "write_super", real_super)
    monkeypatch.setattr(fmt, "pwrite_full", real_write)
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
    root, monkeypatch
):
    """The super naming a new log (the current one is full) is written, then
    reports EIO, twice: a restart may follow either log, so the new one is
    kept and stores fail (log_error) until a later rotation succeeds; after a
    restart every acknowledged key is present."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 4)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    real, failed = fmt.write_super, []

    def land_then_fail(fd, sb):  # the compaction's, then the first retry's
        real(fd, sb)
        if len(failed) < 2:
            failed.append(sb.log_name)
            raise OSError(errno.EIO, "x")

    monkeypatch.setattr(fmt, "write_super", land_then_fail)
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


def test_data_is_never_synced_and_every_append_is(root, monkeypatch):
    """No store syncs a segment; each PUT and DEL append is synced once."""
    pool = make_pool(root, capacity_bytes=5 * SEG, streams=3)
    synced = []
    real = os.fdatasync

    def spy(fd):
        synced.append(os.readlink("/proc/self/fd/%d" % fd).rsplit("/", 1)[1])
        real(fd)

    monkeypatch.setattr(os, "fdatasync", spy)
    batch = [item(i, 70_000) for i in range(4)]  # round-robin over the streams
    assert pool.store(batch)[1]
    assert pool.store([item(9, 5000)])[1]
    pool.delete([batch[0][0]])
    assert synced == [read_super_of(root).log_name] * 3
    pool.close()


def test_a_size_rotation_keeps_the_batch_it_follows(root, monkeypatch):
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 1024 in production
    pool = make_pool(root)
    for i in range(8):
        assert pool.store([item(i, 100)])[1]
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == set(range(8))
    pool.close()


def test_an_unlink_error_on_the_old_log_does_not_fail_stores(root, monkeypatch):
    """An old log that cannot be unlinked (EACCES, EBUSY on NFS) is garbage
    for the next start; it must not fail the published batch or fence."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    pool = make_pool(root)
    real = os.unlink

    def refuse_logs(path):
        if "/log." in path:
            raise OSError(errno.EACCES, "denied")
        return real(path)

    monkeypatch.setattr(os, "unlink", refuse_logs)
    results = [pool.store([item(i, 100)])[1] for i in range(8)]
    assert all(results) and pool.log_error is None
    pool.close()


def test_an_unlink_error_on_a_dropped_segment_does_not_fail_the_store(
    root, monkeypatch
):
    pool = make_pool(root)
    dropped = []
    pool.on_dropped = lambda skeys, sizes: dropped.extend(skeys)
    real = os.unlink

    def busy(path):
        if "/seg." in path:
            raise OSError(errno.EBUSY, "silly rename")
        return real(path)

    monkeypatch.setattr(os, "unlink", busy)
    _fill(pool, 0, 12)
    assert pool.store([item(12, QUARTER)])[1]  # drops the first segment
    assert sorted(key_index(s) for s in dropped) == [0, 1, 2, 3]
    pool.close()


def test_a_store_that_outlives_close_writes_nothing(root, monkeypatch):
    """A store stuck in the filesystem when the pool closes (the adapter gives
    up after CLOSE_WAIT_S) must not append later: its fd numbers may belong to
    the next owner of the pool by then."""
    pool = make_pool(root)
    x, y, z = item(1, 9000), item(2, 9000), item(3, 9000)
    pool.store([x])
    entered, release = threading.Event(), threading.Event()

    def hang(point):
        if point == "store.after_data" and threading.current_thread().name == "s":
            entered.set()
            release.wait(30)

    monkeypatch.setattr(pool_mod, "fault_hook", hang)
    result = []
    t = threading.Thread(target=lambda: result.append(pool.store([z])), name="s")
    t.start()
    assert entered.wait(10)
    pool.close()
    nxt = make_pool(root)  # reuses the fd numbers the first owner closed
    assert nxt.store([y])[1]
    release.set()
    t.join(10)
    nxt.close()
    pool = make_pool(root)
    try:
        assert result == [([], False)]
        assert read_back(pool, y) == (None, bytes(y[2]))
    finally:
        pool.close()


def test_both_super_copies_torn_starts_above_every_epoch_on_disk(root):
    """A reader that followed the old pool ignores an older epoch, so a pool
    whose super is gone must not restart at epoch 1; its old files go."""
    pool = make_pool(root)
    for _ in range(3):
        pool.close()
        pool = make_pool(root)
    old_epoch = pool.epoch
    pool.store([item(1, 9000)])
    pool.close()
    path = os.path.join(root, "pools", "a", "super")
    with open(path, "r+b") as f:
        f.write(bytes(2 * BLOCK))
    pool = make_pool(root)
    assert pool.epoch > old_epoch and pool.lookup(item(1, 1)[0]) is None
    names = os.listdir(os.path.join(root, "pools", "a"))
    assert not any(fmt.SEG_NAME.fullmatch(n) for n in names)
    pool.close()


def test_discard_removes_only_the_current_entry(root):
    """Self-heal of an old entry that failed validation leaves a newer copy
    of the key alone."""
    pool = make_pool(root)
    x = item(1, 9000)
    old = pool.store([x])[0][0][1]
    pool.delete([x[0]])
    new = pool.store([x])[0][0][1]
    assert old != new
    dst = payload(9000, 0)
    with open(os.path.join(pool.dir, fmt.seg_name(old.seg)), "r+b") as f:
        f.seek(old.off + BLOCK)
        f.write(b"\xff" * 16)
    assert pool.read(x[0], old, dst, x[3]) == "crc"
    assert pool.discard(x[0], old) is None
    assert pool.lookup(x[0]) == new and read_back(pool, x) == (None, bytes(x[2]))
    pool.close()


def _append_raw(root, records, pool_id="a"):
    """Append ``records`` as one block at the end of a pool's current log."""
    sb = read_super_of(root, pool_id)
    fd = os.open(os.path.join(root, "pools", pool_id, sb.log_name), os.O_RDWR)
    try:
        _, nxt = fmt.read_log(fd, sb, 0)
        os.pwrite(fd, fmt.pack_blocks(records, sb, nxt), nxt * BLOCK)
    finally:
        os.close(fd)


def test_a_later_copy_survives_an_earlier_del_on_replay(root):
    """A DEL names its entry: replayed after a newer PUT of the same key (a
    copy forward that raced a delete), it removes nothing."""
    pool = make_pool(root)
    x = item(1, 9000)
    old = pool.store([x])[0][0][1]
    pool.delete([x[0]])
    new = pool.store([x])[0][0][1]
    pool.close()
    _append_raw(root, [fmt.encode_del(x[0], old)])
    pool = make_pool(root)
    assert pool.lookup(x[0]) == new
    pool.close()
    _append_raw(root, [fmt.encode_del(x[0], new)])
    pool = make_pool(root)
    assert pool.lookup(x[0]) is None
    pool.close()


def test_a_malformed_log_refuses_to_start(root):
    pool = make_pool(root)
    pool.store([item(1, 100)])
    pool.close()
    _append_raw(root, [b"\x09" + bytes(20)])
    with pytest.raises(PoolCorruptError):
        make_pool(root)


def test_a_segment_with_a_store_in_flight_is_never_dropped(root, monkeypatch):
    """A store placed in a segment that then stops being open (full, or sealed
    after a failed write) must publish into it, not into a dropped file."""
    pool = make_pool(root, capacity_bytes=4 * SEG)
    big = SEG // 2 - 2 * BLOCK  # two objects per segment
    gate, entered = threading.Event(), threading.Event()

    def hook(point):
        if point == "store.after_data" and threading.current_thread().name == "slow":
            entered.set()
            gate.wait(30)

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    result = {}
    slow = threading.Thread(
        target=lambda: result.update(r=pool.store([item(0, big)])), name="slow"
    )
    slow.start()
    assert entered.wait(30)
    for i in range(1, 12):  # roll past the slow store's segment, past capacity
        assert pool.store([item(i, big)])[1]
    gate.set()
    slow.join(30)
    stored, ok = result["r"]
    assert ok and stored
    assert read_back(pool, item(0, big)) == (None, bytes(item(0, big)[2]))
    pool.close()


def _at_most_two_logs(root):
    """The super's log and at most the previous one (the other copy's)."""
    logs = pool_files(root, kind="log.")
    assert read_super_of(root).log_name in logs and len(logs) <= 2, logs


def _fail_segment_writes(monkeypatch, err=errno.ENOSPC):
    real = fmt.pwrite_full

    def fail(fd, bufs, off, n):
        if "/seg." in os.readlink("/proc/self/fd/%d" % fd):
            raise OSError(err, os.strerror(err))
        return real(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", fail)


def test_failed_writes_count_only_what_they_placed(root, monkeypatch):
    """A store failing with ENOSPC seals a segment that holds next to
    nothing; it must not count as a full segment and evict published ones."""
    pool = make_pool(root)
    _fill(pool, 0, 5)  # one full segment, one open with one object
    _fail_segment_writes(monkeypatch)
    for i in range(100, 103):
        assert pool.store([item(i, 9000)]) == ([], False)
    monkeypatch.undo()
    st = pool.status()
    assert st["dropped_segments"] == 0 and st["sealed"] == 3
    assert pool.store([item(200, QUARTER)])[1]  # writes work again
    assert pool.status()["dropped_segments"] == 0
    for i in [*range(5), 200]:
        assert read_back(pool, item(i, QUARTER)) == (None, bytes(item(i, QUARTER)[2]))
    pool.close()


def test_a_long_enospc_keeps_every_published_object(root, monkeypatch):
    pool = make_pool(root)
    _fill(pool, 0, 7)  # 3.5 MiB published
    _fail_segment_writes(monkeypatch)
    for i in range(100, 120):
        assert pool.store([item(i, QUARTER)]) == ([], False)
    monkeypatch.undo()
    st = pool.status()
    assert st["dropped_segments"] == 0 and st["segments"] == 2  # empty ones went
    for i in range(7):
        assert read_back(pool, item(i, QUARTER))[0] is None
    names = os.listdir(pool.dir)
    assert sum(1 for n in names if fmt.SEG_NAME.fullmatch(n)) == 2
    assert pool.store([item(200, 9000)])[1]  # writes work again
    pool.close()


def _fds_in(path):
    """This process's fds on files under ``path``."""
    out = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            if os.readlink("/proc/self/fd/" + fd).startswith(path + "/"):
                out.append(fd)
        except OSError:
            pass
    return out


def test_close_does_not_wait_for_a_hung_log_write(root, monkeypatch):
    """A commit stuck in the log write holds the log lock; close() gives up
    after CLOSE_LOG_WAIT_S. The pool stays owned (its log and super fds open,
    so their numbers go to no other file) until the stuck commit returns and
    releases it; then a new owner opens and finds every acknowledged key."""
    monkeypatch.setattr(pool_mod, "CLOSE_LOG_WAIT_S", 0.2)
    pool = make_pool(root)
    pdir = os.path.realpath(pool.dir)
    x, z = item(1, 9000), item(3, 9000)
    pool.store([x])
    entered, release = threading.Event(), threading.Event()
    real = fmt.pwrite_full

    def hang(fd, bufs, off, n):
        if threading.current_thread().name == "s" and _is_log(fd):
            entered.set()
            release.wait(30)
        return real(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", hang)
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


def test_a_store_that_outlives_close_drops_nothing(root, monkeypatch):
    """Its placement may push the pool past the watermark; a closed pool
    leaves every segment for the next owner."""
    pool = make_pool(root)
    _fill(pool, 0, 8)  # two full segments
    entered, release = threading.Event(), threading.Event()

    def hang(point):
        if point == "store.after_data" and threading.current_thread().name == "s":
            entered.set()
            release.wait(30)

    monkeypatch.setattr(pool_mod, "fault_hook", hang)
    t = threading.Thread(target=lambda: pool.store([item(8, QUARTER)]), name="s")
    t.start()  # places into a third segment: 6 MiB > 90 %
    assert entered.wait(10)
    pool.close()
    release.set()
    t.join(10)
    assert pool.status()["dropped_segments"] == 0
    pool = make_pool(root)
    for i in range(8):
        assert read_back(pool, item(i, QUARTER)) == (None, bytes(item(i, QUARTER)[2]))
    pool.close()


def test_a_superseded_owner_never_overwrites_the_new_super(root, monkeypatch):
    """Two owners of one pool (a lock that does not reach): the earlier one,
    when it next starts a log, finds the later start's epoch in super, leaves
    it alone (its new log is removed) and stores nothing from then on."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    a = make_pool(root)
    a_log = read_super_of(root).log_name  # b replays it and keeps it
    with monkeypatch.context() as m:  # as on two clients: no in-process guard
        m.setattr(pool_mod, "_owned", set())
        b = make_pool(root)
    sb = read_super_of(root)
    assert sb.epoch == b.epoch > a.epoch
    results = [a.store([item(i, 100)])[1] for i in range(8)]
    assert not all(results) and not results[-1]  # once it tried to rotate
    assert a.store([item(50, 100)]) == ([], False)
    assert read_super_of(root) == sb
    assert pool_files(root, kind="log.") == sorted([a_log, sb.log_name])
    y = item(99, 9000)
    assert b.store([y])[1]
    a.close()
    b.close()
    pool = make_pool(root)
    assert read_back(pool, y) == (None, bytes(y[2]))
    pool.close()


def test_a_new_log_name_is_synced_before_super_names_it(root, monkeypatch):
    order = []
    real_fsync, real_super = os.fsync, fmt.write_super

    def spy_fsync(fd):
        order.append(("fsync", os.readlink("/proc/self/fd/%d" % fd)))
        real_fsync(fd)

    def spy_super(fd, sb):
        order.append(("super", sb.log_name))
        real_super(fd, sb)

    monkeypatch.setattr(os, "fsync", spy_fsync)
    monkeypatch.setattr(fmt, "write_super", spy_super)
    pool = make_pool(root)
    pdir = os.path.realpath(pool.dir)
    i = order.index(("super", read_super_of(root).log_name))
    assert ("fsync", pdir) in order[:i]
    pool.close()


def test_a_second_owner_in_this_process_is_busy_until_close(root):
    """fcntl locks never conflict within a process, so the pool guards a
    second owner of the same directory itself; close() and a failed start
    release the guard."""
    a = make_pool(root)
    with pytest.raises(PoolBusyError):
        make_pool(root)
    with pytest.raises(PoolBusyError):
        make_pool(os.path.join(root, "pools", "..", "."))  # the same directory
    other = make_pool(root, pool_id="b")  # another pool is fine
    other.close()
    a.close()
    with pytest.raises(ValueError):  # a failed start ...
        make_pool(root, capacity_bytes=1)
    make_pool(root).close()  # ... and close() released it


def _store_blocked(pool, monkeypatch, items):
    """Start ``pool.store(items)`` in a thread held at ``store.after_data``.

    Returns ``(release, thread, result)``; ``result`` gets the store's return.
    """
    entered, release = threading.Event(), threading.Event()

    def hang(point):
        if point == "store.after_data" and threading.current_thread().name == "s":
            entered.set()
            release.wait(30)

    monkeypatch.setattr(pool_mod, "fault_hook", hang)
    result = []
    t = threading.Thread(target=lambda: result.append(pool.store(items)), name="s")
    t.start()
    assert entered.wait(10)
    return release, t, result


def test_concurrent_stores_of_one_key_publish_it_once(root, monkeypatch):
    """A key between placement and publish is left out of a concurrent store
    of it, which returns ok=False (it did not publish it): one PUT, listed
    once."""
    pool = make_pool(root)
    x, other = item(1, 9000), item(2, 100)
    release, t, result = _store_blocked(pool, monkeypatch, [x])
    stored, ok = pool.store([x, other])
    assert stored == [(1, pool.lookup(other[0]))] and not ok
    release.set()
    t.join(10)
    assert result[0][1] and len(result[0][0]) == 1
    assert [k for k, _, _ in pool.live()].count(x[0]) == 1
    assert pool.store([x]) == ([], True)  # indexed now: counts as stored
    pool.close()
    pool = make_pool(root)
    assert [k for k, _, _ in pool.live()].count(x[0]) == 1
    assert read_back(pool, x) == (None, bytes(x[2]))
    pool.close()


def test_a_key_whose_first_store_fails_is_acknowledged_by_nobody(root, monkeypatch):
    pool = make_pool(root)
    x = item(1, 9000)
    real = fmt.pwrite_full

    def fail_seg(fd, bufs, off, n):
        if threading.current_thread().name == "s" and "/seg." in os.readlink(
            "/proc/self/fd/%d" % fd
        ):
            raise OSError(errno.ENOSPC, "full")
        return real(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", fail_seg)
    entered, release = threading.Event(), threading.Event()
    real_write = pool_mod.write_object

    def slow_write(*args):  # hold the first store between placement and write
        if threading.current_thread().name == "s":
            entered.set()
            release.wait(30)
        return real_write(*args)

    monkeypatch.setattr(pool_mod, "write_object", slow_write)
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


def test_a_batch_larger_than_the_free_space_stores_a_prefix(root):
    """No new segment takes the pool above capacity_bytes: a batch larger
    than the free space publishes what fits and returns ok=False; the next
    store makes room by dropping the oldest segments and succeeds."""
    pool = make_pool(root)
    batch = [item(i, QUARTER) for i in range(20)]  # 10 MiB into a 6 MiB pool
    stored, ok = pool.store(batch)
    assert not ok and [i for i, _ in stored] == list(range(12))
    assert pool.status()["used_bytes"] == pool.capacity_bytes
    assert pool.lookup(batch[12][0]) is None
    assert pool.store([item(50, QUARTER)])[1]
    st = pool.status()
    assert st["dropped_segments"] == 1 and st["used_bytes"] <= pool.capacity_bytes
    pool.close()


def test_used_bytes_never_exceed_the_capacity(root, monkeypatch):
    """Sampled at every store's data point and by a watcher thread, with
    batches and concurrent stores over a small pool."""
    pool = make_pool(root, capacity_bytes=5 * SEG, streams=3)
    peak = [0]

    def sample(point=None):
        peak[0] = max(peak[0], pool.status()["used_bytes"])

    monkeypatch.setattr(pool_mod, "fault_hook", sample)
    stop = threading.Event()

    def watch():
        while not stop.is_set():
            sample()

    def writer(base):
        for j in range(15):
            pool.store([item(base + 10 * j + k, QUARTER + k) for k in range(1 + j % 5)])

    ts = [threading.Thread(target=watch)] + [
        threading.Thread(target=writer, args=(b,)) for b in (0, 10_000, 20_000)
    ]
    for t in ts:
        t.start()
    for t in ts[1:]:
        t.join(60)
    stop.set()
    ts[0].join(10)
    assert 0 < peak[0] <= pool.capacity_bytes
    assert pool.status()["dropped_segments"] > 0
    pool.close()


def test_a_failed_segment_preallocation_leaks_no_fd(root, monkeypatch):
    pool = make_pool(root)
    before = len(os.listdir("/proc/self/fd"))
    real = os.ftruncate

    def fail(fd, size):
        if "/seg." in os.readlink("/proc/self/fd/%d" % fd):
            raise OSError(errno.ENOSPC, "full")
        return real(fd, size)

    monkeypatch.setattr(os, "ftruncate", fail)
    for i in range(3):
        assert pool.store([item(i, 9000)]) == ([], False)
    monkeypatch.undo()
    assert len(os.listdir("/proc/self/fd")) == before
    assert pool.store([item(9, 9000)])[1]
    pool.close()


def test_a_segment_dropped_while_its_file_opens_is_not_cached(root, monkeypatch):
    """An own read opens a segment that drops meanwhile: the fd is closed,
    not cached (it would pin the unlinked file), and the read misses."""
    pool = make_pool(root)
    _fill(pool, 0, 4)
    pool.close()
    pool = make_pool(root)  # no segment fd open yet
    e = pool.lookup(item(0, 1)[0])
    name = fmt.seg_name(e.seg)
    real = fmt.open_file

    def drop_meanwhile(path, flags):
        fd = real(path, flags)
        if path.endswith(name):
            monkeypatch.setattr(fmt, "open_file", real)
            _fill(pool, 10, 9)  # drops it
        return fd

    monkeypatch.setattr(fmt, "open_file", drop_meanwhile)
    assert pool.read(item(0, 1)[0], e, payload(QUARTER, 0), 7) == "errno"
    assert pool.lookup(item(0, 1)[0]) is None
    assert not any(
        name in os.readlink("/proc/self/fd/" + fd)
        for fd in os.listdir("/proc/self/fd")
        if os.path.islink("/proc/self/fd/" + fd)
    )
    pool.close()


def test_a_transient_super_open_error_does_not_leave_the_pool_owned(root, monkeypatch):
    real, failed = fmt.open_file, []

    def fail_once(path, flags):
        if path.endswith("/super") and not failed:
            failed.append(path)
            raise OSError(errno.EIO, "transient")
        return real(path, flags)

    monkeypatch.setattr(fmt, "open_file", fail_once)
    with pytest.raises(OSError):
        make_pool(root)
    make_pool(root).close()  # not PoolBusyError


def test_a_drop_is_never_reported_before_its_stores(root):
    """on_stored runs before the batch's segments can drop, so with
    concurrent stores in a tiny pool, every key on_dropped reports was
    reported by on_stored first."""
    pool = make_pool(root)
    lock, stored, early = threading.Lock(), set(), []

    def on_stored(skeys, sizes):
        with lock:
            stored.update(skeys)

    def on_dropped(skeys, sizes):
        with lock:
            early.extend(k for k in skeys if k not in stored)

    pool.on_stored, pool.on_dropped = on_stored, on_dropped

    def writer(base):
        for j in range(40):
            pool.store([item(base + j, SEG // 8)])

    ts = [threading.Thread(target=writer, args=(b,)) for b in (0, 1000, 2000)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(60)
    assert pool.status()["dropped_segments"] > 3
    assert early == []
    pool.close()


def test_a_batch_whose_every_write_fails_leaves_no_segment_behind(root, monkeypatch):
    """Segments a failed batch placed into and left (all its writes failed,
    nothing published) are removed: used bytes and files are as before."""
    pool = make_pool(root)
    _fill(pool, 0, 4)  # one full segment
    used, files = pool.status()["used_bytes"], pool_files(root, kind="seg.")
    _fail_segment_writes(monkeypatch)
    batch = [item(100 + i, QUARTER) for i in range(8)]  # would span 2 segments
    assert pool.store(batch) == ([], False)
    monkeypatch.undo()
    assert pool.status()["used_bytes"] == used
    assert pool_files(root, kind="seg.") == files
    assert pool.store(batch)[1]
    pool.close()


def test_a_restart_that_cannot_read_the_newest_super_replays_the_previous_log(
    root, monkeypatch
):
    """Each rotation keeps the log the other super copy names; with the
    newest copy torn, a restart replays that one and finds its keys."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    pool = make_pool(root)
    keys = [item(i, 9000) for i in range(3)]
    pool.store(keys)
    for n in range(2):
        name = read_super_of(root).log_name
        for i in range(50):  # until the log rotates
            pool.store([item(1000 * (n + 1) + i, 100)])
            pool.delete([item(1000 * (n + 1) + i, 1)[0]])
            if read_super_of(root).log_name != name:
                break
    sb = read_super_of(root)
    pool.close()
    monkeypatch.undo()
    with open(os.path.join(root, "pools", "a", "super"), "r+b") as f:
        f.seek((sb.seq % 2) * BLOCK + 100)
        f.write(b"\xff" * 16)
    older = read_super_of(root)
    assert older.seq < sb.seq and older.log_name in pool_files(root, kind="log.")
    pool = make_pool(root)
    live = {key_index(s) for _, s, _ in pool.live()}
    # Records only the newest log holds are lost: a churn key whose DEL went
    # there may come back (with its own valid bytes).
    assert {0, 1, 2} <= live and all(i < 3 or i >= 1000 for i in live)
    for it in keys:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


@pytest.mark.parametrize("capacity", [6 * MiB, 6 * MiB + 512 * 1024, 7 * MiB])
@pytest.mark.parametrize("streams", [1, 2, 4])
def test_stores_into_a_full_pool_always_make_room(root, capacity, streams):
    """A store that needs a new segment beyond the capacity drops the oldest
    one and succeeds, whatever share of the pool the full open segments take
    (a pool at about 86 % whose open segments are full must not keep
    failing)."""
    pool = make_pool(root, capacity_bytes=capacity, streams=streams)
    for i in range(40):
        assert pool.store([item(i, QUARTER)])[1], i
        assert pool.status()["used_bytes"] <= capacity
    assert pool.status()["dropped_segments"] > 0
    pool.close()


def test_a_store_of_indexed_keys_only_drops_nothing(root):
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full: the next new segment needs a drop
    assert pool.store([item(i, QUARTER) for i in range(4, 12)]) == ([], True)
    assert pool.status()["dropped_segments"] == 0
    assert len(pool.live()) == 12
    pool.close()


def test_a_superseded_owner_drops_nothing(root, monkeypatch):
    """Once a zombie found its successor's epoch in super, it never drops a
    segment the successor indexes, however full the pool is."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    a = make_pool(root)
    _fill(a, 0, 11)  # one slot left in the open segment
    with monkeypatch.context() as m:  # as on two clients: no in-process guard
        m.setattr(pool_mod, "_owned", set())
        b = make_pool(root)
    for i in range(20):  # small stores: no new segment; one makes a rotate
        if not a.store([item(100 + i, 100)])[1]:
            break
    assert a.store([item(199, 100)]) == ([], False)  # superseded now
    segs = pool_files(root, kind="seg.")
    for i in range(20):
        assert a.store([item(200 + i, QUARTER)]) == ([], False)
    assert a.status()["dropped_segments"] == 0
    assert pool_files(root, kind="seg.") == segs
    a.close()
    for i in range(11):
        assert read_back(b, item(i, QUARTER)) == (None, bytes(item(i, QUARTER)[2]))
    b.close()


def test_a_platform_without_o_direct_is_refused(root, monkeypatch):
    monkeypatch.setattr(fmt, "O_DIRECT", 0)
    with pytest.raises(fmt.MountRefusedError):
        make_pool(root)
    monkeypatch.undo()
    make_pool(root).close()  # released


def _rotated_once(root, monkeypatch):
    """A pool with keys 0-2 whose log then rotated once.

    Returns ``(pool, keys, older, newer)``: the log the older super copy
    names (holding the keys) and the current one.
    """
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    pool = make_pool(root)
    keys = [item(i, 9000) for i in range(3)]
    pool.store(keys)
    older = read_super_of(root).log_name
    for i in range(50):  # until an append passes the log's size
        pool.store([item(1000 + i, 100)])
        pool.delete([item(1000 + i, 1)[0]])
        if read_super_of(root).log_name != older:
            break
    newer = read_super_of(root).log_name
    assert newer != older and older in pool_files(root, kind="log.")
    return pool, keys, older, newer


def _found_after_fallback(pool, keys):
    live = {key_index(s) for _, s, _ in pool.live()}
    # Records only the newer log holds are lost: a churn key whose DEL went
    # there may come back (with its own valid bytes).
    assert {0, 1, 2} <= live and all(i < 3 or i >= 1000 for i in live)
    for it in keys:
        assert read_back(pool, it) == (None, bytes(it[2]))


def test_a_newest_super_whose_log_is_gone_falls_back_to_the_older_copy(
    root, monkeypatch
):
    """A start replays the newest super copy whose log exists: here the newer
    copy names a log that was removed, so the older copy's log is replayed.
    A fallback start removes no file."""
    pool, keys, older, newer = _rotated_once(root, monkeypatch)
    pool.close()
    os.unlink(os.path.join(root, "pools", "a", newer))
    before = set(pool_files(root))
    pool = make_pool(root)
    _found_after_fallback(pool, keys)
    assert before | {read_super_of(root).log_name} == set(pool_files(root))
    pool.close()


def test_a_fallback_start_keeps_the_files_only_the_newer_log_names(root, monkeypatch):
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
    real, failed = fmt.open_file, []

    def enoent_once(path, flags):
        if path.endswith("/" + newer) and not failed:
            failed.append(path)
            raise FileNotFoundError(errno.ENOENT, "stale view", path)
        return real(path, flags)

    monkeypatch.setattr(fmt, "open_file", enoent_once)
    pool = make_pool(root)
    monkeypatch.setattr(fmt, "open_file", real)
    assert failed
    _found_after_fallback(pool, keys)
    assert before <= set(pool_files(root))
    pool.close()


def test_repeated_failed_super_writes_keep_at_most_one_unsettled_log(root, monkeypatch):
    """Each failed super write may name its log; the pool rereads super and
    keeps only the one it names, so failures in a row leave at most that one
    beside the current and previous logs; a later rotation settles it."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    real, failed = fmt.write_super, []

    def land_then_fail(fd, sb):
        real(fd, sb)
        if len(failed) < 5:
            failed.append(sb.log_name)
            raise OSError(errno.EIO, "x")

    monkeypatch.setattr(fmt, "write_super", land_then_fail)
    results = []
    for i in range(20):
        results.append(pool.store([item(i, 100)])[1])
        assert len(pool_files(root, kind="log.")) <= 3
    assert len(failed) == 5 and pool.log_error is None
    acked = {i for i, ok in enumerate(results) if ok}
    assert acked and {key_index(s) for _, s, _ in pool.live()} == acked
    pool.close()
    pool = make_pool(root)
    assert {key_index(s) for _, s, _ in pool.live()} == acked
    pool.close()


def test_a_key_stored_twice_into_one_segment_is_listed_once(root):
    """Stored, deleted and stored again into the same open segment: live()
    lists it once, and the compacted log of a restart has one PUT of it."""
    pool = make_pool(root)
    x = item(1, 9000)
    first = pool.store([x])[0][0][1]
    pool.delete([x[0]])
    second = pool.store([x])[0][0][1]
    assert first.seg == second.seg and first != second
    assert [k for k, _, _ in pool.live()] == [x[0]]
    pool.close()
    pool = make_pool(root)
    assert pool.lookup(x[0]) == second and len(pool.live()) == 1
    sb = read_super_of(root)
    fd = os.open(os.path.join(pool.dir, sb.log_name), os.O_RDONLY)
    recs, _ = fmt.read_log(fd, sb, 0)
    os.close(fd)
    assert [r[1] for r in recs if r[0] == fmt.REC_PUT] == [x[0]]
    pool.close()


def test_a_segment_fd_that_fails_to_close_still_releases_the_pool(root, monkeypatch):
    pool = make_pool(root)
    pool.store([item(1, 9000)])
    real, failed = os.close, []

    def close(fd):
        is_seg = "/seg." in os.readlink("/proc/self/fd/%d" % fd)
        real(fd)  # Linux frees the fd even when close reports an error
        if is_seg and not failed:
            failed.append(fd)
            raise OSError(errno.EIO, "x")

    monkeypatch.setattr(os, "close", close)
    pool.close()
    monkeypatch.undo()
    assert failed
    make_pool(root).close()


def test_a_stuck_commit_that_fails_after_close_still_releases_the_pool(
    root, monkeypatch
):
    monkeypatch.setattr(pool_mod, "CLOSE_LOG_WAIT_S", 0.2)
    pool = make_pool(root)
    pdir = os.path.realpath(pool.dir)
    entered, release = threading.Event(), threading.Event()
    real = fmt.pwrite_full

    def hang_then_fail(fd, bufs, off, n):
        if threading.current_thread().name == "s" and _is_log(fd):
            entered.set()
            release.wait(30)
            raise OSError(errno.EIO, "x")
        return real(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", hang_then_fail)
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


def _hold_drops(monkeypatch, on_drop=None):
    """Hold the next eviction right before its DROP is committed.

    The victim is already chosen and forgotten in memory. Returns
    ``(entered, release)``; ``on_drop`` runs in the evicting thread there.
    """
    entered, release = threading.Event(), threading.Event()
    real = fmt.encode_drop

    def hold(seg):
        if not entered.is_set():
            entered.set()
            if on_drop is not None:
                on_drop()
            release.wait(30)
        return real(seg)

    monkeypatch.setattr(fmt, "encode_drop", hold)
    return entered, release


def test_a_drop_that_outlives_close_leaves_its_segment(root, monkeypatch):
    """The DROP of an eviction paused across close() is never published, so
    its file stays: the next owner still indexes and reads those keys."""
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full
    victim = fmt.seg_name(pool.lookup(item(0, 1)[0]).seg)
    entered, release = _hold_drops(monkeypatch)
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


def test_a_drop_whose_owner_turns_out_superseded_leaves_its_segment(root, monkeypatch):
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

    entered, release = _hold_drops(monkeypatch, open_successor)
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


def test_two_stores_that_need_one_new_segment_drop_one(root, monkeypatch):
    """Both fail placement in a full pool before either evicts; the second to
    evict sees the first one's drop and places again instead of dropping."""
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full: the next segment needs a drop
    both = threading.Barrier(2, timeout=10)
    real = pool_mod.OwnerPool._evict_one

    def evict_after_both_failed(self, seen):
        if threading.current_thread().name.startswith("s"):
            both.wait()
        return real(self, seen)

    monkeypatch.setattr(pool_mod.OwnerPool, "_evict_one", evict_after_both_failed)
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
    assert all(r[1] for r in results.values())
    assert pool.status()["dropped_segments"] == 1
    pool.close()


def test_an_error_closing_the_log_still_releases_the_pool(root, monkeypatch):
    pool = make_pool(root)
    pdir = os.path.realpath(pool.dir)
    pool.store([item(1, 9000)])
    real, failed = os.close, []

    def close(fd):
        is_log = _is_log(fd)
        real(fd)  # Linux frees the fd even when close reports an error
        if is_log and not failed:
            failed.append(fd)
            raise OSError(errno.EIO, "x")

    monkeypatch.setattr(os, "close", close)
    pool.close()
    monkeypatch.undo()
    assert failed and _fds_in(pdir) == []
    make_pool(root).close()  # not PoolBusyError


def test_a_super_open_without_o_direct_is_refused(root, monkeypatch):
    real = fmt.open_file

    def einval(path, flags):
        if path.endswith("/super"):
            raise OSError(errno.EINVAL, "no O_DIRECT")
        return real(path, flags)

    monkeypatch.setattr(fmt, "open_file", einval)
    with pytest.raises(fmt.MountRefusedError):
        make_pool(root)
    monkeypatch.undo()
    make_pool(root).close()  # released


def test_a_store_fails_fast_while_no_log_can_be_started(root, monkeypatch):
    """With the log broken and every rotation failing, a store fails before
    it writes a segment byte or drops a segment; once a new log can be
    started, stores succeed again."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    _fill(pool, 0, 12)  # full: a store of a new segment would drop one
    real = fmt.write_super

    def broken(fd, sb):
        raise OSError(errno.EIO, "x")

    monkeypatch.setattr(fmt, "write_super", broken)
    for i in range(20, 40):  # until the log is full and its rotation fails
        if not pool.store([item(i, 100)])[1]:
            break
    assert pool.log_error is not None
    dropped = pool.status()["dropped_segments"]
    segs = pool_files(root, kind="seg.")
    seg_writes = []
    real_write = fmt.pwrite_full

    def spy(fd, bufs, off, n):
        if "/seg." in os.readlink("/proc/self/fd/%d" % fd):
            seg_writes.append(off)
        return real_write(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", spy)
    for i in range(50, 55):
        assert pool.store([item(i, QUARTER)]) == ([], False)
    assert seg_writes == [] and pool.status()["dropped_segments"] == dropped
    assert pool_files(root, kind="seg.") == segs
    monkeypatch.setattr(fmt, "write_super", real)
    assert pool.store([item(60, QUARTER)])[1]
    assert pool.log_error is None
    pool.close()


def test_a_start_survives_another_client_creating_the_pools_dir(root, monkeypatch):
    """Two servers starting at once in a fresh namespace: the other client's
    mkdir of ``pools`` can make ours fail with ENOENT once (a stale cached
    absence on NFS); the start retries and opens the pool."""
    real, calls = os.makedirs, []

    def racing(path, *args, **kwargs):
        calls.append(path)
        if len(calls) == 1:
            real(os.path.join(root, "pools"), exist_ok=True)  # the other client
            raise FileNotFoundError(2, "No such file or directory", path)
        return real(path, *args, **kwargs)

    monkeypatch.setattr(os, "makedirs", racing)
    pool = make_pool(root)
    assert len(calls) == 2
    assert pool.store([item(1, 9000)])[1]
    pool.close()


def test_the_objects_of_one_batch_are_written_at_once(root, monkeypatch):
    """A batch's objects go to the filesystem in parallel (one round trip per
    object would serialize them) and are still published by one append."""
    p = make_pool(root, capacity_bytes=12 * SEG, streams=4)
    items = [item(i, 9000) for i in range(4)]
    in_write = []
    peak = []
    lock = threading.Lock()
    real = pool_mod.write_object

    def slow(*args):
        with lock:
            in_write.append(1)
            peak.append(len(in_write))
        time.sleep(0.2)
        with lock:
            in_write.pop()
        return real(*args)

    monkeypatch.setattr(pool_mod, "write_object", slow)
    appends = []
    commit = p._commit
    monkeypatch.setattr(p, "_commit", lambda batch: (appends.append(1), commit(batch)))
    stored, ok = p.store(items)
    assert ok and len(stored) == 4
    assert max(peak) > 1  # written concurrently
    assert len(appends) == 1  # one publish for the batch
    for it in items:
        assert read_back(p, it) == (None, bytes(it[2]))
    p.close()


def test_run_all_returns_only_after_every_call_ended():
    """A call that raises does not end the batch early: the others finish
    first (they still use the caller's buffers), and its exception is its
    result."""
    done = []

    def fn(i):
        if i == 0:
            raise ValueError("first")
        time.sleep(0.2)
        done.append(i)
        return i

    with ThreadPoolExecutor(4) as ex:
        out = pool_mod.run_all(ex, fn, [0, 1, 2, 3])
        assert sorted(done) == [1, 2, 3]
        assert isinstance(out[0], ValueError) and out[1:] == [1, 2, 3]
    ex.shutdown()
    out = pool_mod.run_all(ex, fn, [1])  # refused after shutdown: an error
    assert isinstance(out[0], RuntimeError)


def test_run_all_returns_when_queued_calls_are_cancelled():
    """An executor shut down with cancel_futures while calls wait in its
    queue: run_all returns once the running call ends, with the cancelled
    calls as errors (wait() would never count them as done)."""
    gate = threading.Event()
    ex = ThreadPoolExecutor(1)
    started = threading.Event()

    def fn(i):
        if i == 0:
            started.set()
            gate.wait(60)
        return i

    out = []
    t = threading.Thread(target=lambda: out.append(pool_mod.run_all(ex, fn, [0, 1, 2])))
    t.start()
    assert started.wait(60)
    ex.shutdown(wait=False, cancel_futures=True)
    gate.set()
    t.join(60)
    assert not t.is_alive()
    assert out[0][0] == 0
    assert all(isinstance(r, BaseException) for r in out[0][1:])


def test_run_all_waits_for_running_calls_before_an_interrupt(monkeypatch):
    """An interrupt of the caller while a call runs is raised only after the
    call ended (its buffers are still in use until then)."""
    ended = threading.Event()

    def fn(i):
        time.sleep(0.3)
        ended.set()
        return i

    first = [True]
    orig = Future.result

    def interrupted(self, timeout=None):
        if first[0]:
            first[0] = False
            raise KeyboardInterrupt
        return orig(self, timeout)

    monkeypatch.setattr(Future, "result", interrupted)
    with ThreadPoolExecutor(1) as ex:
        with pytest.raises(KeyboardInterrupt):
            pool_mod.run_all(ex, fn, [1])
        assert ended.is_set()


def test_run_all_does_not_run_a_call_whose_submit_failed(monkeypatch):
    """submit() can queue a call and then fail to start a worker: that call
    must not do its work once run_all returned."""
    ran = []

    class Flaky(ThreadPoolExecutor):
        def submit(self, fn, *a):
            super().submit(fn, *a)
            raise RuntimeError("can't start new thread")

    with Flaky(1) as ex:
        out = pool_mod.run_all(ex, lambda i: ran.append(i), [1, 2])
        assert all(isinstance(r, RuntimeError) for r in out)
    assert ran == []


def test_an_empty_object_is_refused_before_anything_is_written(root):
    """A zero-length object would take no space: its offset would name the
    next object."""
    pool = make_pool(root)
    with pytest.raises(ValueError):
        pool.store([item(1, 0)])
    assert pool.status()["objects"] == 0
    pool.close()


def test_sync_log_off_skips_the_append_sync_only(root, monkeypatch):
    """sync_log=False: no fdatasync per PUT or DEL append; a rotation still
    syncs its new log."""
    pool = make_pool(root, sync_log=False)
    synced = []
    real = os.fdatasync

    def spy(fd):
        synced.append(os.readlink("/proc/self/fd/%d" % fd).rsplit("/", 1)[1])
        real(fd)

    monkeypatch.setattr(os, "fdatasync", spy)
    assert pool.store([item(i, 5000) for i in range(3)])[1]
    pool.delete([item(0, 1)[0]])
    assert synced == []
    assert read_back(pool, item(1, 5000)) == (None, bytes(item(1, 5000)[2]))
    pool.close()


def test_sync_log_off_still_syncs_a_drop_before_its_segment_goes(root, monkeypatch):
    """sync_log=False: a DROP append is synced before its segment is unlinked."""
    pool = make_pool(root, sync_log=False)
    events = []
    real_sync, real_unlink = os.fdatasync, os.unlink

    def sync(fd):
        name = os.readlink("/proc/self/fd/%d" % fd).rsplit("/", 1)[1]
        events.append(("sync", name))
        real_sync(fd)

    def unlink(path, *a, **kw):
        events.append(("unlink", os.path.basename(path)))
        real_unlink(path, *a, **kw)

    monkeypatch.setattr(os, "fdatasync", sync)
    monkeypatch.setattr(os, "unlink", unlink)
    for i in range(40):  # 6 MiB pool of 2 MiB segments: drops
        assert pool.store([item(i, 300_000)])[1]
    assert pool.status()["dropped_segments"] > 0
    seg_unlinks = [
        k for k, e in enumerate(events) if e[0] == "unlink" and e[1].startswith("seg.")
    ]
    assert seg_unlinks
    for k in seg_unlinks:
        assert any(e == "sync" and n.startswith("log.") for e, n in events[:k])
    pool.close()


def test_load_first_limits_writes_only_while_reads_run():
    """While a read is in flight at most ``few`` writes run; without reads up
    to ``many``; writes waiting for a slot go on when the read ends."""
    gate = pool_mod.LoadFirst(8, 2)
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


def test_load_priority_off_never_limits_writes(root):
    pool = make_pool(root, write_threads=64, load_priority=False)
    assert pool.gate.few == pool.gate.many == 64
    pool.close()
    pool = make_pool(root, write_threads=64)
    assert (pool.gate.few, pool.gate.many) == (8, 64)
    pool.close()


def test_closing_the_gate_fails_writes_waiting_for_a_slot():
    gate = pool_mod.LoadFirst(1, 1)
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
