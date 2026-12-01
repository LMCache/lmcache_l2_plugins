# SPDX-License-Identifier: Apache-2.0
"""On-disk format of a manifest_fs namespace.

Pure encoding, decoding and probing; the owner and reader protocols live in
``pool.py`` and ``peers.py``. Layout (``docs/design/manifest_fs/shared-l2.md``)::

    <root>/pools/<id>/super                 two 4 KiB copies, then a probe block
    <root>/pools/<id>/seg.<e>.<nonce>.<n>   segments: objects, each written once
    <root>/pools/<id>/log.<e>.<nonce>.<n>   manifest: sealed 4 KiB record blocks

``<e>`` is the owner's epoch and ``<nonce>`` a random number of that start, so
no file name is ever used twice. Every block another process reads ends with a
CRC, so a torn or unwritten (zero) block is always invalid.
"""

# Future
from __future__ import annotations

# Standard
from dataclasses import dataclass
from typing import Any, Callable, Optional
import errno
import hashlib
import logging
import mmap
import os
import re
import struct
import zlib

# Third Party
import xxhash

try:
    # Third Party
    from isal.isal_zlib import crc32 as _crc32
except ImportError:  # isal is the optional fast path; the values are identical.
    _crc32 = zlib.crc32

logger = logging.getLogger(__name__)

BLOCK = 4096
FORMAT_VERSION = 2
O_DIRECT = getattr(os, "O_DIRECT", 0)

# The magic stays across formats; the version refuses a pool of another
# format (a new magic would make its supers look absent, and a start would
# then remove its files as leftovers).
SUPER_MAGIC = b"DFSPSUP3"
LOG_MAGIC = b"DFSL"
REC_PUT, REC_DROP, REC_DEL = 1, 2, 3

_CRC = struct.Struct("<I")
_BODY_END = BLOCK - _CRC.size
_SUPER = struct.Struct("<8sIQIQ64s")  # magic, version, seq, epoch, nonce, log name
# What an object is and where it lives (M): seeds the CRC and prefixes the
# digest, so bytes written for any other object, offset, length or format
# never validate.
_SEED = struct.Struct("<8sIQIQ16sQQ")  # tag, segment, offset, key hash, length, fp
_SEED_TAG = b"MFSOBJ2\0"
DIGEST_BYTES = 16
_BLK = struct.Struct("<4sIQQH")  # magic, epoch, nonce, block number, records
_PUT = struct.Struct("<B16sIQIQQQI16sH")  # type, key hash, entry, key length
_DROP = struct.Struct("<BIQI")  # type, segment
_DEL = struct.Struct("<B16sIQIQ")  # type, key hash, segment, offset
# Longest storage key a PUT can carry: a record never spans blocks.
MAX_KEY_BYTES = _BODY_END - _BLK.size - _PUT.size

SEG_NAME = re.compile(r"seg\.(\d+)\.([0-9a-f]{16})\.(\d+)")
LOG_NAME = re.compile(r"log\.(\d+)\.([0-9a-f]{16})\.(\d+)")

SegId = tuple[int, int, int]  # (epoch, nonce, n): unique in its pool


class PoolBusyError(RuntimeError):
    """Another live server owns the pool."""


class PoolCorruptError(RuntimeError):
    """A pool file is malformed (not torn: torn blocks are just invalid)."""


class MountRefusedError(RuntimeError):
    """The mount lacks O_DIRECT."""


def crc32(data: Any, seed: int = 0) -> int:
    """CRC-32 (IEEE) of a bytes-like object; releases the GIL on large inputs."""
    return _crc32(data, seed) & 0xFFFFFFFF


def key_hash(storage_key: str) -> bytes:
    """Return the 128-bit hash of ``encode_storage_key(key)``."""
    return hashlib.blake2b(storage_key.encode(), digest_size=16).digest()


def fmt_fingerprint(metadata: Any) -> int:
    """Return the 64-bit fingerprint of a MemoryObj's layout metadata.

    Hashes the per-group shapes and dtypes L1 allocates with (falling back to
    the single ``shape``/``dtype`` when the lists are unset) and the memory
    format, so two objects of equal length but different layout differ.
    Under a serde wrapper the adapter sees only the serialized ``uint8``
    buffer, so serde settings of equal output size (fp8 ``e4m3fn`` vs
    ``e5m2``) are not told apart: a namespace needs one serde config.
    """
    shapes = metadata.shapes if metadata.shapes is not None else [metadata.shape]
    dtypes = metadata.dtypes if metadata.dtypes is not None else [metadata.dtype]
    text = repr(
        (
            FORMAT_VERSION,
            [tuple(int(d) for d in s) for s in shapes],
            [str(d) for d in dtypes],
            int(metadata.fmt.value),
        )
    )
    digest = hashlib.blake2b(text.encode(), digest_size=8).digest()
    return int.from_bytes(digest, "little")


def aligned_buffer(size: int) -> mmap.mmap:
    """Return a zeroed, page-aligned, private buffer of ``size`` bytes for O_DIRECT."""
    return mmap.mmap(-1, max(size, BLOCK), flags=mmap.MAP_PRIVATE)


def round_up(n: int, unit: int) -> int:
    """Round ``n`` up to a multiple of ``unit``."""
    return -(-n // unit) * unit


def seal(body: bytes) -> bytes:
    """Pad ``body`` to one block and put its CRC in the block's last 4 bytes."""
    if len(body) > _BODY_END:
        raise ValueError("block body too large: %d" % len(body))
    padded = body.ljust(_BODY_END, b"\0")
    return padded + _CRC.pack(crc32(padded))


def unseal(block: Any) -> Optional[memoryview]:
    """Return the body of a sealed block, or None if its CRC does not match."""
    view = memoryview(block)[:BLOCK]
    if len(view) < BLOCK:
        return None
    (want,) = _CRC.unpack_from(view, _BODY_END)
    body = view[:_BODY_END]
    return body if crc32(body) == want else None


def seg_name(seg: SegId) -> str:
    """File name of segment ``seg``."""
    return "seg.%d.%016x.%d" % seg


def log_name(epoch: int, nonce: int, n: int) -> str:
    """File name of manifest log ``n`` of the start ``(epoch, nonce)``."""
    return "log.%d.%016x.%d" % (epoch, nonce, n)


@dataclass(frozen=True, slots=True)
class Entry:
    """Where one object lives and its two payload checks.

    An object is its payload alone, padded to ``BLOCK``: a payload whose size
    is a multiple of a filesystem's I/O unit (a RADOS object, an rsize) starts
    and ends on unit boundaries, as segments start at offset 0.
    """

    seg: SegId
    off: int
    length: int
    fmt_fp: int
    crc: int  # CRC32 seeded with M: bursts up to 32 bits always detected
    digest: bytes  # XXH3-128 of M || payload: accidental damage (not a MAC)

    @property
    def alloc(self) -> int:
        """Bytes the object takes in its segment: its padded payload."""
        return round_up(self.length, BLOCK)


def _seed(seg: SegId, off: int, khash: bytes, length: int, fp: int) -> bytes:
    return _SEED.pack(_SEED_TAG, *seg, off, khash, length, fp)


def payload_checks_parts(
    parts: list[Any], seg: SegId, off: int, khash: bytes, length: int, fp: int
) -> tuple[int, bytes]:
    """``(crc, digest)`` of a payload given as consecutive parts.

    Both bind the bytes to what they are and where they live (M): CRC32 seeded
    with M, and XXH3-128 over M followed by the payload. They detect
    accidental damage (zeros, holes, torn, late or misdirected writes, stale
    caches or replicas, another object's bytes); neither is a MAC.
    """
    m = _seed(seg, off, khash, length, fp)
    crc = crc32(m)
    h = xxhash.xxh3_128(m)
    for p in parts:
        crc = crc32(p, crc)
        h.update(p)
    return crc, h.digest()


def payload_checks(
    data: Any, seg: SegId, off: int, khash: bytes, length: int, fp: int
) -> tuple[int, bytes]:
    """``payload_checks_parts`` of a payload in one piece."""
    return payload_checks_parts([data], seg, off, khash, length, fp)


@dataclass(frozen=True, slots=True)
class Super:
    """One copy of a pool's superblock: its current manifest log."""

    seq: int
    epoch: int
    nonce: int
    log_name: str
    version: int = FORMAT_VERSION

    def encode(self) -> bytes:
        """Return the sealed 4 KiB block of this copy."""
        return seal(
            _SUPER.pack(
                SUPER_MAGIC,
                self.version,
                self.seq,
                self.epoch,
                self.nonce,
                self.log_name.encode(),
            )
        )

    @classmethod
    def decode(cls, block: Any) -> Optional["Super"]:
        """Decode one copy; None when it is torn, unwritten or foreign."""
        body = unseal(block)
        if body is None:
            return None
        f = _SUPER.unpack_from(body)
        if f[0] != SUPER_MAGIC:
            return None
        if f[1] != FORMAT_VERSION:
            raise PoolCorruptError(
                "pool of manifest_fs format %d, this is format %d: remove it or "
                "use another root" % (f[1], FORMAT_VERSION)
            )
        return cls(f[2], f[3], f[4], f[5].rstrip(b"\0").decode(), f[1])


def read_supers(fd: int) -> list[Super]:
    """Return the valid copies, newest first.

    Newer is by ``(epoch, seq)``, as readers order them: a stopped owner's late
    write of a higher ``seq`` must not win over a later start.
    """
    buf = aligned_buffer(2 * BLOCK)
    n = os.preadv(fd, [buf], 0)
    copies = [Super.decode(buf[i * BLOCK : (i + 1) * BLOCK]) for i in range(n // BLOCK)]
    valid = [c for c in copies if c is not None]
    return sorted(valid, key=lambda c: (c.epoch, c.seq), reverse=True)


def read_super(fd: int) -> Optional[Super]:
    """Return the newer valid copy, or None if neither is valid."""
    copies = read_supers(fd)
    return copies[0] if copies else None


def write_super(fd: int, sb: Super) -> None:
    """Write ``sb`` over the older copy (``seq % 2``) and sync it."""
    buf = aligned_buffer(BLOCK)
    buf[:] = sb.encode()
    pwrite_full(fd, [buf], (sb.seq % 2) * BLOCK, BLOCK)
    os.fdatasync(fd)


def encode_put(khash: bytes, e: Entry, storage_key: str) -> bytes:
    """Encode a PUT record."""
    key = storage_key.encode()
    return (
        _PUT.pack(
            REC_PUT, khash, *e.seg, e.off, e.length, e.fmt_fp, e.crc, e.digest, len(key)
        )
        + key
    )


def encode_drop(seg: SegId) -> bytes:
    """Encode a DROP record: every object of ``seg`` is gone."""
    return _DROP.pack(REC_DROP, *seg)


def encode_del(khash: bytes, e: Entry) -> bytes:
    """Encode a DEL record of entry ``e`` only (a later copy of the key stays).

    Its bytes stay until the segment drops.
    """
    return _DEL.pack(REC_DEL, khash, *e.seg, e.off)


def pack_blocks(records: list[bytes], sb: Super, first_block: int) -> bytes:
    """Pack encoded records into sealed log blocks starting at ``first_block``.

    A record never spans blocks; a batch always starts a fresh block.
    """
    room = _BODY_END - _BLK.size
    out: list[bytes] = []
    cur: list[bytes] = []
    used = 0

    def flush() -> None:
        no = first_block + len(out)
        head = _BLK.pack(LOG_MAGIC, sb.epoch, sb.nonce, no, len(cur))
        out.append(seal(head + b"".join(cur)))
        cur.clear()

    for rec in records:
        if len(rec) > room:
            raise ValueError("record too large for one block: %d" % len(rec))
        if used + len(rec) > room:
            flush()
            used = 0
        cur.append(rec)
        used += len(rec)
    if cur:
        flush()
    return b"".join(out)


def parse_block(
    block: Any, sb: Super, block_no: int, keys: bool = True
) -> Optional[list[tuple]]:
    """Decode one block of the log ``sb`` names; None at the end of the log.

    Records are ``(REC_PUT, key_hash, entry, storage_key)`` (the key is ""
    unless ``keys``), ``(REC_DROP, segment)`` and ``(REC_DEL, key_hash,
    segment, offset)``.

    Raises:
        ValueError: The block is valid but malformed or of an unknown type.
    """
    body = unseal(block)
    if body is None:
        return None
    magic, epoch, nonce, no, nrec = _BLK.unpack_from(body)
    if (magic, epoch, nonce, no) != (LOG_MAGIC, sb.epoch, sb.nonce, block_no):
        return None
    out: list[tuple] = []
    pos = _BLK.size
    try:
        for _ in range(nrec):
            kind = body[pos]
            if kind == REC_PUT:
                f = _PUT.unpack_from(body, pos)
                pos += _PUT.size
                if pos + f[10] > len(body):
                    raise ValueError("key runs past the block end")
                key = bytes(body[pos : pos + f[10]]).decode() if keys else ""
                pos += f[10]
                e = Entry(f[2:5], f[5], f[6], f[7], f[8], bytes(f[9]))
                out.append((REC_PUT, bytes(f[1]), e, key))
            elif kind == REC_DROP:
                f = _DROP.unpack_from(body, pos)
                pos += _DROP.size
                out.append((REC_DROP, f[1:4]))
            elif kind == REC_DEL:
                f = _DEL.unpack_from(body, pos)
                pos += _DEL.size
                out.append((REC_DEL, bytes(f[1]), f[2:5], f[5]))
            else:
                raise ValueError("unknown record type %d" % kind)
    except (struct.error, IndexError) as err:
        raise ValueError("malformed log block %d: %s" % (block_no, err)) from err
    return out


def read_blocks(
    fd: int, first: int, decode: Callable[[Any, int], Any]
) -> tuple[list[Any], int]:
    """Decode blocks from ``first`` until ``decode`` returns None.

    Reads 1 block first and doubles while every block is valid, so polling an
    unchanged tail costs one small read.

    Returns:
        ``(decoded, next_block)``.
    """
    out: list[Any] = []
    block_no, want = first, 1
    while True:
        buf = aligned_buffer(want * BLOCK)
        n = os.preadv(fd, [buf], block_no * BLOCK)
        for i in range(n // BLOCK):
            got = decode(buf[i * BLOCK : (i + 1) * BLOCK], block_no)
            if got is None:
                return out, block_no
            out.append(got)
            block_no += 1
        if n < want * BLOCK:
            return out, block_no
        want *= 2


def read_log(
    fd: int, sb: Super, first_block: int, keys: bool = True
) -> tuple[list[tuple], int]:
    """Records of the log ``sb`` names, from ``first_block`` to its end.

    Raises:
        ValueError: A valid block is malformed or has an unknown record type.
    """
    blocks, nxt = read_blocks(fd, first_block, lambda b, n: parse_block(b, sb, n, keys))
    return [r for blk in blocks for r in blk], nxt


def pwrite_full(fd: int, bufs: list[Any], offset: int, total: int) -> None:
    """``pwritev`` that treats a short write as EIO."""
    n = os.pwritev(fd, bufs, offset)
    if n != total:
        raise OSError(errno.EIO, "short write: %d of %d bytes" % (n, total))


def close_fds(fds: list[int]) -> None:
    """Close each fd; an error is logged and the others still close."""
    for fd in fds:
        try:
            os.close(fd)
        except OSError:
            logger.exception("manifest_fs: closing fd %d failed", fd)


def open_file(path: str, flags: int) -> int:
    """Open ``path`` with O_DIRECT; mode 0644 for new files."""
    return os.open(path, flags | O_DIRECT, 0o644)


def probe_direct(fd: int, offset: int) -> None:
    """Write and read back one aligned block; EINVAL means no O_DIRECT."""
    buf = aligned_buffer(BLOCK)
    buf[:8] = b"DFSPROBE"
    pwrite_full(fd, [buf], offset, BLOCK)
    back = aligned_buffer(BLOCK)
    if os.preadv(fd, [back], offset) != BLOCK or back[:8] != b"DFSPROBE":
        raise OSError(errno.EIO, "O_DIRECT probe read back wrong bytes")
