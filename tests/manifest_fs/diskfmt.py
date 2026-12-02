# SPDX-License-Identifier: Apache-2.0
"""On-disk format 2 for the tests: craft and inspect pool files.

The tests write foreign supers, torn blocks and stray records, and read logs
back to check what the engine wrote. Until the swap they did that with
``format.py``; this module gives them the same names on top of the Rust
engine's encoders and decoders, which ``test_native_format.py`` holds to
``format.py``'s frozen outputs (``golden/``). It is test support, not an
engine: nothing in the plugin imports it.
"""

# Standard
from dataclasses import dataclass
from typing import Any, Callable, Optional
import errno
import mmap
import os
import re
import struct

# First Party
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.errors import (  # noqa: F401 (test names)
    MountRefusedError,
    PoolBusyError,
    PoolCorruptError,
)
from lmcache_l2_plugins.manifest_fs.native import Entry  # noqa: F401

_n = native.setup()

BLOCK = 4096
FORMAT_VERSION = _n.FORMAT_VERSION
MAX_KEY_BYTES = _n.MAX_KEY_BYTES
O_DIRECT = os.O_DIRECT
SUPER_MAGIC = b"DFSPSUP3"
_SUPER = struct.Struct("<8sIQIQ64s")  # magic, version, seq, epoch, nonce, log name
REC_PUT, REC_DROP, REC_DEL = 1, 2, 3
SEG_NAME = re.compile(r"seg\.(\d+)\.([0-9a-f]{16})\.(\d+)")
LOG_NAME = re.compile(r"log\.(\d+)\.([0-9a-f]{16})\.(\d+)")

key_hash = _n.key_hash
seal = _n.seal
crc32 = _n.crc32


def round_up(n: int, unit: int) -> int:
    return -(-n // unit) * unit


def aligned_buffer(size: int) -> mmap.mmap:
    """A zeroed, page-aligned buffer of ``size`` bytes, for O_DIRECT."""
    return mmap.mmap(-1, max(size, BLOCK), flags=mmap.MAP_PRIVATE)


def seg_name(seg: tuple) -> str:
    return "seg.%d.%016x.%d" % tuple(seg)


def log_name(epoch: int, nonce: int, n: int) -> str:
    return "log.%d.%016x.%d" % (epoch, nonce, n)


def payload_checks(data: Any, seg, off, khash, length, fp) -> tuple:
    return _n.payload_checks(data, tuple(seg), off, khash, length, fp)


@dataclass(frozen=True)
class Super:
    """One copy of a pool's superblock."""

    seq: int
    epoch: int
    nonce: int
    log_name: str
    version: int = 2

    def encode(self) -> bytes:
        if self.version == FORMAT_VERSION:
            return _n.super_encode(self.seq, self.epoch, self.nonce, self.log_name)
        body = _SUPER.pack(
            SUPER_MAGIC,
            self.version,
            self.seq,
            self.epoch,
            self.nonce,
            self.log_name.encode(),
        )
        return seal(body)

    @classmethod
    def decode(cls, block: Any) -> Optional["Super"]:
        got = _n.super_decode(bytes(block))
        return None if got is None else cls(*got)


def read_supers(fd: int) -> list:
    """The valid copies, newest first by ``(epoch, seq)``."""
    buf = aligned_buffer(2 * BLOCK)
    n = os.preadv(fd, [buf], 0)
    copies = [Super.decode(buf[i * BLOCK : (i + 1) * BLOCK]) for i in range(n // BLOCK)]
    valid = [c for c in copies if c is not None]
    return sorted(valid, key=lambda c: (c.epoch, c.seq), reverse=True)


def read_super(fd: int) -> Optional[Super]:
    copies = read_supers(fd)
    return copies[0] if copies else None


def pwrite_full(fd: int, bufs: list, offset: int, total: int) -> None:
    """``pwritev`` that treats a short write as EIO."""
    n = os.pwritev(fd, bufs, offset)
    if n != total:
        raise OSError(errno.EIO, "short write: %d of %d bytes" % (n, total))


def write_super(fd: int, sb: Super) -> None:
    """Write ``sb`` over the older copy (``seq % 2``) and sync it."""
    buf = aligned_buffer(BLOCK)
    buf[:] = sb.encode()
    pwrite_full(fd, [buf], (sb.seq % 2) * BLOCK, BLOCK)
    os.fdatasync(fd)


def open_file(path: str, flags: int) -> int:
    """Open ``path`` with O_DIRECT; mode 0644 for new files."""
    return os.open(path, flags | O_DIRECT, 0o644)


def _entry_args(e: Any) -> tuple:
    return native.from_entry(e) if isinstance(e, Entry) else tuple(e)


def encode_put(khash: bytes, e: Any, storage_key: str) -> bytes:
    return _n.encode_put(khash, _entry_args(e), storage_key)


def encode_drop(seg: tuple) -> bytes:
    return _n.encode_drop(tuple(seg))


def encode_del(khash: bytes, e: Any) -> bytes:
    return _n.encode_del(khash, _entry_args(e))


def pack_blocks(records: list, sb: Super, first_block: int) -> bytes:
    return _n.pack_blocks(records, sb.epoch, sb.nonce, first_block)


def _record(rec: tuple) -> tuple:
    if rec[0] == REC_PUT:
        return (REC_PUT, rec[1], native.to_entry(rec[2]), rec[3])
    if rec[0] == REC_DROP:
        return (REC_DROP, tuple(rec[1]))
    return (REC_DEL, rec[1], tuple(rec[2]), rec[3])


def parse_block(block: Any, sb: Super, block_no: int, keys: bool = True):
    got = _n.parse_block(bytes(block), sb.epoch, sb.nonce, block_no, keys)
    return None if got is None else [_record(r) for r in got]


def read_blocks(fd: int, first: int, decode: Callable[[Any, int], Any]) -> tuple:
    """Decode blocks from ``first`` until ``decode`` returns None."""
    out: list = []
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


def read_log(fd: int, sb: Super, first_block: int, keys: bool = True) -> tuple:
    """Records of the log ``sb`` names, from ``first_block`` to its end."""
    blocks, nxt = read_blocks(fd, first_block, lambda b, n: parse_block(b, sb, n, keys))
    return [r for blk in blocks for r in blk], nxt
