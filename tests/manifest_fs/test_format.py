# SPDX-License-Identifier: Apache-2.0
"""On-disk encoding and checksums."""

# Standard
from dataclasses import replace
from types import SimpleNamespace
import os
import struct
import zlib

# Third Party
import pytest
import torch

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs.format import BLOCK, Entry

SEG = (3, 0xABCDEF0123456789, 9)
ENTRY = Entry(
    seg=SEG,
    off=8 * BLOCK,
    length=12345,
    fmt_fp=0xABCDEF,
    crc=0x1234,
    digest=b"\x5a" * 16,
)
KH = fmt.key_hash("m@0@0@00")
SB = fmt.Super(seq=5, epoch=3, nonce=77, log_name="log.3.000000000000004d.1")


def test_crc_matches_zlib_including_seeds():
    data = bytes(range(256)) * 300
    for seed in (0, 1, 0xDEADBEEF):
        assert fmt.crc32(data, seed) == zlib.crc32(data, seed)
    assert fmt.crc32(data[100:], fmt.crc32(data[:100])) == zlib.crc32(data)


def test_payload_checks_bind_bytes_to_what_and_where_they_are():
    """The same bytes stored anywhere else, under another key, at another
    length or format never match on either check."""
    data = b"x" * 5000
    base = (SEG, BLOCK, KH, 5000, 7)
    variants = [
        base,
        ((3, SEG[1], 10), BLOCK, KH, 5000, 7),
        ((4, SEG[1], 9), BLOCK, KH, 5000, 7),
        ((3, SEG[1] ^ 1, 9), BLOCK, KH, 5000, 7),
        (SEG, 2 * BLOCK, KH, 5000, 7),
        (SEG, BLOCK, fmt.key_hash("other"), 5000, 7),
        (SEG, BLOCK, KH, 5001, 7),
        (SEG, BLOCK, KH, 5000, 8),
    ]
    checks = [fmt.payload_checks(data, *v) for v in variants]
    assert len({c for c, _ in checks}) == len(variants)
    assert len({x for _, x in checks}) == len(variants)


def test_payload_checks_of_parts_equal_the_whole():
    data = os.urandom(3 * BLOCK + 123)
    whole = fmt.payload_checks(data, SEG, BLOCK, KH, len(data), 7)
    parts = [data[:BLOCK], data[BLOCK : 3 * BLOCK], data[3 * BLOCK :]]
    assert fmt.payload_checks_parts(parts, SEG, BLOCK, KH, len(data), 7) == whole


def test_zero_and_shifted_payloads_do_not_validate():
    """Holes (zeros) and the bytes of a neighbouring object never match."""
    data = os.urandom(2 * BLOCK)
    want = fmt.payload_checks(data, SEG, BLOCK, KH, len(data), 7)
    assert fmt.payload_checks(bytes(len(data)), SEG, BLOCK, KH, len(data), 7) != want
    other = fmt.payload_checks(data, SEG, 3 * BLOCK, KH, len(data), 7)
    assert other[0] != want[0] and other[1] != want[1]


def test_entry_alloc_is_the_padded_payload():
    assert replace(ENTRY, length=1).alloc == BLOCK
    assert replace(ENTRY, length=BLOCK).alloc == BLOCK
    assert replace(ENTRY, length=BLOCK + 1).alloc == 2 * BLOCK
    assert replace(ENTRY, length=4 << 20).alloc == 4 << 20  # unit-sized stays aligned


def test_a_super_of_another_format_is_refused_not_ignored():
    """Same magic, other version: refused (an ignored super would make the
    pool look empty, and a start would remove its files)."""
    for version in (1, fmt.FORMAT_VERSION + 1):
        body = fmt._SUPER.pack(
            fmt.SUPER_MAGIC, version, 5, 3, 77, b"log.3.000000000000004d.1"
        )
        with pytest.raises(fmt.PoolCorruptError):
            fmt.Super.decode(fmt.seal(body))
    assert fmt.Super.decode(SB.encode()) == SB


def _parse_all(data, sb, first):
    out = []
    for i in range(len(data) // BLOCK):
        got = fmt.parse_block(data[i * BLOCK : (i + 1) * BLOCK], sb, first + i)
        assert got is not None
        out += got
    return out


def test_log_blocks_roundtrip_and_stop_at_first_invalid_block():
    recs = [fmt.encode_put(KH, ENTRY, "m@0@0@%02x" % i) for i in range(200)]
    recs += [fmt.encode_drop(SEG), fmt.encode_del(KH, ENTRY)]
    data = fmt.pack_blocks(recs, SB, first_block=10)
    assert len(data) > BLOCK and len(data) % BLOCK == 0
    parsed = _parse_all(data, SB, 10)
    assert len(parsed) == 202
    assert parsed[0] == (fmt.REC_PUT, KH, ENTRY, "m@0@0@00")
    del_rec = (fmt.REC_DEL, KH, SEG, ENTRY.off)  # names the entry it deletes
    assert parsed[-2:] == [(fmt.REC_DROP, SEG), del_rec]
    first = data[:BLOCK]
    assert fmt.parse_block(first, SB, 10, keys=False)[0] == (fmt.REC_PUT, KH, ENTRY, "")
    # Wrong position, epoch or nonce, torn and zero blocks are all "end of log".
    assert fmt.parse_block(first, SB, 11) is None
    assert fmt.parse_block(first, replace(SB, epoch=4), 10) is None
    assert fmt.parse_block(first, replace(SB, nonce=78), 10) is None
    assert fmt.parse_block(bytes(BLOCK), SB, 10) is None
    assert fmt.parse_block(b"\xff" * BLOCK, SB, 10) is None
    torn = bytearray(first)
    torn[2000] ^= 0xFF
    assert fmt.parse_block(torn, SB, 10) is None


def test_read_log_stops_at_the_first_invalid_block(tmp_path):
    """A zero-filled (ftruncated) tail ends the log, also past many blocks."""
    recs = [fmt.encode_put(KH, ENTRY, "k%d" % i) for i in range(300)]
    data = fmt.pack_blocks(recs, SB, 0)
    path = str(tmp_path / "log")
    with open(path, "wb") as f:
        f.write(data + bytes(8 * BLOCK))
    fd = os.open(path, os.O_RDONLY)
    try:
        got, nxt = fmt.read_log(fd, SB, 0)
        assert len(got) == 300 and nxt == len(data) // BLOCK
        assert fmt.read_log(fd, SB, nxt) == ([], nxt)
    finally:
        os.close(fd)


def test_unknown_record_type_fails_closed():
    data = fmt.pack_blocks([b"\x09" + bytes(20)], SB, first_block=0)
    with pytest.raises(ValueError):
        fmt.parse_block(data, SB, 0)


@pytest.mark.parametrize("keys", [True, False])
def test_a_last_put_whose_key_runs_past_the_block_fails_closed(keys):
    """Also as the block's only record, and when the reader skips keys."""
    put = fmt.encode_put(KH, ENTRY, "k")
    bad = put[:-3] + struct.pack("<H", 5000) + b"k"
    data = fmt.pack_blocks([bad], SB, 0)
    with pytest.raises(ValueError, match="past the block end"):
        fmt.parse_block(data, SB, 0, keys=keys)


def test_record_overrunning_its_block_fails_closed():
    """A valid block whose PUT claims a key longer than the block is malformed."""
    put = fmt.encode_put(KH, ENTRY, "k")
    bad = put[:-3] + struct.pack("<H", 5000) + b"k"  # key length, then the key
    data = fmt.pack_blocks([bad, fmt.encode_del(KH, ENTRY)], SB, 0)
    with pytest.raises(ValueError):
        fmt.parse_block(data, SB, 0)


def test_longest_key_fits_one_block_and_longer_records_are_refused():
    put = fmt.encode_put(KH, ENTRY, "k" * fmt.MAX_KEY_BYTES)
    data = fmt.pack_blocks([put, put], SB, 0)
    assert len(data) == 2 * BLOCK  # a record never spans blocks
    assert _parse_all(data, SB, 0)[1][3] == "k" * fmt.MAX_KEY_BYTES
    with pytest.raises(ValueError):
        fmt.pack_blocks(
            [fmt.encode_put(KH, ENTRY, "k" * (fmt.MAX_KEY_BYTES + 1))], SB, 0
        )


def test_super_newest_valid_copy_wins(tmp_path):
    path = str(tmp_path / "super")
    fd = os.open(path, os.O_RDWR | os.O_CREAT)
    try:
        assert fmt.read_super(fd) is None
        older = replace(SB, seq=10)
        fmt.write_super(fd, older)
        newer = replace(SB, seq=11, log_name="log.3.000000000000004d.2")
        fmt.write_super(fd, newer)
        assert fmt.read_super(fd) == newer
        # Tear the newer copy: the older one, still complete, is used.
        os.pwrite(fd, b"\xff" * 64, (newer.seq % 2) * BLOCK + 100)
        assert fmt.read_super(fd) == older
        os.pwrite(fd, b"\xff" * 64, (older.seq % 2) * BLOCK + 100)
        assert fmt.read_super(fd) is None
        # A higher epoch wins over a higher seq: a stopped owner's late write
        # of an older start must not hide a later start.
        later = replace(SB, epoch=4, seq=2)
        fmt.write_super(fd, later)
        fmt.write_super(fd, replace(SB, epoch=3, seq=9))
        assert fmt.read_super(fd) == later
    finally:
        os.close(fd)


def _meta(shapes, dtypes, fmt_value=1):
    return SimpleNamespace(
        shape=shapes[0],
        dtype=dtypes[0],
        shapes=shapes,
        dtypes=dtypes,
        fmt=SimpleNamespace(value=fmt_value),
    )


def test_fmt_fingerprint_separates_layouts_of_equal_length():
    a = _meta([torch.Size([2, 16, 8])], [torch.float16])
    b = _meta([torch.Size([2, 8, 16])], [torch.float16])
    c = _meta([torch.Size([2, 16, 8])], [torch.bfloat16])
    d = _meta([torch.Size([2, 16, 8])], [torch.float16], fmt_value=2)
    fps = {fmt.fmt_fingerprint(m) for m in (a, b, c, d)}
    assert len(fps) == 4
    assert fmt.fmt_fingerprint(a) == fmt.fmt_fingerprint(
        _meta([torch.Size([2, 16, 8])], [torch.float16])
    )


def test_file_names_roundtrip_through_their_patterns():
    seg = fmt.seg_name(SEG)
    m = fmt.SEG_NAME.fullmatch(seg)
    assert m and (int(m[1]), int(m[2], 16), int(m[3])) == SEG
    log = fmt.log_name(3, 77, 2)
    m = fmt.LOG_NAME.fullmatch(log)
    assert m and (int(m[1]), int(m[2], 16), int(m[3])) == (3, 77, 2)
    for bad in ("log.12", "log.1.zz.2", log + ".tmp", "super", seg):
        assert not fmt.LOG_NAME.fullmatch(bad), bad
    assert not fmt.SEG_NAME.fullmatch(log)
