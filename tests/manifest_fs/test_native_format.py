# SPDX-License-Identifier: Apache-2.0
"""The engine's on-disk format 2 against ``format.py``'s frozen outputs.

``format.py`` was the reference until the swap; what it answered is frozen
in ``golden/``: encoder and hash outputs (``format2.tsv``), its answers to
the format fuzz corpus (``fuzz.json``, inputs from ``fuzzgen.py``) and its
layout fingerprints (``fingerprints.json``). These are never regenerated
from the Rust engine.
"""

# Standard
from types import SimpleNamespace
import json
import os
import sys

# Third Party
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import adapter, native

n = native.setup()

HERE = os.path.dirname(os.path.abspath(__file__))
GOLDEN_DIR = os.path.join(HERE, "golden")
GOLDEN = os.path.join(GOLDEN_DIR, "format2.tsv")
BLOCK = 4096
sys.path.insert(0, GOLDEN_DIR)
# Third Party
from inputs import layout  # noqa: E402
import fuzzgen  # noqa: E402


def pattern(n: int, salt: int) -> bytes:
    return bytes((i * 131 + salt * 7 + (i >> 9)) & 0xFF for i in range(n))


def rows():
    with open(GOLDEN) as f:
        return [line.rstrip("\n").split("\t") for line in f if line.strip()]


def _reencode(rec: tuple) -> bytes:
    """A decoded record encoded again."""
    if rec[0] == 1:
        return n.encode_put(rec[1], rec[2], rec[3])
    if rec[0] == 2:
        return n.encode_drop(rec[1])
    return n.encode_del(rec[1], (rec[2], rec[3], 0, 0, 0, bytes(16)))


def test_golden_vectors_match_format_py_and_native():
    """Encoders and hashes give format.py's frozen bytes; the block decoder
    gives back the records format.py packed."""
    seen = set()
    for row in rows():
        kind = row[0]
        seen.add(kind)
        if kind == "key_hash":
            key = bytes.fromhex(row[1]).decode()
            assert n.key_hash(key).hex() == row[2]
        elif kind == "payload":
            size, salt = int(row[1]), int(row[2])
            seg = tuple(int(x) for x in row[3].split("."))
            off, kh, fp = int(row[4]), bytes.fromhex(row[5]), int(row[6])
            data = pattern(size, salt)
            want = (int(row[7], 16), bytes.fromhex(row[8]))
            assert n.payload_checks(data, seg, off, kh, size, fp) == want
            # Any split into parts gives the same checks.
            cut = size // 3
            parts = [data[:cut], data[cut:]]
            assert n.payload_checks(parts, seg, off, kh, size, fp) == want
        elif kind == "super":
            seq, epoch, nonce = int(row[1]), int(row[2]), int(row[3])
            name = bytes.fromhex(row[4]).decode()
            block = bytes.fromhex(row[5])
            assert n.super_encode(seq, epoch, nonce, name) == block
            assert n.super_decode(block) == (seq, epoch, nonce, name, 2)
        elif kind == "put":
            kh, key, rec = bytes.fromhex(row[1]), bytes.fromhex(row[2]).decode(), row[3]
            e = ((3, 0xABCDEF, 4), 8192, 5000, 42, 0xDEADBEEF, bytes(range(16)))
            assert n.encode_put(kh, e, key).hex() == rec
        elif kind == "drop":
            assert n.encode_drop((3, 0xABCDEF, 4)).hex() == row[1]
        elif kind == "del":
            e = ((3, 0xABCDEF, 4), 8192, 5000, 42, 0xDEADBEEF, bytes(range(16)))
            assert n.encode_del(n.key_hash("a"), e).hex() == row[1]
        elif kind == "blocks":
            epoch, nonce, first = int(row[1]), int(row[2]), int(row[3])
            recs = [bytes.fromhex(r) for r in row[4].split("|")]
            data = n.pack_blocks(recs, epoch, nonce, first)
            assert data.hex() == row[5]
            got = []
            for i in range(len(data) // BLOCK):
                block = data[i * BLOCK : (i + 1) * BLOCK]
                got += [
                    _reencode(r) for r in n.parse_block(block, epoch, nonce, first + i)
                ]
            assert got == recs
        elif kind == "name":
            name = bytes.fromhex(row[1]).decode()
            assert n.is_seg_name(name) == bool(int(row[2]))
            assert n.is_log_name(name) == bool(int(row[3]))
        else:
            raise AssertionError("unknown golden kind %r" % kind)
    assert seen == {
        "key_hash",
        "payload",
        "super",
        "put",
        "drop",
        "del",
        "blocks",
        "name",
    }


# The format fuzz corpus (fuzzgen.py), with format.py's answers frozen in
# golden/fuzz.json: the same inputs (the encoders agree) must get the same
# answers (the decoders agree), chunk by chunk, and reach every outcome.

with open(os.path.join(GOLDEN_DIR, "fuzz.json")) as _f:
    FROZEN_FUZZ = json.load(_f)


class _Rust:
    """``fuzzgen``'s encoders and decoders on the engine."""

    @staticmethod
    def entry(*fields):
        return tuple(fields)

    key_hash = staticmethod(n.key_hash)
    encode_put = staticmethod(n.encode_put)
    encode_drop = staticmethod(n.encode_drop)
    encode_del = staticmethod(n.encode_del)
    pack = staticmethod(n.pack_blocks)
    super_encode = staticmethod(n.super_encode)
    parse = staticmethod(n.parse_block)
    super_decode = staticmethod(n.super_decode)
    payload_checks = staticmethod(n.payload_checks)


def _frozen(family: str) -> None:
    assert FROZEN_FUZZ["engine"].startswith("python")
    want = FROZEN_FUZZ["families"][family]
    got = fuzzgen.FAMILIES[family](_Rust)
    assert got["cases"] == want["cases"]
    for i, (g, w) in enumerate(zip(got["inputs"], want["inputs"], strict=True)):
        assert g == w, "chunk %d of %s: the inputs differ (an encoder)" % (i, family)
    for i, (g, w) in enumerate(zip(got["answers"], want["answers"], strict=True)):
        assert g == w, "chunk %d of %s: the answers differ (a decoder)" % (i, family)
    assert got["counts"] == want["counts"]


def test_the_fuzz_corpus_is_format_py_s():
    assert set(FROZEN_FUZZ["families"]) == set(fuzzgen.FAMILIES)
    assert len(FROZEN_FUZZ["commit"]) == 40


@pytest.mark.parametrize("seed", range(4))
def test_parse_block_differential_fuzz(seed):
    """Valid, mutated and resealed blocks: format.py's accept or reject
    decision and records, with every outcome reached, accepted PUTs (with
    and without keys) included."""
    _frozen("parse_block_seed%d" % seed)
    counts = FROZEN_FUZZ["families"]["parse_block_seed%d" % seed]["counts"]
    assert set(counts) == {"none", "err", "ok", "ok_put", "ok_put_nokeys"}


def test_super_decode_differential_fuzz():
    """Supers, mutated and resealed: format.py's answer, a corrupt super of
    another format version included."""
    _frozen("super_decode")
    counts = FROZEN_FUZZ["families"]["super_decode"]["counts"]
    assert counts["corrupt"] > 0 and counts["ok"] > 0


def test_pack_blocks_matches_and_rejects_like_format_py():
    _frozen("pack_blocks")
    too_big = [b"\1" * (BLOCK - 4 - 26 + 1)]
    with pytest.raises(ValueError):
        n.pack_blocks(too_big, 2, 3, 0)


def test_payload_checks_random_sizes():
    _frozen("payload_checks")


def test_the_cached_layout_fingerprint_is_format_py_s():
    """Every layout gets format.py's frozen fingerprint, cold and from a warm
    cache; layouts of equal length stay apart; a layout with unhashable
    fields is not cached and still gets the right value."""
    with open(os.path.join(GOLDEN_DIR, "fingerprints.json")) as f:
        frozen = json.load(f)
    assert frozen["engine"].startswith("python")
    descs = frozen["layouts"]
    metas = [layout(d) for d in descs]
    adapter._FP_CACHE.clear()
    for _ in range(2):  # cold, then warm
        assert [adapter.fingerprint(m) for m in metas] == [
            d["fingerprint"] for d in descs
        ]
    assert [adapter.fmt_fingerprint(m) for m in metas] == [
        d["fingerprint"] for d in descs
    ]
    # Same element count, different layouts: different fingerprints.
    equal_size = [
        d["fingerprint"]
        for d in descs
        if not d["single"]
        and d["fmt"] == 1
        and len(d["shapes"]) == 1
        and d["shapes"][0] in ([2, 16, 8], [2, 8, 16])
        and d["dtypes"][0] in ("float16", "bfloat16")
    ]
    assert len(equal_size) == len(set(equal_size)) == 4
    unhashable = SimpleNamespace(
        shape=metas[0].shape,
        dtype=metas[0].dtype,
        shapes=[[2, 16, 8]],
        dtypes=None,
        fmt=SimpleNamespace(value=1),
    )
    assert adapter.fingerprint(unhashable) == descs[0]["fingerprint"]
