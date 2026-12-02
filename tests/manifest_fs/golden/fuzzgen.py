# SPDX-License-Identifier: Apache-2.0
"""The format fuzz corpus, generated the same way for any encoder.

It was run once on the Python reference's ``format.py``
(``reference.json``), and digests of every input and of its answers were
frozen in ``golden/fuzz.json``.
``test_native_format.py`` runs it on the Rust engine: the same inputs (the
encoders agree) must get the same answers (the decoders agree). A mismatch is
narrowed to a chunk of ``CHUNK`` cases.

An ``Encoders`` value supplies ``entry(seg, off, length, fp, crc, digest)``,
``encode_put``, ``encode_drop``, ``encode_del``, ``pack(recs, epoch, nonce,
first)``, ``super_encode(seq, epoch, nonce, name)`` and the decoders
``parse(block, epoch, nonce, no, keys)`` (records as
``(1, khash, (seg, off, length, fp, crc, digest), key)``, ``(2, seg)``,
``(3, khash, seg, off)``, or None; raises ValueError),
``super_decode(block)`` (``(seq, epoch, nonce, name, version)`` or None;
raises ValueError, or RuntimeError for a corrupt super) and
``payload_checks(data, seg, off, khash, n, fp)``.
"""

# Standard
from typing import Any, Callable, Iterator
import hashlib
import json
import random
import struct
import zlib

BLOCK = 4096
CHUNK = 500


def canon(x: Any) -> Any:
    """A JSON form of an answer: bytes as hex, every sequence a list."""
    if isinstance(x, (bytes, bytearray, memoryview)):
        return bytes(x).hex()
    if isinstance(x, (list, tuple)):
        return [canon(v) for v in x]
    return x


class Digests:
    """Running SHA-256 of inputs and answers, cut every ``CHUNK`` cases."""

    def __init__(self) -> None:
        self.inputs: list[str] = []
        self.answers: list[str] = []
        self.counts: dict[str, int] = {}
        self._i = hashlib.sha256()
        self._a = hashlib.sha256()
        self._n = 0

    def add(self, data: bytes, answer: Any) -> None:
        self._i.update(len(data).to_bytes(4, "little") + data)
        self._a.update(json.dumps(canon(answer)).encode() + b"\n")
        self._n += 1
        if self._n % CHUNK == 0:
            self.cut()

    def count(self, outcome: str) -> None:
        self.counts[outcome] = self.counts.get(outcome, 0) + 1

    def cut(self) -> None:
        self.inputs.append(self._i.hexdigest())
        self.answers.append(self._a.hexdigest())
        self._i, self._a = hashlib.sha256(), hashlib.sha256()

    def done(self) -> dict:
        if self._n % CHUNK:
            self.cut()
        return {
            "cases": self._n,
            "inputs": self.inputs,
            "answers": self.answers,
            "counts": self.counts,
        }


def _reseal(body: bytearray) -> bytes:
    body = bytes(body[: BLOCK - 4]).ljust(BLOCK - 4, b"\0")
    return body + struct.pack("<I", zlib.crc32(body) & 0xFFFFFFFF)


def random_records(enc: Any, rng: random.Random) -> list[bytes]:
    recs = []
    for _ in range(rng.randrange(0, 60)):
        kind = rng.random()
        e = enc.entry(
            (rng.getrandbits(32), rng.getrandbits(64), rng.getrandbits(32)),
            rng.getrandbits(64),
            rng.getrandbits(64),
            rng.getrandbits(64),
            rng.getrandbits(32),
            rng.randbytes(16),
        )
        if kind < 0.6:
            key = "".join(rng.choice("ab@0é모") for _ in range(rng.randrange(0, 80)))
            recs.append(enc.encode_put(rng.randbytes(16), e, key))
        elif kind < 0.8:
            recs.append(enc.encode_drop(e[0] if isinstance(e, tuple) else e.seg))
        else:
            recs.append(enc.encode_del(rng.randbytes(16), e))
    return recs


def _parse_outcome(enc: Any, block: bytes, no: int, keys: bool) -> tuple:
    try:
        got = enc.parse(block, 7, 0x1234, no, keys)
    except ValueError:
        return ("err",)
    return ("none",) if got is None else ("ok", got)


def parse_blocks(enc: Any, seed: int, n: int = 5000) -> dict:
    """Valid, mutated and resealed blocks through the block decoder."""
    rng = random.Random(seed)
    d = Digests()
    for i in range(n):
        recs = random_records(enc, rng)
        data = enc.pack(recs if recs else [b"\2" * 17], 7, 0x1234, 0)
        block = bytearray(data[:BLOCK])
        mode = i % 5
        if mode == 1:  # flip bytes, keep the bad CRC
            for _ in range(rng.randrange(1, 8)):
                block[rng.randrange(BLOCK)] ^= 1 << rng.randrange(8)
        elif mode in (2, 3):  # mutate the body, then reseal: reach the parser
            for _ in range(rng.randrange(1, 16)):
                p = rng.randrange(26, BLOCK - 4) if mode == 2 else rng.randrange(24, 40)
                block[p] = rng.getrandbits(8)
            if rng.random() < 0.3:  # a record count past the records
                struct.pack_into("<H", block, 24, rng.getrandbits(16))
            block = bytearray(_reseal(block))
        elif mode == 4:  # random body, valid header, resealed
            body = bytearray(rng.randbytes(BLOCK))
            body[:26] = struct.pack(
                "<4sIQQH", b"DFSL", 7, 0x1234, 0, rng.randrange(0, 200)
            )
            block = bytearray(_reseal(body))
        no = 0 if rng.random() < 0.95 else 1
        answers = [
            _parse_outcome(enc, bytes(block), no, keys) for keys in (True, False)
        ]
        d.add(bytes(block) + bytes([no]), answers)
        d.count(answers[0][0])
    return d.done()


def super_blocks(enc: Any, n: int = 20000) -> dict:
    """Valid, mutated and resealed supers through the super decoder."""
    rng = random.Random(9)
    d = Digests()
    for i in range(n):
        block = bytearray(
            enc.super_encode(
                rng.getrandbits(64),
                rng.getrandbits(32),
                rng.getrandbits(63),
                "log.%d" % i,
            )
        )
        if i % 3:
            for _ in range(rng.randrange(1, 6)):
                block[rng.randrange(0, 96)] = rng.getrandbits(8)
            if i % 3 == 2:
                block = bytearray(_reseal(block))
        try:
            answer: Any = enc.super_decode(bytes(block))
        except ValueError:
            answer = "value"
        except RuntimeError:  # PoolCorruptError
            answer = "corrupt"
        d.add(bytes(block), answer)
        d.count(
            answer if isinstance(answer, str) else "none" if answer is None else "ok"
        )
    return d.done()


def packed(enc: Any, n: int = 300) -> dict:
    """Random record lists through the block encoder."""
    rng = random.Random(3)
    d = Digests()
    for _ in range(n):
        recs = random_records(enc, rng)
        d.add(b"".join(recs), enc.pack(recs, 2, 3, 5))
    return d.done()


def checks(enc: Any, n: int = 200) -> dict:
    """Random payloads and identities through the payload checks."""
    rng = random.Random(5)
    d = Digests()
    for _ in range(n):
        size = rng.choice(
            [1, 17, 4095, 4096, 4097, 16383, 16384, 16385, rng.randrange(1, 300_000)]
        )
        data = rng.randbytes(size)
        seg = (rng.getrandbits(32), rng.getrandbits(64), rng.getrandbits(32))
        args = (seg, rng.getrandbits(64), rng.randbytes(16), size, rng.getrandbits(64))
        d.add(data + repr(args).encode(), enc.payload_checks(data, *args))
    return d.done()


FAMILIES: dict[str, Callable[[Any], dict]] = {
    **{
        "parse_block_seed%d" % s: (lambda enc, s=s: parse_blocks(enc, s))
        for s in range(4)
    },
    "super_decode": super_blocks,
    "pack_blocks": packed,
    "payload_checks": checks,
}


def run(enc: Any) -> Iterator[tuple[str, dict]]:
    for name, fn in FAMILIES.items():
        yield name, fn(enc)
