# SPDX-License-Identifier: Apache-2.0
"""Inputs the frozen answers in this directory were made from.

The answers (``pools.json``, ``fuzz.json``, ``fingerprints.json``,
``format2.tsv`` and the archives in ``pools/``) were produced once by the
Python reference engine, ``lmcache_l2_plugins`` at the commit and wheel
recorded in ``reference.json``, and are never regenerated from the Rust
engine. The tests rebuild the same inputs from here and ``fuzzgen.py``. The
``producer`` and ``commit`` fields in the JSON files name the scripts and
the pre-squash commits of this change that produced them; neither is part
of this tree. At those commits ``pool.py``, ``peers.py`` and ``format.py``
were identical to 9cd404b's: git blobs 5983674a (pool.py), 75205a3b
(peers.py) and 74155f91 (format.py). When format.py came to refuse names
and entries no writer produces (non-canonical file names, a super naming
another start's log, a PUT of impossible geometry or with a key that does
not hash to its key hash), ``fuzz.json`` and the ``name`` rows of
``format2.tsv`` were made again with that format.py (the commit
``fuzz.json`` names). ``fuzzgen.py`` then also generates PUTs and supers an
owner writes, so the corpus still reaches the decoders' accept paths: its
inputs changed with it.
"""

# Standard
from types import SimpleNamespace
import random

# Third Party
import torch

READER = "zz-golden-reader"  # the pool id the frozen peer readings used


def golden_payload(i: int, n: int) -> bytes:
    """Key ``i``'s ``n`` bytes in the golden pools: compressible, so the
    archives stay small."""
    unit = random.Random(i).randbytes(509)
    return (unit * (n // 509 + 1))[:n]


def layout(desc: dict) -> SimpleNamespace:
    """A MemoryObj metadata stand-in from a frozen layout description."""
    shapes = [torch.Size(s) for s in desc["shapes"]]
    dtypes = [getattr(torch, d) for d in desc["dtypes"]]
    f = SimpleNamespace(value=desc["fmt"])
    if desc["single"]:
        return SimpleNamespace(
            shape=shapes[0], dtype=dtypes[0], shapes=None, dtypes=None, fmt=f
        )
    return SimpleNamespace(
        shape=shapes[0], dtype=dtypes[0], shapes=shapes, dtypes=dtypes, fmt=f
    )
