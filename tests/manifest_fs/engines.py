# SPDX-License-Identifier: Apache-2.0
"""The engine's test knobs, its threads, and the frozen test map.

``pool_mod`` and ``peers_mod`` stand where the tests once imported the
Python engine's ``pool`` and ``peers`` modules: setting one of their test
constants or ``fault_hook`` (directly, in a crash child, or with
``monkeypatch``) sets the Rust engine's; ``pool_mod._owned`` is the
in-process ownership guard (``native._owned``).

``test_map.json`` is the suite as it was before the swap: each test
function of the Python engine's test modules, ``kept`` (it still runs here,
unchanged), ``ported`` (the named test carries its assertions to the Rust
engine) or ``retired``. ``test_engine_map.py`` checks that every kept test
and every port still exists, and that ``native-port.md`` shows this map.
"""

# Standard
from typing import Any
import json
import os

# First Party
from lmcache_l2_plugins.manifest_fs import native

HERE = os.path.dirname(os.path.abspath(__file__))

_POOL_KNOBS = (
    "LOG_MIN_BLOCKS",
    "CLOSE_LOG_WAIT_S",
    "ROTATE_RETRY_S",
    "BACKGROUND_ROTATE_KEYS",
    "LIVE_CHUNK",
    "READ_MAX_BLOCKS",
)
_PEERS_KNOBS = ("PEERS_PER_TICK", "MAX_PEERS", "DISCOVER_TICKS")


def _knob(name: str) -> property:
    def get(self) -> Any:
        return native.module().testing_get_constant(name)

    def put(self, value: Any) -> None:
        native.module().testing_set_constant(name, value)

    return property(get, put)


def _set_fault_hook(self, hook: Any) -> None:
    native.module().testing_set_fault_hook(hook)
    _hook[0] = hook


def _set_owned(self, owned: set) -> None:
    native._owned = owned


_hook: list = [None]  # one fault hook for the process, as in the engine


def _knobs(names: tuple) -> Any:
    """Module-like access to the engine's test constants. Each is a property
    (a data descriptor), so ``monkeypatch`` restores it through the engine."""
    attrs: dict = {name: _knob(name) for name in names}
    attrs["fault_hook"] = property(lambda self: _hook[0], _set_fault_hook)
    attrs["_owned"] = property(lambda self: native._owned, _set_owned)
    attrs["__slots__"] = ()  # anything else is not a knob: refused
    return type("EngineKnobs", (), attrs)()


native.setup()
pool_mod = _knobs(_POOL_KNOBS)
peers_mod = _knobs(_PEERS_KNOBS)


class NativeThread:
    """An engine thread as the tests see Python threads."""

    def __init__(self, ident: int, name: str) -> None:
        self.ident, self.name = ident, name

    def is_alive(self) -> bool:
        return any(i == self.ident for i, _ in native.module().testing_live_threads())

    def __eq__(self, other: object) -> bool:
        return isinstance(other, NativeThread) and other.ident == self.ident

    def __hash__(self) -> int:
        return hash(self.ident)

    def __repr__(self) -> str:
        return "<NativeThread %s %d>" % (self.name, self.ident)


def native_threads(pred) -> list:
    """The live engine threads whose name ``pred`` accepts."""
    return [
        NativeThread(i, n) for i, n in native.module().testing_live_threads() if pred(n)
    ]


def frozen_test_map() -> list:
    """The rows of ``test_map.json``."""
    with open(os.path.join(HERE, "test_map.json")) as f:
        return json.load(f)["rows"]


def render_test_map(rows: list) -> str:
    """The test map as the markdown table in ``native-port.md``."""
    counts: dict = {}
    for r in rows:
        counts[r["kind"]] = counts.get(r["kind"], 0) + 1
    out = [
        "%d test functions: %s."
        % (len(rows), ", ".join("%d %s" % (counts[k], k) for k in sorted(counts))),
        "",
        "| module | test | kind | Rust engine coverage |",
        "|---|---|---|---|",
    ]
    for r in rows:
        cover = {"kept": "same test"}.get(r["kind"], r["coverage"])
        out.append(
            "| %s | `%s` | %s | %s |" % (r["module"], r["test"], r["kind"], cover)
        )
    return "\n".join(out) + "\n"
