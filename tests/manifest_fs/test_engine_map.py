# SPDX-License-Identifier: Apache-2.0
"""The frozen test map (``test_map.json``) still holds: every kept test and
every port it names exists, and ``native-port.md`` shows it. A deleted kept
test, or a port renamed away, fails here (R6: tests are the contract)."""

# Standard
import ast
import os
import re

# Third Party
import engines
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.join(HERE, "..", "..")
RUST_SRC = os.path.join(REPO, "rust", "manifest_fs_native", "src")
DOC = os.path.join(REPO, "docs", "design", "manifest_fs", "native-port.md")
# verify_package runs a copy of this directory against the installed wheel:
# the checkout's Rust sources and design doc are checked only from it.
in_checkout = pytest.mark.skipif(
    not (os.path.isdir(RUST_SRC) and os.path.exists(DOC)),
    reason="needs the repository checkout (Rust sources, design doc)",
)


def _tests(module: str) -> list:
    path = os.path.join(HERE, module + ".py")
    if not os.path.exists(path):
        return []
    with open(path) as f:
        tree = ast.parse(f.read())
    return [
        n.name
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name.startswith("test_")
    ]


def _exists(ref: str) -> bool:
    """Whether a coverage reference names an existing test."""
    ref = ref.strip().split(": ")[-1] if not ref.startswith("rust: ") else ref
    if ref.startswith("rust: "):
        src, fn = ref[len("rust: ") :].split("::")
        with open(os.path.join(RUST_SRC, src)) as f:
            return "fn %s()" % fn in f.read()
    if ref.startswith("rust "):  # "rust <module>::tests::<fn>"
        mod, _, fn = ref[len("rust ") :].split("::")
        with open(os.path.join(RUST_SRC, mod + ".rs")) as f:
            return "fn %s()" % fn in f.read()
    if ref.startswith("test_"):
        module, test = ref.split()[0].split("::")
        return test in _tests(module)
    return True  # prose


def test_the_map_has_all_196_original_tests():
    rows = engines.frozen_test_map()
    assert len(rows) == 196
    kinds = {}
    for r in rows:
        kinds[r["kind"]] = kinds.get(r["kind"], 0) + 1
    assert kinds == {"kept": 101, "ported": 94, "retired": 1}


def test_every_kept_test_still_runs_unchanged_by_name():
    for r in engines.frozen_test_map():
        if r["kind"] == "kept":
            assert r["test"] in _tests(r["module"]), "%s::%s" % (r["module"], r["test"])


def _port_refs() -> list:
    out = []
    for r in engines.frozen_test_map():
        if r["kind"] != "ported":
            continue
        refs = [x for x in re.split(r"[;,]", r["coverage"]) if x.strip()]
        assert refs, r
        out += [(r, ref) for ref in refs]
    return out


def _is_rust(ref: str) -> bool:
    return ref.strip().split(": ")[-1].startswith("rust ") or ref.startswith("rust: ")


def test_every_port_names_tests_that_exist():
    for r, ref in _port_refs():
        if not _is_rust(ref):
            assert _exists(ref), (r["module"], r["test"], ref)


@in_checkout
def test_every_rust_port_names_tests_that_exist():
    for r, ref in _port_refs():
        if _is_rust(ref):
            assert _exists(ref), (r["module"], r["test"], ref)


# Patches a kept test may make: the engine's knobs (engines.py) reach Rust.
_KNOBS = (
    "LOG_MIN_BLOCKS|BACKGROUND_ROTATE_KEYS|fault_hook|CLOSE_LOG_WAIT_S|"
    "ROTATE_RETRY_S|LIVE_CHUNK|DISCOVER_TICKS|MAX_PEERS|PEERS_PER_TICK|_owned"
)
_INVISIBLE = re.compile(
    r"setattr\(\s*(fmt|diskfmt|os|fcntl|threading|time)\s*,"
    r"|setattr\(\s*(pool_mod|peers_mod)\s*,\s*\"(?!(%s)\")"
    % _KNOBS
    + r"|^\s*(fmt|os|fcntl)\.\w+\s*="
    r"|\b(pool_mod|peers_mod)\.(?!(%s)\b)\w+\s*=(?!=)" % _KNOBS,
    re.M,
)


def test_no_kept_test_patches_what_the_engine_cannot_see():
    """A kept test, or a helper it calls, that patches a Python module (os,
    fcntl, the test format helpers) runs, but the Rust engine never makes
    those calls, so the test no longer tests what its name says. Such a
    test is ported to the I/O hook instead (found at the swap: 13 were
    mapped as kept)."""
    rows = engines.frozen_test_map()
    mods = {r["module"] for r in rows if r["kind"] == "kept"} | {"manifest_fs_helpers"}
    funcs, src, imported = {}, {}, {}
    for m in mods:
        with open(os.path.join(HERE, m + ".py")) as f:
            src[m] = f.read()
        for n in ast.parse(src[m]).body:
            if isinstance(n, ast.FunctionDef):
                funcs[(m, n.name)] = n
            elif isinstance(n, ast.ImportFrom) and n.module in mods:
                for a in n.names:
                    imported[(m, a.name)] = n.module

    def callees(m: str, node: ast.FunctionDef) -> set:
        out = set()
        for n in ast.walk(node):
            if isinstance(n, ast.Name):
                if (m, n.id) in funcs:
                    out.add((m, n.id))
                elif (imported.get((m, n.id)), n.id) in funcs:
                    out.add((imported[(m, n.id)], n.id))
        return out

    bad = []
    for r in rows:
        if r["kind"] != "kept":
            continue
        seen, todo = set(), [(r["module"], r["test"])]
        while todo:
            k = todo.pop()
            if k in seen:
                continue
            seen.add(k)
            node = funcs[k]
            body = "\n".join(src[k[0]].splitlines()[node.lineno - 1 : node.end_lineno])
            bad += [(r["test"], k[1], x.group(0)) for x in _INVISIBLE.finditer(body)]
            todo += list(callees(k[0], node))
    assert bad == []


@in_checkout
def test_the_design_doc_shows_this_map():
    with open(DOC) as f:
        text = f.read()
    begin, end = "<!-- test-map:begin -->\n", "<!-- test-map:end -->"
    shown = text[text.index(begin) + len(begin) : text.index(end)]
    assert shown == engines.render_test_map(engines.frozen_test_map())
