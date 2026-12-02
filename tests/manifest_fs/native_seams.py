# SPDX-License-Identifier: Apache-2.0
"""The native engine's I/O seam as a fault plan, for the native ports of the
tests that patched the Python engine's ``format``/``os`` functions.

The native engine calls its hook before each hooked operation with
``(op, path, offset, length)``; ``op`` is one of ``open``, ``close``,
``pwrite``, ``pread``, ``fdatasync``, ``fsync``, ``ftruncate``, ``stat``,
``unlink``, ``listdir``, ``mkdir``, ``lockf``, ``thread_start`` (``path`` is
then the thread's name) and ``point``: a named place in the engine that is
no syscall (``path`` is ``commit:put|del|drop``, ``encode_put:<storage
key>`` while a rotation writes its log, ``encode_drop``,
``write_super:<log name>``, ``makedirs:<path>``). The hook is armed only by
``arm()`` (the ``io_plan`` fixture), never by configuration.
"""

# Standard
from typing import Callable, Optional, Union
import errno as errno_mod
import os
import re
import threading

# First Party
from lmcache_l2_plugins.manifest_fs import native

Match = Union[None, str, Callable[[str], bool]]

# Path matchers for the pool's files.
LOG = re.compile(r"/log\.[^/]*$")
SEG = re.compile(r"/seg\.[^/]*$")
SUPER = re.compile(r"/super$")
LOCK = re.compile(r"/lock$")


def _matcher(match) -> Callable[[str], bool]:
    if match is None:
        return lambda path: True
    if isinstance(match, re.Pattern):
        return lambda path: match.search(path) is not None
    if isinstance(match, str):
        return lambda path: match in path
    return match


class Rule:
    """One rule of a plan: what to do with the matching operations."""

    def __init__(self, op, match, action, arg, nth, times, when, at, msg) -> None:
        self.ops = (op,) if isinstance(op, str) else tuple(op)
        self.match = _matcher(match)
        self.at, self.msg = at, msg
        self.action, self.arg = action, arg
        self.nth, self.times, self.when = nth, times, when
        self.seen = 0  # matching operations so far
        self.hits = 0  # operations this rule acted on
        self.paths: list[str] = []  # paths it acted on
        self.entered = threading.Event()  # "block": an operation is held
        self.release = threading.Event()  # "block": let held operations go
        self.blocked = 0  # "block": operations held now

    def _applies(self, op: str, path: str, offset: int) -> bool:
        if op not in self.ops or not self.match(path):
            return False
        if self.at is not None and offset != self.at:
            return False
        if self.when is not None and not self.when():
            return False
        self.seen += 1
        if self.seen < self.nth:
            return False
        if self.times is not None and self.hits >= self.times:
            return False
        self.hits += 1
        self.paths.append(path)
        return True


class IoPlan:
    """The native I/O hook: rules tried in order, the first that applies acts.

    Every hooked operation is recorded in ``calls`` as
    ``(op, path, offset, length)``.
    """

    def __init__(self) -> None:
        self.rules: list[Rule] = []
        self.calls: list[tuple] = []
        self._lock = threading.Lock()

    def add(
        self,
        op,
        match: Match = None,
        action: str = "fail",
        arg: int = errno_mod.EIO,
        nth: int = 1,
        times: Optional[int] = 1,
        when: Optional[Callable[[], bool]] = None,
        at: Optional[int] = None,
        msg: Optional[str] = None,
        first: bool = False,
    ) -> Rule:
        """A rule for ``op`` (a name or names) on paths ``match`` accepts (a
        substring, regex or predicate), at offset ``at`` if given: from the
        ``nth`` such operation on, at most ``times`` of them (None: all),
        while ``when()`` holds. ``first`` puts it before the other rules."""
        rule = Rule(op, match, action, arg, nth, times, when, at, msg)
        with self._lock:
            self.rules.insert(0 if first else len(self.rules), rule)
        return rule

    def fail(self, op, match: Match = None, err: int = errno_mod.EIO, **kw) -> Rule:
        """Fail the operation with ``err`` before it runs."""
        return self.add(op, match, "fail", err, **kw)

    def after(self, op, match: Match = None, err: int = errno_mod.EIO, **kw) -> Rule:
        """Do the operation, then report ``err`` (it landed but failed)."""
        return self.add(op, match, "after", err, **kw)

    def short(self, match: Match = None, n: int = 0, **kw) -> Rule:
        """Write only the first ``n`` bytes of the matching ``pwrite``."""
        return self.add("pwrite", match, "short", n, **kw)

    def block(self, op, match: Match = None, **kw) -> Rule:
        """Hold the operation until ``rule.release`` is set (``rule.entered``
        is set while one is held), then do it."""
        return self.add(op, match, "block", 0, **kw)

    def block_then_fail(
        self, op, match: Match = None, err: int = errno_mod.EIO, **kw
    ) -> Rule:
        """Hold the operation until released, then fail it before it runs."""
        return self.add(op, match, "block_fail", err, **kw)

    def call(self, op, match: Match = None, fn=None, **kw) -> Rule:
        """Call ``fn(op, path, offset, length)`` before the operation; what it
        returns is the hook's answer (None: do the operation), and an
        ``OSError`` it raises fails the operation."""
        rule = self.add(op, match, "call", 0, **kw)
        rule.fn = fn
        return rule

    def then(self, op, match: Match = None, fn=None, **kw) -> Rule:
        """Do the operation, then call ``fn()``."""
        rule = self.add(op, match, "then", 0, **kw)
        rule.fn = fn
        return rule

    def remove(self, rule: Rule) -> None:
        with self._lock:
            self.rules.remove(rule)

    def ops(self, op: str, match: Match = None) -> list[tuple]:
        """The recorded calls of ``op`` on matching paths."""
        m = _matcher(match)
        with self._lock:
            return [c for c in self.calls if c[0] == op and m(c[1])]

    def release_all(self) -> None:
        for rule in list(self.rules):
            rule.release.set()

    def __call__(self, op: str, path: str, offset: int, length: int):
        with self._lock:
            self.calls.append((op, path, offset, length))
            rule = next((r for r in self.rules if r._applies(op, path, offset)), None)
            if rule is not None and rule.action.startswith("block"):
                rule.blocked += 1
        if rule is None:
            return None
        if rule.action == "fail":
            raise OSError(rule.arg, rule.msg or os.strerror(rule.arg))
        if rule.action == "after":
            return ("after", rule.arg)
        if rule.action == "short":
            return ("short", rule.arg)
        if rule.action == "call":
            return rule.fn(op, path, offset, length)
        if rule.action == "then":
            return ("then", rule.fn)
        rule.entered.set()
        rule.release.wait()
        with self._lock:
            rule.blocked -= 1
        if rule.action == "block_fail":
            raise OSError(rule.arg, rule.msg or os.strerror(rule.arg))
        return None


def thread_name() -> Optional[str]:
    """The native engine thread an I/O hook runs on (None on a Python one)."""
    return native.module().testing_thread_name()


def in_rotation_thread() -> bool:
    return thread_name() == "lmcache-manifest-fs-rotate"


def arm(plan: Optional[IoPlan]) -> None:
    """Install ``plan`` as the native I/O hook (None removes it)."""
    native.module().testing_set_io_hook(plan)
