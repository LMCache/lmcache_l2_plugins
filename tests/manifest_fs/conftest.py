# SPDX-License-Identifier: Apache-2.0
"""Shared fixtures for the manifest_fs tests."""

# Standard
from collections.abc import Iterator
from typing import Any
import os
import shutil
import sys
import tempfile

# Third Party
import pytest

# The package check runs pytest with -I and --import-mode=importlib, which
# leave this directory off sys.path; the tests import the helpers by name.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Third Party
import engines  # noqa: E402,F401  (sets the engine's test constants up)


@pytest.fixture
def io_plan() -> Iterator[Any]:
    """The engine's I/O hook, as a fault plan."""
    # Third Party
    import native_seams

    plan = native_seams.IoPlan()
    native_seams.arm(plan)
    try:
        yield plan
    finally:
        plan.release_all()
        native_seams.arm(None)


def _supports_o_direct(base: str) -> bool:
    fd, path = tempfile.mkstemp(dir=base)
    os.close(fd)
    try:
        os.close(os.open(path, os.O_RDWR | os.O_DIRECT))
        return True
    except OSError:
        return False
    finally:
        os.unlink(path)


@pytest.fixture
def root(tmp_path) -> Iterator[str]:
    """A fresh namespace directory, on tmpfs when it supports O_DIRECT (Linux
    6.6 and later), else under ``tmp_path``. The pool requires O_DIRECT."""
    bases = (["/dev/shm"] if os.access("/dev/shm", os.W_OK) else []) + [str(tmp_path)]
    base = next((b for b in bases if _supports_o_direct(b)), None)
    if base is None:
        pytest.skip("no test directory supports O_DIRECT, which manifest_fs requires")
    path = tempfile.mkdtemp(prefix="manifest_fs_test_", dir=base)
    yield path
    shutil.rmtree(path, ignore_errors=True)
