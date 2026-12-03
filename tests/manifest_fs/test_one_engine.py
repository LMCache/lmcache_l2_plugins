# SPDX-License-Identifier: Apache-2.0
"""One engine (C7): the Python engine is gone, nothing selects an engine,
and the shell runs only on the engine version it pins."""

# Standard
import argparse
import importlib.util
import json
import os
import subprocess
import sys
import tomllib

# Third Party
from lmcache.v1.distributed.l2_adapters import create_l2_adapter
from lmcache.v1.distributed.l2_adapters.config import (
    add_l2_adapters_args,
    parse_args_to_l2_adapters_config,
)
from test_manifest_fs_adapter import make_adapter
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.adapter import ManifestFsL2Adapter

PKG = os.path.dirname(native.__file__)


def _load(root, **entry):
    params = dict(root=root, pool_id="a", capacity_gb=6 / 1024, open_segments=4)
    spec = {
        "type": "plugin",
        "module_path": "lmcache_l2_plugins.manifest_fs",
        "class_name": "ManifestFsL2Adapter",
        "adapter_params": params,
        **entry,
    }
    parser = add_l2_adapters_args(argparse.ArgumentParser())
    args = parser.parse_args(["--l2-adapter", json.dumps(spec)])
    (cfg,) = parse_args_to_l2_adapters_config(args).adapters
    return create_l2_adapter(cfg, None)


@pytest.mark.parametrize("name", ["pool", "peers", "format", "adapter_native"])
def test_the_python_engine_is_gone(name):
    assert not os.path.exists(os.path.join(PKG, name + ".py"))
    assert importlib.util.find_spec("lmcache_l2_plugins.manifest_fs." + name) is None


def test_the_loader_builds_the_adapter_on_the_engine(root):
    adapter = _load(root)
    try:
        assert type(adapter) is ManifestFsL2Adapter
        assert type(adapter._engine).__module__ == "lmcache_manifest_fs_native"
        assert "engine" not in adapter.report_status()
    finally:
        adapter.close()


def test_an_engine_field_in_the_config_does_not_select_an_engine(root):
    try:
        adapter = make_adapter(root, engine="python")
    except ValueError:
        return  # refused is as good: it selects nothing
    try:
        assert type(adapter._engine).__module__ == "lmcache_manifest_fs_native"
    finally:
        adapter.close()


def test_the_extra_pins_the_engine_the_shell_checks():
    with open(os.path.join(PKG, "plugin.toml"), "rb") as f:
        deps = tomllib.load(f)["dependencies"]
    assert "lmcache-manifest-fs-native==%s" % native.ENGINE_VERSION in deps
    assert native.module().__version__ == native.ENGINE_VERSION


@pytest.mark.parametrize(
    "fake, message",
    [
        (None, "needs its engine, lmcache-manifest-fs-native==0.1.0"),
        ("0.0.9", "needs lmcache-manifest-fs-native==0.1.0, but 0.0.9 is installed"),
    ],
)
def test_a_missing_or_other_engine_fails_at_import(tmp_path, fake, message):
    """No fallback: without the pinned engine the plugin does not import."""
    shadow = tmp_path / "lmcache_manifest_fs_native.py"
    if fake is None:
        shadow.write_text("raise ImportError('not installed')\n")
    else:
        shadow.write_text("__version__ = %r\n" % fake)
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(tmp_path)] + sys.path))
    out = subprocess.run(
        [sys.executable, "-c", "import lmcache_l2_plugins.manifest_fs"],
        capture_output=True,
        text=True,
        env=env,
        timeout=120,
    )
    assert out.returncode != 0
    assert "ImportError: manifest_fs " + message in out.stderr
