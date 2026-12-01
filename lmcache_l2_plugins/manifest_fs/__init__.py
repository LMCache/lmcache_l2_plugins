# SPDX-License-Identifier: Apache-2.0
"""LMCache L2 adapter plugin: a shared namespace on a POSIX distributed FS."""

# First Party
from lmcache_l2_plugins.manifest_fs.adapter import (
    ManifestFsL2Adapter,
    ManifestFsL2AdapterConfig,
)

__all__ = ["ManifestFsL2Adapter", "ManifestFsL2AdapterConfig"]
