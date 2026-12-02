# SPDX-License-Identifier: Apache-2.0
"""The errors a manifest_fs pool start raises; the Rust engine raises these
types (registered by ``native.setup``)."""


class PoolBusyError(RuntimeError):
    """Another live server owns the pool."""


class PoolCorruptError(RuntimeError):
    """A pool file is malformed (not torn: torn blocks are just invalid)."""


class MountRefusedError(RuntimeError):
    """The mount lacks O_DIRECT."""
