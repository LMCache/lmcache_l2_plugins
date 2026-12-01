# SPDX-License-Identifier: Apache-2.0
"""
LMCache L2 adapter plugin backed by an autumn-rs cluster.

autumn-rs is a distributed storage engine with an ordered, replicated KV
layer. Its Python client (``pip install autumn-rs``, imported as ``autumn``)
provides ``EventBatchClient``, which already has the native-connector
contract ``NativeConnectorL2Adapter`` drives: ``submit_batch_*`` returns an id
at once, a Rust worker thread moves the values straight from and into the
caller's buffers, and finished batches are announced on one event fd. This
module only maps LMCache's storage keys to autumn keys; no Python thread
touches a batch.

Keys are stored as ``{namespace}/{h}/lmcache/{storage_key}``, where ``h`` is
the chunk hash's first hex digit: a namespace created with
``autumn-op namespace-create --name kvc --parts 16`` is cut on that digit, so
chunks spread over every partition from the start.
"""

# Future
from __future__ import annotations

# Standard
from typing import TYPE_CHECKING, Any, Optional
import ctypes
import threading

if TYPE_CHECKING:
    from lmcache.v1.distributed.internal_api import (
        L1MemoryDesc,
    )

# Third Party
from lmcache.v1.common.logging import init_logger
from lmcache.v1.distributed.api import MemoryResidency, MemorySegment, MemoryTags
from lmcache.v1.distributed.l2_adapters.config import L2AdapterConfigBase
from lmcache.v1.distributed.l2_adapters.native_connector_l2_adapter import (
    NativeConnectorL2Adapter,
)

logger = init_logger(__name__)

_TRANSPORTS = ("tcp", "ucx")


class AutumnL2AdapterConfig(L2AdapterConfigBase):
    """Config for an L2 adapter backed by an autumn-rs cluster.

    Fields:
    - manager: comma-separated ``ip:port`` list of autumn managers.
    - namespace: autumn namespace the keys live under (default ``kvc``).
    - credential_file: autumn principal credential file; required when the
      namespace is protected by authorization.
    - transport: ``tcp`` (default) or ``ucx``.
    - direct: read large values straight from the extent nodes.
    - ttl_secs: expiry of each stored chunk, 0 = never (default 0).
    - max_capacity_gb: L2 capacity for usage tracking / eviction.
    """

    def __init__(
        self,
        manager: str,
        namespace: str = "kvc",
        credential_file: str = "",
        transport: str = "tcp",
        direct: bool = False,
        ttl_secs: int = 0,
        max_capacity_gb: float = 0,
    ):
        super().__init__()
        self.manager = manager
        self.namespace = namespace
        self.credential_file = credential_file
        self.transport = transport
        self.direct = direct
        self.ttl_secs = ttl_secs
        self.max_capacity_gb = max_capacity_gb

    @classmethod
    def from_dict(cls, d: dict) -> "AutumnL2AdapterConfig":
        manager = d.get("manager")
        if not isinstance(manager, str) or not manager:
            raise ValueError("manager must be a non-empty string")

        namespace = d.get("namespace", "kvc")
        if not isinstance(namespace, str) or not namespace or "/" in namespace:
            raise ValueError("namespace must be a non-empty string without '/'")

        credential_file = d.get("credential_file", "")
        if not isinstance(credential_file, str):
            raise ValueError("credential_file must be a string")

        if "num_workers" in d:
            logger.warning(
                "autumn L2 adapter: num_workers is no longer used "
                "(the client has one worker thread); remove it"
            )

        transport = d.get("transport", "tcp")
        if transport not in _TRANSPORTS:
            raise ValueError("transport must be one of %s" % (_TRANSPORTS,))

        direct = d.get("direct", False)
        if not isinstance(direct, bool):
            raise ValueError("direct must be a boolean")

        ttl_secs = d.get("ttl_secs", 0)
        if isinstance(ttl_secs, bool) or not isinstance(ttl_secs, int) or ttl_secs < 0:
            raise ValueError("ttl_secs must be a non-negative integer")

        max_capacity_gb = d.get("max_capacity_gb", 0)
        if not isinstance(max_capacity_gb, (int, float)) or max_capacity_gb < 0:
            raise ValueError("max_capacity_gb must be a non-negative number")

        return cls(
            manager=manager,
            namespace=namespace,
            credential_file=credential_file,
            transport=transport,
            direct=direct,
            ttl_secs=ttl_secs,
            max_capacity_gb=float(max_capacity_gb),
        )

    @classmethod
    def help(cls) -> str:
        return (
            "autumn L2 adapter config fields:\n"
            "- manager (str): comma-separated ip:port list of "
            "autumn managers (required)\n"
            "- namespace (str): autumn namespace for the keys "
            "(default 'kvc')\n"
            "- credential_file (str): autumn principal credential "
            "file, needed when the namespace is protected "
            "(default empty)\n"
            "- transport (str): 'tcp' or 'ucx' (default 'tcp')\n"
            "- direct (bool): read large values straight from "
            "the extent nodes (default false)\n"
            "- ttl_secs (int): expiry of each stored chunk, "
            "0 = never (default 0)\n"
            "- max_capacity_gb (float): max L2 capacity in GB for "
            "usage tracking / eviction (default 0 = disabled)"
        )


def read_credential_file(path: str) -> tuple[str, bytes]:
    """Read an autumn credential file into ``(principal, raw secret)``.

    Accepts the formats ``autumn-op principal-create`` writes: a
    ``credential: <hex>`` line with an optional ``principal: <name>`` line,
    or two bare lines ``<principal>`` and ``<hex>``.
    """
    with open(path, encoding="utf-8") as f:
        lines = [ln.strip() for ln in f.read().splitlines() if ln.strip()]
    labeled = dict(
        (k.strip(), v.strip())
        for k, sep, v in (ln.partition(":") for ln in lines)
        if sep and k.strip() in ("principal", "credential")
    )
    if "credential" in labeled:
        principal, secret = labeled.get("principal", ""), labeled["credential"]
    elif len(lines) == 2:
        principal, secret = lines
    else:
        raise ValueError("unrecognized autumn credential file: %s" % path)
    if not principal:
        raise ValueError("autumn credential file names no principal: %s" % path)
    return principal, bytes.fromhex(secret)


def _bucketed_key(namespace_rel: str) -> bytes:
    """Prefix a storage key with its chunk hash's first hex digit.

    ``namespace_rel`` is ``encode_storage_key`` output,
    ``model@rank@group@hash[@salt[@tags]]``; the model name cannot contain
    ``@``, so the hash is always the fourth field.
    """
    fields = namespace_rel.split("@")
    chunk_hex = fields[3] if len(fields) > 3 else ""
    bucket = chunk_hex[:1] or "0"
    return ("%s/lmcache/%s" % (bucket, namespace_rel)).encode("utf-8")


def _as_bytes_view(mv: memoryview) -> memoryview:
    """Return ``mv`` as a plain ``'B'`` view of the same memory, no copy.

    ``MemoryObj.byte_array`` is a ctypes view with format ``'<B'``, which the
    client's buffer check (PyO3) refuses on little-endian hosts: it accepts
    only ``@``, ``=`` or ``>`` as a byte-order prefix.
    """
    return mv if mv.format == "B" else mv.cast("B")


class AutumnConnector:
    """``autumn.EventBatchClient`` under LMCache's storage keys.

    Each method maps the keys and buffers and calls the client in the
    caller's thread; the client's worker runs the batch. The client reports
    ``(id, per_key_results, None)`` or ``(id, None, reason)``; completions are
    handed on as ``(future_id, ok, error, per_key_results)``, where a set is ok
    only when every key was written and any other op when it ran.
    """

    def __init__(self, client: Any, ttl_secs: int = 0, region: Any = None) -> None:
        """Wrap a connected client.

        Args:
            client: An ``autumn.EventBatchClient``.
            ttl_secs: Expiry of each stored value, 0 = never.
            region: The L1 arena as ``autumn.register`` returned it. Over
                UCX, values move straight from and into buffers inside it;
                without it, each is copied through the client's pool.
        """
        self._client = client
        self._ttl_secs = ttl_secs
        self._region = region
        # Ids of sets not yet drained. Held across submit + record, so a drain
        # never sees a set's completion before its id is recorded.
        self._lock = threading.Lock()
        self._sets: set[int] = set()

    def event_fd(self) -> int:
        """Return the fd that turns readable when batches finish."""
        return self._client.event_fd()

    def submit_batch_get(self, keys: list[str], memoryviews: list) -> int:
        """Read each key's value into its buffer; a value is loaded only when
        its stored size equals its buffer's."""
        return self._client.submit_batch_get(
            [_bucketed_key(k) for k in keys],
            [_as_bytes_view(mv) for mv in memoryviews],
            self._region,
        )

    def submit_batch_set(self, keys: list[str], memoryviews: list) -> int:
        """Write each buffer under its key; buffers stay untouched until
        the batch completes."""
        akeys = [_bucketed_key(k) for k in keys]
        bufs = [_as_bytes_view(mv) for mv in memoryviews]
        with self._lock:
            fid = self._client.submit_batch_set(
                akeys, bufs, self._ttl_secs, self._region
            )
            self._sets.add(fid)
        return fid

    def submit_batch_exists(self, keys: list[str]) -> int:
        """Probe the keys without reading their values."""
        return self._client.submit_batch_exists([_bucketed_key(k) for k in keys])

    def submit_batch_delete(self, keys: list[str]) -> int:
        """Delete the keys; a key that is already gone counts as deleted."""
        return self._client.submit_batch_delete([_bucketed_key(k) for k in keys])

    def drain_completions(self) -> list[tuple[int, bool, str, list[bool] | None]]:
        """Return and forget the finished batches."""
        out = []
        with self._lock:
            for fid, per_key, error in self._client.drain_completions():
                if fid in self._sets:
                    self._sets.discard(fid)
                    ok = per_key is not None and all(per_key)
                else:
                    ok = per_key is not None
                out.append((fid, ok, error or "", per_key))
        return out

    def close(self) -> None:
        """Wait for the batches in flight, then release the client and the
        arena's registration. Idempotent."""
        self._client.close()
        if self._region is not None:
            self._region.unregister()


class AutumnL2Adapter(NativeConnectorL2Adapter):
    """L2 adapter backed by an autumn-rs cluster.

    Loaded through LMCache's ``plugin`` adapter type, which builds the config
    with ``AutumnL2AdapterConfig.from_dict(adapter_params)``.
    """

    def __init__(
        self,
        config: AutumnL2AdapterConfig,
        l1_memory_desc: "Optional[L1MemoryDesc]" = None,
        **_kwargs: Any,
    ) -> None:
        """Connect to the cluster; over UCX, register the L1 arena first.

        Args:
            config: The adapter's fields.
            l1_memory_desc: The L1 arena; required over UCX.

        Raises:
            RuntimeError: The client is missing, could not register the arena,
                or could not connect.
            ValueError: UCX was asked for without an L1 arena.
        """
        try:
            # Third Party
            import autumn
        except ImportError as e:
            raise RuntimeError(
                "autumn L2 adapter requires the autumn-rs client: "
                'pip install "lmcache-l2-plugins[autumn]"'
            ) from e

        principal, credential = None, None
        if config.credential_file:
            principal, credential = read_credential_file(config.credential_file)
        region = None
        if config.transport != "tcp":
            if l1_memory_desc is None or l1_memory_desc.ptr == 0:
                raise ValueError(
                    "autumn L2 adapter over %s needs the L1 memory descriptor"
                    % config.transport
                )
            # The transport is process-wide: every autumn adapter in one
            # process uses the same one.
            autumn.set_transport(config.transport)
            # UCX moves values only from and into registered memory: register
            # the L1 arena once; buffers outside it are copied through the pool.
            arena = (ctypes.c_uint8 * l1_memory_desc.size).from_address(
                l1_memory_desc.ptr
            )
            region = autumn.register(memoryview(arena).cast("B"))
            if not region.registered():
                raise RuntimeError("autumn did not register the L1 arena")

        auth: dict[str, Any] = {"scope": config.namespace}
        if credential is not None:
            auth["principal"] = principal
            auth["credential"] = credential
        client = autumn.EventBatchClient(config.manager, direct=config.direct, **auth)
        connector = AutumnConnector(client, ttl_secs=config.ttl_secs, region=region)
        super().__init__(
            connector,
            MemoryTags(MemorySegment.STORAGE, MemoryResidency.REMOTE),
            max_capacity_gb=config.max_capacity_gb,
            type_name="autumn",
            extra_status={"manager": config.manager, "namespace": config.namespace},
        )
        logger.info(
            "Created autumn L2 adapter: manager=%s namespace=%s transport=%s",
            config.manager,
            config.namespace,
            config.transport,
        )
