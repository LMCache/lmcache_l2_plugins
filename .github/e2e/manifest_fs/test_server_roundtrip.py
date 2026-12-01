# SPDX-License-Identifier: Apache-2.0
"""manifest_fs inputs for the shared LMCache server cases, one and two servers."""

# Future
from __future__ import annotations

# Standard
from pathlib import Path
from typing import TYPE_CHECKING
import os
import uuid

# Third Party
from e2e.common_scripts.cases import L2Backend, assert_store_clear_retrieve, wait_until
from e2e.conftest import run_lmcache_server
import httpx
import pytest

if TYPE_CHECKING:
    # Third Party
    from lmcache.v1.distributed.api import ObjectKey


def _adapter_config(root: str, pool_id: str) -> dict[str, object]:
    return {
        "type": "plugin",
        "module_path": "lmcache_l2_plugins.manifest_fs",
        "class_name": "ManifestFsL2Adapter",
        "shared": True,
        "adapter_params": {
            "root": root,
            "pool_id": pool_id,
            "capacity_gb": 0.0625,
            "refresh_ms": 100,
        },
    }


def _pool_keys(root: str, pool_id: str) -> set[bytes]:
    """Replay a pool's manifest from disk: the key hashes it holds now."""
    # First Party
    from lmcache_l2_plugins.manifest_fs import format as fmt

    pool_dir = os.path.join(root, "pools", pool_id)
    try:
        fd = os.open(os.path.join(pool_dir, "super"), os.O_RDONLY)
    except FileNotFoundError:
        return set()
    try:
        sb = fmt.read_super(fd)
    finally:
        os.close(fd)
    if sb is None or not sb.log_name:
        return set()
    fd = os.open(os.path.join(pool_dir, sb.log_name), os.O_RDONLY)
    try:
        recs, _ = fmt.read_log(fd, sb, 0, keys=False)
    finally:
        os.close(fd)
    live: dict[bytes, tuple] = {}
    for rec in recs:
        if rec[0] == fmt.REC_PUT:
            live[rec[1]] = (rec[2].seg, rec[2].off)
        elif rec[0] == fmt.REC_DEL and live.get(rec[1]) == (rec[2], rec[3]):
            del live[rec[1]]
        elif rec[0] == fmt.REC_DROP:
            live = {k: v for k, v in live.items() if v[0] != rec[1]}
    return set(live)


def _backend(root: str, pool_id: str) -> L2Backend:
    # Third Party
    from lmcache.v1.distributed.key_codec import encode_storage_key

    # First Party
    from lmcache_l2_plugins.manifest_fs import format as fmt

    def exists(keys: list[ObjectKey]) -> list[bool]:
        held = _pool_keys(root, pool_id)
        return [fmt.key_hash(encode_storage_key(k)) in held for k in keys]

    return L2Backend(
        adapter_config=_adapter_config(root, pool_id),
        status_type="manifest_fs",
        exists=exists,
    )


@pytest.fixture
def manifest_fs_root() -> str:
    root = os.environ.get("MANIFEST_FS_ROOT")
    if not root:
        pytest.skip(
            "Set MANIFEST_FS_ROOT; see docs/source/developer_guide/e2e/manifest_fs.md"
        )
    path = os.path.join(root, uuid.uuid4().hex)
    os.makedirs(path)
    return path


@pytest.fixture
def l2_backend(manifest_fs_root: str) -> L2Backend:
    """One server's pool in a fresh namespace."""
    return _backend(manifest_fs_root, "server-a")


def test_server_roundtrip(
    l2_backend: L2Backend, lmcache_server: tuple[str, str]
) -> None:
    """Run the shared store/clear/retrieve case against a manifest_fs pool."""
    assert_store_clear_retrieve(l2_backend, lmcache_server)


def test_cross_server_retrieve(manifest_fs_root: str, tmp_path: Path) -> None:
    """Server B retrieves, byte-exact, what server A stored in its own pool."""
    # Third Party
    from lmcache.cli.commands.bench.server_bench.client import ServerBenchClient
    from lmcache.cli.commands.bench.server_bench.config import BenchConfig
    from lmcache.v1.common.token_hasher import TokenHasher
    from lmcache.v1.distributed.api import ObjectKey

    tokens = [uuid.uuid4().int % (2**31)] + list(range(1, 64))
    hashes = TokenHasher(chunk_size=16, hash_algorithm="blake3").compute_chunk_hashes(
        tokens
    )
    rank = ObjectKey.ComputeKVRank(1, 0, 1, 0)
    keys = [
        ObjectKey(chunk_hash=h, model_name="test-model", kv_rank=rank) for h in hashes
    ]
    pool_a = _backend(manifest_fs_root, "server-a")
    pool_b = _backend(manifest_fs_root, "server-b")

    def client_for(server: tuple[str, str]) -> ServerBenchClient:
        config = BenchConfig(
            rpc_url=server[0],
            http_url=server[1],
            mode="cpu",
            transfer_mode="engine_driven",
            tp_size=1,
            use_mla=False,
            num_tokens=64,
            kvcache_shape_spec="(2,16,16,1,8):float16:2",
            num_blocks=16,
            block_size=16,
        )
        client = ServerBenchClient(config, print)
        client.start()
        return client

    with (
        run_lmcache_server(tmp_path, pool_a.adapter_config, "server-a") as server_a,
        run_lmcache_server(tmp_path, pool_b.adapter_config, "server-b") as server_b,
    ):
        writer = client_for(server_a)
        try:
            request = writer.create_request(
                0, uuid.uuid4().hex, "store", token_ids=tokens
            )
            assert request is not None
            writer.fill_deterministic_kv(request)
            expected = writer.compute_checksums(request, 0, 64, operation="store")
            result = writer.store(request, 0, 64)
            assert result is not None and result.succeeded
            writer.release_request(request)
        finally:
            writer.close()
        wait_until(
            lambda: pool_a.exists(keys) == [True] * 4, "A's pool to hold all chunks"
        )
        assert pool_b.exists(keys) == [False] * 4
        print("Verified: all four chunks are in server A's pool only")

        reader = client_for(server_b)
        try:
            request = reader.create_request(
                1, uuid.uuid4().hex, "load", token_ids=tokens
            )
            assert request is not None
            wait_until(
                lambda: reader.lookup(request).is_full_hit, "B to see A's chunks"
            )
            reader.zero_destination(request, 0, 64)
            result = reader.retrieve(request, 0, 64)
            assert result is not None and result.succeeded
            actual = reader.compute_checksums(request, 0, 64, operation="retrieve")
            assert actual == expected
            reader.release_request(request)
        finally:
            reader.close()
        with httpx.Client(base_url=server_b[1], timeout=10) as http:
            status = http.get("/status").json()["storage_manager"]["l2_adapters"][0]
        assert status["type"] == "manifest_fs" and status["peers"] == 1
        print("Verified: server B retrieved A's chunks from A's pool; checksums match")
