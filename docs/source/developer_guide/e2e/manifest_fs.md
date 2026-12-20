# manifest_fs server e2e

The backend is a namespace directory: `service.sh start` creates one under
`$TMPDIR` and exports it as `MANIFEST_FS_ROOT`; `stop` removes it. No service,
container or privilege is needed. Each test uses a fresh subdirectory.

## Run

After preparing the Python environment described in [the shared guide](index.md),
run from the repository root:

```bash
export E2E_ARTIFACTS="$PWD/e2e-artifacts"
bash .github/e2e/manifest_fs/service.sh start
source "$E2E_ARTIFACTS/backend.env"
bash .github/e2e/common_scripts/run.sh .github/e2e/manifest_fs
bash .github/e2e/manifest_fs/service.sh logs
bash .github/e2e/manifest_fs/service.sh stop
```

To test a real shared filesystem, skip `start` and set `MANIFEST_FS_ROOT` to a
directory on it.

## Cases

- `test_server_roundtrip` runs the shared store, clear-L1 and retrieve case on
  one server.
- `test_cross_server_retrieve` starts two servers with pools `server-a` and
  `server-b` in one namespace. Server A stores four chunks; the probe confirms
  they are in A's pool only; server B then looks them up as peer hints and
  retrieves them with identical checksums, and reports one peer.

The `exists` probe reads the pool from disk with the engine's offline reader
(`native.read_pool`: no lock, no writes), independently of LMCache's L1.
