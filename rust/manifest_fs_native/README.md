# lmcache-manifest-fs-native

Native (Rust, PyO3) engine of the `manifest_fs` L2 plugin in
[lmcache-l2-plugins](https://github.com/LMCache/lmcache_l2_plugins).

It is not used on its own: `lmcache_l2_plugins.manifest_fs` is a thin Python
adapter over it, and the plugin's `manifest_fs` extra pins this wheel at the
exact version the adapter checks on import. It is the only engine (there is
no Python fallback). It writes and reads on-disk format 2, the format of the
earlier pure-Python engine, so servers on either version share a namespace.

```bash
pip install maturin
maturin develop --release        # into the active venv
maturin build --release          # abi3 wheel into target/wheels
cargo test --no-default-features # Rust unit tests (links libpython)
```

Design and results: `docs/design/manifest_fs/native-port.md`.
