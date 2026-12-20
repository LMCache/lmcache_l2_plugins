// SPDX-License-Identifier: Apache-2.0
//! Native engine of the manifest_fs L2 plugin.
//!
//! The Python package `lmcache_l2_plugins.manifest_fs` keeps the adapter class,
//! the config, the key codec and the layout fingerprint; this crate is the
//! engine (format, checksums, indexes, all I/O and all threads) on on-disk
//! format 2. It replaced the Python engine (`pool.py`, `peers.py`,
//! `format.py`), whose answers are frozen in `tests/manifest_fs/golden` and
//! remain the oracle of this crate's tests.

pub mod checks;
pub mod engine;
pub mod format;
pub mod iopool;
pub mod log;
pub mod peers;
pub mod pool;
mod py;
mod pybind;
pub mod sync;
pub mod sys;
pub mod testing;

/// An error a callback, listener or test hook raised: carried through the
/// engine unchanged so the bindings re-raise the original exception.
pub type CallbackError = Box<dyn std::error::Error + Send + Sync>;

use pyo3::prelude::*;

#[pymodule]
fn lmcache_manifest_fs_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    py::register(m)?;
    pybind::register(m)
}
