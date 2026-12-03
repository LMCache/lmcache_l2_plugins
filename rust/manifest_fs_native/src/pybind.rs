// SPDX-License-Identifier: Apache-2.0
//! Python classes of the native engine (`OwnerPool`, `PeerSet`, `LoadFirst`,
//! `Engine`), the log sink, and the test seams (`testing_*`).
//!
//! GIL rule: a method that may wait on an engine lock that is held across a
//! callback into Python (the log lock, the evict lock, a gate, I/O) releases
//! the GIL first; methods that only take the leaf locks (index, peer table,
//! task table) keep it. No engine thread holds a leaf lock while it waits for
//! the GIL. Panics are caught at every entry point and raised as
//! `RuntimeError`; none crosses the FFI boundary.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::{PyOSError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};

use crate::engine::{Engine, EngineConfig, EventFds, KeepAlive, LoadListener, RawBuf, TaskItem};
use crate::format::{Entry, KeyHash};
use crate::iopool::panic_text;
use crate::log::{self, Level};
use crate::peers::{Peer, PeerConfig, PeerSet};
use crate::pool::{
    KeysCallback, LoadFirst, LocalGuard, OwnedGuard, OwnerPool, PoolConfig, PoolError, StoreItem,
};
use crate::py::{
    busy_err, corrupt_err, entry_from, entry_to_py, khash_of, refused_err, EntryTuple,
};
use crate::sys::{self, HookAction, HookCall, OsError};
use crate::testing;
use crate::CallbackError;

// ----------------------------------------------------------------------
// Errors and callbacks
// ----------------------------------------------------------------------

fn os_err(e: &OsError) -> PyErr {
    match &e.filename {
        Some(f) => PyOSError::new_err((e.errno, e.msg.clone(), f.clone())),
        None => PyOSError::new_err((e.errno, e.msg.clone())),
    }
}

fn callback_err(e: CallbackError) -> PyErr {
    match e.downcast::<PyErr>() {
        Ok(p) => *p,
        Err(e) => match e.downcast::<OsError>() {
            Ok(o) => os_err(&o),
            Err(e) => PyRuntimeError::new_err(e.to_string()),
        },
    }
}

fn pool_err(e: PoolError) -> PyErr {
    match e {
        PoolError::Value(m) => PyValueError::new_err(m),
        PoolError::Busy(m) => busy_err(m),
        PoolError::Corrupt(m) => corrupt_err(m),
        PoolError::Refused(m) => refused_err(m),
        PoolError::Os(o) => os_err(&o),
        PoolError::Callback(c) => callback_err(c),
    }
}

/// Run `f`, turning a panic into `RuntimeError`.
fn guarded<T>(f: impl FnOnce() -> PyResult<T>) -> PyResult<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(r) => r,
        Err(p) => Err(PyRuntimeError::new_err(format!(
            "manifest_fs native engine panicked: {}",
            panic_text(&*p)
        ))),
    }
}

fn to_cb(e: PyErr) -> CallbackError {
    Box::new(e)
}

/// The text Python's `str()` gives an exception, for log records.
fn exc_text(py: Python<'_>, e: &PyErr) -> String {
    let v = e.value(py);
    let name = v
        .get_type()
        .name()
        .map(|n| n.to_string())
        .unwrap_or_else(|_| "Exception".into());
    match v.str() {
        Ok(s) if !s.to_string_lossy().is_empty() => format!("{name}: {}", s.to_string_lossy()),
        _ => name,
    }
}

// ----------------------------------------------------------------------
// Buffers
// ----------------------------------------------------------------------

/// A buffer export of a Python object (`memoryview(obj).cast("B")`: any
/// format, C-contiguous). Released with the GIL when dropped.
struct OwnedBuffer {
    view: Box<ffi::Py_buffer>,
}

// SAFETY: the export pins the memory; release takes the GIL.
unsafe impl Send for OwnedBuffer {}

impl OwnedBuffer {
    fn get(obj: &Bound<'_, PyAny>, writable: bool) -> PyResult<Self> {
        // SAFETY: a zeroed Py_buffer filled by PyObject_GetBuffer.
        let mut view: Box<ffi::Py_buffer> = Box::new(unsafe { std::mem::zeroed() });
        let flags = ffi::PyBUF_ND | if writable { ffi::PyBUF_WRITABLE } else { 0 };
        // SAFETY: obj is a live object; view is writable storage for the export.
        let r = unsafe { ffi::PyObject_GetBuffer(obj.as_ptr(), &mut *view, flags) };
        if r != 0 {
            return Err(PyErr::fetch(obj.py()));
        }
        Ok(OwnedBuffer { view })
    }

    fn raw(&self) -> RawBuf {
        RawBuf {
            ptr: self.view.buf as usize,
            len: self.view.len as usize,
        }
    }

    fn slice(&self) -> &[u8] {
        let r = self.raw();
        if r.len == 0 {
            return &[];
        }
        // SAFETY: the export keeps `len` bytes at `buf` alive while self lives.
        unsafe { std::slice::from_raw_parts(r.ptr as *const u8, r.len) }
    }

    #[allow(clippy::mut_from_ref)]
    fn slice_mut(&self) -> &mut [u8] {
        let r = self.raw();
        if r.len == 0 {
            return &mut [];
        }
        // SAFETY: a writable export; the caller is its only user meanwhile.
        unsafe { std::slice::from_raw_parts_mut(r.ptr as *mut u8, r.len) }
    }
}

impl Drop for OwnedBuffer {
    fn drop(&mut self) {
        Python::with_gil(|_| {
            // SAFETY: releases the export taken in get(), once.
            unsafe { ffi::PyBuffer_Release(&mut *self.view) }
        });
    }
}

// ----------------------------------------------------------------------
// LoadFirst
// ----------------------------------------------------------------------

/// `pool.LoadFirst`.
#[pyclass(name = "LoadFirst", module = "lmcache_manifest_fs_native", frozen)]
pub struct PyLoadFirst {
    gate: Arc<LoadFirst>,
}

#[pymethods]
impl PyLoadFirst {
    #[new]
    fn new(many: usize, few: usize) -> Self {
        PyLoadFirst {
            gate: Arc::new(LoadFirst::new(many, few)),
        }
    }

    #[getter]
    fn many(&self) -> usize {
        self.gate.many
    }

    #[getter]
    fn few(&self) -> usize {
        self.gate.few
    }

    fn close(&self) {
        self.gate.close()
    }

    fn read_begin(&self) {
        self.gate.read_begin()
    }

    fn read_end(&self) {
        self.gate.read_end()
    }

    fn write_begin(&self, py: Python<'_>) -> PyResult<()> {
        let g = self.gate.clone();
        py.allow_threads(move || g.write_begin())
            .map_err(|e| os_err(&e))
    }

    fn write_end(&self) {
        self.gate.write_end()
    }

    /// `(reads, writes)` in flight.
    fn counts(&self) -> (usize, usize) {
        self.gate.counts()
    }
}

// ----------------------------------------------------------------------
// OwnerPool
// ----------------------------------------------------------------------

/// The Python side's `pool._owned`, so the engines exclude each other.
struct PyGuard {
    obj: Py<PyAny>,
}

impl OwnedGuard for PyGuard {
    fn claim(&self, real_dir: &str) -> bool {
        Python::with_gil(|py| {
            self.obj
                .bind(py)
                .call_method1("claim", (real_dir,))
                .and_then(|r| r.is_truthy())
                .unwrap_or(false)
        })
    }

    fn release(&self, real_dir: &str) {
        Python::with_gil(|py| {
            if let Err(e) = self.obj.bind(py).call_method1("release", (real_dir,)) {
                e.write_unraisable(py, None);
            }
        })
    }
}

fn keys_callback(cb: Py<PyAny>) -> KeysCallback {
    Arc::new(move |skeys: &[Arc<str>], sizes: &[u64]| {
        Python::with_gil(|py| {
            let k = PyList::new(py, skeys.iter().map(|s| PyString::new(py, s)))?;
            let n = PyList::new(py, sizes)?;
            cb.bind(py).call1((k, n)).map(|_| ())
        })
        .map_err(to_cb)
    })
}

/// `pool.OwnerPool` on the native engine.
#[pyclass(name = "OwnerPool", module = "lmcache_manifest_fs_native", frozen)]
pub struct PyOwnerPool {
    pool: Arc<OwnerPool>,
    gate: Py<PyLoadFirst>,
}

fn khashes_of(list: &Bound<'_, PyAny>) -> PyResult<Vec<KeyHash>> {
    list.try_iter()?
        .map(|k| khash_of(k?.extract::<&[u8]>()?))
        .collect()
}

#[pymethods]
impl PyOwnerPool {
    #[new]
    #[pyo3(signature = (root, pool_id, capacity_bytes, streams=4, write_threads=None, sync_log=true, load_priority=true, guard=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        root: String,
        pool_id: String,
        capacity_bytes: i64,
        streams: i64,
        write_threads: Option<i64>,
        sync_log: bool,
        load_priority: bool,
        guard: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        if streams <= 0 || capacity_bytes < 0 {
            return Err(PyValueError::new_err(format!(
                "capacity_bytes is too small for {streams} streams"
            )));
        }
        let guard: Arc<dyn OwnedGuard> = match guard {
            Some(obj) => Arc::new(PyGuard { obj }),
            None => Arc::new(LocalGuard),
        };
        let cfg = PoolConfig {
            root,
            pool_id,
            capacity_bytes: capacity_bytes as u64,
            streams: streams as usize,
            write_threads: write_threads.filter(|&w| w > 0).map(|w| w as usize),
            sync_log,
            load_priority,
            guard,
        };
        let pool = guarded(|| {
            py.allow_threads(move || OwnerPool::open(cfg))
                .map_err(pool_err)
        })?;
        let gate = Py::new(
            py,
            PyLoadFirst {
                gate: pool.gate.clone(),
            },
        )?;
        Ok(PyOwnerPool { pool, gate })
    }

    #[getter]
    fn root(&self) -> &str {
        &self.pool.root
    }
    #[getter]
    fn pool_id(&self) -> &str {
        &self.pool.pool_id
    }
    #[getter]
    fn dir(&self) -> &str {
        &self.pool.dir
    }
    #[getter]
    fn capacity_bytes(&self) -> u64 {
        self.pool.capacity_bytes
    }
    #[getter]
    fn segment_bytes(&self) -> u64 {
        self.pool.segment_bytes
    }
    #[getter]
    fn max_segment_bytes(&self) -> u64 {
        self.pool.max_segment_bytes
    }
    #[getter]
    fn max_object_bytes(&self) -> u64 {
        self.pool.max_object_bytes
    }
    #[getter]
    fn sync_log(&self) -> bool {
        self.pool.sync_log
    }
    #[getter]
    fn epoch(&self) -> u32 {
        self.pool.epoch()
    }
    #[getter]
    fn log_error(&self) -> Option<String> {
        self.pool.log_error()
    }
    #[getter]
    fn superseded(&self) -> u32 {
        self.pool.superseded()
    }
    #[getter]
    fn gate(&self, py: Python<'_>) -> Py<PyLoadFirst> {
        self.gate.clone_ref(py)
    }

    #[pyo3(signature = (cb))]
    fn set_on_stored(&self, cb: Option<Py<PyAny>>) {
        self.pool.set_on_stored(cb.map(keys_callback));
    }

    #[pyo3(signature = (cb))]
    fn set_on_deleted(&self, cb: Option<Py<PyAny>>) {
        self.pool.set_on_deleted(cb.map(keys_callback));
    }

    #[pyo3(signature = (cb))]
    fn set_on_dropped(&self, cb: Option<Py<PyAny>>) {
        self.pool.set_on_dropped(cb.map(keys_callback));
    }

    /// Call `cb(live)` (`live()`'s list) in place of the changes not
    /// reported yet; returns what `cb` returns.
    fn announce(&self, py: Python<'_>, cb: Py<PyAny>) -> PyResult<PyObject> {
        let pool = &self.pool;
        guarded(|| {
            // Without the GIL while waiting: a reporter holds that lock
            // across its callbacks, which take the GIL.
            py.allow_threads(|| {
                pool.announce(|live| {
                    Python::with_gil(|py| {
                        let out = PyList::empty(py);
                        for (k, s, e) in live {
                            out.append((PyBytes::new(py, &k), &*s, entry_to_py(py, &e)?))?;
                        }
                        cb.bind(py).call1((out,)).map(|r| r.unbind())
                    })
                })
            })
        })
    }

    /// `store(items, deadline=None)`: `items` are `(key_hash, storage_key,
    /// payload, fmt_fp)`; `deadline` a `time.monotonic()` time.
    #[pyo3(signature = (items, deadline=None))]
    fn store<'py>(
        &self,
        py: Python<'py>,
        items: &Bound<'py, PyAny>,
        deadline: Option<f64>,
    ) -> PyResult<(Bound<'py, PyList>, bool)> {
        guarded(|| {
            let mut bufs: Vec<OwnedBuffer> = Vec::new();
            let mut meta: Vec<(KeyHash, Arc<str>, u64)> = Vec::new();
            for it in items.try_iter()? {
                let t = it?;
                let t = t.downcast::<PyTuple>()?;
                let khash = khash_of(t.get_item(0)?.extract::<&[u8]>()?)?;
                let skey: String = t.get_item(1)?.extract()?;
                bufs.push(OwnedBuffer::get(&t.get_item(2)?, false)?);
                let fp: u64 = t.get_item(3)?.extract()?;
                meta.push((khash, Arc::from(skey), fp));
            }
            let si: Vec<StoreItem<'_>> = meta
                .iter()
                .zip(&bufs)
                .map(|((k, s, fp), b)| StoreItem {
                    khash: *k,
                    skey: s.clone(),
                    src: b.slice(),
                    fp: *fp,
                })
                .collect();
            let pool = &self.pool;
            let (stored, ok) = py
                .allow_threads(|| pool.store(&si, deadline))
                .map_err(pool_err)?;
            drop(si);
            let out = PyList::empty(py);
            for (i, e) in stored {
                out.append((i, entry_to_py(py, &e)?))?;
            }
            Ok((out, ok))
        })
    }

    fn lookup<'py>(&self, py: Python<'py>, khash: &[u8]) -> PyResult<Option<Bound<'py, PyTuple>>> {
        let k = khash_of(khash)?;
        match self.pool.lookup(&k) {
            Some(e) => Ok(Some(entry_to_py(py, &e)?)),
            None => Ok(None),
        }
    }

    #[pyo3(signature = (khash, entry, dst, fmt_fp, deadline=None))]
    fn read(
        &self,
        py: Python<'_>,
        khash: &[u8],
        entry: EntryTuple,
        dst: &Bound<'_, PyAny>,
        fmt_fp: u64,
        deadline: Option<f64>,
    ) -> PyResult<Option<&'static str>> {
        let k = khash_of(khash)?;
        let e = entry_from(entry)?;
        let buf = OwnedBuffer::get(dst, true)?;
        let pool = &self.pool;
        let dst = buf.slice_mut();
        guarded(|| Ok(py.allow_threads(|| pool.read(&k, &e, dst, fmt_fp, deadline))))
    }

    fn discard(&self, py: Python<'_>, khash: &[u8], entry: EntryTuple) -> PyResult<Option<String>> {
        let k = khash_of(khash)?;
        let e = entry_from(entry)?;
        let pool = &self.pool;
        guarded(|| {
            py.allow_threads(|| pool.discard(&k, &e))
                .map(|o| o.map(|s| s.to_string()))
                .map_err(pool_err)
        })
    }

    fn delete<'py>(
        &self,
        py: Python<'py>,
        khashes: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyList>> {
        let ks = khashes_of(khashes)?;
        let pool = &self.pool;
        let gone = guarded(|| py.allow_threads(|| pool.delete(&ks)).map_err(pool_err))?;
        let out = PyList::empty(py);
        for (k, e, s) in gone {
            out.append((PyBytes::new(py, &k), entry_to_py(py, &e)?, &*s))?;
        }
        Ok(out)
    }

    fn live<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let out = PyList::empty(py);
        for (k, s, e) in self.pool.live() {
            out.append((PyBytes::new(py, &k), &*s, entry_to_py(py, &e)?))?;
        }
        Ok(out)
    }

    fn status<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = self.pool.status();
        let d = PyDict::new(py);
        d.set_item("log_error", s.log_error)?;
        d.set_item("objects", s.objects)?;
        d.set_item("segments", s.segments)?;
        d.set_item("used_bytes", s.used_bytes)?;
        d.set_item("dropped_segments", s.dropped_segments)?;
        d.set_item("sealed", s.sealed)?;
        d.set_item("expired_stores", s.expired_stores)?;
        Ok(d)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let pool = &self.pool;
        guarded(|| {
            py.allow_threads(|| pool.close());
            Ok(())
        })
    }

    /// The background rotation running now, else None (tests: `pool._bg`).
    fn background(&self) -> Option<PyBackground> {
        self.pool.background().map(|b| PyBackground { bg: b })
    }

    /// The background rotation's log name while one runs, else None.
    fn background_log(&self) -> Option<String> {
        self.pool.background_log()
    }

    /// Wait at most `timeout` s for the background rotation to end.
    fn join_background(&self, py: Python<'_>, timeout: f64) -> bool {
        let pool = &self.pool;
        py.allow_threads(|| pool.join_background(Duration::from_secs_f64(timeout.max(0.0))))
    }

    fn current_log(&self, py: Python<'_>) -> Option<String> {
        let pool = &self.pool;
        py.allow_threads(|| pool.current_log())
    }

    /// Open segment slots, one per stream (tests: `len(pool._open)`).
    fn streams(&self) -> usize {
        self.pool.streams()
    }

    /// Batches queued for the next group commit (tests).
    fn pending_batches(&self) -> usize {
        self.pool.pending_batches()
    }

    fn log_position(&self, py: Python<'_>) -> Option<(u64, u64)> {
        let pool = &self.pool;
        py.allow_threads(|| pool.log_position())
    }
}

/// One background rotation: its log `name`, and `join`/`is_alive` of its
/// thread (tests: `pool._bg` and `pool._bg.thread`).
#[pyclass(
    name = "BackgroundRotation",
    module = "lmcache_manifest_fs_native",
    frozen
)]
pub struct PyBackground {
    bg: crate::pool::Background,
}

#[pymethods]
impl PyBackground {
    #[getter]
    fn name(&self) -> &str {
        self.bg.name()
    }

    #[pyo3(signature = (timeout=None))]
    fn join(&self, py: Python<'_>, timeout: Option<f64>) {
        let t = Duration::from_secs_f64(timeout.unwrap_or(1e9).clamp(0.0, 1e9));
        let bg = &self.bg;
        py.allow_threads(|| bg.join(t));
    }

    fn is_alive(&self) -> bool {
        self.bg.is_alive()
    }
}

// ----------------------------------------------------------------------
// PeerSet
// ----------------------------------------------------------------------

/// One peer of a `PeerSet` (tests).
#[pyclass(name = "Peer", module = "lmcache_manifest_fs_native", frozen)]
pub struct PyPeer {
    peer: Arc<Peer>,
}

#[pymethods]
impl PyPeer {
    #[getter]
    fn pool_id(&self) -> &str {
        &self.peer.pool_id
    }
    fn is_idle(&self) -> bool {
        self.peer.is_idle()
    }
    fn wait_idle(&self, py: Python<'_>, timeout: f64) -> bool {
        let p = &self.peer;
        py.allow_threads(|| p.wait_idle(Duration::from_secs_f64(timeout.max(0.0))))
    }
    fn entries(&self) -> usize {
        self.peer.entries()
    }
    fn has_worker(&self) -> bool {
        self.peer.has_worker()
    }

    /// Forget the refresh thread (tests: `peer.worker = None`); the next
    /// kick starts a new one.
    fn forget_worker(&self) {
        self.peer.forget_worker()
    }
}

/// `peers.PeerSet` on the native engine.
#[pyclass(name = "PeerSet", module = "lmcache_manifest_fs_native", frozen)]
pub struct PyPeerSet {
    set: Arc<PeerSet>,
}

#[pymethods]
impl PyPeerSet {
    #[new]
    #[pyo3(signature = (root, own_pool_id, refresh_s, start=true, max_reads=4, busy_wait_s=1.0, nudge_s=0.02, gate=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        root: String,
        own_pool_id: String,
        refresh_s: f64,
        start: bool,
        max_reads: i64,
        busy_wait_s: f64,
        nudge_s: f64,
        gate: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let gate = match gate {
            None => None,
            Some(g) if g.is_none() => None,
            Some(g) => match g.downcast::<PyLoadFirst>() {
                Ok(n) => Some(n.get().gate.clone()),
                Err(_) => {
                    return Err(PyTypeError::new_err(
                        "gate must be the native pool's LoadFirst",
                    ))
                }
            },
        };
        let cfg = PeerConfig {
            root,
            own_pool_id,
            refresh_s,
            start,
            max_reads,
            busy_wait_s,
            nudge_s,
            gate,
        };
        let set = guarded(|| {
            py.allow_threads(move || PeerSet::new(cfg))
                .map_err(PyRuntimeError::new_err)
        })?;
        Ok(PyPeerSet { set })
    }

    #[getter]
    fn root(&self) -> &str {
        &self.set.root
    }
    #[getter]
    fn own(&self) -> &str {
        &self.set.own
    }
    #[getter]
    fn refresh_s(&self) -> f64 {
        self.set.refresh_s
    }

    fn lookup(&self, khash: &[u8]) -> PyResult<bool> {
        let k = khash_of(khash)?;
        Ok(self.set.lookup(&k))
    }

    #[pyo3(signature = (khash, dst, fmt_fp, deadline=None))]
    fn read(
        &self,
        py: Python<'_>,
        khash: &[u8],
        dst: &Bound<'_, PyAny>,
        fmt_fp: u64,
        deadline: Option<f64>,
    ) -> PyResult<Option<&'static str>> {
        let k = khash_of(khash)?;
        let buf = OwnedBuffer::get(dst, true)?;
        let set = &self.set;
        let dst = buf.slice_mut();
        guarded(|| Ok(py.allow_threads(|| set.read(&k, dst, fmt_fp, deadline))))
    }

    fn tick(&self, py: Python<'_>) -> PyResult<()> {
        let set = &self.set;
        guarded(|| {
            py.allow_threads(|| set.tick())
                .map_err(PyRuntimeError::new_err)
        })
    }

    fn nudge(&self) {
        self.set.nudge()
    }

    fn nudge_pass(&self, py: Python<'_>) -> PyResult<()> {
        let set = &self.set;
        guarded(|| {
            py.allow_threads(|| set.nudge_pass());
            Ok(())
        })
    }

    fn kick(&self, py: Python<'_>, peer: &Bound<'_, PyPeer>) -> PyResult<bool> {
        let set = &self.set;
        let p = peer.get().peer.clone();
        guarded(|| Ok(py.allow_threads(|| set.kick(&p))))
    }

    fn snapshot(&self) -> Vec<PyPeer> {
        self.set
            .snapshot()
            .into_iter()
            .map(|peer| PyPeer { peer })
            .collect()
    }

    fn status<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = self.set.status();
        let d = PyDict::new(py);
        d.set_item("peers", s.peers)?;
        d.set_item("peer_entries", s.peer_entries)?;
        d.set_item("peers_failed", PyList::new(py, s.peers_failed)?)?;
        d.set_item("peers_not_indexed", s.peers_not_indexed)?;
        d.set_item("peers_refreshing", s.peers_refreshing)?;
        Ok(d)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let set = &self.set;
        guarded(|| {
            py.allow_threads(|| set.close());
            Ok(())
        })
    }
}

// ----------------------------------------------------------------------
// Engine
// ----------------------------------------------------------------------

/// A load task's listener: the shell's `accessed(indexes)`.
struct PyLoadListener {
    obj: Py<PyAny>,
}

impl LoadListener for PyLoadListener {
    fn accessed(&self, idx: &[usize]) -> Result<(), CallbackError> {
        Python::with_gil(|py| {
            let l = PyList::new(py, idx)?;
            self.obj.bind(py).call_method1("accessed", (l,)).map(|_| ())
        })
        .map_err(to_cb)
    }
}

/// What a task keeps alive until it completes: the buffer exports and the
/// listener (its Python objects are dropped with the GIL, from the graveyard).
struct TaskKeep {
    _bufs: Vec<OwnedBuffer>,
    _listener: Option<Arc<dyn LoadListener>>,
}

/// The adapter's task engine.
#[pyclass(name = "Engine", module = "lmcache_manifest_fs_native", frozen)]
pub struct PyEngine {
    engine: Arc<Engine>,
}

impl PyEngine {
    /// Drop the keep-alives of completed tasks (GIL held: cheap releases).
    fn reap(&self) {
        let g = self.engine.take_graveyard();
        drop(g);
    }

    fn items(
        skeys: &Bound<'_, PyAny>,
        objs: &Bound<'_, PyAny>,
        fps: &Bound<'_, PyAny>,
        writable: bool,
    ) -> PyResult<(Vec<TaskItem>, Vec<OwnedBuffer>)> {
        let skeys: Vec<String> = skeys.extract()?;
        let fps: Vec<u64> = fps.extract()?;
        let objs: Vec<Bound<'_, PyAny>> = objs.try_iter()?.collect::<PyResult<_>>()?;
        if skeys.len() != objs.len() || fps.len() != objs.len() {
            return Err(PyValueError::new_err(
                "keys, objects and fingerprints differ in length",
            ));
        }
        let mut bufs = Vec::with_capacity(objs.len());
        let mut items = Vec::with_capacity(objs.len());
        for ((s, o), fp) in skeys.into_iter().zip(objs.iter()).zip(fps) {
            let skey: Arc<str> = Arc::from(s);
            if !writable {
                // A store takes every object or none, as the Python engine's.
                let b = OwnedBuffer::get(o, false)?;
                items.push(TaskItem {
                    skey,
                    buf: b.raw(),
                    fp,
                    bad: None,
                });
                bufs.push(b);
                continue;
            }
            // A load object that cannot be read into (the shell passes its
            // error's repr instead, or the buffer is read-only or not
            // contiguous) fails its own read only.
            let prepared = match o.downcast::<PyString>() {
                Ok(why) => Err(why.to_string()),
                Err(_) => OwnedBuffer::get(o, true).map_err(|e| match e.value(o.py()).repr() {
                    Ok(r) => r.to_string(),
                    Err(_) => e.to_string(),
                }),
            };
            match prepared {
                Ok(b) => {
                    items.push(TaskItem {
                        skey,
                        buf: b.raw(),
                        fp,
                        bad: None,
                    });
                    bufs.push(b);
                }
                Err(why) => items.push(TaskItem {
                    skey,
                    buf: RawBuf { ptr: 0, len: 0 },
                    fp,
                    bad: Some(Arc::from(why)),
                }),
            }
        }
        Ok((items, bufs))
    }
}

#[pymethods]
impl PyEngine {
    #[new]
    #[pyo3(signature = (pool, peers, num_workers, io_threads, store_fd=-1, lookup_fd=-1, load_fd=-1, max_task_age_s=240.0))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        pool: &Bound<'_, PyOwnerPool>,
        peers: &Bound<'_, PyPeerSet>,
        num_workers: usize,
        io_threads: usize,
        store_fd: i32,
        lookup_fd: i32,
        load_fd: i32,
        max_task_age_s: f64,
    ) -> Self {
        let engine = Engine::new(
            pool.get().pool.clone(),
            peers.get().set.clone(),
            EngineConfig {
                num_workers,
                io_threads,
                efds: EventFds {
                    store: store_fd,
                    lookup: lookup_fd,
                    load: load_fd,
                },
                max_task_age_s,
            },
        );
        PyEngine { engine }
    }

    /// `submit_store_task`: storage keys, objects (buffers), fingerprints.
    fn submit_store(
        &self,
        skeys: &Bound<'_, PyAny>,
        objs: &Bound<'_, PyAny>,
        fps: &Bound<'_, PyAny>,
    ) -> PyResult<u64> {
        self.reap();
        guarded(|| {
            let (items, bufs) = Self::items(skeys, objs, fps, false)?;
            let keep: KeepAlive = Box::new(TaskKeep {
                _bufs: bufs,
                _listener: None,
            });
            self.engine
                .submit_store(items, keep)
                .map_err(PyRuntimeError::new_err)
        })
    }

    /// A store task whose objects could not be prepared: it fails.
    fn submit_failed_store(&self, why: String) -> PyResult<u64> {
        guarded(|| {
            self.engine
                .submit_failed_store(why)
                .map_err(PyRuntimeError::new_err)
        })
    }

    /// `submit_lookup_and_lock_task` (inline). `n` and `failed`: the shell
    /// could not encode key `len(skeys)` of `n`, for this reason.
    #[pyo3(signature = (skeys, n=None, failed=None))]
    fn lookup(
        &self,
        skeys: Vec<String>,
        n: Option<usize>,
        failed: Option<String>,
    ) -> PyResult<u64> {
        self.reap();
        let total = n.unwrap_or(skeys.len());
        let skeys: Vec<Arc<str>> = skeys.into_iter().map(Arc::from).collect();
        guarded(|| {
            self.engine
                .lookup(&skeys, total, failed.as_deref())
                .map_err(PyRuntimeError::new_err)
        })
    }

    /// `submit_load_task`; `listener` has `accessed(idx)`.
    fn submit_load(
        &self,
        skeys: &Bound<'_, PyAny>,
        objs: &Bound<'_, PyAny>,
        fps: &Bound<'_, PyAny>,
        listener: Py<PyAny>,
    ) -> PyResult<u64> {
        self.reap();
        guarded(|| {
            let (items, bufs) = Self::items(skeys, objs, fps, true)?;
            let l: Arc<dyn LoadListener> = Arc::new(PyLoadListener { obj: listener });
            let keep: KeepAlive = Box::new(TaskKeep {
                _bufs: bufs,
                _listener: Some(l.clone()),
            });
            self.engine
                .submit_load(items, l, keep)
                .map_err(PyRuntimeError::new_err)
        })
    }

    /// A load task whose objects could not be prepared: nothing loads.
    fn submit_failed_load(&self, n: usize, why: String) -> PyResult<u64> {
        guarded(|| {
            self.engine
                .submit_failed_load(n, why)
                .map_err(PyRuntimeError::new_err)
        })
    }

    /// `(tid, ok, nbytes)` of completed store tasks, in completion order.
    fn pop_store(&self) -> Vec<(u64, bool, u64)> {
        self.reap();
        self.engine.pop_store()
    }

    /// `(n, set indexes)` of a completed lookup, or None.
    fn query_lookup(&self, tid: u64) -> Option<(usize, Vec<usize>)> {
        self.reap();
        self.engine.query_lookup(tid).map(bits_out)
    }

    /// `(n, set indexes)` of a completed load, or None.
    fn query_load(&self, tid: u64) -> Option<(usize, Vec<usize>)> {
        self.reap();
        self.engine.query_load(tid).map(bits_out)
    }

    fn misses<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        for (r, n) in self.engine.misses() {
            d.set_item(r, n)?;
        }
        Ok(d)
    }

    #[getter]
    fn closed(&self) -> bool {
        self.engine.is_closed()
    }

    /// Age at which a task stops touching its L1 buffers (tests may set it).
    #[getter]
    fn max_task_age_s(&self) -> f64 {
        self.engine.max_task_age_s()
    }

    fn set_max_task_age_s(&self, v: f64) {
        self.engine.set_max_task_age_s(v)
    }

    /// Store task threads at most (tests).
    #[getter]
    fn num_workers(&self) -> usize {
        self.engine.num_workers()
    }

    /// Mark closed (no more eventfd writes or task ids); true the first time.
    fn begin_close(&self) -> bool {
        self.engine.begin_close()
    }

    /// Cancel queued tasks and wait at most `wait_s` for running ones;
    /// returns how many still run.
    fn shutdown_and_wait(&self, py: Python<'_>, wait_s: f64) -> PyResult<usize> {
        let e = &self.engine;
        let n = guarded(|| {
            Ok(py.allow_threads(|| e.shutdown_and_wait(Duration::from_secs_f64(wait_s.max(0.0)))))
        })?;
        self.reap();
        Ok(n)
    }

    /// Tasks close() left running that still run.
    fn stuck(&self) -> usize {
        self.reap();
        self.engine.stuck()
    }

    /// Tasks submitted and not finished.
    fn running(&self) -> usize {
        self.engine.running()
    }
}

fn bits_out(b: Vec<bool>) -> (usize, Vec<usize>) {
    let n = b.len();
    (
        n,
        b.into_iter()
            .enumerate()
            .filter(|(_, x)| *x)
            .map(|(i, _)| i)
            .collect(),
    )
}

// ----------------------------------------------------------------------
// Log sink and test seams
// ----------------------------------------------------------------------

/// Install `sink(level, logger_name, message, exc_text_or_None)` (or None:
/// records go to stderr).
#[pyfunction]
#[pyo3(signature = (sink))]
fn set_log_sink(sink: Option<Py<PyAny>>) {
    log::set_sink(sink.map(|s| {
        let s = Arc::new(s);
        let f: log::Sink = Arc::new(
            move |level: Level, name: &str, msg: &str, exc: Option<&str>| {
                Python::with_gil(|py| {
                    if let Err(e) = s.bind(py).call1((level as i32, name, msg, exc)) {
                        e.write_unraisable(py, None);
                    }
                })
            },
        );
        f
    }));
}

/// Install the I/O hook (test-only): `hook(op, path, offset, length)` returns
/// None to proceed, `("short", n)` for a short write, `("after", errno)` to
/// do the operation then fail, `("then", fn)` to do it then call `fn()`,
/// `("skip",)` for a write that reports success without writing,
/// `("panic", msg)` to panic there; raising OSError fails it before it runs.
#[pyfunction]
#[pyo3(signature = (hook))]
fn testing_set_io_hook(hook: Option<Py<PyAny>>) {
    sys::set_hook(hook.map(|h| {
        let h = Arc::new(h);
        let f: sys::IoHook = Arc::new(move |c: &HookCall<'_>| {
            Python::with_gil(
                |py| match h.bind(py).call1((c.op, c.path, c.offset, c.length)) {
                    Ok(v) if v.is_none() => HookAction::Proceed,
                    Ok(v) => {
                        if let Ok((k, cb)) = v.extract::<(String, Py<PyAny>)>() {
                            if k == "then" && cb.bind(py).is_callable() {
                                return HookAction::Then(Box::new(move || {
                                    Python::with_gil(|py| {
                                        if let Err(e) = cb.bind(py).call0() {
                                            e.write_unraisable(py, None);
                                        }
                                    })
                                }));
                            }
                        }
                        if let Ok((k, msg)) = v.extract::<(String, String)>() {
                            if k == "panic" {
                                return HookAction::Panic(msg);
                            }
                        }
                        if let Ok((k,)) = v.extract::<(String,)>() {
                            if k == "skip" {
                                return HookAction::Skip;
                            }
                        }
                        let parsed: PyResult<(String, i64)> = v.extract();
                        match parsed {
                            Ok((k, n)) if k == "short" => HookAction::Short(n.max(0) as usize),
                            Ok((k, n)) if k == "after" => {
                                HookAction::After(OsError::from_errno(n as i32))
                            }
                            Ok((k, n)) if k == "fail" => {
                                HookAction::Fail(OsError::from_errno(n as i32))
                            }
                            _ => {
                                HookAction::Fail(OsError::new(libc::EINVAL, "bad I/O hook result"))
                            }
                        }
                    }
                    Err(e) => {
                        let v = e.value(py);
                        if v.is_instance_of::<PyOSError>() {
                            let errno: i32 = v
                                .getattr("errno")
                                .and_then(|x| x.extract())
                                .unwrap_or(libc::EIO);
                            let msg: String = v
                                .getattr("strerror")
                                .and_then(|x| x.extract::<Option<String>>())
                                .ok()
                                .flatten()
                                .unwrap_or_else(|| sys::strerror(errno));
                            let fname: Option<String> = v
                                .getattr("filename")
                                .and_then(|x| x.extract())
                                .ok()
                                .flatten();
                            let mut oe = OsError::new(errno, msg);
                            oe.filename = fname;
                            HookAction::Fail(oe)
                        } else {
                            HookAction::Fail(OsError::new(
                                libc::EIO,
                                format!("I/O hook raised {}", exc_text(py, &e)),
                            ))
                        }
                    }
                },
            )
        });
        f
    }));
}

/// Install the crash-point hook (`pool.fault_hook`; test-only).
#[pyfunction]
#[pyo3(signature = (hook))]
fn testing_set_fault_hook(hook: Option<Py<PyAny>>) {
    testing::set_fault_hook(hook.map(|h| {
        let h = Arc::new(h);
        let f: testing::FaultHook = Arc::new(move |point: &str| {
            Python::with_gil(|py| h.bind(py).call1((point,)).map(|_| ())).map_err(to_cb)
        });
        f
    }));
}

/// Set a test-settable constant (`pool.LOG_MIN_BLOCKS`, ...).
#[pyfunction]
fn testing_set_constant(name: &str, value: &Bound<'_, PyAny>) -> PyResult<()> {
    let k =
        testing::knob(name).ok_or_else(|| PyValueError::new_err(format!("no constant {name}")))?;
    if k.is_float() {
        k.set_float(value.extract::<f64>()?);
    } else {
        let v: i64 = value.extract()?;
        k.set_int(v.max(0) as u64);
    }
    Ok(())
}

#[pyfunction]
fn testing_get_constant(py: Python<'_>, name: &str) -> PyResult<PyObject> {
    let k =
        testing::knob(name).ok_or_else(|| PyValueError::new_err(format!("no constant {name}")))?;
    Ok(if k.is_float() {
        k.secs().into_pyobject(py)?.into_any().unbind()
    } else {
        k.get().into_pyobject(py)?.into_any().unbind()
    })
}

/// Journal writes (pre-images) and returned syncs to `path` (or stop).
#[pyfunction]
#[pyo3(signature = (path))]
fn testing_set_journal(path: Option<&str>) -> PyResult<()> {
    sys::set_journal(path).map_err(|e| os_err(&e))
}

/// The engine's offline reader: `[(key_hash, storage_key, entry), ...]`, the
/// live objects of the pool directory `pool_dir` as its current log says.
/// Reads files only (no lock, no writes); for tools and the e2e probe.
#[pyfunction]
fn read_pool<'py>(py: Python<'py>, pool_dir: &str) -> PyResult<Bound<'py, PyList>> {
    let dir = pool_dir.to_owned();
    let live = guarded(|| {
        py.allow_threads(|| crate::pool::read_pool(&dir))
            .map_err(pool_err)
    })?;
    let out = PyList::empty(py);
    for (k, key, e) in &live {
        out.append((PyBytes::new(py, k), key.as_str(), entry_to_py(py, e)?))?;
    }
    Ok(out)
}

/// The name of the calling native thread (None for an unnamed one), for an
/// I/O hook that acts on one engine thread only.
#[pyfunction]
fn testing_thread_name() -> Option<String> {
    std::thread::current().name().map(String::from)
}

/// `(id, name)` of the native engine threads alive now (tests; ids are
/// never reused).
#[pyfunction]
fn testing_live_threads() -> Vec<(u64, String)> {
    testing::live_threads()
}

/// The constants a test may set.
#[pyfunction]
fn testing_constants() -> Vec<&'static str> {
    testing::KNOBS.iter().map(|k| k.name).collect()
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyLoadFirst>()?;
    m.add_class::<PyOwnerPool>()?;
    m.add_class::<PyBackground>()?;
    m.add_class::<PyPeer>()?;
    m.add_class::<PyPeerSet>()?;
    m.add_class::<PyEngine>()?;
    m.add_function(wrap_pyfunction!(set_log_sink, m)?)?;
    m.add_function(wrap_pyfunction!(read_pool, m)?)?;
    m.add_function(wrap_pyfunction!(testing_set_io_hook, m)?)?;
    m.add_function(wrap_pyfunction!(testing_set_fault_hook, m)?)?;
    m.add_function(wrap_pyfunction!(testing_set_constant, m)?)?;
    m.add_function(wrap_pyfunction!(testing_get_constant, m)?)?;
    m.add_function(wrap_pyfunction!(testing_set_journal, m)?)?;
    m.add_function(wrap_pyfunction!(testing_constants, m)?)?;
    m.add_function(wrap_pyfunction!(testing_thread_name, m)?)?;
    m.add_function(wrap_pyfunction!(testing_live_threads, m)?)?;
    Ok(())
}

/// Entry tuples for `Entry` values (shared by bindings).
#[allow(dead_code)]
fn entries_to_py<'py>(py: Python<'py>, es: &[Entry]) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for e in es {
        out.append(entry_to_py(py, e)?)?;
    }
    Ok(out)
}
