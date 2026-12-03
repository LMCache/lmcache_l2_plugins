// SPDX-License-Identifier: Apache-2.0
//! Python bindings: the format functions (for the tests against the frozen
//! format answers) and the engine classes.

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple};
use std::sync::OnceLock;

use crate::format::{self, Entry, FormatError, KeyHash, Record, SegId, Super};

/// `PoolBusyError`, `PoolCorruptError`, `MountRefusedError` of `errors.py`,
/// registered by the Python side so native code raises the same types.
pub(crate) struct ErrorTypes {
    pub busy: Py<PyAny>,
    pub corrupt: Py<PyAny>,
    pub refused: Py<PyAny>,
}

pub(crate) static ERROR_TYPES: OnceLock<ErrorTypes> = OnceLock::new();

fn raise_typed(pick: fn(&ErrorTypes) -> &Py<PyAny>, msg: String) -> PyErr {
    Python::with_gil(|py| match ERROR_TYPES.get() {
        Some(t) => match pick(t).bind(py).call1((msg.clone(),)) {
            Ok(exc) => PyErr::from_value(exc),
            Err(e) => e,
        },
        None => PyRuntimeError::new_err(msg),
    })
}

pub(crate) fn corrupt_err(msg: String) -> PyErr {
    raise_typed(|t| &t.corrupt, msg)
}
pub(crate) fn busy_err(msg: String) -> PyErr {
    raise_typed(|t| &t.busy, msg)
}
pub(crate) fn refused_err(msg: String) -> PyErr {
    raise_typed(|t| &t.refused, msg)
}

pub(crate) fn format_err(e: FormatError) -> PyErr {
    match e {
        FormatError::Corrupt(m) => corrupt_err(m),
        FormatError::Value(m) => PyValueError::new_err(m),
    }
}

#[pyfunction]
fn set_error_types(busy: Py<PyAny>, corrupt: Py<PyAny>, refused: Py<PyAny>) {
    let _ = ERROR_TYPES.set(ErrorTypes {
        busy,
        corrupt,
        refused,
    });
}

// ----------------------------------------------------------------------
// Conversions
// ----------------------------------------------------------------------

pub(crate) fn khash_of(b: &[u8]) -> PyResult<KeyHash> {
    b.try_into()
        .map_err(|_| PyValueError::new_err("key hash must be 16 bytes"))
}

pub(crate) fn entry_to_py<'py>(py: Python<'py>, e: &Entry) -> PyResult<Bound<'py, PyTuple>> {
    PyTuple::new(
        py,
        [
            PyTuple::new(py, [e.seg.0 as u64, e.seg.1, e.seg.2 as u64])?.into_any(),
            e.off.into_pyobject(py)?.into_any(),
            e.length.into_pyobject(py)?.into_any(),
            e.fmt_fp.into_pyobject(py)?.into_any(),
            e.crc.into_pyobject(py)?.into_any(),
            PyBytes::new(py, &e.digest).into_any(),
        ],
    )
}

pub(crate) type EntryTuple = (SegId, u64, u64, u64, u32, Vec<u8>);

pub(crate) fn entry_from(t: EntryTuple) -> PyResult<Entry> {
    let digest: [u8; 16] =
        t.5.as_slice()
            .try_into()
            .map_err(|_| PyValueError::new_err("digest must be 16 bytes"))?;
    Ok(Entry {
        seg: t.0,
        off: t.1,
        length: t.2,
        fmt_fp: t.3,
        crc: t.4,
        digest,
    })
}

fn record_to_py<'py>(py: Python<'py>, r: &Record) -> PyResult<Bound<'py, PyTuple>> {
    match r {
        Record::Put { khash, e, key } => PyTuple::new(
            py,
            [
                format::REC_PUT.into_pyobject(py)?.into_any(),
                PyBytes::new(py, khash).into_any(),
                entry_to_py(py, e)?.into_any(),
                key.into_pyobject(py)?.into_any(),
            ],
        ),
        Record::Drop { seg } => PyTuple::new(
            py,
            [
                format::REC_DROP.into_pyobject(py)?.into_any(),
                PyTuple::new(py, [seg.0 as u64, seg.1, seg.2 as u64])?.into_any(),
            ],
        ),
        Record::Del { khash, seg, off } => PyTuple::new(
            py,
            [
                format::REC_DEL.into_pyobject(py)?.into_any(),
                PyBytes::new(py, khash).into_any(),
                PyTuple::new(py, [seg.0 as u64, seg.1, seg.2 as u64])?.into_any(),
                off.into_pyobject(py)?.into_any(),
            ],
        ),
    }
}

/// Bytes of any buffer-protocol object (copied; for the format functions).
fn buffer_bytes(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    let buf: PyBuffer<u8> = PyBuffer::get(obj)?;
    buf.to_vec(obj.py())
}

// ----------------------------------------------------------------------
// Format functions
// ----------------------------------------------------------------------

#[pyfunction]
fn key_hash<'py>(py: Python<'py>, storage_key: &str) -> Bound<'py, PyBytes> {
    PyBytes::new(py, &crate::checks::key_hash(storage_key.as_bytes()))
}

#[pyfunction]
#[pyo3(signature = (data, seed=0))]
fn crc32(data: &Bound<'_, PyAny>, seed: u32) -> PyResult<u32> {
    let buf: PyBuffer<u8> = PyBuffer::get(data)?;
    let slice = buffer_slice(&buf)?;
    Ok(data
        .py()
        .allow_threads(|| crate::checks::crc32(slice.get(), seed)))
}

/// A read-only view of a C-contiguous byte buffer, valid while `buf` lives.
pub(crate) struct RawSlice {
    ptr: usize,
    len: usize,
}

impl RawSlice {
    pub(crate) fn get(&self) -> &[u8] {
        // SAFETY: built from a live, C-contiguous PyBuffer that the caller
        // keeps alive for as long as this slice is used.
        unsafe { std::slice::from_raw_parts(self.ptr as *const u8, self.len) }
    }
}

pub(crate) fn buffer_slice(buf: &PyBuffer<u8>) -> PyResult<RawSlice> {
    if !buf.is_c_contiguous() {
        return Err(PyValueError::new_err("buffer must be C-contiguous"));
    }
    Ok(RawSlice {
        ptr: buf.buf_ptr() as usize,
        len: buf.len_bytes(),
    })
}

/// `format.payload_checks_parts`: `parts` is one buffer or a list of them.
#[pyfunction]
fn payload_checks<'py>(
    py: Python<'py>,
    parts: &Bound<'py, PyAny>,
    seg: SegId,
    off: u64,
    khash: &[u8],
    length: u64,
    fp: u64,
) -> PyResult<(u32, Bound<'py, PyBytes>)> {
    let khash = khash_of(khash)?;
    let objs: Vec<Bound<'py, PyAny>> = match parts.downcast::<PyList>() {
        Ok(l) => l.iter().collect(),
        Err(_) => vec![parts.clone()],
    };
    let bufs: Vec<PyBuffer<u8>> = objs
        .iter()
        .map(|o| PyBuffer::get(o))
        .collect::<PyResult<_>>()?;
    let slices: Vec<RawSlice> = bufs.iter().map(buffer_slice).collect::<PyResult<_>>()?;
    let (crc, digest) = py.allow_threads(|| {
        let views: Vec<&[u8]> = slices.iter().map(|s| s.get()).collect();
        format::payload_checks_parts(&views, seg, off, &khash, length, fp)
    });
    Ok((crc, PyBytes::new(py, &digest)))
}

#[pyfunction]
fn seal<'py>(py: Python<'py>, body: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
    let b = buffer_bytes(body)?;
    Ok(PyBytes::new(py, &format::seal(&b).map_err(format_err)?))
}

#[pyfunction]
fn unseal<'py>(
    py: Python<'py>,
    block: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyBytes>>> {
    let b = buffer_bytes(block)?;
    Ok(format::unseal(&b).map(|body| PyBytes::new(py, body)))
}

#[pyfunction]
#[pyo3(signature = (seq, epoch, nonce, log_name, version=format::FORMAT_VERSION))]
fn super_encode<'py>(
    py: Python<'py>,
    seq: u64,
    epoch: u32,
    nonce: u64,
    log_name: String,
    version: u32,
) -> Bound<'py, PyBytes> {
    let s = Super {
        seq,
        epoch,
        nonce,
        log_name,
        version,
    };
    PyBytes::new(py, &s.encode())
}

/// A decoded super: `(seq, epoch, nonce, log_name, version)`.
type SuperTuple = (u64, u32, u64, String, u32);

/// `(seq, epoch, nonce, log_name, version)` or None.
#[pyfunction]
fn super_decode(block: &Bound<'_, PyAny>) -> PyResult<Option<SuperTuple>> {
    let b = buffer_bytes(block)?;
    Ok(format::Super::decode(&b)
        .map_err(format_err)?
        .map(|s| (s.seq, s.epoch, s.nonce, s.log_name, s.version)))
}

#[pyfunction]
fn encode_put<'py>(
    py: Python<'py>,
    khash: &[u8],
    e: EntryTuple,
    storage_key: &str,
) -> PyResult<Bound<'py, PyBytes>> {
    let e = entry_from(e)?;
    if storage_key.len() > u16::MAX as usize {
        return Err(PyValueError::new_err("storage key too long"));
    }
    Ok(PyBytes::new(
        py,
        &format::encode_put(&khash_of(khash)?, &e, storage_key.as_bytes()),
    ))
}

#[pyfunction]
fn encode_drop(py: Python<'_>, seg: SegId) -> Bound<'_, PyBytes> {
    PyBytes::new(py, &format::encode_drop(seg))
}

#[pyfunction]
fn encode_del<'py>(py: Python<'py>, khash: &[u8], e: EntryTuple) -> PyResult<Bound<'py, PyBytes>> {
    Ok(PyBytes::new(
        py,
        &format::encode_del(&khash_of(khash)?, &entry_from(e)?),
    ))
}

#[pyfunction]
fn pack_blocks<'py>(
    py: Python<'py>,
    records: Vec<Vec<u8>>,
    epoch: u32,
    nonce: u64,
    first_block: u64,
) -> PyResult<Bound<'py, PyBytes>> {
    Ok(PyBytes::new(
        py,
        &format::pack_blocks(&records, epoch, nonce, first_block).map_err(format_err)?,
    ))
}

#[pyfunction]
#[pyo3(signature = (block, epoch, nonce, block_no, keys=true))]
fn parse_block<'py>(
    py: Python<'py>,
    block: &Bound<'py, PyAny>,
    epoch: u32,
    nonce: u64,
    block_no: u64,
    keys: bool,
) -> PyResult<Option<Bound<'py, PyList>>> {
    let b = buffer_bytes(block)?;
    match format::parse_block(&b, epoch, nonce, block_no, keys).map_err(format_err)? {
        None => Ok(None),
        Some(recs) => {
            let items: Vec<Bound<'py, PyTuple>> = recs
                .iter()
                .map(|r| record_to_py(py, r))
                .collect::<PyResult<_>>()?;
            Ok(Some(PyList::new(py, items)?))
        }
    }
}

#[pyfunction]
fn is_seg_name(name: &str) -> bool {
    format::is_seg_name(name)
}

#[pyfunction]
fn is_log_name(name: &str) -> bool {
    format::is_log_name(name)
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FORMAT_VERSION", format::FORMAT_VERSION)?;
    m.add("MAX_KEY_BYTES", format::MAX_KEY_BYTES)?;
    m.add_function(wrap_pyfunction!(set_error_types, m)?)?;
    m.add_function(wrap_pyfunction!(key_hash, m)?)?;
    m.add_function(wrap_pyfunction!(crc32, m)?)?;
    m.add_function(wrap_pyfunction!(payload_checks, m)?)?;
    m.add_function(wrap_pyfunction!(seal, m)?)?;
    m.add_function(wrap_pyfunction!(unseal, m)?)?;
    m.add_function(wrap_pyfunction!(super_encode, m)?)?;
    m.add_function(wrap_pyfunction!(super_decode, m)?)?;
    m.add_function(wrap_pyfunction!(encode_put, m)?)?;
    m.add_function(wrap_pyfunction!(encode_drop, m)?)?;
    m.add_function(wrap_pyfunction!(encode_del, m)?)?;
    m.add_function(wrap_pyfunction!(pack_blocks, m)?)?;
    m.add_function(wrap_pyfunction!(parse_block, m)?)?;
    m.add_function(wrap_pyfunction!(is_seg_name, m)?)?;
    m.add_function(wrap_pyfunction!(is_log_name, m)?)?;
    Ok(())
}
