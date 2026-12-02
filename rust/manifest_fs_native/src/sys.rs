// SPDX-License-Identifier: Apache-2.0
//! The engine's only door to the kernel: every open, read, write, sync,
//! truncate, close, unlink, listing and lock goes through here, with the same
//! flags and calls the Python engine makes (`os.open` adds `O_CLOEXEC`;
//! `pwritev`/`preadv`; `fdatasync` for files, `fsync` for directories; an
//! `fcntl` `F_SETLK` record lock, as `fcntl.lockf` takes).
//!
//! Test seam (§3.5 of the brief), armed only by an explicit call from a test
//! process (`lmcache_manifest_fs_native.testing_*`), never by config or the
//! environment:
//!
//! - an I/O hook called before each operation with its name, path, offset and
//!   length, which may fail it with an errno, shorten a write, apply it and
//!   then fail, or block (a hung file);
//! - a journal of each write's pre-image (read before the write) and of each
//!   returned `fdatasync`, in the format of the tests' power-loss helpers;
//! - the five crash points (`crate::testing::fault`).

use std::ffi::CString;
use std::io::{self, IoSlice, IoSliceMut};
use std::os::fd::RawFd;
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::format::BLOCK;

pub type Fd = RawFd;

/// An OS error as Python's `OSError` carries it: `str()` gives the same text
/// (`[Errno 28] No space left on device: '/path'`), so `log_error` and log
/// records read as the Python engine's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OsError {
    pub errno: i32,
    pub msg: String,
    pub filename: Option<String>,
}

impl OsError {
    pub fn new(errno: i32, msg: impl Into<String>) -> Self {
        OsError {
            errno,
            msg: msg.into(),
            filename: None,
        }
    }

    /// The error of the last failed call, with libc's `strerror` text.
    pub fn last() -> Self {
        Self::from_errno(
            io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO),
        )
    }

    pub fn from_errno(errno: i32) -> Self {
        OsError::new(errno, strerror(errno))
    }

    pub fn with_path(mut self, path: &str) -> Self {
        self.filename = Some(path.to_owned());
        self
    }
}

impl std::fmt::Display for OsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.filename {
            Some(p) => write!(f, "[Errno {}] {}: '{}'", self.errno, self.msg, p),
            None => write!(f, "[Errno {}] {}", self.errno, self.msg),
        }
    }
}

impl std::error::Error for OsError {}

impl From<io::Error> for OsError {
    fn from(e: io::Error) -> Self {
        OsError::from_errno(e.raw_os_error().unwrap_or(libc::EIO))
    }
}

/// libc `strerror`, as Python's `os.strerror`.
pub fn strerror(errno: i32) -> String {
    // SAFETY: strerror returns a pointer to a static or thread-local string.
    unsafe {
        let p = libc::strerror(errno);
        if p.is_null() {
            return format!("Unknown error {errno}");
        }
        std::ffi::CStr::from_ptr(p).to_string_lossy().into_owned()
    }
}

pub type R<T> = Result<T, OsError>;

/// A test callback run once an operation returned.
pub type Then = Box<dyn FnOnce() + Send>;

/// What the I/O hook decides for one operation.
pub enum HookAction {
    Proceed,
    /// Fail with this error before doing anything.
    Fail(OsError),
    /// A write that transfers only this many bytes (then a short write).
    Short(usize),
    /// Do the operation, then report this error.
    After(OsError),
    /// Do the operation, then run this (whatever its result).
    Then(Then),
    /// A write that reports success without writing (write-behind that has
    /// not landed yet); other operations fail with EINVAL.
    Skip,
    /// Panic here, as an engine bug would.
    Panic(String),
}

/// One operation as the hook sees it.
pub struct HookCall<'a> {
    pub op: &'static str,
    pub path: &'a str,
    pub offset: u64,
    pub length: u64,
}

pub type IoHook = Arc<dyn Fn(&HookCall) -> HookAction + Send + Sync>;

static ARMED: AtomicBool = AtomicBool::new(false);
static HOOK: RwLock<Option<IoHook>> = RwLock::new(None);
static JOURNAL: Mutex<Option<Fd>> = Mutex::new(None);

fn rearm() {
    let armed = HOOK.read().unwrap().is_some() || JOURNAL.lock().unwrap().is_some();
    ARMED.store(armed, Ordering::SeqCst);
}

/// Install or remove the I/O hook (test-only).
pub fn set_hook(hook: Option<IoHook>) {
    *HOOK.write().unwrap() = hook;
    rearm();
}

/// Start (or with None, stop) journaling writes and syncs to `path`.
pub fn set_journal(path: Option<&str>) -> R<()> {
    let mut j = JOURNAL.lock().unwrap();
    if let Some(fd) = j.take() {
        // SAFETY: closing an fd this module opened and owns.
        unsafe { libc::close(fd) };
    }
    if let Some(p) = path {
        let c = cpath(p)?;
        // SAFETY: plain open(2) of a NUL-terminated path.
        let fd = unsafe {
            libc::open(
                c.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_APPEND | libc::O_CLOEXEC,
                0o644,
            )
        };
        if fd < 0 {
            return Err(OsError::last().with_path(p));
        }
        *j = Some(fd);
    }
    drop(j);
    rearm();
    Ok(())
}

#[inline]
fn armed() -> bool {
    ARMED.load(Ordering::Relaxed)
}

/// Whether a test installed an I/O hook.
pub fn hook_armed() -> bool {
    armed() && HOOK.read().unwrap_or_else(|e| e.into_inner()).is_some()
}

/// The path of an fd, as the Python tests name files (`/proc/self/fd`);
/// only asked while a hook or journal is armed.
fn path_of(fd: Fd) -> Arc<str> {
    match std::fs::read_link(format!("/proc/self/fd/{fd}")) {
        Ok(p) => Arc::from(p.to_string_lossy().as_ref()),
        Err(_) => Arc::from(format!("fd:{fd}")),
    }
}

fn hook(op: &'static str, path: &str, offset: u64, length: u64) -> HookAction {
    let h = HOOK.read().unwrap().clone();
    match h {
        Some(h) => h(&HookCall {
            op,
            path,
            offset,
            length,
        }),
        None => HookAction::Proceed,
    }
}

/// Run `op` through the hook: `f` does the real call.
fn hooked<T>(
    op: &'static str,
    path: &str,
    offset: u64,
    length: u64,
    f: impl FnOnce() -> R<T>,
) -> R<T> {
    if !armed() {
        return f();
    }
    match hook(op, path, offset, length) {
        HookAction::Proceed | HookAction::Short(_) => f(),
        HookAction::Fail(e) => Err(e),
        HookAction::After(e) => {
            f()?;
            Err(e)
        }
        HookAction::Then(then) => {
            let r = f();
            then();
            r
        }
        HookAction::Skip => Err(OsError::new(libc::EINVAL, "skip is for writes only")),
        HookAction::Panic(msg) => panic!("{msg}"),
    }
}

pub fn cpath(p: &str) -> R<CString> {
    CString::new(std::path::Path::new(p).as_os_str().as_bytes())
        .map_err(|_| OsError::new(libc::EINVAL, "embedded null byte"))
}

#[inline]
fn cvt(r: libc::c_int) -> R<libc::c_int> {
    if r < 0 {
        Err(OsError::last())
    } else {
        Ok(r)
    }
}

#[inline]
fn cvt_sz(r: libc::ssize_t) -> R<usize> {
    if r < 0 {
        Err(OsError::last())
    } else {
        Ok(r as usize)
    }
}

// ----------------------------------------------------------------------
// Operations
// ----------------------------------------------------------------------

/// `os.open(path, flags, mode)`: Python adds `O_CLOEXEC`.
pub fn open(path: &str, flags: i32, mode: u32) -> R<Fd> {
    let c = cpath(path)?;
    let fd = hooked("open", path, 0, 0, || {
        // SAFETY: open(2) of a NUL-terminated path.
        cvt(unsafe { libc::open(c.as_ptr(), flags | libc::O_CLOEXEC, mode as libc::c_uint) })
            .map_err(|e| e.with_path(path))
    })?;
    Ok(fd)
}

/// `format.open_file`: O_DIRECT, mode 0644 for new files.
pub fn open_direct(path: &str, flags: i32) -> R<Fd> {
    open(path, flags | libc::O_DIRECT, 0o644)
}

/// `os.close`. The fd is gone afterwards even if close reports an error.
pub fn close(fd: Fd) -> R<()> {
    let path = if armed() { path_of(fd) } else { Arc::from("") };
    hooked("close", &path, 0, 0, || {
        // SAFETY: closing an fd the caller owns and no longer uses.
        cvt(unsafe { libc::close(fd) }).map(|_| ())
    })
}

/// `format.close_fds`: close each; an error is logged and the rest still close.
pub fn close_fds(fds: &[Fd]) {
    for &fd in fds {
        if let Err(e) = close(fd) {
            crate::log::exception(
                crate::log::FORMAT,
                &format!("manifest_fs: closing fd {fd} failed"),
                &e,
            );
        }
    }
}

fn journal_pre_image(fd: Fd, path: &str, offset: u64, total: usize) {
    let j = JOURNAL.lock().unwrap();
    let Some(jfd) = *j else { return };
    let mut pre = AlignedBuf::new(total);
    let mut iov = [IoSliceMut::new(pre.as_mut_slice())];
    // SAFETY: preadv into an owned, aligned buffer of `total` bytes.
    let n = unsafe {
        libc::preadv(
            fd,
            iov.as_mut_ptr() as *const libc::iovec,
            1,
            offset as libc::off_t,
        )
    };
    let n = n.max(0) as usize;
    let mut data = pre.as_slice()[..n].to_vec();
    data.resize(total, 0);
    journal_record(jfd, 0, path, offset, &data);
}

fn journal_record(jfd: Fd, kind: u8, path: &str, offset: u64, data: &[u8]) {
    let p = path.as_bytes();
    let mut rec = Vec::with_capacity(15 + p.len() + data.len());
    rec.push(kind);
    rec.extend_from_slice(&(p.len() as u16).to_le_bytes());
    rec.extend_from_slice(&offset.to_le_bytes());
    rec.extend_from_slice(&(data.len() as u32).to_le_bytes());
    rec.extend_from_slice(p);
    rec.extend_from_slice(data);
    // SAFETY: write(2) of an owned buffer to the journal fd (O_APPEND).
    let _ = unsafe { libc::write(jfd, rec.as_ptr() as *const libc::c_void, rec.len()) };
}

/// `format.pwrite_full`: one `pwritev`; a short write is EIO.
pub fn pwrite_full(fd: Fd, iov: &[IoSlice<'_>], offset: u64, total: usize) -> R<()> {
    let mut action = HookAction::Proceed;
    if armed() {
        let path = path_of(fd);
        action = hook("pwrite", &path, offset, total as u64);
        match &action {
            HookAction::Fail(e) => return Err(e.clone()),
            HookAction::Skip => return Ok(()),
            HookAction::Panic(msg) => panic!("{msg}"),
            _ => {}
        }
        journal_pre_image(fd, &path, offset, total);
    }
    let n = if let HookAction::Short(k) = action {
        // Transfer only the first k bytes, as a short pwritev would.
        let mut left = k;
        let mut part: Vec<IoSlice<'_>> = Vec::new();
        for s in iov {
            if left == 0 {
                break;
            }
            let take = s.len().min(left);
            part.push(IoSlice::new(&s[..take]));
            left -= take;
        }
        if part.is_empty() {
            0
        } else {
            // SAFETY: pwritev(2) of borrowed slices that outlive the call.
            cvt_sz(unsafe {
                libc::pwritev(
                    fd,
                    part.as_ptr() as *const libc::iovec,
                    part.len() as libc::c_int,
                    offset as libc::off_t,
                )
            })?
        }
    } else {
        // SAFETY: pwritev(2) of borrowed slices that outlive the call.
        cvt_sz(unsafe {
            libc::pwritev(
                fd,
                iov.as_ptr() as *const libc::iovec,
                iov.len() as libc::c_int,
                offset as libc::off_t,
            )
        })?
    };
    match action {
        HookAction::After(e) => return Err(e),
        HookAction::Then(then) => then(),
        _ => {}
    }
    if n != total {
        return Err(OsError::new(
            libc::EIO,
            format!("short write: {n} of {total} bytes"),
        ));
    }
    Ok(())
}

/// `os.preadv`.
pub fn preadv(fd: Fd, iov: &mut [IoSliceMut<'_>], offset: u64) -> R<usize> {
    let total: usize = iov.iter().map(|s| s.len()).sum();
    let path = if armed() { path_of(fd) } else { Arc::from("") };
    hooked("pread", &path, offset, total as u64, || {
        // SAFETY: preadv(2) into borrowed mutable slices that outlive the call.
        cvt_sz(unsafe {
            libc::preadv(
                fd,
                iov.as_mut_ptr() as *const libc::iovec,
                iov.len() as libc::c_int,
                offset as libc::off_t,
            )
        })
    })
}

/// `os.fdatasync`; journaled only once it returned.
pub fn fdatasync(fd: Fd) -> R<()> {
    let path = if armed() { path_of(fd) } else { Arc::from("") };
    hooked("fdatasync", &path, 0, 0, || {
        // SAFETY: fdatasync(2) of an open fd.
        cvt(unsafe { libc::fdatasync(fd) }).map(|_| ())
    })?;
    if armed() {
        if let Some(jfd) = *JOURNAL.lock().unwrap() {
            journal_record(jfd, 1, &path, 0, &[]);
        }
    }
    Ok(())
}

/// `os.fsync` (directories).
pub fn fsync(fd: Fd) -> R<()> {
    let path = if armed() { path_of(fd) } else { Arc::from("") };
    hooked("fsync", &path, 0, 0, || {
        // SAFETY: fsync(2) of an open fd.
        cvt(unsafe { libc::fsync(fd) }).map(|_| ())
    })
}

/// `os.ftruncate`.
pub fn ftruncate(fd: Fd, len: u64) -> R<()> {
    let path = if armed() { path_of(fd) } else { Arc::from("") };
    hooked("ftruncate", &path, len, 0, || {
        // SAFETY: ftruncate(2) of an open fd.
        cvt(unsafe { libc::ftruncate(fd, len as libc::off_t) }).map(|_| ())
    })
}

/// `os.fstat(fd).st_size`.
pub fn fstat_size(fd: Fd) -> R<u64> {
    // SAFETY: libc::stat is plain data; all-zero is a valid value.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstat(2) writes into `st`, which outlives the call.
    cvt(unsafe { libc::fstat(fd, &mut st) })?;
    Ok(st.st_size as u64)
}

/// `os.stat(path).st_size`.
pub fn stat_size(path: &str) -> R<u64> {
    let c = cpath(path)?;
    hooked("stat", path, 0, 0, || {
        // SAFETY: libc::stat is plain data; all-zero is a valid value.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: stat(2) of a NUL-terminated path (`c` outlives the call)
        // into `st`.
        cvt(unsafe { libc::stat(c.as_ptr(), &mut st) }).map_err(|e| e.with_path(path))?;
        Ok(st.st_size as u64)
    })
}

/// `os.unlink`.
pub fn unlink(path: &str) -> R<()> {
    let c = cpath(path)?;
    hooked("unlink", path, 0, 0, || {
        // SAFETY: unlink(2) of a NUL-terminated path.
        cvt(unsafe { libc::unlink(c.as_ptr()) })
            .map(|_| ())
            .map_err(|e| e.with_path(path))
    })
}

/// `os.listdir`: names, without `.` and `..`. Names that are not UTF-8 are
/// skipped (none matches a pool file name).
pub fn listdir(path: &str) -> R<Vec<String>> {
    hooked("listdir", path, 0, 0, || {
        let mut out = Vec::new();
        let rd = std::fs::read_dir(path).map_err(|e| OsError::from(e).with_path(path))?;
        for ent in rd {
            let ent = ent.map_err(|e| OsError::from(e).with_path(path))?;
            if let Ok(s) = ent.file_name().into_string() {
                out.push(s);
            }
        }
        Ok(out)
    })
}

/// `os.mkdir(path, 0o777)`.
pub fn mkdir(path: &str) -> R<()> {
    let c = cpath(path)?;
    hooked("mkdir", path, 0, 0, || {
        // SAFETY: mkdir(2) of a NUL-terminated path.
        cvt(unsafe { libc::mkdir(c.as_ptr(), 0o777) })
            .map(|_| ())
            .map_err(|e| e.with_path(path))
    })
}

fn is_dir(path: &str) -> bool {
    std::fs::metadata(path).map(|m| m.is_dir()).unwrap_or(false)
}

/// `os.makedirs(path, exist_ok=True)`.
pub fn makedirs(path: &str) -> R<()> {
    let p = std::path::Path::new(path);
    if let Some(parent) = p.parent() {
        let ps = parent.to_string_lossy();
        if !ps.is_empty() && !std::path::Path::new(&*ps).exists() {
            match makedirs(&ps) {
                Ok(()) => {}
                Err(e) if e.errno == libc::EEXIST => {}
                Err(e) => return Err(e),
            }
        }
    }
    match mkdir(path) {
        Ok(()) => Ok(()),
        Err(e) if is_dir(path) && e.errno == libc::EEXIST => Ok(()),
        Err(e) => Err(e),
    }
}

/// `fcntl.lockf(fd, LOCK_EX | LOCK_NB)`: an `F_SETLK` write lock on the whole
/// file. A POSIX record lock, so Python and native owners exclude each other.
pub fn lockf_ex_nb(fd: Fd) -> R<()> {
    let path = if armed() { path_of(fd) } else { Arc::from("") };
    hooked("lockf", &path, 0, 0, || {
        // SAFETY: libc::flock is plain data; all-zero is a valid value.
        let mut fl: libc::flock = unsafe { std::mem::zeroed() };
        fl.l_type = libc::F_WRLCK as libc::c_short;
        fl.l_whence = libc::SEEK_SET as libc::c_short;
        fl.l_start = 0;
        fl.l_len = 0;
        // SAFETY: F_SETLK reads the flock `fl` (the fields fcntl.lockf sets),
        // which outlives the call.
        cvt(unsafe { libc::fcntl(fd, libc::F_SETLK, &fl) }).map(|_| ())
    })
}

/// `os.path.realpath` (the path itself if it cannot be resolved).
pub fn realpath(path: &str) -> String {
    std::fs::canonicalize(path)
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| path.to_owned())
}

/// A named point of the engine (test-only): the hook sees op `point` with
/// `name` as the path, and may hold it or fail it (an `OSError` there).
pub fn point(name: &str) -> R<()> {
    hooked("point", name, 0, 0, || Ok(()))
}

/// Ask the hook whether a thread may start (`threading.Thread.start` in the
/// tests); Err means "cannot start a thread".
pub fn thread_start_allowed(name: &str) -> R<()> {
    hooked("thread_start", name, 0, 0, || Ok(()))
}

/// `os.path.join` for the two-part joins the engine makes.
pub fn join(a: &str, b: &str) -> String {
    if b.starts_with('/') {
        b.to_owned()
    } else if a.is_empty() || a.ends_with('/') {
        format!("{a}{b}")
    } else {
        format!("{a}/{b}")
    }
}

// ----------------------------------------------------------------------
// Aligned buffers (format.aligned_buffer)
// ----------------------------------------------------------------------

/// A zeroed, page-aligned buffer for O_DIRECT, at least one block.
pub struct AlignedBuf {
    ptr: *mut u8,
    len: usize,
    cap: usize,
}

// SAFETY: an owned heap allocation with no interior sharing.
unsafe impl Send for AlignedBuf {}

impl AlignedBuf {
    pub fn new(len: usize) -> Self {
        let cap = len.max(BLOCK).div_ceil(BLOCK) * BLOCK;
        let layout = std::alloc::Layout::from_size_align(cap, BLOCK).unwrap();
        // SAFETY: a non-zero-sized layout; null is handled below.
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        AlignedBuf { ptr, len, cap }
    }

    pub fn from_bytes(data: &[u8]) -> Self {
        let mut b = AlignedBuf::new(data.len());
        b.as_mut_slice().copy_from_slice(data);
        b
    }

    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: ptr is valid for cap >= len bytes, initialized (zeroed).
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: as above, and &mut self gives exclusive access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }

    /// The whole allocation (a multiple of BLOCK).
    pub fn full_mut(&mut self) -> &mut [u8] {
        // SAFETY: ptr is valid for cap bytes.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.cap) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        let layout = std::alloc::Layout::from_size_align(self.cap, BLOCK).unwrap();
        // SAFETY: allocated in new() with this layout.
        unsafe { std::alloc::dealloc(self.ptr, layout) };
    }
}

/// Write one buffer with `pwrite_full`.
pub fn pwrite_buf(fd: Fd, data: &[u8], offset: u64) -> R<()> {
    let buf = AlignedBuf::from_bytes(data);
    pwrite_full(fd, &[IoSlice::new(buf.as_slice())], offset, data.len())
}

/// `format.read_blocks`-style read of `nblocks` at block `first`.
pub fn pread_blocks(fd: Fd, first: u64, nblocks: usize) -> R<(AlignedBuf, usize)> {
    let mut buf = AlignedBuf::new(nblocks * BLOCK);
    let n = {
        let mut iov = [IoSliceMut::new(buf.as_mut_slice())];
        preadv(fd, &mut iov, first * BLOCK as u64)?
    };
    Ok((buf, n))
}
