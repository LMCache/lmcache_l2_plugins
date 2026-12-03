// SPDX-License-Identifier: Apache-2.0
//! The owner side of a manifest_fs pool: segments, the manifest log, eviction.
//! A port of `pool.py` (`OwnerPool`, `LoadFirst`, `read_object`,
//! `write_object`) with the same locks, the same order of durable steps and
//! the same syscalls; comments name the Python method each part mirrors.
//!
//! Lock order, as in Python: `log` (`_log_lock`) before `inner` (`_lock`);
//! `evict` before both; `report` (`_report_lock`) after `evict` and before
//! `inner`, never taken under `log`, held across the index-change callbacks
//! (so those never store; see `report`); `pending`, `bg` and `log_error`
//! are leaves. `inner` is never held across a syscall, a callback or a log
//! record, so binding code may take it while holding the GIL.
//!
//! Errors keep Python's classes apart (`PoolError`): only `Os` is an
//! `OSError`, which the rotation and append paths catch; the others
//! propagate as Python's exceptions do.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{IoSlice, IoSliceMut};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

use crate::format::{self, Entry, FormatError, KeyHash, Record, SegId, Super, BLOCK};
use crate::iopool::{panic_text, run_all, IoPool};
use crate::log;
use crate::sync::{monotonic, secs, Event, RLock, TimedMutex};
use crate::sys::{self, AlignedBuf, Fd, OsError, R};
use crate::testing::{self, HookFailed};
use crate::CallbackError;

pub const SEGMENTS_PER_POOL: u64 = 128;
pub const MIN_SEGMENT_BYTES: u64 = 64 << 20;
pub const MAX_SEGMENT_BYTES: u64 = 1 << 30;
const B: u64 = BLOCK as u64;

// ----------------------------------------------------------------------
// Errors
// ----------------------------------------------------------------------

/// What the pool raises, by Python exception class.
#[derive(Debug)]
pub enum PoolError {
    /// `ValueError`.
    Value(String),
    /// `PoolBusyError`.
    Busy(String),
    /// `PoolCorruptError`.
    Corrupt(String),
    /// `MountRefusedError`.
    Refused(String),
    /// `OSError`.
    Os(OsError),
    /// A listener or the fault hook raised: re-raised unchanged.
    Callback(CallbackError),
}

pub type PR<T> = Result<T, PoolError>;

impl From<OsError> for PoolError {
    fn from(e: OsError) -> Self {
        PoolError::Os(e)
    }
}

impl From<HookFailed> for PoolError {
    fn from(h: HookFailed) -> Self {
        PoolError::Callback(h.0)
    }
}

impl From<FormatError> for PoolError {
    fn from(e: FormatError) -> Self {
        match e {
            FormatError::Corrupt(m) => PoolError::Corrupt(m),
            FormatError::Value(m) => PoolError::Value(m),
        }
    }
}

impl std::fmt::Display for PoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PoolError::Value(s)
            | PoolError::Busy(s)
            | PoolError::Corrupt(s)
            | PoolError::Refused(s) => f.write_str(s),
            PoolError::Os(e) => write!(f, "{e}"),
            PoolError::Callback(e) => write!(f, "{e}"),
        }
    }
}

/// `(kind, storage keys, sizes)` of one index change not reported yet.
type IndexEvent = (&'static str, Vec<Arc<str>>, Vec<u64>);

/// `(storage keys, sizes)` of published or dropped objects.
pub type KeysCallback = Arc<dyn Fn(&[Arc<str>], &[u64]) -> Result<(), CallbackError> + Send + Sync>;

/// The in-process guard against a second owner of one pool directory
/// (`pool._owned`; fcntl locks never conflict within a process). The
/// bindings back it with the Python set, so the engines exclude each other.
pub trait OwnedGuard: Send + Sync {
    /// Claim `real_dir`; false if an owner of this process holds it.
    fn claim(&self, real_dir: &str) -> bool;
    fn release(&self, real_dir: &str);
}

/// The guard of a process without Python (cargo tests).
pub struct LocalGuard;

fn local_owned() -> &'static Mutex<HashSet<String>> {
    static S: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(HashSet::new()))
}

impl OwnedGuard for LocalGuard {
    fn claim(&self, real_dir: &str) -> bool {
        local_owned().lock().unwrap().insert(real_dir.to_owned())
    }
    fn release(&self, real_dir: &str) {
        local_owned().lock().unwrap().remove(real_dir);
    }
}

pub struct PoolConfig {
    pub root: String,
    pub pool_id: String,
    pub capacity_bytes: u64,
    pub streams: usize,
    pub write_threads: Option<usize>,
    pub sync_log: bool,
    pub load_priority: bool,
    pub guard: Arc<dyn OwnedGuard>,
}

/// One object of a store batch: `(key_hash, storage_key, payload, fmt_fp)`.
pub struct StoreItem<'a> {
    pub khash: KeyHash,
    pub skey: Arc<str>,
    pub src: &'a [u8],
    pub fp: u64,
}

// ----------------------------------------------------------------------
// LoadFirst
// ----------------------------------------------------------------------

struct GateState {
    reads: usize,
    writes: usize,
    closed: bool,
}

/// `pool.LoadFirst`: loads before stores on a shared bandwidth. While any
/// object read is in flight, at most `few` object writes run, else `many`.
pub struct LoadFirst {
    pub many: usize,
    pub few: usize,
    st: Mutex<GateState>,
    cv: Condvar,
}

impl LoadFirst {
    pub fn new(many: usize, few: usize) -> Self {
        LoadFirst {
            many,
            few: few.min(many).max(1),
            st: Mutex::new(GateState {
                reads: 0,
                writes: 0,
                closed: false,
            }),
            cv: Condvar::new(),
        }
    }

    /// Fail every write waiting for a slot, and every later one.
    pub fn close(&self) {
        self.st.lock().unwrap().closed = true;
        self.cv.notify_all();
    }

    pub fn read_begin(&self) {
        self.st.lock().unwrap().reads += 1;
    }

    pub fn read_end(&self) {
        let mut st = self.st.lock().unwrap();
        st.reads -= 1;
        if st.reads == 0 {
            self.cv.notify_all();
        }
    }

    /// Take a write slot; ESHUTDOWN once the pool closed.
    pub fn write_begin(&self) -> R<()> {
        let mut st = self.st.lock().unwrap();
        while !st.closed && st.writes >= if st.reads > 0 { self.few } else { self.many } {
            st = self
                .cv
                .wait_timeout(st, Duration::from_millis(100))
                .unwrap()
                .0;
        }
        if st.closed {
            return Err(OsError::new(libc::ESHUTDOWN, "manifest_fs pool closed"));
        }
        st.writes += 1;
        Ok(())
    }

    pub fn write_end(&self) {
        self.st.lock().unwrap().writes -= 1;
        self.cv.notify_one();
    }

    /// `(reads, writes)` in flight (tests).
    pub fn counts(&self) -> (usize, usize) {
        let st = self.st.lock().unwrap();
        (st.reads, st.writes)
    }
}

// ----------------------------------------------------------------------
// Object I/O
// ----------------------------------------------------------------------

thread_local! {
    /// This thread's reusable 4 KiB O_DIRECT buffer for a payload's last block.
    static TAIL: std::cell::RefCell<AlignedBuf> = std::cell::RefCell::new(AlignedBuf::new(BLOCK));
}

/// `pool.write_object`: the payload with one `pwritev`; only the last
/// partial block goes through the bounce buffer.
pub fn write_object(fd: Fd, e: &Entry, src: &[u8]) -> R<()> {
    let len = e.length as usize;
    let prefix = len / BLOCK * BLOCK;
    let tail = len - prefix;
    TAIL.with(|t| {
        let mut pad = t.borrow_mut();
        let p = pad.full_mut();
        if tail > 0 {
            p[..tail].copy_from_slice(&src[prefix..len]);
            p[tail..BLOCK].fill(0);
        }
        let mut iov: Vec<IoSlice<'_>> = Vec::with_capacity(2);
        if prefix > 0 {
            iov.push(IoSlice::new(&src[..prefix]));
        }
        if tail > 0 {
            iov.push(IoSlice::new(&p[..BLOCK]));
        }
        sys::pwrite_full(fd, &iov, e.off, e.alloc() as usize)
    })
}

/// `pool.read_object`: read and validate one object into `dst`. Accepts
/// only an exact-length read whose CRC32 and XXH3-128, bound to `e`'s
/// identity, equal `e`'s. Bytes outside `dst` are never written; on a miss
/// `dst` may hold garbage. Returns None or the miss reason (`expired`: past
/// `deadline`, a `monotonic()` time after which `dst` may hold another
/// object, its buffer reused; checked right before the read).
pub fn read_object(
    fd: Fd,
    khash: &KeyHash,
    e: &Entry,
    dst: &mut [u8],
    fmt_fp: u64,
    gate: Option<&LoadFirst>,
    deadline: Option<f64>,
) -> Option<&'static str> {
    if dst.len() as u64 != e.length {
        return Some("length");
    }
    if fmt_fp != e.fmt_fp {
        return Some("fmt");
    }
    struct End<'a>(Option<&'a LoadFirst>);
    impl Drop for End<'_> {
        fn drop(&mut self) {
            if let Some(g) = self.0 {
                g.read_end();
            }
        }
    }
    if let Some(g) = gate {
        g.read_begin();
    }
    let _end = End(gate);
    if expired(deadline) {
        return Some("expired");
    }
    read_object_inner(fd, khash, e, dst)
}

/// Whether `deadline` (a `monotonic()` time) has passed.
pub fn expired(deadline: Option<f64>) -> bool {
    deadline.is_some_and(|d| monotonic() > d)
}

fn read_object_inner(fd: Fd, khash: &KeyHash, e: &Entry, dst: &mut [u8]) -> Option<&'static str> {
    let len = e.length as usize;
    let prefix = len / BLOCK * BLOCK;
    let tail = len - prefix;
    TAIL.with(|t| {
        let mut bounce = t.borrow_mut();
        let b = bounce.full_mut();
        let n = {
            let (head, _) = dst.split_at_mut(prefix);
            let mut iov: Vec<IoSliceMut<'_>> = Vec::with_capacity(2);
            if prefix > 0 {
                iov.push(IoSliceMut::new(head));
            }
            if tail > 0 {
                iov.push(IoSliceMut::new(&mut b[..BLOCK]));
            }
            match sys::preadv(fd, &mut iov, e.off) {
                Ok(n) => n,
                Err(err) => {
                    return Some(if err.errno == libc::EINVAL {
                        "einval"
                    } else {
                        "errno"
                    })
                }
            }
        };
        if n as u64 != e.alloc() {
            return Some("short");
        }
        let got = if tail > 0 {
            format::payload_checks_parts(
                &[&dst[..prefix], &b[..tail]],
                e.seg,
                e.off,
                khash,
                e.length,
                e.fmt_fp,
            )
        } else {
            format::payload_checks_parts(&[&dst[..prefix]], e.seg, e.off, khash, e.length, e.fmt_fp)
        };
        if got != (e.crc, e.digest) {
            return Some("crc");
        }
        if tail > 0 {
            dst[prefix..].copy_from_slice(&b[..tail]);
        }
        None
    })
}

// ----------------------------------------------------------------------
// format.py's super and log helpers
// ----------------------------------------------------------------------

/// `format.read_supers`: the valid copies, newest first.
pub fn read_supers(fd: Fd) -> PR<Vec<Super>> {
    let mut buf = AlignedBuf::new(2 * BLOCK);
    let n = {
        let mut iov = [IoSliceMut::new(buf.as_mut_slice())];
        sys::preadv(fd, &mut iov, 0)?
    };
    Ok(format::decode_supers(&buf.as_slice()[..n])?)
}

/// `format.read_super`.
pub fn read_super(fd: Fd) -> PR<Option<Super>> {
    Ok(read_supers(fd)?.into_iter().next())
}

/// The engine's offline reader: the live objects of the pool in `dir`, as
/// its current log says (`(key hash, storage key, entry)`, oldest first).
/// It reads the files only: no lock, no writes, no recovery; a pool being
/// written may show a prefix of what its owner acknowledged. A pool with no
/// super, or one that names no log yet, holds nothing.
pub fn read_pool(dir: &str) -> PR<Vec<(KeyHash, String, Entry)>> {
    let opened = |name: &str| match sys::open(&format!("{dir}/{name}"), libc::O_RDONLY, 0) {
        Ok(fd) => Ok(Some(fd)),
        Err(e) if e.errno == libc::ENOENT => Ok(None),
        Err(e) => Err(PoolError::Os(e)),
    };
    let Some(sfd) = opened("super")? else {
        return Ok(Vec::new());
    };
    let sb = read_super(sfd);
    let _ = sys::close(sfd);
    let Some(sb) = sb? else {
        return Ok(Vec::new());
    };
    if sb.log_name.is_empty() {
        return Ok(Vec::new());
    }
    let Some(lfd) = opened(&sb.log_name)? else {
        return Ok(Vec::new());
    };
    // Replayed as a peer replays it (`_Table.apply`), in log order.
    let mut order: Vec<KeyHash> = Vec::new();
    let mut live: HashMap<KeyHash, (String, Entry)> = HashMap::new();
    let res = read_log_with(lfd, sb.epoch, sb.nonce, 0, true, |rec| match rec {
        Record::Put { khash, e, key } => {
            order.push(khash);
            live.insert(khash, (key, e));
        }
        Record::Del { khash, seg, off } => {
            if live
                .get(&khash)
                .is_some_and(|(_, e)| e.seg == seg && e.off == off)
            {
                live.remove(&khash);
            }
        }
        Record::Drop { seg } => live.retain(|_, (_, e)| e.seg != seg),
    });
    let _ = sys::close(lfd);
    res?;
    // Each live key once, at its newest put.
    let mut seen = HashSet::new();
    let mut out: Vec<_> = order
        .iter()
        .rev()
        .filter(|k| seen.insert(**k))
        .filter_map(|k| live.remove(k).map(|(key, e)| (*k, key, e)))
        .collect();
    out.reverse();
    Ok(out)
}

/// `format.write_super`: over the older copy (`seq % 2`), then sync.
pub fn write_super(fd: Fd, sb: &Super) -> R<()> {
    if sys::hook_armed() {
        // Test seam (`format.write_super` in the Python engine's tests).
        sys::point(&format!("write_super:{}", sb.log_name))?;
    }
    sys::pwrite_buf(fd, &sb.encode(), (sb.seq % 2) * B)?;
    sys::fdatasync(fd)
}

/// `format.probe_direct`.
pub fn probe_direct(fd: Fd, offset: u64) -> R<()> {
    let mut buf = AlignedBuf::new(BLOCK);
    buf.as_mut_slice()[..8].copy_from_slice(b"DFSPROBE");
    sys::pwrite_full(fd, &[IoSlice::new(buf.as_slice())], offset, BLOCK)?;
    let mut back = AlignedBuf::new(BLOCK);
    let n = {
        let mut iov = [IoSliceMut::new(back.as_mut_slice())];
        sys::preadv(fd, &mut iov, offset)?
    };
    if n != BLOCK || &back.as_slice()[..8] != b"DFSPROBE" {
        return Err(OsError::new(
            libc::EIO,
            "O_DIRECT probe read back wrong bytes",
        ));
    }
    Ok(())
}

/// `format.read_log`: the records of a log from `first` to its end, through
/// `read_blocks` (one block first, doubling up to `READ_MAX_BLOCKS` while
/// every block is valid).
/// Each block's records go to `apply`; returns the next block.
pub fn read_log_with<F: FnMut(Record)>(
    fd: Fd,
    epoch: u32,
    nonce: u64,
    first: u64,
    keys: bool,
    mut apply: F,
) -> PR<u64> {
    let mut block_no = first;
    let mut want = 1usize;
    loop {
        let (buf, n) = sys::pread_blocks(fd, block_no, want)?;
        let data = buf.as_slice();
        for i in 0..n / BLOCK {
            let blk = &data[i * BLOCK..(i + 1) * BLOCK];
            let mut recs = 0usize;
            let mut counted = |r: Record| {
                recs += 1;
                apply(r)
            };
            if !format::parse_block_with(blk, epoch, nonce, block_no, keys, &mut counted)? {
                return Ok(block_no);
            }
            if sys::hook_armed() {
                // Test seam: the records applied per block (`_Table.apply`).
                sys::point(&format!("log_block:{recs}"))?;
            }
            block_no += 1;
        }
        if n < want * BLOCK {
            return Ok(block_no);
        }
        want = (2 * want).min(testing::READ_MAX_BLOCKS.get().max(1) as usize);
    }
}

fn pack(recs: &[impl AsRef<[u8]>], sb: &Super, first: u64) -> PR<Vec<u8>> {
    Ok(format::pack_blocks(recs, sb.epoch, sb.nonce, first)?)
}

/// `pool._fsync_dir`.
fn fsync_dir(path: &str) -> R<()> {
    let fd = sys::open(path, libc::O_RDONLY, 0o777)?;
    let r = sys::fsync(fd);
    let c = sys::close(fd);
    match c {
        Err(e) => Err(e),
        Ok(()) => r,
    }
}

/// `pool._makedirs`: survives another client creating a parent first.
fn makedirs_retry(path: &str) -> R<()> {
    let mut attempt = 0;
    loop {
        let r = if sys::hook_armed() {
            // Test seam (`os.makedirs` in the Python engine's tests).
            sys::point(&format!("makedirs:{path}")).and_then(|()| sys::makedirs(path))
        } else {
            sys::makedirs(path)
        };
        match r {
            Err(e) if e.errno == libc::ENOENT && attempt < 2 => {
                let gp = std::path::Path::new(path)
                    .parent()
                    .and_then(|p| p.parent())
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_default();
                sys::listdir(if gp.is_empty() { "." } else { &gp })?;
                attempt += 1;
            }
            r => return r,
        }
    }
}

/// `pool._unlink`: a failure only leaks space.
fn unlink_quiet(path: &str) {
    match sys::unlink(path) {
        Ok(()) => {}
        Err(e) if e.errno == libc::ENOENT => {}
        Err(e) => log::exception(log::POOL, &format!("manifest_fs: cannot remove {path}"), &e),
    }
}

/// `secrets.randbits(63)`.
fn random_nonce() -> u64 {
    let mut b = [0u8; 8];
    let mut got = 0usize;
    while got < 8 {
        // SAFETY: getrandom(2) into the rest of an owned 8-byte buffer.
        let n = unsafe { libc::getrandom(b[got..].as_mut_ptr() as *mut libc::c_void, 8 - got, 0) };
        if n < 0 {
            if std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            // No getrandom: the nonce only has to differ between starts.
            let mut f = std::fs::File::open("/dev/urandom").expect("no randomness source");
            std::io::Read::read_exact(&mut f, &mut b).expect("no randomness source");
            break;
        }
        got += n as usize;
    }
    u64::from_le_bytes(b) >> 1
}

// ----------------------------------------------------------------------
// State
// ----------------------------------------------------------------------

#[derive(Clone)]
struct Slot {
    e: Entry,
    skey: Arc<str>,
    /// Insertion order of the Python dict `_index`: a new key takes the next
    /// number, a reassigned key keeps its own, a deleted key loses it.
    ord: u64,
}

struct SegKeys {
    seq: u64,
    keys: Vec<KeyHash>,
}

/// What `_lock` guards: `_index`, `_segs`, `_seg_size`, `_seg_fds`, ...
struct Inner {
    index: HashMap<KeyHash, Slot>,
    next_ord: u64,
    /// `_segs`, an OrderedDict: oldest first through `seg_order`.
    segs: HashMap<SegId, SegKeys>,
    seg_order: BTreeMap<u64, SegId>,
    next_seg_seq: u64,
    seg_size: HashMap<SegId, u64>,
    /// `sum(_seg_size.values())`, kept as it changes.
    used_bytes: u64,
    seg_fds: HashMap<SegId, Fd>,
    open: Vec<Option<(SegId, u64)>>,
    writing: HashMap<SegId, usize>,
    placing: HashSet<KeyHash>,
    rr: usize,
    seg_n: u32,
    dropped_segments: u64,
    sealed: u64,
    expired_stores: u64,
    /// Times the segments' total size went down (`_freed`).
    freed: u64,
    /// Index changes not reported yet, `(kind, storage keys, sizes)`, queued
    /// as they happen; `report` drains them in that order.
    events: VecDeque<IndexEvent>,
}

impl Inner {
    fn index_set(&mut self, k: KeyHash, e: Entry, skey: Arc<str>) {
        match self.index.get_mut(&k) {
            Some(s) => {
                s.e = e;
                s.skey = skey;
            }
            None => {
                let ord = self.next_ord;
                self.next_ord += 1;
                self.index.insert(k, Slot { e, skey, ord });
            }
        }
    }

    fn segs_setdefault(&mut self, seg: SegId) -> &mut Vec<KeyHash> {
        if !self.segs.contains_key(&seg) {
            let seq = self.next_seg_seq;
            self.next_seg_seq += 1;
            self.seg_order.insert(seq, seg);
            self.segs.insert(
                seg,
                SegKeys {
                    seq,
                    keys: Vec::new(),
                },
            );
        }
        &mut self.segs.get_mut(&seg).unwrap().keys
    }

    fn segs_pop(&mut self, seg: &SegId) -> Option<Vec<KeyHash>> {
        let sk = self.segs.remove(seg)?;
        self.seg_order.remove(&sk.seq);
        Some(sk.keys)
    }

    fn segs_in_order(&self) -> impl Iterator<Item = (&SegId, &Vec<KeyHash>)> {
        self.seg_order
            .values()
            .map(move |s| (s, &self.segs[s].keys))
    }

    fn size_set(&mut self, seg: SegId, size: u64) {
        if let Some(old) = self.seg_size.insert(seg, size) {
            self.used_bytes -= old;
        }
        self.used_bytes += size;
    }

    fn size_pop(&mut self, seg: &SegId) -> Option<u64> {
        let old = self.seg_size.remove(seg)?;
        self.used_bytes -= old;
        Some(old)
    }

    /// `_live_locked`: every indexed object, oldest segment first.
    fn live(&self) -> Vec<(KeyHash, Arc<str>, Entry)> {
        let mut out = Vec::with_capacity(self.index.len());
        for (seg, keys) in self.segs_in_order() {
            // A segment lists a key once per PUT: stored, deleted, stored again.
            let mut seen: HashSet<&KeyHash> = HashSet::with_capacity(keys.len());
            for k in keys {
                if !seen.insert(k) {
                    continue;
                }
                if let Some(s) = self.index.get(k) {
                    if s.e.seg == *seg {
                        out.push((*k, s.skey.clone(), s.e));
                    }
                }
            }
        }
        out
    }
}

/// `_NewLog`: a log being written by a rotation, not yet named in `super`.
struct NewLog {
    name: String,
    sb: Super,
    st: Mutex<NewLogState>,
    /// The write ended (`fd < 0`: it failed).
    written: Event,
    /// The background thread ended (`thread.join`).
    finished: Event,
}

struct NewLogState {
    fd: Fd,
    next: u64,
    cap: u64,
    /// Records appended to the current log since this one started.
    recs: Vec<Vec<u8>>,
    /// Never to be named: its thread removes it.
    abandoned: bool,
}

impl NewLog {
    fn new(name: String, sb: Super) -> Arc<Self> {
        Arc::new(NewLog {
            name,
            sb,
            st: Mutex::new(NewLogState {
                fd: -1,
                next: 0,
                cap: 0,
                recs: Vec::new(),
                abandoned: false,
            }),
            written: Event::new(),
            finished: Event::new(),
        })
    }

    fn fd(&self) -> Fd {
        self.st.lock().unwrap().fd
    }
}

/// What `_log_lock` guards.
struct LogState {
    sb: Super,
    log_fd: Fd,
    log_next: u64,
    log_cap: u64,
    log_n: i64,
    prev_log: String,
    unsettled: Vec<String>,
    rotate_after: f64,
    bg_after: f64,
    lock_fd: Fd,
    super_fd: Fd,
    released: bool,
}

/// `_Batch`: records waiting for the next group commit, and their entries.
struct Batch {
    recs: Vec<Vec<u8>>,
    puts: Vec<(KeyHash, Arc<str>, Entry)>,
    /// `(done, ok)`
    st: Mutex<(bool, bool)>,
}

impl Batch {
    fn new(recs: Vec<Vec<u8>>, puts: Vec<(KeyHash, Arc<str>, Entry)>) -> Arc<Self> {
        Arc::new(Batch {
            recs,
            puts,
            st: Mutex::new((false, false)),
        })
    }

    fn ok(&self) -> bool {
        self.st.lock().unwrap().1
    }
}

/// `OwnerPool.status()`.
#[derive(Clone, Debug)]
pub struct PoolStatus {
    pub log_error: Option<String>,
    pub objects: usize,
    pub segments: usize,
    pub used_bytes: u64,
    pub dropped_segments: u64,
    pub sealed: u64,
    pub expired_stores: u64,
}

/// `(index, segment order)` at one instant.
struct Snapshot {
    index: Vec<(KeyHash, Slot)>,
    segs: Vec<SegId>,
}

/// One server's pool: append, publish, drop whole segments. Every method
/// may be called from any thread.
pub struct OwnerPool {
    pub root: String,
    pub pool_id: String,
    pub dir: String,
    pub capacity_bytes: u64,
    pub segment_bytes: u64,
    pub max_segment_bytes: u64,
    pub max_object_bytes: u64,
    pub sync_log: bool,
    real_dir: String,
    guard: Arc<dyn OwnedGuard>,
    epoch: AtomicU32,
    nonce: OnceLock<u64>,
    log_error: Mutex<Option<String>>,
    superseded: AtomicU32,
    closed: AtomicBool,
    inner: Mutex<Inner>,
    log: TimedMutex<LogState>,
    bg: Mutex<Option<Arc<NewLog>>>,
    pending: Mutex<Vec<Arc<Batch>>>,
    evict: Mutex<()>,
    pub gate: Arc<LoadFirst>,
    writers: IoPool,
    on_stored: Mutex<Option<KeysCallback>>,
    on_deleted: Mutex<Option<KeysCallback>>,
    on_dropped: Mutex<Option<KeysCallback>>,
    /// One reporter of `events` at a time (`_report_lock`).
    report: RLock,
    me: Weak<OwnerPool>,
}

/// `(index in the batch, key hash, storage key, payload, placement)`.
type Placed<'a> = (usize, KeyHash, Arc<str>, &'a [u8], Entry);
type Written = (usize, KeyHash, Arc<str>, Entry);

impl OwnerPool {
    /// `OwnerPool.__init__`: open or create the pool and replay its newest
    /// manifest.
    pub fn open(cfg: PoolConfig) -> PR<Arc<Self>> {
        let streams = cfg.streams;
        let cap = cfg.capacity_bytes;
        let target = format::round_up(cap / SEGMENTS_PER_POOL, B);
        let segment_bytes = target.clamp(MIN_SEGMENT_BYTES, MAX_SEGMENT_BYTES);
        let max_segment_bytes = cap / (streams as u64 + 2) / B * B;
        if max_segment_bytes < 4 * B || streams == 0 {
            return Err(PoolError::Value(format!(
                "capacity_bytes is too small for {streams} streams"
            )));
        }
        let max_object_bytes = max_segment_bytes / (2 * B) * B;
        let n = cfg.write_threads.filter(|&w| w > 0).unwrap_or(streams);
        let few = if cfg.load_priority { (n / 8).max(2) } else { n };
        let dir = sys::join(&sys::join(&cfg.root, "pools"), &cfg.pool_id);
        makedirs_retry(&dir)?;
        let real_dir = sys::realpath(&dir);
        if !cfg.guard.claim(&real_dir) {
            return Err(PoolError::Busy(format!("{dir} is owned in this process")));
        }
        let pool = Arc::new_cyclic(|me| OwnerPool {
            root: cfg.root.clone(),
            pool_id: cfg.pool_id.clone(),
            dir: dir.clone(),
            capacity_bytes: cap,
            segment_bytes,
            max_segment_bytes,
            max_object_bytes,
            sync_log: cfg.sync_log,
            real_dir,
            guard: cfg.guard.clone(),
            epoch: AtomicU32::new(0),
            nonce: OnceLock::new(),
            log_error: Mutex::new(None),
            superseded: AtomicU32::new(0),
            closed: AtomicBool::new(false),
            inner: Mutex::new(Inner {
                index: HashMap::new(),
                next_ord: 0,
                segs: HashMap::new(),
                seg_order: BTreeMap::new(),
                next_seg_seq: 0,
                seg_size: HashMap::new(),
                used_bytes: 0,
                seg_fds: HashMap::new(),
                open: vec![None; streams],
                writing: HashMap::new(),
                placing: HashSet::new(),
                rr: 0,
                seg_n: 0,
                dropped_segments: 0,
                sealed: 0,
                expired_stores: 0,
                freed: 0,
                events: VecDeque::new(),
            }),
            log: TimedMutex::new(LogState {
                sb: Super::new(0, 0, 0, String::new()),
                log_fd: -1,
                log_next: 0,
                log_cap: 0,
                log_n: -1,
                prev_log: String::new(),
                unsettled: Vec::new(),
                rotate_after: 0.0,
                bg_after: 0.0,
                lock_fd: -1,
                super_fd: -1,
                released: false,
            }),
            bg: Mutex::new(None),
            pending: Mutex::new(Vec::new()),
            evict: Mutex::new(()),
            gate: Arc::new(LoadFirst::new(n, few)),
            writers: IoPool::new("lmcache-manifest-fs-write", n),
            on_stored: Mutex::new(None),
            on_deleted: Mutex::new(None),
            on_dropped: Mutex::new(None),
            report: RLock::new(),
            me: me.clone(),
        });
        let r = {
            let mut g = pool.log.lock();
            let r = pool.open_files(&mut g).and_then(|()| pool.start(&mut g));
            if r.is_err() {
                // `except BaseException: self._release_ownership()`
                pool.release_ownership(&mut g);
            }
            r
        };
        if r.is_ok() {
            let (objects, segments) = {
                let inner = pool.inner.lock().unwrap();
                (inner.index.len(), inner.segs.len())
            };
            log::info(
                log::POOL,
                &format!(
                    "manifest_fs: pool {} epoch {}: {} objects in {} segments",
                    pool.pool_id,
                    pool.epoch(),
                    objects,
                    segments
                ),
            );
        }
        r.map(|()| pool)
    }

    fn open_files(&self, g: &mut LogState) -> PR<()> {
        // Readers never open this file: closing any fd of a locked file
        // would drop this process's fcntl lock.
        g.lock_fd = sys::open(
            &sys::join(&self.dir, "lock"),
            libc::O_RDWR | libc::O_CREAT,
            0o644,
        )?;
        match sys::open_direct(&sys::join(&self.dir, "super"), libc::O_RDWR | libc::O_CREAT) {
            Ok(fd) => g.super_fd = fd,
            Err(e) if e.errno == libc::EINVAL => {
                return Err(PoolError::Refused(format!("{} has no O_DIRECT", self.dir)))
            }
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Public API
    // ------------------------------------------------------------------

    /// This start's epoch.
    pub fn epoch(&self) -> u32 {
        self.epoch.load(Ordering::SeqCst)
    }

    fn nonce(&self) -> u64 {
        self.nonce.get().copied().unwrap_or(0)
    }

    /// Set while the manifest log cannot be written.
    pub fn log_error(&self) -> Option<String> {
        self.log_error.lock().unwrap().clone()
    }

    fn set_log_error(&self, v: Option<String>) {
        *self.log_error.lock().unwrap() = v;
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// The epoch of a later start found in super (0: none).
    pub fn superseded(&self) -> u32 {
        self.superseded.load(Ordering::SeqCst)
    }

    pub fn set_on_stored(&self, cb: Option<KeysCallback>) {
        *self.on_stored.lock().unwrap() = cb;
    }

    pub fn set_on_deleted(&self, cb: Option<KeysCallback>) {
        *self.on_deleted.lock().unwrap() = cb;
    }

    pub fn set_on_dropped(&self, cb: Option<KeysCallback>) {
        *self.on_dropped.lock().unwrap() = cb;
    }

    /// The background rotation's log name, while one runs (`pool._bg`).
    pub fn background_log(&self) -> Option<String> {
        self.bg.lock().unwrap().as_ref().map(|nl| nl.name.clone())
    }

    /// The background rotation running now (tests: `pool._bg`).
    pub fn background(&self) -> Option<Background> {
        self.bg.lock().unwrap().clone().map(Background)
    }

    /// `pool._bg.thread.join(timeout)`; true if no rotation runs or it ended.
    pub fn join_background(&self, timeout: Duration) -> bool {
        let bg = self.bg.lock().unwrap().clone();
        match bg {
            Some(nl) => nl.finished.wait_for(timeout),
            None => true,
        }
    }

    /// `OwnerPool.store`: write a batch, then publish it with one synced
    /// append (group commit). Returns `(stored, ok)`. `deadline`: a
    /// `monotonic()` time after which the payloads may no longer hold the
    /// objects (their buffers may be reused): a batch whose writes end later
    /// publishes nothing.
    pub fn store(
        &self,
        items: &[StoreItem<'_>],
        deadline: Option<f64>,
    ) -> PR<(Vec<(usize, Entry)>, bool)> {
        for it in items {
            if it.src.is_empty() {
                // Would take no space: its offset would name the next object.
                return Err(PoolError::Value("empty object".into()));
            }
            if it.src.len() as u64 > self.max_object_bytes {
                return Err(PoolError::Value(format!(
                    "object of {} bytes exceeds max_object_bytes {}",
                    it.src.len(),
                    self.max_object_bytes
                )));
            }
            if it.skey.len() > format::MAX_KEY_BYTES {
                return Err(PoolError::Value(format!(
                    "storage key longer than {} bytes",
                    format::MAX_KEY_BYTES
                )));
            }
        }
        if expired(deadline) {
            self.expired_store(); // nothing to drop or write for
            return Ok((Vec::new(), false));
        }
        if self.log_error().is_some() {
            // Nothing could be published: try a new log first, else fail
            // before writing data or dropping segments for it.
            let mut g = self.log.lock();
            if self.is_closed() || (self.log_error().is_some() && !self.try_rotate(&mut g)?) {
                return Ok((Vec::new(), false));
            }
        }
        let mut placed: Vec<Placed<'_>> = Vec::new();
        let r = self.store_placed(items, &mut placed, deadline);
        // `finally: self._release(placed)`: its error replaces the body's.
        match self.release(&placed) {
            Err(e) => Err(e.into()),
            Ok(()) => r,
        }
    }

    fn store_placed<'a>(
        &self,
        items: &[StoreItem<'a>],
        placed: &mut Vec<Placed<'a>>,
        deadline: Option<f64>,
    ) -> PR<(Vec<(usize, Entry)>, bool)> {
        let mut ok = true;
        let mut n = 0usize;
        loop {
            let mut seen = 0u64;
            {
                let mut inner = self.inner.lock().unwrap();
                if self.is_closed() || self.superseded() != 0 {
                    return Ok((Vec::new(), false));
                }
                for it in &items[n..] {
                    if inner.index.contains_key(&it.khash) {
                        n += 1;
                        continue;
                    }
                    if inner.placing.contains(&it.khash) {
                        // A concurrent store has it.
                        ok = false;
                        n += 1;
                        continue;
                    }
                    match self.place(&mut inner, it.src.len() as u64, it.fp) {
                        None => {
                            // Needs a new segment beyond the capacity.
                            seen = inner.freed;
                            break;
                        }
                        Some(at) => {
                            inner.placing.insert(it.khash);
                            placed.push((n, it.khash, it.skey.clone(), it.src, at));
                            n += 1;
                        }
                    }
                }
            }
            if n == items.len() {
                break;
            }
            if expired(deadline) {
                ok = false; // never drop published objects for it
                if placed.is_empty() {
                    self.expired_store(); // else counted after its skipped writes
                }
                break;
            }
            if !self.evict_one(seen)? {
                // Nothing can drop: the rest fail.
                ok = false;
                break;
            }
        }
        let (stored, published) = self.write_and_publish(placed, deadline)?;
        // Before release: a segment drops only after its stores are reported.
        self.report();
        Ok((stored, ok && published))
    }

    /// `_release`: end a store's hold on its segments and keys.
    fn release(&self, placed: &[Placed<'_>]) -> R<()> {
        let mut late = Vec::new();
        let mut empty = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap();
            for p in placed {
                inner.placing.remove(&p.1);
            }
            let open_segs: HashSet<SegId> = inner.open.iter().flatten().map(|c| c.0).collect();
            let closed = self.is_closed();
            for p in placed {
                let seg = p.4.seg;
                let w = inner
                    .writing
                    .get_mut(&seg)
                    .expect("a placed segment is being written");
                *w -= 1;
                if *w > 0 {
                    continue;
                }
                inner.writing.remove(&seg);
                let published = inner.segs.get(&seg).is_some_and(|s| !s.keys.is_empty());
                if !open_segs.contains(&seg) && !published {
                    // Left behind with nothing published (failed writes, a
                    // full filesystem): remove it now, or it would count
                    // against the capacity and push published segments out.
                    inner.segs_pop(&seg);
                    inner.size_pop(&seg);
                    inner.freed += 1;
                    empty.push(seg);
                    if let Some(fd) = inner.seg_fds.remove(&seg) {
                        late.push(fd);
                    }
                } else if closed {
                    if let Some(fd) = inner.seg_fds.remove(&seg) {
                        late.push(fd);
                    }
                }
            }
        }
        for fd in late {
            sys::close(fd)?; // as in Python, the first error ends the release
        }
        for seg in empty {
            unlink_quiet(&sys::join(&self.dir, &format::seg_name(seg)));
        }
        Ok(())
    }

    /// `_write_and_publish`.
    fn write_and_publish(
        &self,
        placed: &[Placed<'_>],
        deadline: Option<f64>,
    ) -> PR<(Vec<(usize, Entry)>, bool)> {
        let write = |p: &Placed<'_>| -> Option<Written> {
            let (i, khash, skey, src, at) = p;
            if expired(deadline) {
                return None; // its payload may be another object's now
            }
            let (crc, digest) =
                format::payload_checks_parts(&[src], at.seg, at.off, khash, at.length, at.fmt_fp);
            let e = Entry { crc, digest, ..*at };
            // May wait for loads: the deadline is checked again after.
            let r = self.gate.write_begin().and_then(|()| {
                let r = if expired(deadline) {
                    Ok(false)
                } else {
                    self.seg_fd(e.seg)
                        .and_then(|fd| write_object(fd, &e, src))
                        .map(|()| true)
                };
                self.gate.write_end();
                r
            });
            match r {
                Ok(false) => None,
                Ok(true) => Some((*i, *khash, skey.clone(), e)),
                Err(err) => {
                    log::exception(
                        log::POOL,
                        "manifest_fs: segment write failed; sealing it",
                        &err,
                    );
                    self.seal(e.seg); // its failed range is never written again
                    None
                }
            }
        };
        let results: Vec<Option<Written>> = if placed.len() > 1 {
            // Every write has returned before the publish and before release
            // may close their fds; a write that failed or never ran is not
            // published.
            run_all(&self.writers, placed.iter().collect(), &write)
                .into_iter()
                .map(|r| match r {
                    Ok(v) => v,
                    Err(e) => {
                        log::error(
                            log::POOL,
                            &format!("manifest_fs: a batch write did not complete: {e}"),
                        );
                        None
                    }
                })
                .collect()
        } else {
            placed.iter().map(write).collect()
        };
        let mut written: Vec<Written> = results.into_iter().flatten().collect();
        testing::fault("store.after_data")?;
        if !placed.is_empty() && expired(deadline) {
            // The payloads were read when their buffers may have held other
            // objects: publishing could name those bytes by these keys. Seal
            // the segments holding the ranges left unwritten or unpublished,
            // as after a failed write, so they do not hold capacity.
            let segs: HashSet<SegId> = placed.iter().map(|p| p.4.seg).collect();
            for seg in segs {
                self.seal(seg);
            }
            self.expired_store();
            written.clear();
        }
        let ok = written.len() == placed.len();
        let batch = Batch::new(
            written
                .iter()
                .map(|(_, k, s, e)| format::encode_put(k, e, s.as_bytes()))
                .collect(),
            written
                .iter()
                .map(|(_, k, s, e)| (*k, s.clone(), *e))
                .collect(),
        );
        if !written.is_empty() {
            self.commit(&batch)?;
        }
        testing::fault("store.after_put")?;
        let bok = batch.ok();
        let stored = if bok {
            written.iter().map(|(i, _, _, e)| (*i, *e)).collect()
        } else {
            Vec::new()
        };
        Ok((stored, ok && (bok || written.is_empty())))
    }

    /// `_expired_store`.
    fn expired_store(&self) {
        log::warning(
            log::POOL,
            "manifest_fs: a store outlived its deadline; nothing published",
        );
        self.inner.lock().unwrap().expired_stores += 1;
    }

    /// The entry of an own key, or None.
    pub fn lookup(&self, khash: &KeyHash) -> Option<Entry> {
        self.inner.lock().unwrap().index.get(khash).map(|s| s.e)
    }

    /// Whether the own index has each key (one lock for a batch).
    pub fn contains_many(&self, khashes: &[KeyHash]) -> Vec<bool> {
        let inner = self.inner.lock().unwrap();
        khashes
            .iter()
            .map(|k| inner.index.contains_key(k))
            .collect()
    }

    /// Read an own object (see `read_object`).
    pub fn read(
        &self,
        khash: &KeyHash,
        e: &Entry,
        dst: &mut [u8],
        fmt_fp: u64,
        deadline: Option<f64>,
    ) -> Option<&'static str> {
        match self.seg_fd(e.seg) {
            Ok(fd) => read_object(fd, khash, e, dst, fmt_fp, Some(&self.gate), deadline),
            Err(_) => Some("errno"), // its segment dropped meanwhile
        }
    }

    /// Delete entry `e` of `khash` if it is still current (self-heal).
    /// Returns the storage key if the entry was removed.
    pub fn discard(&self, khash: &KeyHash, e: &Entry) -> PR<Option<Arc<str>>> {
        let skey = {
            let mut inner = self.inner.lock().unwrap();
            match inner.index.get(khash) {
                Some(s) if s.e == *e => {}
                _ => return Ok(None),
            }
            let skey = inner.index.remove(khash).unwrap().skey;
            inner
                .events
                .push_back(("deleted", vec![skey.clone()], vec![e.alloc()]));
            skey
        };
        self.commit(&Batch::new(vec![format::encode_del(khash, e)], Vec::new()))?;
        self.report();
        Ok(Some(skey))
    }

    /// Forget keys; their space comes back when their segment drops.
    /// Returns `(key_hash, entry, storage_key)` of each key that was indexed.
    pub fn delete(&self, khashes: &[KeyHash]) -> PR<Vec<(KeyHash, Entry, Arc<str>)>> {
        let mut gone = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap();
            for k in khashes {
                if let Some(s) = inner.index.remove(k) {
                    gone.push((*k, s.e, s.skey));
                }
            }
            if !gone.is_empty() {
                let skeys = gone.iter().map(|(_, _, s)| s.clone()).collect();
                let sizes = gone.iter().map(|(_, e, _)| e.alloc()).collect();
                inner.events.push_back(("deleted", skeys, sizes));
            }
        }
        if !gone.is_empty() {
            let recs = gone
                .iter()
                .map(|(k, e, _)| format::encode_del(k, e))
                .collect();
            self.commit(&Batch::new(recs, Vec::new()))?;
            self.report();
        }
        Ok(gone)
    }

    /// Every indexed object, oldest segment first.
    pub fn live(&self) -> Vec<(KeyHash, Arc<str>, Entry)> {
        self.inner.lock().unwrap().live()
    }

    /// Call `cb` with `live()` in place of the changes not reported yet.
    /// Under the reporter's lock, so the changes queued so far are those the
    /// snapshot holds, and every later one is reported after `cb`.
    pub fn announce<T>(&self, cb: impl FnOnce(Vec<(KeyHash, Arc<str>, Entry)>) -> T) -> T {
        let _r = self.report.lock();
        let live = {
            let mut inner = self.inner.lock().unwrap();
            inner.events.clear();
            inner.live()
        };
        cb(live)
    }

    pub fn status(&self) -> PoolStatus {
        let inner = self.inner.lock().unwrap();
        PoolStatus {
            log_error: self.log_error(),
            objects: inner.index.len(),
            segments: inner.segs.len(),
            used_bytes: inner.used_bytes,
            dropped_segments: inner.dropped_segments,
            sealed: inner.sealed,
            expired_stores: inner.expired_stores,
        }
    }

    /// Stop storing and release the fds and the lock (no clean-close mark).
    pub fn close(&self) {
        self.gate.close();
        let fds: Vec<Fd> = {
            let mut inner = self.inner.lock().unwrap();
            if self.closed.swap(true, Ordering::SeqCst) {
                return;
            }
            // A store still writing keeps its segment's fd; the last writer
            // closes it, so no fd number is reused under a running write.
            let writing: HashSet<SegId> = inner.writing.keys().copied().collect();
            let all: Vec<(SegId, Fd)> = inner.seg_fds.drain().collect();
            let mut fds = Vec::new();
            for (s, fd) in all {
                if writing.contains(&s) {
                    inner.seg_fds.insert(s, fd);
                } else {
                    fds.push(fd);
                }
            }
            fds
        };
        for fd in fds {
            if let Err(e) = sys::close(fd) {
                log::exception(log::POOL, "manifest_fs: closing a segment failed", &e);
            }
        }
        // It stops at its next chunk and removes its log.
        self.join_background(secs(testing::CLOSE_LOG_WAIT_S.secs()));
        // A commit stuck in the filesystem holds the log lock: then that
        // commit closes the log and super fds and releases the pool when it
        // returns (closing them under it could hand the numbers to others).
        match self
            .log
            .try_lock_for(secs(testing::CLOSE_LOG_WAIT_S.secs()))
        {
            Some(mut g) => self.release_ownership(&mut g),
            None => log::warning(
                log::POOL,
                "manifest_fs: a log write is stuck; the pool stays owned",
            ),
        }
        self.writers.shutdown(false);
    }

    // ------------------------------------------------------------------
    // Start and replay
    // ------------------------------------------------------------------

    /// `_start` (the log lock is held: nothing else runs yet).
    fn start(&self, g: &mut LogState) -> PR<()> {
        if let Err(e) = sys::lockf_ex_nb(g.lock_fd) {
            if e.errno == libc::EAGAIN || e.errno == libc::EACCES {
                return Err(PoolError::Busy(format!(
                    "{} is owned by a live server",
                    self.dir
                )));
            }
            // Liveness only: two owners waste space and miss, never mix bytes.
            log::warning(
                log::POOL,
                &format!("manifest_fs: no fcntl lock on {} ({e})", self.dir),
            );
        }
        if let Err(e) = probe_direct(g.super_fd, 2 * B) {
            if e.errno == libc::EINVAL {
                return Err(PoolError::Refused(format!("{} has no O_DIRECT", self.dir)));
            }
            return Err(e.into());
        }
        // A copy of another format version raises PoolCorruptError here.
        let copies = read_supers(g.super_fd)?;
        let names = sys::listdir(&self.dir)?;
        // Above every epoch on disk too: with both super copies torn, readers
        // that saw the old one still follow (they ignore an older epoch).
        let disk_epoch = names
            .iter()
            .filter_map(|n| format::parse_name(n, "log").or_else(|| format::parse_name(n, "seg")))
            .map(|(e, _, _)| e)
            .max()
            .unwrap_or(0);
        // The newest copy whose log opens: the newer one may name a log that
        // a failed super write left unsettled and that was removed since.
        // Only a replay of the newest copy removes files: after a fallback
        // the newer log may still appear (a transient ENOENT), and its
        // segments must survive until a start can read it.
        let mut prev: Option<usize> = None;
        for (i, c) in copies.iter().enumerate() {
            if !c.log_name.is_empty() && self.replay(c, i == 0)? {
                prev = Some(i);
                break;
            }
        }
        let collect = copies.is_empty() || prev == Some(0);
        let max_epoch = copies
            .iter()
            .map(|c| c.epoch as u64)
            .max()
            .unwrap_or(0)
            .max(disk_epoch);
        // Python's ints have no bound; such an epoch fails its encode there.
        let epoch = max_epoch
            .checked_add(1)
            .and_then(|e| u32::try_from(e).ok())
            .ok_or_else(|| PoolError::Value("epoch out of range for the format".into()))?;
        let nonce = random_nonce();
        self.epoch.store(epoch, Ordering::SeqCst);
        let _ = self.nonce.set(nonce);
        let p = prev.map(|i| &copies[i]);
        g.sb = Super::new(
            p.map_or(0, |c| c.seq),
            epoch,
            nonce,
            // The replayed log: the first rotation keeps it as the previous one.
            p.map_or(String::new(), |c| c.log_name.clone()),
        );
        if copies.is_empty() {
            // Nothing names the segments any more.
            for n in &names {
                if format::is_seg_name(n) {
                    unlink_quiet(&sys::join(&self.dir, n));
                }
            }
        }
        if collect {
            // Before the new log is written: a full mount has room for it.
            for n in sys::listdir(&self.dir)? {
                if format::is_log_name(&n) && n != g.sb.log_name {
                    unlink_quiet(&sys::join(&self.dir, &n)); // readers see no more appends
                }
            }
        }
        g.log_n = -1;
        self.rotate(g)
    }

    /// `_replay`: index the log `prev` names; false if that log does not
    /// exist. `collect` also removes the segments the log does not name.
    fn replay(&self, prev: &Super, collect: bool) -> PR<bool> {
        let path = sys::join(&self.dir, &prev.log_name);
        let fd = match sys::open_direct(&path, libc::O_RDONLY) {
            Ok(fd) => fd,
            Err(e) if e.errno == libc::ENOENT => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let mut recs: Vec<Record> = Vec::new();
        let r = read_log_with(fd, prev.epoch, prev.nonce, 0, true, |rec| recs.push(rec));
        // `finally: os.close(fd)`: its error replaces the read's.
        sys::close(fd)?;
        match r {
            Ok(_) => {}
            Err(PoolError::Value(m)) | Err(PoolError::Corrupt(m)) => {
                return Err(PoolError::Corrupt(format!("{}: {}", prev.log_name, m)));
            }
            Err(e) => return Err(e),
        }
        let present: HashSet<String> = sys::listdir(&self.dir)?
            .into_iter()
            .filter(|n| format::is_seg_name(n))
            .collect();
        let segs: Vec<SegId> = {
            let mut inner = self.inner.lock().unwrap();
            for rec in recs {
                match rec {
                    Record::Put { khash, e, key } => {
                        if present.contains(&format::seg_name(e.seg)) {
                            inner.index_set(khash, e, Arc::from(key));
                            inner.segs_setdefault(e.seg).push(khash);
                        }
                    }
                    Record::Drop { seg } => {
                        if let Some(keys) = inner.segs_pop(&seg) {
                            for k in keys {
                                if inner.index.get(&k).is_some_and(|s| s.e.seg == seg) {
                                    inner.index.remove(&k);
                                }
                            }
                        }
                    }
                    Record::Del { khash, seg, off } => {
                        if inner
                            .index
                            .get(&khash)
                            .is_some_and(|s| s.e.seg == seg && s.e.off == off)
                        {
                            inner.index.remove(&khash);
                        }
                    }
                }
            }
            inner.segs_in_order().map(|(s, _)| *s).collect()
        };
        for seg in &segs {
            let size = sys::stat_size(&sys::join(&self.dir, &format::seg_name(*seg)))?;
            self.inner.lock().unwrap().size_set(*seg, size);
        }
        // Segments the log no longer names: leftovers of earlier starts (or a
        // concurrent owner's, which then only misses).
        if collect {
            let named: HashSet<String> = segs.iter().map(|s| format::seg_name(*s)).collect();
            for n in present.difference(&named) {
                unlink_quiet(&sys::join(&self.dir, n));
            }
        }
        Ok(true)
    }

    // ------------------------------------------------------------------
    // Placement and segment files
    // ------------------------------------------------------------------

    /// `_place`: next offset in the next open segment; None if that needs a
    /// new segment beyond `capacity_bytes`.
    fn place(&self, inner: &mut Inner, length: u64, fp: u64) -> Option<Entry> {
        let size = format::round_up(length, B);
        let slot = inner.rr % inner.open.len();
        let need_new = match inner.open[slot] {
            None => true,
            Some((seg, next)) => next + size > inner.seg_size[&seg],
        };
        if need_new {
            let want = self.segment_bytes.max(4 * size).min(self.max_segment_bytes);
            let want = format::round_up(want.max(size), B);
            if inner.used_bytes + want > self.capacity_bytes {
                return None;
            }
            inner.seg_n += 1;
            let seg = (self.epoch(), self.nonce(), inner.seg_n);
            inner.size_set(seg, want);
            inner.segs_setdefault(seg);
            inner.open[slot] = Some((seg, 0));
        }
        inner.rr += 1;
        let (seg, off) = inner.open[slot].unwrap();
        inner.open[slot] = Some((seg, off + size));
        *inner.writing.entry(seg).or_insert(0) += 1;
        Some(Entry {
            seg,
            off,
            length,
            fmt_fp: fp,
            crc: 0,
            digest: [0; 16],
        })
    }

    fn seal(&self, seg: SegId) {
        let mut inner = self.inner.lock().unwrap();
        for i in 0..inner.open.len() {
            if let Some((s, next)) = inner.open[i] {
                if s == seg {
                    inner.open[i] = None;
                    // It counts only what was placed in it from now on.
                    let size = next.max(B);
                    if size < inner.seg_size[&seg] {
                        inner.size_set(seg, size);
                        inner.freed += 1;
                    }
                    inner.sealed += 1;
                }
            }
        }
    }

    fn seg_fd(&self, seg: SegId) -> R<Fd> {
        let size = {
            let inner = self.inner.lock().unwrap();
            if self.is_closed() {
                return Err(OsError::new(libc::EBADF, "pool is closed"));
            }
            match (inner.seg_fds.get(&seg), inner.seg_size.get(&seg)) {
                (_, None) => return Err(OsError::new(libc::EBADF, "segment dropped")), // KeyError
                (Some(&fd), Some(_)) => return Ok(fd),
                (None, Some(&s)) => s,
            }
        };
        let own = seg.0 == self.epoch() && seg.1 == self.nonce();
        let path = sys::join(&self.dir, &format::seg_name(seg));
        let new = sys::open_direct(
            &path,
            if own {
                libc::O_RDWR | libc::O_CREAT
            } else {
                libc::O_RDONLY
            },
        )?;
        if own {
            // Preallocated: FUSE and CephFS clip O_DIRECT reads at the size
            // they know.
            let r = sys::fstat_size(new).and_then(|cur| {
                if cur < size {
                    sys::ftruncate(new, size)
                } else {
                    Ok(())
                }
            });
            if let Err(e) = r {
                sys::close(new)?;
                return Err(e);
            }
        }
        let (fd, gone) = {
            let mut inner = self.inner.lock().unwrap();
            // Dropped while it was opened: keeping the fd would pin its space.
            let gone = self.is_closed() || !inner.seg_size.contains_key(&seg);
            let fd = if gone {
                new
            } else {
                *inner.seg_fds.entry(seg).or_insert(new)
            };
            (fd, gone)
        };
        if gone || fd != new {
            sys::close(new)?;
        }
        if gone {
            return Err(OsError::new(
                libc::EBADF,
                "pool is closed or segment dropped",
            ));
        }
        Ok(fd)
    }

    // ------------------------------------------------------------------
    // Manifest log
    // ------------------------------------------------------------------

    /// `_commit`: publish `batch` and every batch waiting, with one append
    /// and one sync.
    fn commit(&self, batch: &Arc<Batch>) -> PR<()> {
        if sys::hook_armed() {
            // Test seam (`pool._commit` in the Python engine's tests).
            let kind = match batch.recs.first().and_then(|r| r.first()) {
                Some(&format::REC_DEL) => "commit:del",
                Some(&format::REC_DROP) => "commit:drop",
                _ => "commit:put",
            };
            sys::point(kind)?;
        }
        self.pending.lock().unwrap().push(batch.clone());
        let mut g = self.log.lock();
        let r = self.commit_locked(&mut g, batch);
        if self.is_closed() {
            // close() may have timed out waiting for this.
            self.release_ownership(&mut g);
        }
        r
    }

    fn commit_locked(&self, g: &mut LogState, batch: &Arc<Batch>) -> PR<()> {
        if batch.st.lock().unwrap().0 {
            return Ok(());
        }
        let group: Vec<Arc<Batch>> = std::mem::take(&mut *self.pending.lock().unwrap());
        // A store that outlived close() publishes nothing. After a failed
        // append the log is never appended to again (its next block may
        // have landed): each commit first tries to start a new one.
        let mut ok = !self.is_closed()
            && self.superseded() == 0
            && (self.log_error().is_none() || self.try_rotate(g)?);
        if ok {
            let recs: Vec<&Vec<u8>> = group.iter().flat_map(|b| b.recs.iter()).collect();
            let r = if recs.iter().any(|r| r[0] == format::REC_DROP) {
                // The file is unlinked once its DROP commits: a later start
                // of the pool may index it, and only super tells.
                match self.read_super(g.super_fd) {
                    Ok(Some(cur)) if cur.epoch > g.sb.epoch => {
                        self.superseded.store(cur.epoch, Ordering::SeqCst);
                        Err(OsError::new(
                            libc::ESTALE,
                            format!("superseded by epoch {}", cur.epoch),
                        )
                        .into())
                    }
                    Ok(_) => Ok(()),
                    Err(e) => Err(e),
                }
            } else {
                Ok(())
            };
            match r.and_then(|()| self.append(g, &recs)) {
                Ok(()) => {}
                Err(PoolError::Os(err)) => {
                    log::exception(
                        log::POOL,
                        "manifest_fs: log append failed; starting a new log",
                        &err,
                    );
                    ok = false;
                    self.set_log_error(Some(format!("append failed: {err}")));
                    self.try_rotate(g)?;
                }
                Err(other) => return Err(other),
            }
        }
        if ok {
            // Indexed under the log lock, so a rotation never misses them.
            let mut inner = self.inner.lock().unwrap();
            for b in &group {
                for (k, s, e) in &b.puts {
                    inner.index_set(*k, *e, s.clone());
                    inner.segs_setdefault(e.seg).push(*k);
                }
                if !b.puts.is_empty() {
                    let skeys = b.puts.iter().map(|(_, s, _)| s.clone()).collect();
                    let sizes = b.puts.iter().map(|(_, _, e)| e.alloc()).collect();
                    inner.events.push_back(("stored", skeys, sizes));
                }
            }
        }
        for b in &group {
            *b.st.lock().unwrap() = (true, ok);
        }
        if ok
            && self.bg.lock().unwrap().is_none()
            && self.superseded() == 0
            && 4 * g.log_next >= 3 * g.log_cap
            && self.inner.lock().unwrap().index.len() as u64
                >= testing::BACKGROUND_ROTATE_KEYS.get()
            && monotonic() >= g.bg_after
        {
            self.start_background_rotation(g);
        }
        Ok(())
    }

    /// `_try_rotate`: start a new log (log lock held); false if that failed
    /// with an OS error. Each try may rewrite the compacted index, so tries
    /// are rate-limited.
    fn try_rotate(&self, g: &mut LogState) -> PR<bool> {
        let now = monotonic();
        if self.superseded() != 0 || now < g.rotate_after {
            return Ok(false);
        }
        g.rotate_after = now + testing::ROTATE_RETRY_S.secs();
        match self.rotate(g) {
            Ok(()) => Ok(true),
            Err(PoolError::Os(err)) => {
                log::exception(
                    log::POOL,
                    "manifest_fs: log rotation failed; stores fail until one works",
                    &err,
                );
                self.set_log_error(Some(format!("rotation failed: {err}")));
                Ok(false)
            }
            Err(other) => Err(other),
        }
    }

    /// `_append`: append records and sync them (log lock held). A lost
    /// append would leave a hole at which readers stop.
    fn append(&self, g: &mut LogState, recs: &[&Vec<u8>]) -> PR<()> {
        let mut data = pack(recs, &g.sb, g.log_next)?;
        if g.log_next + (data.len() / BLOCK) as u64 > g.log_cap {
            self.rotate(g)?;
            data = pack(recs, &g.sb, g.log_next)?;
        }
        sys::pwrite_buf(g.log_fd, &data, g.log_next * B)?;
        // A DROP is always synced: its segment is unlinked once it returns.
        if self.sync_log || recs.iter().any(|r| r[0] == format::REC_DROP) {
            sys::fdatasync(g.log_fd)?;
        }
        g.log_next += (data.len() / BLOCK) as u64;
        if let Some(nl) = self.bg.lock().unwrap().as_ref() {
            nl.st
                .lock()
                .unwrap()
                .recs
                .extend(recs.iter().map(|r| (*r).clone()));
        }
        Ok(())
    }

    /// `_rotate`: start a new log now (log lock held). Finishes the
    /// background rotation if one runs (waiting for its write), else writes
    /// the compacted log here; after a failed append it abandons the
    /// background one and writes the log here.
    fn rotate(&self, g: &mut LogState) -> PR<()> {
        let nl = self.bg.lock().unwrap().take();
        if let Some(nl) = nl {
            if self.log_error().is_some() {
                // After a failed append the index may lack keys whose DEL or
                // DROP is in no log; nl may still hold them: write the index
                // again, without waiting for nl (its write may hang). Its
                // thread removes it.
                nl.st.lock().unwrap().abandoned = true;
            } else {
                nl.written.wait();
                if nl.fd() >= 0 {
                    return self.switch(g, &nl);
                }
            }
        }
        let nl = self.new_log(g);
        let snap = self.snapshot();
        self.write_log(&nl, &snap)?;
        self.switch(g, &nl)
    }

    /// `_new_log`: name the next log (log lock held).
    fn new_log(&self, g: &mut LogState) -> Arc<NewLog> {
        g.log_n += 1;
        let name = format::log_name(g.sb.epoch, g.sb.nonce, g.log_n as u64);
        let sb = Super::new(g.sb.seq + 1, g.sb.epoch, g.sb.nonce, name.clone());
        NewLog::new(name, sb)
    }

    /// `_discard`: remove a new log that will not be named.
    fn discard_new(&self, nl: &NewLog) -> R<()> {
        let fd = nl.fd();
        if fd >= 0 {
            sys::close(fd)?;
            nl.st.lock().unwrap().fd = -1;
            unlink_quiet(&sys::join(&self.dir, &nl.name));
        }
        Ok(())
    }

    /// `_snapshot`: the index and the segment order at one instant (log lock
    /// held, so every appended PUT is indexed). Copied whole under `inner`: a
    /// delete or drop takes all its keys out at once.
    fn snapshot(&self) -> Snapshot {
        let inner = self.inner.lock().unwrap();
        Snapshot {
            index: inner.index.iter().map(|(k, s)| (*k, s.clone())).collect(),
            segs: inner.segs_in_order().map(|(s, _)| *s).collect(),
        }
    }

    /// `_compacted`: log blocks of a snapshot's PUTs, oldest segment first,
    /// `LIVE_CHUNK` records per packed run (each run starts a block).
    fn compacted(&self, sb: &Super, snap: &Snapshot) -> PR<Vec<u8>> {
        let pos: HashMap<SegId, usize> =
            snap.segs.iter().enumerate().map(|(i, s)| (*s, i)).collect();
        let mut by_seg: Vec<Vec<(u64, usize)>> = vec![Vec::new(); snap.segs.len()];
        for (i, (_, s)) in snap.index.iter().enumerate() {
            if let Some(&p) = pos.get(&s.e.seg) {
                by_seg[p].push((s.ord, i));
            }
        }
        let chunk = (testing::LIVE_CHUNK.get() as usize).max(1);
        let mut out = Vec::new();
        let mut n = 0u64;
        let mut recs: Vec<Vec<u8>> = Vec::with_capacity(chunk);
        for keys in by_seg.iter_mut() {
            // Within a segment, in the index's insertion order, as Python's
            // dict iteration fills them.
            keys.sort_unstable();
            for run in keys.chunks(chunk) {
                if self.is_closed() {
                    return Err(OsError::new(libc::ESHUTDOWN, "manifest_fs pool closed").into());
                }
                recs.clear();
                for &(_, i) in run {
                    let (k, s) = &snap.index[i];
                    if sys::hook_armed() {
                        // Test seam (`format.encode_put` in a rotation).
                        sys::point(&format!("encode_put:{}", s.skey))?;
                    }
                    recs.push(format::encode_put(k, &s.e, s.skey.as_bytes()));
                }
                let blocks = pack(&recs, sb, n)?;
                n += (blocks.len() / BLOCK) as u64;
                out.extend_from_slice(&blocks);
            }
        }
        Ok(out)
    }

    /// `_write_log`: write a snapshot's PUTs to `nl`, synced with its name.
    /// Takes no log lock: it runs in the background rotation's thread.
    fn write_log(&self, nl: &NewLog, snap: &Snapshot) -> PR<()> {
        let data = self.compacted(&nl.sb, snap)?;
        let path = sys::join(&self.dir, &nl.name);
        let fd = sys::open_direct(&path, libc::O_RDWR | libc::O_CREAT)?;
        let blocks = (data.len() / BLOCK) as u64;
        let cap = (4 * testing::LOG_MIN_BLOCKS.get()).max(8 * blocks);
        let r = (|| {
            if !data.is_empty() {
                sys::pwrite_buf(fd, &data, 0)?;
            }
            sys::ftruncate(fd, cap * B)?;
            sys::fdatasync(fd)?;
            fsync_dir(&self.dir) // the name, before super points at it
        })();
        if let Err(e) = r {
            sys::close(fd)?; // a failed close skips the unlink and wins, as in Python
            unlink_quiet(&path);
            return Err(e.into());
        }
        let mut st = nl.st.lock().unwrap();
        st.fd = fd;
        st.next = blocks;
        st.cap = cap;
        Ok(())
    }

    /// `_switch`: append to `nl` what the current log took since `nl`
    /// started, sync it, then name it in `super` (log lock held).
    fn switch(&self, g: &mut LogState, nl: &Arc<NewLog>) -> PR<()> {
        // From `naming` on, a failure may have left super naming nl.
        let mut naming = false;
        let r: PR<()> = (|| {
            {
                let mut st = nl.st.lock().unwrap();
                if !st.recs.is_empty() {
                    let data = pack(&st.recs, &nl.sb, st.next)?;
                    sys::pwrite_buf(st.fd, &data, st.next * B)?;
                    st.next += (data.len() / BLOCK) as u64;
                    if st.next > st.cap {
                        st.cap = 2 * st.next;
                        sys::ftruncate(st.fd, st.cap * B)?;
                    }
                    sys::fdatasync(st.fd)?;
                }
            }
            testing::fault("rotate.log_written")?;
            if let Some(cur) = self.read_super(g.super_fd)? {
                if cur.epoch > g.sb.epoch {
                    // A later start owns the pool (our lock did not hold):
                    // never overwrite its super; store nothing any more.
                    self.superseded.store(cur.epoch, Ordering::SeqCst);
                    return Err(OsError::new(
                        libc::ESTALE,
                        format!("superseded by epoch {}", cur.epoch),
                    )
                    .into());
                }
            }
            naming = true;
            write_super(g.super_fd, &nl.sb)?;
            Ok(())
        })();
        if let Err(e) = r {
            if naming {
                // A restart may follow either log now: keep this one and
                // acknowledge nothing until a later rotation settles it.
                // Before the close, which can fail too.
                self.set_log_error(Some(
                    "super write failed; the current log is unknown".into(),
                ));
                g.unsettled.push(nl.name.clone());
            }
            let c = sys::close(nl.fd());
            // `finally:` of that close; an error there replaces the others.
            let f = if naming {
                self.prune_unsettled(g)
            } else {
                unlink_quiet(&sys::join(&self.dir, &nl.name));
                Ok(())
            };
            f?;
            c?;
            return Err(e);
        }
        let (fd, next, cap) = {
            let st = nl.st.lock().unwrap();
            (st.fd, st.next, st.cap)
        };
        let old = g.log_fd;
        let old_name = std::mem::replace(&mut g.sb, nl.sb.clone()).log_name;
        g.log_fd = fd;
        g.log_next = next;
        g.log_cap = cap;
        // The old log is never appended to again: a failed append there no
        // longer matters.
        self.set_log_error(None);
        if old >= 0 {
            sys::close(old)?;
        }
        // The other super copy names old_name: a restart that cannot read the
        // new copy replays it, so only the log before it goes.
        if !g.prev_log.is_empty() {
            unlink_quiet(&sys::join(&self.dir, &g.prev_log));
        }
        g.prev_log = old_name;
        for n in std::mem::take(&mut g.unsettled) {
            // No super copy names them any more.
            unlink_quiet(&sys::join(&self.dir, &n));
        }
        Ok(())
    }

    /// `_start_background_rotation` (log lock held, after the last append's
    /// PUTs were indexed): write the next log on a thread while appends go on.
    fn start_background_rotation(&self, g: &mut LogState) {
        let nl = self.new_log(g);
        let snap = self.snapshot();
        let Some(me) = self.me.upgrade() else { return };
        let name = "lmcache-manifest-fs-rotate";
        let nl2 = nl.clone();
        let started = sys::thread_start_allowed(name)
            .map_err(|e| e.to_string())
            .and_then(|()| {
                let mark = testing::ThreadMark::new(name);
                std::thread::Builder::new()
                    .name(name.into())
                    .spawn(move || {
                        let _mark = mark;
                        me.rotate_in_background(nl2, snap)
                    })
                    .map(|_| ())
                    .map_err(|e| format!("can't start new thread: {e}"))
            });
        if let Err(e) = started {
            log::exception(
                log::POOL,
                "manifest_fs: cannot start a background rotation",
                &e,
            );
            return;
        }
        // Only now: close() waits for the thread it finds here. The thread
        // waits for the log lock before it looks at bg.
        *self.bg.lock().unwrap() = Some(nl);
    }

    /// `_rotate_in_background`.
    fn rotate_in_background(&self, nl: Arc<NewLog>, snap: Snapshot) {
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let r = self
                .write_log(&nl, &snap)
                .and_then(|()| Ok(testing::fault("rotate.background_written")?));
            if let Err(e) = r {
                log::exception(log::POOL, "manifest_fs: background log rotation failed", &e);
            }
        }));
        if let Err(p) = r {
            log::error(
                log::POOL,
                &format!(
                    "manifest_fs: background log rotation panicked: {}",
                    panic_text(&*p)
                ),
            );
        }
        drop(snap);
        nl.written.set();
        let mut g = self.log.lock();
        let r = self.finish_background(&mut g, &nl);
        if self.is_closed() {
            // close() may have timed out waiting for this.
            self.release_ownership(&mut g);
        }
        drop(g);
        if let Err(e) = r {
            // Python's thread dies with this exception (threading.excepthook).
            log::exception(
                log::POOL,
                "manifest_fs: background log rotation thread failed",
                &e,
            );
        }
        nl.finished.set();
    }

    fn finish_background(&self, g: &mut LogState, nl: &Arc<NewLog>) -> PR<()> {
        {
            let mut bg = self.bg.lock().unwrap();
            if !bg.as_ref().is_some_and(|b| Arc::ptr_eq(b, nl)) {
                drop(bg);
                // rotate() finished or abandoned it.
                if nl.st.lock().unwrap().abandoned {
                    self.discard_new(nl)?;
                }
                return Ok(());
            }
            *bg = None;
        }
        // After a failed append, rotate() writes the index again.
        if nl.fd() < 0 || self.is_closed() || self.log_error().is_some() {
            self.discard_new(nl)?;
        } else {
            match self.switch(g, nl) {
                Ok(()) => return Ok(()),
                Err(PoolError::Os(e)) => {
                    log::exception(log::POOL, "manifest_fs: naming a new log failed", &e)
                }
                Err(other) => return Err(other),
            }
        }
        g.bg_after = monotonic() + testing::ROTATE_RETRY_S.secs();
        Ok(())
    }

    // ------------------------------------------------------------------
    // Eviction
    // ------------------------------------------------------------------

    /// `_read_super`: the newer valid copy of super, or None. A malformed
    /// copy, which no owner of this pool writes, is an `EIO` here: the
    /// caller then publishes and removes nothing.
    fn read_super(&self, fd: Fd) -> PR<Option<Super>> {
        match read_super(fd) {
            Err(PoolError::Corrupt(m)) => Err(OsError::new(libc::EIO, m).into()),
            r => r,
        }
    }

    /// `_prune_unsettled`: keep only the unsettled log super names now, if
    /// it can be read (an OS error keeps them all).
    fn prune_unsettled(&self, g: &mut LogState) -> PR<()> {
        let cur = match self.read_super(g.super_fd) {
            Ok(c) => c,
            Err(PoolError::Os(_)) => return Ok(()),
            Err(other) => return Err(other),
        };
        let named = cur.map(|c| c.log_name).unwrap_or_default();
        for n in &g.unsettled {
            if *n != named {
                unlink_quiet(&sys::join(&self.dir, n));
            }
        }
        g.unsettled.retain(|n| *n == named);
        Ok(())
    }

    /// `_evict_one`: make room for a placement that failed when `freed`
    /// was `seen`. True if room was made since (a drop, a seal or a removed
    /// empty segment by another store, or now: a drop of the oldest segment
    /// no store is using).
    fn evict_one(&self, seen: u64) -> PR<bool> {
        if sys::hook_armed() {
            // Test seam (`OwnerPool._evict_one` in the Python engine's tests).
            sys::point("evict")?;
        }
        let _e = self.evict.lock().unwrap();
        let victim = {
            let inner = self.inner.lock().unwrap();
            if self.is_closed() || self.superseded() != 0 {
                return Ok(false); // a later owner may index these segments
            }
            if inner.freed != seen {
                return Ok(true); // room was made meanwhile: place again first
            }
            let busy: HashSet<SegId> = inner
                .open
                .iter()
                .flatten()
                .map(|c| c.0)
                .chain(inner.writing.keys().copied())
                .collect();
            let v = inner
                .segs_in_order()
                .map(|(s, _)| *s)
                .find(|s| !busy.contains(s));
            v
        };
        match victim {
            None => Ok(false),
            Some(v) => {
                self.drop_segment(v)?;
                Ok(true)
            }
        }
    }

    /// `_release_ownership`: close the log and super fds once, then let this
    /// process reopen the pool (log lock held, or the constructor).
    fn release_ownership(&self, g: &mut LogState) {
        if g.released {
            return;
        }
        g.released = true;
        let fds: Vec<Fd> = [g.log_fd, g.super_fd, g.lock_fd]
            .into_iter()
            .filter(|&f| f >= 0)
            .collect();
        g.log_fd = -1;
        g.super_fd = -1;
        g.lock_fd = -1;
        sys::close_fds(&fds); // the lock last
        self.guard.release(&self.real_dir);
    }

    /// `_drop`: forget the segment's objects, publish the drop, then unlink.
    fn drop_segment(&self, victim: SegId) -> PR<()> {
        let fd = {
            let mut inner = self.inner.lock().unwrap();
            let mut gone: Vec<(Arc<str>, u64)> = Vec::new();
            if let Some(keys) = inner.segs_pop(&victim) {
                for k in keys {
                    if inner.index.get(&k).is_some_and(|s| s.e.seg == victim) {
                        let s = inner.index.remove(&k).unwrap();
                        gone.push((s.skey, s.e.alloc()));
                    }
                }
            }
            inner.size_pop(&victim);
            inner.dropped_segments += 1;
            inner.freed += 1;
            if !gone.is_empty() {
                let (skeys, sizes) = gone.into_iter().unzip();
                inner.events.push_back(("dropped", skeys, sizes));
            }
            inner.seg_fds.remove(&victim)
        };
        // Test seam (`format.encode_drop` in the Python engine's tests).
        sys::point("encode_drop")?;
        let batch = Batch::new(vec![format::encode_drop(victim)], Vec::new());
        self.commit(&batch)?;
        testing::fault("drop.after_record")?;
        if let Some(fd) = fd {
            // Before the unlink: no NFS silly rename of our own file.
            if let Err(e) = sys::close(fd) {
                log::exception(
                    log::POOL,
                    "manifest_fs: closing a dropped segment failed",
                    &e,
                );
            }
        }
        // Unpublished (closed, log error) or superseded: a later start may
        // index the segment, so the file stays; a restart reclaims it.
        if batch.ok() && self.superseded() == 0 {
            unlink_quiet(&sys::join(&self.dir, &format::seg_name(victim)));
        }
        self.report();
        Ok(())
    }

    /// `_report`: report queued index changes, in order, before returning.
    /// One reporter at a time: whoever holds `report` drains every change
    /// queued so far, so a caller's own changes are reported when this
    /// returns. Reentrant, for a callback that changes the index. A callback
    /// that fails is logged: the caller may be another operation's.
    ///
    /// A callback must not store, nor wait on a thread that stores: a drop
    /// reports while its store holds the evict lock, which such a store
    /// would wait for while this thread holds `report` (the same constraint
    /// as the Python engine's).
    fn report(&self) {
        let _r = self.report.lock();
        loop {
            let next = self.inner.lock().unwrap().events.pop_front();
            let Some((kind, skeys, sizes)) = next else {
                return;
            };
            let cb = match kind {
                "stored" => &self.on_stored,
                "deleted" => &self.on_deleted,
                _ => &self.on_dropped,
            };
            let cb = cb.lock().unwrap().clone();
            if let Some(cb) = cb {
                if let Err(e) = cb(&skeys, &sizes) {
                    log::exception(
                        log::POOL,
                        &format!("manifest_fs: reporting {kind} keys failed"),
                        &e,
                    );
                }
            }
        }
    }

    /// The log the current super copy names (tests, status).
    pub fn current_log(&self) -> Option<String> {
        self.log
            .try_lock_for(Duration::from_secs(5))
            .map(|g| g.sb.log_name.clone())
    }

    /// `(log_next, log_cap)` of the current log (tests).
    pub fn log_position(&self) -> Option<(u64, u64)> {
        self.log
            .try_lock_for(Duration::from_secs(5))
            .map(|g| (g.log_next, g.log_cap))
    }

    /// Open segment slots, one per stream (tests: `len(pool._open)`).
    pub fn streams(&self) -> usize {
        self.inner.lock().unwrap().open.len()
    }

    /// Batches queued for the next group commit (tests: `len(pool._pending)`).
    pub fn pending_batches(&self) -> usize {
        self.pending.lock().unwrap().len()
    }
}

/// One background rotation (tests: `pool._bg`, whose `thread` it stands for).
pub struct Background(Arc<NewLog>);

impl Background {
    /// The log it writes.
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// Wait at most `timeout` for its thread to end; true if it ended.
    pub fn join(&self, timeout: Duration) -> bool {
        self.0.finished.wait_for(timeout)
    }

    pub fn is_alive(&self) -> bool {
        !self.0.finished.is_set()
    }
}
