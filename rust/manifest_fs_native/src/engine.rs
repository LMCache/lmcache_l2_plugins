// SPDX-License-Identifier: Apache-2.0
//! The adapter's task engine: store, lookup and load tasks over one owner
//! pool and the peer set, as `adapter.py`'s `_run_store`, `_run_lookup`,
//! `_run_load` and `close` run them, without Python.
//!
//! The Python shell encodes keys and fingerprints, owns the listeners and
//! the event notifiers' objects, and turns results into LMCache types. Here:
//! task ids, the task threads, the reads and writes, the completion tables,
//! the miss counters and the eventfd writes.
//!
//! Invariants (brief R5 and the notification order):
//! - a task's completion is published (table entry, then eventfd write)
//!   only after every read and write of its buffers returned; the engine
//!   never touches those buffers again (their keep-alive goes to the
//!   graveyard, which the bindings empty while holding the GIL);
//! - store listeners run inside `OwnerPool::store`, before the completion;
//!   own loads report their accessed keys before the completion;
//! - after `begin_close` no eventfd is written, so the shell may close them.

use std::collections::{HashMap, HashSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::checks;
use crate::format::KeyHash;
use crate::iopool::{panic_text, run_all, IoPool};
use crate::log;
use crate::peers::PeerSet;
use crate::pool::{OwnerPool, StoreItem};
use crate::sync::monotonic;
use crate::CallbackError;

/// A caller's buffer: its address and length. The caller keeps the memory
/// alive (the task's keep-alive) until the task completes.
#[derive(Clone, Copy)]
pub struct RawBuf {
    pub ptr: usize,
    pub len: usize,
}

impl RawBuf {
    /// # Safety
    /// The memory must be live and not mutated elsewhere while used.
    unsafe fn as_slice<'a>(&self) -> &'a [u8] {
        if self.len == 0 {
            return &[];
        }
        std::slice::from_raw_parts(self.ptr as *const u8, self.len)
    }

    /// # Safety
    /// The memory must be live, writable, and used by no one else meanwhile.
    #[allow(clippy::mut_from_ref)]
    unsafe fn as_mut_slice<'a>(&self) -> &'a mut [u8] {
        if self.len == 0 {
            return &mut [];
        }
        std::slice::from_raw_parts_mut(self.ptr as *mut u8, self.len)
    }
}

/// Keeps a task's buffers (and other caller objects) alive; dropped only
/// where the caller says (the graveyard), never by a task thread.
pub type KeepAlive = Box<dyn Send>;

/// One object of a store or load task: storage key, buffer, fingerprint.
pub struct TaskItem {
    pub skey: Arc<str>,
    pub buf: RawBuf,
    pub fp: u64,
    /// A load object the shell could not prepare (why, as Python's
    /// `repr` of the error): its read fails, a miss of this key only in a
    /// task of several keys, as when the Python engine's read raised.
    pub bad: Option<Arc<str>>,
}

/// What a load task reports to the shell before it completes.
pub trait LoadListener: Send + Sync {
    /// Own keys that loaded (indexes into the task's keys).
    fn accessed(&self, idx: &[usize]) -> Result<(), CallbackError>;
}

/// The three event fds the shell's notifiers own (`-1`: none).
#[derive(Clone, Copy)]
pub struct EventFds {
    pub store: i32,
    pub lookup: i32,
    pub load: i32,
}

/// An LMCache `Bitmap`'s bits.
pub type Bits = Vec<bool>;

struct State {
    closed: bool,
    next_tid: u64,
    completed_store: Vec<(u64, bool, u64)>,
    completed_lookup: HashMap<u64, Bits>,
    completed_load: HashMap<u64, Bits>,
    /// Insertion-ordered, as the Python dict.
    misses: Vec<(&'static str, u64)>,
    /// Submitted tasks that have not finished (`_tasks`).
    running: HashSet<u64>,
    /// Running when close() gave up waiting (`_stuck`).
    stuck: HashSet<u64>,
}

pub struct EngineConfig {
    pub num_workers: usize,
    pub io_threads: usize,
    pub efds: EventFds,
    /// A store publishes nothing and a load reads nothing into L1 once its
    /// task is this old: LMCache may then reuse the task's L1 buffers.
    pub max_task_age_s: f64,
}

pub struct Engine {
    pub pool: Arc<OwnerPool>,
    pub peers: Arc<PeerSet>,
    workers: IoPool,
    own_load_workers: IoPool,
    peer_workers: IoPool,
    load_io: IoPool,
    peer_load_io: IoPool,
    efds: EventFds,
    /// `max_task_age_s`, as f64 bits (tests may change it).
    max_task_age: AtomicU64,
    st: Mutex<State>,
    done: Condvar,
    graveyard: Mutex<Vec<KeepAlive>>,
}

/// Removes a task from `running` when it ends, ran or not (a queued task
/// dropped by `close` is cancelled: it never completes, as in Python).
struct Running {
    engine: Arc<Engine>,
    tid: u64,
}

/// Hands a task's keep-alive to the graveyard when the task ends.
struct Bury {
    engine: Arc<Engine>,
    keep: Option<KeepAlive>,
}

impl Drop for Bury {
    fn drop(&mut self) {
        if let Some(k) = self.keep.take() {
            self.engine.bury(k);
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut st = self.engine.st.lock().unwrap();
        st.running.remove(&self.tid);
        self.engine.done.notify_all();
    }
}

fn eventfd_notify(fd: i32) {
    if fd < 0 {
        return;
    }
    let one: u64 = 1;
    // SAFETY: an 8-byte write of a local u64 to an eventfd the shell keeps
    // open until begin_close() returned (checked by the caller under `st`).
    let _ = unsafe { libc::write(fd, &one as *const u64 as *const libc::c_void, 8) };
}

impl Engine {
    pub fn new(pool: Arc<OwnerPool>, peers: Arc<PeerSet>, cfg: EngineConfig) -> Arc<Self> {
        let w = cfg.num_workers.max(1);
        let io = cfg.io_threads.max(1);
        Arc::new(Engine {
            pool,
            peers,
            workers: IoPool::new("lmcache-manifest-fs", w),
            own_load_workers: IoPool::new("lmcache-manifest-fs-own-load", w),
            peer_workers: IoPool::new("lmcache-manifest-fs-peer", io),
            load_io: IoPool::new("lmcache-manifest-fs-read", io),
            peer_load_io: IoPool::new("lmcache-manifest-fs-peer-read", io),
            efds: cfg.efds,
            max_task_age: AtomicU64::new(cfg.max_task_age_s.to_bits()),
            st: Mutex::new(State {
                closed: false,
                next_tid: 0,
                completed_store: Vec::new(),
                completed_lookup: HashMap::new(),
                completed_load: HashMap::new(),
                misses: Vec::new(),
                running: HashSet::new(),
                stuck: HashSet::new(),
            }),
            done: Condvar::new(),
            graveyard: Mutex::new(Vec::new()),
        })
    }

    /// `_new_task_id`.
    pub fn new_task_id(&self) -> Result<u64, String> {
        let mut st = self.st.lock().unwrap();
        if st.closed {
            return Err("manifest_fs adapter is closed".into());
        }
        let tid = st.next_tid;
        st.next_tid += 1;
        Ok(tid)
    }

    pub fn max_task_age_s(&self) -> f64 {
        f64::from_bits(self.max_task_age.load(Ordering::Relaxed))
    }

    pub fn set_max_task_age_s(&self, v: f64) {
        self.max_task_age.store(v.to_bits(), Ordering::Relaxed)
    }

    /// The deadline of a task submitted now: LMCache holds the task's L1
    /// buffers for a TTL counted from about now.
    fn deadline(&self) -> f64 {
        monotonic() + self.max_task_age_s()
    }

    /// Store task threads at most (tests: `adapter._workers._max_workers`).
    pub fn num_workers(&self) -> usize {
        self.workers.max()
    }

    pub fn is_closed(&self) -> bool {
        self.st.lock().unwrap().closed
    }

    /// Keep-alives of completed tasks, for the caller to drop (with the GIL).
    pub fn take_graveyard(&self) -> Vec<KeepAlive> {
        std::mem::take(&mut *self.graveyard.lock().unwrap())
    }

    fn bury(&self, k: KeepAlive) {
        self.graveyard.lock().unwrap().push(k);
    }

    /// `_submit`: a new task id, then the task on `workers`. On a refused
    /// submit the error is returned and the task never runs. `keep` goes to
    /// the graveyard once the task ended, ran or not.
    fn submit(
        self: &Arc<Self>,
        workers: &IoPool,
        keep: KeepAlive,
        run: impl FnOnce(u64) + Send + 'static,
    ) -> Result<u64, String> {
        let tid = self.new_task_id()?;
        // Before the submit, so close() waits for it; a refused submit takes
        // it out again (a close racing with this sees it until then).
        self.st.lock().unwrap().running.insert(tid);
        let guard = Running {
            engine: self.clone(),
            tid,
        };
        let bury = Bury {
            engine: self.clone(),
            keep: Some(keep),
        };
        let job = Box::new(move || {
            // Dropped in this order: the keep-alive is buried before the
            // task leaves `running`.
            let _g = guard;
            let _b = bury;
            run(tid);
        });
        match workers.submit(job) {
            Ok(()) => Ok(tid),
            Err((job, why)) => {
                drop(job);
                Err(why)
            }
        }
    }

    // ------------------------------------------------------------------
    // Store
    // ------------------------------------------------------------------

    /// `submit_store_task`.
    pub fn submit_store(
        self: &Arc<Self>,
        items: Vec<TaskItem>,
        keep: KeepAlive,
    ) -> Result<u64, String> {
        let me = self.clone();
        let deadline = self.deadline();
        self.submit(&self.workers, keep, move |tid| {
            me.run_store(tid, deadline, items)
        })
    }

    /// A store task that failed before it could start (the shell could not
    /// prepare its objects): it completes as failed, like `_run_store`'s
    /// `except Exception`.
    pub fn submit_failed_store(self: &Arc<Self>, why: String) -> Result<u64, String> {
        let me = self.clone();
        self.submit(&self.workers, Box::new(()), move |tid| {
            log::exception(
                log::ADAPTER,
                &format!("manifest_fs store task {tid} failed"),
                &why,
            );
            me.complete_store(tid, false, 0);
        })
    }

    fn run_store(&self, tid: u64, deadline: f64, items: Vec<TaskItem>) {
        let r = catch_unwind(AssertUnwindSafe(|| {
            let si: Vec<StoreItem<'_>> = items
                .iter()
                .map(|it| StoreItem {
                    khash: checks::key_hash(it.skey.as_bytes()),
                    skey: it.skey.clone(),
                    // SAFETY: the keep-alive holds the buffer until completion.
                    src: unsafe { it.buf.as_slice() },
                    fp: it.fp,
                })
                .collect();
            // Reports the stored keys through on_stored.
            self.pool
                .store(&si, Some(deadline))
                .map(|(stored, ok)| (ok, stored.iter().map(|(_, e)| e.length).sum::<u64>()))
        }));
        let (ok, nbytes) = match r {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                log::exception(
                    log::ADAPTER,
                    &format!("manifest_fs store task {tid} failed"),
                    &e,
                );
                (false, 0)
            }
            Err(p) => {
                log::exception(
                    log::ADAPTER,
                    &format!("manifest_fs store task {tid} failed"),
                    &panic_text(&*p),
                );
                (false, 0)
            }
        };
        self.complete_store(tid, ok, nbytes);
    }

    fn complete_store(&self, tid: u64, ok: bool, nbytes: u64) {
        let mut st = self.st.lock().unwrap();
        st.completed_store.push((tid, ok, nbytes));
        if !st.closed {
            // close() closes the fd once `closed` is set
            eventfd_notify(self.efds.store);
        }
    }

    /// `pop_completed_store_tasks`: `(tid, ok, nbytes)` in completion order.
    pub fn pop_store(&self) -> Vec<(u64, bool, u64)> {
        std::mem::take(&mut self.st.lock().unwrap().completed_store)
    }

    // ------------------------------------------------------------------
    // Lookup
    // ------------------------------------------------------------------

    /// `submit_lookup_and_lock_task`: runs inline (memory only).
    ///
    /// `n` is the task's key count: when the shell could not encode key
    /// `skeys.len()` (`failed` says why), the keys from there on miss, as in
    /// `_run_lookup` when a key raised.
    pub fn lookup(
        &self,
        skeys: &[Arc<str>],
        n: usize,
        failed: Option<&str>,
    ) -> Result<u64, String> {
        let tid = self.new_task_id()?;
        let n = n.max(skeys.len());
        let r = catch_unwind(AssertUnwindSafe(|| {
            let mut bits = vec![false; n];
            for (i, s) in skeys.iter().enumerate() {
                let k = checks::key_hash(s.as_bytes());
                bits[i] = self.pool.lookup(&k).is_some() || self.peers.lookup(&k);
            }
            bits
        }));
        let bits = match r {
            Ok(b) => {
                if let Some(why) = failed {
                    log::exception(
                        log::ADAPTER,
                        &format!("manifest_fs lookup task {tid} failed"),
                        &why,
                    );
                }
                b
            }
            Err(p) => {
                log::exception(
                    log::ADAPTER,
                    &format!("manifest_fs lookup task {tid} failed"),
                    &panic_text(&*p),
                );
                vec![false; n]
            }
        };
        if bits.iter().any(|b| !b) {
            self.peers.nudge(); // keys a peer just published: before the next tick
        }
        let mut st = self.st.lock().unwrap();
        st.completed_lookup.insert(tid, bits);
        if !st.closed {
            eventfd_notify(self.efds.lookup);
        }
        Ok(tid)
    }

    pub fn query_lookup(&self, tid: u64) -> Option<Bits> {
        self.st.lock().unwrap().completed_lookup.remove(&tid)
    }

    // ------------------------------------------------------------------
    // Load
    // ------------------------------------------------------------------

    /// `submit_load_task`: a task with any key not in this pool runs on the
    /// threads for other pools.
    pub fn submit_load(
        self: &Arc<Self>,
        items: Vec<TaskItem>,
        listener: Arc<dyn LoadListener>,
        keep: KeepAlive,
    ) -> Result<u64, String> {
        let khashes: Vec<KeyHash> = items
            .iter()
            .map(|it| checks::key_hash(it.skey.as_bytes()))
            .collect();
        let own = self.pool.contains_many(&khashes).into_iter().all(|b| b);
        let workers = if own {
            self.own_load_workers.clone()
        } else {
            self.peer_workers.clone()
        };
        let me = self.clone();
        let deadline = self.deadline();
        self.submit(&workers, keep, move |tid| {
            me.run_load(tid, deadline, &items, &khashes, own, &*listener)
        })
    }

    /// A load task that failed before it could start (the shell could not
    /// prepare its objects): it completes with no key loaded.
    pub fn submit_failed_load(self: &Arc<Self>, n: usize, why: String) -> Result<u64, String> {
        let me = self.clone();
        self.submit(&self.own_load_workers, Box::new(()), move |tid| {
            log::exception(
                log::ADAPTER,
                &format!("manifest_fs load task {tid} failed"),
                &why,
            );
            let mut st = me.st.lock().unwrap();
            st.completed_load.insert(tid, vec![false; n]);
            if !st.closed {
                eventfd_notify(me.efds.load);
            }
        })
    }

    fn load_one(
        &self,
        item: &TaskItem,
        khash: &KeyHash,
        own_only: bool,
        deadline: f64,
    ) -> Result<(Option<&'static str>, bool), String> {
        if monotonic() > deadline {
            // LMCache may have given the L1 buffer to another object.
            return Ok((Some("expired"), false));
        }
        if let Some(why) = &item.bad {
            return Err(why.to_string());
        }
        // SAFETY: the keep-alive holds the buffer, and only this read writes
        // it, until the task completes.
        let dst = unsafe { item.buf.as_mut_slice() };
        if let Some(e) = self.pool.lookup(khash) {
            let reason = self.pool.read(khash, &e, dst, item.fp, Some(deadline));
            if matches!(reason, Some("short") | Some("crc")) {
                // Self-heal: the stored bytes are not this object. Reported
                // through on_deleted.
                self.pool.discard(khash, &e).map_err(|x| x.to_string())?;
            }
            return Ok((reason, true));
        }
        if own_only {
            // Gone since submit: this task runs on the own pool's threads,
            // which never wait on another pool's files.
            return Ok((Some("absent"), false));
        }
        Ok((self.peers.read(khash, dst, item.fp, Some(deadline)), false))
    }

    fn run_load(
        &self,
        tid: u64,
        deadline: f64,
        items: &[TaskItem],
        khashes: &[KeyHash],
        own_only: bool,
        listener: &dyn LoadListener,
    ) {
        let n = items.len();
        let mut bits = vec![false; n];
        let mut loaded: Vec<usize> = Vec::new();
        let body = catch_unwind(AssertUnwindSafe(|| -> Result<(), String> {
            let results: Vec<(Option<&'static str>, bool)> = if n > 1 {
                // Every read has returned before the task completes: its L1
                // buffers may be reused from then on. A read that failed or
                // never ran is a miss of its key only.
                let io = if own_only {
                    &self.load_io
                } else {
                    &self.peer_load_io
                };
                let idx: Vec<usize> = (0..n).collect();
                run_all(io, idx, &|i: usize| {
                    self.load_one(&items[i], &khashes[i], own_only, deadline)
                })
                .into_iter()
                .map(|r| match r {
                    Ok(Ok(v)) => v,
                    Ok(Err(e)) => {
                        log::error(
                            log::ADAPTER,
                            &format!("manifest_fs: a load read did not complete: {e}"),
                        );
                        (Some("error"), false)
                    }
                    Err(e) => {
                        log::error(
                            log::ADAPTER,
                            &format!("manifest_fs: a load read did not complete: {e}"),
                        );
                        (Some("error"), false)
                    }
                })
                .collect()
            } else {
                let mut out = Vec::with_capacity(n);
                for i in 0..n {
                    out.push(self.load_one(&items[i], &khashes[i], own_only, deadline)?);
                }
                out
            };
            for (i, (reason, own)) in results.into_iter().enumerate() {
                match reason {
                    None => {
                        bits[i] = true;
                        if own {
                            loaded.push(i);
                        }
                    }
                    Some(r) => self.miss(r),
                }
            }
            Ok(())
        }));
        match body {
            Ok(Ok(())) => {}
            Ok(Err(e)) => log::exception(
                log::ADAPTER,
                &format!("manifest_fs load task {tid} failed"),
                &e,
            ),
            Err(p) => log::exception(
                log::ADAPTER,
                &format!("manifest_fs load task {tid} failed"),
                &panic_text(&*p),
            ),
        }
        if !loaded.is_empty() {
            let r = catch_unwind(AssertUnwindSafe(|| listener.accessed(&loaded)));
            match r {
                Ok(Ok(())) => {}
                // A listener's error must not lose the result.
                Ok(Err(e)) => {
                    log::exception(log::ADAPTER, "manifest_fs: access listener failed", &e)
                }
                Err(p) => log::exception(
                    log::ADAPTER,
                    "manifest_fs: access listener failed",
                    &panic_text(&*p),
                ),
            }
        }
        let mut st = self.st.lock().unwrap();
        st.completed_load.insert(tid, bits);
        if !st.closed {
            eventfd_notify(self.efds.load);
        }
    }

    pub fn query_load(&self, tid: u64) -> Option<Bits> {
        self.st.lock().unwrap().completed_load.remove(&tid)
    }

    fn miss(&self, reason: &'static str) {
        let mut st = self.st.lock().unwrap();
        match st.misses.iter_mut().find(|(r, _)| *r == reason) {
            Some((_, n)) => *n += 1,
            None => st.misses.push((reason, 1)),
        }
    }

    /// Misses by reason, in first-miss order.
    pub fn misses(&self) -> Vec<(&'static str, u64)> {
        self.st.lock().unwrap().misses.clone()
    }

    // ------------------------------------------------------------------
    // Close
    // ------------------------------------------------------------------

    /// Mark the engine closed; true for the first call. From its return on,
    /// no eventfd is written and no task id is handed out.
    pub fn begin_close(&self) -> bool {
        let mut st = self.st.lock().unwrap();
        let first = !st.closed;
        st.closed = true;
        first
    }

    /// `close()`'s shutdown and bounded wait: cancel queued tasks, let
    /// running ones finish for at most `wait`; returns how many still run.
    pub fn shutdown_and_wait(&self, wait: Duration) -> usize {
        self.workers.shutdown(true);
        self.own_load_workers.shutdown(true);
        self.peer_workers.shutdown(true);
        // Reads queued by a running task still run: that task gets the wait.
        self.load_io.shutdown(false);
        self.peer_load_io.shutdown(false);
        let deadline = Instant::now() + wait;
        let mut st = self.st.lock().unwrap();
        while !st.running.is_empty() {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            st = self.done.wait_timeout(st, deadline - now).unwrap().0;
        }
        st.stuck = st.running.clone();
        st.stuck.len()
    }

    /// Tasks close() left running that still run.
    pub fn stuck(&self) -> usize {
        let st = self.st.lock().unwrap();
        st.stuck.iter().filter(|t| st.running.contains(t)).count()
    }

    /// Tasks submitted and not finished (tests).
    pub fn running(&self) -> usize {
        self.st.lock().unwrap().running.len()
    }
}
