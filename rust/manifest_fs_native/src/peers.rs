// SPDX-License-Identifier: Apache-2.0
//! The reader side of a manifest_fs namespace: discovery, log tailing, peer
//! reads. A port of `peers.py` (`PeerSet`): each peer is refreshed on its
//! own thread and the pools directory is listed on another, so a call that
//! blocks on one pool's files delays only that pool.
//!
//! Locks: `PeerSet.peers` before `Peer.lock`; `Peer.refresh` is held by
//! whoever refreshes or closes that peer (its own thread, or `close` for a
//! peer without one) and is taken before `Peer.lock`. `Peer.lock` is never
//! held across a syscall, a callback or a log record.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::format::{self, Entry, KeyHash, Record, SegId, Super};
use crate::iopool::panic_text;
use crate::log;
use crate::pool::{read_log_with, read_object, read_super, LoadFirst, PoolError};
use crate::sync::{monotonic, secs, Event};
use crate::sys::{self, Fd, OsError, R};
use crate::testing;

const REOPEN_ERRNOS: [i32; 3] = [libc::ESTALE, libc::ENOENT, libc::EBADF];

/// `_Table`: one peer's index and each segment's keys.
#[derive(Default)]
struct Table {
    index: HashMap<KeyHash, Entry>,
    by_seg: HashMap<SegId, Vec<KeyHash>>,
}

impl Table {
    /// Apply one record; a DROP's segment goes to `dropped`.
    fn apply(&mut self, rec: Record, dropped: &mut Vec<SegId>) {
        match rec {
            Record::Put { khash, e, .. } => {
                self.index.insert(khash, e);
                self.by_seg.entry(e.seg).or_default().push(khash);
            }
            Record::Del { khash, seg, off } => {
                if self
                    .index
                    .get(&khash)
                    .is_some_and(|e| e.seg == seg && e.off == off)
                {
                    self.index.remove(&khash);
                }
            }
            Record::Drop { seg } => {
                dropped.push(seg);
                if let Some(keys) = self.by_seg.remove(&seg) {
                    for k in keys {
                        if self.index.get(&k).is_some_and(|e| e.seg == seg) {
                            self.index.remove(&k);
                        }
                    }
                }
            }
        }
    }
}

/// What `peer.lock` guards.
struct Shared {
    table: Table,
    data_fds: HashMap<SegId, Fd>,
}

/// State only the peer's refresher touches.
struct Refresh {
    /// `(epoch, seq)` of the newest super followed.
    seq_seen: (u32, u64),
    log_name: String,
    log_fd: Fd,
    next_block: u64,
    super_fd: Fd,
    last_error: String,
}

struct Slots {
    /// Loads in flight.
    reads: usize,
    /// A read waited `busy_wait_s` for a slot in vain; cleared when one of
    /// its reads returns.
    stalled: bool,
}

/// `_Peer`: refresh state of one peer pool.
pub struct Peer {
    pub pool_id: String,
    dir: String,
    lock: Mutex<Shared>,
    refresh: Mutex<Refresh>,
    slots: Mutex<Slots>,
    slot_freed: Condvar,
    /// Set (to `repr`/`str` of the error) once the peer fails closed.
    failed: Mutex<Option<String>>,
    /// The refresh thread's end, once one started (`peer.worker`).
    worker: Mutex<Option<Arc<Event>>>,
    /// Set by the tick or a nudge: refresh once.
    kick: Event,
    /// Clear while a refresh runs.
    idle: Event,
    /// Monotonic start of the last refresh asked for (f64 bits).
    kicked_at: AtomicU64,
}

impl Peer {
    fn new(root: &str, pool_id: &str) -> Arc<Self> {
        let idle = Event::new();
        idle.set();
        Arc::new(Peer {
            pool_id: pool_id.to_owned(),
            dir: sys::join(&sys::join(root, "pools"), pool_id),
            lock: Mutex::new(Shared {
                table: Table::default(),
                data_fds: HashMap::new(),
            }),
            refresh: Mutex::new(Refresh {
                seq_seen: (0, 0),
                log_name: String::new(),
                log_fd: -1,
                next_block: 0,
                super_fd: -1,
                last_error: String::new(),
            }),
            slots: Mutex::new(Slots {
                reads: 0,
                stalled: false,
            }),
            slot_freed: Condvar::new(),
            failed: Mutex::new(None),
            worker: Mutex::new(None),
            kick: Event::new(),
            idle,
            kicked_at: AtomicU64::new(0f64.to_bits()),
        })
    }

    fn failed(&self) -> Option<String> {
        self.failed.lock().unwrap().clone()
    }

    pub fn is_idle(&self) -> bool {
        self.idle.is_set()
    }

    pub fn wait_idle(&self, timeout: Duration) -> bool {
        self.idle.wait_for(timeout)
    }

    pub fn entries(&self) -> usize {
        self.lock.lock().unwrap().table.index.len()
    }

    /// Forget the refresh thread (tests).
    pub fn forget_worker(&self) {
        *self.worker.lock().unwrap() = None;
    }

    pub fn has_worker(&self) -> bool {
        self.worker.lock().unwrap().is_some()
    }

    fn kicked_at(&self) -> f64 {
        f64::from_bits(self.kicked_at.load(Ordering::SeqCst))
    }
}

/// `PeerSet.status()`.
#[derive(Clone, Debug)]
pub struct PeerStatus {
    pub peers: usize,
    pub peer_entries: usize,
    pub peers_failed: Vec<String>,
    pub peers_not_indexed: usize,
    pub peers_refreshing: usize,
}

pub struct PeerConfig {
    pub root: String,
    pub own_pool_id: String,
    pub refresh_s: f64,
    pub start: bool,
    pub max_reads: i64,
    pub busy_wait_s: f64,
    pub nudge_s: f64,
    pub gate: Option<Arc<LoadFirst>>,
}

struct PeerList {
    peers: Vec<Arc<Peer>>,
    /// Pools beyond MAX_PEERS.
    unindexed: HashSet<String>,
}

/// Read-only view of every other pool in the namespace.
pub struct PeerSet {
    pub root: String,
    pub own: String,
    pub refresh_s: f64,
    list: Mutex<PeerList>,
    cursor: AtomicUsize,
    ticks: AtomicU64,
    max_reads: usize,
    busy_wait_s: f64,
    nudge_s: f64,
    nudged_at: Mutex<f64>,
    gate: Option<Arc<LoadFirst>>,
    /// Set by a lookup miss, served by the refresh loop.
    wake: Event,
    /// The listing thread's end, once one started.
    discoverer: Mutex<Option<Arc<Event>>>,
    stop: AtomicBool,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    me: Weak<PeerSet>,
}

/// Start a named thread, asking the test hook first (`Thread.start`).
fn spawn(name: String, f: impl FnOnce() + Send + 'static) -> Result<(), String> {
    sys::thread_start_allowed(&name).map_err(|e| e.to_string())?;
    let mark = crate::testing::ThreadMark::new(&name);
    std::thread::Builder::new()
        .name(name)
        .spawn(move || {
            let _mark = mark;
            f()
        })
        .map(|_| ())
        .map_err(|e| format!("can't start new thread: {e}"))
}

impl PeerSet {
    /// `PeerSet.__init__`: start tailing the namespace's pools.
    pub fn new(cfg: PeerConfig) -> Result<Arc<Self>, String> {
        let set = Arc::new_cyclic(|me| PeerSet {
            root: cfg.root.clone(),
            own: cfg.own_pool_id.clone(),
            refresh_s: cfg.refresh_s,
            list: Mutex::new(PeerList {
                peers: Vec::new(),
                unindexed: HashSet::new(),
            }),
            cursor: AtomicUsize::new(0),
            ticks: AtomicU64::new(0),
            max_reads: (cfg.max_reads - 1).max(1) as usize,
            busy_wait_s: cfg.busy_wait_s,
            nudge_s: cfg.nudge_s,
            nudged_at: Mutex::new(0.0),
            gate: cfg.gate.clone(),
            wake: Event::new(),
            discoverer: Mutex::new(None),
            stop: AtomicBool::new(false),
            thread: Mutex::new(None),
            me: me.clone(),
        });
        if cfg.start {
            let me = set.clone();
            let name = "manifest-fs-refresh".to_string();
            sys::thread_start_allowed(&name).map_err(|e| e.to_string())?;
            let mark = crate::testing::ThreadMark::new(&name);
            let h = std::thread::Builder::new()
                .name(name)
                .spawn(move || {
                    let _mark = mark;
                    me.run_loop()
                })
                .map_err(|e| format!("can't start new thread: {e}"))?;
            *set.thread.lock().unwrap() = Some(h);
        }
        Ok(set)
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// Whether a peer lists `khash`: a hint, nothing is pinned.
    pub fn lookup(&self, khash: &KeyHash) -> bool {
        self.snapshot()
            .iter()
            .any(|p| p.lock.lock().unwrap().table.index.contains_key(khash))
    }

    /// Validated read of a peer object into `dst`: None, or the miss reason
    /// (`absent`, `busy`, `errno` or one of `read_object`; `expired`: past
    /// `deadline`, no further peer is tried).
    pub fn read(
        &self,
        khash: &KeyHash,
        dst: &mut [u8],
        fmt_fp: u64,
        deadline: Option<f64>,
    ) -> Option<&'static str> {
        let mut reason: Option<&'static str> = Some("absent");
        for peer in self.snapshot() {
            let e = peer.lock.lock().unwrap().table.index.get(khash).copied();
            let Some(e) = e else { continue };
            if !self.enter_read(&peer) {
                reason = Some("busy"); // earlier reads held every slot past the wait
                continue;
            }
            reason = match self.data_fd(&peer, e.seg) {
                Err(_) => Some("errno"), // dropped meanwhile; another peer may have it
                Ok(fd) => read_object(fd, khash, &e, dst, fmt_fp, self.gate.as_deref(), deadline),
            };
            self.exit_read(&peer);
            if matches!(reason, None | Some("expired")) {
                return reason; // a hit, or no time left for another peer
            }
        }
        reason
    }

    /// `tick`: discover new pools, then refresh up to `PEERS_PER_TICK`
    /// peers round-robin, waiting for each at most `refresh_s`.
    pub fn tick(&self) -> Result<(), String> {
        let ticks = self.ticks.load(Ordering::SeqCst);
        let due = ticks.is_multiple_of(testing::DISCOVER_TICKS.get().max(1));
        let alive = self
            .discoverer
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|d| !d.is_set());
        if due && !alive {
            let done = Arc::new(Event::new());
            let Some(me) = self.me.upgrade() else {
                return Ok(());
            };
            let d2 = done.clone();
            spawn("manifest-fs-discover".into(), move || {
                // A panic is logged like a failed listing; `done` is always
                // set, so the next due tick starts discovery again.
                let r =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| me.discover_logged()));
                if let Err(p) = r {
                    log::exception(
                        log::PEERS,
                        "manifest_fs: pool discovery failed",
                        &panic_text(&*p),
                    );
                }
                d2.set();
            })?;
            *self.discoverer.lock().unwrap() = Some(done.clone());
            done.wait_for(secs(self.refresh_s));
        }
        let peers = self.snapshot();
        let mut kicked = Vec::new();
        if !peers.is_empty() {
            let n = peers.len().min(testing::PEERS_PER_TICK.get() as usize);
            let cursor = self.cursor.load(Ordering::SeqCst);
            for i in 0..n {
                let peer = &peers[(cursor + i) % peers.len()];
                if self.kick(peer) {
                    // else still blocked: only this peer is late
                    kicked.push(peer.clone());
                }
            }
            self.cursor
                .store((cursor + n) % peers.len(), Ordering::SeqCst);
        }
        let deadline = Instant::now() + secs(self.refresh_s);
        for peer in kicked {
            peer.idle
                .wait_for(deadline.saturating_duration_since(Instant::now()));
        }
        self.ticks.store(ticks + 1, Ordering::SeqCst);
        Ok(())
    }

    /// `nudge`: a lookup missed; only sets an event, never waits.
    pub fn nudge(&self) {
        if self.nudge_s > 0.0 {
            self.wake.set();
        }
    }

    /// `_nudge_pass` (on the refresh loop).
    pub fn nudge_pass(&self) {
        let now = monotonic();
        {
            let mut at = self.nudged_at.lock().unwrap();
            if now - *at < self.nudge_s {
                return;
            }
            *at = now;
        }
        for peer in self.snapshot() {
            if peer.failed().is_none() && now - peer.kicked_at() >= self.nudge_s {
                self.kick(&peer);
            }
        }
    }

    /// `_kick`: start one refresh of `peer` on its thread; false if one runs
    /// or the thread cannot start (the peer stays idle and is retried).
    pub fn kick(&self, peer: &Arc<Peer>) -> bool {
        if sys::hook_armed() {
            // Test seam (`PeerSet._kick` in the Python engine's tests).
            let _ = sys::point(&format!("kick:{}", peer.pool_id));
        }
        if self.stopped() || !peer.idle.is_set() {
            return false;
        }
        {
            let mut w = peer.worker.lock().unwrap();
            if w.is_none() {
                let Some(me) = self.me.upgrade() else {
                    return false;
                };
                let done = Arc::new(Event::new());
                let (p2, d2) = (peer.clone(), done.clone());
                let started = spawn(format!("manifest-fs-refresh-{}", peer.pool_id), move || {
                    me.work(&p2);
                    d2.set();
                });
                if let Err(e) = started {
                    // No thread left: try again on a later tick.
                    log::exception(log::PEERS, "manifest_fs: cannot start a refresh thread", &e);
                    return false;
                }
                *w = Some(done);
            }
        }
        peer.idle.clear();
        peer.kicked_at
            .store(monotonic().to_bits(), Ordering::SeqCst);
        peer.kick.set();
        true
    }

    pub fn status(&self) -> PeerStatus {
        let peers = self.snapshot();
        let not_indexed = self.list.lock().unwrap().unindexed.len();
        let mut failed: Vec<String> = peers
            .iter()
            .filter(|p| p.failed().is_some_and(|f| !f.is_empty()))
            .map(|p| p.pool_id.clone())
            .collect();
        failed.sort();
        PeerStatus {
            peers: peers.len(),
            peer_entries: peers.iter().map(|p| p.entries()).sum(),
            peers_failed: failed,
            peers_not_indexed: not_indexed,
            // A peer that stays here is blocked in a syscall on its files.
            peers_refreshing: peers.iter().filter(|p| !p.idle.is_set()).count(),
        }
    }

    /// `close`: stop refreshing and close every peer fd. Does not wait for
    /// a refresh or listing that is blocked: its thread closes the fds when
    /// the syscall returns.
    pub fn close(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.wake.set(); // the refresh loop sees stop at once
        let peers = self.snapshot();
        for peer in &peers {
            // Reads waiting for a slot miss now.
            let _s = peer.slots.lock().unwrap();
            peer.slot_freed.notify_all();
        }
        let h = self.thread.lock().unwrap().take();
        if let Some(h) = h {
            let _ = h.join();
        }
        for peer in self.snapshot() {
            let worker = peer.worker.lock().unwrap().clone();
            match worker {
                None => {
                    let mut rs = peer.refresh.lock().unwrap();
                    close_peer(&peer, &mut rs);
                }
                Some(done) => {
                    let idle = peer.idle.is_set();
                    peer.kick.set(); // the worker sees stop, closes the peer and exits
                    if idle {
                        done.wait();
                    }
                }
            }
        }
        let d = self.discoverer.lock().unwrap().clone();
        if let Some(d) = d {
            d.wait_for(secs(self.refresh_s));
        }
    }

    /// The peers, in discovery order (tests).
    pub fn snapshot(&self) -> Vec<Arc<Peer>> {
        self.list.lock().unwrap().peers.clone()
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    fn run_loop(&self) {
        let mut next_tick = monotonic() + self.refresh_s;
        while !self.stopped() {
            let woke = self.wake.wait_for(secs(next_tick - monotonic()));
            if self.stopped() {
                break;
            }
            let r =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> Result<(), String> {
                    if woke {
                        self.wake.clear();
                        self.nudge_pass();
                    }
                    if monotonic() >= next_tick {
                        self.tick()?;
                        next_tick = monotonic() + self.refresh_s;
                    }
                    Ok(())
                }));
            match r {
                Ok(Ok(())) => {}
                Ok(Err(e)) => log::exception(log::PEERS, "manifest_fs: refresh tick failed", &e),
                Err(p) => log::exception(
                    log::PEERS,
                    "manifest_fs: refresh tick failed",
                    &panic_text(&*p),
                ),
            }
        }
    }

    /// `_work`: one peer's refresh thread, one refresh per kick until close.
    fn work(&self, peer: &Arc<Peer>) {
        loop {
            peer.kick.wait();
            peer.kick.clear();
            if self.stopped() {
                break;
            }
            {
                let mut rs = peer.refresh.lock().unwrap();
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.refresh(peer, &mut rs)
                }));
                let err = match r {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(e),
                    Err(p) => Some(format!("RuntimeError({:?})", panic_text(&*p))),
                };
                if let Some(e) = err {
                    log::exception(
                        log::PEERS,
                        &format!("manifest_fs: refresh of {} failed", peer.pool_id),
                        &e,
                    );
                    fail(peer, &e);
                }
            }
            peer.idle.set();
        }
        let mut rs = peer.refresh.lock().unwrap();
        close_peer(peer, &mut rs);
    }

    /// `_enter_read`: register a peer read; false if the peer stays at its
    /// cap of `max_reads - 1` reads past `busy_wait_s` (then it counts as
    /// stalled until one of its reads returns).
    fn enter_read(&self, peer: &Peer) -> bool {
        let deadline = Instant::now() + secs(self.busy_wait_s);
        let mut s = peer.slots.lock().unwrap();
        while s.reads >= self.max_reads {
            let now = Instant::now();
            let left = deadline.saturating_duration_since(now);
            let timed_out = now >= deadline;
            if s.stalled || timed_out || self.stopped() {
                if timed_out {
                    s.stalled = true;
                }
                return false;
            }
            s = peer.slot_freed.wait_timeout(s, left).unwrap().0;
        }
        if self.stopped() {
            // Closed while a slot came free.
            return false;
        }
        s.reads += 1;
        true
    }

    fn exit_read(&self, peer: &Peer) {
        let mut s = peer.slots.lock().unwrap();
        s.reads -= 1;
        s.stalled = false;
        peer.slot_freed.notify_all();
    }

    fn discover_logged(&self) {
        if let Err(e) = self.discover() {
            log::exception(
                log::PEERS,
                &format!("manifest_fs: cannot list the pools of {}", self.root),
                &e,
            );
        }
    }

    /// `_discover`: index new pool directories, the first `MAX_PEERS` by name.
    fn discover(&self) -> R<()> {
        let mut ids = match sys::listdir(&sys::join(&self.root, "pools")) {
            Ok(ids) => ids,
            Err(e) if e.errno == libc::ENOENT => return Ok(()), // no pool opened here yet
            Err(e) => return Err(e),
        };
        ids.sort();
        let mut warn = Vec::new();
        {
            let mut l = self.list.lock().unwrap();
            let mut known: HashSet<String> = l.peers.iter().map(|p| p.pool_id.clone()).collect();
            let max = testing::MAX_PEERS.get() as usize;
            for pid in ids {
                if pid == self.own || known.contains(&pid) || l.unindexed.contains(&pid) {
                    continue;
                }
                if l.peers.len() >= max {
                    warn.push(pid.clone());
                    l.unindexed.insert(pid);
                    continue;
                }
                l.peers.push(Peer::new(&self.root, &pid));
                known.insert(pid);
            }
        }
        for pid in warn {
            log::warning(
                log::PEERS,
                &format!(
                    "manifest_fs: more than {} peers; {} is not indexed",
                    testing::MAX_PEERS.get(),
                    pid
                ),
            );
        }
        Ok(())
    }

    /// `_refresh`: follow the peer's super and tail its log.
    fn refresh(&self, peer: &Peer, rs: &mut Refresh) -> Result<(), String> {
        match self.refresh_inner(peer, rs) {
            Ok(()) => Ok(()),
            Err(PoolError::Os(err)) => {
                if REOPEN_ERRNOS.contains(&err.errno) {
                    close_peer(peer, rs);
                }
                let s = err.to_string();
                if s != rs.last_error {
                    // A gone pool would log every tick.
                    rs.last_error = s;
                    log::exception(
                        log::PEERS,
                        &format!("manifest_fs: refresh of {} failed", peer.pool_id),
                        &err,
                    );
                }
                Ok(())
            }
            Err(PoolError::Value(m)) | Err(PoolError::Corrupt(m)) => {
                // A log that does not parse, or a pool of another format
                // version: once, not every tick.
                fail(peer, &m);
                Ok(())
            }
            Err(other) => Err(other.to_string()),
        }
    }

    fn refresh_inner(&self, peer: &Peer, rs: &mut Refresh) -> Result<(), PoolError> {
        if rs.super_fd < 0 {
            let path = sys::join(&peer.dir, "super");
            rs.super_fd = match sys::open_direct(&path, libc::O_RDONLY) {
                Ok(fd) => fd,
                Err(e) if e.errno == libc::ENOENT => {
                    // Looked up before its owner created it, the name may stay
                    // absent in this client's cache for up to a minute (NFS
                    // negative dentries); listing the directory refreshes it.
                    sys::listdir(&peer.dir)?;
                    sys::open_direct(&path, libc::O_RDONLY)?
                }
                Err(e) => return Err(e.into()),
            };
        }
        let sb: Option<Super> = read_super(rs.super_fd)?;
        if peer.failed().is_some() {
            match &sb {
                Some(s) if (s.epoch, s.seq) > rs.seq_seen => {}
                _ => return Ok(()),
            }
            // The owner wrote a newer super (a restart or a new log): retry.
            log::info(
                log::PEERS,
                &format!("manifest_fs: reading peer {} again", peer.pool_id),
            );
            *peer.failed.lock().unwrap() = None;
            rs.log_name.clear();
        }
        let sb = match sb {
            Some(s) if !s.log_name.is_empty() && (s.epoch, s.seq) >= rs.seq_seen => s,
            // Torn, no log yet, or a late write of an older start: an old log
            // only gets no more records, so keep the current one.
            _ => return Ok(()),
        };
        rs.seq_seen = (sb.epoch, sb.seq);
        if sb.version != format::FORMAT_VERSION {
            fail(peer, &format!("unknown format version {}", sb.version));
            return Ok(());
        }
        if sb.log_name != rs.log_name {
            return self.rebuild(peer, rs, &sb);
        }
        let mut recs = Vec::new();
        let nxt = read_log_with(rs.log_fd, sb.epoch, sb.nonce, rs.next_block, false, |r| {
            recs.push(r)
        })?;
        let fds: Vec<Fd> = {
            let mut sh = peer.lock.lock().unwrap();
            let mut gone = Vec::new();
            for r in recs {
                sh.table.apply(r, &mut gone);
            }
            gone.iter().filter_map(|s| sh.data_fds.remove(s)).collect()
        };
        for fd in fds {
            sys::close(fd)?; // an unlinked segment holds space while it is open
        }
        rs.next_block = nxt;
        rs.last_error.clear();
        Ok(())
    }

    /// `_rebuild`: read a peer's new log from its start into a fresh table,
    /// then swap.
    fn rebuild(&self, peer: &Peer, rs: &mut Refresh, sb: &Super) -> Result<(), PoolError> {
        let fd = match sys::open_direct(&sys::join(&peer.dir, &sb.log_name), libc::O_RDONLY) {
            Ok(fd) => fd,
            Err(_) => return Ok(()), // rotated again meanwhile: the next refresh reads the new name
        };
        // One block at a time: no whole log of parsed records.
        let mut table = Table::default();
        let mut gone = Vec::new();
        let r = read_log_with(fd, sb.epoch, sb.nonce, 0, false, |rec| {
            table.apply(rec, &mut gone)
        });
        let nxt = match r {
            Ok(n) => n,
            Err(e) => {
                sys::close(fd)?;
                return Err(e);
            }
        };
        let live: HashSet<SegId> = table.index.values().map(|e| e.seg).collect();
        let mut fds: Vec<Fd> = {
            let mut sh = peer.lock.lock().unwrap();
            sh.table = table;
            let stale: Vec<SegId> = sh
                .data_fds
                .keys()
                .filter(|s| !live.contains(s))
                .copied()
                .collect();
            stale.iter().filter_map(|s| sh.data_fds.remove(s)).collect()
        };
        if rs.log_fd >= 0 {
            fds.push(rs.log_fd);
        }
        // The new state first: a failed close must not lose the new log fd.
        rs.log_fd = fd;
        rs.log_name = sb.log_name.clone();
        rs.next_block = nxt;
        sys::close_fds(&fds);
        Ok(())
    }

    /// `_data_fd`: the peer segment's fd, opened outside the lock (an open
    /// can hang on a hard mount).
    fn data_fd(&self, peer: &Peer, seg: SegId) -> R<Fd> {
        if let Some(&fd) = peer.lock.lock().unwrap().data_fds.get(&seg) {
            return Ok(fd);
        }
        let new = sys::open_direct(
            &sys::join(&peer.dir, &format::seg_name(seg)),
            libc::O_RDONLY,
        )?;
        let (fd, gone) = {
            let mut sh = peer.lock.lock().unwrap();
            // Closed, or its DROP was applied while it was opened: keeping
            // the fd would pin an unlinked file.
            let gone = self.stopped() || !sh.table.by_seg.contains_key(&seg);
            let fd = if gone {
                new
            } else {
                *sh.data_fds.entry(seg).or_insert(new)
            };
            (fd, gone)
        };
        if gone || fd != new {
            sys::close(new)?;
        }
        if gone {
            return Err(OsError::new(
                libc::EBADF,
                "peer set is closed or segment dropped",
            ));
        }
        Ok(fd)
    }
}

/// `_fail`: the peer's keys miss from now on, until its owner writes a newer
/// super.
fn fail(peer: &Peer, why: &str) {
    if peer.failed().is_some() {
        return;
    }
    let fds: Vec<Fd> = {
        let mut sh = peer.lock.lock().unwrap();
        sh.table = Table::default();
        sh.data_fds.drain().map(|(_, fd)| fd).collect()
    };
    sys::close_fds(&fds); // or they would keep dropped segments on disk
    *peer.failed.lock().unwrap() = Some(why.to_owned());
    log::error(
        log::PEERS,
        &format!("manifest_fs: peer {} fails closed: {}", peer.pool_id, why),
    );
}

/// `_close_peer`: drop a peer's fds; it is reopened (and its log reread) on
/// demand. The files may be another pool's after reopening.
fn close_peer(peer: &Peer, rs: &mut Refresh) {
    rs.seq_seen = (0, 0);
    let mut fds: Vec<Fd> = {
        let mut sh = peer.lock.lock().unwrap();
        sh.data_fds.drain().map(|(_, fd)| fd).collect()
    };
    rs.log_name.clear(); // forces a rebuild after reopening
    if rs.log_fd >= 0 {
        fds.push(rs.log_fd);
        rs.log_fd = -1;
    }
    if rs.super_fd >= 0 {
        fds.push(rs.super_fd);
        rs.super_fd = -1;
    }
    sys::close_fds(&fds);
}
