// SPDX-License-Identifier: Apache-2.0
//! Thread pools with `concurrent.futures.ThreadPoolExecutor` semantics, as the
//! Python engine uses them: threads start lazily up to a maximum when no
//! thread is idle, jobs queue, `shutdown` refuses new jobs and may cancel the
//! queued ones, and a thread that cannot start refuses the job.
//!
//! `run_all` runs a function over items and returns only once every call
//! ended (ran, was refused or was cancelled), so the callers' buffers and fds
//! are free on return: it may hand borrowed data to the pool for that reason.
//! A panic in a job is caught and reported as that job's error.

use std::any::Any;
use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex};

use crate::log;

pub type Job = Box<dyn FnOnce() + Send + 'static>;

struct State {
    queue: VecDeque<Job>,
    idle: usize,
    threads: usize,
    shutdown: bool,
    started: usize,
}

struct Inner {
    name: String,
    max: usize,
    state: Mutex<State>,
    cv: Condvar,
}

/// A lazily grown pool of at most `max` threads.
#[derive(Clone)]
pub struct IoPool {
    inner: Arc<Inner>,
}

/// Why a job did not produce a result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobError {
    /// Refused: the pool shut down, or no thread could start.
    NotSubmitted(String),
    /// Queued, then cancelled by `shutdown(cancel_queued)`.
    Cancelled,
    /// The job panicked.
    Panicked(String),
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobError::NotSubmitted(s) => write!(f, "RuntimeError({s:?})"),
            JobError::Cancelled => f.write_str("CancelledError()"),
            JobError::Panicked(s) => write!(f, "panic({s:?})"),
        }
    }
}

pub fn panic_text(p: &(dyn Any + Send)) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic".to_owned()
    }
}

impl IoPool {
    pub fn new(name: &str, max: usize) -> Self {
        IoPool {
            inner: Arc::new(Inner {
                name: name.to_owned(),
                max: max.max(1),
                state: Mutex::new(State {
                    queue: VecDeque::new(),
                    idle: 0,
                    threads: 0,
                    shutdown: false,
                    started: 0,
                }),
                cv: Condvar::new(),
            }),
        }
    }

    pub fn max(&self) -> usize {
        self.inner.max
    }

    /// Queue `job`. Like `ThreadPoolExecutor.submit`, a thread starts when
    /// none is idle and fewer than `max` run; if that start fails, the job is
    /// handed back and never runs (Python raises from `submit` then, and
    /// `run_all` never lets that call do its work). Also handed back after
    /// `shutdown`.
    pub fn submit(&self, job: Job) -> Result<(), (Job, String)> {
        // The thread-start hook (tests) may call into Python: never under the
        // state lock, which threads holding the GIL may wait for.
        let mut asked: Option<String> = None;
        loop {
            let mut st = self.inner.state.lock().unwrap();
            if st.shutdown {
                return Err((job, "cannot schedule new futures after shutdown".into()));
            }
            if st.idle > st.queue.len() || st.threads >= self.inner.max {
                st.queue.push_back(job);
                self.inner.cv.notify_one();
                return Ok(());
            }
            let name = format!("{}_{}", self.inner.name, st.started);
            if crate::sys::hook_armed() && asked.as_deref() != Some(name.as_str()) {
                drop(st);
                if let Err(e) = crate::sys::thread_start_allowed(&name) {
                    return Err((job, format!("can't start new thread: {e}")));
                }
                asked = Some(name);
                continue; // the state may have changed meanwhile
            }
            let inner = self.inner.clone();
            let mark = crate::testing::ThreadMark::new(&name);
            match std::thread::Builder::new().name(name).spawn(move || {
                let _mark = mark;
                worker(inner)
            }) {
                Ok(_) => {
                    st.threads += 1;
                    st.started += 1;
                    st.queue.push_back(job);
                    self.inner.cv.notify_one();
                    return Ok(());
                }
                Err(e) => return Err((job, format!("can't start new thread: {e}"))),
            }
        }
    }

    /// Refuse new jobs; with `cancel_queued`, drop the queued ones (each
    /// reports itself cancelled when dropped). Running jobs go on; idle
    /// threads exit.
    pub fn shutdown(&self, cancel_queued: bool) {
        let dropped: Vec<Job> = {
            let mut st = self.inner.state.lock().unwrap();
            st.shutdown = true;
            self.inner.cv.notify_all();
            if cancel_queued {
                st.queue.drain(..).collect()
            } else {
                Vec::new()
            }
        };
        drop(dropped); // outside the lock: a job's drop may take other locks
    }

    pub fn threads(&self) -> usize {
        self.inner.state.lock().unwrap().threads
    }
}

fn worker(inner: Arc<Inner>) {
    loop {
        let job = {
            let mut st = inner.state.lock().unwrap();
            loop {
                if let Some(j) = st.queue.pop_front() {
                    break Some(j);
                }
                if st.shutdown {
                    break None;
                }
                st.idle += 1;
                st = inner.cv.wait(st).unwrap();
                st.idle -= 1;
            }
        };
        match job {
            Some(j) => {
                if let Err(p) = catch_unwind(AssertUnwindSafe(j)) {
                    // Jobs catch their own panics; this is a last resort.
                    log::error(
                        log::POOL,
                        &format!("manifest_fs: a pool job panicked: {}", panic_text(&*p)),
                    );
                }
            }
            None => break,
        }
    }
    inner.state.lock().unwrap().threads -= 1;
}

// ----------------------------------------------------------------------
// run_all
// ----------------------------------------------------------------------

struct Latch {
    left: Mutex<usize>,
    cv: Condvar,
}

impl Latch {
    fn done(&self) {
        let mut n = self.left.lock().unwrap();
        *n -= 1;
        if *n == 0 {
            self.cv.notify_all();
        }
    }

    fn wait(&self) {
        let mut n = self.left.lock().unwrap();
        while *n > 0 {
            n = self.cv.wait(n).unwrap();
        }
    }
}

/// A job's slot and the latch: written exactly once, by the job or by its
/// drop when it never ran.
struct Ticket<T> {
    slot: *mut Option<Result<T, JobError>>,
    latch: Arc<Latch>,
    filled: bool,
}

// SAFETY: the slot is written by exactly one thread (the ticket's owner) and
// read by run_all only after the latch reached zero.
unsafe impl<T: Send> Send for Ticket<T> {}

impl<T> Ticket<T> {
    fn fill(&mut self, r: Result<T, JobError>) {
        // SAFETY: run_all keeps the slots alive until every ticket is done.
        unsafe { *self.slot = Some(r) };
        self.filled = true;
        self.latch.done();
    }
}

impl<T> Drop for Ticket<T> {
    fn drop(&mut self) {
        if !self.filled {
            // SAFETY: as in fill().
            unsafe { *self.slot = Some(Err(JobError::Cancelled)) };
            self.latch.done();
        }
    }
}

/// `pool.run_all`: `f` over `items` on `pool`; returns once every call ended,
/// with each call's result or why it has none.
pub fn run_all<I, T, F>(pool: &IoPool, items: Vec<I>, f: &F) -> Vec<Result<T, JobError>>
where
    I: Send,
    T: Send,
    F: Fn(I) -> T + Sync,
{
    let n = items.len();
    let mut slots: Vec<Option<Result<T, JobError>>> = (0..n).map(|_| None).collect();
    let latch = Arc::new(Latch {
        left: Mutex::new(n),
        cv: Condvar::new(),
    });
    let fptr = f as *const F as usize;
    // One base pointer: jobs write their own slot concurrently, so no
    // reference to the whole Vec may be formed until the latch is done.
    let base = slots.as_mut_ptr();
    for (i, item) in items.into_iter().enumerate() {
        let mut ticket = Ticket {
            // SAFETY: i < n = slots.len().
            slot: unsafe { base.add(i) },
            latch: latch.clone(),
            filled: false,
        };
        let job = move || {
            // SAFETY: run_all does not return before this ticket is done, so
            // `f` (borrowed for the whole call) is alive here.
            let f = unsafe { &*(fptr as *const F) };
            let r = catch_unwind(AssertUnwindSafe(|| f(item)));
            ticket.fill(r.map_err(|p| JobError::Panicked(panic_text(&*p))));
        };
        let job: Box<dyn FnOnce() + Send + '_> = Box::new(job);
        // SAFETY: erase the borrow lifetimes of `item`, `f` and the slot;
        // run_all waits for the latch, which every ticket counts down
        // exactly once (run, or dropped unrun), before they go away.
        let job: Job = unsafe { std::mem::transmute(job) };
        if let Err((job, why)) = pool.submit(job) {
            // Refused: the job never runs. Dropping it counts its ticket down
            // (as Cancelled); report the refusal instead, as a failed submit
            // does in Python.
            drop(job);
            // SAFETY: this slot's only writer (the ticket) is gone.
            unsafe { *base.add(i) = Some(Err(JobError::NotSubmitted(why))) };
        }
    }
    latch.wait();
    slots
        .into_iter()
        .map(|s| s.unwrap_or(Err(JobError::Cancelled)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn runs_everything_and_returns_results_in_order() {
        let pool = IoPool::new("t", 4);
        let data: Vec<u64> = (0..100).collect();
        let r = run_all(&pool, data.iter().collect(), &|x: &u64| x * 2);
        assert_eq!(r.len(), 100);
        for (i, v) in r.into_iter().enumerate() {
            assert_eq!(v.unwrap(), i as u64 * 2);
        }
        assert!(pool.threads() <= 4);
    }

    #[test]
    fn panics_are_results() {
        let pool = IoPool::new("t", 2);
        let r = run_all(&pool, vec![1, 2, 3], &|x: i32| {
            if x == 2 {
                panic!("boom");
            }
            x
        });
        assert_eq!(r[0], Ok(1));
        assert!(matches!(r[1], Err(JobError::Panicked(_))));
        assert_eq!(r[2], Ok(3));
    }

    /// `test_run_all_returns_only_after_every_call_ended`: a call that fails
    /// does not end the batch early; the others finish first (they still
    /// use the caller's buffers), and its failure is its result.
    #[test]
    fn run_all_returns_only_after_every_call_ended() {
        let pool = IoPool::new("t", 4);
        let done = Arc::new(Mutex::new(Vec::new()));
        let d = done.clone();
        let r = run_all(&pool, vec![0, 1, 2, 3], &move |i: i32| {
            if i == 0 {
                panic!("first");
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
            d.lock().unwrap().push(i);
            i
        });
        let mut got = done.lock().unwrap().clone();
        got.sort();
        assert_eq!(got, vec![1, 2, 3]);
        assert!(matches!(r[0], Err(JobError::Panicked(_))));
        assert_eq!(r[1..], [Ok(1), Ok(2), Ok(3)]);
        pool.shutdown(true);
        let r = run_all(&pool, vec![1], &|x: i32| x); // refused after shutdown
        assert!(matches!(r[0], Err(JobError::NotSubmitted(_))));
    }

    /// `test_run_all_does_not_run_a_call_whose_submit_failed`.
    #[test]
    fn a_call_whose_submit_failed_never_runs() {
        let pool = IoPool::new("t", 1);
        pool.shutdown(true);
        let ran = Arc::new(AtomicUsize::new(0));
        let r2 = ran.clone();
        let r = run_all(&pool, vec![1, 2], &move |_: i32| {
            r2.fetch_add(1, Ordering::SeqCst);
        });
        assert!(r
            .iter()
            .all(|x| matches!(x, Err(JobError::NotSubmitted(_)))));
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(ran.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn shutdown_refuses() {
        let pool = IoPool::new("t", 2);
        pool.shutdown(true);
        let r = run_all(&pool, vec![1], &|x: i32| x);
        assert!(matches!(r[0], Err(JobError::NotSubmitted(_))));
    }

    #[test]
    fn cancel_queued_reports_cancelled() {
        let pool = IoPool::new("t", 1);
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let ran = Arc::new(AtomicUsize::new(0));
        let g = gate.clone();
        let p2 = pool.clone();
        let h = std::thread::spawn(move || {
            let ran2 = ran.clone();
            run_all(&p2, vec![0, 1, 2], &move |i: i32| {
                if i == 0 {
                    let (m, cv) = &*g;
                    let mut open = m.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                }
                ran2.fetch_add(1, Ordering::SeqCst);
                i
            })
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        pool.shutdown(true);
        {
            let (m, cv) = &*gate;
            *m.lock().unwrap() = true;
            cv.notify_all();
        }
        let r = h.join().unwrap();
        assert_eq!(r[0], Ok(0));
        assert_eq!(r[1], Err(JobError::Cancelled));
        assert_eq!(r[2], Err(JobError::Cancelled));
    }
}
