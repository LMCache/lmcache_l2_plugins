// SPDX-License-Identifier: Apache-2.0
//! Small synchronization helpers the Python engine gets from `threading`:
//! a lock with a timed acquire (`Lock.acquire(timeout=...)`) and an `Event`.

use std::cell::UnsafeCell;
use std::ops::{Deref, DerefMut};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// A mutex whose acquire can time out. Never poisoned: a panic while it is
/// held releases it (the engine catches panics at thread boundaries).
pub struct TimedMutex<T> {
    held: Mutex<bool>,
    cv: Condvar,
    data: UnsafeCell<T>,
}

// SAFETY: access to `data` is serialized by the `held` flag.
unsafe impl<T: Send> Send for TimedMutex<T> {}
// SAFETY: as above; a guard is the only way to reach `data`.
unsafe impl<T: Send> Sync for TimedMutex<T> {}

pub struct TimedGuard<'a, T> {
    m: &'a TimedMutex<T>,
}

impl<T> TimedMutex<T> {
    pub fn new(v: T) -> Self {
        TimedMutex {
            held: Mutex::new(false),
            cv: Condvar::new(),
            data: UnsafeCell::new(v),
        }
    }

    pub fn lock(&self) -> TimedGuard<'_, T> {
        let mut h = self.held.lock().unwrap_or_else(|e| e.into_inner());
        while *h {
            h = self.cv.wait(h).unwrap_or_else(|e| e.into_inner());
        }
        *h = true;
        TimedGuard { m: self }
    }

    pub fn try_lock_for(&self, timeout: Duration) -> Option<TimedGuard<'_, T>> {
        let deadline = Instant::now() + timeout;
        let mut h = self.held.lock().unwrap_or_else(|e| e.into_inner());
        while *h {
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            h = self
                .cv
                .wait_timeout(h, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        *h = true;
        Some(TimedGuard { m: self })
    }
}

impl<T> Drop for TimedGuard<'_, T> {
    fn drop(&mut self) {
        let mut h = self.m.held.lock().unwrap_or_else(|e| e.into_inner());
        *h = false;
        self.m.cv.notify_one();
    }
}

impl<T> Deref for TimedGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        // SAFETY: the guard holds the lock.
        unsafe { &*self.m.data.get() }
    }
}

impl<T> DerefMut for TimedGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: the guard holds the lock exclusively.
        unsafe { &mut *self.m.data.get() }
    }
}

/// `threading.Event`: `set` releases every thread waiting at that moment,
/// even one that sees the flag cleared again by another waiter first (as a
/// Python waiter does: `Condition.wait` returns once notified, it does not
/// re-check the flag). Two refresh threads of one peer both wait on its kick
/// and both must see the kick that stops them.
#[derive(Default)]
pub struct Event {
    state: Mutex<EventState>,
    cv: Condvar,
}

#[derive(Default)]
struct EventState {
    set: bool,
    /// Bumped by every `set`: a waiter that saw another value was released.
    sets: u64,
    /// Threads inside `wait` (tests: set only once they all wait).
    #[cfg(test)]
    waiting: usize,
}

impl Event {
    pub fn new() -> Self {
        Event::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, EventState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn set(&self) {
        let mut s = self.lock();
        s.set = true;
        s.sets = s.sets.wrapping_add(1);
        drop(s);
        self.cv.notify_all();
    }

    pub fn clear(&self) {
        self.lock().set = false;
    }

    pub fn is_set(&self) -> bool {
        self.lock().set
    }

    pub fn wait(&self) {
        let mut s = self.lock();
        let seen = s.sets;
        #[cfg(test)]
        {
            s.waiting += 1;
        }
        while !s.set && s.sets == seen {
            s = self.cv.wait(s).unwrap_or_else(|e| e.into_inner());
        }
        #[cfg(test)]
        {
            s.waiting -= 1;
        }
    }

    #[cfg(test)]
    fn waiting(&self) -> usize {
        self.lock().waiting
    }

    /// Wait at most `timeout`; returns whether the event was set (true also
    /// if it was set while waiting and cleared before this waiter ran).
    pub fn wait_for(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut s = self.lock();
        let seen = s.sets;
        while !s.set && s.sets == seen {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            s = self
                .cv
                .wait_timeout(s, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        true
    }
}

/// `threading.RLock` without data: its holder may take it again.
#[derive(Default)]
pub struct RLock {
    /// The holding thread and how many times it holds the lock.
    owner: Mutex<(Option<std::thread::ThreadId>, usize)>,
    cv: Condvar,
}

/// Not `Send`: the thread that took the lock releases it.
pub struct RLockGuard<'a>(&'a RLock, std::marker::PhantomData<*const ()>);

impl RLock {
    pub fn new() -> Self {
        RLock::default()
    }

    pub fn lock(&self) -> RLockGuard<'_> {
        let me = std::thread::current().id();
        let mut s = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        while s.0.is_some_and(|t| t != me) {
            s = self.cv.wait(s).unwrap_or_else(|e| e.into_inner());
        }
        s.0 = Some(me);
        s.1 += 1;
        RLockGuard(self, std::marker::PhantomData)
    }
}

impl Drop for RLockGuard<'_> {
    fn drop(&mut self) {
        let mut s = self.0.owner.lock().unwrap_or_else(|e| e.into_inner());
        s.1 -= 1;
        if s.1 == 0 {
            s.0 = None;
            drop(s);
            self.0.cv.notify_one();
        }
    }
}

/// `time.monotonic()` in seconds: the same clock (`CLOCK_MONOTONIC`), so a
/// deadline the shell or a test takes from Python compares with it.
pub fn monotonic() -> f64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime(2) into a local timespec; CLOCK_MONOTONIC always
    // exists on Linux.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9
}

pub fn secs(s: f64) -> Duration {
    Duration::from_secs_f64(s.max(0.0))
}

#[cfg(test)]
mod event_tests {
    use super::Event;
    use std::sync::Arc;
    use std::time::Duration;

    /// Two waiters, each clearing the event once woken (a refresh thread's
    /// `kick.wait(); kick.clear()`): one `set` while both wait releases both,
    /// as `threading.Event.set` does.
    #[test]
    fn one_set_releases_every_waiter_even_if_one_clears_first() {
        for _ in 0..200 {
            let ev = Arc::new(Event::new());
            let (done, released) = std::sync::mpsc::channel();
            for _ in 0..2 {
                let (ev, done) = (ev.clone(), done.clone());
                std::thread::spawn(move || {
                    ev.wait();
                    ev.clear();
                    let _ = done.send(());
                });
            }
            while ev.waiting() < 2 {
                std::thread::yield_now();
            }
            ev.set();
            for _ in 0..2 {
                // A missed waiter fails the test instead of hanging it.
                assert!(released.recv_timeout(Duration::from_secs(5)).is_ok());
            }
        }
    }

    #[test]
    fn wait_for_times_out_unset_and_returns_at_once_when_set() {
        let ev = Event::new();
        assert!(!ev.wait_for(Duration::from_millis(5)));
        ev.set();
        assert!(ev.wait_for(Duration::from_secs(5)));
        ev.clear();
        assert!(!ev.is_set());
    }
}

#[cfg(test)]
mod rlock_tests {
    use super::RLock;
    use std::sync::Arc;
    use std::time::Duration;

    /// Its holder takes it again; another thread waits until every hold of
    /// the holder ended.
    #[test]
    fn rlock_is_reentrant_and_excludes_other_threads() {
        let l = Arc::new(RLock::new());
        let outer = l.lock();
        let inner = l.lock();
        let (tx, rx) = std::sync::mpsc::channel();
        let l2 = l.clone();
        let t = std::thread::spawn(move || {
            let _g = l2.lock();
            tx.send(()).unwrap();
        });
        drop(inner);
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
        drop(outer);
        assert!(rx.recv_timeout(Duration::from_secs(5)).is_ok());
        t.join().unwrap();
    }
}
