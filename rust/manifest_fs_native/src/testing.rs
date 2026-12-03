// SPDX-License-Identifier: Apache-2.0
//! Test-settable constants and the crash points (the Python engine's module
//! constants and `pool.fault_hook`). Production code only reads them; only
//! an explicit `testing_*` call from a test process changes them.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use crate::CallbackError;

/// A constant that a test may change, like a Python module attribute.
pub struct Knob {
    pub name: &'static str,
    bits: AtomicU64,
    float: bool,
}

impl Knob {
    const fn int(name: &'static str, v: u64) -> Self {
        Knob {
            name,
            bits: AtomicU64::new(v),
            float: false,
        }
    }

    const fn float(name: &'static str, bits: u64) -> Self {
        Knob {
            name,
            bits: AtomicU64::new(bits),
            float: true,
        }
    }

    pub fn get(&self) -> u64 {
        debug_assert!(!self.float);
        self.bits.load(Ordering::Relaxed)
    }

    pub fn secs(&self) -> f64 {
        debug_assert!(self.float);
        f64::from_bits(self.bits.load(Ordering::Relaxed))
    }

    pub fn is_float(&self) -> bool {
        self.float
    }

    pub fn set_int(&self, v: u64) {
        self.bits.store(v, Ordering::Relaxed)
    }

    pub fn set_float(&self, v: f64) {
        self.bits.store(v.to_bits(), Ordering::Relaxed)
    }

    pub fn value(&self) -> f64 {
        if self.float {
            self.secs()
        } else {
            self.get() as f64
        }
    }
}

// owner pool
pub static LOG_MIN_BLOCKS: Knob = Knob::int("LOG_MIN_BLOCKS", 1024);
pub static CLOSE_LOG_WAIT_S: Knob = Knob::float("CLOSE_LOG_WAIT_S", 0x4014_0000_0000_0000); // 5.0
pub static ROTATE_RETRY_S: Knob = Knob::float("ROTATE_RETRY_S", 0x3FF0_0000_0000_0000); // 1.0
pub static BACKGROUND_ROTATE_KEYS: Knob = Knob::int("BACKGROUND_ROTATE_KEYS", 4096);
pub static LIVE_CHUNK: Knob = Knob::int("LIVE_CHUNK", 256);
// Largest log read (8 MiB). Doubling without a bound would allocate twice
// the log, and a read past 0x7ffff000 bytes returns short, which ends a
// replay early.
pub static READ_MAX_BLOCKS: Knob = Knob::int("READ_MAX_BLOCKS", 2048);
// peer set
pub static PEERS_PER_TICK: Knob = Knob::int("PEERS_PER_TICK", 16);
pub static MAX_PEERS: Knob = Knob::int("MAX_PEERS", 32);
pub static DISCOVER_TICKS: Knob = Knob::int("DISCOVER_TICKS", 10);

pub static KNOBS: [&Knob; 9] = [
    &LOG_MIN_BLOCKS,
    &CLOSE_LOG_WAIT_S,
    &ROTATE_RETRY_S,
    &BACKGROUND_ROTATE_KEYS,
    &LIVE_CHUNK,
    &READ_MAX_BLOCKS,
    &PEERS_PER_TICK,
    &MAX_PEERS,
    &DISCOVER_TICKS,
];

pub fn knob(name: &str) -> Option<&'static Knob> {
    KNOBS.iter().copied().find(|k| k.name == name)
}

/// Called with a crash-point name; an Err propagates out of the engine call
/// unchanged, like the hook's Python exception.
pub type FaultHook = Arc<dyn Fn(&str) -> Result<(), CallbackError> + Send + Sync>;

static FAULT_HOOK: RwLock<Option<FaultHook>> = RwLock::new(None);
/// Whether a fault hook is set: unarmed, a crash point costs this one load.
static FAULT_ARMED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn set_fault_hook(h: Option<FaultHook>) {
    let mut slot = FAULT_HOOK.write().unwrap_or_else(|e| e.into_inner());
    FAULT_ARMED.store(h.is_some(), std::sync::atomic::Ordering::SeqCst);
    *slot = h;
}

/// A failure inside a fault hook (the hook's exception).
#[derive(Debug)]
pub struct HookFailed(pub CallbackError);

/// `pool.fault(point)`: call the hook at a named crash point, if a test set one.
pub fn fault(point: &str) -> Result<(), HookFailed> {
    if !FAULT_ARMED.load(std::sync::atomic::Ordering::Relaxed) {
        return Ok(());
    }
    let h = FAULT_HOOK.read().unwrap_or_else(|e| e.into_inner()).clone();
    match h {
        Some(h) => h(point).map_err(HookFailed),
        None => Ok(()),
    }
}

// ----------------------------------------------------------------------
// Live engine threads (tests: the native side of `threading.enumerate()`)
// ----------------------------------------------------------------------

static LIVE: std::sync::Mutex<Vec<(u64, String)>> = std::sync::Mutex::new(Vec::new());
static NEXT_MARK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Lists an engine thread among the live ones until it is dropped.
pub struct ThreadMark(u64);

impl ThreadMark {
    /// Register a thread about to be spawned with `name`; move the mark into
    /// the thread's body, so it is listed from the spawn (as Python lists a
    /// thread once `start()` returned) until the body ends, or until the
    /// spawn fails and drops it.
    pub fn new(name: &str) -> Self {
        let id = NEXT_MARK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        LIVE.lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((id, name.to_owned()));
        ThreadMark(id)
    }
}

impl Drop for ThreadMark {
    fn drop(&mut self) {
        LIVE.lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(id, _)| *id != self.0);
    }
}

/// `(id, name)` of the engine threads alive now (ids are never reused).
pub fn live_threads() -> Vec<(u64, String)> {
    LIVE.lock().unwrap_or_else(|e| e.into_inner()).clone()
}
