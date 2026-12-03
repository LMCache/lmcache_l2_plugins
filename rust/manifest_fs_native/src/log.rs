// SPDX-License-Identifier: Apache-2.0
//! Log records go to Python's `logging`, under the Python engine's logger
//! names (`lmcache_l2_plugins.manifest_fs.pool`, `.peers`, `.format`,
//! `.adapter`), through a sink the bindings install. Without one (cargo
//! tests) they go to stderr.

use std::sync::{Arc, RwLock};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Debug = 10,
    Info = 20,
    Warning = 30,
    Error = 40,
}

/// `(level, logger name, message, error text)`: the error text stands in for
/// the exception `logger.exception` would attach.
pub type Sink = Arc<dyn Fn(Level, &str, &str, Option<&str>) + Send + Sync>;

static SINK: RwLock<Option<Sink>> = RwLock::new(None);

pub fn set_sink(sink: Option<Sink>) {
    *SINK.write().unwrap_or_else(|e| e.into_inner()) = sink;
}

pub fn log(level: Level, logger: &str, msg: &str) {
    emit(level, logger, msg, None)
}

fn emit(level: Level, logger: &str, msg: &str, exc: Option<&str>) {
    let sink = SINK.read().unwrap_or_else(|e| e.into_inner()).clone();
    match sink {
        Some(s) => s(level, logger, msg, exc),
        None => {
            if level as i32 >= Level::Warning as i32 {
                match exc {
                    Some(x) => eprintln!("{logger} {level:?}: {msg}\n  {x}"),
                    None => eprintln!("{logger} {level:?}: {msg}"),
                }
            }
        }
    }
}

pub const POOL: &str = "lmcache_l2_plugins.manifest_fs.pool";
pub const PEERS: &str = "lmcache_l2_plugins.manifest_fs.peers";
pub const FORMAT: &str = "lmcache_l2_plugins.manifest_fs.format";
pub const ADAPTER: &str = "lmcache_l2_plugins.manifest_fs.adapter";

pub fn info(logger: &str, msg: &str) {
    log(Level::Info, logger, msg)
}

pub fn warning(logger: &str, msg: &str) {
    log(Level::Warning, logger, msg)
}

pub fn error(logger: &str, msg: &str) {
    log(Level::Error, logger, msg)
}

/// `logger.exception(msg)`: ERROR with the same message; the error's text
/// goes along in place of the exception and its traceback.
pub fn exception(logger: &str, msg: &str, err: &dyn std::fmt::Display) {
    emit(Level::Error, logger, msg, Some(&err.to_string()))
}
