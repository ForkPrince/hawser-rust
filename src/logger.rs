//! Logging identical in shape to the Go logger: Go's standard `log` package
//! with `Ldate|Ltime` flags writing to stdout, prefixed with `[LEVEL]`.
//! Example: `2026/12/22 22:25:04 [INFO] Starting in Standard mode on port 2376`

use std::io::Write;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[repr(u8)]
pub enum Level {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
}

impl Level {
    pub fn name(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }
}

static CURRENT: AtomicU8 = AtomicU8::new(Level::Info as u8);
static WRITE_LOCK: Mutex<()> = Mutex::new(());

pub fn init(level: &str) {
    let l = match level.to_ascii_lowercase().as_str() {
        "debug" => Level::Debug,
        "info" => Level::Info,
        "warn" | "warning" => Level::Warn,
        "error" => Level::Error,
        _ => Level::Info,
    };
    CURRENT.store(l as u8, Ordering::Relaxed);
}

pub fn get_level() -> &'static str {
    current().name()
}

pub fn current() -> Level {
    match CURRENT.load(Ordering::Relaxed) {
        0 => Level::Debug,
        2 => Level::Warn,
        3 => Level::Error,
        _ => Level::Info,
    }
}

pub fn is_debug_enabled() -> bool {
    current() <= Level::Debug
}

/// Format local time as Go's `log.Ldate | log.Ltime`: `2006/01/02 15:04:05`.
fn timestamp() -> String {
    // SAFETY: localtime_r with a valid out-pointer; zeroed tm is overwritten.
    unsafe {
        let mut t: libc::time_t = 0;
        libc::time(&mut t);
        let mut tm: libc::tm = std::mem::zeroed();
        if libc::localtime_r(&t, &mut tm).is_null() {
            return "1970/01/01 00:00:00".to_string();
        }
        format!(
            "{:04}/{:02}/{:02} {:02}:{:02}:{:02}",
            tm.tm_year + 1900,
            tm.tm_mon + 1,
            tm.tm_mday,
            tm.tm_hour,
            tm.tm_min,
            tm.tm_sec
        )
    }
}

pub fn log_msg(level: Level, msg: &str) {
    if level < current() {
        return;
    }
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut out = std::io::stdout().lock();
    // Go's log.Printf appends a newline only if one is missing.
    if msg.ends_with('\n') {
        let _ = write!(out, "{} [{}] {}", timestamp(), level.name(), msg);
    } else {
        let _ = writeln!(out, "{} [{}] {}", timestamp(), level.name(), msg);
    }
    let _ = out.flush();
}

#[macro_export]
macro_rules! log_debug {
    ($($arg:tt)*) => { $crate::logger::log_msg($crate::logger::Level::Debug, &format!($($arg)*)) };
}
#[macro_export]
macro_rules! log_info {
    ($($arg:tt)*) => { $crate::logger::log_msg($crate::logger::Level::Info, &format!($($arg)*)) };
}
#[macro_export]
macro_rules! log_warn {
    ($($arg:tt)*) => { $crate::logger::log_msg($crate::logger::Level::Warn, &format!($($arg)*)) };
}
#[macro_export]
macro_rules! log_error {
    ($($arg:tt)*) => { $crate::logger::log_msg($crate::logger::Level::Error, &format!($($arg)*)) };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn level_parsing_matches_go() {
        init("debug");
        assert_eq!(get_level(), "DEBUG");
        assert!(is_debug_enabled());
        init("WARNING");
        assert_eq!(get_level(), "WARN");
        init("bogus");
        assert_eq!(get_level(), "INFO");
        init("error");
        assert_eq!(get_level(), "ERROR");
        init("info");
    }

    #[test]
    fn timestamp_shape() {
        let ts = timestamp();
        assert_eq!(ts.len(), 19, "{ts}");
        assert_eq!(&ts[4..5], "/");
        assert_eq!(&ts[13..14], ":");
    }
}
