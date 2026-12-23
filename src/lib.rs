//! Hawser — remote Docker agent for Dockhand.
//!
//! Rust rewrite of [Finsys/hawser](https://github.com/Finsys/hawser)
//! (ForkPrince fork), with behavioural parity as the goal: same
//! environment configuration, standard-mode HTTP proxy, edge-mode
//! WebSocket protocol, compose/systemd/metrics behaviour.

pub mod config;
pub mod docker;
pub mod edge;
pub mod httpx;
pub mod logger;
pub mod metrics;
pub mod pool;
pub mod protocol;
pub mod server;
pub mod tls;

/// Version/commit baked in at build time (Go ldflags analogue).
pub const VERSION: &str = match option_env!("HAWSER_VERSION") {
    Some(v) => v,
    None => "dev",
};
pub const COMMIT: &str = match option_env!("HAWSER_COMMIT") {
    Some(c) => c,
    None => "unknown",
};
