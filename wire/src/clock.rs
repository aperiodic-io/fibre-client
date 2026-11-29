//! The clock the crate reads: the one place it calls `Instant::now` and the like (clippy.toml
//! refuses them everywhere else), and so the seam a deterministic simulator replaces.
#![allow(clippy::disallowed_methods)]

/// tokio's clock: the one a simulated network (turmoil, `crates/cluster/tests/sim.rs`) and a
/// paused runtime move.
pub fn now() -> tokio::time::Instant {
    tokio::time::Instant::now()
}
pub fn system_now() -> std::time::SystemTime {
    std::time::SystemTime::now()
}
