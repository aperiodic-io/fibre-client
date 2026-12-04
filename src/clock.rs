//! The clock the crate reads: the one place it calls `Instant::now` and the like (clippy.toml
//! refuses them everywhere else), and so the seam a deterministic simulator replaces.
#![allow(clippy::disallowed_methods)]

use std::time::{Instant, SystemTime};

pub fn now() -> Instant {
    Instant::now()
}

pub fn system_now() -> SystemTime {
    SystemTime::now()
}

/// The wall clock in nanoseconds since the Unix epoch (0 before it): a producer's and an
/// owner's epoch.
pub fn epoch_nanos() -> u64 {
    system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}

#[cfg(test)]
mod props {
    /// Why: a producer's or an owner's epoch is the wall clock in nanoseconds, so one made
    /// later fences off one made before it (the CursorBound model in crates/models/src/cursor.rs, Fence). An epoch of 0
    /// or one that went back would let an older producer's batches in again.
    #[test]
    fn an_epoch_is_the_wall_clock_and_a_later_one_is_not_below_it() {
        let a = super::epoch_nanos();
        let b = super::epoch_nanos();
        assert!(a > 1_577_836_800_000_000_000, "{a}"); // after 2020-01-01
        assert!(b >= a, "{b} < {a}");
    }
}
