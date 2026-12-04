//! Shared wire protocol, RPC framing, TLS transport, placement, chunking, cursor, control-plane
//! wire commands, and low-level mesh client.
#![forbid(unsafe_code)]

pub mod chunks;
pub mod client;
mod clock;
pub mod control;
pub mod cursor;
#[cfg(feature = "agents")]
pub mod extents;
pub mod placement;
pub mod proto;
pub mod rpc;
pub mod transport;
