//! What a client with the extents codec would send (results/client-codec.md): every session of
//! a trace through its own encoder, as `Producer::set_extents` does it, the encoded events
//! written as a trace of the same format, and one JSON line with the bytes and the CPU.
//!
//!   transit <trace in> <trace out>
//!
//! A trace is `[u32 session][u32 len][body]`, little endian (bench/session/extents.sh).

// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]
use precog_client::extents::{Encoder, Extents};
use std::collections::HashMap;
use std::io::Write;

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let trace = std::fs::read(&args[1])?;
    let mut out = std::io::BufWriter::new(std::fs::File::create(&args[2])?);
    let mut sessions: HashMap<u32, (Encoder, u64)> = HashMap::new();
    let (mut events, mut bytes_in, mut bytes_out, mut held, mut at) = (0u64, 0u64, 0u64, 0usize, 0);
    let mut encode = std::time::Duration::ZERO;
    while at < trace.len() {
        let word = |i: usize| u32::from_le_bytes(trace[i..i + 4].try_into().unwrap());
        let (session, len) = (word(at), word(at + 4) as usize);
        let body = &trace[at + 8..at + 8 + len];
        at += 8 + len;
        let (encoder, seq) = sessions
            .entry(session)
            .or_insert_with(|| (Encoder::new(Extents::default()), 0));
        let start = std::time::Instant::now();
        let stored = encoder.encode(*seq, body)?;
        encode += start.elapsed();
        *seq += 1;
        held = held.max(encoder.bytes());
        (events, bytes_in, bytes_out) = (
            events + 1,
            bytes_in + len as u64,
            bytes_out + stored.len() as u64,
        );
        out.write_all(&session.to_le_bytes())?;
        out.write_all(&(stored.len() as u32).to_le_bytes())?;
        out.write_all(&stored)?;
    }
    out.flush()?;
    println!(
        "{}",
        serde_json::json!({
            "runtime": "rust (native)", "option": "extents", "events": events,
            "bytes_in": bytes_in, "bytes_out": bytes_out,
            "encode_us_per_event": encode.as_micros() as f64 / events as f64,
            "encoder_bytes_max": held,
        })
    );
    Ok(())
}
