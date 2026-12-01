//! An A/B pair of collectors per stream (crates/models/src/ab_dedup.rs), for bench/compare: each
//! pair's generator makes loadgen's ~230-byte JSON trades with dedup ids, and each feed misses an
//! event with probability `--miss`, independently. A sends its events in full; B in full too
//! (`--ab full`, today) or as a standby (`--ab shadow`: hashes, and in full only what A missed).
//! It prints, over the measured window: the events A sent a second, the bytes each feed sent
//! (ingress), and what the nodes wrote (`wal_bytes`) and stored for a peer
//! (`precog_replicated_bytes_total`, from each node's metrics port, `--metrics-port`).
//!
//!   abfeeds --nodes tcp://a:7000,tcp://b:7000,tcp://c:7000 --ab shadow [--miss 0.01]

// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]
use precog_client::Client;
use precog_client::proto::{Control, ControlResp};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

fn arg<T: std::str::FromStr>(args: &[String], k: &str, d: T) -> T {
    args.iter()
        .position(|a| a == k)
        .map_or(d, |i| args[i + 1].parse().ok().unwrap())
}

/// What the nodes wrote and replicated so far, summed over nodes.
async fn nodes_wrote(c: &Client, metrics: &[String]) -> (u64, u64) {
    let mut wal = 0;
    for n in 0..c.mesh().node_count() {
        if let Ok(ControlResp::Status(s)) = c.mesh().control(n, &Control::Status).await {
            wal += s.wal_bytes;
        }
    }
    let mut replicated = 0;
    for addr in metrics {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
            continue;
        };
        let _ = s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").await;
        let mut body = String::new();
        let _ = s.read_to_string(&mut body).await;
        replicated += (body.lines())
            .filter(|l| l.starts_with("precog_replicated_bytes_total{"))
            .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
            .sum::<f64>() as u64;
    }
    (wal, replicated)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let nodes: String = arg(&args, "--nodes", String::new());
    let stream: String = arg(&args, "--stream", "raw.bench.trades".to_string());
    let duration = Duration::from_secs(arg(&args, "--duration", 30));
    let warmup = Duration::from_secs(arg(&args, "--warmup", 5));
    let pairs: usize = arg(&args, "--pairs", 8);
    let miss: f64 = arg(&args, "--miss", 0.01);
    let batch: usize = arg(&args, "--batch", 50);
    let shadow = arg(&args, "--ab", "shadow".to_string()) == "shadow";
    let label: String = arg(&args, "--label", "run".to_string());
    let port: u16 = arg(&args, "--metrics-port", 9464);
    let addrs: Vec<String> = nodes.split(',').map(String::from).collect();
    let metrics: Vec<String> = (addrs.iter())
        .filter_map(|a| {
            Some(format!(
                "{}:{port}",
                a.strip_prefix("tcp://")?.split(':').next()?
            ))
        })
        .collect();
    let client = Client::connect(&addrs, &arg(&args, "--token", "in-cluster".to_string()))?;
    // what each feed sent in the window (bytes: id, payload and a batch's ~14 bytes an event; a
    // shadow's 8 a hash), and the events A sent
    let (a_bytes, b_bytes, a_events, b_fills) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let start = Instant::now();
    let (from, end) = (start + warmup, start + warmup + duration);
    let in_window = move || {
        let now = Instant::now();
        now >= from && now < end
    };
    let mut tasks = vec![];
    for w in 0..pairs {
        let stream = format!("{stream}-{w}");
        let (to_a, mut a_rx) = tokio::sync::mpsc::channel::<(Vec<u8>, Vec<u8>)>(4096);
        // (room for what arrives while a standby's flush waits the nodes' shadow_wait_ms)
        let (to_b, mut b_rx) = tokio::sync::mpsc::channel::<(Vec<u8>, Vec<u8>)>(1 << 18);
        // the pair's events, each seen by A, by B, by both, or (miss²) neither
        tasks.push(tokio::spawn(async move {
            let mut rng = 0x9e37_79b9_7f4a_7c15u64 ^ w as u64;
            let next = |rng: &mut u64| {
                *rng ^= *rng << 13;
                *rng ^= *rng >> 7;
                *rng ^= *rng << 17;
                (*rng % 1_000_000) as f64 / 1e6
            };
            let mut trade = 0u64;
            while Instant::now() < end {
                trade += 1;
                let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_micros() as u64;
                let v = serde_json::json!({"exchange": "bench", "symbol": format!("SYM{w}-{}", trade % 3),
                    "trade_id": trade, "price": 20000.0 + (trade % 40000) as f64 * 1.000_1, "qty": (trade % 5000) as f64 / 1000.0,
                    "side": if trade.is_multiple_of(2) { "buy" } else { "sell" }, "time_us": now, "local_timestamp_us": now, "pair": w});
                let e = (format!("pair-{w}-{trade}").into_bytes(), serde_json::to_vec(&v).unwrap());
                let (a, b) = (next(&mut rng) >= miss, next(&mut rng) >= miss);
                if a && to_a.send(e.clone()).await.is_err() {
                    break;
                }
                if b && to_b.send(e).await.is_err() {
                    break;
                }
            }
        }));
        let (c, ab, ae) = (client.clone(), a_bytes.clone(), a_events.clone());
        let s = stream.clone();
        tasks.push(tokio::spawn(async move {
            let mut p = c.producer(&s, "a");
            let mut n = 0usize;
            while let Some((id, v)) = a_rx.recv().await {
                if in_window() {
                    ab.fetch_add((id.len() + v.len() + 14) as u64, Relaxed);
                    ae.fetch_add(1, Relaxed);
                }
                p.send(0, &id, &v);
                n += 1;
                if n.is_multiple_of(batch) {
                    p.flush().await.unwrap();
                }
            }
            p.sync().await.unwrap();
        }));
        let (c, bb, fills) = (client.clone(), b_bytes.clone(), b_fills.clone());
        tasks.push(tokio::spawn(async move {
            if !shadow {
                let mut p = c.producer(&stream, "b");
                let mut n = 0usize;
                while let Some((id, v)) = b_rx.recv().await {
                    if in_window() {
                        bb.fetch_add((id.len() + v.len() + 14) as u64, Relaxed);
                    }
                    p.send(0, &id, &v);
                    n += 1;
                    if n.is_multiple_of(batch) {
                        p.flush().await.unwrap();
                    }
                }
                return p.sync().await.unwrap();
            }
            let mut sb = c.standby(&stream, "b");
            // each flush takes what arrived while the last one waited: the nodes' wait sets B's
            // latency, not the rate
            while let Some(first) = b_rx.recv().await {
                let mut sizes = vec![first.0.len() + first.1.len() + 14];
                sb.send(0, &first.0, &first.1).unwrap();
                while sizes.len() < 60_000 {
                    let Ok((id, v)) = b_rx.try_recv() else { break };
                    sizes.push(id.len() + v.len() + 14);
                    sb.send(0, &id, &v).unwrap();
                }
                let held = sizes.len() as u64;
                let filled = sb.flush().await.unwrap();
                if in_window() {
                    // ponytail: a fill's bytes counted at the flush's average event size
                    let avg = sizes.iter().sum::<usize>() as u64 / held;
                    bb.fetch_add(8 * held + 18 + filled as u64 * avg, Relaxed);
                    fills.fetch_add(filled as u64, Relaxed);
                }
            }
        }));
    }
    tokio::time::sleep_until(from.into()).await;
    let before = nodes_wrote(&client, &metrics).await;
    tokio::time::sleep_until(end.into()).await;
    let after = nodes_wrote(&client, &metrics).await;
    for t in tasks {
        t.await?;
    }
    let secs = duration.as_secs_f64();
    let (a, b) = (a_bytes.load(Relaxed), b_bytes.load(Relaxed));
    println!(
        "{}",
        serde_json::json!({"label": label, "ab": if shadow { "shadow" } else { "full" }, "pairs": pairs, "miss": miss,
            "a_events_per_sec": a_events.load(Relaxed) as f64 / secs, "b_fills": b_fills.load(Relaxed),
            "ingress_bytes": a + b, "ingress_a_bytes": a, "ingress_b_bytes": b,
            "wal_bytes": after.0 - before.0, "replicated_bytes": after.1 - before.1})
    );
    Ok(())
}
