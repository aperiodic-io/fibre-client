//! The session workload through the SDK (results/extents.md): sessions of an agent's requests,
//! each request acknowledged before its session's next, `--in-flight` sessions at a time, stored
//! as sent or as extents; then every session read back and compared.
//!
//!   sessions --nodes tcp://a:7000,tcp://b:7000,tcp://c:7000 --token T --trace swe-full.bin
//!            [--mode extents|plain] [--reset-events 64] [--in-flight 16] [--passes 1]
//!            [--pids 1,2,3] [--label run]
//!
//! `--trace`: `[u32 session][u32 len][body]`, little endian (bench/session/extents.sh makes
//! them). `--pids`: the nodes' processes, for their CPU time. One JSON line.

// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]
use precog_client::Client;
use precog_client::extents::Extents;
use precog_client::mesh::MeshClient;
use precog_client::proto::{Control, ControlResp};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

fn arg<T: std::str::FromStr>(args: &[String], k: &str, d: T) -> T {
    args.iter()
        .position(|a| a == k)
        .map_or(d, |i| args[i + 1].parse().ok().unwrap())
}

/// User and system CPU seconds of a process, and its peak resident set in MiB.
fn cpu_rss(pid: &str) -> (f64, f64) {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let f: Vec<&str> = stat.rsplit(") ").next().unwrap_or("").split(' ').collect();
    let ticks = |i: usize| f.get(i).and_then(|x| x.parse::<f64>().ok()).unwrap_or(0.0);
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let hwm = status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|l| l.trim().trim_end_matches(" kB").trim().parse::<f64>().ok());
    ((ticks(11) + ticks(12)) / 100.0, hwm.unwrap_or(0.0) / 1024.0)
}

fn pct(sorted: &[u64], p: f64) -> f64 {
    let i = ((sorted.len() as f64 * p) as usize).min(sorted.len().saturating_sub(1));
    sorted.get(i).copied().unwrap_or(0) as f64 / 1000.0
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let nodes: Vec<String> = (arg(&args, "--nodes", String::new()).split(','))
        .map(str::to_owned)
        .collect();
    let token: String = arg(&args, "--token", String::new());
    let mode: String = arg(&args, "--mode", "extents".to_string());
    let extents = (mode == "extents").then(|| Extents {
        reset_events: arg(&args, "--reset-events", Extents::default().reset_events),
        arena_bytes: arg(&args, "--arena-bytes", Extents::default().arena_bytes),
    });
    let in_flight: usize = arg(&args, "--in-flight", 16);
    let passes: usize = arg(&args, "--passes", 1);
    let pids: String = arg(&args, "--pids", String::new());
    let pids: Vec<&str> = pids.split(',').filter(|p| !p.is_empty()).collect();
    let trace: String = arg(&args, "--trace", String::new());

    let d = std::fs::read(&trace)?;
    let mut by: std::collections::BTreeMap<u32, Vec<Vec<u8>>> = Default::default();
    let mut i = 0;
    while i + 8 <= d.len() {
        let s = u32::from_le_bytes(d[i..i + 4].try_into()?);
        let n = u32::from_le_bytes(d[i + 4..i + 8].try_into()?) as usize;
        by.entry(s).or_default().push(d[i + 8..i + 8 + n].to_vec());
        i += 8 + n;
    }
    drop(d);
    let sessions: Arc<Vec<(u32, Vec<Vec<u8>>)>> = Arc::new(by.into_iter().collect());
    let calls: usize = sessions.iter().map(|s| s.1.len()).sum();
    let logical: usize = sessions.iter().flat_map(|s| &s.1).map(|e| e.len()).sum();

    let client = Client::connect(&nodes, &token)?;
    let mc = MeshClient::new(
        nodes
            .iter()
            .map(|a| a.parse())
            .collect::<anyhow::Result<_>>()?,
        token.clone(),
    )?;
    let log_bytes = || async {
        let mut total = 0;
        for n in 0..nodes.len() {
            if let Ok(ControlResp::Status(s)) = mc.control(n, &Control::Status).await {
                total += s.bytes;
            }
        }
        total
    };
    let server_cpu = || pids.iter().map(|p| cpu_rss(p).0).sum::<f64>();

    // write
    let (bytes0, cpu0, server0) = (log_bytes().await, cpu_rss("self").0, server_cpu());
    let (held_max, held_sum) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicU64::new(0)));
    let encode_us = Arc::new(AtomicU64::new(0));
    let t = Instant::now();
    let (mut acks, mut totals) = (vec![], vec![]);
    for pass in 0..passes {
        let next = Arc::new(AtomicUsize::new(0));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..in_flight {
            let (client, sessions, next) = (client.clone(), sessions.clone(), next.clone());
            let (held_max, held_sum, encode_us) =
                (held_max.clone(), held_sum.clone(), encode_us.clone());
            let mode = mode.clone();
            let name = move |s: &u32| format!("{mode}/p{pass}-s{s}");
            tasks.spawn(async move {
                let (mut ack, mut total) = (vec![], vec![]);
                while let Some((s, events)) = sessions.get(next.fetch_add(1, Relaxed)) {
                    let mut p = client.producer(&name(s), "agent");
                    match extents {
                        Some(e) => p.set_extents(Some(e)),
                        None => p.set_chunked(true),
                    }
                    for (i, e) in events.iter().enumerate() {
                        let t0 = Instant::now();
                        p.send(i as u64, b"", e);
                        let t1 = Instant::now();
                        p.sync().await?;
                        ack.push(t1.elapsed().as_micros() as u64);
                        total.push(t0.elapsed().as_micros() as u64);
                        encode_us.fetch_add((t1 - t0).as_micros() as u64, Relaxed);
                    }
                    held_max.fetch_max(p.extent_bytes(), Relaxed);
                    held_sum.fetch_add(p.extent_bytes() as u64, Relaxed);
                }
                anyhow::Ok((ack, total))
            });
        }
        while let Some(r) = tasks.join_next().await {
            let (a, t) = r??;
            acks.extend(a);
            totals.extend(t);
        }
    }
    let write_s = t.elapsed().as_secs_f64();
    let (cpu1, server1) = (cpu_rss("self").0, server_cpu());
    // (every node has every batch soon after its ack: wait for the third copies)
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let node_bytes = (log_bytes().await - bytes0) as f64 / nodes.len() as f64 / passes as f64;
    acks.sort_unstable();
    totals.sort_unstable();

    // read every session of the first pass back, 4 at a time, and compare; then one reader per
    // session from four fifths in: how long until its first event
    let t = Instant::now();
    let next = Arc::new(AtomicUsize::new(0));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let (client, sessions, next, mode) =
            (client.clone(), sessions.clone(), next.clone(), mode.clone());
        tasks.spawn(async move {
            let (mut stored, mut late, mut alone) = (0usize, vec![], vec![]);
            while let Some((s, events)) = sessions.get(next.fetch_add(1, Relaxed)) {
                let name = format!("{mode}/p0-s{s}");
                let mut r = client.consumer_at(&name, Default::default());
                match extents {
                    Some(_) => r.set_extents(true),
                    None => r.set_chunked(true),
                }
                let (mut n, mut at, mut last) = (0, None, None);
                loop {
                    let evs = r.poll(32 << 10).await?;
                    if evs.is_empty() {
                        break;
                    }
                    for e in evs {
                        anyhow::ensure!(e.payload[..] == events[n][..], "{name}: event {n}");
                        n += 1;
                        last = Some((e.epoch, e.seq));
                    }
                    if at.is_none() && n * 5 >= events.len() * 4 && n < events.len() {
                        at = Some((r.cursor().clone(), n));
                    }
                }
                anyhow::ensure!(n == events.len(), "{name}: {n} of {} events", events.len());
                if let Some((cursor, n)) = at {
                    let t = Instant::now();
                    let mut r = client.consumer_at(&name, cursor);
                    match extents {
                        Some(_) => r.set_extents(true),
                        None => r.set_chunked(true),
                    }
                    let first = r.poll(1).await?;
                    anyhow::ensure!(first[0].payload[..] == events[n][..], "{name}: late");
                    late.push(t.elapsed().as_micros() as u64);
                }
                // the session's last request alone, rebuilt by a node
                if let (Some(_), Some((epoch, seq))) = (extents, last) {
                    let t = Instant::now();
                    let one = client.event(&name, "agent", epoch, seq).await?;
                    alone.push(t.elapsed().as_micros() as u64);
                    anyhow::ensure!(
                        one.as_deref() == events.last().map(|e| &e[..]),
                        "{name}: alone"
                    );
                }
                // what the stream holds, as a reader without the mode is served it
                let mut raw = client.consumer_at(&name, Default::default());
                loop {
                    let evs = raw.poll(4 << 20).await?;
                    if evs.is_empty() {
                        break;
                    }
                    stored += evs.iter().map(|e| e.payload.len()).sum::<usize>();
                }
            }
            anyhow::Ok((stored, late, alone))
        });
    }
    let (mut stored, mut late, mut alone) = (0, vec![], vec![]);
    while let Some(r) = tasks.join_next().await {
        let (s, l, a) = r??;
        stored += s;
        late.extend(l);
        alone.extend(a);
    }
    alone.sort_unstable();
    let read_s = t.elapsed().as_secs_f64();
    late.sort_unstable();
    let gib = (logical * passes) as f64 / (1u64 << 30) as f64;
    let n_sessions = (sessions.len() * passes) as f64;
    println!(
        "{}",
        serde_json::json!({
            "label": arg(&args, "--label", "run".to_string()),
            "trace": trace.rsplit('/').next(),
            "mode": mode,
            "reset_events": extents.map(|e| e.reset_events),
            "in_flight": in_flight,
            "passes": passes,
            "sessions": sessions.len(),
            "calls": calls,
            "logical_bytes": logical,
            "stored_event_bytes": stored,
            "logical_per_stored": logical as f64 / stored.max(1) as f64,
            "node_log_bytes_per_pass": node_bytes,
            "calls_per_s": (calls * passes) as f64 / write_s,
            "logical_mib_per_s": (logical * passes) as f64 / write_s / (1 << 20) as f64,
            "ack_p50_ms": pct(&acks, 0.5),
            "ack_p99_ms": pct(&acks, 0.99),
            "send_and_ack_p50_ms": pct(&totals, 0.5),
            "send_and_ack_p99_ms": pct(&totals, 0.99),
            "encode_cpu_s_per_gib": encode_us.load(Relaxed) as f64 / 1e6 / gib,
            "client_cpu_s_per_gib": (cpu1 - cpu0) / gib,
            "server_cpu_s_per_gib": (!pids.is_empty()).then(|| (server1 - server0) / gib),
            "client_peak_rss_mib": cpu_rss("self").1,
            "producer_held_bytes_max": held_max.load(Relaxed),
            "producer_held_bytes_mean": held_sum.load(Relaxed) as f64 / n_sessions,
            "read_back_s": read_s,
            "late_start_p50_ms": pct(&late, 0.5),
            "late_start_p99_ms": pct(&late, 0.99),
            "event_alone_p50_ms": pct(&alone, 0.5),
            "event_alone_p99_ms": pct(&alone, 0.99),
        })
    );
    Ok(())
}
