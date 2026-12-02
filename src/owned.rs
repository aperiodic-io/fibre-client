//! Owned streams (Enterprise): one owner per stream gives its events dense sequence numbers,
//! and an owner that takes over fences the one it supersedes, which stops at its next batch.
//! The protocol is `crates/models/src/owned.rs` (`OwnedStreams`): `Owner::takeover` is its
//! `Promise` and `Own` actions, `Owner::append` its `Append` and `Adopt`; each node's side is
//! `precog_cluster::owned::Copy`.
//!
//! An owner talks to each of the stream's nodes itself. Its log is runs of (owner epoch, first
//! sequence number): the log of the copy it took over, cut where that copy held it, then its
//! own epoch's. A batch is acknowledged once a majority of the stream's nodes hold the log
//! through it.

use crate::mesh::MeshClient;
use crate::proto::{Batch, Control, ControlResp, Kind, LogId, OWNER, Refused};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use std::sync::Arc;

/// A node's copy as it answered: its index, its runs, how far it holds them.
#[derive(Clone, Debug)]
struct Copy {
    node: usize,
    log: Vec<(u64, u64)>,
    held: u64,
}

/// The stream's owner, at one epoch.
pub struct Owner {
    mc: Arc<MeshClient>,
    stream: String,
    epoch: u64,
    log: Vec<(u64, u64)>,
    len: u64,
    /// The stream's nodes (indices of the client's), how far each holds the log, and how
    /// many make a majority of them.
    held: Vec<(usize, u64)>,
    need: usize,
    /// An append's outcome is unknown: the owner takes no other until it takes over again.
    poisoned: bool,
    /// How much of its log the owner knows acknowledged, which it tells the nodes with every
    /// request (`Control::Own`'s `acked`): they serve readers that far (F1-1, model rule
    /// `reads_committed`). Below `len` only while a takeover is not yet held by a majority.
    acked: u64,
}

/// The longest `Owner::told` waits for the nodes to answer.
pub const TOLD_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// The copy an owner takes over from: the one whose log is of the newest owner, then the one
/// that holds it furthest (model rule `stamp_epoch`: by the epoch of the log a copy took, not
/// by its last entry's writer).
fn best(copies: &[Copy]) -> Option<&Copy> {
    copies
        .iter()
        .max_by_key(|c| (c.log.last().map_or(0, |r| r.0), c.held))
}

/// The owner's log: the copy's runs cut where it holds them, then `epoch`'s.
fn runs(c: &Copy, epoch: u64) -> Vec<(u64, u64)> {
    let mut log: Vec<_> = c.log.iter().copied().filter(|r| r.1 < c.held).collect();
    log.push((epoch, c.held));
    log
}

/// The epoch of the run that holds `seq`, and where that run ends.
fn run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    let i = log
        .iter()
        .rposition(|r| r.1 <= seq)
        .expect("a log starts at 0");
    (log[i].0, log.get(i + 1).map_or(u64::MAX, |r| r.1))
}

/// The owner log that holds `seq`, and where a fetch of it from there ends: its run's end, and
/// no further than `len`, what the owner knows acknowledged (past it: an append that failed).
fn fetch_bound(log: &[(u64, u64)], len: u64, seq: u64) -> (u64, u64) {
    let (epoch, end) = run_of(log, seq);
    (epoch, end.min(len))
}

/// An error that is a node's refusal at a majority, as `Refused` (`downcast_ref`).
fn refused(why: Vec<Refused>, got: usize, need: usize) -> anyhow::Error {
    let worst = why.iter().max_by_key(|r| match r {
        Refused::Deleted(e) => (2, *e),
        Refused::Fenced(e) => (1, *e),
        Refused::Malformed => (0, 0),
    });
    match worst {
        Some(r) => anyhow::Error::new(*r).context(format!("{got} of the {need} nodes needed")),
        None => anyhow::anyhow!("{got} of the {need} nodes needed answered"),
    }
}

impl Owner {
    /// Takes the stream over at `epoch`, above every owner before it (a clock in nanoseconds
    /// is: `Client::own`). A majority of the stream's nodes must promise (model rule
    /// `majority_tail`): the owner takes the best of their copies, and makes a majority hold
    /// it as its own log before it returns. Refused (`Refused::Fenced`) if a majority promised
    /// a newer owner, and `Refused::Deleted` if the stream is deleted below `epoch`.
    pub async fn takeover(mc: Arc<MeshClient>, stream: &str, epoch: u64) -> Result<Owner> {
        let promise = Control::Promise {
            stream: stream.into(),
            epoch,
        };
        let (nodes, answers) = ask_all(&mc, stream, &promise).await?;
        let need = nodes / 2 + 1;
        let mut copies = vec![];
        let mut why = vec![];
        for (node, a) in answers {
            match a {
                Some((log, held, None)) => copies.push(Copy { node, log, held }),
                Some((_, _, Some(r))) => why.push(r),
                None => {}
            }
        }
        if copies.len() < need {
            return Err(refused(why, copies.len(), need));
        }
        let mc_nodes = mc.node_count();
        let mut o = Owner {
            mc,
            stream: stream.into(),
            epoch,
            log: vec![],
            len: 0,
            // (every node: one down now takes the log when it is back)
            held: (0..mc_nodes).map(|n| (n, 0)).collect(),
            need,
            poisoned: false,
            acked: 0,
        };
        // the copy taken is now the owner's log: a majority takes it, with what it lacks of
        // it. A node that missed a delete hands over what the delete forgot, which the nodes
        // that have it refuse: the copies that name a log below the floor they refuse by are
        // passed over, and the best of the others taken (model rule `delete_refuses`)
        let mut floor = 0;
        loop {
            let live: Vec<Copy> = (copies.iter())
                .filter(|c| c.log.iter().all(|r| r.0 >= floor))
                .cloned()
                .collect();
            let empty = Copy {
                node: 0,
                log: vec![],
                held: 0,
            };
            let b = best(&live).cloned().unwrap_or(empty);
            (o.log, o.len) = (runs(&b, epoch), b.held);
            let (mut synced, mut deleted) = (0, floor);
            for i in 0..o.held.len() {
                match o.sync(i, b.node).await {
                    Ok(h) => synced += (h >= o.len) as usize,
                    Err(e) => {
                        if let Some(Refused::Deleted(f)) = e.downcast_ref::<Refused>() {
                            deleted = deleted.max(*f);
                        }
                    }
                }
            }
            if synced >= need {
                o.acked = o.len;
                o.tell();
                return Ok(o);
            }
            anyhow::ensure!(
                deleted > floor,
                "{synced} of the {need} nodes needed took the log"
            );
            floor = deleted;
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether this owner still holds the stream, as its nodes answer a read that promises
    /// nothing (`Control::Owned`, `Control::Floor`): a majority answers, none promised a newer
    /// owner, and none deleted the stream above this owner. Then no other owner appended and
    /// no delete took the log, and what this owner knows of the log is all of it. Asking
    /// writes nothing and fences no one (a reader may ask: `Need::Read`).
    pub async fn current(&self) -> Result<bool> {
        let owned = Control::Owned {
            stream: self.stream.clone(),
        };
        let floor = Control::Floor {
            stream: self.stream.clone(),
        };
        let asks = self.held.iter().map(|&(n, _)| {
            let (owned, floor) = (&owned, &floor);
            async move {
                let fence = match self.mc.control(n, owned).await {
                    Ok(ControlResp::Copy { fence, .. }) => fence,
                    _ => return None,
                };
                let deleted = self.mc.control(n, floor).await.ok()?.deleted()?;
                Some((fence, deleted))
            }
        });
        let said: Vec<(u64, u64)> = futures_lite(asks).await.into_iter().flatten().collect();
        anyhow::ensure!(
            said.len() >= self.need,
            "{} of the {} nodes needed answered",
            said.len(),
            self.need
        );
        // (deleted below `deleted`: an owner under it is deleted)
        Ok(said
            .iter()
            .all(|&(f, d)| f <= self.epoch && d <= self.epoch))
    }

    /// The sequence number the next event takes: every one below it is acknowledged.
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// An append's outcome is not known (it failed, or was dropped mid-flight): the owner
    /// appends nothing more, and its caller takes over again.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Appends `events` (time in µs, payload) at the next sequence numbers: the first of them
    /// once a majority of the stream's nodes hold the log through it. An owner superseded at a
    /// majority is refused (`Refused::Fenced`) and stores nothing a reader will read. An
    /// outcome that is not known leaves the owner to take over again (a new `Owner`).
    pub async fn append(&mut self, events: &[(u64, &[u8])]) -> Result<u64> {
        anyhow::ensure!(
            !self.poisoned,
            "an earlier append's outcome is unknown: take over again"
        );
        let seq = self.len;
        let log = LogId {
            stream: self.stream.clone(),
            writer: OWNER.into(),
            epoch: self.epoch,
        };
        let b = Batch::encode(&log, seq, events)?;
        let end = seq + events.len() as u64;
        let own = self.own(Some(b.to_vec()), 0);
        // (until the outcome is known: an append dropped mid-flight may be on some nodes, and
        // other bytes at its number would be a second log of the epoch)
        self.poisoned = true;
        let answers = futures_lite(self.held.iter().map(|&(n, _)| self.ask(n, &own))).await;
        let (mut got, mut why) = (0, vec![]);
        for (i, a) in answers.into_iter().enumerate() {
            match a {
                Ok((_, held, None)) => {
                    self.held[i].1 = held;
                    got += (held >= end) as usize;
                }
                Ok((_, _, Some(r))) => why.push(r),
                Err(_) => {}
            }
        }
        // a node behind (down for a while) takes what it lacks from one that holds it
        if got < self.need {
            let from = self.held.iter().position(|h| h.1 >= end);
            for i in 0..self.held.len() {
                if let Some(f) = from.filter(|_| self.held[i].1 < end) {
                    let f = self.held[f].0;
                    got += self.sync(i, f).await.is_ok_and(|h| h >= end) as usize;
                }
            }
        }
        if got < self.need {
            return Err(refused(why, got, self.need));
        }
        (self.len, self.poisoned) = (end, false);
        self.acked = end;
        self.tell();
        Ok(seq)
    }

    /// The log's events from sequence number `from`, at most about `max_bytes` of them, as
    /// (sequence number, payload): from a node that holds the log through its end.
    pub async fn read(&self, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let (mut out, mut bytes) = (vec![], 0u64);
        let mut seq = from;
        let node = (self.held.iter().find(|h| h.1 >= self.len)).context("no node holds the log")?;
        while seq < self.len {
            // (from the batch that holds `seq`: `from` may be inside one, and its events before
            // `from` are let go)
            let (epoch, end) = fetch_bound(&self.log, self.len, seq);
            let run = (epoch, seq, end);
            let got = fetch_log(&self.mc, node.0, &self.stream, run, max_bytes, true).await?;
            if got.is_empty() {
                bail!("node {} holds nothing at {seq}", node.0);
            }
            for b in got {
                bytes += b.bytes.len() as u64;
                for (k, e) in b.events().enumerate() {
                    let at = b.id.first_seq + k as u64;
                    if at >= from {
                        out.push((at, e.payload));
                    }
                }
                seq = b.end_seq();
            }
            if bytes >= max_bytes as u64 {
                break;
            }
        }
        Ok(out)
    }

    /// Tells every node what the owner knows acknowledged, in the background: the next
    /// request carries it too, but an owner that goes idle would otherwise leave its last
    /// append unread.
    fn tell(&self) {
        let (mc, own) = (self.mc.clone(), self.own(None, 0));
        let nodes: Vec<usize> = self.held.iter().map(|h| h.0).collect();
        tokio::spawn(async move {
            for n in nodes {
                let _ = mc.control(n, &own).await;
            }
        });
    }

    /// Tells every node what the owner knows acknowledged, as `append` does in the
    /// background, and waits for them to answer: once it returns, a reader of each node that
    /// answered reads through the owner's last append (one that did not hears it with the
    /// owner's next request).
    /// Best effort: it waits `TOLD_WAIT` at most, and a node that did not answer hears it
    /// with the owner's next request.
    pub async fn told(&self) {
        self.telling().await
    }

    /// `told`, as a future of its own that holds nothing of the owner: a caller that holds the
    /// owner behind a lock lets go of it before it waits.
    pub fn telling(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let (mc, own) = (self.mc.clone(), self.own(None, 0));
        let nodes: Vec<usize> = self.held.iter().map(|h| h.0).collect();
        async move {
            let asked = futures_lite(nodes.iter().map(|&n| mc.control(n, &own)));
            let _ = tokio::time::timeout(TOLD_WAIT, asked).await;
        }
    }

    fn own(&self, batch: Option<Vec<u8>>, gone: u64) -> Control {
        Control::Own {
            stream: self.stream.clone(),
            epoch: self.epoch,
            log: self.log.clone(),
            batch,
            gone,
            acked: self.acked,
        }
    }

    async fn ask(
        &self,
        node: usize,
        c: &Control,
    ) -> Result<(Vec<(u64, u64)>, u64, Option<Refused>)> {
        match self.mc.control(node, c).await? {
            ControlResp::Copy {
                log, held, refused, ..
            } => Ok((log, held, refused)),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// The batches of the log from `seq` that node `from` holds, up to their run's end and no
    /// further than the owner's length (`fetch_bound`).
    async fn fetch(&self, from: usize, seq: u64, max_bytes: u32) -> Result<Vec<Batch>> {
        let (epoch, end) = fetch_bound(&self.log, self.len, seq);
        fetch_log(
            &self.mc,
            from,
            &self.stream,
            (epoch, seq, end),
            max_bytes,
            false,
        )
        .await
    }

    /// Node `self.held[i]` takes the owner's log (model `Adopt`), and each batch it lacks of
    /// it, from node `from`: how far it then holds the log.
    async fn sync(&mut self, i: usize, from: usize) -> Result<u64> {
        let node = self.held[i].0;
        let (_, mut held, r) = self.ask(node, &self.own(None, 0)).await?;
        if let Some(r) = r {
            return Err(r.into());
        }
        while held < self.len {
            let got = self.fetch(from, held, 1 << 20).await?;
            // what node `from` lacks from `held` on (of the run, or up to the first batch it
            // has) went with its retention, as it holds the log past it: gone at the node
            // too (model `skip_trimmed`; else a node down while the others' retention ran is
            // never brought up)
            let first = got
                .first()
                .map_or(run_of(&self.log, held).1, |b| b.id.first_seq);
            // (each request with the end the node then holds the log to)
            let gone = first.min(self.len);
            let sends: Vec<(Control, u64)> = match first > held {
                true => vec![(self.own(None, gone), gone)],
                false => (got.iter())
                    .map(|b| (self.own(Some(b.bytes.to_vec()), 0), b.end_seq()))
                    .collect(),
            };
            for (c, end) in sends {
                // (one it holds past a gap: the append that found it behind sent it)
                if end <= held {
                    continue;
                }
                let (_, h, r) = self.ask(node, &c).await?;
                if let Some(r) = r {
                    return Err(r.into());
                }
                anyhow::ensure!(h >= end, "node {node} took nothing at {held}");
                held = h;
            }
        }
        self.held[i].1 = held;
        Ok(held)
    }
}

/// Why a fork was refused (`fork`), as a `downcast_ref` of its error says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkRefused {
    /// The stream forked from is not an owned stream (docs/OWNED-AND-FORKS.md, decision 4:
    /// "first N" is exact only on an owned stream's dense sequence numbers).
    NotOwned,
    /// `at` is past the events its readers read: how many they read.
    BeyondEnd(u64),
    /// The stream forked to is a fork of this stream, at another point (its first events are
    /// this stream's, and a later one is not this fork's).
    Conflict,
    /// The stream forked to exists and is no fork of this stream: it holds a writer's
    /// events, or an owner's that are not the stream's first.
    Exists,
}

impl std::fmt::Display for ForkRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ForkRefused::NotOwned => write!(f, "not an owned stream: only one is forked"),
            ForkRefused::BeyondEnd(len) => write!(f, "past the stream's end: it has {len} events"),
            ForkRefused::Conflict => write!(f, "the stream forked to holds other events"),
            ForkRefused::Exists => write!(f, "the stream forked to exists, and is not this fork"),
        }
    }
}

impl std::error::Error for ForkRefused {}

/// The fork event a fork of `from` at `at` writes at its sequence number `at` (decision 7):
/// its provenance, `{"type":"fork","from":..,"at":..}`.
/// ponytail: an event's payload, the bytes a client could write too: A's owner can forge a
/// provenance; a typed control event when F1-4 builds them.
pub fn fork_event(from: &str, at: u64) -> Vec<u8> {
    serde_json::json!({ "type": "fork", "from": from, "at": at })
        .to_string()
        .into_bytes()
}

/// The bytes of the batches a fork copies at most in one append (`Owner::append`'s frame
/// takes 16 MiB, in JSON numbers up to four bytes a byte).
const FORK_BATCH_BYTES: usize = 256 << 10;

/// What a fork does with the stream it forks to, as its readers read it (`fork_resume`, the
/// model's `Start(c)`, rule `check_prefix`): `a` is the first `at` events (time, payload) of
/// the stream forked from, `b` the first of the stream forked to (up to `at + 1` of them).
/// Ok(true): it holds this fork whole (a retry after the fork finished); Ok(false): it holds a
/// prefix of `a`, time and bytes alike, and the copy goes on from its length (rule
/// `resume_len`; nothing yet is a new fork); else `ForkRefused::Exists` if its first event is
/// not this fork's, and `ForkRefused::Conflict` if a later one is not.
pub fn fork_resume(
    a: &[(u64, Bytes)],
    b: &[(u64, Bytes)],
    fork: &[u8],
) -> Result<bool, ForkRefused> {
    for (k, e) in b.iter().enumerate() {
        if resume_step(k as u64, a.get(k), e, fork)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `fork_resume` at B's event `k` (`b`), against A's (`a`; None at `at`): Ok(true) at this
/// fork's event, Ok(false) at A's own.
fn resume_step(
    k: u64,
    a: Option<&(u64, Bytes)>,
    b: &(u64, Bytes),
    fork: &[u8],
) -> Result<bool, ForkRefused> {
    match a {
        Some(a) if a == b => Ok(false),
        None if b.1 == fork => Ok(true),
        _ if k == 0 => Err(ForkRefused::Exists),
        _ => Err(ForkRefused::Conflict),
    }
}

/// `fork(A, at, B)` (docs/OWNED-AND-FORKS.md, F2-0; the model is `crates/models/src/fork.rs`,
/// `Forks`): copies owned stream `from`'s first `at` events into owned stream `to`, each at its
/// sequence number, then the fork event (`fork_event`) at `at`, and returns `to`'s owner, at
/// `epoch`: its own events go on at `at + 1`. Each batch it appends is `charge`d first (its
/// bytes and events; the guard it returns is held while the batch is appended). Idempotent on
/// (`from`, `at`, `to`): a retry after a crash goes on from where the copy got to; one after
/// the fork finished returns None, and takes nothing over. A refused fork takes nothing over.
/// While it copies, readers of `to` read a prefix of the fork.
pub async fn fork<G, F: std::future::Future<Output = Result<G>>>(
    client: &crate::Client,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
    mut charge: impl FnMut(u64, u64) -> F,
) -> Result<Option<Owner>> {
    let mc = client.mesh();
    // A owned, and held as far as `at` by a node: else refused before anything is read
    let (_, copies) = ask_all(
        mc,
        from,
        &Control::Owned {
            stream: from.into(),
        },
    )
    .await?;
    let copies: Vec<_> = copies.into_iter().filter_map(|c| c.1).collect();
    if !copies.iter().any(|c| !c.0.is_empty()) {
        return Err(ForkRefused::NotOwned.into());
    }
    let held = copies.iter().map(|c| c.1).max().unwrap_or(0);
    if at > held {
        return Err(ForkRefused::BeyondEnd(held).into());
    }
    let fork = fork_event(from, at);
    // Start(c): B as its readers read it, against A, before anything is claimed (rules
    // `check_prefix`, `committed_only`, `hide_superseded`: A's readers read committed events,
    // and no superseded owner's, F1-1)
    let (mut a, mut b) = (Seqs::new(client, from), Seqs::new(client, to));
    let beyond = |k| anyhow::Error::from(ForkRefused::BeyondEnd(k));
    let mut k = 0;
    while let Some(e) = b.next().await? {
        let x = match k < at {
            true => Some(a.next().await?.ok_or_else(|| beyond(k))?),
            false => None,
        };
        if resume_step(k, x.as_ref(), &e, &fork)? {
            return Ok(None);
        }
        k += 1;
    }
    if b.plain {
        return Err(ForkRefused::Exists.into());
    }
    // what B's best copy holds past what its readers read (an owner's appends no reader was
    // told of yet: another owner's, or an attempt's that died): compared as well, before
    // anything is claimed
    // ponytail: a superseded owner's entry on that copy is compared too, and refuses a fork
    // its readers would take; the copies of a majority if that ever refuses one
    let (_, copies) = ask_all(mc, to, &Control::Owned { stream: to.into() }).await?;
    let copies: Vec<Copy> = (copies.into_iter())
        .filter_map(|(node, c)| c.map(|(log, held, _)| Copy { node, log, held }))
        .collect();
    if let Some(c) = best(&copies).cloned() {
        while k < c.held {
            let (run, end) = run_of(&c.log, k);
            let got = fetch_log(mc, c.node, to, (run, k, end.min(c.held)), 1 << 20, false).await?;
            anyhow::ensure!(
                !got.is_empty(),
                "node {} holds nothing of {to} at {k}",
                c.node
            );
            for e in got.iter().flat_map(|b| b.events()) {
                let x = match k < at {
                    true => Some(a.next().await?.ok_or_else(|| beyond(k))?),
                    false => None,
                };
                if resume_step(k, x.as_ref(), &(e.event_time_us, e.payload), &fork)? {
                    return Ok(None);
                }
                k += 1;
            }
        }
    }
    let mut o = Owner::takeover(mc.clone(), to, epoch).await?;
    // B's owner holds what was compared, no more and no less: an append past the look (a
    // writer's, raced) is no fork's, and the next ask compares it
    anyhow::ensure!(o.len() == k, "{to} changed as it was compared: ask again");
    // Copy(c): A's events from B's length (rule `resume_len`), a batch an append, each
    // charged; fenced by a newer claim of B (rule `fence`)
    while k < at {
        let (mut batch, mut bytes) = (vec![], 0);
        while k + (batch.len() as u64) < at {
            let Some(e) = a.peek().await? else { break };
            if !batch.is_empty() && bytes + e.1.len() > FORK_BATCH_BYTES {
                break;
            }
            bytes += e.1.len();
            batch.push(a.next().await?.expect("peeked"));
        }
        if batch.is_empty() {
            return Err(beyond(k));
        }
        let _room = charge(bytes as u64, batch.len() as u64).await?;
        let events: Vec<(u64, &[u8])> = batch.iter().map(|e| (e.0, &e.1[..])).collect();
        o.append(&events).await?;
        k += batch.len() as u64;
    }
    // Finish(c): the fork event at `at` (rule `stop_at`)
    let _room = charge(fork.len() as u64, 1).await?;
    o.append(&[(crate::clock::epoch_nanos() / 1000, &fork)])
        .await?;
    Ok(Some(o))
}

/// Bytes of an owned stream's events a reader holds ahead of the next sequence number (one
/// owner log read before the one before it) before it gives up.
/// ponytail: 64 MiB; read the logs in the order of the runs if a fork ever needs more.
const AHEAD_BYTES: usize = 64 << 20;

/// An owned stream's events (time, payload) by sequence number from 0, as its readers read
/// them: a read at a time, never the stream. `plain`: it holds a writer's events too.
struct Seqs {
    c: crate::Consumer,
    next: u64,
    ahead: std::collections::BTreeMap<u64, (u64, Bytes)>,
    ahead_bytes: usize,
    done: bool,
    plain: bool,
}

impl Seqs {
    fn new(client: &crate::Client, stream: &str) -> Seqs {
        Seqs {
            c: client.consumer_at(stream, crate::Cursor::new()),
            next: 0,
            ahead: Default::default(),
            ahead_bytes: 0,
            done: false,
            plain: false,
        }
    }

    /// The next event, None once the readers read no further.
    async fn peek(&mut self) -> Result<Option<&(u64, Bytes)>> {
        while !self.done && !self.ahead.contains_key(&self.next) {
            let events = self.c.poll(1 << 20).await?;
            self.done = events.is_empty();
            for e in events {
                if e.writer != OWNER {
                    self.plain = true;
                } else if e.seq >= self.next {
                    self.ahead_bytes += e.payload.len();
                    self.ahead.insert(e.seq, (e.event_time_us, e.payload));
                }
            }
            anyhow::ensure!(
                self.ahead_bytes <= AHEAD_BYTES,
                "read {} bytes ahead of {}",
                self.ahead_bytes,
                self.next
            );
        }
        Ok(self.ahead.get(&self.next))
    }

    async fn next(&mut self) -> Result<Option<(u64, Bytes)>> {
        self.peek().await?;
        let e = self.ahead.remove(&self.next);
        if let Some(e) = &e {
            self.next += 1;
            self.ahead_bytes -= e.1.len();
        }
        Ok(e)
    }
}

/// The batches of owner log `epoch` of `stream` that node `from` holds from `seq`, below
/// `end` (`Control::FetchLog`: what a node holds, read or not).
async fn fetch_log(
    mc: &MeshClient,
    from: usize,
    stream: &str,
    (epoch, seq, end): (u64, u64, u64),
    max_bytes: u32,
    holding: bool,
) -> Result<Vec<Batch>> {
    let c = Control::FetchLog {
        log: LogId {
            stream: stream.into(),
            writer: OWNER.into(),
            epoch,
        },
        from_seq: seq,
        max_bytes,
    };
    let f = mc
        .call(from, Kind::Control, Bytes::from(serde_json::to_vec(&c)?))
        .await?;
    // (the node's words, read only if it refused)
    let said = || String::from_utf8_lossy(&f.body).into_owned();
    anyhow::ensure!(f.kind == Kind::Batches, "{}", said());
    let (mut out, mut b) = (vec![], f.body.clone());
    while b.len() >= 4 {
        let n = u32::from_le_bytes(b[..4].try_into().expect("4 bytes")) as usize;
        let x = Batch::parse(b.slice(4..4 + n))?;
        b = b.slice(4 + n..);
        // (the node answers from the batch that holds `seq`: kept if `holding`, else from the
        // first batch that starts at `seq` or past it)
        let from = match holding {
            true => x.end_seq() > seq,
            false => x.id.first_seq >= seq,
        };
        if from && x.end_seq() <= end {
            out.push(x);
        }
    }
    Ok(out)
}

/// The stream's nodes the client reaches, each asked `c` at once: how many nodes the stream
/// has, and each one's copy as it answered (None: not one of the stream's, or no answer).
async fn ask_all(
    mc: &MeshClient,
    stream: &str,
    c: &Control,
) -> Result<(
    usize,
    Vec<(usize, Option<(Vec<(u64, u64)>, u64, Option<Refused>)>)>,
)> {
    let ask_nodes = Control::Nodes {
        stream: stream.into(),
    };
    let mut nodes = None;
    for n in 0..mc.node_count() {
        if let Ok(ControlResp::Nodes { nodes: v }) = mc.control(n, &ask_nodes).await {
            nodes = Some(v.len());
            break;
        }
    }
    let nodes = nodes.context("no node said which nodes the stream has")?;
    let asks = (0..mc.node_count()).map(|n| async move {
        match mc.control(n, c).await {
            Ok(ControlResp::Copy {
                log, held, refused, ..
            }) => Ok((n, Some((log, held, refused)))),
            // the request itself refused (a door's, a token's: the gateway serves no owner),
            // said as it is, not as a node that did not answer
            Err(e) if format!("{e:#}").contains("forbidden") => Err(e),
            _ => Ok((n, None)),
        }
    });
    let answers = futures_lite(asks)
        .await
        .into_iter()
        .collect::<Result<_>>()?;
    Ok((nodes, answers))
}

/// Every future at once, their outputs in order. ponytail: the SDK has no futures crate; a
/// join of tasks would need `'static` futures.
async fn futures_lite<F: std::future::Future>(fs: impl Iterator<Item = F>) -> Vec<F::Output> {
    let mut fs: Vec<_> = fs.map(Box::pin).collect();
    let mut out: Vec<Option<F::Output>> = fs.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut done = true;
        for (f, o) in fs.iter_mut().zip(out.iter_mut()) {
            if o.is_none() {
                match f.as_mut().poll(cx) {
                    std::task::Poll::Ready(v) => *o = Some(v),
                    std::task::Poll::Pending => done = false,
                }
            }
        }
        if done {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    out.into_iter()
        .map(|o| o.expect("polled to the end"))
        .collect()
}

#[cfg(test)]
mod props {
    use super::*;

    fn copy(node: usize, log: &[(u64, u64)], held: u64) -> Copy {
        Copy {
            node,
            log: log.to_vec(),
            held,
        }
    }

    /// Why: figure 8 (the model's `MC_owned_last_entry_rank`): a copy that took a newer
    /// owner's log outranks one whose last entry is of a middle owner, whatever their
    /// lengths; between copies of one owner's log, the longer wins.
    #[test]
    fn the_best_copy_is_of_the_newest_owner_then_the_longest() {
        let a = copy(0, &[(1, 0), (3, 1)], 1);
        let b = copy(1, &[(2, 0)], 2);
        assert_eq!(best(&[a.clone(), b.clone()]).unwrap().node, 0);
        let c = copy(2, &[(1, 0), (3, 1)], 3);
        assert_eq!(best(&[a, b, c]).unwrap().node, 2);
    }

    /// Why: what the owner fetches of its log, to read it or to catch a node up, ends where
    /// the log is acknowledged (`len`): its own run has no end, and a batch past `len` is one
    /// an append that failed left on a node, which `read` returned as the log's (the Go
    /// owner's review). Older runs end where the next starts.
    #[test]
    fn a_fetch_ends_where_the_log_is_acknowledged() {
        let log = [(1, 0), (2, 4), (5, 6)];
        assert_eq!(fetch_bound(&log, 9, 7), (5, 9));
        assert_eq!(fetch_bound(&log, 9, 4), (2, 6));
        assert_eq!(fetch_bound(&log, 5, 4), (2, 5));
    }

    /// Why: the owner's log is the copy's as far as the copy holds it, then its own: a run
    /// past where the copy holds is a loser's, and would put its entries on the log.
    #[test]
    fn the_log_taken_is_cut_where_the_copy_holds_it() {
        assert_eq!(
            runs(&copy(0, &[(1, 0), (2, 4)], 3), 5),
            vec![(1, 0), (5, 3)]
        );
        assert_eq!(
            runs(&copy(0, &[(1, 0), (2, 4)], 6), 5),
            vec![(1, 0), (2, 4), (5, 6)]
        );
        assert_eq!(runs(&copy(0, &[], 0), 5), vec![(5, 0)]);
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 4), (2, 6));
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 9), (5, u64::MAX));
    }

    proptest::proptest! {
        /// Why: a retry of a fork (the model's `Start`, rule `check_prefix`) goes on only over
        /// a prefix of the events it copies, returns only on its own fork whole, and refuses
        /// anything else: a claimant's event, another fork's event, an event out of place.
        #[test]
        fn a_fork_resumes_only_over_its_own_prefix(
            a in proptest::collection::vec(0u8..3, 0..6),
            k in 0usize..8,
            other in proptest::option::of((0usize..8, 3u8..5, proptest::bool::ANY)),
            done in proptest::bool::ANY,
        ) {
            let a: Vec<(u64, Bytes)> = (a.iter().enumerate())
                .map(|(i, x)| (i as u64, Bytes::from(vec![*x])))
                .collect();
            let fork = fork_event("acme/a", a.len() as u64);
            let k = k.min(a.len());
            let mut b = a[..k].to_vec();
            let whole = done && k == a.len();
            if whole {
                b.push((7, Bytes::from(fork.clone())));
            }
            let mut want = Ok(whole);
            if let Some((i, x, time)) = other {
                // an event that is not this fork's, at `i` (in place or past the end): other
                // bytes, or A's bytes at another time
                let i = i.min(b.len());
                let e = match (time, a.get(i)) {
                    (true, Some(e)) => (e.0 + 1, e.1.clone()),
                    _ => (0, Bytes::from(vec![x])),
                };
                if i == b.len() {
                    b.push(e);
                } else {
                    b[i] = e;
                }
                if i <= a.len() {
                    want = Err(if i == 0 { ForkRefused::Exists } else { ForkRefused::Conflict });
                }
            }
            proptest::prop_assert_eq!(fork_resume(&a, &b, &fork), want);
        }
    }

    /// Why: the fork event names what was forked, at what: a fork of another stream or at
    /// another point is another fork's.
    #[test]
    fn a_fork_event_names_its_stream_and_point() {
        let e: serde_json::Value = serde_json::from_slice(&fork_event("acme/a", 3)).unwrap();
        assert_eq!(
            e,
            serde_json::json!({"type": "fork", "from": "acme/a", "at": 3})
        );
        assert_ne!(fork_event("acme/a", 3), fork_event("acme/a", 2));
        assert_ne!(fork_event("acme/a", 3), fork_event("acme/b", 3));
        // and a refusal says which (the door passes the words on)
        assert!(
            ForkRefused::NotOwned
                .to_string()
                .contains("not an owned stream")
        );
        assert!(ForkRefused::BeyondEnd(5).to_string().contains("5 events"));
        assert!(ForkRefused::Conflict.to_string().contains("other events"));
    }

    /// A node over TCP that answers `Nodes` with one member and anything else as `answer`
    /// says (None: it never answers): its address.
    async fn fake(answer: fn(&Control, u64) -> Option<crate::proto::Frame>) -> String {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                3u32.to_le_bytes().to_vec().into(),
                            ),
                            _ => match serde_json::from_slice::<Control>(&f.body).unwrap() {
                                c @ Control::Own { .. } => match answer(&c, f.req_id) {
                                    Some(out) => out,
                                    None => continue,
                                },
                                Control::Nodes { .. } => {
                                    let here = Member {
                                        id: 0,
                                        domain: String::new(),
                                        addr: String::new(),
                                    };
                                    let r = ControlResp::Nodes { nodes: vec![here] };
                                    let body = serde_json::to_vec(&r).unwrap();
                                    Frame::new(Kind::ControlResp, f.req_id, body.into())
                                }
                                c => match answer(&c, f.req_id) {
                                    Some(out) => out,
                                    None => continue,
                                },
                            },
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    fn error(id: u64, why: &'static str) -> crate::proto::Frame {
        crate::proto::Frame::new(Kind::Error, id, Bytes::from_static(why.as_bytes()))
    }

    /// Why: a door that refuses an owner (the gateway: through it an owner would count one
    /// node's promise as a majority's) must reach the agent as that refusal, not as nodes that
    /// did not answer, which it would wait out and take over again.
    #[tokio::test]
    async fn a_refused_takeover_is_said_as_the_refusal() {
        let door = fake(|_, id| Some(error(id, "forbidden: an owned stream"))).await;
        let client = crate::Client::connect(&[door], "tok").unwrap();
        let e = client.own("acme/s").await.err().expect("refused");
        assert!(
            format!("{e:#}").contains("forbidden: an owned stream"),
            "{e:#}"
        );
    }

    /// Why: only a refusal of the request ends a takeover at once: a node that fails to
    /// answer otherwise is passed over, and a copy's answer is counted (here a newer owner's
    /// fence, which the agent is told as `Refused::Fenced`).
    #[tokio::test]
    async fn a_node_that_fails_is_passed_over_and_a_copy_s_answer_counted() {
        let down = fake(|_, id| Some(error(id, "node shutting down"))).await;
        let fenced = fake(|_, id| {
            let r = ControlResp::Copy {
                fence: 9,
                log: vec![],
                held: 0,
                refused: Some(Refused::Fenced(9)),
            };
            let body = serde_json::to_vec(&r).unwrap();
            Some(crate::proto::Frame::new(Kind::ControlResp, id, body.into()))
        })
        .await;
        let client = crate::Client::connect(&[down, fenced], "tok").unwrap();
        let e = client.own("acme/s").await.err().expect("fenced");
        let r = e.downcast_ref::<Refused>().copied();
        assert!(matches!(r, Some(Refused::Fenced(9))), "{e:#}");
    }

    /// Why: `told` is best effort: a node that does not answer (frozen) holds the owner's
    /// caller up `TOLD_WAIT` at most, not a request's whole deadline, since a door holds the
    /// owner, and every write of the stream behind it, while it waits.
    #[tokio::test]
    async fn told_waits_for_a_frozen_node_no_longer_than_its_bound() {
        static FROZEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        let node = fake(|_, id| {
            if FROZEN.load(std::sync::atomic::Ordering::Relaxed) {
                return None;
            }
            let r = ControlResp::Copy {
                fence: 0,
                log: vec![],
                held: 0,
                refused: None,
            };
            let body = serde_json::to_vec(&r).unwrap();
            Some(crate::proto::Frame::new(Kind::ControlResp, id, body.into()))
        })
        .await;
        let client = crate::Client::connect(&[node], "tok").unwrap();
        let owner = client.own("acme/s").await.unwrap();
        FROZEN.store(true, std::sync::atomic::Ordering::Relaxed);
        let at = crate::clock::now();
        // (a node's own deadline, `rpc_timeout`, is 1.5 s: twice `TOLD_WAIT` is short of it)
        let told = tokio::time::timeout(TOLD_WAIT * 2, owner.told()).await;
        assert!(told.is_ok(), "told waited past {:?}", TOLD_WAIT * 2);
        assert!(
            crate::clock::now() - at >= TOLD_WAIT,
            "told did not wait for the node"
        );
    }
}
