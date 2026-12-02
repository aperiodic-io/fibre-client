//! Precog's Rust SDK.
//!
//! - [`Producer`]: batches events of one writer log, each with a dedup key (live-ingestion's
//!   `redpanda-dedup-key`), and appends them durably on 2 nodes. A stream's producers all prefer
//!   the same node, so two producer replicas' copies of an event meet one dedup index. A failed
//!   append is retried with the same bytes on the next node, which is idempotent.
//! - [`Consumer`]: reads a stream from a cursor that is valid on every node, failing over between
//!   nodes; starts at a committed position, the beginning, the end or a time; commits.
//! - [`Client::latest`]: a compacted stream's newest value of every key.
//! - Events larger than a batch: a producer and a consumer that are both `set_chunked` carry an
//!   event of any size up to [`MAX_EVENT_BYTES`] as several events of the stream, each with a
//!   one-byte tag; the broker stores them as any others.
//! - Re-sent context stored once: a producer and a consumer that are both `set_extents` store an
//!   event as what it adds to what its writer log already holds ([`extents`]).
//! - Agents ([`agent`]): mailboxes, request/reply, sessions and checkpoints, as conventions
//!   over the above.
//! - Owned streams ([`owned`], Enterprise; `Client::own`): one owner numbers a stream's events
//!   densely, and an owner that takes over stops the one it supersedes at its next batch.
#![forbid(unsafe_code)]

pub mod agent;
mod clock;
pub mod owned;
#[cfg(feature = "testkit")]
pub mod testkit;

pub use precog_wire::chunks;
pub use precog_wire::client as mesh;
pub use precog_wire::control;
pub use precog_wire::cursor;
pub use precog_wire::extents;
pub use precog_wire::placement;
pub use precog_wire::proto;
pub use precog_wire::rpc;
pub use precog_wire::transport;

pub use proto::LogId;
pub use transport::Addr;

use crate::chunks::{ABORT, Assembly, WHOLE, chunks, tagged};
pub use crate::chunks::{CHUNK_BYTES, MAX_EVENT_BYTES};

use crate::cursor::{FOLDED, cursor_from_wire, cursor_to_wire, position};
use crate::mesh::MeshClient;
use crate::proto::{Batch, Control, ControlResp, Kind};
use anyhow::{Context, Result, bail};
use bytes::{Buf, Bytes};
use std::collections::BTreeMap;
use std::sync::Arc;

pub use crate::clock::epoch_nanos;
pub use crate::cursor::{Cursor, now_ms};
pub use crate::proto::Event;

/// Batches a producer keeps waiting for their acks (the protocol POCs: pipelining 1.8x).
pub const MAX_IN_FLIGHT: usize = 8;

/// A dedup id as it travels: its 8-byte xxh3 (an empty id stays empty: never deduplicated).
pub fn dedup_key(id: &[u8]) -> Vec<u8> {
    if id.is_empty() {
        vec![]
    } else {
        xxhash_rust::xxh3::xxh3_64(id).to_le_bytes().to_vec()
    }
}

/// Events per batch before `send` asks for a flush (`Producer::is_full`).
pub const MAX_BATCH_EVENTS: usize = 4096;
/// Bytes per batch before `send` asks for a flush.
pub const MAX_BATCH_BYTES: usize = 1 << 20;
const _: () = assert!(
    2 * CHUNK_BYTES == MAX_BATCH_BYTES,
    "two chunks fill a batch"
);

/// A consumer asks again where its stream is this long after it last did: a list of nodes
/// that changed meanwhile moved the stream, and its old nodes pass requests on by then.
const NODES_AGE: std::time::Duration = std::time::Duration::from_secs(10);

/// Where a producer sends: the stream's first node as the cluster has it (index, id), so an
/// append is taken there and not passed on, and a stream's producers still meet one dedup
/// index. Nodes that do not say (an older version, where every node holds every stream):
/// the node a hash of the name gives, of no known id.
fn home(its: Result<Vec<(usize, u32)>>, hashed: usize) -> (usize, u32) {
    (its.ok().and_then(|its| its.first().copied())).unwrap_or((hashed, u32::MAX))
}

/// The nodes an append is hedged among (`MeshClient::append_to`): the stream's, in their
/// order, or every node from `hashed` on if the cluster does not say. A twin at a node that
/// does not hold the stream is passed on to the slow ones it was sent for.
fn tries(its: &[(usize, u32)], hashed: usize, n: usize) -> Arc<[usize]> {
    match its.is_empty() {
        true => (0..n).map(|i| (hashed + i) % n).collect(),
        false => its.iter().map(|m| m.0).collect(),
    }
}

/// An append sent to `home` was taken by another node: `home` is down, or no longer one of
/// the stream's nodes (the ack names the nodes that hold the batch, and the node that took
/// it is always one). The producer asks again where the stream is.
fn moved(home: (usize, u32), answered: usize, holders: u32) -> bool {
    // (a node of no known id is in no ack's list: only who answered tells)
    let left = 1u32
        .checked_shl(home.1)
        .is_some_and(|bit| holders & bit == 0);
    answered != home.0 || left
}

/// The nodes a consumer reads from, the one it last read from first: the stream's nodes,
/// or all `n` the client has if the cluster's nodes do not say which they are.
fn readers(its: Result<Vec<(usize, u32)>>, n: usize, last: usize) -> Vec<usize> {
    let its = its.map(|its| its.into_iter().map(|n| n.0).collect());
    let mut its: Vec<usize> = its.unwrap_or_else(|_| (0..n).collect());
    let at = its.iter().position(|&i| i == last).unwrap_or(0);
    its.rotate_left(at);
    its
}

#[derive(Clone)]
pub struct Client {
    mc: Arc<MeshClient>,
}

/// Where a new consumer starts.
#[derive(Clone, Debug)]
pub enum Start {
    Beginning,
    End,
    /// The first batch logged at or after this time (ms since the epoch).
    Time(u64),
    /// The group's committed position, or `or` if it has none.
    Committed {
        or: Box<Start>,
    },
}

/// Trusts the CA certificates in a PEM file for every `tls://` node this process connects to:
/// call it before `Client::connect` to a cluster that serves TLS.
pub use crate::transport::trust as trust_ca;

impl Client {
    /// `nodes`: `tcp://host:port` of every node, or `tls://host:port` (see `trust_ca`).
    pub fn connect(nodes: &[impl AsRef<str>], token: &str) -> Result<Client> {
        let addrs = nodes
            .iter()
            .map(|a| a.as_ref().parse())
            .collect::<Result<Vec<_>>>()?;
        Ok(Client {
            mc: MeshClient::new(addrs, token.into())?,
        })
    }

    /// `connect`, with this long for a node to answer a request, where `connect` gives it
    /// 1.5 s: a node asked for one event of a large arena (`event`) reads the arena first. A
    /// request is given its bytes at 4 MB/s on top (a large append's batches: 4 s more for
    /// 16 MiB), and `Duration::MAX` waits for good.
    pub fn connect_with_timeout(
        nodes: &[impl AsRef<str>],
        token: &str,
        rpc_timeout: std::time::Duration,
    ) -> Result<Client> {
        let mut client = Self::connect(nodes, token)?;
        let mc = Arc::get_mut(&mut client.mc).context("a client just made is shared")?;
        mc.rpc_timeout = rpc_timeout;
        Ok(client)
    }

    /// How long an append is tried on the nodes in turn before it fails with its outcome
    /// unknown, where `connect` gives it 30 s (a gateway answers its own client sooner).
    pub fn set_append_deadline(&mut self, deadline: std::time::Duration) -> Result<()> {
        let mc = Arc::get_mut(&mut self.mc).context("a client in use is shared")?;
        mc.append_deadline = deadline;
        Ok(())
    }

    /// How many frames of appends (`AppendMany`) a node may have unanswered, where `connect`
    /// gives 8: the appends waiting for it meanwhile go together in the next. 0 sends each
    /// alone, as a node of a version before it is sent them.
    pub fn set_append_window(&mut self, window: usize) -> Result<()> {
        let mc = Arc::get_mut(&mut self.mc).context("a client in use is shared")?;
        mc.append_window = window;
        Ok(())
    }

    /// The node a stream's clients try first.
    fn preferred(&self, stream: &str) -> usize {
        (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % self.mc.node_count() as u64) as usize
    }

    /// A control request to the first node that answers, from `start` round-robin.
    async fn control(&self, start: usize, c: &Control) -> Result<(usize, ControlResp)> {
        let n = self.mc.node_count();
        let mut last = None;
        for i in 0..n {
            let node = (start + i) % n;
            match self.mc.control(node, c).await {
                Ok(r) => return Ok((node, r)),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap()).context("no node answered")
    }

    /// The cluster as this client reaches it, for a request the SDK has no call for (a
    /// gateway asks the nodes what a tenant's key opens).
    pub fn mesh(&self) -> &Arc<MeshClient> {
        &self.mc
    }

    /// The standby of an A/B pair of collectors writing `stream`, as writer log `writer`
    /// (`Standby`).
    pub fn standby(&self, stream: &str, writer: &str) -> Standby {
        Standby {
            client: self.clone(),
            log: LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch: crate::clock::epoch_nanos(),
            },
            next_seq: 0,
            held: Default::default(),
            fills: vec![],
        }
    }

    /// A writer log of `stream` named `writer`, with a new epoch (time-based) per producer.
    /// A writer name is one producer at a time: once a node stores a batch of the newer, it
    /// takes none of an older producer's (spec/cursor/CursorBound.tla, Fence).
    pub fn producer(&self, stream: &str, writer: &str) -> Producer {
        let epoch = crate::clock::epoch_nanos();
        self.producer_at(stream, writer, epoch, 0)
    }

    /// A producer of the writer log `(writer, epoch)` of `stream` whose next event takes
    /// sequence `next_seq`: for a caller that keeps the log's identity itself (the HTTP door
    /// sends a client's event under the client's key). Its batches are those of any producer
    /// sent the same events: a retry of them is a duplicate.
    pub fn producer_at(&self, stream: &str, writer: &str, epoch: u64, next_seq: u64) -> Producer {
        Producer {
            client: self.clone(),
            log: LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch,
            },
            next_seq,
            events: vec![],
            bytes: 0,
            copies: self.mc.node_count().min(2) as u8,
            home: None,
            tries: Arc::new([]),
            moved: Default::default(),
            in_flight: tokio::task::JoinSet::new(),
            unsent: vec![],
            flying: Default::default(),
            dedups: false,
            compress: true,
            chunked: false,
            extents: None,
            refused: None,
            failed: None,
            open: false,
        }
    }

    pub async fn consumer(&self, stream: &str, group: &str, start: Start) -> Result<Consumer> {
        let cursor = self.resolve(stream, group, start).await?;
        let mut c = self.consumer_at(stream, cursor);
        c.group = Some(group.into());
        Ok(c)
    }

    /// A consumer from a cursor the caller kept (brrrrr keeps it in its own checkpoints).
    pub fn consumer_at(&self, stream: &str, cursor: Cursor) -> Consumer {
        Consumer {
            client: self.clone(),
            stream: stream.into(),
            group: None,
            resume: cursor.clone(),
            cursor,
            fold_at: FOLD_AT,
            fold_after: crate::clock::now(),
            node: self.preferred(stream),
            nodes: None,
            chunked: None,
            deltas: false,
            extents: None,
            refused: None,
        }
    }

    async fn resolve(&self, stream: &str, group: &str, start: Start) -> Result<Cursor> {
        let at = |time_ms| Control::CursorAt {
            stream: stream.into(),
            time_ms,
        };
        let c = match start {
            Start::Beginning => return Ok(Cursor::new()),
            Start::End => return self.end(stream).await,
            Start::Time(t) => at(t),
            Start::Committed { or } => {
                let q = Control::Position {
                    group: group.into(),
                    stream: stream.into(),
                };
                match self.control(self.preferred(stream), &q).await?.1 {
                    ControlResp::Cursor { cursor: Some(w) } => {
                        return Ok(cursor_from_wire(w, stream));
                    }
                    _ => return Box::pin(self.resolve(stream, group, *or)).await,
                }
            }
        };
        match self.control(self.preferred(stream), &c).await?.1 {
            ControlResp::Cursor { cursor: Some(w) } => Ok(cursor_from_wire(w, stream)),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// Stores `cursor` as `group`'s position on `stream`: a reader that reads ahead of what it
    /// has made durable (the archiver, until its upload is acknowledged) commits the cursor it
    /// kept for the durable part instead of its consumer's.
    pub async fn commit(&self, group: &str, stream: &str, cursor: &Cursor) -> Result<()> {
        let c = Control::Commit {
            group: group.into(),
            stream: stream.into(),
            cursor: cursor_to_wire(cursor, stream),
        };
        match self.control(self.preferred(stream), &c).await?.1 {
            ControlResp::Committed => Ok(()),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// Where `stream` ends: every acknowledged event is before this cursor. An acked batch is on
    /// `copies` (2) nodes, so one node's end can be short (a node just restarted, or repairing);
    /// the ends of any nodes - copies + 1 nodes, merged per writer log, include one of its copies
    /// (2 of 3 nodes, 3 of 4). A node that lost its disk can make the end short until repair:
    /// a reader starting there then reads a few acked events again (spec/mesh, EndCoversAcked).
    pub async fn end(&self, stream: &str) -> Result<Cursor> {
        // the stream's nodes are asked themselves: a node that does not hold the stream passes
        // the question on, and two such answers can be one node's end (spec/mesh/End.tla).
        // Nodes of a version that does not say where a stream is: an error, not a guess
        let its = self.mc.nodes_of(stream, self.preferred(stream)).await?;
        let its: Vec<usize> = its.into_iter().map(|n| n.0).collect();
        let n = its.len();
        let need = n - n.min(2) + 1; // the producers' copies: n.min(2)
        let q = Control::CursorAt {
            stream: stream.into(),
            time_ms: u64::MAX,
        };
        let (mut end, mut answered, mut last) = (Cursor::new(), 0, None);
        for node in its {
            match self.mc.control(node, &q).await {
                Ok(ControlResp::Cursor { cursor: Some(w) }) => {
                    for (log, seq) in cursor_from_wire(w, stream) {
                        let e = end.entry(log).or_insert(0);
                        *e = (*e).max(seq);
                    }
                    answered += 1;
                    if answered == need {
                        return Ok(end);
                    }
                }
                Ok(r) => last = Some(anyhow::anyhow!("unexpected {r:?}")),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("no nodes")))
            .with_context(|| format!("the end of {stream} needs {need} nodes, {answered} answered"))
    }

    /// What a fold of a cursor of `stream` goes by (`Control::Ends`): the answer of each of the
    /// stream's nodes. An error if one does not answer, or is of a version before it.
    async fn ends(&self, stream: &str) -> Result<Vec<Ends>> {
        let its = self.mc.nodes_of(stream, self.preferred(stream)).await?;
        let q = Control::Ends {
            stream: stream.into(),
        };
        let mut out = vec![];
        for (node, _) in its {
            let r = self.mc.control(node, &q).await?;
            let (ends, newest) = r
                .ends()
                .context("a node's answer to ends is of another kind")?;
            let log = |writer, epoch| LogId {
                stream: stream.into(),
                writer,
                epoch,
            };
            let ends = (ends.into_iter()).map(|(w, e, t, end)| (log(w, e), (t, end)));
            out.push((ends.collect(), newest.into_iter().collect()));
        }
        Ok(out)
    }

    /// The rounds of `ends` a `forget` of `cursor` goes by: `first`, then more, one after the
    /// other, while they still say something of it is gone, up to one more than nodes. None if
    /// a node does not answer one: then nothing is forgotten.
    async fn rounds(
        &self,
        stream: &str,
        cursor: &Cursor,
        first: &[Ends],
    ) -> Option<Vec<Vec<Ends>>> {
        let mut out = vec![first.to_vec()];
        let mut left = gone(cursor, first);
        while !left.is_empty() && out.len() <= first.len() {
            let r = self.ends(stream).await.ok()?;
            let g = gone(cursor, &r);
            left.retain(|l| g.contains(l));
            out.push(r);
        }
        Some(out)
    }

    /// Deletes the stream: every writer log of it there is, on every node, for good. Returns
    /// the epoch it is deleted below (0: there was nothing of it to delete). A producer created
    /// after this (its epoch is the clock, above any before it) writes a new stream of the
    /// name; one created before is refused.
    ///
    /// Sent to one node at most: a delete applied again would also delete a writer that
    /// started in between (precog#206). When the node it was sent to does not answer, the
    /// stream's floor is asked of another: risen since before the delete was sent, the delete
    /// took effect (or another one did) and that is the answer. Otherwise the outcome is
    /// unknown: the node may still apply it, and `deleted_below` tells when it has.
    pub async fn delete(&self, stream: &str) -> Result<u64> {
        let c = Control::Delete {
            stream: stream.into(),
        };
        self.delete_with(stream, c).await
    }

    /// `delete` by the stream's owner of `epoch` (`Control::DeleteOwned`): refused, deleting
    /// nothing, if a node of the stream promised a newer owner (the error says `fenced`).
    pub async fn delete_owned(&self, stream: &str, epoch: u64) -> Result<u64> {
        let c = Control::DeleteOwned {
            stream: stream.into(),
            epoch,
        };
        self.delete_with(stream, c).await
    }

    /// `delete`'s request `c`, sent to one node and no more.
    async fn delete_with(&self, stream: &str, c: Control) -> Result<u64> {
        let node = self.preferred(stream);
        // (asked of the next node: the delete's own may be the one that fails it)
        let before = self.floor_at(node + 1, stream).await.ok();
        let body = Bytes::from(serde_json::to_vec(&c)?);
        let f = match self.mc.once(node, Kind::Control, body).await {
            Ok((_, f)) => f,
            Err(e) => {
                if let Some(before) = before
                    && let Ok(now) = self.floor_at(node + 1, stream).await
                    && now > before
                {
                    return Ok(now);
                }
                return Err(e.context(format!(
                    "the stream was deleted below {before:?} before: once deleted_below is above that, the delete took effect"
                )));
            }
        };
        let f = crate::rpc::RpcClient::answer(f)?;
        anyhow::ensure!(f.kind == Kind::ControlResp, "unexpected {:?}", f.kind);
        let r: ControlResp = serde_json::from_slice(&f.body)?;
        r.deleted().with_context(|| format!("unexpected {r:?}"))
    }

    /// The epoch `stream` is deleted below, as its nodes have it (0: never deleted): above
    /// what it was before a delete whose outcome was unknown, that delete took effect.
    pub async fn deleted_below(&self, stream: &str) -> Result<u64> {
        self.floor_at(self.preferred(stream), stream).await
    }

    /// `deleted_below`, asked of node `start` first.
    async fn floor_at(&self, start: usize, stream: &str) -> Result<u64> {
        let c = Control::Floor {
            stream: stream.into(),
        };
        let (_, r) = self.control(start, &c).await?;
        r.deleted().with_context(|| format!("unexpected {r:?}"))
    }

    /// Takes the stream over as its owner (Enterprise; `owned`), at the clock's epoch in
    /// nanoseconds: above every owner before it, as a producer's epoch is.
    pub async fn own(&self, stream: &str) -> Result<owned::Owner> {
        let epoch = crate::clock::epoch_nanos();
        owned::Owner::takeover(self.mesh().clone(), stream, epoch).await
    }

    /// Forks owned stream `from` at `at` to a new owned stream `to` (`owned::fork`), taking
    /// `to` over at the clock's epoch if it copies: its owner, whose events go on at `at + 1`.
    /// None: `to` already is this fork whole (a retry after it finished), and its owner, if
    /// any, keeps it; take it over (`own`) to write.
    pub async fn fork(&self, from: &str, at: u64, to: &str) -> Result<Option<owned::Owner>> {
        let epoch = crate::clock::epoch_nanos();
        owned::fork(self, from, at, to, epoch, |_, _| async { Ok(()) }).await
    }

    /// The names of the streams with `prefix` that hold something, in order. Not a snapshot:
    /// a stream created or deleted meanwhile may or may not be named.
    pub async fn streams(&self, prefix: &str) -> Result<Vec<String>> {
        self.mc.streams(prefix, 0).await
    }

    /// What the streams with `prefix` hold on each node (`MeshClient::stored`): the usage
    /// meter's sample.
    pub async fn stored(&self, prefix: &str) -> Vec<Option<(u64, u64)>> {
        self.mc.stored(prefix).await
    }

    /// One page of `streams`: at most `limit` names after `after`, and whether there are
    /// more (ask again with the last name as `after`).
    pub async fn streams_page(
        &self,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<String>, bool)> {
        let q = Control::Streams {
            prefix: prefix.into(),
            after: after.into(),
            limit,
            local: false,
        };
        match self.control(0, &q).await?.1 {
            ControlResp::Streams { names, more } => Ok((names, more)),
            r => bail!("unexpected {r:?}"),
        }
    }

    /// A live feed of `stream` from `cursor` (`MeshClient::tail`), through the first node
    /// that takes it: the stored batches as they come, for a reader that waits for the
    /// stream's next event and then polls a `Consumer`.
    ///
    /// A feed's position (`Tail::cursor`) names a log per writer start it has seen, as a
    /// consumer's does: a cursor of `FOLD_AT` logs or more is folded first (`fold`, by what
    /// the stream's nodes say), so a feed opened again from where one ended goes on past any
    /// number of starts. A fold the nodes cannot answer leaves the cursor as it is.
    pub async fn tail(&self, stream: &str, cursor: &Cursor) -> Result<crate::mesh::Tail> {
        let mut cursor = std::borrow::Cow::Borrowed(cursor);
        if cursor.len() >= FOLD_AT
            && let Ok(answers) = self.ends(stream).await
        {
            fold(cursor.to_mut(), stream, &answers);
            let rounds = self.rounds(stream, &cursor, &answers).await;
            forget(cursor.to_mut(), &rounds.unwrap_or_default());
        }
        let n = self.mc.node_count();
        let first = self.preferred(stream);
        let mut last = None;
        for i in 0..n {
            let wire = cursor_to_wire(&cursor, stream);
            match self.mc.tail((first + i) % n, stream, wire).await {
                Ok(t) => return Ok(t),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one node")).context("no node took the feed")
    }

    /// A live feed of a set of streams (`MeshClient::subscribe_many`, #273), through the first
    /// node that takes it from the first stream's preferred one: one feed for any number of
    /// streams, where `tail`s are one feed each. The node carries the members it does not
    /// hold. When it ends, open it again with `Many::members`. A feed is live and has no
    /// position: one opened again starts from its new node's now, so it can miss what was
    /// written while none was open, and can give again a batch the last one gave, one that
    /// landed on its new node after it opened (repair bringing a copy there late). Tell such a
    /// batch by its `BatchId`; read with a consumer for every event once.
    pub async fn subscribe_many(&self, streams: &[String]) -> Result<crate::mesh::Many> {
        let n = self.mc.node_count();
        let first = streams.first().map_or(0, |s| self.preferred(s));
        let mut last = None;
        for i in 0..n {
            match self.mc.subscribe_many((first + i) % n, streams).await {
                Ok(m) => return Ok(m),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one node")).context("no node took the feed")
    }

    /// One event of an extents stream, rebuilt by a node: for a reader that does not hold
    /// the stream's arena (a debugger opening one request). `seq` is the event's sequence
    /// number as a consumer yields it. `None`: retention took the event, or the start of the
    /// arena it is stored against. An event over about 16 MiB, or one whose arena is over
    /// `extents::REBUILD_BYTES`, is refused: read it with a consumer.
    pub async fn event(
        &self,
        stream: &str,
        writer: &str,
        epoch: u64,
        seq: u64,
    ) -> Result<Option<Bytes>> {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch,
        };
        let body = Bytes::from(serde_json::to_vec(&Control::ReadEvent { log, seq })?);
        let (n, start) = (self.mc.node_count(), self.preferred(stream));
        let mut last = anyhow::anyhow!("no node holds all of the event");
        // a node that does not hold all of it may be behind (an acked batch is on 2 of 3)
        for i in 0..n {
            match self
                .mc
                .call((start + i) % n, Kind::Control, body.clone())
                .await
            {
                Ok(f) if f.kind == Kind::Batches => return Ok(Some(f.body)),
                // gone for good; or this node does not hold all of it, and the next may
                Ok(f) => {
                    if let Ok(ControlResp::Event { gone: true }) = serde_json::from_slice(&f.body) {
                        return Ok(None);
                    }
                }
                Err(e) => last = e,
            }
        }
        Err(last).with_context(|| format!("{stream}/{writer} seq {seq}"))
    }

    /// A compacted stream's newest value of every key, by key.
    pub async fn latest(&self, stream: &str) -> Result<Vec<(Vec<u8>, Bytes)>> {
        match self
            .control(
                self.preferred(stream),
                &Control::Latest {
                    stream: stream.into(),
                },
            )
            .await?
            .1
        {
            ControlResp::Latest { entries } => Ok(entries
                .into_iter()
                .map(|(k, v)| (k, Bytes::from(v)))
                .collect()),
            r => bail!("unexpected {r:?}"),
        }
    }
}

/// Events of one writer log, appended in batches. A writer log is dense from sequence 0 within
/// an epoch: a cursor reads it only as far as it goes on without a gap, and stops at a gap until
/// it fills (#417). A producer never leaves one: a batch whose outcome is unknown is sent again
/// as it was, and after one refused the producer goes on in a new epoch of its writer from 0.
pub struct Producer {
    client: Client,
    log: LogId,
    next_seq: u64,
    events: Vec<(u64, Vec<u8>, Vec<u8>)>,
    bytes: usize,
    copies: u8,
    /// The node it sends to (`home`), once asked for, and the nodes it tries in turn
    /// (`tries`); `moved`: ask again.
    home: Option<(usize, u32)>,
    tries: Arc<[usize]>,
    moved: Arc<std::sync::atomic::AtomicBool>,
    /// Each batch in flight answers with the dedup ids it carried: `flying`, the ids of all of
    /// them, and `dedups`, whether this producer has sent any (`send` with an id).
    in_flight: tokio::task::JoinSet<(Vec<u64>, Bytes, Result<()>)>,
    flying: std::collections::HashSet<u64>,
    /// Batches whose outcome is unknown (their deadline passed), with their dedup ids: sent
    /// again as they are, in order, before anything newer (#417: a cursor reads a writer log
    /// only as far as it goes on without a gap, so a log never skips a sequence of its own).
    unsent: Vec<(Vec<u64>, Bytes)>,
    dedups: bool,
    compress: bool,
    chunked: bool,
    /// An extents producer: the log's encoder, an event it refused (reported by the next
    /// `flush`), and the append that failed (the producer sends nothing after it).
    extents: Option<extents::Encoder>,
    refused: Option<anyhow::Error>,
    failed: Option<String>,
    /// An appendable message is open (`begin`).
    open: bool,
}

impl Producer {
    /// The producer's writer log, and the sequence its next event's first stored event
    /// takes: what names an event to `Client::event`.
    pub fn position(&self) -> (&LogId, u64) {
        (&self.log, self.next_seq + self.events.len() as u64)
    }

    /// Payloads go as one lz4 block per batch (the default: about a third of the bytes to send,
    /// store and replicate, at ~0.2 us/record of client CPU); the broker never decompresses.
    pub fn set_compression(&mut self, on: bool) {
        self.compress = on;
    }

    /// Sends events of any size up to `MAX_EVENT_BYTES`: each event carries a one-byte tag,
    /// and one larger than `CHUNK_BYTES` goes as several events of the stream, which a
    /// consumer that is `set_chunked` too puts back together (one that is not sees the tagged
    /// chunks as events). Every producer and consumer of the stream must agree; set it before
    /// the first `send`. Not for compacted streams: a `put` is tagged and never cut.
    pub fn set_chunked(&mut self, on: bool) {
        self.chunked = on;
    }

    /// Stores each event as what it adds to what this producer's writer log already holds (an
    /// agent's request that repeats the conversation costs what is new in it): see
    /// [`extents`]. Every producer and consumer of the stream must agree; set it before the
    /// first `send`. It includes `set_chunked`. What it changes for the caller:
    ///
    /// - **No dedup ids and no `put`**: an event the broker drops or compacts away takes with
    ///   it bytes that later events name. Both are refused: the next `flush` reports it.
    /// - **After an append failed** (`flush` or `sync` returned its error) the producer sends
    ///   nothing more: what it encoded since names bytes the stream may not hold, and the
    ///   broker serves nothing of a writer log past a missing batch. Events sent since the
    ///   last `sync` that returned `Ok` are unknown, as without this mode; a new producer
    ///   (a new writer log, a new arena) sends them again.
    /// - **Memory**: the producer holds its arena, up to `Extents::arena_bytes` and one
    ///   event's new bytes, about 0.4 times that for its index, and its last event
    ///   (`extent_bytes`). `park` lets go of it.
    /// - **Retention**: a trim that cuts this writer log inside an arena leaves the rest of
    ///   that arena's events unreadable (readers pass over them): up to
    ///   `Extents::reset_events - 1` events past the trim.
    pub fn set_extents(&mut self, on: Option<extents::Extents>) {
        self.extents = on.map(extents::Encoder::new);
        self.chunked |= self.extents.is_some();
    }

    /// The bytes an extents producer holds for its writer log (0: none).
    pub fn extent_bytes(&self) -> usize {
        self.extents.as_ref().map_or(0, |e| e.bytes())
    }

    /// An extents producer lets go of its arena: its next event starts a new one. For a
    /// stream that has gone idle (a producer does not notice by itself).
    pub fn park(&mut self) {
        if let Some(e) = self.extents.as_mut() {
            e.park();
        }
    }

    /// An event this producer cannot send in its mode: the next `flush` says so.
    fn refuse(&mut self, why: &str) {
        let log = &self.log;
        let e = anyhow::anyhow!(
            "{}/{}: {why}; the event was not sent",
            log.stream,
            log.writer
        );
        self.refused = self.refused.take().or(Some(e));
    }

    /// Buffers an event with its dedup id (live-ingestion's `redpanda-dedup-key`; empty: never
    /// deduplicated), sent as its 8-byte hash. `flush` sends it; flush when `is_full`.
    pub fn send(&mut self, time_us: u64, dedup_id: &[u8], payload: &[u8]) {
        if self.open {
            return self.refuse("a message is open: commit or abort it first");
        }
        let key = dedup_key(dedup_id);
        self.dedups |= !key.is_empty();
        if self.extents.is_some() {
            if self.failed.is_some() {
                return; // the next `flush` says so
            }
            if !key.is_empty() {
                return self.refuse("an extents stream takes no dedup ids");
            }
            // (the event's first chunk gets the next sequence number)
            let seq = self.next_seq + self.events.len() as u64;
            match self.extents.as_mut().unwrap().encode(seq, payload) {
                Ok(stored) => {
                    (chunks(&stored, CHUNK_BYTES)).for_each(|c| self.push(time_us, &[], c))
                }
                Err(e) => self.refuse(&e.to_string()),
            }
            return;
        }
        if !self.chunked {
            return self.push(time_us, &key, payload.to_vec());
        }
        // the id is its first chunk's: the others have none, so the broker's dedup does not
        // take them for copies of the first (a duplicate event loses its first chunk, and a
        // consumer passes over the rest)
        for (i, chunk) in chunks(payload, CHUNK_BYTES).enumerate() {
            self.push(time_us, if i == 0 { &key } else { &[] }, chunk);
        }
    }

    /// Buffers an event of a compacted stream: `key` is its compaction key, kept as is.
    pub fn put(&mut self, time_us: u64, key: &[u8], payload: &[u8]) {
        if self.open {
            return self.refuse("a message is open: commit or abort it first");
        }
        if self.extents.is_some() {
            return self.refuse("an extents stream is not compacted");
        }
        match self.chunked {
            true => self.push(time_us, key, [&[WHOLE][..], payload].concat()),
            false => self.push(time_us, key, payload.to_vec()),
        }
    }

    /// Begins an appendable message with its first part (an LLM's first tokens): one event
    /// whose end is not known yet, sent as it is written. `append` adds to it, `commit` ends
    /// it, `abort` drops it; nothing else is sent while it is open. A consumer that is
    /// `set_chunked` gets it whole at its commit, one that is `set_deltas` each part as it
    /// arrives (`chunks`, appendable messages). A chunked producer only, without extents; no
    /// dedup id. Each part is buffered as any event: `flush` sends it.
    pub fn begin(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, true, false, part)
    }

    /// Adds a part to the open message.
    pub fn append(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, false, false, part)
    }

    /// Ends the open message with its last part (may be empty): readers get it whole.
    pub fn commit(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, false, true, part)
    }

    /// Ends the open message without a commit: readers of whole events never see it, and
    /// readers of deltas are told.
    pub fn abort(&mut self, time_us: u64) {
        match self.open {
            true => self.push(time_us, &[], vec![ABORT]),
            false => self.refuse("no message is open"),
        }
        self.open = false;
    }

    /// A part of an appendable message, as `chunks::tagged`: `opens` begins it, `closes`
    /// commits it.
    fn part(&mut self, time_us: u64, opens: bool, closes: bool, part: &[u8]) {
        if !self.chunked || self.extents.is_some() {
            return self.refuse("an appendable message takes a chunked producer, not extents");
        }
        if self.open == opens {
            return self.refuse(match opens {
                true => "a message is open: commit or abort it first",
                false => "no message is open",
            });
        }
        self.open = !closes;
        tagged(part, CHUNK_BYTES, opens, closes).for_each(|c| self.push(time_us, &[], c));
    }

    fn push(&mut self, time_us: u64, key: &[u8], payload: Vec<u8>) {
        self.bytes += 14 + key.len() + payload.len();
        self.events.push((time_us, key.to_vec(), payload));
    }

    /// Batches sent and not yet acknowledged.
    pub fn in_flight(&self) -> usize {
        self.in_flight.len()
    }

    /// Waits until every batch sent so far is acknowledged (durable on `copies` nodes).
    pub async fn sync(&mut self) -> Result<()> {
        self.flush().await?;
        while let Some(r) = self.in_flight.join_next().await {
            self.acked(r?)?;
        }
        Ok(())
    }

    /// An append's outcome, with the dedup ids its batch carried: they are in flight no
    /// longer, whatever became of it. An extents producer whose append failed sends nothing
    /// more. Another's batch whose outcome is unknown is sent again, as it is, at the next
    /// `flush`; one refused (none of it stored) leaves its log a gap no batch fills, so the
    /// producer goes on in a new epoch of its writer from sequence 0 (#417).
    // ponytail: batches of the old epoch in flight when one is refused stay past its gap; a
    // refusal of an SDK batch is the stream's (a token, a class), and refuses those too
    fn acked(&mut self, (ids, b, r): (Vec<u64>, Bytes, Result<()>)) -> Result<()> {
        for id in &ids {
            self.flying.remove(id);
        }
        let Err(e) = r else { return Ok(()) };
        if self.extents.is_some() {
            self.failed = Some(format!("{e:#}"));
            self.events.clear();
            self.bytes = 0;
        } else if e.downcast_ref::<mesh::Refused>().is_some() {
            self.log.epoch = crate::clock::epoch_nanos().max(self.log.epoch + 1);
            self.next_seq = 0;
        } else {
            self.unsent.push((ids, b));
        }
        Err(e)
    }

    pub fn is_full(&self) -> bool {
        self.events.len() >= MAX_BATCH_EVENTS || self.bytes >= MAX_BATCH_BYTES
    }

    /// Sends the buffered events as one batch, keeping up to `MAX_IN_FLIGHT` batches waiting
    /// for their acks (it waits for the oldest beyond that); `sync` waits for all of them. A
    /// failed append is retried with the same bytes, which is idempotent.
    ///
    /// A chunked producer sends what is buffered as batches of about `MAX_BATCH_BYTES` (one
    /// event's chunks fill several), in order; the others send it as one batch, as before.
    pub async fn flush(&mut self) -> Result<()> {
        if let Some(e) = self.refused.take() {
            return Err(e);
        }
        if let Some(e) = &self.failed {
            let log = &self.log;
            bail!(
                "{}/{}: an append failed ({e}); this producer sends nothing more",
                log.stream,
                log.writer
            );
        }
        // (what failed with its outcome unknown first, in order: its sequences are the log's)
        self.unsent
            .sort_by_key(|(_, b)| Batch::parse(b.clone()).map_or(0, |b| b.id.first_seq));
        for (ids, b) in std::mem::take(&mut self.unsent) {
            self.flying.extend(&ids);
            self.put_batch(ids, b).await;
        }
        while !self.events.is_empty() {
            let mut n = self.events.len();
            if self.chunked {
                let mut bytes = 0;
                let sizes = self.events.iter().map(|e| 14 + e.1.len() + e.2.len());
                let fits = sizes.take_while(|size| {
                    bytes += size;
                    bytes <= MAX_BATCH_BYTES
                });
                n = fits.count().max(1);
            }
            // A node drops the copy of an id that reaches it second, and batches in flight
            // reach it in any order: a batch that repeats an id of one in flight (the
            // application's retry of an event) waits for it, so the first one sent is the one
            // kept and the events stay in the order they were sent.
            let ids: Vec<u64> = match self.dedups {
                true => (self.events[..n].iter())
                    .filter_map(|e| Some(u64::from_le_bytes(e.1[..].try_into().ok()?)))
                    .collect(),
                false => vec![],
            };
            let most = match ids.iter().any(|id| self.flying.contains(id)) {
                true => 1,
                false => MAX_IN_FLIGHT,
            };
            while self.in_flight.len() >= most {
                let r = self.in_flight.join_next().await.unwrap()?;
                self.acked(r)?;
            }
            self.flying.extend(&ids);
            let evs: Vec<(u64, &[u8], &[u8])> = (self.events[..n].iter())
                .map(|(t, k, p)| (*t, &k[..], &p[..]))
                .collect();
            let b = if self.compress {
                Batch::encode_compressed(&self.log, self.next_seq, &evs)?
            } else {
                Batch::encode_keyed(&self.log, self.next_seq, &evs)?
            };
            self.put_batch(ids, b).await;
            self.next_seq += n as u64;
            self.events.drain(..n);
        }
        self.bytes = 0;
        Ok(())
    }

    /// Sends batch `b`, carrying dedup ids `ids`, to its stream's nodes, as one more in flight.
    async fn put_batch(&mut self, ids: Vec<u64>, b: Bytes) {
        let mc = self.client.mc.clone();
        let again = self.moved.swap(false, std::sync::atomic::Ordering::AcqRel);
        let to = match self.home.filter(|_| !again) {
            Some(to) => to,
            None => {
                let hashed = self.client.preferred(&self.log.stream);
                let its = mc.nodes_of(&self.log.stream, hashed).await;
                let its_nodes = its.as_deref().unwrap_or_default();
                self.tries = tries(its_nodes, hashed, mc.node_count());
                // (two of the stream's nodes, as `end` reads them: not the one of a
                // cluster of one, for a client given one node of many)
                if !its_nodes.is_empty() {
                    self.copies = its_nodes.len().min(2) as u8;
                }
                home(its, hashed)
            }
        };
        self.home = Some(to);
        let copies = self.copies;
        let (gone, order) = (self.moved.clone(), self.tries.clone());
        self.in_flight.spawn(async move {
            let r = mc.append_to(&order, &b, copies).await.map(|r| {
                if moved(to, r.node, r.ack.nodes) {
                    gone.store(true, std::sync::atomic::Ordering::Release);
                }
            });
            (ids, b, r)
        });
    }
}

/// About the most bytes of events an extents consumer rebuilds in one `poll` (and one event
/// whatever its size): `max_bytes` bounds the stored bytes a poll looks at, and an event stored
/// as a few bytes rebuilds to megabytes. Twice the largest read of stored bytes a node gives,
/// so a stream that shares nothing reads as fast as before.
pub const POLL_REBUILT_BYTES: usize = 16 << 20;

/// A cursor this long is folded before a read (`Consumer::fold`); a shorter one costs no
/// request.
const FOLD_AT: usize = crate::proto::MAX_CURSOR_LOGS / 4;
/// From this long, close to what a node takes, a fold is tried before every read, at most
/// once a `FOLD_RETRY`: one that folds little, or that a node down holds up, is tried again
/// while the cursor is near or over the cap and no read grows it.
const FOLD_NEAR: usize = crate::proto::MAX_CURSOR_LOGS - FOLD_AT;
const FOLD_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// When a consumer whose cursor is `len` long after a fold (`folded`: it was asked of every
/// node) folds next: at what length, and not before when.
fn next_fold(len: usize, folded: bool, now: std::time::Instant) -> (usize, std::time::Instant) {
    // (once it is longer: writers that each started once fold nothing)
    let step = if folded { FOLD_AT } else { FOLD_AT / 16 };
    let after = if len >= FOLD_NEAR {
        now + FOLD_RETRY
    } else {
        now
    };
    ((len + step).min(FOLD_NEAR), after)
}

/// A node's answer to `Control::Ends`: per writer log (where retention took it to, its end),
/// per writer the epoch it fences below.
type Ends = (BTreeMap<LogId, (u64, u64)>, BTreeMap<String, u64>);

/// Folds `cursor` of `stream` by what each of its nodes says (`Client::ends`; spec/cursor/
/// CursorBound.tla, Fold). Per writer, an epoch below the one every node fences below takes
/// no new batch (AllNewer); one the cursor stands at the end of on every node (AllEnds,
/// Pending) is read for good. The newest of those it names becomes the writer's mark, and
/// every epoch at or below it is dropped from the cursor, or named at its position if it is
/// not at its end (NameUnread).
fn fold(cursor: &mut Cursor, stream: &str, answers: &[Ends]) {
    let Some(((_, first), rest)) = answers.split_first() else {
        return;
    };
    let mut fence = first.clone();
    for (_, n) in rest {
        fence.retain(|w, f| n.get(w).inspect(|&&x| *f = (*f).min(x)).is_some());
    }
    for (writer, f) in fence {
        let log = |epoch| LogId {
            stream: stream.into(),
            writer: writer.clone(),
            epoch,
        };
        let below = log(0)..log(f);
        let done = |l: &LogId| {
            let at = position(cursor, l).unwrap_or(0);
            let past = |e: &Ends| e.0.get(l).is_none_or(|&(trim, end)| at.max(trim) >= end);
            at == FOLDED || answers.iter().all(past)
        };
        // (the newest it names at its end, its old mark too: a fold only if it drops a log)
        let at_end = cursor.range(below).filter(|x| done(x.0));
        let (mark, drops) = at_end.fold((None, false), |(_, d), (l, &c)| {
            (Some(l.epoch), d || c != FOLDED)
        });
        let Some(mark) = mark.filter(|_| drops) else {
            continue;
        };
        let known = answers
            .iter()
            .flat_map(|a| a.0.range(log(0)..=log(mark)).map(|x| x.0));
        let logs: std::collections::BTreeSet<LogId> = (cursor.range(log(0)..=log(mark)))
            .map(|x| x.0)
            .chain(known)
            .cloned()
            .collect();
        let at: Vec<(LogId, Option<u64>)> = (logs.into_iter())
            .map(|l| {
                (
                    l.clone(),
                    (!done(&l)).then(|| position(cursor, &l).unwrap_or(0)),
                )
            })
            .collect();
        for (l, p) in at {
            match p {
                Some(p) => cursor.insert(l, p),
                None => cursor.remove(&l),
            };
        }
        // (a later mark of a fold when more nodes fenced more says it already)
        if position(cursor, &log(mark)) != Some(FOLDED) {
            cursor.insert(log(mark), FOLDED);
        }
    }
}

/// The logs `cursor` names above their writer's mark that retention took all of on every
/// node, up to its end (spec/cursor/CursorBound.tla, Forget: ForgetAll, ForgetTaken). A node
/// that does not know one holds nothing of it; no answer says nothing is gone.
fn gone(cursor: &Cursor, answers: &[Ends]) -> std::collections::BTreeSet<LogId> {
    let took = |l: &LogId, a: &Ends| a.0.get(l).is_none_or(|&(trim, end)| trim >= end);
    let mut out = std::collections::BTreeSet::new();
    if answers.is_empty() {
        return out;
    }
    // (it, or a later epoch of its writer, at the mark: the fold's). A cursor is in writer
    // then epoch order, so one pass from its end knows whether a later epoch is the mark.
    let (mut writer, mut marked) = (None, false);
    for (l, &at) in cursor.iter().rev() {
        if writer != Some((&l.stream, &l.writer)) {
            (writer, marked) = (Some((&l.stream, &l.writer)), false);
        }
        marked |= at == FOLDED;
        if !marked && answers.iter().all(|a| took(l, a)) {
            out.insert(l.clone());
        }
    }
    out
}

/// Drops from `cursor` the logs of writers that are not fenced (a writer that never comes
/// back, precog#234) that every one of `rounds`, asked one after the other with no read
/// between (AskThenRead), says are `gone`, if there are more rounds than nodes (Rounds: a
/// node takes a batch once, but after it starts with nothing, so a copy can hide from a round
/// by hopping to a node already asked at most once a node, and once more for a wipe).
/// Unnamed, a log is read from each node's trim on.
fn forget(cursor: &mut Cursor, rounds: &[Vec<Ends>]) {
    // (rounds of one set of nodes: the model's; one that moved meanwhile forgets nothing)
    let Some(first) = rounds.first().filter(|f| rounds.len() > f.len()) else {
        return;
    };
    if rounds.iter().any(|r| r.len() != first.len()) {
        return;
    }
    let mut left = gone(cursor, first);
    for r in &rounds[1..] {
        let g = gone(cursor, r);
        left.retain(|l| g.contains(l));
    }
    for l in left {
        cursor.remove(&l);
    }
}

/// The standby of an A/B pair of collectors that see the same events (crates/models/src/
/// ab_dedup.rs): it sends each event's 8-byte dedup hash (a shadow) instead of the event, and
/// the event in full only when the nodes want it, as an ordinary append (a fill). The active
/// one is an ordinary `Producer` of the stream sending the same dedup ids. The stream's nodes
/// must keep dedup (`dedup_window_ms`), and speak protocol 3. What it holds grows while its
/// flushes keep failing (rule Keep: an event only it saw is let go of only once settled):
/// `held` says how much.
pub struct Standby {
    client: Client,
    /// Its fills' writer log, and the sequence the next fill takes.
    log: LogId,
    next_seq: u64,
    /// Each event by its digest (`dedup_digest` of its key): its time, id and payload, held
    /// until its shadow is answered and its fill, if wanted, acknowledged (rule Keep). What a
    /// flush did not settle, the next sends again (rule Retry).
    held: std::collections::HashMap<u64, (u64, Vec<u8>, Vec<u8>)>,
    /// Fill batches sent and not acknowledged, with the digests each carries: settled only by
    /// their own acknowledgement, on `copies` nodes, the same bytes sent again (rule
    /// FillSettles); never by a shadow, which a node could match against the fill's copy while
    /// it is on that node alone.
    fills: Vec<(Bytes, Vec<u64>)>,
}

impl Standby {
    /// Holds an event until a `flush` settles it. An event with no dedup id has no hash to
    /// send: a `Producer` sends it.
    pub fn send(&mut self, time_us: u64, dedup_id: &[u8], payload: &[u8]) -> Result<()> {
        anyhow::ensure!(!dedup_id.is_empty(), "a standby's event needs a dedup id");
        let h = proto::dedup_digest(&self.log.stream, &dedup_key(dedup_id));
        (self.held).insert(h, (time_us, dedup_id.to_vec(), payload.to_vec()));
        Ok(())
    }

    /// Events held, not yet settled.
    pub fn held(&self) -> usize {
        self.held.len()
    }

    /// Sends again any fill not yet acknowledged, then the shadow of every other event held,
    /// appends those the nodes want, and lets go of each once it is settled: matched by a
    /// stored copy, or filled and acknowledged. How many were filled anew. On an error what is
    /// held stays held, and the next flush goes on from there.
    // ponytail: one shadow at a time, each answered after the nodes' `shadow_wait_ms`; shadows
    // in flight side by side if a standby's rate needs more than MAX_SHADOW events a wait
    pub async fn flush(&mut self) -> Result<usize> {
        let mc = self.client.mc.clone();
        let stream = self.log.stream.clone();
        // where the active's appends go (`home`): the stream's first node, so a shadow meets
        // the dedup index its copies were checked in
        let hashed = self.client.preferred(&stream);
        let its = mc.nodes_of(&stream, hashed).await;
        // (as many copies as the stream's nodes say, two at most, as a producer asks: more is
        // refused, fewer settles a fill on one node, rule FillSettles)
        let copies = match its.as_deref() {
            Ok(its) if !its.is_empty() => its.len(),
            _ => mc.node_count(),
        };
        let copies = copies.min(2) as u8;
        let first = home(its, hashed).0;
        while let Some((bytes, _)) = self.fills.first() {
            mc.append(first, bytes, copies).await?;
            self.settle_fill();
        }
        let hashes: Vec<u64> = self.held.keys().copied().collect();
        let mut filled = 0;
        for shadowed in hashes.chunks(proto::MAX_SHADOW) {
            let (_, want) = mc.shadow(first, &stream, shadowed).await?;
            let want: std::collections::HashSet<u64> = (want.into_iter())
                .filter(|h| self.held.contains_key(h))
                .collect();
            // the rest matched a stored copy: settled
            for h in shadowed.iter().filter(|h| !want.contains(h)) {
                self.held.remove(h);
            }
            let want: Vec<u64> = want.into_iter().collect();
            for part in want.chunks(MAX_BATCH_EVENTS) {
                let keys: Vec<Vec<u8>> =
                    (part.iter()).map(|h| dedup_key(&self.held[h].1)).collect();
                let events: Vec<(u64, &[u8], &[u8])> = (part.iter().zip(&keys))
                    .map(|(h, k)| (self.held[h].0, &k[..], &self.held[h].2[..]))
                    .collect();
                let bytes = Batch::encode_keyed(&self.log, self.next_seq, &events)?;
                self.next_seq += part.len() as u64;
                self.fills.push((bytes.clone(), part.to_vec()));
                mc.append(first, &bytes, copies).await?;
                self.settle_fill();
                filled += part.len();
            }
        }
        Ok(filled)
    }

    /// The oldest fill is acknowledged: its events are settled.
    fn settle_fill(&mut self) {
        let (_, hs) = self.fills.remove(0);
        for h in hs {
            self.held.remove(&h);
        }
    }
}

/// A reader of one stream.
pub struct Consumer {
    client: Client,
    stream: String,
    group: Option<String>,
    cursor: Cursor,
    /// The length of cursor that is folded next (`fold`), and not before when (`next_fold`).
    fold_at: usize,
    fold_after: std::time::Instant,
    node: usize,
    /// The nodes it reads from (`readers`), and until when they are good for (`NODES_AGE`).
    nodes: Option<(Vec<usize>, std::time::Instant)>,
    /// A chunked consumer: each writer log's event in the making, the position a reader may
    /// resume from (no later than the start of an event not yet yielded), and an error to
    /// report at the next poll.
    chunked: Option<std::collections::HashMap<LogId, Assembly>>,
    /// A chunked consumer that yields appendable messages' parts (`set_deltas`).
    deltas: bool,
    /// An extents consumer: each writer log's arena and event in the making.
    extents: Option<extents::Readers>,
    resume: Cursor,
    refused: Option<anyhow::Error>,
}

impl Consumer {
    /// Puts back together the events a chunked producer cut (`Producer::set_chunked`): set it
    /// before the first `poll`. `cursor` and `commit` then give a position at the start of an
    /// event, so a consumer that resumes reads the event it was inside from its first chunk.
    /// An event over `MAX_EVENT_BYTES`, or one without a chunk tag (the stream is not chunked),
    /// is passed over and reported as an error by the next `poll`.
    pub fn set_chunked(&mut self, on: bool) {
        self.chunked = on.then(Default::default);
        self.resume = self.cursor.clone();
    }

    /// Reads appendable messages (`Producer::begin`) part by part as they arrive: set it
    /// before the first `poll`. It includes `set_chunked`, and `poll` yields each stored event
    /// still tagged (`chunks::WHOLE`, `FIRST`, `MIDDLE`, `LAST` or `ABORT`, then its bytes)
    /// with the sequence of its message's first part: an event a chunked producer cut reads
    /// as a message committed. `cursor` and `commit` give the start of the message being
    /// read, so a consumer that resumes gets its parts again from the first.
    pub fn set_deltas(&mut self, on: bool) {
        self.set_chunked(on);
        self.deltas = on;
    }

    /// Reads the events an extents producer stored (`Producer::set_extents`): set it before
    /// the first `poll`. Wherever the consumer starts, it yields whole events: one in the
    /// middle of an arena first reads the log again from the arena's start (at most
    /// `Extents::reset_events` events, or `Extents::arena_bytes`), and `cursor` and `commit`
    /// give the position after the last event yielded, as without this mode. Events whose
    /// arena's start retention has trimmed are passed over (`passed_over` counts them); a
    /// damaged event, or one that is not of this mode, is an error of the next `poll`, and
    /// its log is read on from its next reset. It holds each writer log's arena and last
    /// event, at most about `extents::READER_BYTES` over the stream's logs.
    pub fn set_extents(&mut self, on: bool) {
        self.extents = on.then(Default::default);
        self.resume = self.cursor.clone();
    }

    /// Events an extents consumer passed over.
    pub fn passed_over(&self) -> u64 {
        self.extents.as_ref().map_or(0, |r| r.passed_over)
    }

    /// The next events (about `max_bytes` of batches), per writer in sequence order; empty when
    /// caught up. Fails over to the next node on an error.
    pub async fn poll(&mut self, max_bytes: u32) -> Result<Vec<Event>> {
        // a batch can hold no event for this reader (dedup dropped them all, or the cursor is
        // past them): read on, so an empty poll still means caught up
        if let Some(e) = self.refused.take() {
            return Err(e);
        }
        loop {
            match self.poll_batches(max_bytes).await? {
                Some(evs) if evs.is_empty() => continue,
                evs => return Ok(evs.unwrap_or_default()),
            }
        }
    }

    /// An event this poll's reads refused (one it cannot decode or put together), said by
    /// the next poll: for a reader that hands its events on with its position (the HTTP
    /// door), and must say the refusal instead of a position past it.
    pub fn take_refused(&mut self) -> Option<anyhow::Error> {
        self.refused.take()
    }

    /// One read: None when no node had a batch past the cursor.
    async fn poll_batches(&mut self, max_bytes: u32) -> Result<Option<Vec<Event>>> {
        // a cursor that names a log per writer start is folded before a node refuses it, and
        // one that was kept that long (a group's, a checkpoint's) before it is read from
        let now = crate::clock::now();
        if self.cursor.len() >= self.fold_at && now >= self.fold_after {
            let answers = self.client.ends(&self.stream).await;
            if let Ok(a) = &answers {
                fold(&mut self.cursor, &self.stream, a);
                fold(&mut self.resume, &self.stream, a);
                // (more rounds only for what the first says retention took; `resume` stands at
                // or behind the cursor, so it has nothing gone the cursor has not)
                let rounds =
                    (self.client.rounds(&self.stream, &self.cursor, a).await).unwrap_or_default();
                forget(&mut self.cursor, &rounds);
                forget(&mut self.resume, &rounds);
            }
            let len = self.cursor.len();
            (self.fold_at, self.fold_after) = next_fold(len, answers.is_ok(), now);
        }
        // a cursor still over what a node reads from is not sent, as every node would refuse
        // it: the poll gets nothing, and the next folds again, a `FOLD_RETRY` on, till
        // retention took enough of it on every node (spec/cursor/CursorBound.tla, Hold).
        // While more writer logs than that are live, or a node down holds the fold up, the
        // reader reads nothing (spec/README.md, Not verified)
        if self.cursor.len() > crate::proto::MAX_CURSOR_LOGS {
            return Ok(None);
        }
        let req = Control::ReadCursor {
            stream: self.stream.clone(),
            cursor: cursor_to_wire(&self.cursor, &self.stream),
            max_bytes,
        };
        let body = Bytes::from(serde_json::to_vec(&req)?);
        let mc = self.client.mc.clone();
        // (until when they are good for: no later than that)
        let now = crate::clock::now();
        let good = |n: &(Vec<usize>, std::time::Instant)| n.1.checked_duration_since(now).is_some();
        let nodes = match self.nodes.take().filter(good) {
            Some(nodes) => nodes,
            None => {
                let its = mc.nodes_of(&self.stream, self.node).await;
                let its = readers(its, mc.node_count(), self.node);
                (its, now + NODES_AGE)
            }
        };
        let (mut last, mut answered) = (None, false);
        // a node with nothing past the cursor may be behind (an acked batch is on 2 of 3): caught
        // up only when none of the stream's nodes has more. ponytail: an empty poll asks each of
        // them; ask the merged end (`Client::end`) first if tailing readers' empty polls cost
        // too much
        for &node in &nodes.0 {
            match mc.call(node, Kind::Control, body.clone()).await {
                Ok(f) if f.kind == Kind::Batches => {
                    answered = true;
                    if let Some(evs) = self.take(f.body)? {
                        self.node = node;
                        self.nodes = Some(nodes);
                        return Ok(Some(evs));
                    }
                }
                Ok(f) => last = Some(anyhow::anyhow!("unexpected {:?}", f.kind)),
                Err(e) => last = Some(e),
            }
        }
        // (a node that did not answer may be one the stream has left: asked for again)
        self.nodes = last.is_none().then_some(nodes);
        if answered {
            return Ok(None);
        }
        Err(last.unwrap()).context("no node answered")
    }

    fn take(&mut self, mut body: Bytes) -> Result<Option<Vec<Event>>> {
        if body.remaining() < 4 {
            return Ok(None);
        }
        let mut out = vec![];
        // writer logs an extents reader goes back in: the rest of this read is not theirs
        let mut rewound = std::collections::HashSet::new();
        let mut room = POLL_REBUILT_BYTES;
        while body.remaining() >= 4 {
            let len = body.get_u32_le() as usize;
            anyhow::ensure!(body.remaining() >= len, "truncated batches");
            let b = Batch::parse(body.split_to(len))?;
            if rewound.contains(&b.id.log) {
                continue;
            }
            let from = self.cursor.get(&b.id.log).copied().unwrap_or(0);
            let events = b.try_events()?.into_iter().filter(|e| e.seq >= from);
            self.cursor.insert(b.id.log.clone(), b.end_seq());
            // (an owner's log holds its events raw, whoever wrote it: never an extents log)
            let owned = b.id.log.writer == crate::proto::OWNER;
            if let Some(readers) = self.extents.as_mut().filter(|_| !owned) {
                let back = readers.batch(&b.id.log, events, &mut out, &mut room);
                if let Some(to) = back {
                    self.cursor.insert(b.id.log.clone(), to);
                    rewound.insert(b.id.log.clone());
                }
                // (a reader that goes back for an arena resumes where it did before)
                if back.is_none() || room == 0 {
                    let at = readers.resume(&b.id.log).unwrap_or(b.end_seq());
                    // (a consumer that starts past a batch's last event reads none of it)
                    let resume = self.resume.entry(b.id.log.clone()).or_insert(0);
                    *resume = at.max(*resume);
                }
                self.refused = self.refused.take().or(readers.take_error());
                if room == 0 {
                    // rebuilt enough: the batches after this one were not looked at, and the
                    // next poll reads them
                    break;
                }
                continue;
            }
            let Some(logs) = self.chunked.as_mut().filter(|_| !owned) else {
                // (an extents reader's position is `resume`)
                self.resume.insert(b.id.log.clone(), b.end_seq());
                out.extend(events);
                continue;
            };
            let deltas = self.deltas;
            let a = (logs.entry(b.id.log.clone())).or_insert_with(|| {
                if deltas {
                    Assembly::deltas()
                } else {
                    Default::default()
                }
            });
            for e in events {
                match a.push(e) {
                    Ok(whole) => out.extend(whole),
                    Err(e) => self.refused = self.refused.take().or(Some(e)),
                }
            }
            let at = a.boundary().unwrap_or(b.end_seq());
            self.resume.insert(b.id.log.clone(), at);
        }
        Ok(Some(out))
    }

    /// Where the consumer is: a position valid on every node.
    pub fn cursor(&self) -> &Cursor {
        match self.chunked.is_some() || self.extents.is_some() {
            true => &self.resume,
            false => &self.cursor,
        }
    }

    /// Where the consumer's reads stand: past the chunks it holds of an event not yet whole,
    /// which `cursor` is not. For waiting on the stream's next batch (`Client::tail` from
    /// here wakes for a batch the consumer has not read); never a position to resume from.
    pub fn read_position(&self) -> &Cursor {
        &self.cursor
    }

    /// Stores the position as the group's (after the caller has made what it read durable).
    pub async fn commit(&self) -> Result<()> {
        let group = self
            .group
            .as_deref()
            .context("a consumer_at has no group to commit to")?;
        self.client.commit(group, &self.stream, self.cursor()).await
    }
}

/// Where a producer sends and a consumer reads, as properties of the answers a cluster gives
/// about a stream's nodes.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: an application sizes the frames of appends its nodes take (`MeshClient::
    /// append_window`), or turns them off with 0; a window set on a client in use would race
    /// its appends, and is refused.
    #[test]
    fn the_append_window_is_set_on_a_client_not_yet_shared() {
        let mut c = Client::connect(&["tcp://127.0.0.1:1"], "t").unwrap();
        assert_eq!(c.mesh().append_window, 8);
        c.set_append_window(0).unwrap();
        assert_eq!(c.mesh().append_window, 0);
        let _shared = c.mc.clone();
        assert!(c.set_append_window(2).is_err());
    }

    /// Why: a feed of several streams opens as a tail does (`Client::subscribe_many`): on the
    /// first stream's preferred node, and on the next when that one is not up; with none up,
    /// it says so.
    #[tokio::test]
    async fn a_feed_of_several_streams_opens_on_the_next_node_when_its_own_is_down() {
        use crate::proto::{FeedChanged, Frame, SubscribeMany};
        use tokio::io::AsyncWriteExt;
        // (a port nothing listens on: refused at once)
        let dead = || {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("tcp://{}", l.local_addr().unwrap())
        };
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                    let out = match f.kind {
                        Kind::Hello => {
                            Frame::new(Kind::Ack, f.req_id, 3u32.to_le_bytes().to_vec().into())
                        }
                        _ => {
                            let ch: SubscribeMany = serde_json::from_slice(&f.body).unwrap();
                            let done = FeedChanged {
                                added: ch.add,
                                ..Default::default()
                            };
                            let body = serde_json::to_vec(&done).unwrap();
                            Frame::new(Kind::ControlResp, f.req_id, body.into())
                        }
                    };
                    let mut b = bytes::BytesMut::new();
                    out.encode_into(&mut b);
                    c.write_all(&b).await.unwrap();
                }
            }
        });
        let nodes = [dead(), up, dead()];
        let client = Client::connect(&nodes, "t").unwrap();
        // a stream whose preferred node is each of the dead ones: the next is up, or the one after
        for want in [0, 2] {
            let s = (0..64)
                .map(|i| format!("s{i}"))
                .find(|s| client.preferred(s) == want)
                .unwrap();
            let mut many = client
                .subscribe_many(std::slice::from_ref(&s))
                .await
                .unwrap();
            many.next().await.unwrap().unwrap();
            assert_eq!(
                many.members().iter().collect::<Vec<_>>(),
                [&s],
                "node {want}"
            );
        }
        let none = Client::connect(&[dead(), dead()], "t").unwrap();
        let e = none
            .subscribe_many(&["s".into()])
            .await
            .err()
            .expect("none up");
        assert!(e.to_string().contains("no node took the feed"), "{e}");
    }

    /// Three stand-in nodes for a delete: node 0, the stream's, answers a delete with
    /// `answer` (none: it takes it and never answers, and the others' floor becomes `raised`),
    /// and the floor as `lag`; nodes 1 and 2 answer the floor as `others` holds it.
    async fn delete_nodes(answer: Option<u64>, lag: u64, others: u64, raised: u64) -> Vec<String> {
        use crate::proto::Frame;
        use std::sync::atomic::{AtomicU64, Ordering};
        use tokio::io::AsyncWriteExt;
        let floor = Arc::new(AtomicU64::new(others));
        let mut addrs = vec![];
        for node in 0..3 {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(format!("tcp://{}", l.local_addr().unwrap()));
            let floor = floor.clone();
            tokio::spawn(async move {
                while let Ok((mut c, _)) = l.accept().await {
                    let floor = floor.clone();
                    tokio::spawn(async move {
                        let mut buf = bytes::BytesMut::new();
                        while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                            let r = |r: ControlResp| {
                                let body = serde_json::to_vec(&r).unwrap();
                                Frame::new(Kind::ControlResp, f.req_id, body.into())
                            };
                            let out = match f.kind {
                                Kind::Hello => Frame::new(
                                    Kind::Ack,
                                    f.req_id,
                                    3u32.to_le_bytes().to_vec().into(),
                                ),
                                _ => match serde_json::from_slice(&f.body).unwrap() {
                                    Control::Floor { .. } if node == 0 => {
                                        r(ControlResp::Deleted { epoch: lag })
                                    }
                                    Control::Floor { .. } => r(ControlResp::Deleted {
                                        epoch: floor.load(Ordering::Relaxed),
                                    }),
                                    Control::Delete { .. } => match answer {
                                        Some(epoch) => r(ControlResp::Deleted { epoch }),
                                        None => {
                                            floor.store(raised, Ordering::Relaxed);
                                            continue;
                                        }
                                    },
                                    c => panic!("{c:?}"),
                                },
                            };
                            let mut b = bytes::BytesMut::new();
                            out.encode_into(&mut b);
                            c.write_all(&b).await.unwrap();
                        }
                    });
                }
            });
        }
        addrs
    }

    /// Why: a delete applied twice deletes a writer that started in between, so the SDK sends
    /// it to one node at most (precog#206). When that node does not answer, the stream's floor
    /// asked of another says whether it took effect: risen since before the delete was sent,
    /// the delete's answer; not risen, the outcome is unknown and the error says what to ask.
    #[tokio::test]
    async fn a_delete_whose_node_does_not_answer_is_told_by_the_floor_of_another() {
        let sdk = |nodes: Vec<String>| {
            let c =
                Client::connect_with_timeout(&nodes, "t", std::time::Duration::from_millis(300));
            c.unwrap()
        };
        let nodes = delete_nodes(None, 2, 3, 3).await;
        let s = (0..64)
            .map(|i| format!("s{i}"))
            .find(|s| sdk(nodes.clone()).preferred(s) == 0)
            .unwrap();
        // answered: its answer
        let c = sdk(delete_nodes(Some(5), 2, 3, 3).await);
        assert_eq!(c.delete(&s).await.unwrap(), 5);
        assert_eq!(c.deleted_below(&s).await.unwrap(), 2, "the stream's node's");
        // not answered, the floor risen at the next node: done
        let c = sdk(delete_nodes(None, 2, 3, 7).await);
        assert_eq!(c.delete(&s).await.unwrap(), 7);
        // not answered, the floor as it was: unknown
        let c = sdk(delete_nodes(None, 2, 3, 3).await);
        let e = format!("{:#}", c.delete(&s).await.unwrap_err());
        assert!(
            e.contains("outcome unknown") && e.contains("deleted_below"),
            "{e}"
        );
        // nor lower
        let c = sdk(delete_nodes(None, 2, 3, 1).await);
        assert!(c.delete(&s).await.is_err());
    }

    /// Why: a failed append says nothing of the batches still in flight. Forgetting their ids
    /// with it let the application's re-send of an event (most likely right after an error)
    /// leave beside the batch carrying its first copy, and reach the node first.
    #[tokio::test]
    async fn a_failed_batch_frees_its_own_ids_and_no_others() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        p.flying.extend([1, 2, 3]);
        let down = Err(anyhow::anyhow!("down"));
        assert!(p.acked((vec![2], Bytes::new(), down)).is_err());
        assert_eq!(p.flying, [1, 3].into());
        assert!(p.acked((vec![1], Bytes::new(), Ok(()))).is_ok());
        assert_eq!(p.flying, [3].into());
    }

    /// Why (#417): a cursor reads a writer log only as far as it goes on without a gap. A batch
    /// whose outcome is unknown is sent again as it was, before anything newer (it may be
    /// stored: the same bytes are a duplicate, never a second copy); one refused is stored
    /// nowhere, and the producer goes on in a new epoch of its writer from sequence 0, so no
    /// batch it sends after lies past a gap. An extents producer still stops at a failure.
    #[tokio::test]
    async fn a_failed_batch_is_sent_again_or_its_log_left_for_a_new_epoch() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let mut p = client.producer("s", "w");
        (p.next_seq, p.log.epoch) = (5, 7);
        let b = Bytes::from_static(b"batch");
        let unknown = Err(anyhow::anyhow!("outcome unknown"));
        assert!(p.acked((vec![9], b.clone(), unknown)).is_err());
        assert_eq!(p.unsent, [(vec![9], b)]);
        assert_eq!(
            (p.next_seq, p.log.epoch),
            (5, 7),
            "the same log, the same bytes again"
        );
        // (the next flush sends it again first, its ids in flight once more)
        p.flush().await.unwrap();
        assert!(p.unsent.is_empty() && p.in_flight() == 1 && p.flying.contains(&9));
        let ack = proto::Ack {
            status: proto::AckStatus::Rejected,
            copies: 0,
            nodes: 0,
            crc: 0,
        };
        let refused = Err(mesh::Refused(ack).into());
        assert!(p.acked((vec![], Bytes::new(), refused)).is_err());
        assert!(
            p.next_seq == 0 && p.log.epoch > 7,
            "{:?} at {}",
            p.log,
            p.next_seq
        );
        assert!(p.failed.is_none());
        // (an epoch ahead of this clock, a writer's from another machine: one past it still)
        p.log.epoch = u64::MAX / 2;
        let ack = proto::Ack {
            status: proto::AckStatus::Conflict,
            copies: 0,
            nodes: 0,
            crc: 0,
        };
        let refused = Err(mesh::Refused(ack).into());
        assert!(p.acked((vec![], Bytes::new(), refused)).is_err());
        assert_eq!(p.log.epoch, u64::MAX / 2 + 1);
        let mut x = client.producer("s", "x");
        x.set_extents(Some(Default::default()));
        let down = Err(anyhow::anyhow!("down"));
        assert!(x.acked((vec![], Bytes::new(), down)).is_err());
        assert!(
            x.failed.is_some() && x.unsent.is_empty(),
            "an extents producer stops"
        );
    }

    /// Why: a producer whose nodes do not say where its stream is (here, none answers)
    /// tries every node, from the hashed one (`tries`), and fails with the outcome unknown
    /// at its deadline, not passing over the nodes it was given.
    #[tokio::test]
    async fn a_producer_no_node_answers_tries_every_node_and_fails_unknown() {
        let mut client =
            Client::connect(&["tcp://127.0.0.1:1", "tcp://127.0.0.1:2"], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_millis(200))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.send(0, b"id", b"x");
        let e = format!("{:#}", p.sync().await.unwrap_err());
        assert!(
            e.contains("outcome unknown") && !e.contains("after 1 attempts"),
            "{e}"
        );
    }

    /// Why: a takeover's epoch (`Client::own`) is the clock's when it is asked for, as a
    /// producer's is: an owner taken over later is above every one before it, and nodes fence
    /// the older off. A takeover that promised an older or a zero epoch would be refused by
    /// every node, or fence off nothing.
    #[tokio::test]
    async fn a_takeover_promises_the_clock_s_epoch() {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let promised = Arc::new(parking_lot::Mutex::new(vec![]));
        let p = promised.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let p = p.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let json = |r: ControlResp| {
                            let body = serde_json::to_vec(&r).unwrap();
                            Frame::new(Kind::ControlResp, f.req_id, body.into())
                        };
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                3u32.to_le_bytes().to_vec().into(),
                            ),
                            _ => match serde_json::from_slice::<Control>(&f.body).unwrap() {
                                Control::Nodes { .. } => {
                                    let m = Member {
                                        id: 0,
                                        domain: String::new(),
                                        addr: String::new(),
                                    };
                                    json(ControlResp::Nodes { nodes: vec![m] })
                                }
                                Control::Promise { epoch, .. } => {
                                    p.lock().push(epoch);
                                    // (no copy: the takeover is refused, its promise is read)
                                    json(ControlResp::Nodes { nodes: vec![] })
                                }
                                other => panic!("{other:?}"),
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
        let client = Client::connect(&[addr.as_str()], "tok").unwrap();
        let before = crate::clock::epoch_nanos();
        assert!(client.own("s").await.is_err());
        let after = crate::clock::epoch_nanos();
        let got = promised.lock().clone();
        assert!(
            !got.is_empty() && got.iter().all(|e| (before..=after).contains(e)),
            "{got:?} not in {before}..={after}"
        );
    }

    /// Why: a producer sends to its stream's first node until an ack says another node took
    /// the batch (it is down, or the stream moved off it): it keeps that node while the acks
    /// name it, and asks again where the stream is once one does not.
    #[tokio::test]
    async fn a_producer_keeps_its_node_until_an_ack_says_the_stream_is_elsewhere() {
        use crate::proto::{Ack, AckStatus, Frame, Member};
        use std::sync::atomic::{AtomicU32, Ordering};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        // (the nodes each ack says hold the batch: node 0, this one, at first)
        let (holders, asked) = (Arc::new(AtomicU32::new(1)), Arc::new(AtomicU32::new(0)));
        let (h, a) = (holders.clone(), asked.clone());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (h, a) = (h.clone(), a.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                3u32.to_le_bytes().to_vec().into(),
                            ),
                            Kind::Control => {
                                a.fetch_add(1, Ordering::SeqCst);
                                let m = Member {
                                    id: 0,
                                    domain: String::new(),
                                    addr: String::new(),
                                };
                                let r = ControlResp::Nodes { nodes: vec![m] };
                                let body = serde_json::to_vec(&r).unwrap();
                                Frame::new(Kind::ControlResp, f.req_id, body.into())
                            }
                            _ => {
                                let (_, batch) = proto::decode_append(f.body).unwrap();
                                let ack = Ack {
                                    status: AckStatus::Ok,
                                    copies: 1,
                                    nodes: h.load(Ordering::SeqCst),
                                    crc: proto::batch_crc(&batch),
                                };
                                Frame::new(Kind::Ack, f.req_id, ack.encode())
                            }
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
        let mut c = Client::connect(&[addr.as_str()], "tok").unwrap();
        c.set_append_window(0).unwrap();
        let mut p = c.producer("s", "w");
        for i in 0..3 {
            p.send(i, b"", b"x");
            p.sync().await.unwrap();
        }
        assert_eq!(
            asked.load(Ordering::SeqCst),
            1,
            "asked once while the acks name it"
        );
        holders.store(2, Ordering::SeqCst);
        for i in 3..5 {
            p.send(i, b"", b"x");
            p.sync().await.unwrap();
        }
        assert_eq!(
            asked.load(Ordering::SeqCst),
            2,
            "asked again once one did not"
        );
    }

    /// Why: an acked batch is on two of its stream's nodes (`Client::end` reads n - 2 + 1 of
    /// them). A producer of a client given one node of many asked for one copy, as for a
    /// cluster of one: it asks for as many as the stream's nodes say, two at most.
    #[tokio::test]
    async fn a_producer_given_one_node_asks_two_copies_of_a_stream_on_two() {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let asked = Arc::new(parking_lot::Mutex::new(vec![]));
        let a = asked.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let a = a.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                3u32.to_le_bytes().to_vec().into(),
                            ),
                            // (the copies asked are read; the append is never answered)
                            Kind::Append => {
                                a.lock()
                                    .push(crate::proto::decode_append(f.body).unwrap().0);
                                continue;
                            }
                            _ => {
                                let member = |id, addr: &str| Member {
                                    id,
                                    domain: String::new(),
                                    addr: addr.into(),
                                };
                                let nodes = vec![member(0, ""), member(1, "tcp://127.0.0.1:1")];
                                let body = serde_json::to_vec(&ControlResp::Nodes { nodes });
                                Frame::new(Kind::ControlResp, f.req_id, body.unwrap().into())
                            }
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
        let mut client = Client::connect(&[addr.as_str()], "tok").unwrap();
        client
            .set_append_deadline(std::time::Duration::from_millis(300))
            .unwrap();
        let mut p = client.producer("s", "w");
        p.send(0, b"id", b"x");
        assert!(p.sync().await.is_err());
        let asked = asked.lock().clone();
        assert!(
            !asked.is_empty() && asked.iter().all(|&c| c == 2),
            "{asked:?}"
        );
    }

    /// What a consumer in `mode` yields of what `p` buffered, read as one batch of its log.
    fn read_back(p: &Producer, mode: fn(&mut Consumer)) -> (Vec<Event>, Option<u64>) {
        let evs: Vec<(u64, &[u8], &[u8])> = (p.events.iter())
            .map(|(t, k, v)| (*t, &k[..], &v[..]))
            .collect();
        let b = Batch::encode_keyed(&p.log, p.next_seq, &evs).unwrap();
        let mut body = (b.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&b);
        let mut c = p.client.consumer_at("s", Default::default());
        mode(&mut c);
        let got = c.take(body.into()).unwrap().unwrap();
        assert!(c.refused.is_none());
        (got, c.cursor().get(&p.log).copied())
    }

    /// Why: an owned stream holds its events raw, whoever wrote it (the SDK's `Owner`, the
    /// HTTP door's), so a consumer reads an owner's log raw whatever it reads other logs as:
    /// an extents reader (the HTTP door's) or a chunked one would refuse every owner event,
    /// or hand back its bytes cut. Its position goes past what it read.
    #[test]
    fn a_consumer_reads_an_owner_s_log_raw_whatever_it_reads_other_logs_as() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: crate::proto::OWNER.into(),
            epoch: 7,
        };
        let b = Batch::encode(&log, 3, &[(1, b"raw"), (2, b"\x01also raw")]).unwrap();
        let mut body = (b.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&b);
        let modes: [fn(&mut Consumer); 2] = [|c| c.set_extents(true), |c| c.set_chunked(true)];
        for mode in modes {
            let mut c = client.consumer_at("s", Default::default());
            mode(&mut c);
            let got = c.take(body.clone().into()).unwrap().unwrap();
            assert!(c.refused.is_none(), "{:?}", c.refused);
            let got: Vec<_> = got.iter().map(|e| (e.seq, &e.payload[..])).collect();
            assert_eq!(got, [(3, &b"raw"[..]), (4, b"\x01also raw")]);
            assert_eq!(c.cursor().get(&log), Some(&5));
        }
    }

    /// Why: an appendable message is what a producer of an LLM's answer sends as it is
    /// written: a reader of whole events gets it once, whole, at its commit, and nothing of
    /// one aborted; a reader of deltas gets each part as it was appended (a part over a chunk
    /// cut, and put back), with its message's sequence and how it ended.
    #[test]
    fn an_appendable_message_reads_back_whole_or_as_its_deltas() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let mut p = client.producer("s", "w");
        p.set_chunked(true);
        let big = vec![7u8; CHUNK_BYTES + 3];
        p.begin(1, b"Hel");
        p.append(2, b"lo, ");
        p.append(3, &big);
        p.commit(4, b"world");
        p.send(5, &[], b"an event");
        p.begin(6, b"never mind");
        p.abort(7);
        let start = p.position().1;
        p.begin(8, b"still writing");
        assert!(p.refused.is_none());
        let (whole, at) = read_back(&p, |c| c.set_chunked(true));
        assert_eq!(
            at,
            Some(start),
            "a resumed reader starts at the open message"
        );
        let payloads: Vec<Vec<u8>> = whole.iter().map(|e| e.payload.to_vec()).collect();
        let message = [&b"Hello, "[..], &big, b"world"].concat();
        assert_eq!(payloads, [message.clone(), b"an event".to_vec()]);
        assert_eq!((whole[0].seq, whole[0].event_time_us), (0, 1));
        let (mut deltas, at) = read_back(&p, |c| c.set_deltas(true));
        assert_eq!(at, Some(start));
        assert_eq!(
            deltas.pop().map(|e| (e.seq, e.payload.to_vec())),
            Some((start, b"\x01still writing".to_vec()))
        );
        let (mut shown, mut ends) = (std::collections::BTreeMap::<u64, Vec<u8>>::new(), vec![]);
        for e in &deltas {
            shown
                .entry(e.seq)
                .or_default()
                .extend_from_slice(&e.payload[1..]);
            if e.payload[0] != chunks::FIRST && e.payload[0] != chunks::MIDDLE {
                ends.push((e.seq, e.payload[0]));
            }
        }
        let seqs: Vec<u64> = shown.keys().copied().collect();
        assert_eq!(shown[&0], message);
        assert_eq!(&shown[&seqs[1]], b"an event");
        assert_eq!(&shown[&seqs[2]], b"never mind");
        let ended = [
            (0, chunks::LAST),
            (seqs[1], chunks::WHOLE),
            (seqs[2], chunks::ABORT),
        ];
        assert_eq!(ends, ended);
    }

    /// Why: one message is open at a time in a writer log, and nothing else goes while it is
    /// (an event between its parts would end it for every reader); a part with no message
    /// open, or on a producer whose streams are not chunked or are extents, would be read as
    /// something it is not. Each is refused, and the next `flush` says so.
    #[tokio::test]
    async fn a_part_out_of_place_is_refused_and_nothing_of_it_is_sent() {
        let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
        let fresh = |chunked: bool| {
            let mut p = client.producer("s", "w");
            p.set_chunked(chunked);
            p
        };
        type Misuse = (&'static str, fn(&mut Producer));
        let misuse: [Misuse; 8] = [
            ("not chunked", |p| p.set_chunked(false)),
            ("extents", |p| p.set_extents(Some(Default::default()))),
            ("append, none open", |p| p.append(0, b"x")),
            ("commit, none open", |p| p.commit(0, b"x")),
            ("abort, none open", |p| p.abort(0)),
            ("begin twice", |p| p.begin(0, b"x")),
            ("send while open", |p| p.send(0, &[], b"x")),
            ("put while open", |p| p.put(0, b"k", b"x")),
        ];
        for (i, (what, before)) in misuse.into_iter().enumerate() {
            let mut p = fresh(true);
            if i >= 5 {
                p.begin(0, b"open");
            }
            let held = p.events.len();
            before(&mut p);
            if i < 2 {
                p.begin(0, b"x");
            }
            assert_eq!(p.events.len(), held, "{what}: nothing more buffered");
            let e = p.flush().await.expect_err(what).to_string();
            assert!(e.contains("was not sent"), "{what}: {e}");
        }
    }

    fn log(w: u8, epoch: u64) -> LogId {
        LogId {
            stream: "s".into(),
            writer: format!("w{w}"),
            epoch,
        }
    }

    /// What the fold's property found (it failed first): (NameUnread) the cursor names epoch 3
    /// of w1 only, read to its end; a node holds epoch 1 of it, one batch, and fences below 4.
    /// The mark at 3 must not pass over epoch 1, which the cursor reads from its start.
    #[test]
    fn a_fold_names_an_older_epoch_it_never_read_at_its_start() {
        let mut c: Cursor = [(log(1, 3), 0)].into();
        let node: Ends = ([(log(1, 1), (0, 1))].into(), [("w1".to_string(), 4)].into());
        fold(&mut c, "s", &[node]);
        assert_eq!(c, Cursor::from([(log(1, 1), 0), (log(1, 3), FOLDED)]));
    }

    /// A node over TCP for one stream it alone holds: `gone` writer logs (`pod-<n>`, epoch 1)
    /// retention took to 1, `live` ones (`live-<n>`) it holds to 1, and one batch of `pod-new`
    /// holding "after". What it counts: the rounds of `Control::Ends` asked, and the cursors
    /// reads came with.
    async fn fake_node(
        gone: usize,
        live: usize,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<parking_lot::Mutex<Vec<proto::WireCursor>>>,
    ) {
        use crate::proto::{Frame, Member};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let ends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let reads = Arc::new(parking_lot::Mutex::new(vec![]));
        let (e, r) = (ends.clone(), reads.clone());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (e, r) = (e.clone(), r.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let resp =
                            |body: Vec<u8>| Frame::new(Kind::ControlResp, f.req_id, body.into());
                        let json = |r: ControlResp| resp(serde_json::to_vec(&r).unwrap());
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Hello,
                                f.req_id,
                                3u32.to_le_bytes().to_vec().into(),
                            ),
                            _ => match serde_json::from_slice::<Control>(&f.body).unwrap() {
                                Control::Nodes { .. } => {
                                    let m = Member {
                                        id: 0,
                                        domain: String::new(),
                                        addr: String::new(),
                                    };
                                    json(ControlResp::Nodes { nodes: vec![m] })
                                }
                                Control::Ends { .. } => {
                                    e.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                    let ends = (0..gone)
                                        .map(|i| (format!("pod-{i}"), 1, 1, 1))
                                        .chain((0..live).map(|i| (format!("live-{i}"), 1, 0, 1)))
                                        .collect();
                                    json(ControlResp::Ends {
                                        ends,
                                        newest: vec![],
                                    })
                                }
                                Control::ReadCursor { cursor, .. } => {
                                    let first = r.lock().is_empty();
                                    r.lock().push(cursor);
                                    let mut body = vec![];
                                    if first {
                                        let log = LogId {
                                            stream: "s".into(),
                                            writer: "pod-new".into(),
                                            epoch: 1,
                                        };
                                        let b = Batch::encode_keyed(&log, 0, &[(0, b"", b"after")])
                                            .unwrap();
                                        body.extend((b.len() as u32).to_le_bytes());
                                        body.extend_from_slice(&b);
                                    }
                                    Frame::new(Kind::Batches, f.req_id, body.into())
                                }
                                other => panic!("{other:?}"),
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
        (addr, ends, reads)
    }

    /// Why: `poll` forgets what retention took before it reads (`poll_batches`): a round of
    /// `Ends` per node and one more (`Client::rounds`), and no more, then the read, with a
    /// cursor that names none of it, and its events. A reader that forgot nothing was stuck
    /// at the cap (precog#234); one that asked rounds for ever never read.
    #[tokio::test]
    async fn a_poll_forgets_what_retention_took_by_a_round_per_node_and_one_then_reads() {
        let n = FOLD_AT;
        let (addr, ends, reads) = fake_node(n, 0).await;
        let client = Client::connect(&[addr.as_str()], "tok").unwrap();
        let named: Cursor = (0..n)
            .map(|i| {
                (
                    LogId {
                        stream: "s".into(),
                        writer: format!("pod-{i}"),
                        epoch: 1,
                    },
                    1,
                )
            })
            .collect();
        let mut c = client.consumer_at("s", named);
        let poll = tokio::time::timeout(std::time::Duration::from_secs(20), c.poll(1 << 20));
        let evs = poll.await.expect("a poll that ends").unwrap();
        assert_eq!(
            evs.iter().map(|e| &e.payload[..]).collect::<Vec<_>>(),
            [b"after"]
        );
        assert_eq!(
            ends.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "rounds of one node"
        );
        let first = reads.lock()[0].clone();
        assert!(first.is_empty(), "the read named {} logs", first.len());
        assert_eq!(
            c.cursor().keys().map(|l| &l.writer[..]).collect::<Vec<_>>(),
            ["pod-new"]
        );
    }

    /// Why: a node refuses a read whose cursor names more than `MAX_CURSOR_LOGS` writer logs,
    /// and a reader's cursor stays over that while retention has not taken enough of them on
    /// every node (more writers live than the cap, a node behind or down: the cursor-writers
    /// scenario's "a cursor names at most 4096 writer logs: 4160"). Such a read is never sent
    /// (spec/cursor/CursorBound.tla, Hold): the poll gets nothing till a fold takes it under.
    #[tokio::test]
    async fn a_cursor_over_the_cap_is_held_not_sent() {
        let max = crate::proto::MAX_CURSOR_LOGS;
        for n in [max + 1, max] {
            let (addr, _, reads) = fake_node(0, n).await;
            let client = Client::connect(&[addr.as_str()], "tok").unwrap();
            let named: Cursor = (0..n)
                .map(|i| {
                    let log = LogId {
                        stream: "s".into(),
                        writer: format!("live-{i}"),
                        epoch: 1,
                    };
                    (log, 1)
                })
                .collect();
            let mut c = client.consumer_at("s", named);
            let poll = tokio::time::timeout(std::time::Duration::from_secs(20), c.poll(1 << 20));
            poll.await.expect("a poll that ends").unwrap();
            let sent: Vec<usize> = reads.lock().iter().map(|r| r.len()).collect();
            if n > max {
                assert!(sent.is_empty(), "reads sent with cursors of {sent:?} logs");
                assert_eq!(
                    c.cursor().len(),
                    n,
                    "nothing forgotten that retention did not take"
                );
            } else {
                assert!(!sent.is_empty(), "a cursor at the cap is sent");
                assert!(sent.iter().all(|&l| l <= max), "{sent:?}");
            }
        }
    }

    /// Why: a writer that never comes back (a pod renamed on every rollout) is never fenced,
    /// so its log stayed named for good and the cursor passed the cap (precog#234). Once
    /// retention took all of it on every node, by a round of answers per node and one more in
    /// a row (spec/cursor/CursorBound.tla, Forget), it is dropped; a node that never held it
    /// (a node down while the writer wrote) holds nothing of it, and is no reason to keep it.
    /// On one node's word, or fewer rounds, or a batch still held, it is not.
    #[test]
    fn a_log_retention_took_everywhere_is_forgotten_by_a_round_per_node_and_one() {
        let node =
            |t, e| -> Ends { ([(log(1, 1), (t, e))].into(), [("w1".to_string(), 1)].into()) };
        let none: Ends = Default::default();
        let c: Cursor = [(log(1, 1), 3)].into();
        let round = vec![node(3, 3), none.clone()];
        let mut f = c.clone();
        forget(&mut f, &[round.clone(), round.clone(), round.clone()]);
        assert!(f.is_empty(), "{f:?}");
        // no node's answer says nothing is gone
        assert!(gone(&c, &[]).is_empty());
        for rounds in [
            vec![round.clone(), round.clone()],
            vec![round.clone(), vec![node(3, 3), node(2, 3)], round.clone()],
            vec![round.clone(), round.clone(), vec![node(3, 3)]],
        ] {
            let mut f = c.clone();
            forget(&mut f, &rounds);
            assert_eq!(f, c, "{rounds:?}");
        }
        // under the writer's mark the fold has it, not this
        let marked: Cursor = [(log(1, 1), 3), (log(1, 2), FOLDED)].into();
        let mut f = marked.clone();
        forget(&mut f, &[vec![node(3, 3)], vec![node(3, 3)]]);
        assert_eq!(f, marked);
    }

    /// Why: every poll of a reader asks which of its cursor's logs are gone, once per round. A
    /// position names up to `MAX_CURSOR_LOGS` logs, all of one writer after a rollout that
    /// kept its name, and `gone` looked for the writer's mark from each log over every later
    /// one: a first poll from such a position took seconds (the gateway's tail from a
    /// 4,096-log position, 6.5-7.6 s under CI's coverage build). Measured as growth, not
    /// against a clock: 32 times the logs take about 40 times as long (n log n), and took
    /// about 1,000. The bound, 180 (32^1.5), leaves room for a loaded machine, which
    /// preempts the long run more often than the short one.
    #[test]
    fn asking_what_is_gone_of_a_long_cursor_is_not_quadratic() {
        let ask = |n: u64| {
            let c: Cursor = (0..n).map(|e| (log(0, e), 0)).collect();
            let all: Ends = (
                c.keys().map(|l| (l.clone(), (1, 1))).collect(),
                BTreeMap::new(),
            );
            let t = crate::clock::now();
            assert_eq!(gone(&c, &[all.clone(), all]).len() as u64, n);
            crate::clock::now() - t
        };
        // the fastest of three: a pause of the machine is not the code's
        let fastest = |n| ask(n).min(ask(n)).min(ask(n));
        let (small, large) = (fastest(128), fastest(4096));
        assert!(
            large < 180 * small,
            "{small:?} for 128 logs, {large:?} for 4,096"
        );
    }

    proptest! {
        /// Why: an unnamed log is read from each node's trim on, so a forget must drop only a
        /// log, above its writer's mark, that every round says every node trimmed to its end
        /// (ForgetAll, ForgetTaken), by more rounds than nodes (Rounds), change nothing else,
        /// and drop every such log.
        #[test]
        fn a_forget_drops_exactly_what_every_round_says_retention_took(
            named in prop::collection::btree_map((0u8..2, 1u64..5), prop_oneof![0u64..4, Just(FOLDED)], 0..8),
            nodes in 1usize..4,
            rounds in prop::collection::vec(
                prop::collection::vec(
                    prop::collection::btree_map((0u8..2, 1u64..5), (0u64..5, 0u64..5), 0..8),
                    3,
                ),
                0..6,
            ),
        ) {
            let old: Cursor = named.iter().map(|(&(w, e), &s)| (log(w, e), s)).collect();
            let rounds: Vec<Vec<Ends>> = (rounds.iter())
                .map(|r| {
                    (r[..nodes].iter())
                        .map(|m| (m.iter().map(|(&(w, e), &(t, s))| (log(w, e), (t.min(s), s))).collect(), BTreeMap::new()))
                        .collect()
                })
                .collect();
            let mut new = old.clone();
            forget(&mut new, &rounds);
            let mark = |w: &str| old.iter().filter(|x| x.0.writer == w && *x.1 == FOLDED).map(|x| x.0.epoch).max();
            let took = |a: &[Ends], l: &LogId| a.iter().all(|n| n.0.get(l).is_none_or(|&(t, e)| t >= e));
            for (l, &at) in &old {
                let want = at != FOLDED
                    && mark(&l.writer).is_none_or(|m| l.epoch > m)
                    && rounds.len() > nodes
                    && rounds.iter().all(|r| r.len() == nodes)
                    && rounds.iter().all(|r| took(r, l));
                prop_assert_eq!(!new.contains_key(l), want, "{:?} at {}", l, at);
                if !want {
                    prop_assert_eq!(new.get(l), Some(&at));
                }
            }
            prop_assert!(new.keys().all(|l| old.contains_key(l)));
        }
    }

    proptest! {
        /// Why: a fold drops what a cursor says of a writer's older epochs (spec/cursor/
        /// CursorBound.tla, Fold), so it must change where the cursor reads a log only to
        /// "nowhere", and only for an epoch below the one every node fences below (one node's
        /// word, and the others take the older epoch's batch), that the cursor stood at the end
        /// of on every node (one node's end, and an acknowledged batch on the others is passed
        /// over). And it must fold what it may: of a writer it folded, nothing it names under
        /// its mark is at its end, and the old mark is gone. A log retention took to its end
        /// on every node is at its end (TrimDone): named, it would never move (precog#131).
        #[test]
        fn a_fold_reads_on_from_where_the_cursor_stood_but_epochs_read_to_their_end_everywhere(
            named in prop::collection::btree_map((0u8..2, 1u64..7), prop_oneof![0u64..4, Just(FOLDED)], 0..8),
            nodes in prop::collection::vec((
                prop::collection::btree_map((0u8..2, 1u64..7), (0u64..4, 0u64..4), 0..8),
                prop::collection::btree_map(0u8..3, 0u64..8, 0..3),
            ), 0..4),
        ) {
            let old: Cursor = named.iter().map(|(&(w, e), &s)| (log(w, e), s)).collect();
            let answers: Vec<Ends> = (nodes.iter())
                .map(|(ends, newest)| {
                    let ends = ends.iter().map(|(&(w, e), &(t, s))| (log(w, e), (t.min(s), s))).collect();
                    (ends, newest.iter().map(|(&w, &e)| (format!("w{w}"), e)).collect())
                })
                .collect();
            let mut new = old.clone();
            fold(&mut new, "s", &answers);
            let fence = |w: &str| (answers.iter().map(|a| a.1.get(w).copied().unwrap_or(0)).min())
                .filter(|_| !answers.is_empty())
                .unwrap_or(0);
            // at its end on every node, from `at`
            let past = |l: &LogId, at: u64| answers.iter().all(|a| a.0.get(l).is_none_or(|&(t, e)| at.max(t) >= e));
            for w in 0..2u8 {
                for e in 0..8 {
                    let l = log(w, e);
                    let (was, is) = (position(&old, &l).unwrap_or(0), position(&new, &l).unwrap_or(0));
                    if was != is {
                        prop_assert_eq!(is, FOLDED, "{:?}: {} to {}", l, was, is);
                        prop_assert!(e < fence(&l.writer), "{:?} is not fenced on every node", l);
                        prop_assert!(was == FOLDED || past(&l, was), "{:?} at {}: not at its end", l, was);
                    }
                }
                let of = |c: &Cursor| c.iter().filter(|x| x.0.writer == format!("w{w}")).map(|(l, &s)| (l.epoch, s)).collect::<Vec<_>>();
                let marks = |c: &Cursor| of(c).into_iter().filter(|x| x.1 == FOLDED).map(|x| x.0).collect::<Vec<_>>();
                if of(&new) != of(&old) {
                    let (was, is) = (marks(&old), marks(&new));
                    prop_assert!(!is.is_empty() && is.len() <= was.len().max(1), "{:?} to {:?}", was, is);
                    let mark = is.iter().copied().filter(|&e| e < fence(&format!("w{w}"))).max();
                    for (e, s) in of(&new).into_iter().filter(|x| Some(x.0) < mark) {
                        prop_assert!(!past(&log(w, e), s), "w{} epoch {} at its end, still named", w, e);
                    }
                }
            }
        }

        /// Why: a cursor over what a node takes is refused every read, and grows no more, so a
        /// fold tried again only once it is longer was never tried again (one node down at the
        /// fold near the cap, a group's cursor over it): near the cap a fold is tried before
        /// every read, at most once a second, and below it once the cursor is longer. A cursor
        /// up to half the cap costs no fold request until it is longer, and is never held back;
        /// a read carries at most a quarter of the cap more logs than the last fold left; and a
        /// fold a node held up is tried again sooner than one every node answered.
        #[test]
        fn a_fold_is_tried_again_near_and_over_the_cap(len in 0usize..10_000, folded: bool) {
            use crate::proto::MAX_CURSOR_LOGS;
            let now = crate::clock::now();
            let (at, after) = next_fold(len, folded, now);
            prop_assert!(at < MAX_CURSOR_LOGS, "past the cap: {}", at);
            prop_assert!(at <= len + MAX_CURSOR_LOGS / 4, "{} logs from {} before a fold", at, len);
            if len <= MAX_CURSOR_LOGS / 2 {
                prop_assert!(at > len && after == now, "{} from {}", at, len);
            }
            if len >= FOLD_NEAR {
                prop_assert!(at <= len && after == now + FOLD_RETRY);
            } else {
                prop_assert!(at > len && after == now);
            }
            if len < MAX_CURSOR_LOGS / 2 {
                let (held, _) = next_fold(len, false, now);
                let (answered, _) = next_fold(len, true, now);
                prop_assert!(held < answered, "a node down: {}, every node: {}", held, answered);
            }
        }

        /// Why: a producer sends to the stream's first node, so the append costs no hop and a
        /// stream's producers meet one dedup index; it must notice when that is no longer
        /// where its appends are taken (the node is down, or the stream moved off it), and
        /// nodes that do not say where a stream is must be written to as before.
        #[test]
        fn a_producer_s_home_is_the_stream_s_first_node_until_another_takes_its_appends(
            its in prop::collection::vec((0usize..8, 0u32..32), 0..4), hashed in 0usize..8,
            answered in 0usize..8, holders: u32, says: bool,
        ) {
            let to = home(if says { Ok(its.clone()) } else { Err(anyhow::anyhow!("old")) }, hashed);
            match its.first().filter(|_| says) {
                Some(first) => prop_assert_eq!(to, *first),
                None => prop_assert_eq!(to, (hashed, u32::MAX)),
            }
            let elsewhere = answered != to.0;
            let not_a_holder = to.1 < 32 && holders >> to.1 & 1 == 0;
            prop_assert_eq!(moved(to, answered, holders), elsewhere || not_a_holder);
        }

        /// Why: an append and its twins go to the stream's nodes, in their order: a twin
        /// at a node that does not hold the stream is passed on. Nodes that do not say where
        /// a stream is are all tried, from the hashed one, as before.
        #[test]
        fn an_append_is_hedged_among_the_stream_s_nodes_or_all_if_none_say(
            its in prop::collection::btree_set(0usize..8, 0..4), n in 1usize..8, hashed in 0usize..8,
        ) {
            let its: Vec<(usize, u32)> = its.into_iter().filter(|&i| i < n).map(|i| (i, i as u32)).collect();
            let order = tries(&its, hashed % n, n);
            let want: Vec<usize> = match its.is_empty() {
                true => (0..n).map(|i| (hashed % n + i) % n).collect(),
                false => its.iter().map(|m| m.0).collect(),
            };
            prop_assert_eq!(order.to_vec(), want);
        }

        /// Why: a reader is caught up only when none of the stream's nodes has more, so it
        /// must ask each of them once, and the one it last read from first (it has the next
        /// batch more often than not); nodes that do not say are all asked, as before.
        #[test]
        fn a_reader_asks_each_of_the_stream_s_nodes_once_from_the_one_it_last_read(
            its in prop::collection::btree_set(0usize..8, 0..5), n in 1usize..8, last in 0usize..8, says: bool,
        ) {
            let its: Vec<(usize, u32)> = its.into_iter().map(|i| (i, i as u32)).collect();
            let got = readers(if says { Ok(its.clone()) } else { Err(anyhow::anyhow!("old")) }, n, last);
            let want: Vec<usize> = if says { its.iter().map(|n| n.0).collect() } else { (0..n).collect() };
            let mut sorted = got.clone();
            sorted.sort();
            prop_assert_eq!(&sorted, &want);
            if want.contains(&last) {
                prop_assert_eq!(got[0], last);
            } else {
                prop_assert_eq!(&got, &want);
            }
        }
    }
}

/// The SDK's `Standby` against a node that keeps a dedup index, as the node does
/// (crates/models/src/ab_dedup.rs): rules Keep, Retry and FillSettles at the client.
#[cfg(test)]
mod model_standby {
    use super::*;
    use crate::proto::{Ack, AckStatus, Frame, Member};
    use std::sync::atomic::{AtomicBool, Ordering};

    /// What the fake node saw: the shadows it answered, and each append's batch and copies.
    #[derive(Default)]
    struct Seen {
        shadows: usize,
        appends: Vec<Bytes>,
        copies: Vec<u8>,
    }

    /// A node of protocol 3 holding `stored` ids of stream "s": it answers a shadow with the
    /// hashes it holds no copy of, stores an append's keys, and acknowledges it, or answers
    /// `Unknown` (fewer copies than asked) while `refuse` is set.
    async fn node(
        stored: &[&[u8]],
        refuse: Arc<AtomicBool>,
    ) -> (String, Arc<parking_lot::Mutex<Seen>>) {
        node_saying(stored, refuse, true).await
    }

    /// `node`, naming itself as the stream's node or (`placed` false) none, as a cluster does
    /// before it knows the stream's members.
    async fn node_saying(
        stored: &[&[u8]],
        refuse: Arc<AtomicBool>,
        placed: bool,
    ) -> (String, Arc<parking_lot::Mutex<Seen>>) {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let index: std::collections::HashSet<u64> = (stored.iter())
            .map(|id| proto::dedup_digest("s", &dedup_key(id)))
            .collect();
        let index = Arc::new(parking_lot::Mutex::new(index));
        let seen = Arc::new(parking_lot::Mutex::new(Seen::default()));
        let s = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (index, s, refuse) = (index.clone(), s.clone(), refuse.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => {
                                Frame::new(Kind::Ack, f.req_id, 3u32.to_le_bytes().to_vec().into())
                            }
                            Kind::Control => {
                                let m = Member {
                                    id: 0,
                                    domain: String::new(),
                                    addr: String::new(),
                                };
                                let nodes = if placed { vec![m] } else { vec![] };
                                let r = ControlResp::Nodes { nodes };
                                Frame::new(
                                    Kind::ControlResp,
                                    f.req_id,
                                    serde_json::to_vec(&r).unwrap().into(),
                                )
                            }
                            Kind::Shadow => {
                                s.lock().shadows += 1;
                                let (_, hs) = proto::decode_shadow(&f.body).unwrap();
                                let want: Vec<u64> = (hs.into_iter())
                                    .filter(|h| !index.lock().contains(h))
                                    .collect();
                                Frame::new(Kind::Want, f.req_id, proto::encode_want(&want))
                            }
                            _ => {
                                let (copies, batch) = proto::decode_append(f.body.clone()).unwrap();
                                s.lock().appends.push(batch.clone());
                                s.lock().copies.push(copies);
                                let b = Batch::parse(batch.clone()).unwrap();
                                let refused = refuse.load(Ordering::SeqCst);
                                if !refused {
                                    for k in b.keys().flatten() {
                                        index.lock().insert(proto::dedup_digest("s", k));
                                    }
                                }
                                let status = if refused {
                                    AckStatus::Unknown
                                } else {
                                    AckStatus::Ok
                                };
                                let ack = Ack {
                                    status,
                                    copies: 2,
                                    nodes: 1,
                                    crc: proto::batch_crc(&batch),
                                };
                                Frame::new(Kind::Ack, f.req_id, ack.encode())
                            }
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
        (addr, seen)
    }

    /// Why: a fill asks for as many copies as the stream's nodes say, two at most, as a
    /// producer's append does: a node refuses an append asking more copies than the stream has
    /// nodes, so a standby of a stream kept on one node, by a client of several, asked two and
    /// could never fill (its events held for good, rule Keep).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_standby_fills_with_the_copies_its_stream_s_nodes_say() {
        let (addr, seen) = node(&[], Arc::new(AtomicBool::new(false))).await;
        let mut c = Client::connect(&[addr, "tcp://127.0.0.1:1".into()], "t").unwrap();
        c.set_append_window(0).unwrap();
        let mut b = c.standby("s", "b");
        b.send(0, b"e0", &[0]).unwrap();
        assert_eq!(b.flush().await.unwrap(), 1);
        let copies = seen.lock().copies.clone();
        assert!(
            !copies.is_empty() && copies.iter().all(|&c| c == 1),
            "{copies:?}"
        );
    }

    /// Why: a stream's nodes not named yet (an empty answer) say nothing of its copies: a fill
    /// asks as many as the client's nodes, two at most, as a producer does, never none, which
    /// would settle a fill no node keeps (FillSettles).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_standby_of_a_stream_no_node_names_yet_fills_with_the_client_s_copies() {
        let (addr, seen) = node_saying(&[], Arc::new(AtomicBool::new(false)), false).await;
        let mut c = Client::connect(&[addr, "tcp://127.0.0.1:1".into()], "t").unwrap();
        c.set_append_window(0).unwrap();
        let mut b = c.standby("s", "b");
        b.send(0, b"e0", &[0]).unwrap();
        let _ = b.flush().await;
        let copies = seen.lock().copies.clone();
        assert!(
            !copies.is_empty() && copies.iter().all(|&c| c == 2),
            "{copies:?}"
        );
    }

    /// Why: a standby sends its events' hashes and its payloads only of what the node wants
    /// (`Union`, `Once`): it holds each event until it is settled (Keep), fills only what no copy
    /// holds, in sequence, and lets go of the rest; a fill whose outcome is unknown is sent
    /// again byte for byte, and its events never shadowed again (FillSettles), however many
    /// flushes it takes (Retry).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_standby_holds_until_settled_and_sends_an_unknown_fill_again_as_it_was() {
        let refuse = Arc::new(AtomicBool::new(false));
        let (addr, seen) = node(&[b"e0", b"e1"], refuse.clone()).await;
        let mut c = Client::connect(&[addr], "t").unwrap();
        c.set_append_window(0).unwrap();
        c.set_append_deadline(std::time::Duration::from_millis(300))
            .unwrap();
        let mut b = c.standby("s", "b");
        for e in 0..4u8 {
            b.send(u64::from(e), format!("e{e}").as_bytes(), &[e])
                .unwrap();
        }
        assert_eq!(b.held(), 4);
        assert_eq!(b.flush().await.unwrap(), 2, "e2 and e3: no copy holds them");
        assert_eq!(b.held(), 0);
        let keys = |batch: &Bytes| {
            let b = Batch::parse(batch.clone()).unwrap();
            let mut ks: Vec<Vec<u8>> = b.keys().flatten().map(|k| k.to_vec()).collect();
            ks.sort();
            (b.id.first_seq, ks)
        };
        let mut want = vec![dedup_key(b"e2"), dedup_key(b"e3")];
        want.sort();
        assert_eq!(keys(&seen.lock().appends[0]), (0, want));
        // a fill the node does not acknowledge: held, and sent again as it was
        b.send(5, b"e5", &[5]).unwrap();
        refuse.store(true, Ordering::SeqCst);
        assert!(b.flush().await.is_err());
        assert_eq!(b.held(), 1);
        refuse.store(false, Ordering::SeqCst);
        assert_eq!(b.flush().await.unwrap(), 0, "the fill again, not a new one");
        assert_eq!(b.held(), 0);
        let s = seen.lock();
        assert_eq!(s.shadows, 2, "no shadow of a filled event");
        let fills: Vec<&Bytes> = s.appends.iter().skip(1).collect();
        assert!(
            fills.len() >= 2 && fills.iter().all(|f| *f == fills[0]),
            "byte for byte"
        );
        assert_eq!(
            keys(fills[0]),
            (2, vec![dedup_key(b"e5")]),
            "after the first fill's 2"
        );
        drop(s);
        assert!(b.send(0, b"", b"x").is_err());
    }
}
