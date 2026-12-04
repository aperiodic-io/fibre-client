//! Client: any node accepts any append. A `Writer` owns one writer log
//! `(stream, writer, epoch)` and assigns sequence numbers itself, so retrying
//! the *same bytes* on another node after a timeout is always safe: the mesh
//! either already has them (Duplicate) or stores them now.

use crate::proto::*;
use crate::rpc::RpcClient;
use crate::transport::Addr;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures::StreamExt;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// The node a request that starts at node `start` of `n` asks `i`-th: `start`, then each
/// other node once.
fn turn(start: usize, i: usize, n: usize) -> usize {
    (start + i) % n
}

/// A node the client reaches: its address and the connection to it, dialled by one request
/// at a time, and left alone for a moment once it fails (as a node's peer, `node/peer.rs`).
struct Link {
    addr: Addr,
    conn: parking_lot::Mutex<Option<Arc<RpcClient>>>,
    connecting: tokio::sync::Mutex<()>,
    down_until: parking_lot::Mutex<Option<tokio::time::Instant>>,
    /// The smoothed round trip of the appends it answered, in µs (`Link::hedge`).
    srtt_us: std::sync::atomic::AtomicU64,
    /// Appends waiting for its next frame, and how many frames are unanswered (`append`).
    waiting: parking_lot::Mutex<(Vec<Waiting>, usize)>,
}

/// An append waiting for its frame: its body (`encode_append`), and where its answer goes.
type Waiting = (Bytes, tokio::sync::oneshot::Sender<Result<Frame>>);

/// How long a node that failed is not asked (`Link::down_until`).
const DOWN: Duration = Duration::from_millis(250);

impl Link {
    fn new(addr: Addr) -> Arc<Link> {
        Arc::new(Link {
            addr,
            conn: Default::default(),
            connecting: Default::default(),
            down_until: Default::default(),
            srtt_us: Default::default(),
            waiting: Default::default(),
        })
    }

    /// Whether a request that may go to any node passes this one over: it failed a moment
    /// ago (`DOWN`), or since then another request dials it. A frozen node takes the dial and
    /// answers nothing, and requests queued behind one dial after another would each wait a
    /// timeout per request before it.
    fn passed_over(&self) -> bool {
        let failed = *self.down_until.lock();
        failed.is_some_and(|t| crate::clock::now() < t || self.connecting.try_lock().is_err())
    }

    /// The connection to the node, dialled if there is none, by one request at a time; a
    /// dial that fails marks the node down (`passed_over`). With `once`, a request that
    /// waited for another's dial that failed is told so, not left to dial again: the attempts
    /// an append left behind at a frozen node (`attempt`) would dial it one after another. A
    /// request that names the node dials it (a node just restarted answers it).
    async fn conn(&self, token: &str, timeout: Duration, once: bool) -> Result<Arc<RpcClient>> {
        let live = || self.conn.lock().clone().filter(|c| !c.is_closed());
        if let Some(c) = live() {
            return Ok(c);
        }
        let failed = *self.down_until.lock();
        let _g = self.connecting.lock().await;
        if let Some(c) = live() {
            return Ok(c);
        }
        // (or one whose task first ran after such a dial: the node is down now)
        let down = *self.down_until.lock();
        if once && (down != failed || down.is_some_and(|t| crate::clock::now() < t)) {
            bail!("{} failed to dial", self.addr);
        }
        let dialled = dial(&self.addr, token, timeout).await;
        match &dialled {
            Ok(c) => {
                *self.conn.lock() = Some(c.clone());
                *self.down_until.lock() = None;
            }
            Err(_) => *self.down_until.lock() = Some(crate::clock::now() + DOWN),
        }
        dialled
    }

    /// An append's answer from the node over `c`: in the next `Kind::AppendMany` frame to it,
    /// with every append waiting when that frame goes, at most `window` frames unanswered
    /// (crates/models/src/append_many.rs); alone, as an `Append`, with a window of 0.
    async fn append(
        self: &Arc<Self>,
        c: &Arc<RpcClient>,
        body: Bytes,
        window: usize,
        timeout: Duration,
    ) -> Result<Frame> {
        if window == 0 {
            let t = crate::rpc::deadline(timeout, body.len());
            return self.timed(c, Kind::Append, body, t).await;
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let start = {
            let mut g = self.waiting.lock();
            g.0.push((body, tx));
            let start = g.1 < window;
            g.1 += start as usize;
            start
        };
        if start {
            let (link, c) = (self.clone(), c.clone());
            tokio::spawn(async move { link.send_waiting(c, timeout).await });
        }
        rx.await.context("the frame to the node was dropped")?
    }

    /// Sends the node what waits for it, a frame at a time, until nothing does: a frame of one
    /// as an `Append`.
    async fn send_waiting(&self, c: Arc<RpcClient>, timeout: Duration) {
        loop {
            let group: Vec<Waiting> = {
                let mut g = self.waiting.lock();
                if g.0.is_empty() {
                    g.1 -= 1;
                    return;
                }
                // (as many as a frame holds, of its bytes and its parts, and at least one)
                let (mut n, mut bytes) = (1, 4 + g.0[0].0.len());
                while n < g.0.len().min(MAX_PARTS_PER_FRAME)
                    && bytes + 4 + g.0[n].0.len() <= MAX_FRAME_BYTES - 1024
                {
                    bytes += 4 + g.0[n].0.len();
                    n += 1;
                }
                g.0.drain(..n).collect()
            };
            // (the connection the node has now: the one this began on may have closed, and the
            // appends waiting since came over the next)
            let live = self.conn.lock().clone().filter(|x| !x.is_closed());
            let c = live.unwrap_or_else(|| c.clone());
            let (kind, body) = match &group[..] {
                [(one, _)] => (Kind::Append, one.clone()),
                _ => {
                    let parts: Vec<Bytes> = group.iter().map(|(b, _)| b.clone()).collect();
                    (Kind::AppendMany, encode_append_many(&parts))
                }
            };
            let t = crate::rpc::deadline(timeout, body.len());
            let answer = self.timed(&c, kind, body, t).await;
            // ack i is append i's, and an answer that is not one ack each fails them all (the
            // model's `ack_per_batch`): each is then retried on its own (`MeshClient::append`)
            let acks = match (kind, answer) {
                (Kind::Append, a) => a.map(|f| vec![f]),
                (_, a) => a.and_then(RpcClient::answer).and_then(|f| {
                    let acks = decode_acks(f.body, group.len())?;
                    Ok(acks
                        .iter()
                        .map(|a| Frame::new(Kind::Ack, f.req_id, a.encode()))
                        .collect())
                }),
            };
            match acks {
                Ok(acks) => {
                    for ((_, tx), a) in group.into_iter().zip(acks) {
                        let _ = tx.send(Ok(a));
                    }
                }
                Err(e) => {
                    for (_, tx) in group {
                        let _ = tx.send(Err(anyhow::anyhow!("{e:#}")));
                    }
                }
            }
        }
    }

    /// A request over `c` and its answer as the node gave it, a refusal (`Kind::Error`)
    /// included. An error is a node that did not answer: its connection is dropped if it
    /// closed or nothing came over it for the whole timeout (a frozen node), and the node is
    /// marked down (`passed_over`).
    async fn ask(&self, c: &Arc<RpcClient>, kind: Kind, body: Bytes, t: Duration) -> Result<Frame> {
        let heard = c.heard();
        let r = c.raw(kind, body, t).await;
        if r.is_err() && (c.is_closed() || c.heard() == heard) {
            let mut g = self.conn.lock();
            if g.as_ref().is_some_and(|x| Arc::ptr_eq(x, c)) {
                *g = None;
                *self.down_until.lock() = Some(crate::clock::now() + DOWN);
            }
        }
        r
    }

    /// How long an append of `bytes` waits for this node before it is sent to the next one
    /// too: four of the node's round trips, at least `floor`, and its bytes on top
    /// (`rpc::deadline`). A node that is slow, but answers, is learnt to be so, and is not
    /// sent every append's twin; a node that does not answer is learnt nothing of.
    fn hedge(&self, floor: Duration, bytes: usize) -> Duration {
        let srtt = Duration::from_micros(4 * self.srtt_us.load(Ordering::Relaxed));
        crate::rpc::deadline(floor.max(srtt), bytes)
    }

    /// `ask` of an append or a frame of them, its answer's round trip learnt (`answered_in`):
    /// from when it is sent, not from when an append joined the queue for its frame.
    async fn timed(
        &self,
        c: &Arc<RpcClient>,
        kind: Kind,
        body: Bytes,
        t: Duration,
    ) -> Result<Frame> {
        let sent = crate::clock::now();
        let r = self.ask(c, kind, body, t).await;
        if r.is_ok() {
            self.answered_in(crate::clock::now() - sent);
        }
        r
    }

    /// An append answered in `rtt` (`hedge`): an average that moves an eighth of the way.
    fn answered_in(&self, rtt: Duration) {
        let us = rtt.as_micros() as u64;
        let old = self.srtt_us.load(Ordering::Relaxed);
        let new = if old == 0 { us } else { old - old / 8 + us / 8 };
        self.srtt_us.store(new, Ordering::Relaxed);
    }
}

/// A new connection to the node at `addr`, past its hello; refused if its answer says a peer
/// protocol below this one's (`peer_protocol`).
async fn dial(addr: &Addr, token: &str, timeout: Duration) -> Result<Arc<RpcClient>> {
    let c = crate::transport::connect(addr, timeout).await?;
    let hello = Hello {
        token: token.into(),
        node_id: None,
        incarnation: None,
    };
    let hello = Bytes::from(serde_json::to_vec(&hello)?);
    let speaks = c.call(Kind::Hello, hello, timeout).await?;
    peer_protocol(&speaks.body).with_context(|| format!("{addr}"))?;
    Ok(Arc::new(c))
}

/// One attempt of an append at a node (`MeshClient::append`): Err if it was not sent (the
/// node passed over, or not reached), else the node's answer. It runs to its end in a task
/// of its own, even once another node settled the append: a node that does not answer is
/// marked down by it (`Link::ask`), and a late answer tells the link its round trip.
async fn attempt(
    link: Arc<Link>,
    token: String,
    timeout: Duration,
    body: Bytes,
    window: usize,
) -> std::result::Result<Result<Frame>, anyhow::Error> {
    let c = link.conn(&token, timeout, true).await?;
    let r = link.append(&c, body, window, timeout).await;
    Ok(r.and_then(RpcClient::answer))
}

pub struct MeshClient {
    /// The nodes the client was given, then those it learned of (`nodes_of`): a node keeps
    /// its index.
    links: parking_lot::RwLock<Vec<Arc<Link>>>,
    token: String,
    /// A request is given this, and its bytes at 4 MB/s on top (`rpc::deadline`), as a node
    /// gives its peers.
    pub rpc_timeout: Duration,
    /// Total time an append keeps retrying across nodes.
    pub append_deadline: Duration,
    /// An append not answered within this, or four times its node's round trip if longer, is
    /// sent to the next node too (`append`).
    pub hedge_after: Duration,
    /// `Kind::AppendMany` frames a node may have unanswered: the appends waiting for it
    /// meanwhile go together in the next (`Link::append`). 0: each append alone, as an
    /// `Append`, as to a node whose hello says no protocol.
    pub append_window: usize,
}

#[derive(Debug, Clone)]
pub struct Receipt {
    pub ack: Ack,
    pub node: usize,
    pub attempts: u32,
}

impl MeshClient {
    pub fn new(nodes: Vec<Addr>, token: String) -> Result<Arc<MeshClient>> {
        anyhow::ensure!(!nodes.is_empty(), "no nodes");
        Ok(Arc::new(MeshClient {
            links: parking_lot::RwLock::new(nodes.into_iter().map(Link::new).collect()),
            token,
            rpc_timeout: Duration::from_millis(1500),
            append_deadline: Duration::from_secs(30),
            hedge_after: Duration::from_millis(25),
            append_window: 8,
        }))
    }

    pub fn node_count(&self) -> usize {
        self.links.read().len()
    }

    /// The index of the node at `addr`: one the client has, or a new one.
    fn node_at(&self, addr: Addr) -> usize {
        let mut links = self.links.write();
        let at = links.iter().position(|l| l.addr == addr);
        at.unwrap_or_else(|| {
            links.push(Link::new(addr));
            links.len() - 1
        })
    }

    /// The stream's nodes, in the order a request for it tries them, as the first node that
    /// answers has them (`Control::Nodes`), from `start` round-robin: each one's index here
    /// and its id. A request sent to one of them is answered by it, not passed on: an append
    /// costs no hop, and two answers are two nodes' (`Client::end`). The client learns of
    /// nodes it was not given this way. An error: no node answered, or the nodes are of a
    /// version that does not say.
    pub async fn nodes_of(&self, stream: &str, start: usize) -> Result<Vec<(usize, u32)>> {
        Ok(self.nodes_and_dedup(stream, start).await?.0)
    }

    /// `nodes_of`, and the nodes' dedup window and cap (`ControlResp::Nodes::dedup`).
    pub async fn nodes_and_dedup(
        &self,
        stream: &str,
        start: usize,
    ) -> Result<(Vec<(usize, u32)>, Option<(u64, u64)>)> {
        let q = Control::Nodes {
            stream: stream.into(),
        };
        let n = self.node_count();
        let mut last = anyhow::anyhow!("no nodes");
        for i in 0..n {
            let asked = turn(start, i, n);
            match self.control(asked, &q).await {
                Ok(ControlResp::Nodes { nodes, dedup }) => {
                    let at = |m: &Member| match m.addr.is_empty() {
                        true => Ok(asked), // (the node itself, under its config's list)
                        false => m.addr.parse().map(|a| self.node_at(a)),
                    };
                    let nodes = nodes.iter().map(|m| Ok((at(m)?, m.id)));
                    return Ok((nodes.collect::<Result<_>>()?, dedup));
                }
                r => last = r.map_or_else(|e| e, |r| anyhow::anyhow!("unexpected {r:?}")),
            }
        }
        Err(last.context(format!("no node says where stream {stream:?} is")))
    }

    /// Every stream with `prefix` that holds something, in order (`Control::Streams`, paged
    /// through), as the first node that answers from `start` has them.
    pub async fn streams(&self, prefix: &str, start: usize) -> Result<Vec<String>> {
        let (mut all, mut after) = (vec![], String::new());
        loop {
            let q = Control::Streams {
                prefix: prefix.into(),
                after: after.clone(),
                limit: 1000,
                local: false,
            };
            let n = self.node_count();
            // (the first node's reason: a node that answered says why there is no list, a
            // node that is down only that it is down)
            let mut why = None;
            let mut page = None;
            for i in 0..n {
                match self.control(turn(start, i, n), &q).await {
                    Ok(ControlResp::Streams { names, more }) => {
                        page = Some((names, more));
                        break;
                    }
                    r => {
                        let e = r.map_or_else(|e| e, |r| anyhow::anyhow!("unexpected {r:?}"));
                        why.get_or_insert(e);
                    }
                }
            }
            let Some((names, more)) = page else {
                let why = why.unwrap_or_else(|| anyhow::anyhow!("no nodes"));
                return Err(why.context(format!("no node lists the streams of {prefix:?}")));
            };
            after = names.last().cloned().unwrap_or(after);
            all.extend(names);
            if !more {
                return Ok(all);
            }
        }
    }

    /// What the streams with `prefix` hold on each node, and how many hold something
    /// (`Control::Stored`), by node; None for a node that did not say (down, or the token does
    /// not read the prefix).
    pub async fn stored(&self, prefix: &str) -> Vec<Option<(u64, u64)>> {
        let q = Control::Stored {
            prefix: prefix.into(),
        };
        let asked = (0..self.node_count()).map(|i| self.control(i, &q));
        let said = futures::future::join_all(asked).await;
        let stored = |r| match r {
            Ok(ControlResp::Stored { streams, bytes }) => Some((streams, bytes)),
            _ => None,
        };
        said.into_iter().map(stored).collect()
    }

    /// A request to one node and its answer as the node gave it, a refusal (`Kind::Error`)
    /// included: for a caller that passes the answer on (`gateway`). An error is a node that
    /// did not answer (`Link::ask`).
    pub async fn raw(&self, node: usize, kind: Kind, body: Bytes) -> Result<Frame> {
        let c = self.link(node).await?;
        // (a request's bytes: an answer's size is not known here)
        let t = crate::rpc::deadline(self.rpc_timeout, body.len());
        let link = self.links.read()[node].clone();
        link.ask(&c, kind, body, t).await
    }

    /// A new connection to node `i`, past its hello.
    async fn dial(&self, i: usize) -> Result<Arc<RpcClient>> {
        let addr = self.links.read()[i].addr.clone();
        dial(&addr, &self.token, self.rpc_timeout).await
    }

    /// The connection to node `i` (`Link::conn`).
    async fn link(&self, i: usize) -> Result<Arc<RpcClient>> {
        let link = self.links.read()[i].clone();
        link.conn(&self.token, self.rpc_timeout, false).await
    }

    /// A request that must be applied at most once (a delete: each application forgets the
    /// writers there are then, so one sent again after it was applied also forgets a writer
    /// that started in between: an earlier change), to the first node from `start` that takes the
    /// dial, and that node's answer with its index. A node that cannot be dialled was sent
    /// nothing, and the next one is tried; one that was sent the request and did not answer
    /// may have applied it, and no other is asked: the outcome is unknown (fiber-models
    /// `deletes/Asked`, rule Once).
    pub async fn once(&self, start: usize, kind: Kind, body: Bytes) -> Result<(usize, Frame)> {
        let n = self.node_count();
        let mut last = None;
        for i in 0..n {
            let node = turn(start, i, n);
            if let Err(e) = self.link(node).await {
                last = Some(e);
                continue;
            }
            let r = self.raw(node, kind, body).await;
            return r.map(|f| (node, f)).with_context(|| {
                format!("outcome unknown: node {node} was sent the request and did not answer")
            });
        }
        Err(last
            .expect("at least one node")
            .context("no node took the dial"))
    }

    /// Opens a feed on node `node` over a connection of its own (`sub`: an encoded
    /// `Subscribe`), and returns the connection with the node's frames: the feed ends on the
    /// node when the connection is dropped.
    pub async fn feed(
        &self,
        node: usize,
        sub: Bytes,
    ) -> Result<(Arc<RpcClient>, tokio::sync::mpsc::Receiver<Frame>)> {
        let c = self.dial(node).await?;
        let rx = c.subscribe(Kind::Subscribe, sub, 4).await?;
        Ok((c, rx))
    }

    pub async fn call(&self, node: usize, kind: Kind, body: Bytes) -> Result<Frame> {
        RpcClient::answer(self.raw(node, kind, body).await?)
    }

    pub async fn control(&self, node: usize, c: &Control) -> Result<ControlResp> {
        let f = self
            .call(node, Kind::Control, Bytes::from(serde_json::to_vec(c)?))
            .await?;
        anyhow::ensure!(f.kind == Kind::ControlResp, "unexpected {:?}", f.kind);
        ControlResp::decode(&f.body)
    }

    /// Appends pre-encoded batch bytes, starting at `preferred` node and failing over
    /// round-robin on transport errors, timeouts or `Unknown` outcomes until
    /// `append_deadline`. A node that has not answered within its `Link::hedge` is sent the
    /// same bytes' twin at the next node, and the first answer that settles the append is
    /// taken (client/MC_hedge, rule `same_bytes`; the mesh stores and acknowledges the batch
    /// once however many nodes are sent it: mesh/MC_append_hedged). `Refused` (a conflict, a
    /// rejection) says that nothing of the batch is stored, so it is said only once no other
    /// attempt is in flight (rule `waits_for_flight`) and none could have stored it: after a
    /// node that answered `Unknown`, or one that was sent the batch and did not answer, a
    /// rejection is an outcome unknown (rule `unknown_after_silence`).
    pub async fn append(&self, preferred: usize, batch: &Bytes, copies: u8) -> Result<Receipt> {
        let n = self.node_count();
        let order: Vec<usize> = (0..n).map(|i| turn(preferred, i, n)).collect();
        self.append_to(&order, batch, copies).await
    }

    /// `append`, hedged among `nodes` in turn (a stream's nodes, as `nodes_of` gives them: a
    /// twin at a node that does not hold the stream is passed on to the slow ones it was sent
    /// for), and failed over to the client's other nodes once none of `nodes` is in flight.
    pub async fn append_to(&self, nodes: &[usize], batch: &Bytes, copies: u8) -> Result<Receipt> {
        let n = self.node_count();
        let rest = (0..n).filter(|i| !nodes.contains(i));
        let order: Vec<usize> = nodes.iter().copied().chain(rest).collect();
        let body = encode_append(copies, batch);
        let start = crate::clock::now();
        let mut next = 0;
        let mut attempts = 0;
        let mut last_err = String::new();
        let mut unknown = false;
        let mut refused = None;
        // a node of a peer protocol no release kept speaks: it was sent nothing, and is the
        // answer only once nothing else may have stored the batch
        let mut old: Option<anyhow::Error> = None;
        // the attempts in flight, each at its node, and when the newest one is hedged
        let (mut flying, mut busy) = (futures::stream::FuturesUnordered::new(), vec![]);
        let mut hedge = None;
        loop {
            let now = crate::clock::now();
            let stop = refused.is_some() || old.is_some();
            if stop {
                hedge = None; // (the attempts in flight are waited for: no deadline to spin on)
            } else if flying.is_empty() || hedge.is_some_and(|t| now >= t) {
                hedge = None;
                // the next node not passed over and not sent it yet: a hedge's of `nodes`
                let pool = match flying.is_empty() {
                    true => &order[..],
                    false => &order[..nodes.len()],
                };
                for _ in 0..pool.len() {
                    let i = pool[next % pool.len()];
                    next += 1;
                    if busy.contains(&i) {
                        continue;
                    }
                    attempts += 1;
                    let link = self.links.read()[i].clone();
                    if link.passed_over() {
                        last_err = format!("node {i} marked down");
                        continue;
                    }
                    hedge = Some(now + link.hedge(self.hedge_after, body.len()));
                    let (token, t, w) = (self.token.clone(), self.rpc_timeout, self.append_window);
                    let a = attempt(link, token, t, body.clone(), w);
                    let a = tokio::spawn(a);
                    flying.push(async move { (i, a.await) });
                    busy.push(i);
                    break;
                }
            }
            if flying.is_empty() {
                if crate::clock::now() - start > self.append_deadline {
                    bail!("append outcome unknown after {attempts} attempts: {last_err}");
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            let (i, r) = match hedge {
                Some(t) => tokio::select! {
                    r = flying.next() => r,
                    _ = tokio::time::sleep_until(t) => continue,
                },
                None => flying.next().await,
            }
            .expect("an attempt in flight");
            busy.retain(|&b| b != i);
            let r = r.unwrap_or_else(|e| Ok(Err(e.into())));
            match r.map(|f| f.and_then(|f| crate::proto::parse_frame_ack(&f))) {
                // a deployment to fix, not a node to fail over from
                Err(e) if e.root_cause().is::<OldProtocol>() => old = Some(e),
                // (a node that cannot be reached was not sent the batch)
                Err(e) => last_err = e.to_string(),
                Ok(Ok(ack)) if ack.is_success() => {
                    return Ok(Receipt {
                        ack,
                        node: i,
                        attempts,
                    });
                }
                Ok(Ok(ack)) if matches!(ack.status, AckStatus::Conflict | AckStatus::Rejected) => {
                    refused = Some(ack)
                }
                Ok(Ok(ack)) => (last_err, unknown) = (format!("{ack:?}"), true),
                Ok(Err(e)) => (last_err, unknown) = (e.to_string(), true),
            }
            if !flying.is_empty() {
                continue;
            }
            if let Some(e) = old {
                if unknown {
                    bail!(
                        "append outcome unknown after {attempts} attempts: {last_err}, then {e:#}"
                    );
                }
                return Err(e);
            }
            if let Some(ack) = refused {
                if unknown {
                    bail!(
                        "append outcome unknown after {attempts} attempts: {last_err}, then {ack:?}"
                    );
                }
                return Err(Refused(ack).into());
            }
            if crate::clock::now() - start > self.append_deadline {
                bail!("append outcome unknown after {attempts} attempts: {last_err}");
            }
        }
    }
}

impl MeshClient {
    /// Opens a live subscription on one node. Delivers every batch that
    /// becomes durable on that node, per writer log in sequence order.
    pub async fn subscribe(
        &self,
        node: usize,
        stream: Option<&str>,
        from_start: bool,
    ) -> Result<Subscription> {
        let c = self.link(node).await?;
        let body = serde_json::to_vec(&Subscribe {
            stream: stream.map(str::to_owned),
            from_start,
            cursor: None,
        })?;
        let mut rx = c
            .subscribe(Kind::Subscribe, Bytes::from(body), 1024)
            .await?;
        // The node's empty push: the feed starts no later than this.
        let start = tokio::time::timeout(self.rpc_timeout, rx.recv()).await;
        if let Ok(Some(f)) = &start
            && f.kind == Kind::Error
        {
            bail!(
                "node {node} refused the subscription: {}",
                String::from_utf8_lossy(&f.body)
            );
        }
        anyhow::ensure!(
            matches!(&start, Ok(Some(f)) if f.body.is_empty()),
            "node {node} did not confirm the subscription"
        );
        Ok(Subscription {
            rx,
            from_start,
            next: Default::default(),
            held: Default::default(),
            ready: Default::default(),
            _conn: c,
        })
    }
}

impl MeshClient {
    /// Sends a subscription as it is and returns the node's frames: the first is its
    /// confirmation (an empty push) or its refusal.
    pub async fn subscribe_raw(
        &self,
        node: usize,
        sub: &Subscribe,
    ) -> Result<tokio::sync::mpsc::Receiver<Frame>> {
        let c = self.link(node).await?;
        let body = Bytes::from(serde_json::to_vec(sub)?);
        c.subscribe(Kind::Subscribe, body, 1024).await
    }

    /// Opens a feed of a set of streams on one node (`Kind::SubscribeMany`), on a connection of
    /// its own, and returns it with the feed's req_id, on which `RpcClient::again` changes the
    /// set, and the node's frames: its answers and its pushes, as it sent them.
    pub async fn subscribe_many_raw(
        &self,
        node: usize,
        first: &SubscribeMany,
    ) -> Result<(Arc<RpcClient>, u64, tokio::sync::mpsc::Receiver<Frame>)> {
        let c = self.dial(node).await?;
        let body = Bytes::from(serde_json::to_vec(first)?);
        let (id, rx) = c.feed(Kind::SubscribeMany, body, 1024).await?;
        Ok((c, id, rx))
    }

    /// Opens a live feed of a set of streams on one node (`Kind::SubscribeMany`), on a
    /// connection of its own: the node carries the members it does not hold. `Many` says what
    /// its set is as each part of a change is answered, so a reader whose feed ended (its
    /// node, or one carrying a member, gone) opens it again with `Many::members`, anywhere.
    pub async fn subscribe_many(&self, node: usize, streams: &[String]) -> Result<Many> {
        let first = SubscribeMany {
            add: streams.to_vec(),
            remove: vec![],
        };
        let (conn, id, rx) = self.subscribe_many_raw(node, &first).await?;
        Ok(Many {
            conn,
            id,
            rx,
            members: Default::default(),
        })
    }

    /// Opens a live feed of `stream` on one node from `cursor` (empty: the stream's start):
    /// every batch a cursor read from there gives, then every batch after, per writer log in
    /// sequence (`Subscribe::cursor`). `Tail::cursor` is the position after the last batch
    /// taken: a reader that lost its feed opens one again from it, on any node. The feed has
    /// a connection of its own, as `feed`'s: a `Tail` dropped ends it on the node (on the
    /// client's shared connection it would stay until the client went).
    pub async fn tail(&self, node: usize, stream: &str, cursor: WireCursor) -> Result<Tail> {
        let c = self.dial(node).await?;
        let body = serde_json::to_vec(&Subscribe {
            stream: Some(stream.into()),
            from_start: false,
            cursor: Some(cursor.clone()),
        })?;
        let mut rx = c
            .subscribe(Kind::Subscribe, Bytes::from(body), 1024)
            .await?;
        let start = tokio::time::timeout(self.rpc_timeout, rx.recv()).await;
        if let Ok(Some(f)) = &start
            && f.kind == Kind::Error
        {
            bail!(
                "node {node} refused the feed: {}",
                String::from_utf8_lossy(&f.body)
            );
        }
        anyhow::ensure!(
            matches!(&start, Ok(Some(f)) if f.body.is_empty()),
            "node {node} did not confirm the feed"
        );
        let at = (cursor.into_iter())
            .map(|(writer, epoch, next)| ((writer, epoch), next))
            .collect();
        Ok(Tail { rx, at, _conn: c })
    }
}

/// An append the cluster refused (`AckStatus::Conflict`, `Rejected`): nothing of it is
/// stored, where any other failed append may be (its outcome is not known).
#[derive(Debug)]
pub struct Refused(pub crate::proto::Ack);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "append refused: {:?}", self.0)
    }
}

impl std::error::Error for Refused {}

/// Client end of a live feed from a cursor (`MeshClient::tail`).
pub struct Tail {
    rx: tokio::sync::mpsc::Receiver<Frame>,
    /// Per writer log (writer, epoch): the sequence after the last batch taken.
    at: std::collections::BTreeMap<(String, u64), u64>,
    _conn: Arc<RpcClient>,
}

impl Tail {
    /// The next batch; `None` when the feed ended (its connection or its node went: open
    /// another from `cursor`).
    pub async fn next(&mut self) -> Option<Result<Batch>> {
        let f = self.rx.recv().await?;
        if f.kind == Kind::Error {
            return Some(Err(anyhow::anyhow!(
                "feed ended: {}",
                String::from_utf8_lossy(&f.body)
            )));
        }
        Some(Batch::parse(f.body).inspect(|b| {
            let log = (b.id.log.writer.clone(), b.id.log.epoch);
            self.at.insert(log, b.end_seq());
        }))
    }

    /// The position after the last batch `next` gave.
    pub fn cursor(&self) -> WireCursor {
        (self.at.iter())
            .map(|((writer, epoch), next)| (writer.clone(), *epoch, *next))
            .collect()
    }
}

/// A live feed of a set of streams (`MeshClient::subscribe_many`).
pub struct Many {
    conn: Arc<RpcClient>,
    id: u64,
    rx: tokio::sync::mpsc::Receiver<Frame>,
    members: std::collections::BTreeSet<String>,
}

/// What a feed of several streams gives: a member's batch, or a part of a change's answer.
#[derive(Debug)]
pub enum Fed {
    Batch(Batch),
    Changed(FeedChanged),
}

impl Many {
    /// Adds and removes members (removes first). It is answered in parts, in order with the
    /// batches: one from the feed's node, one from each node carrying some of them.
    pub async fn change(&self, add: &[String], remove: &[String]) -> Result<()> {
        let c = SubscribeMany {
            add: add.to_vec(),
            remove: remove.to_vec(),
        };
        let body = Bytes::from(serde_json::to_vec(&c)?);
        self.conn
            .again(Frame::new(Kind::SubscribeMany, self.id, body))
            .await
    }

    /// The next batch or answer; an error when the feed ended and its node said why, `None`
    /// when its connection went: open it again with `members`.
    pub async fn next(&mut self) -> Option<Result<Fed>> {
        let f = self.rx.recv().await?;
        Some(match f.kind {
            Kind::Push => Batch::parse(f.body).map(Fed::Batch),
            Kind::ControlResp => serde_json::from_slice::<FeedChanged>(&f.body)
                .map_err(anyhow::Error::from)
                .map(|c| {
                    for s in &c.removed {
                        self.members.remove(s);
                    }
                    self.members.extend(c.added.iter().cloned());
                    Fed::Changed(c)
                }),
            _ => Err(anyhow::anyhow!(
                "feed ended: {}",
                String::from_utf8_lossy(&f.body)
            )),
        })
    }

    /// The members, as the answers so far say.
    pub fn members(&self) -> &std::collections::BTreeSet<String> {
        &self.members
    }
}

/// Client end of a live feed. Restores per-log order if a node received a
/// log's batches out of order (possible after repair), and drops batches it
/// has already delivered.
pub struct Subscription {
    rx: tokio::sync::mpsc::Receiver<Frame>,
    /// A replay must see every log from sequence 0; a live feed joins each
    /// log at the first batch it sees.
    from_start: bool,
    next: std::collections::HashMap<LogId, u64>,
    held: std::collections::HashMap<LogId, std::collections::BTreeMap<u64, Batch>>,
    ready: std::collections::VecDeque<Batch>,
    _conn: Arc<RpcClient>,
}

impl Subscription {
    /// Next in-order batch; `None` when the connection closed.
    pub async fn next(&mut self) -> Option<Result<Batch>> {
        loop {
            if let Some(b) = self.ready.pop_front() {
                return Some(Ok(b));
            }
            let f = self.rx.recv().await?;
            if f.kind == Kind::Error {
                return Some(Err(anyhow::anyhow!(
                    "subscription refused: {}",
                    String::from_utf8_lossy(&f.body)
                )));
            }
            let b = match Batch::parse(f.body) {
                Ok(b) => b,
                Err(e) => return Some(Err(e)),
            };
            self.accept(b);
        }
    }

    fn accept(&mut self, b: Batch) {
        let log = b.id.log.clone();
        let start = if self.from_start { 0 } else { b.id.first_seq };
        let next = self.next.entry(log.clone()).or_insert(start);
        if b.end_seq() <= *next {
            return; // already delivered
        }
        if b.id.first_seq != *next {
            // A writer's new epoch may start anywhere, but within an epoch
            // a gap means an earlier batch is still on its way.
            self.held.entry(log).or_default().insert(b.id.first_seq, b);
            return;
        }
        *next = b.end_seq();
        self.ready.push_back(b);
        if let Some(h) = self.held.get_mut(&log) {
            while let Some(e) = h.first_entry() {
                let n = self.next[&log];
                if *e.key() < n && e.get().end_seq() <= n {
                    e.remove();
                } else if *e.key() == n {
                    let b = e.remove();
                    self.next.insert(log.clone(), b.end_seq());
                    self.ready.push_back(b);
                } else {
                    break;
                }
            }
        }
    }
}

/// Single-writer handle for one writer log.
pub struct Writer {
    pub log: LogId,
    pub next_seq: u64,
    pub preferred: usize,
    pub copies: u8,
    client: Arc<MeshClient>,
}

impl Writer {
    pub fn new(
        client: Arc<MeshClient>,
        stream: &str,
        writer: &str,
        epoch: u64,
        preferred: usize,
        copies: u8,
    ) -> Writer {
        Writer {
            log: LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch,
            },
            next_seq: 0,
            preferred,
            copies,
            client,
        }
    }

    pub fn encode(&self, events: &[(u64, &[u8])]) -> Result<Bytes> {
        Batch::encode(&self.log, self.next_seq, events)
    }

    /// Appends one batch; on success advances the sequence and sticks to the
    /// node that answered (so failover is sticky).
    pub async fn append_encoded(&mut self, bytes: &Bytes, count: usize) -> Result<Receipt> {
        let r = self
            .client
            .append(self.preferred, bytes, self.copies)
            .await?;
        self.preferred = r.node;
        self.next_seq += count as u64;
        Ok(r)
    }

    pub async fn append(&mut self, events: &[(u64, &[u8])]) -> Result<Receipt> {
        let b = self.encode(events)?;
        self.append_encoded(&b, events.len()).await
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    /// A subscription fed by hand (`accept`), on a connection nothing comes over.
    fn subscription(from_start: bool) -> Subscription {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let _in = rt.enter();
        let conn = RpcClient::start(Box::new(tokio::io::empty()), Box::new(tokio::io::sink()));
        Subscription {
            rx: tokio::sync::mpsc::channel(1).1,
            from_start,
            next: Default::default(),
            held: Default::default(),
            ready: Default::default(),
            _conn: Arc::new(conn),
        }
    }

    /// A batch of writer `w`'s log, of the sequences `first..first + n`.
    fn batch(w: u8, first: u64, n: u64) -> Batch {
        let log = LogId {
            stream: "s".into(),
            writer: format!("w{w}"),
            epoch: 1,
        };
        let evs: Vec<(u64, &[u8])> = (0..n).map(|_| (1, &b"x"[..])).collect();
        Batch::parse(Batch::encode(&log, first, &evs).unwrap()).unwrap()
    }

    /// A node over TCP that answers a feed of several streams as one does: each change with
    /// what it added and removed, then a batch of each stream it added, and the feed's end
    /// (`Kind::Error`, then its connection closed) on a change that adds "end".
    async fn stand_in() -> Addr {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            let (mut c, _) = l.accept().await.unwrap();
            let mut buf = bytes::BytesMut::new();
            while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                let mut out = bytes::BytesMut::new();
                if f.kind == Kind::Hello {
                    Frame::new(
                        Kind::Ack,
                        f.req_id,
                        Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes()),
                    )
                    .encode_into(&mut out);
                } else {
                    let ch: SubscribeMany = serde_json::from_slice(&f.body).unwrap();
                    if ch.add.iter().any(|s| s == "end") {
                        Frame::new(Kind::Error, f.req_id, "gone".into()).encode_into(&mut out);
                        c.write_all(&out).await.unwrap();
                        return;
                    }
                    let done = FeedChanged {
                        added: ch.add.clone(),
                        removed: ch.remove,
                        refused: vec![],
                    };
                    let body = serde_json::to_vec(&done).unwrap();
                    Frame::new(Kind::ControlResp, f.req_id, body.into()).encode_into(&mut out);
                    for s in ch.add {
                        let log = LogId {
                            stream: s,
                            writer: "w".into(),
                            epoch: 1,
                        };
                        let b = Batch::encode(&log, 0, &[(1, &b"x"[..])]).unwrap();
                        Frame::new(Kind::Push, f.req_id, b).encode_into(&mut out);
                    }
                }
                c.write_all(&out).await.unwrap();
            }
        });
        addr
    }

    /// Why: a reader of a feed of several streams opens it again with the set its answers
    /// said (`Many::members`): each change goes to the node as asked, each answer adds and
    /// removes what it names, a batch is a batch, and the node's end is an error, then none.
    #[test]
    fn a_feed_of_several_streams_keeps_its_members_by_its_answers() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let client = MeshClient::new(vec![stand_in().await], String::new()).unwrap();
            let mut many = client
                .subscribe_many(0, &["a".into(), "b".into()])
                .await
                .unwrap();
            {
                let mut next = async || {
                    let f = tokio::time::timeout(Duration::from_secs(5), many.next()).await;
                    f.expect("the feed is late")
                };
                let Some(Ok(Fed::Changed(c))) = next().await else {
                    panic!("not an answer")
                };
                assert_eq!(c.added, ["a", "b"]);
                for s in ["a", "b"] {
                    let Some(Ok(Fed::Batch(b))) = next().await else {
                        panic!("not a batch")
                    };
                    assert_eq!(b.id.log.stream, s);
                }
            }
            let set = |s: &[&str]| s.iter().map(|s| s.to_string()).collect();
            assert_eq!(many.members(), &set(&["a", "b"]));
            many.change(&["c".into()], &["a".into()]).await.unwrap();
            let f = tokio::time::timeout(Duration::from_secs(5), many.next()).await;
            let Some(Ok(Fed::Changed(c))) = f.unwrap() else {
                panic!("not an answer")
            };
            assert_eq!((c.added, c.removed), (vec!["c".into()], vec!["a".into()]));
            assert_eq!(many.members(), &set(&["b", "c"]));
            many.next().await.unwrap().unwrap();
            many.change(&["end".into()], &[]).await.unwrap();
            let e = many.next().await.unwrap().unwrap_err();
            assert!(e.to_string().contains("feed ended: gone"), "{e}");
            assert!(many.next().await.is_none(), "its connection closed");
            assert_eq!(many.members(), &set(&["b", "c"]), "the set to open again");
        });
    }

    /// Why: a node answers an inventory in binary (`ControlResp::encode`) and every
    /// other control request in JSON, so a client reads the answer by its encoding: an
    /// operator's client asking for an inventory reads it, as it reads any other answer.
    #[test]
    fn a_control_answer_reads_back_in_binary_or_json() {
        use tokio::io::AsyncWriteExt;
        let inv = Inventory {
            incarnation: 7,
            next: 9,
            end: 11,
            logs: vec![],
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = format!("tcp://{}", l.local_addr().unwrap())
                .parse()
                .unwrap();
            let answer = inv.clone();
            tokio::spawn(async move {
                let (mut c, _) = l.accept().await.unwrap();
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                    let (kind, body) = match f.kind {
                        Kind::Hello => (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec()),
                        _ => match serde_json::from_slice(&f.body).unwrap() {
                            Control::Inventory { .. } => {
                                let r = ControlResp::Inventory(answer.clone());
                                (Kind::ControlResp, r.encode().unwrap())
                            }
                            _ => (Kind::ControlResp, ControlResp::Committed.encode().unwrap()),
                        },
                    };
                    let mut out = bytes::BytesMut::new();
                    Frame::new(kind, f.req_id, body.into()).encode_into(&mut out);
                    c.write_all(&out).await.unwrap();
                }
            });
            let client = MeshClient::new(vec![addr], String::new()).unwrap();
            let ask = Control::Inventory {
                from: 0,
                max: 1,
                incarnation: 0,
                format: INVENTORY_FORMAT,
                asker: 0,
            };
            let ControlResp::Inventory(got) = client.control(0, &ask).await.unwrap() else {
                panic!("not an inventory")
            };
            assert_eq!(got, inv);
            let got = client.control(0, &Control::Status).await.unwrap();
            assert!(matches!(got, ControlResp::Committed), "{got:?}");
        });
    }

    /// Why: an append whose nodes cannot be reached is retried until `append_deadline`, and
    /// then said to be of unknown outcome: not given up at the first try, nor retried for
    /// good.
    #[test]
    fn an_append_no_node_takes_is_retried_until_its_deadline_and_no_longer() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        // (a port nothing listens on: refused at once)
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = format!("tcp://127.0.0.1:{port}").parse().unwrap();
        let mut client = MeshClient::new(vec![addr], String::new()).unwrap();
        Arc::get_mut(&mut client).unwrap().append_deadline = Duration::from_millis(300);
        let b = batch(0, 0, 1).bytes;
        let start = crate::clock::now();
        let r = rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), client.append(0, &b, 1)).await
        });
        let took = crate::clock::now() - start;
        let e = r
            .expect("given up within 10 s")
            .expect_err("no node took it");
        assert!(e.to_string().contains("outcome unknown"), "{e}");
        assert!(
            took >= Duration::from_millis(300),
            "retried until its deadline: {took:?}"
        );
        // (given up once past it, not at the next dial of the node, `DOWN` later)
        assert!(took < Duration::from_millis(450), "given up late: {took:?}");
    }

    /// A node frozen (SIGSTOP): the kernel takes its connections, nothing ever answers.
    fn frozen() -> Addr {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        std::mem::forget(l); // (never accepted: the backlog completes the handshakes)
        addr
    }

    /// A node that acknowledges every frame while `silent` is unset, and counts the
    /// connections it takes.
    async fn acking_until(silent: Arc<AtomicBool>, accepts: Arc<AtomicUsize>) -> Addr {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            loop {
                let (mut c, _) = l.accept().await.unwrap();
                accepts.fetch_add(1, Ordering::Relaxed);
                let silent = silent.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        if silent.load(Ordering::Relaxed) {
                            continue;
                        }
                        let ack = Ack {
                            status: AckStatus::Ok,
                            copies: 1,
                            nodes: 2,
                            crc: 0,
                        };
                        let mut out = bytes::BytesMut::new();
                        Frame::new(Kind::Ack, f.req_id, ack.encode()).encode_into(&mut out);
                        c.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        addr
    }

    /// A node that acknowledges every append.
    async fn acking() -> Addr {
        acking_until(Default::default(), Default::default()).await
    }

    /// Why: a node the client learns of (`nodes_of`) is added once, and every node keeps its
    /// index: a request names the node by it.
    #[test]
    fn a_node_the_client_learns_of_is_added_once_and_keeps_its_index() {
        let addr = |p: u16| -> Addr { format!("tcp://127.0.0.1:{p}").parse().unwrap() };
        let client = MeshClient::new(vec![addr(1), addr(2)], String::new()).unwrap();
        assert_eq!(client.node_at(addr(2)), 1);
        assert_eq!(client.node_at(addr(3)), 2);
        assert_eq!(client.node_at(addr(3)), 2);
        assert_eq!(client.node_count(), 3);
    }

    /// Why: appends to a node go over one connection while it answers; once it goes silent
    /// (frozen after its hello) the append that finds out is sent to the next node after
    /// `hedge_after`, not a timeout, and once its attempt at the silent node timed out the
    /// node is passed over rather than waited on.
    #[test]
    fn a_node_that_goes_silent_is_passed_over_after_one_timeout() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (silent, accepts) = (Arc::new(AtomicBool::new(false)), Arc::default());
            let first = acking_until(silent.clone(), Arc::clone(&accepts)).await;
            let mut client = MeshClient::new(vec![first, acking().await], String::new()).unwrap();
            let t = Duration::from_millis(300);
            Arc::get_mut(&mut client).unwrap().rpc_timeout = t;
            let b = batch(0, 0, 1).bytes;
            for _ in 0..3 {
                assert_eq!(client.append(0, &b, 1).await.unwrap().node, 0);
            }
            assert_eq!(accepts.load(Ordering::Relaxed), 1, "one connection");
            silent.store(true, Ordering::Relaxed);
            let start = crate::clock::now();
            assert_eq!(client.append(0, &b, 1).await.unwrap().node, 1);
            let took = crate::clock::now() - start;
            assert!(
                took < t / 2,
                "the append waited for the silent node: {took:?}"
            );
            // once its attempt there timed out, the node is passed over
            tokio::time::sleep(t).await;
            let start = crate::clock::now();
            assert_eq!(client.append(0, &b, 1).await.unwrap().node, 1);
            let took = crate::clock::now() - start;
            assert!(
                took < client.hedge_after,
                "the silent node was tried again: {took:?}"
            );
        });
    }

    /// Why: a node frozen, killed or cut off costs the appends sent to it before the client
    /// knew one timeout each, then fail over; the appends after go to the next node, not
    /// one after another through a dial of the frozen node each (an earlier change: every append
    /// that started at the frozen node waited its whole fault). A request for that node
    /// alone is still sent to it (a node just restarted answers it).
    #[test]
    fn a_frozen_node_costs_an_append_at_most_a_dial_and_the_next_ones_nothing() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut client =
                MeshClient::new(vec![frozen(), acking().await], String::new()).unwrap();
            let t = Duration::from_millis(300);
            Arc::get_mut(&mut client).unwrap().rpc_timeout = t;
            let b = batch(0, 0, 1).bytes;
            // the first finds the node frozen
            let r = client.append(0, &b, 1).await.unwrap();
            assert_eq!(r.node, 1, "failed over");
            // its dial, left behind, fails after the timeout and marks the node down
            tokio::time::sleep(t + Duration::from_millis(50)).await;
            assert!(client.links.read()[0].passed_over(), "not marked down");
            // the next ones, all at once: none waits for another's dial of the frozen node
            let start = crate::clock::now();
            let all = (0..16).map(|_| client.append(0, &b, 1));
            for r in futures::future::join_all(all).await {
                assert_eq!(r.unwrap().node, 1);
            }
            let took = crate::clock::now() - start;
            assert!(took < 3 * t, "16 appends took {took:?}");
            // and one after them does not try it again
            let start = crate::clock::now();
            client.append(0, &b, 1).await.unwrap();
            let took = crate::clock::now() - start;
            assert!(took < t / 2, "the frozen node was tried again: {took:?}");
            // a request for that node itself still goes to it
            let start = crate::clock::now();
            client
                .call(0, Kind::Control, Bytes::new())
                .await
                .unwrap_err();
            let took = crate::clock::now() - start;
            assert!(took >= t, "not sent to the node it names: {took:?}");
        });
    }

    /// What a stand-in node answers an append with: an ack, a conflict, nothing (frozen after
    /// its hello), or `Unknown` to its first append and an ack to the others; or its hello with
    /// no peer protocol (a node before frames), which a client refuses.
    #[derive(Clone, Copy, Debug)]
    enum Answer {
        Acks,
        Conflicts,
        Silent,
        UnknownFirst,
        Old,
    }

    /// A stand-in node that answers each append as `how` says, after `delay`.
    async fn answering(how: Answer, delay: Duration) -> Addr {
        answering_after(how, Arc::new(AtomicU64::new(delay.as_millis() as u64))).await
    }

    /// `answering`, after the delay in ms `delay` holds when the append comes.
    async fn answering_after(how: Answer, delay: Arc<AtomicU64>) -> Addr {
        let first = Arc::new(AtomicBool::new(true));
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move {
            loop {
                let (c, _) = l.accept().await.unwrap();
                c.set_nodelay(true).unwrap(); // (as a node's: an ack behind an ack is not held)
                let (mut r, w) = c.into_split();
                let w = Arc::new(tokio::sync::Mutex::new(w));
                let (first, delay) = (first.clone(), delay.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut r, &mut buf).await {
                        if f.kind == Kind::Hello {
                            let body = match how {
                                Answer::Old => Bytes::new(),
                                _ => Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes()),
                            };
                            let mut out = bytes::BytesMut::new();
                            Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                            w.lock().await.write_all(&out).await.unwrap();
                            continue;
                        }
                        let status = match how {
                            Answer::Acks | Answer::Old => AckStatus::Ok,
                            Answer::Conflicts => AckStatus::Conflict,
                            Answer::Silent => continue,
                            Answer::UnknownFirst => match first.swap(false, Ordering::Relaxed) {
                                true => AckStatus::Unknown,
                                false => AckStatus::Ok,
                            },
                        };
                        let delay = Duration::from_millis(delay.load(Ordering::Relaxed));
                        let w = w.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(delay).await;
                            let ack = Ack {
                                status,
                                copies: 1,
                                nodes: 1,
                                crc: 0,
                            };
                            let mut out = bytes::BytesMut::new();
                            Frame::new(Kind::Ack, f.req_id, ack.encode()).encode_into(&mut out);
                            let _ = w.lock().await.write_all(&out).await;
                        });
                    }
                });
            }
        });
        addr
    }

    /// Why: a node of an older peer protocol refuses an append the client never sent it, but
    /// that is the append's answer only if nothing else may have stored it: after an attempt
    /// answered `Unknown` the outcome is unknown, and a hedge in flight to a node that stores
    /// it is the answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_older_node_s_refusal_answers_an_append_only_when_nothing_else_may_have_stored_it() {
        let old = answering(Answer::Old, Duration::ZERO).await;
        let unknown = answering(Answer::UnknownFirst, Duration::ZERO).await;
        let mc = MeshClient::new(vec![unknown, old.clone()], "t".into()).unwrap();
        let e = format!(
            "{:#}",
            mc.append(0, &batch(0, 0, 1).bytes, 1).await.unwrap_err()
        );
        assert!(
            e.contains("outcome unknown") && e.contains("peer protocol 0"),
            "{e}"
        );
        let slow = answering(Answer::Acks, Duration::from_millis(300)).await;
        let mut mc = MeshClient::new(vec![slow, old], "t".into()).unwrap();
        Arc::get_mut(&mut mc).unwrap().hedge_after = Duration::from_millis(10);
        let r = mc.append(0, &batch(0, 0, 1).bytes, 1).await.unwrap();
        assert_eq!(r.node, 0, "{r:?}");
        let alone = MeshClient::new(
            vec![answering(Answer::Old, Duration::ZERO).await],
            "t".into(),
        );
        let e = format!(
            "{:#}",
            alone
                .unwrap()
                .append(0, &batch(0, 0, 1).bytes, 1)
                .await
                .unwrap_err()
        );
        assert!(
            !e.contains("outcome unknown") && e.contains("peer protocol 0"),
            "{e}"
        );
    }

    /// Why (model test of client/MC_hedge): a hedged append settles as the nodes, tried in
    /// turn from the first, say: the first that answers acks it or refuses it, a refusal after
    /// a node that never answered is an outcome unknown (that node may store the batch yet),
    /// and no node answering is an outcome unknown. An ack behind nodes that do not answer
    /// comes by hedges, not a timeout each: there, a node that does not answer is given an
    /// hour, so only a hedge reaches the node that acks (a wall-clock bound failed on a CI
    /// runner that stalled past the timeout, an earlier change's test (1)). Each node that answers does so
    /// within `hedge_after` (a slower one is hedged, and the next one's answer may come first):
    /// the runtime's clock is paused, and moves only while nothing can run, so a runner that
    /// stalls the test past `hedge_after` does not hedge an answer on its way (CI did).
    #[test]
    fn a_hedged_append_settles_as_the_nodes_tried_in_turn_say() {
        use Answer::*;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let (t, hedge) = (Duration::from_secs(4), Duration::from_millis(400));
            let mut cases = vec![];
            for k in 0..27usize {
                let how = [k % 3, k / 3 % 3, k / 9].map(|x| [Acks, Conflicts, Silent][x]);
                for start in 0..3 {
                    cases.push((how, start));
                }
            }
            let run = cases.into_iter().map(|(how, start)| async move {
                // the reference: the nodes in turn from `start`
                let order: Vec<usize> = (0..3).map(|i| turn(start, i, 3)).collect();
                let first = order.iter().position(|&i| !matches!(how[i], Silent));
                let acks = first.is_some_and(|p| matches!(how[order[p]], Acks));
                let t = if acks { Duration::from_secs(3600) } else { t };
                let mut nodes = vec![];
                for h in how {
                    nodes.push(answering(h, Duration::ZERO).await);
                }
                let mut client = MeshClient::new(nodes, String::new()).unwrap();
                let c = Arc::get_mut(&mut client).unwrap();
                (c.rpc_timeout, c.append_deadline, c.hedge_after) = (t, t, hedge);
                for i in 0..3 {
                    client.link(i).await.unwrap(); // (dialled: the append's time is its own)
                }
                let begun = crate::clock::now();
                let r = client.append(start, &batch(0, 0, 1).bytes, 1).await;
                let took = crate::clock::now() - begun;
                let case = format!("{how:?} from {start}: {r:?} in {took:?}");
                match first.map(|p| (p, how[order[p]])) {
                    Some((p, Acks)) => {
                        let r = r.as_ref().map(|r| (r.node, r.attempts)).ok();
                        assert_eq!(r, Some((order[p], p as u32 + 1)), "{case}");
                    }
                    Some((0, _)) => {
                        let e = r.expect_err(&case);
                        assert!(e.downcast_ref::<Refused>().is_some(), "{case}");
                    }
                    _ => {
                        let e = r.expect_err(&case);
                        assert!(e.to_string().contains("outcome unknown"), "{case}");
                    }
                }
            });
            futures::future::join_all(run).await;
        });
    }

    /// Why: an append that was refused while a hedged attempt is still in flight waits for
    /// that attempt, and does not spin on the hedge's deadline, gone by then: that spun a
    /// core for the attempt's timeout, and an append's runtime with it (CI's hedged-append
    /// test, its answers starved past `hedge_after`; on a paused clock, which then never
    /// moves, it never ends). Polled more than a few times, it is spinning.
    #[tokio::test(start_paused = true)]
    async fn an_append_refused_while_an_attempt_is_in_flight_waits_without_spinning() {
        let nodes = vec![
            answering(Answer::Silent, Duration::ZERO).await,
            answering(Answer::Conflicts, Duration::ZERO).await,
        ];
        let mut client = MeshClient::new(nodes, String::new()).unwrap();
        let c = Arc::get_mut(&mut client).unwrap();
        (c.rpc_timeout, c.hedge_after) = (Duration::from_secs(4), Duration::from_millis(10));
        for i in 0..2 {
            client.link(i).await.unwrap();
        }
        let b = batch(0, 0, 1).bytes;
        let mut append = std::pin::pin!(client.append(0, &b, 1));
        let mut polls = 0;
        let r = std::future::poll_fn(|cx| {
            polls += 1;
            if polls > 100 {
                return std::task::Poll::Ready(None);
            }
            append.as_mut().poll(cx).map(Some)
        })
        .await;
        let e = r.expect("polled 100 times: spinning").unwrap_err();
        assert!(e.to_string().contains("outcome unknown"), "{e:#}");
    }

    /// Why: the appends sent to a node while its first dial hangs (frozen: the backlog takes
    /// the handshake, nothing answers the hello) are each hedged to the next node, and the
    /// attempts they leave behind are told that dial failed, not left to dial the node one
    /// after another for a timeout each, holding its dial (and every request that names it)
    /// for as long.
    #[test]
    fn the_attempts_left_at_a_frozen_node_do_not_dial_it_one_after_another() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut client =
                MeshClient::new(vec![frozen(), acking().await], String::new()).unwrap();
            let t = Duration::from_millis(300);
            Arc::get_mut(&mut client).unwrap().rpc_timeout = t;
            let b = batch(0, 0, 1).bytes;
            let all = (0..8).map(|_| client.append(0, &b, 1));
            for r in futures::future::join_all(all).await {
                assert_eq!(r.unwrap().node, 1);
            }
            tokio::time::sleep(2 * t).await;
            let link = client.links.read()[0].clone();
            assert!(link.connecting.try_lock().is_ok(), "still dialled in turn");
        });
    }

    /// Why: an append's attempt at a node is a task, which a busy runtime may first run only
    /// once another's dial of the node has failed. What that attempt is told then must be what
    /// it would have been told had it waited for that dial: it failed, and the node is down.
    /// One that dialled again held the frozen node's dial a timeout more (CI under load: "still
    /// dialled in turn").
    #[test]
    fn an_attempt_that_starts_after_a_failed_dial_does_not_dial_again() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let link = Link::new(frozen());
            let t = Duration::from_millis(100);
            assert!(link.conn("", t, true).await.is_err(), "frozen");
            let e = link.conn("", t, true).await.err().expect("down");
            assert!(
                e.to_string().contains("failed to dial"),
                "dialled again: {e:#}"
            );
        });
    }

    /// A runtime whose clock is paused and moves only while nothing can run, a millisecond at
    /// most each time: tokio moves a paused clock to its next timer even while a frame is on
    /// its way (written, its reader not woken yet), and the ticker's is the next one. A runner
    /// that stalls the test moves none of it.
    pub(super) fn paused() -> tokio::runtime::Runtime {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        rt.spawn(async {
            loop {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        rt
    }

    /// Why: a node whose appends are slow but answered is learnt to be slow (its round trip,
    /// an average of its answers, the late ones too), and is then given four of those before a
    /// hedge, not sent every append's twin; once it is quick again, it is learnt to be, and
    /// a silence of it is hedged after `hedge_after` again. The runtime's clock is paused, and
    /// moves only while nothing can run: a runner that stalled a 150 ms answer past four round
    /// trips hedged it (CI: "hedged before 4 round trips, append 5"). (`paused`)
    #[test]
    fn a_node_known_to_be_slow_is_given_four_round_trips_before_a_hedge() {
        paused().block_on(async {
            let delay = Arc::new(AtomicU64::new(60));
            let nodes = vec![
                answering_after(Answer::Acks, delay.clone()).await,
                answering(Answer::Acks, Duration::ZERO).await,
            ];
            let mut client = MeshClient::new(nodes, String::new()).unwrap();
            let floor = Duration::from_millis(10);
            Arc::get_mut(&mut client).unwrap().hedge_after = floor;
            let b = batch(0, 0, 1).bytes;
            let r = client.append(0, &b, 1).await.unwrap();
            assert_eq!(r.node, 1, "not hedged after 10 ms");
            tokio::time::sleep(Duration::from_millis(120)).await; // (its answer comes in)
            // 60 ms learnt: slower answers, of 150 ms, come within four of it, and move it
            delay.store(150, Ordering::Relaxed);
            for k in 0..6 {
                let r = client.append(0, &b, 1).await.unwrap();
                assert_eq!(r.node, 0, "hedged before 4 round trips, append {k}");
            }
            // quick again: forty answers bring it down to where the floor rules
            delay.store(0, Ordering::Relaxed);
            for _ in 0..40 {
                client.append(0, &b, 1).await.unwrap();
            }
            delay.store(10_000, Ordering::Relaxed);
            let start = crate::clock::now();
            assert_eq!(client.append(0, &b, 1).await.unwrap().node, 1);
            let took = crate::clock::now() - start;
            assert!(took < 4 * floor, "hedged after {took:?}");
        });
    }

    /// Why: an append's twin goes to the next of the nodes it is told to try, the stream's
    /// nodes first: sent to the client's next node round-robin, it reached a node that does
    /// not hold the stream, which passed it on (rust-client, `props_nodes`: 3 to 12 requests
    /// passed on under load).
    #[test]
    fn a_hedge_goes_to_the_next_node_it_is_told_to_try() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let nodes = vec![
                answering(Answer::Acks, Duration::from_secs(10)).await,
                answering(Answer::Acks, Duration::ZERO).await,
                answering(Answer::Acks, Duration::ZERO).await,
            ];
            let mut client = MeshClient::new(nodes, String::new()).unwrap();
            Arc::get_mut(&mut client).unwrap().hedge_after = Duration::from_millis(10);
            let b = batch(0, 0, 1).bytes;
            assert_eq!(client.append_to(&[0, 2, 1], &b, 1).await.unwrap().node, 2);
        });
    }

    /// Why: a twin at a node that does not hold the stream is passed on to the stream's
    /// nodes, the slow ones it was sent for: an append is hedged among the nodes it is told
    /// to try (rust-client, `props_nodes`: under load a hedge ran on through all five nodes),
    /// and goes to the client's others only once none of those is left to answer.
    #[test]
    fn a_slow_stream_s_node_is_not_hedged_to_another_but_one_down_is_failed_over() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let down = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let down: Addr = format!("tcp://{}", down.local_addr().unwrap())
                .parse()
                .unwrap();
            let nodes = vec![
                answering(Answer::Acks, Duration::from_millis(200)).await,
                answering(Answer::Acks, Duration::ZERO).await,
                down,
            ];
            let mut client = MeshClient::new(nodes, String::new()).unwrap();
            Arc::get_mut(&mut client).unwrap().hedge_after = Duration::from_millis(10);
            let b = batch(0, 0, 1).bytes;
            assert_eq!(client.append_to(&[0], &b, 1).await.unwrap().node, 0);
            assert_eq!(client.append_to(&[2], &b, 1).await.unwrap().node, 1);
        });
    }

    /// Why: a node that answers `Unknown` (the outcome of its copies not known) is sent the
    /// batch again, not refused nor passed over for good: the same bytes are a duplicate.
    #[test]
    fn an_append_a_node_answered_unknown_is_sent_again() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let node = answering(Answer::UnknownFirst, Duration::ZERO).await;
            let client = MeshClient::new(vec![node], String::new()).unwrap();
            let r = client.append(0, &batch(0, 0, 1).bytes, 1).await.unwrap();
            assert_eq!((r.node, r.attempts), (0, 2));
        });
    }

    /// How a node takes a request `once` sends it, in the model's terms (`deletes/Asked`).
    #[derive(Clone, Copy, Debug)]
    enum Takes {
        /// The dial fails: nothing is sent.
        Refuses,
        /// It is sent the request and answers it.
        Answers,
        /// It is sent the request and never answers (frozen, or its answer lost).
        Silent,
        /// It is sent the request and closes the connection (killed after it applied it).
        Closes,
    }

    /// A node that takes a request as `t` says, after answering the hello, and counts the
    /// requests it was sent.
    async fn taking(t: Takes, sent: Arc<AtomicUsize>) -> Addr {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        if matches!(t, Takes::Refuses) {
            return addr; // (dropped: nothing listens)
        }
        tokio::spawn(async move {
            loop {
                let (mut c, _) = l.accept().await.unwrap();
                let sent = sent.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let mut out = bytes::BytesMut::new();
                        if f.kind == Kind::Hello {
                            Frame::new(
                                Kind::Ack,
                                f.req_id,
                                Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes()),
                            )
                            .encode_into(&mut out);
                        } else {
                            sent.fetch_add(1, Ordering::Relaxed);
                            match t {
                                Takes::Answers => {
                                    Frame::new(Kind::ControlResp, f.req_id, "{}".into())
                                        .encode_into(&mut out)
                                }
                                Takes::Closes => return,
                                Takes::Silent | Takes::Refuses => continue,
                            }
                        }
                        c.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        addr
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        /// Why: a delete sent again after a node applied it also deletes a writer that started
        /// in between. `once` sends the request to the first node that takes the
        /// dial and to no other: its answer, or an outcome unknown; none taking the dial is a
        /// failure with nothing sent. The model's rule Once (`deletes/Asked`), at the code.
        #[test]
        fn model_once_sends_a_request_to_one_node_at_most(
            takes in prop::collection::vec(
                prop_oneof![
                    Just(Takes::Refuses),
                    Just(Takes::Answers),
                    Just(Takes::Silent),
                    Just(Takes::Closes),
                ],
                1..4,
            ),
            start in 0usize..4,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let start = start % takes.len();
            let sent: Vec<Arc<AtomicUsize>> = takes.iter().map(|_| Arc::default()).collect();
            let r = rt.block_on(async {
                let mut addrs = vec![];
                for (t, n) in takes.iter().zip(&sent) {
                    addrs.push(taking(*t, n.clone()).await);
                }
                let mut client = MeshClient::new(addrs, String::new()).unwrap();
                Arc::get_mut(&mut client).unwrap().rpc_timeout = Duration::from_millis(200);
                client.once(start, Kind::Control, Bytes::from_static(b"{}")).await
            });
            // the reference: the first node from `start` that takes the dial, and only it
            let n = takes.len();
            let first = (0..n).map(|i| turn(start, i, n)).find(|&i| !matches!(takes[i], Takes::Refuses));
            for (i, s) in sent.iter().enumerate() {
                prop_assert_eq!(s.load(Ordering::Relaxed), usize::from(Some(i) == first), "node {}", i);
            }
            match (first.map(|i| takes[i]), r) {
                (Some(Takes::Answers), Ok((i, f))) => {
                    prop_assert_eq!(Some(i), first);
                    prop_assert_eq!(f.kind, Kind::ControlResp);
                }
                (Some(Takes::Silent | Takes::Closes), Err(e)) => {
                    prop_assert!(format!("{e:#}").contains("outcome unknown"), "{:#}", e);
                }
                (None, Err(e)) => {
                    prop_assert!(!format!("{e:#}").contains("outcome unknown"), "{:#}", e);
                }
                (t, r) => prop_assert!(false, "{:?}: {:?}", t, r.map(|x| x.0)),
            }
        }
    }

    fn delivered(s: &mut Subscription) -> Vec<(String, u64, u64)> {
        (s.ready.drain(..))
            .map(|b| (b.id.log.writer.clone(), b.id.first_seq, b.end_seq()))
            .collect()
    }

    /// Why: a held batch that one taken since covers was delivered with it. It is dropped,
    /// and what comes after it still comes.
    #[test]
    fn a_held_batch_a_later_one_covers_is_dropped_and_the_next_still_comes() {
        let mut s = subscription(true);
        s.accept(batch(0, 2, 1));
        s.accept(batch(0, 3, 1));
        assert!(s.ready.is_empty(), "held: 0 and 1 are on their way");
        s.accept(batch(0, 0, 3));
        let w = || "w0".to_string();
        assert_eq!(delivered(&mut s), [(w(), 0, 3), (w(), 3, 4)]);
        assert!(s.held.values().all(|h| h.is_empty()));
    }

    proptest! {
        /// Why: a node may send a log's batches out of order (after a repair), and some twice.
        /// The subscription gives each log's batches in order, each once, none held back once
        /// the batch before it came: a replay from the log's start, a live feed from the first
        /// it sees of the log.
        #[test]
        fn a_feed_gives_each_log_in_order_once_however_its_batches_come(
            logs in prop::collection::vec(prop::collection::vec((1u64..4, 1usize..3), 1..8), 1..4),
            keys in prop::collection::vec(any::<u32>(), 42),
            from_start: bool,
        ) {
            // each log cut into batches, each sent once or twice, in any order
            let mut sent = vec![];
            for (w, cuts) in logs.iter().enumerate() {
                let mut at = 0;
                for &(n, times) in cuts {
                    sent.extend(std::iter::repeat_n((w as u8, at, n), times));
                    at += n;
                }
            }
            let mut keyed: Vec<_> = keys.iter().zip(sent).collect();
            keyed.sort_by_key(|x| *x.0);
            let sent: Vec<(u8, u64, u64)> = keyed.into_iter().map(|x| x.1).collect();
            let mut s = subscription(from_start);
            for &(w, first, n) in &sent {
                s.accept(batch(w, first, n));
            }
            let got = delivered(&mut s);
            for (w, cuts) in logs.iter().enumerate() {
                // a live feed starts at the first batch of the log it saw
                let start = match from_start {
                    true => 0,
                    false => sent.iter().find(|x| x.0 == w as u8).unwrap().1,
                };
                let mut want = vec![];
                let mut at = 0;
                for &(n, _) in cuts {
                    if at >= start {
                        want.push((format!("w{w}"), at, at + n));
                    }
                    at += n;
                }
                let log: Vec<_> = got.iter().filter(|x| x.0 == format!("w{w}")).cloned().collect();
                prop_assert_eq!(log, want);
            }
        }

        /// Why: a request that names a node asks that node first (its caller chose it: the
        /// stream's own node, or the one that answered last), and must reach every other node
        /// before it gives up, each once: a node asked twice is a node not asked.
        #[test]
        fn a_request_asks_its_node_first_then_every_other_once(n in 1usize..33, start in 0usize..64) {
            let start = start % n;
            let asked: Vec<usize> = (0..n).map(|i| turn(start, i, n)).collect();
            prop_assert_eq!(asked[0], start);
            let mut each = asked.clone();
            each.sort_unstable();
            prop_assert_eq!(each, (0..n).collect::<Vec<_>>());
        }
    }
}

/// The client's side of `Kind::AppendMany` (crates/models/src/append_many.rs) against a
/// scripted node over TCP.
#[cfg(test)]
mod model_append_many {
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Clone, Copy, Debug)]
    enum Fault {
        None,
        /// The first frame of several appends: one of them answered `Unknown`.
        Unknown,
        /// The first frame of several appends: one ack too few.
        Short,
        /// The first frame of several appends: the connection closed, unanswered.
        Close,
    }

    /// The frames a node was sent: each its kind and appends.
    type Seen = Arc<parking_lot::Mutex<Vec<(Kind, Vec<Bytes>)>>>;

    /// A node that answers a hello with `protocol` (an empty body for 0), and every append
    /// with an ack naming its own batch (`Ack::crc`), once `open` is set; the frames it was sent,
    /// each its kind and appends, and the most it held unanswered on a connection at once.
    async fn node(
        protocol: u32,
        fault: Fault,
        open: Arc<AtomicBool>,
        delay: Duration,
    ) -> (Addr, Seen, Arc<AtomicUsize>) {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        let seen: Seen = Arc::default();
        let (frames, faulted) = (seen.clone(), Arc::new(AtomicBool::new(false)));
        let most = Arc::new(AtomicUsize::new(0));
        let most2 = most.clone();
        tokio::spawn(async move {
            loop {
                let (c, _) = l.accept().await.unwrap();
                c.set_nodelay(true).unwrap(); // (as a node's: an ack behind an ack is not held)
                let (mut r, w) = c.into_split();
                let w = Arc::new(tokio::sync::Mutex::new(w));
                let (frames, faulted, open) = (frames.clone(), faulted.clone(), open.clone());
                let (most, out) = (most2.clone(), Arc::new(AtomicUsize::new(0)));
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut r, &mut buf).await {
                        let parts = match f.kind {
                            Kind::Hello => {
                                let body = match protocol {
                                    0 => Bytes::new(),
                                    p => Bytes::copy_from_slice(&p.to_le_bytes()),
                                };
                                let mut out = bytes::BytesMut::new();
                                Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                                w.lock().await.write_all(&out).await.unwrap();
                                continue;
                            }
                            Kind::Append => vec![f.body.clone()],
                            _ => decode_append_many(f.body.clone()).unwrap(),
                        };
                        frames.lock().push((f.kind, parts.clone()));
                        let held = out.fetch_add(1, Ordering::Relaxed) + 1;
                        most.fetch_max(held, Ordering::Relaxed);
                        let fault = match f.kind == Kind::AppendMany
                            && !faulted.swap(true, Ordering::Relaxed)
                        {
                            true => fault,
                            false => Fault::None,
                        };
                        if let Fault::Close = fault {
                            return;
                        }
                        let (w, open, out) = (w.clone(), open.clone(), out.clone());
                        tokio::spawn(async move {
                            while !open.load(Ordering::Relaxed) {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                            tokio::time::sleep(delay).await;
                            let mut acks: Vec<Ack> = (parts.iter().enumerate())
                                .map(|(i, p)| Ack {
                                    status: match (fault, i) {
                                        (Fault::Unknown, 0) => AckStatus::Unknown,
                                        _ => AckStatus::Ok,
                                    },
                                    copies: 1,
                                    nodes: 1,
                                    crc: batch_crc(&decode_append(p.clone()).unwrap().1),
                                })
                                .collect();
                            if let Fault::Short = fault {
                                acks.pop();
                            }
                            let body = match f.kind {
                                Kind::Append => acks[0].encode(),
                                _ => encode_acks(&acks),
                            };
                            // (no longer unanswered once its answer is on the way)
                            out.fetch_sub(1, Ordering::Relaxed);
                            let mut bytes = bytes::BytesMut::new();
                            Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut bytes);
                            let _ = w.lock().await.write_all(&bytes).await;
                        });
                    }
                });
            }
        });
        (addr, seen, most)
    }

    /// Why: an append is sent to the next node too once its node has not answered within four
    /// of its round trips (`Link::hedge`). An append's wait in the queue for a frame is not
    /// the node's round trip: counted in, it grew the hedge delay with the load, past a second on
    /// a busy runner, and an append to a node that froze waited that long (`features/mesh.feature`,
    /// a node frozen under 8 producers). A node that answers every frame in 50 ms, sent 20 appends
    /// at once through a window of one (one frame of one, then one of 19 that waited for it), is
    /// learnt to answer in about 50 ms, not the 100 ms the waiting appends took.
    #[test]
    fn a_link_s_round_trip_is_its_frames_not_an_append_s_wait_for_one() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let open = Arc::new(AtomicBool::new(true));
            let (addr, seen, _) =
                node(PEER_PROTOCOL, Fault::None, open, Duration::from_millis(50)).await;
            let mut client = MeshClient::new(vec![addr], String::new()).unwrap();
            let c = Arc::get_mut(&mut client).unwrap();
            (c.append_window, c.hedge_after) = (1, Duration::from_secs(5));
            // (the connection first, so that the 20 meet in the queue)
            let b = batch(99);
            let first = tokio::time::timeout(Duration::from_secs(30), client.append(0, &b, 1));
            first.await.expect("the append was answered").unwrap();
            let appends: Vec<_> = (0..20)
                .map(|i| {
                    let client = client.clone();
                    tokio::spawn(async move { client.append(0, &batch(i), 1).await })
                })
                .collect();
            for a in appends {
                // (an append left waiting fails the test, not hangs it)
                let a = tokio::time::timeout(Duration::from_secs(30), a).await;
                a.expect("the append was answered").unwrap().unwrap();
            }
            assert!(seen.lock().len() < 21, "the appends went together");
            let srtt = client.links.read()[0].srtt_us.load(Ordering::Relaxed);
            assert!((50_000..75_000).contains(&srtt), "{srtt} µs");
        });
    }

    /// The appends of each frame a node took, by their bodies' sizes, for appends of `sizes`
    /// sent through a window of one: the first alone, and the rest while it is held, so that they
    /// wait together for the next frames.
    async fn frames_for(sizes: &[usize]) -> Vec<Vec<usize>> {
        let open = Arc::new(AtomicBool::new(false));
        let (addr, seen, _) = node(PEER_PROTOCOL, Fault::None, open.clone(), Duration::ZERO).await;
        let mut client = MeshClient::new(vec![addr], String::new()).unwrap();
        let c = Arc::get_mut(&mut client).unwrap();
        (c.append_window, c.hedge_after, c.rpc_timeout) =
            (1, Duration::from_secs(60), Duration::from_secs(60));
        let mut appends = vec![];
        for (i, &n) in sizes.iter().enumerate() {
            let client = client.clone();
            appends.push(tokio::spawn(async move {
                client.append(0, &Bytes::from(vec![i as u8; n]), 1).await
            }));
            if i == 0 {
                while seen.lock().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        open.store(true, Ordering::Relaxed);
        for a in appends {
            let a = tokio::time::timeout(Duration::from_secs(30), a).await;
            a.expect("the append was answered").unwrap().unwrap();
        }
        let seen = seen.lock();
        // (the appends waiting reach the queue in either order)
        let sizes = |parts: &Vec<Bytes>| {
            let mut v: Vec<usize> = parts.iter().map(|p| p.len()).collect();
            v.sort_unstable();
            v
        };
        seen.iter().map(|(_, parts)| sizes(parts)).collect()
    }

    /// Why: a frame is read whole by the node, up to `MAX_FRAME_BYTES`: a client that put more
    /// in one would have the connection closed under every request on it, and one that sent
    /// appends that fit one frame in several would save the node nothing. Appends that fit
    /// together (each with its 4-byte length, under the frame's limit and its header's room, and
    /// `MAX_PARTS_PER_FRAME` of them at most) go in one frame, at the edge too; two that do not,
    /// in two.
    #[test]
    fn appends_go_together_in_a_frame_as_far_as_it_holds_them() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // (a body is the batch and its copies byte)
            let room = MAX_FRAME_BYTES - 1024;
            assert_eq!(
                frames_for(&[9, 19_999, 19_999, 19_999]).await,
                [vec![10], vec![20_000; 3]]
            );
            // two that overfill the room by 8 bytes: one frame each
            let half = room / 2;
            assert_eq!(
                frames_for(&[9, half - 1, half - 1]).await,
                [vec![10], vec![half], vec![half]]
            );
            // three that fill the room exactly, each with its length: one frame
            let third = room / 3 - 4;
            assert_eq!(
                frames_for(&[9, third - 1, third - 1, third - 1]).await,
                [vec![10], vec![third; 3]]
            );
            // a big one and a small one that fit, the first's own length counted once
            let big = room / 2;
            let small = room - big - 8;
            assert_eq!(
                frames_for(&[9, big - 1, small - 1]).await,
                [vec![10], vec![small, big]]
            );
            // no more than MAX_PARTS_PER_FRAME in one, however small (a node refuses more)
            let many = frames_for(&vec![9; MAX_PARTS_PER_FRAME + 2]).await;
            let counts: Vec<usize> = many.iter().map(Vec::len).collect();
            assert_eq!(counts, [1, MAX_PARTS_PER_FRAME, 1]);
        });
    }

    /// Why: a node's connection that closes fails its frames, and the appends retried meanwhile
    /// join the link's queue, which the sender that began on the closed connection may drain: it
    /// sends on the connection the link has now, not on the closed one (each append failed again
    /// there, at once, until its deadline).
    #[test]
    fn a_sender_whose_connection_closed_sends_on_the_link_s_new_one() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let open = Arc::new(AtomicBool::new(true));
            let (addr, seen, _) = node(PEER_PROTOCOL, Fault::None, open, Duration::ZERO).await;
            let link = Link::new(addr);
            let live = link.conn("", Duration::from_secs(5), false).await.unwrap();
            assert!(!live.is_closed());
            // (a connection whose socket has ended: closed)
            let closed = Arc::new(RpcClient::start(
                Box::new(tokio::io::empty()),
                Box::new(tokio::io::sink()),
            ));
            while !closed.is_closed() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            *link.waiting.lock() = (vec![(encode_append(1, &batch(0)), tx)], 1);
            link.send_waiting(closed, Duration::from_secs(5)).await;
            let ack = rx.await.unwrap().expect("sent on the live connection");
            assert!(Ack::decode(ack.body).unwrap().is_success());
            assert_eq!(seen.lock().len(), 1);
        });
    }

    fn batch(i: usize) -> Bytes {
        let log = LogId {
            stream: format!("s{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(1, &b"x"[..])]).unwrap()
    }

    /// Why: a node whose hello says a peer protocol below this one's (none: a release before
    /// frames of appends, which no release kept since is) would close the connection on a frame
    /// of appends, failing every request on it. The client refuses it at the hello,
    /// naming the protocol it said and the one it speaks, and takes a node of this one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_whose_hello_says_an_older_protocol_is_refused_naming_it() {
        let open = Arc::new(AtomicBool::new(true));
        for old in 0..OLDEST_PEER_PROTOCOL {
            let (addr, seen, _) = node(old, Fault::None, open.clone(), Duration::ZERO).await;
            let mc = MeshClient::new(vec![addr], "t".into()).unwrap();
            let e = format!("{:#}", mc.append(0, &batch(0), 1).await.unwrap_err());
            assert!(
                e.contains(&format!("peer protocol {old}"))
                    && e.contains(&format!("speaks {PEER_PROTOCOL}")),
                "{e}"
            );
            assert!(seen.lock().is_empty(), "{old}: sent {:?}", seen.lock());
        }
        let (addr, _, _) = node(PEER_PROTOCOL, Fault::None, open, Duration::ZERO).await;
        let mc = MeshClient::new(vec![addr], "t".into()).unwrap();
        assert!(mc.append(0, &batch(0), 1).await.is_ok());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        /// Why: the client puts every append waiting for a node in one frame, at most
        /// `append_window` frames unanswered, and settles each from its own ack (the model's
        /// `ack_per_batch`). A client that matched an ack to another append, or took a short
        /// answer or a closed connection for acks, would acknowledge an append the node never
        /// stored. Each append is acknowledged with the ack
        /// naming its own batch; a node never holds more than `window` of a connection's frames
        /// unanswered, a frame of one is an `Append`, and with no fault fewer frames than appends
        /// go (those waiting went together); a frame whose answer is
        /// `Unknown` for an append, short or never comes has each of its appends retried. The
        /// runtime's clock is paused, and moves only while nothing can run: a runner that stalled
        /// the test for its deadline failed an append that was on its way (CI: "append 0 was
        /// not answered", `Fault::Close`). (`props::paused`)
        #[test]
        fn each_append_gets_its_own_ack_and_those_waiting_go_together(
            window in 1usize..4,
            n in 1usize..10,
            fault in prop::sample::select(vec![Fault::None, Fault::Unknown, Fault::Short, Fault::Close]),
        ) {
            super::props::paused().block_on(async {
                let open = Arc::new(AtomicBool::new(false));
                let (addr, seen, most) = node(PEER_PROTOCOL, fault, open.clone(), Duration::ZERO).await;
                let mut client = MeshClient::new(vec![addr], String::new()).unwrap();
                let c = Arc::get_mut(&mut client).unwrap();
                // (no fault here waits a timeout: a held frame must not time out before its answer)
                (c.append_window, c.rpc_timeout) = (window, Duration::from_secs(5));
                let appends: Vec<_> = (0..n)
                    .map(|i| {
                        let client = client.clone();
                        tokio::spawn(async move { client.append(0, &batch(i), 1).await })
                    })
                    .collect();
                // (an append left waiting fails the test, not hangs it)
                let deadline = crate::clock::now() + Duration::from_secs(5);
                // (the appends meet in the coalescer while the node holds its first frames)
                while seen.lock().is_empty() {
                    prop_assert!(crate::clock::now() < deadline, "no frame was sent");
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                open.store(true, Ordering::Relaxed);
                for (i, a) in appends.into_iter().enumerate() {
                    let r = tokio::time::timeout_at(deadline, a).await;
                    prop_assert!(r.is_ok(), "append {} was not answered", i);
                    let r = r.unwrap().unwrap().unwrap();
                    prop_assert!(r.ack.confirms(batch_crc(&batch(i)), 0), "{:?}", r.ack);
                }
                let seen = seen.lock().clone();
                for (k, parts) in &seen {
                    prop_assert_eq!(*k == Kind::Append, parts.len() == 1, "{:?}", k);
                }
                let most = most.load(Ordering::Relaxed);
                prop_assert!(most <= window, "{} frames unanswered, window {}", most, window);
                // (two or more wait for the window: they go together)
                if matches!(fault, Fault::None) && n >= window + 2 {
                    prop_assert!(seen.len() < n, "{} frames for {} appends", seen.len(), n);
                }
                Ok(())
            })?;
        }
    }
}

#[cfg(test)]
mod model_nodes {
    use super::*;
    use tokio::io::AsyncWriteExt;

    /// A node that answers every control request with `answer`.
    async fn node(answer: ControlResp) -> Addr {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        let body = Bytes::from(serde_json::to_vec(&answer).unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let mut out = bytes::BytesMut::new();
                        let (kind, b) = match f.kind {
                            Kind::Hello => (
                                Kind::Ack,
                                Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes()),
                            ),
                            _ => (Kind::ControlResp, body.clone()),
                        };
                        Frame::new(kind, f.req_id, b).encode_into(&mut out);
                        if c.write_all(&out).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    fn member(id: u32, addr: &str) -> Member {
        Member {
            id,
            domain: String::new(),
            addr: addr.into(),
        }
    }

    /// Why: a consumer learns a stream's nodes and their dedup window from the first
    /// node that answers, from `start` round-robin. The node itself (no address) is the one
    /// asked, another is a node the client learns of; a node down, or one that answers
    /// something else, is passed over; none answering is an error.
    #[tokio::test]
    async fn a_stream_s_nodes_and_dedup_window_are_the_first_answering_node_s() {
        let dead: Addr = "tcp://127.0.0.1:1".parse().unwrap();
        let other = "tcp://127.0.0.1:2";
        let says = ControlResp::Nodes {
            nodes: vec![member(4, ""), member(5, other)],
            dedup: Some((60_000, 7)),
        };
        let live = node(says).await;
        let wrong = node(ControlResp::Cursor { cursor: None }).await;
        let c = MeshClient::new(vec![dead.clone(), wrong, live], String::new()).unwrap();
        // (from 0: the dead node, the wrong one, then the one that says: index 2, and the
        // other node learned as index 3)
        let (nodes, dedup) = c.nodes_and_dedup("s", 0).await.unwrap();
        assert_eq!((nodes, dedup), (vec![(2, 4), (3, 5)], Some((60_000, 7))));
        assert_eq!(c.nodes_of("s", 1).await.unwrap(), [(2, 4), (3, 5)]);
        assert_eq!(c.node_count(), 4, "the other node learned once");
        // (from 2 round-robin it asks 2 first: the same answer)
        assert_eq!(c.nodes_of("s", 2).await.unwrap(), [(2, 4), (3, 5)]);
        let none = MeshClient::new(vec![dead], String::new()).unwrap();
        assert!(none.nodes_and_dedup("s", 0).await.is_err());
    }
}
