//! Multiplexed request/response over one ordered byte stream (a TCP socket).
//! Many requests can be in flight;
//! responses are matched by `req_id`. The writer task coalesces queued frames
//! into one write, so pipelined small requests cost few syscalls.

use crate::proto::{Frame, Kind, MAX_FRAME_BYTES};
use anyhow::{Result, anyhow, bail, ensure};
use bytes::{Buf, BufMut, BytesMut};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

/// What a request is given to be answered: `base`, and on top the request's bytes at 4 MB/s: a
/// 16 MiB batch, read, checked and synced, gets 4 s more. Not its answer's, whose size is not
/// known before it comes (`Node::peer_raw`). Nodes, clients and the gateway all use it, so a
/// caller does not give up on a large append the node is still within its time for; a
/// `Duration::MAX` base stays `MAX`. ponytail: one floor rate for every link; measured per link
/// if a slower one shows.
pub fn deadline(base: Duration, bytes: usize) -> Duration {
    base.saturating_add(Duration::from_micros(bytes as u64 / 4))
}

pub type BoxRead = Box<dyn AsyncRead + Unpin + Send>;
pub type BoxWrite = Box<dyn AsyncWrite + Unpin + Send>;

/// Reads one frame. `Ok(None)` on clean EOF at a frame boundary.
pub async fn read_frame<R: AsyncRead + Unpin>(
    r: &mut R,
    buf: &mut BytesMut,
) -> Result<Option<Frame>> {
    read_frame_max(r, buf, MAX_FRAME_BYTES).await
}

/// Whether a frame may state the length `len` where frames are at most `max` bytes: checked
/// before any of it is reserved, so a length costs its sender's connection, not memory.
pub fn frame_len_ok(len: usize, max: usize) -> bool {
    (9..=max.min(MAX_FRAME_BYTES)).contains(&len)
}

/// `read_frame` where a frame is at most `max` bytes (a connection's hello: nothing says yet
/// who sends it).
pub async fn read_frame_max<R: AsyncRead + Unpin>(
    r: &mut R,
    buf: &mut BytesMut,
    max: usize,
) -> Result<Option<Frame>> {
    loop {
        if buf.len() >= 4 {
            let len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
            ensure!(frame_len_ok(len, max), "bad frame length {len}");
            if buf.len() >= 4 + len {
                let slab_cap = buf.capacity();
                buf.advance(4);
                let mut f = buf.split_to(len);
                let kind = Kind::from_u8(f[0])?;
                let req_id = u64::from_le_bytes(f[1..9].try_into().unwrap());
                f.advance(9);
                // Detach small frames from a much larger receive slab so retaining `body`
                // (e.g. in the storage tail cache) cannot pin a multi-KiB/MiB buffer.
                let body = if f.len().saturating_mul(4) < slab_cap {
                    bytes::Bytes::copy_from_slice(&f)
                } else {
                    f.freeze()
                };
                return Ok(Some(Frame { kind, req_id, body }));
            }
            buf.reserve(4 + len - buf.len());
        } else {
            buf.reserve(64 * 1024);
        }
        if r.read_buf(buf).await? == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            bail!("connection closed mid-frame");
        }
    }
}

/// How long a frame's body may take to arrive once it has room (`read_frame_admitted`), past
/// a microsecond for every 4 bytes of it.
pub const BODY_WAIT: Duration = Duration::from_secs(30);

/// `read_frame`, the frame's bytes admitted to `meter` before its body is read, with the
/// permit that holds them: a sender's frames take room in the shared budget before they take
/// memory, so the connections that send bodies hold no more than the budget between them
/// (precog#206; what a connection's buffer reads ahead of a frame's length is at most a
/// read's 64 KiB). The body must arrive within `deadline(BODY_WAIT, len)` of its admission:
/// room admitted is not held by a sender that trickles. `Ok(None)` on clean EOF at a frame
/// boundary.
pub async fn read_frame_admitted<R: AsyncRead + Unpin>(
    r: &mut R,
    buf: &mut BytesMut,
    meter: &Meter,
) -> Result<Option<(Frame, Option<OwnedSemaphorePermit>)>> {
    while buf.len() < 4 {
        buf.reserve(64 * 1024);
        if r.read_buf(buf).await? == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            bail!("connection closed mid-frame");
        }
    }
    let len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
    ensure!(frame_len_ok(len, MAX_FRAME_BYTES), "bad frame length {len}");
    // a body past what a read takes ahead holds half the budget's room too, while it is on its
    // way: senders that stall hold half at most, and the rest is the small requests'
    let unread = match len > 64 * 1024 {
        true => {
            let half = (4 + len).min((meter.limit / 2).max(1) as usize) as u32;
            Some(meter.unread.clone().acquire_many_owned(half).await.ok())
        }
        false => None,
    };
    let room = meter.admit(4 + len).await;
    let read = tokio::time::timeout(deadline(BODY_WAIT, len), read_frame(r, buf)).await;
    drop(unread);
    let f =
        read.map_err(|_| anyhow::anyhow!("a frame's body of {len} bytes came too slowly"))??;
    Ok(f.map(|f| (f, room)))
}

/// A budget of bytes held in memory for others (requests being served, answers queued for a
/// socket): `admit` waits until its bytes fit, so whoever sends them is held back instead of the
/// node growing. More bytes than the whole budget cost all of it: they pass alone.
#[derive(Clone)]
pub struct Meter {
    room: Arc<Semaphore>,
    limit: u32,
    /// Half the budget: what frames whose bodies are still on their way may hold between
    /// them (`read_frame_admitted`), so that senders that stall hold at most half and a small
    /// request (a status, a read) always finds room in the rest.
    unread: Arc<Semaphore>,
}

impl Meter {
    pub fn new(limit: usize) -> Meter {
        // ponytail: a permit a byte, so at most 4 GiB a meter; a coarser unit if one needs more
        let limit = limit.clamp(1, u32::MAX as usize) as u32;
        Meter {
            room: Arc::new(Semaphore::new(limit as usize)),
            limit,
            unread: Arc::new(Semaphore::new((limit / 2).max(1) as usize)),
        }
    }

    fn cost(&self, bytes: usize) -> u32 {
        bytes.min(self.limit as usize) as u32
    }

    /// Room for `bytes`, once there is: held until the permit is dropped (or returned in batches
    /// by `write_frames` after each flush, for one `forget`ed on its way to the socket). None: the
    /// meter is closed (its connection's socket is gone), and whoever waited for room there is let
    /// go.
    pub async fn admit(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let room = self.room.clone().acquire_many_owned(self.cost(bytes));
        room.await.ok()
    }

    fn release_batch(meter: &Option<Meter>, lens: impl IntoIterator<Item = usize>) {
        if let Some(m) = meter {
            let release: usize = lens.into_iter().map(|n| m.cost(n) as usize).sum();
            m.room.add_permits(release);
        }
    }

    /// What one request may hold of the budget (`admit`): all of it.
    pub fn limit(&self) -> usize {
        self.limit as usize
    }

    /// The bytes admitted and not yet released.
    pub fn held(&self) -> usize {
        self.limit as usize - self.room.available_permits()
    }
}

/// A connection's way out: frames queued for its socket, counted against its meter from before
/// they are made (`room`) until they are written (`write_loop`). None: not counted (a client's
/// own connection, tests).
#[derive(Clone)]
pub struct Out {
    tx: mpsc::Sender<Frame>,
    meter: Option<Meter>,
}

impl From<mpsc::Sender<Frame>> for Out {
    fn from(tx: mpsc::Sender<Frame>) -> Out {
        Out { tx, meter: None }
    }
}

impl Out {
    pub fn metered(tx: mpsc::Sender<Frame>, meter: Meter) -> Out {
        Out {
            tx,
            meter: Some(meter),
        }
    }

    /// Room for an answer of at most `bytes`, taken before the answer is read or built: while
    /// the socket takes nothing, whoever would answer waits here holding nothing.
    pub async fn room(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        self.meter.as_ref()?.admit(bytes).await
    }

    /// Queues the frame: within `room` if it fits there (the rest of it is given back), else
    /// once the meter has room. False: the connection is gone.
    pub async fn send(&self, f: Frame, room: &mut Option<OwnedSemaphorePermit>) -> bool {
        if let Some(m) = &self.meter {
            let cost = m.cost(f.body.len()) as usize;
            match room.as_mut().and_then(|r| r.split(cost)) {
                Some(part) => part.forget(),
                None => {
                    *room = None; // (given back first: the frame may need all of the meter)
                    match m.admit(cost).await {
                        Some(part) => part.forget(),
                        None => return false,
                    }
                }
            }
        }
        self.tx.send(f).await.is_ok()
    }

    pub async fn closed(&self) {
        self.tx.closed().await
    }
}

/// Writer task: drains `rx`, coalescing all immediately available frames.
pub async fn write_loop<W: AsyncWrite + Unpin>(w: W, rx: mpsc::Receiver<Frame>) -> Result<()> {
    write_loop_metered(w, rx, None).await
}

/// `write_loop` for a connection whose frames were counted by `Out::send`: each is released
/// once written.
pub async fn write_loop_metered<W: AsyncWrite + Unpin>(
    w: W,
    rx: mpsc::Receiver<Frame>,
    meter: Option<Meter>,
) -> Result<()> {
    let r = write_frames(w, rx, &meter).await;
    // the socket is gone: whoever waits for room to queue more for it is let go
    if let Some(m) = &meter {
        m.room.close();
    }
    r
}

/// A frame's header; a frame longer than a reader takes (`MAX_FRAME_BYTES`) is an error, never
/// a length that wraps (the reader would take its body for frames).
fn encode_header(f: &Frame) -> Result<[u8; 13]> {
    let len = 1 + 8 + f.body.len();
    ensure!(
        frame_len_ok(len, MAX_FRAME_BYTES),
        "a frame of {len} bytes to write"
    );
    let mut h = [0u8; 13];
    h[0..4].copy_from_slice(&(len as u32).to_le_bytes());
    h[4] = f.kind as u8;
    h[5..13].copy_from_slice(&f.req_id.to_le_bytes());
    Ok(h)
}

async fn write_all_vectored<W: AsyncWrite + Unpin>(
    w: &mut W,
    bufs: &[&[u8]],
) -> std::io::Result<()> {
    let mut idx = 0usize;
    let mut off = 0usize;
    let mut slices: Vec<std::io::IoSlice<'_>> = Vec::with_capacity(bufs.len());
    while idx < bufs.len() {
        slices.clear();
        slices.push(std::io::IoSlice::new(&bufs[idx][off..]));
        for b in &bufs[idx + 1..] {
            slices.push(std::io::IoSlice::new(b));
        }
        let mut n = w.write_vectored(&slices).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write whole vectored buffer",
            ));
        }
        while n > 0 {
            let rem = bufs[idx].len() - off;
            if n >= rem {
                n -= rem;
                idx += 1;
                off = 0;
            } else {
                off += n;
                n = 0;
            }
        }
    }
    Ok(())
}

const MAX_WRITE_FRAMES: usize = 32;
const MAX_WRITE_BYTES: usize = 4 << 20;

async fn write_frames<W: AsyncWrite + Unpin>(
    mut w: W,
    mut rx: mpsc::Receiver<Frame>,
    meter: &Option<Meter>,
) -> Result<()> {
    if w.is_write_vectored() {
        let mut batch: Vec<Frame> = Vec::with_capacity(MAX_WRITE_FRAMES);
        let mut hdrs: Vec<[u8; 13]> = Vec::with_capacity(MAX_WRITE_FRAMES);
        while let Some(f) = rx.recv().await {
            let mut bytes = 13 + f.body.len();
            batch.push(f);
            while batch.len() < MAX_WRITE_FRAMES && bytes < MAX_WRITE_BYTES {
                match rx.try_recv() {
                    Ok(f) => {
                        bytes += 13 + f.body.len();
                        batch.push(f);
                    }
                    Err(_) => break,
                }
            }
            hdrs.clear();
            for f in &batch {
                hdrs.push(encode_header(f)?);
            }
            let mut bufs: Vec<&[u8]> = Vec::with_capacity(batch.len() * 2);
            for (f, h) in batch.iter().zip(&hdrs) {
                bufs.push(&h[..]);
                if !f.body.is_empty() {
                    bufs.push(&f.body);
                }
            }
            write_all_vectored(&mut w, &bufs).await?;
            w.flush().await?;
            Meter::release_batch(meter, batch.drain(..).map(|f| f.body.len()));
        }
        let _ = w.shutdown().await;
        return Ok(());
    }
    let mut out = BytesMut::with_capacity(256 * 1024);
    let mut sizes = vec![];
    while let Some(f) = rx.recv().await {
        sizes.push(f.body.len());
        out.put_slice(&encode_header(&f)?);
        out.put_slice(&f.body);
        while out.len() < 4 * 1024 * 1024 {
            match rx.try_recv() {
                Ok(f) => {
                    sizes.push(f.body.len());
                    out.put_slice(&encode_header(&f)?);
                    out.put_slice(&f.body);
                }
                Err(_) => break,
            }
        }
        w.write_all(&out).await?;
        w.flush().await?;
        out.clear();
        Meter::release_batch(meter, sizes.drain(..));
    }
    let _ = w.shutdown().await;
    Ok(())
}

// (ordered by request: a closed connection wakes its waiters in the order they asked, not in a
// hash's, which differs from one map to the next and so kept a simulation's seed from
// replaying, tests/sim.rs)
type Pending = Arc<Mutex<BTreeMap<u64, oneshot::Sender<Frame>>>>;
type Subs = Arc<Mutex<BTreeMap<u64, mpsc::Sender<Frame>>>>;

/// Client side of a multiplexed connection.
pub struct RpcClient {
    tx: mpsc::Sender<Frame>,
    pending: Pending,
    subs: Subs,
    next_id: AtomicU64,
    closed: Arc<AtomicBool>,
    /// Frames read off the connection so far (`heard`).
    heard: Arc<AtomicU64>,
    /// The connection's writer and reader: a client dropped closes its connection both ways
    /// (a reader left running would keep a feed, and the node's task that feeds it).
    tasks: [tokio::task::AbortHandle; 2],
}

impl Drop for RpcClient {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

impl RpcClient {
    pub fn start(r: BoxRead, w: BoxWrite) -> RpcClient {
        let (tx, rx) = mpsc::channel::<Frame>(4096);
        let pending: Pending = Default::default();
        let subs: Subs = Default::default();
        let closed = Arc::new(AtomicBool::new(false));
        let heard = Arc::new(AtomicU64::new(0));
        let writer = {
            let closed = closed.clone();
            tokio::spawn(async move {
                if let Err(e) = write_loop(w, rx).await {
                    tracing::debug!("rpc writer ended: {e}");
                }
                closed.store(true, Ordering::Release);
            })
        };
        let reader = {
            let pending = pending.clone();
            let subs = subs.clone();
            let (closed, heard) = (closed.clone(), heard.clone());
            tokio::spawn(async move {
                let mut r = r;
                let mut buf = BytesMut::new();
                loop {
                    let read = read_frame(&mut r, &mut buf).await;
                    heard.fetch_add(
                        read.as_ref().is_ok_and(|f| f.is_some()) as u64,
                        Ordering::Relaxed,
                    );
                    match read {
                        Ok(Some(f)) if f.kind == Kind::Push => {
                            let id = f.req_id;
                            let tx = subs.lock().get(&id).cloned();
                            if let Some(tx) = tx {
                                // Backpressure: a slow subscriber stalls this
                                // connection's reader, and TCP flow
                                // control then stalls the server's push.
                                if tx.send(f).await.is_err() {
                                    subs.lock().remove(&id);
                                }
                            }
                        }
                        Ok(Some(f)) => {
                            let call = pending.lock().remove(&f.req_id);
                            if let Some(tx) = call {
                                let _ = tx.send(f);
                            } else if f.kind == Kind::Error {
                                // a feed the node refused: its answer, then its end (the
                                // subscriber is told at once, not by a timeout)
                                let sub = subs.lock().remove(&f.req_id);
                                if let Some(tx) = sub {
                                    let _ = tx.send(f).await;
                                }
                            } else {
                                // a feed's answer to a change of it (`Kind::SubscribeMany`), in
                                // order with its pushes
                                let tx = subs.lock().get(&f.req_id).cloned();
                                if let Some(tx) = tx {
                                    let _ = tx.send(f).await;
                                }
                            }
                        }
                        Ok(None) => break,
                        Err(e) => {
                            tracing::debug!("rpc reader ended: {e}");
                            break;
                        }
                    }
                }
                closed.store(true, Ordering::Release);
                pending.lock().clear(); // wakes all waiters with an error
                subs.lock().clear(); // ends all subscriptions
            })
        };
        RpcClient {
            tx,
            pending,
            subs,
            next_id: AtomicU64::new(1),
            closed,
            heard,
            tasks: [writer.abort_handle(), reader.abort_handle()],
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// How many frames have come over the connection: one that brought none while a request
    /// timed out has stalled, for all its holder can tell (a node's peer link: `peer_raw`).
    pub fn heard(&self) -> u64 {
        self.heard.load(Ordering::Relaxed)
    }

    /// Opens a server-push stream: sends one request and returns the
    /// receiver of every `Push` frame carrying its req_id. The stream ends
    /// when the connection closes.
    pub async fn subscribe(
        &self,
        kind: Kind,
        body: bytes::Bytes,
        buffer: usize,
    ) -> Result<mpsc::Receiver<Frame>> {
        Ok(self.feed(kind, body, buffer).await?.1)
    }

    /// `subscribe`, with the feed's req_id, on which `again` sends it more (a change of a feed
    /// of several streams: `Kind::SubscribeMany`). Its answers come with its pushes.
    pub async fn feed(
        &self,
        kind: Kind,
        body: bytes::Bytes,
        buffer: usize,
    ) -> Result<(u64, mpsc::Receiver<Frame>)> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(buffer);
        self.subs.lock().insert(id, tx);
        // (registered, then checked: a reader that ends after this lets go of it)
        if self.is_closed() {
            self.subs.lock().remove(&id);
            bail!("connection closed");
        }
        self.again(Frame::new(kind, id, body)).await?;
        Ok((id, rx))
    }

    /// Sends a frame on a feed's req_id (`feed`).
    pub async fn again(&self, f: Frame) -> Result<()> {
        (self.tx.send(f).await).map_err(|_| anyhow!("connection closed"))
    }

    /// A request and its answer; the node's `Kind::Error` answer is an error here.
    pub async fn call(&self, kind: Kind, body: bytes::Bytes, timeout: Duration) -> Result<Frame> {
        Self::answer(self.raw(kind, body, timeout).await?)
    }

    /// A node's answer, or the error it answered with.
    pub fn answer(f: Frame) -> Result<Frame> {
        if f.kind == Kind::Error {
            bail!("remote error: {}", String::from_utf8_lossy(&f.body));
        }
        Ok(f)
    }

    /// A request and its answer as the node sent it, `Kind::Error` included (a node that
    /// passes the answer on does not read it): an error here is the connection's.
    pub async fn raw(&self, kind: Kind, body: bytes::Bytes, timeout: Duration) -> Result<Frame> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id, tx);
        // (registered, then checked: the reader marks the connection closed before it lets go
        // of those waiting, so one that ends after this check drops this one too)
        if self.is_closed() {
            self.pending.lock().remove(&id);
            bail!("connection closed");
        }
        let res = tokio::time::timeout(timeout, async {
            self.tx
                .send(Frame::new(kind, id, body))
                .await
                .map_err(|_| anyhow!("connection closed"))?;
            rx.await.map_err(|_| anyhow!("connection closed"))
        })
        .await;
        match res {
            Ok(r) => r,
            Err(_) => {
                self.pending.lock().remove(&id);
                bail!("rpc timeout after {timeout:?}")
            }
        }
    }
}

/// The frame reader faces the network: any byte stream, cut into any reads, yields the frames
/// written to it in order and then a clean end, or an error, never a panic.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// Hands out the stream in the given read sizes.
    struct Chunks(Vec<u8>, Vec<usize>, usize);

    impl AsyncRead for Chunks {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            out: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let Chunks(b, sizes, at) = &mut *self;
            let n = sizes.get(*at).copied().unwrap_or(usize::MAX);
            *at += 1;
            let n = n.max(1).min(out.remaining()).min(b.len());
            out.put_slice(&b[..n]);
            b.drain(..n);
            Poll::Ready(Ok(()))
        }
    }

    /// Why: the shared budget (`Meter`) is what bounds the memory a node gives to requests
    /// across its connections. A frame's body was read into its connection's buffer before
    /// it asked the budget for room, so a sender's connections each held a frame's bytes the
    /// budget did not count (precog#206). A frame now waits for room before a byte of its
    /// body is reserved: with the budget held, its connection's buffer stays at a read's
    /// size; with room, the frame comes whole with the permit that holds it.
    #[tokio::test]
    async fn model_admitted_a_frame_waits_for_room_before_its_body_is_reserved() {
        let len = 1 << 20;
        let frame = |id| {
            let mut out = BytesMut::new();
            Frame::new(Kind::Append, id, bytes::Bytes::from(vec![7u8; len - 9]))
                .encode_into(&mut out);
            out.to_vec()
        };
        let meter = Meter::new(len + 4);
        let held = meter.admit(len + 4).await.unwrap();
        let (mut tx, mut rx) = tokio::io::duplex(64 << 10);
        let sent = frame(1);
        tokio::spawn(async move {
            let _ = tx.write_all(&sent).await;
            std::future::pending::<()>().await;
        });
        let mut buf = BytesMut::new();
        let wait = Duration::from_millis(200);
        let read = tokio::time::timeout(wait, read_frame_admitted(&mut rx, &mut buf, &meter));
        assert!(read.await.is_err(), "waits for room");
        assert!(
            buf.capacity() <= 128 << 10,
            "{} bytes before room",
            buf.capacity()
        );
        drop(held);
        let (f, room) = read_frame_admitted(&mut rx, &mut buf, &meter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((f.req_id, f.body.len()), (1, len - 9));
        assert!(
            meter.room.available_permits() == 0 && room.is_some(),
            "held by the permit"
        );
        drop(room);
        assert_eq!(meter.room.available_permits(), len + 4);
        // a clean end between frames, and one inside a frame's length
        let mut none = Chunks(vec![], vec![], 0);
        assert!(
            read_frame_admitted(&mut none, &mut buf, &meter)
                .await
                .unwrap()
                .is_none()
        );
        let mut cut = Chunks(vec![1, 2], vec![], 0);
        assert!(
            read_frame_admitted(&mut cut, &mut BytesMut::new(), &meter)
                .await
                .is_err()
        );
        let mut bad = Chunks(vec![2, 0, 0, 0], vec![], 0);
        let e = read_frame_admitted(&mut bad, &mut BytesMut::new(), &meter).await;
        assert!(e.unwrap_err().to_string().contains("bad frame length"));
    }

    /// Why: senders that stall inside their bodies held the whole budget until their
    /// deadline, and a small request behind them (a status, a read) waited as long: the node
    /// did not answer (precog#206's scenario). Bodies on their way hold half the budget at
    /// most; a small frame finds room in the rest.
    #[tokio::test]
    async fn model_admitted_stalled_bodies_leave_half_the_budget_to_small_frames() {
        let len = 1 << 20;
        let meter = Meter::new(2 * (len + 4));
        let mut stalled = vec![];
        for _ in 0..3 {
            let (mut tx, rx) = tokio::io::duplex(64 << 10);
            let m = meter.clone();
            tokio::spawn(async move {
                let _ = tx.write_all(&(len as u32).to_le_bytes()).await;
                std::future::pending::<()>().await;
            });
            stalled.push(tokio::spawn(async move {
                let mut rx = rx;
                read_frame_admitted(&mut rx, &mut BytesMut::new(), &m).await
            }));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            meter.held() <= len + 4,
            "{} held by stalled bodies",
            meter.held()
        );
        let mut small = BytesMut::new();
        Frame::new(Kind::Control, 9, bytes::Bytes::from_static(b"{}")).encode_into(&mut small);
        let mut r = Chunks(small.to_vec(), vec![], 0);
        let wait = Duration::from_secs(2);
        let mut buf = BytesMut::new();
        let got = tokio::time::timeout(wait, read_frame_admitted(&mut r, &mut buf, &meter));
        let (f, _room) = got.await.expect("room for a small frame").unwrap().unwrap();
        assert_eq!(f.req_id, 9);
        stalled.iter().for_each(|t| t.abort());
    }

    /// Why: room admitted for a frame is room no other sender has. A sender that states a
    /// length and trickles the body would hold it for as long as it liked: the body must come
    /// within `deadline(BODY_WAIT, len)`, or the read fails and the room is free again.
    #[tokio::test(start_paused = true)]
    async fn model_admitted_a_body_that_trickles_past_its_deadline_frees_its_room() {
        let len = 1 << 20;
        let meter = Meter::new(len + 4);
        let (mut tx, mut rx) = tokio::io::duplex(64 << 10);
        tokio::spawn(async move {
            let _ = tx.write_all(&(len as u32).to_le_bytes()).await;
            let _ = tx.write_all(&[3u8; 100]).await;
            std::future::pending::<()>().await;
        });
        let started = crate::clock::now();
        let e = read_frame_admitted(&mut rx, &mut BytesMut::new(), &meter).await;
        assert!(e.unwrap_err().to_string().contains("too slowly"));
        assert!(crate::clock::now() - started >= deadline(BODY_WAIT, len));
        assert_eq!(
            meter.room.available_permits(),
            len + 4,
            "its room is free again"
        );
    }

    /// Why: a read is a system call. A reader that asked for less than 64 KiB when it knew
    /// no length yet made one per frame header, a hundred where one does.
    #[tokio::test]
    async fn small_frames_are_read_in_one_read_of_64_kib() {
        let mut b = BytesMut::new();
        for id in 0..100 {
            Frame::new(Kind::Push, id, bytes::Bytes::from_static(&[7; 20])).encode_into(&mut b);
        }
        let mut r = Chunks(b.to_vec(), vec![], 0);
        let mut buf = BytesMut::new();
        let mut n = 0;
        while read_frame(&mut r, &mut buf).await.unwrap().is_some() {
            n += 1;
        }
        assert_eq!((n, r.2), (100, 2), "one read of the frames, one of the end");
    }

    /// Why: as `small_frames_are_read_in_one_read_of_64_kib`, for the reader a node serves
    /// clients with: one read of 64 KiB for a hundred small frames, not one per header.
    #[tokio::test]
    async fn model_admitted_small_frames_are_read_in_one_read_of_64_kib() {
        let mut b = BytesMut::new();
        for id in 0..100 {
            Frame::new(Kind::Push, id, bytes::Bytes::from_static(&[7; 20])).encode_into(&mut b);
        }
        let mut r = Chunks(b.to_vec(), vec![], 0);
        let (mut buf, meter) = (BytesMut::new(), Meter::new(1 << 20));
        let mut n = 0;
        while read_frame_admitted(&mut r, &mut buf, &meter)
            .await
            .unwrap()
            .is_some()
        {
            n += 1;
        }
        assert_eq!((n, r.2), (100, 2), "one read of the frames, one of the end");
    }

    /// Why: a body on its way holds its own bytes of the budget's half for bodies in flight
    /// (all of the half at most), so the half is shared by the bodies that fit in it; and a
    /// frame of a read's 64 KiB or less holds none of it, so small requests are never held
    /// behind stalled bodies.
    #[tokio::test]
    async fn model_admitted_a_body_on_its_way_holds_its_bytes_of_the_half() {
        let meter = Meter::new(8 << 20);
        let half = meter.unread.available_permits();
        let held = async |len: usize| {
            let (mut tx, mut rx) = tokio::io::duplex(64 << 10);
            tokio::spawn(async move {
                let _ = tx.write_all(&(len as u32).to_le_bytes()).await;
                let _ = tx.write_all(&[1u8; 9]).await;
                std::future::pending::<()>().await;
            });
            let m = meter.clone();
            let read = tokio::spawn(async move {
                let _ = read_frame_admitted(&mut rx, &mut BytesMut::new(), &m).await;
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let held = half - meter.unread.available_permits();
            read.abort();
            let _ = read.await;
            held
        };
        assert_eq!(held(2000).await, 0);
        assert_eq!(held(64 << 10).await, 0);
        assert_eq!(held(100_000).await, 100_004);
        assert_eq!(held(6 << 20).await, half);
    }

    #[tokio::test]
    async fn small_frames_detach_from_large_receive_slab_while_large_frames_stay_zero_copy() {
        let cap = 64 * 1024;
        // Body just below cap/4 detaches from the 64 KiB slab.
        let mut small_buf = BytesMut::with_capacity(cap);
        let slab_start = small_buf.as_ptr() as usize;
        let slab_end = slab_start + small_buf.capacity();
        let small_len = small_buf.capacity() / 4 - 1;
        Frame::new(Kind::Append, 1, bytes::Bytes::from(vec![1u8; small_len]))
            .encode_into(&mut small_buf);
        let mut empty = Chunks(vec![], vec![], 0);
        let f = read_frame(&mut empty, &mut small_buf)
            .await
            .unwrap()
            .unwrap();
        let p = f.body.as_ptr() as usize;
        assert!(
            p < slab_start || p >= slab_end,
            "small frame pinned the 64 KiB receive slab"
        );

        // Body at cap/4 stays zero-copy inside the slab.
        let mut big_buf = BytesMut::with_capacity(cap);
        let slab_start = big_buf.as_ptr() as usize;
        let slab_end = slab_start + big_buf.capacity();
        let big_len = big_buf.capacity() / 4;
        Frame::new(Kind::Append, 2, bytes::Bytes::from(vec![2u8; big_len]))
            .encode_into(&mut big_buf);
        let mut empty = Chunks(vec![], vec![], 0);
        let f = read_frame(&mut empty, &mut big_buf).await.unwrap().unwrap();
        let p = f.body.as_ptr() as usize;
        assert!(
            p >= slab_start && p < slab_end,
            "large frame should stay zero-copy in its receive slab"
        );
    }

    /// Records the size of each write.
    struct Writes(Vec<usize>);

    impl tokio::io::AsyncWrite for Writes {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            b: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.0.push(b.len());
            Poll::Ready(Ok(b.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// Why: a write and a flush per frame is two system calls a frame. The frames queued
    /// while one is written go out together, up to 4 MiB a write, not more: what is queued
    /// is held twice while it is copied into the write.
    #[tokio::test]
    async fn queued_frames_go_out_together_in_writes_of_up_to_4_mib() {
        let (tx, rx) = mpsc::channel(8);
        let body = bytes::Bytes::from(vec![0; (1 << 20) - 13]); // 1 MiB a frame
        for id in 0..5 {
            tx.send(Frame::new(Kind::Push, id, body.clone()))
                .await
                .unwrap();
        }
        drop(tx);
        let mut w = Writes(vec![]);
        write_frames(&mut w, rx, &None).await.unwrap();
        assert_eq!(w.0, [4 << 20, 1 << 20]);
    }

    /// Why: a frame's length is a u32 on the wire and a reader takes at most
    /// `MAX_FRAME_BYTES`. One longer is not written, on either way out: cast, its length
    /// would wrap past 4 GiB and the reader would take its body's bytes for frames (whoever
    /// put them there would speak for the node); within u32 the reader closes the
    /// connection on it anyway. The writer fails and the connection closes instead.
    #[tokio::test]
    async fn a_frame_over_the_limit_is_never_written() {
        let big = bytes::Bytes::from(vec![0; MAX_FRAME_BYTES - 9 + 1]);
        for vectored in [false, true] {
            let (tx, rx) = mpsc::channel(8);
            tx.send(Frame::new(Kind::Push, 1, big.clone()))
                .await
                .unwrap();
            drop(tx);
            let (r, written) = match vectored {
                true => {
                    let mut w = VectoredWrites(vec![]);
                    (write_frames(&mut w, rx, &None).await, w.0.len())
                }
                false => {
                    let mut w = Writes(vec![]);
                    (write_frames(&mut w, rx, &None).await, w.0.len())
                }
            };
            assert!(r.is_err(), "vectored {vectored}");
            assert_eq!(written, 0, "vectored {vectored}");
        }
        // (the largest frame a reader takes is written)
        let (tx, rx) = mpsc::channel(8);
        let most = bytes::Bytes::from(vec![0; MAX_FRAME_BYTES - 9]);
        tx.send(Frame::new(Kind::Push, 1, most)).await.unwrap();
        drop(tx);
        write_frames(&mut Writes(vec![]), rx, &None).await.unwrap();
    }

    struct VectoredWrites(Vec<(usize, usize)>);

    impl tokio::io::AsyncWrite for VectoredWrites {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            b: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.0.push((b.len(), 1));
            Poll::Ready(Ok(b.len()))
        }
        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bufs: &[std::io::IoSlice<'_>],
        ) -> Poll<std::io::Result<usize>> {
            let total: usize = bufs.iter().map(|b| b.len()).sum();
            self.0.push((total, bufs.len()));
            Poll::Ready(Ok(total))
        }
        fn is_write_vectored(&self) -> bool {
            true
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn queued_frames_go_out_together_in_vectored_writes_of_up_to_4_mib_and_32_frames() {
        // 5 x 1 MiB frames -> 2 vectored writes of 4 MiB (8 slices) and 1 MiB (2 slices)
        let (tx, rx) = mpsc::channel(8);
        let body = bytes::Bytes::from(vec![0; (1 << 20) - 13]);
        for id in 0..5 {
            tx.send(Frame::new(Kind::Push, id, body.clone()))
                .await
                .unwrap();
        }
        drop(tx);
        let mut w = VectoredWrites(vec![]);
        write_frames(&mut w, rx, &None).await.unwrap();
        assert_eq!(w.0, [(4 << 20, 8), (1 << 20, 2)]);

        // 33 small non-empty frames -> 2 vectored writes of 32 frames (64 slices) and 1 frame (2 slices)
        let (tx, rx) = mpsc::channel(40);
        let small = bytes::Bytes::from_static(&[7u8; 20]);
        for id in 0..33 {
            tx.send(Frame::new(Kind::Push, id, small.clone()))
                .await
                .unwrap();
        }
        drop(tx);
        let mut w = VectoredWrites(vec![]);
        write_frames(&mut w, rx, &None).await.unwrap();
        assert_eq!(w.0, [(32 * 33, 64), (33, 2)]);
    }

    /// Why: a live feed ends with its connection, and a node that carries another node's feed
    /// for a client ends it by dropping its connection to that node. A dropped client that
    /// went on reading would keep the feed, and its node's task, for good.
    #[tokio::test]
    async fn a_client_dropped_closes_its_connection_both_ways() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        let (r, w) = tokio::io::split(ours);
        let client = RpcClient::start(Box::new(r), Box::new(w));
        let (mut r, mut w) = tokio::io::split(theirs);
        let mut frame = BytesMut::new();
        Frame::new(Kind::Push, 7, bytes::Bytes::from_static(b"x")).encode_into(&mut frame);
        w.write_all(&frame).await.unwrap(); // (read while the client lives)
        drop(client);
        let closed = async {
            let mut buf = [0u8; 16];
            assert_eq!(r.read(&mut buf).await.unwrap(), 0, "it writes no more");
            // and it reads no more: the far end's writes fail, which ends a feed's task there
            while w.write_all(&frame).await.is_ok() {
                tokio::task::yield_now().await;
            }
        };
        let closed = tokio::time::timeout(Duration::from_secs(5), closed).await;
        closed.expect("the connection outlives its client");
    }

    /// Why: a holder tells a connection that stalled (a flow a middlebox forgot drops every
    /// segment, and the kernel gives up on it only after minutes of retransmits) from a slow
    /// request by whether anything came over it meanwhile (`heard`): every frame read counts,
    /// an answer and a feed's push alike, and a request that times out counts nothing.
    #[tokio::test(start_paused = true)]
    async fn every_frame_read_is_heard_and_a_timed_out_request_is_not() {
        use tokio::io::AsyncWriteExt;
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        let (r, w) = tokio::io::split(ours);
        let client = RpcClient::start(Box::new(r), Box::new(w));
        // the far end answers "answer", pushes twice on "push", and says nothing else
        let (mut r, mut w) = tokio::io::split(theirs);
        tokio::spawn(async move {
            let (mut buf, mut out) = (BytesMut::new(), BytesMut::new());
            while let Ok(Some(f)) = read_frame(&mut r, &mut buf).await {
                let (kind, n) = match &f.body[..] {
                    b"answer" => (Kind::ControlResp, 1),
                    b"push" => (Kind::Push, 2),
                    _ => continue,
                };
                for _ in 0..n {
                    Frame::new(kind, f.req_id, bytes::Bytes::new()).encode_into(&mut out);
                }
                w.write_all(&out).await.unwrap();
                out.clear();
            }
        });
        let t = Duration::from_millis(100);
        let ask =
            |body: &'static [u8]| client.raw(Kind::Control, bytes::Bytes::from_static(body), t);
        ask(b"silent").await.unwrap_err();
        assert_eq!(client.heard(), 0, "a timeout is nothing heard");
        ask(b"answer").await.unwrap();
        assert_eq!(client.heard(), 1);
        let mut rx = client
            .subscribe(Kind::Subscribe, bytes::Bytes::from_static(b"push"), 8)
            .await
            .unwrap();
        for _ in 0..2 {
            rx.recv().await.unwrap();
        }
        assert_eq!(client.heard(), 3, "a feed's pushes are heard");
    }

    fn read_all(bytes: Vec<u8>, sizes: Vec<usize>) -> (Vec<Frame>, Result<()>) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut r = Chunks(bytes, sizes, 0);
            let mut buf = BytesMut::new();
            let mut got = vec![];
            loop {
                match read_frame(&mut r, &mut buf).await {
                    Ok(Some(f)) => got.push(f),
                    Ok(None) => return (got, Ok(())),
                    Err(e) => return (got, Err(e)),
                }
            }
        })
    }

    proptest! {
        /// Why: a fixed deadline gave a large batch the time of a small one, and a busy peer
        /// answered it `Unknown` (`props_deadline` in tests/cluster.rs). The deadline grows with
        /// the bytes, never shrinks, and a small request keeps the base within a millisecond.
        #[test]
        fn a_deadline_grows_with_the_bytes_and_a_small_request_keeps_the_base(
            base_ms in 0u64..10_000,
            a in 0usize..(64 << 20),
            b in 0usize..(64 << 20),
        ) {
            let base = Duration::from_millis(base_ms);
            let (lo, hi) = (a.min(b), a.max(b));
            prop_assert!(deadline(base, lo) <= deadline(base, hi));
            prop_assert_eq!(deadline(base, 0), base);
            prop_assert!(deadline(base, lo % 4096) < base + Duration::from_millis(2));
            // 4 MB/s: 16 MiB gets about 4 s more
            prop_assert_eq!(deadline(base, 16 << 20) - base, Duration::from_micros(4 << 20));
            // (a caller that waits for good: `Client::connect_with_timeout(Duration::MAX)`)
            prop_assert_eq!(deadline(Duration::MAX, hi), Duration::MAX);
        }

        #[test]
        fn frames_read_back_in_order_however_the_stream_is_cut(
            frames in prop::collection::vec(
                (1u8..=10, any::<u64>(), prop::collection::vec(any::<u8>(), 0..64)), 0..8),
            sizes in prop::collection::vec(1usize..40, 0..64),
            cut in any::<prop::sample::Index>(),
        ) {
            let mut b = BytesMut::new();
            for (k, id, body) in &frames {
                Frame::new(Kind::from_u8(*k).unwrap(), *id, body.clone().into()).encode_into(&mut b);
            }
            let (got, end) = read_all(b.to_vec(), sizes.clone());
            prop_assert!(end.is_ok());
            prop_assert_eq!(got.len(), frames.len());
            for (f, (k, id, body)) in got.iter().zip(&frames) {
                prop_assert_eq!((f.kind as u8, f.req_id, &f.body[..]), (*k, *id, &body[..]));
            }
            // a stream cut inside a frame is an error after the frames before the cut
            let c = cut.index(b.len() + 1);
            let whole = frames.iter().scan(0, |at, f| { *at += 13 + f.2.len(); Some(*at) })
                .filter(|&e| e <= c).count();
            let (got, end) = read_all(b[..c].to_vec(), sizes);
            prop_assert_eq!(got.len(), whole);
            let boundary = c == 0 || frames.iter().scan(0, |at, f| { *at += 13 + f.2.len(); Some(*at) }).any(|e| e == c);
            prop_assert_eq!(end.is_ok(), boundary);
        }

        #[test]
        fn any_bytes_read_as_frames_or_an_error(
            bytes in prop::collection::vec(any::<u8>(), 0..256),
            sizes in prop::collection::vec(1usize..40, 0..16),
        ) {
            let _ = read_all(bytes, sizes);
        }

        /// Why: a frame's length is its sender's claim. One over the limit must be refused
        /// on the claim alone, before the node reserves or waits for a byte of it; under a
        /// lower limit (a hello, from nobody yet) the same.
        #[test]
        fn a_frame_over_the_limit_is_refused_on_its_length_alone(
            len in prop_oneof![0usize..32, any::<u32>().prop_map(|x| x as usize),
                (0usize..64).prop_map(|d| MAX_FRAME_BYTES - 32 + d)],
            max in prop_oneof![9usize..4096, Just(MAX_FRAME_BYTES), Just(usize::MAX)],
            sent in 0usize..16,
        ) {
            let ok = len >= 9 && len <= max && len <= MAX_FRAME_BYTES;
            prop_assert_eq!(frame_len_ok(len, max), ok);
            // the length and a few bytes of the frame, then nothing: refused at once, or the
            // reader waits for the rest having reserved no more than the frame it was promised
            let mut b = (len as u32).to_le_bytes().to_vec();
            b.extend(std::iter::repeat_n(1u8, sent.min(len)));
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let (r, cap) = rt.block_on(async {
                let mut r = Chunks(b, vec![], 0);
                let mut buf = BytesMut::new();
                let r = read_frame_max(&mut r, &mut buf, max).await;
                (r, buf.capacity())
            });
            if !ok {
                prop_assert!(r.unwrap_err().to_string().contains("bad frame length"));
                prop_assert!(cap <= 64 * 1024 + 16, "{} bytes reserved for a refused frame", cap);
            } else if sent >= len {
                prop_assert!(r.unwrap().is_some());
            } else {
                prop_assert!(r.is_err(), "closed mid-frame");
                prop_assert!(cap <= 2 * (len + 4) + 64 * 1024);
            }
        }

        /// Why: what one request may hold (`Meter::limit`) is the budget a meter was made with,
        /// at least 1 and at most `u32::MAX`: a door takes a body's room by it (`Http::body`),
        /// and a limit of 0 would let no body take any.
        #[test]
        fn a_meter_s_limit_is_its_budget_within_what_it_counts(n in any::<u64>()) {
            let n = n as usize;
            prop_assert_eq!(Meter::new(n).limit(), n.clamp(1, u32::MAX as usize));
            prop_assert_eq!(Meter::new(0).limit(), 1);
            prop_assert_eq!(Meter::new(usize::MAX).limit(), u32::MAX as usize);
        }

        /// Why: a meter is what stands between a sender and the node's memory. If it ever
        /// admits more than its limit the node grows; if it admits less than fits, or loses
        /// room when a permit is given back, senders stall for good.
        #[test]
        fn a_meter_never_admits_more_than_its_limit_and_gives_all_of_it_back(
            limit in 1usize..64,
            ops in prop::collection::vec((0usize..96, any::<prop::sample::Index>(), any::<bool>()), 1..40),
        ) {
            use futures::FutureExt;
            let m = Meter::new(limit);
            let mut held: Vec<(OwnedSemaphorePermit, usize)> = vec![];
            for (bytes, which, give_back) in ops {
                if give_back && !held.is_empty() {
                    drop(held.remove(which.index(held.len())));
                } else {
                    let cost = bytes.min(limit);
                    let fits = held.iter().map(|h| h.1).sum::<usize>() + cost <= limit;
                    match m.admit(bytes).now_or_never().map(|p| p.expect("open")) {
                        Some(p) => {
                            prop_assert!(fits, "{} bytes admitted over the limit", bytes);
                            held.push((p, cost));
                        }
                        None => prop_assert!(!fits, "{} bytes that fit were not admitted", bytes),
                    }
                }
                prop_assert_eq!(m.held(), held.iter().map(|h| h.1).sum::<usize>());
                prop_assert!(m.held() <= limit);
            }
            held.clear();
            prop_assert_eq!(m.held(), 0);
            // more than the whole limit passes alone
            prop_assert!(m.admit(limit + 1).now_or_never().is_some());
        }

        /// Why: what a connection has queued for its socket is counted from the moment its
        /// room is taken until it is written. A frame queued and not counted is memory a
        /// reader that stops reading gets for free; a frame written and still counted is a
        /// connection that stalls with an idle socket.
        #[test]
        fn a_connections_queue_holds_no_more_than_its_meter_until_the_socket_takes_it(
            limit in 8usize..64,
            frames in prop::collection::vec((0usize..80, prop::option::of(0usize..80)), 1..24),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async {
                let meter = Meter::new(limit);
                let (tx, rx) = mpsc::channel(64);
                let out = Out::metered(tx, meter.clone());
                // a socket that takes nothing until told to
                let (w, mut r) = tokio::io::duplex(1);
                let (m, n) = (meter.clone(), frames.len());
                let sender = tokio::spawn(async move {
                    for (len, room) in frames {
                        let mut room = match room {
                            Some(r) => {
                                // room is taken before the answer is made: the meter holds it
                                let got = out.room(r).await.expect("room, on a metered connection");
                                assert_eq!(got.num_permits(), r.min(limit));
                                assert!(m.held() >= got.num_permits());
                                Some(got)
                            }
                            None => None,
                        };
                        assert!(m.held() <= limit);
                        assert!(out.send(Frame::new(Kind::Push, 1, vec![0u8; len].into()), &mut room).await);
                        assert!(m.held() <= limit);
                    }
                });
                let writer = tokio::spawn(write_loop_metered(w, rx, Some(meter.clone())));
                // stalled: the sender stops once the meter is full, and holds no more
                tokio::time::sleep(Duration::from_millis(5)).await;
                assert!(meter.held() <= limit);
                // read: every frame arrives, and everything is given back
                let mut buf = BytesMut::new();
                for _ in 0..n {
                    assert!(read_frame(&mut r, &mut buf).await.unwrap().is_some());
                }
                sender.await.unwrap();
                drop(r);
                let _ = writer.await;
                assert_eq!(meter.held(), 0);
            });
        }

        /// Why: a handler or a feed that waits for room on a connection whose socket has died
        /// would wait for good, with whatever it holds: when the socket goes, the wait ends.
        #[test]
        fn a_sender_waiting_for_room_is_let_go_when_the_socket_is_gone(
            limit in 8usize..32,
            len in 8usize..64,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async {
                let meter = Meter::new(limit);
                let (tx, rx) = mpsc::channel(64);
                let out = Out::metered(tx, meter.clone());
                let (w, r) = tokio::io::duplex(1);
                let writer = tokio::spawn(write_loop_metered(w, rx, Some(meter)));
                let sender = tokio::spawn(async move {
                    // more than the meter and the socket take: the last ones wait
                    let mut sent = 0;
                    while out.send(Frame::new(Kind::Push, 1, vec![0u8; len].into()), &mut None).await {
                        sent += 1;
                        assert!(sent < 1000, "the socket took nothing, yet nothing waited");
                    }
                    assert!(out.room(len).await.is_none());
                });
                tokio::time::sleep(Duration::from_millis(5)).await;
                assert!(!sender.is_finished(), "it waits for room");
                drop(r);
                assert!(writer.await.unwrap().is_err());
                tokio::time::timeout(Duration::from_secs(5), sender).await.expect("let go").unwrap();
            });
        }

        /// Why: vectored writes must put the exact same bytes on the wire as `Frame::encode_into`,
        /// even when the socket accepts partial slices or returns `WriteZero`.
        #[test]
        fn vectored_write_frames_matches_encode_under_partial_writes(
            frames in prop::collection::vec((0u8..4, any::<u64>(), prop::collection::vec(any::<u8>(), 0..96)), 1..40),
            caps in prop::collection::vec(1usize..24, 1..16),
        ) {
            struct ChunkedWriter {
                out: Vec<u8>,
                caps: Vec<usize>,
                step: usize,
                zero: bool,
                vectored_calls: usize,
            }
            impl tokio::io::AsyncWrite for ChunkedWriter {
                fn poll_write(
                    mut self: std::pin::Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                    buf: &[u8],
                ) -> std::task::Poll<std::io::Result<usize>> {
                    if self.zero {
                        return std::task::Poll::Ready(Ok(0));
                    }
                    let cap = self.caps[self.step % self.caps.len()];
                    self.step += 1;
                    let n = buf.len().min(cap);
                    self.out.extend_from_slice(&buf[..n]);
                    std::task::Poll::Ready(Ok(n))
                }
                fn poll_write_vectored(
                    mut self: std::pin::Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                    bufs: &[std::io::IoSlice<'_>],
                ) -> std::task::Poll<std::io::Result<usize>> {
                    if bufs.len() > 1 {
                        self.vectored_calls += 1;
                    }
                    if self.zero {
                        return std::task::Poll::Ready(Ok(0));
                    }
                    let mut left = self.caps[self.step % self.caps.len()];
                    self.step += 1;
                    let mut written = 0usize;
                    for b in bufs {
                        if left == 0 {
                            break;
                        }
                        let n = b.len().min(left);
                        self.out.extend_from_slice(&b[..n]);
                        written += n;
                        left -= n;
                    }
                    std::task::Poll::Ready(Ok(written))
                }
                fn is_write_vectored(&self) -> bool {
                    true
                }
                fn poll_flush(
                    self: std::pin::Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                ) -> std::task::Poll<std::io::Result<()>> {
                    std::task::Poll::Ready(Ok(()))
                }
                fn poll_shutdown(
                    self: std::pin::Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                ) -> std::task::Poll<std::io::Result<()>> {
                    std::task::Poll::Ready(Ok(()))
                }
            }

            let kinds = [Kind::Append, Kind::Ack, Kind::Push, Kind::Control];
            let mut want = BytesMut::new();
            let built: Vec<Frame> = frames
                .into_iter()
                .map(|(k, id, body)| {
                    let f = Frame::new(kinds[k as usize], id, bytes::Bytes::from(body));
                    f.encode_into(&mut want);
                    f
                })
                .collect();
            let has_multi_slice = built.len() > 1 || built.iter().any(|f| !f.body.is_empty());

            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let (got, vectored_calls, zero_err) = rt.block_on(async {
                let meter = Meter::new(1 << 20);
                let (tx, rx) = mpsc::channel(built.len() + 1);
                let out = Out::metered(tx, meter.clone());
                for f in built.clone() {
                    let mut none = None;
                    assert!(out.send(f, &mut none).await);
                }
                drop(out);
                let mut w = ChunkedWriter {
                    out: Vec::new(),
                    caps: caps.clone(),
                    step: 0,
                    zero: false,
                    vectored_calls: 0,
                };
                write_loop_metered(&mut w, rx, Some(meter.clone())).await.unwrap();
                assert_eq!(meter.held(), 0);

                let (tx2, rx2) = mpsc::channel(2);
                tx2.send(built[0].clone()).await.unwrap();
                drop(tx2);
                let mut wz = ChunkedWriter {
                    out: Vec::new(),
                    caps,
                    step: 0,
                    zero: true,
                    vectored_calls: 0,
                };
                let zero_err = write_loop(&mut wz, rx2).await.is_err();
                (w.out, w.vectored_calls, zero_err)
            });
            prop_assert_eq!(got, want.as_ref());
            prop_assert!(zero_err);
            if has_multi_slice {
                prop_assert!(vectored_calls > 0);
            }
        }
    }

    /// Why: a request or a feed begun as its connection's reader ends is told the connection
    /// closed. One registered just after the reader let go of those waiting was neither
    /// answered nor dropped: a request waited out its timeout (an append on a connection its
    /// node closed, as `client::model_append_many`'s `Fault::Close` does, but with another
    /// frame on its way) and a feed for ever. The reader ends on the runtime's thread while
    /// this one asks, at every offset the spin gives; once it has ended, neither is waiting.
    #[test]
    fn model_a_request_begun_as_its_connection_closes_is_not_left_waiting() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let _rt = rt.enter();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        for i in 0..20_000u32 {
            let (ours, theirs) = tokio::io::duplex(1024);
            let (r, w) = tokio::io::split(ours);
            let c = RpcClient::start(Box::new(r), Box::new(w));
            rt.spawn(async move { drop(theirs) });
            (0..i % 64).for_each(|_| std::hint::spin_loop());
            let hour = Duration::from_secs(3600);
            let mut ask = std::pin::pin!(c.raw(Kind::Control, bytes::Bytes::new(), hour));
            let asked = ask.as_mut().poll(&mut cx);
            let feed = c.feed(Kind::Subscribe, bytes::Bytes::new(), 1);
            let fed = std::pin::pin!(feed).poll(&mut cx);
            while !c.tasks[1].is_finished() {
                std::thread::yield_now();
            }
            assert!(
                asked.is_ready() || ask.poll(&mut cx).is_ready(),
                "request left waiting, {i}"
            );
            if let Poll::Ready(Ok((_, mut rx))) = fed {
                let r = rx.try_recv();
                assert!(
                    matches!(r, Err(mpsc::error::TryRecvError::Disconnected)),
                    "feed left open, {i}"
                );
            }
            // (one told the connection closed takes itself back out: nothing stays registered)
            assert!(c.pending.lock().is_empty(), "request left registered, {i}");
            assert!(c.subs.lock().is_empty(), "feed left registered, {i}");
        }
    }
}
