//! Context extents' codec: an event stored as what it adds to what its writer log already holds
//! (docs/ARCHITECTURE.md, "Context extents"). Opt-in per stream (`Producer::set_extents`,
//! `Consumer::set_extents`); the broker stores the result as any events.
//!
//! A writer log keeps an *arena*: the bytes its events added, in order. An event is a *recipe*
//! (copies from the arena, copies from the log's previous event, short inline runs) and a
//! *literal*, the bytes it adds to the arena. An agent's request that repeats the conversation
//! so far costs what is new in it.
//!
//! An arena does not grow for ever: a *reset* event starts a new one and names nothing before
//! it. Every event says how far back its arena starts, so a reader that begins anywhere goes
//! back to that event, and one whose arena's start is gone (retention) passes over to the next
//! reset.
//!
//! One event's bytes (before the chunk tag of `Producer::set_chunked`, which this mode uses):
//!
//! ```text
//! VERSION (1 byte) | back | n_ops | op* | event_len | xxh3-64 of the event (8 bytes LE) | literal
//! op: 0 off len        copy from the arena (as it is after this event's literal)
//!     1 len bytes      inline
//!     3 off len        copy from the log's previous event
//! ```
//!
//! `back`, `n_ops`, `off`, `len` and `event_len` are LEB128 varints. `back` is the distance in
//! sequence numbers from this event's first chunk to the first chunk of its arena's reset
//! event (0: this event is the reset). Op 2 is kept for a tenant's shared blob and refused.
#![forbid(unsafe_code)]

use anyhow::{Context, Result, bail, ensure};
use std::collections::HashMap;
use xxhash_rust::xxh3::xxh3_64;

/// The largest event: a reader holds an event whole (and a chunked one in chunks until its
/// last), and a writer that never ends one must not grow it for ever.
pub const MAX_EVENT_BYTES: usize = 256 << 20;
/// The first byte of every event of this mode. A change to the format above changes it, and a
/// reader refuses a version it does not know.
pub const VERSION: u8 = 1;
/// A run shorter than this that nothing matches stays in the recipe: a changed counter, the
/// closing brackets. A longer one joins the arena.
pub const INLINE_MAX: usize = 48;
/// A reader refuses an arena larger than this: a writer that never resets must not grow it.
pub const ARENA_HARD_MAX: usize = 1 << 30;

/// An anchor is a window of this many bytes whose rolling hash hits a 1-in-64 pattern; where an
/// event's hash is an anchor's, the bytes are compared, and must be the arena's for at least
/// `MIN_MATCH` bytes back from there to be copied.
const WINDOW: usize = 64;
const MIN_MATCH: usize = 32;
const ANCHOR_MASK: u64 = 0x3f << 24;

/// When a producer starts a new arena. Both bound what a reader that starts in the middle reads
/// first, what a retention trim inside an arena makes unreadable (the rest of that arena's
/// events, per writer log), and what the two ends hold in memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extents {
    /// A reset after this many events.
    pub reset_events: u32,
    /// A reset once the arena holds this many bytes (at most `ARENA_HARD_MAX / 2`).
    pub arena_bytes: usize,
}

impl Default for Extents {
    fn default() -> Extents {
        Extents {
            reset_events: 64,
            arena_bytes: 32 << 20,
        }
    }
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    // (ten bytes hold 64 bits: a loop that cannot run on, whatever is done to its test)
    for _ in 0..10 {
        if v < 0x80 {
            break;
        }
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// A varint at `b[*i..]`: at most 10 bytes, and no bits past the 64th.
fn read_varint(b: &[u8], i: &mut usize) -> Result<u64, &'static str> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let c = *b.get(*i).ok_or("a recipe ends inside a number")?;
        *i += 1;
        if shift == 63 && c > 1 {
            return Err("a number over 64 bits");
        }
        v |= ((c & 0x7f) as u64) << shift;
        if c < 0x80 {
            break;
        }
    }
    Ok(v)
}

fn read_len(b: &[u8], i: &mut usize) -> Result<usize, &'static str> {
    usize::try_from(read_varint(b, i)?).map_err(|_| "a length over the address space")
}

fn get_varint(b: &[u8], i: &mut usize) -> Result<u64> {
    read_varint(b, i).map_err(anyhow::Error::msg)
}

fn get_len(b: &[u8], i: &mut usize) -> Result<usize> {
    read_len(b, i).map_err(anyhow::Error::msg)
}

// ponytail: byte at a time (about a gigabyte a second); compare words if a profile of large
// events shows these two
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

fn common_suffix(a: &[u8], b: &[u8]) -> usize {
    (a.iter().rev().zip(b.iter().rev()))
        .take_while(|(x, y)| x == y)
        .count()
}

const fn gear() -> [u64; 256] {
    let mut t = [0u64; 256];
    let (mut i, mut x) = (0, 0x9E37_79B9_7F4A_7C15u64);
    while i < 256 {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        t[i] = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
        i += 1;
    }
    t
}
static GEAR: [u64; 256] = gear();

/// Rolls the gear hash over `d` from `h` and calls `f(hash, end)` where the hash at `end` hits
/// the anchor pattern; `f` may skip ahead (the hash then starts again). Returns the hash after
/// `d`. After `WINDOW` bytes the hash depends on the last `WINDOW` bytes only (each byte's
/// term is shifted out).
fn anchors_of(mut h: u64, d: &[u8], mut f: impl FnMut(u64, usize) -> Option<usize>) -> u64 {
    // (at most a step per byte: it ends whatever `f` answers and whatever is done to it)
    let mut i = 0;
    for _ in 0..d.len() {
        let Some(&b) = d.get(i) else { break };
        h = (h << 1).wrapping_add(GEAR[b as usize]);
        i += 1;
        if h & ANCHOR_MASK == 0
            && let Some(to) = f(h, i)
        {
            (i, h) = (to, 0);
        }
    }
    h
}

#[derive(Clone, Copy, Debug)]
enum Op {
    /// From the arena.
    Copy { off: usize, len: usize },
    /// From the previous event.
    Prev { off: usize, len: usize },
    /// `len` bytes at `at` of the event being encoded.
    Inline { at: usize, len: usize },
}

/// One writer log's encoder: its arena, its previous event, and where the arena's anchors are.
/// It holds about 1.4 times the arena (at most `Extents::arena_bytes` and one event's literal)
/// plus the previous event; `bytes` says how much.
#[derive(Debug)]
pub struct Encoder {
    cfg: Extents,
    arena: Vec<u8>,
    prev: Vec<u8>,
    /// An anchor window's hash, and where in the arena the window ends.
    anchors: HashMap<u64, u32>,
    /// The rolling hash at the arena's end: windows across two literals are anchors too.
    arena_h: u64,
    /// Events since the reset, and the reset's sequence number. `None`: the next event resets.
    since: Option<(u32, u64)>,
}

impl Encoder {
    pub fn new(cfg: Extents) -> Encoder {
        Encoder {
            cfg: Extents {
                arena_bytes: cfg.arena_bytes.min(ARENA_HARD_MAX / 2),
                ..cfg
            },
            arena: vec![],
            prev: vec![],
            anchors: HashMap::new(),
            arena_h: 0,
            since: None,
        }
    }

    /// Forgets the arena: the next event is a reset. For a stream that has gone idle.
    pub fn park(&mut self) {
        *self = Encoder::new(self.cfg);
    }

    /// The bytes this encoder holds, about.
    pub fn bytes(&self) -> usize {
        self.arena.capacity() + self.prev.capacity() + self.anchors.capacity() * 13
    }

    /// The event as it is stored. `seq`: the sequence number its first chunk gets; a log's
    /// events are encoded in sequence order, and every one encoded must be appended (the next
    /// one names its bytes).
    pub fn encode(&mut self, seq: u64, ev: &[u8]) -> Result<Vec<u8>> {
        ensure!(
            ev.len() <= MAX_EVENT_BYTES,
            "an event of {} bytes is over {MAX_EVENT_BYTES}",
            ev.len()
        );
        let (n, base) = match self.since {
            Some((n, base))
                if n < self.cfg.reset_events
                    && self.arena.len() < self.cfg.arena_bytes
                    && seq > base =>
            {
                (n, base)
            }
            _ => {
                self.park();
                (0, seq)
            }
        };
        self.since = Some((n + 1, base));
        // what the previous event has in place, then what the arena has anywhere
        let mut p = common_prefix(ev, &self.prev);
        let mut s = common_suffix(&ev[p..], &self.prev[p..]);
        if p + s < INLINE_MAX {
            (p, s) = (0, 0);
        }
        let mut found = vec![];
        if p > 0 {
            found.push(Op::Prev { off: 0, len: p });
        }
        self.matches(ev, p, ev.len() - s, &mut found);
        if s > 0 {
            let off = self.prev.len() - s;
            found.push(Op::Prev { off, len: s });
        }
        // long unmatched runs join the arena, where the next event finds them
        let mut literal = vec![];
        let mut out = vec![VERSION];
        put_varint(&mut out, seq - base);
        put_varint(&mut out, found.len() as u64);
        for op in found {
            let op = match op {
                Op::Inline { at, len } if len >= INLINE_MAX => {
                    let off = self.arena.len() + literal.len();
                    literal.extend_from_slice(&ev[at..at + len]);
                    Op::Copy { off, len }
                }
                op => op,
            };
            match op {
                Op::Copy { off, len } | Op::Prev { off, len } => {
                    out.push(if matches!(op, Op::Copy { .. }) { 0 } else { 3 });
                    put_varint(&mut out, off as u64);
                    put_varint(&mut out, len as u64);
                }
                Op::Inline { at, len } => {
                    out.push(1);
                    put_varint(&mut out, len as u64);
                    out.extend_from_slice(&ev[at..at + len]);
                }
            }
        }
        put_varint(&mut out, ev.len() as u64);
        out.extend_from_slice(&xxh3_64(ev).to_le_bytes());
        out.extend_from_slice(&literal);
        let (base, anchors) = (self.arena.len(), &mut self.anchors);
        self.arena_h = anchors_of(self.arena_h, &literal, |h, end| {
            if base + end >= WINDOW {
                anchors.insert(h, (base + end) as u32);
            }
            None
        });
        self.arena.extend_from_slice(&literal);
        self.prev.clear();
        self.prev.extend_from_slice(ev);
        Ok(out)
    }

    /// Ops for `ev[from..to]`, which the previous event does not have in place: what the arena
    /// holds is copied, the rest is inline.
    fn matches(&self, ev: &[u8], from: usize, to: usize, ops: &mut Vec<Op>) {
        // `lit`: where the unmatched run starts
        let mut lit = from;
        anchors_of(0, &ev[from..to], |h, end| {
            let e = from + end;
            let at = *self.anchors.get(&h)? as usize;
            let back = common_suffix(&ev[lit..e], &self.arena[..at]);
            if back < MIN_MATCH {
                return None; // other bytes with this hash
            }
            let fwd = common_prefix(&ev[e..to], &self.arena[at..]);
            if lit < e - back {
                let len = e - back - lit;
                ops.push(Op::Inline { at: lit, len });
            }
            let (off, len) = (at - back, back + fwd);
            ops.push(Op::Copy { off, len });
            lit = e + fwd;
            Some(lit - from)
        });
        if lit < to {
            let len = to - lit;
            ops.push(Op::Inline { at: lit, len });
        }
    }
}

/// How far back an event's arena starts, and the rest of the event (its recipe and literal).
pub fn header(payload: &[u8]) -> Result<(u64, &[u8])> {
    let version = *payload.first().context("an event without a version")?;
    ensure!(
        version == VERSION,
        "extents version {version}, this reader knows {VERSION}"
    );
    let mut i = 1;
    let back = get_varint(payload, &mut i)?;
    Ok((back, &payload[i..]))
}

/// Whether `payload` (what `Encoder::encode` makes) is an event its writer log may hold at
/// sequence `seq`, as far as the bytes alone say: the version, an arena that starts in the
/// log, every op well formed and inside the recipe, the event's length what its ops make and
/// at most `MAX_EVENT_BYTES`, the hash there, copies within `ARENA_HARD_MAX`; and a reset's
/// copies inside its own literal, with no previous event to copy from. The bytes are a
/// stranger's (the HTTP door's `Http::append_encoded`): any are checked or refused, nothing is
/// allocated. A copy inside the arena the log holds, and the hash, need the arena: a decoder
/// of the log refuses an event that fails them (and its reader passes over to the next
/// reset). What it accepts, `check` accepts (`extents::props`). Ok: the event's length, as a
/// decoder rebuilds it.
pub fn check(payload: &[u8], seq: u64) -> Result<usize, &'static str> {
    let (&version, _) = payload.split_first().ok_or("an event without a version")?;
    if version != VERSION {
        return Err("an extents version this reader does not know");
    }
    let mut i = 1;
    let back = read_varint(payload, &mut i)?;
    if back > seq {
        return Err("an arena that starts before its log");
    }
    let n = read_varint(payload, &mut i)?;
    // the event's length; how far into the arena and into the previous event it copies
    let (mut total, mut arena, mut prev) = (0usize, 0usize, 0usize);
    for _ in 0..n {
        let tag = *payload.get(i).ok_or("a recipe ends inside an op")?;
        i += 1;
        let len = match tag {
            0 | 3 => {
                let (off, len) = (read_len(payload, &mut i)?, read_len(payload, &mut i)?);
                let end = off
                    .checked_add(len)
                    .ok_or("a copy past the address space")?;
                let to = if tag == 0 { &mut arena } else { &mut prev };
                *to = (*to).max(end);
                len
            }
            1 => {
                let len = read_len(payload, &mut i)?;
                if len > payload.len() - i {
                    return Err("an inline run past the recipe");
                }
                i += len;
                len
            }
            _ => return Err("a recipe op this format does not have"),
        };
        if len == 0 {
            return Err("an empty op");
        }
        total = (total.checked_add(len))
            .filter(|&t| t <= MAX_EVENT_BYTES)
            .ok_or("an event over MAX_EVENT_BYTES")?;
    }
    if read_len(payload, &mut i)? != total {
        return Err("an event's length is not what its ops make");
    }
    let literal = (payload.len() - i)
        .checked_sub(8)
        .ok_or("a recipe without its hash")?;
    if arena.max(literal) > ARENA_HARD_MAX || prev > MAX_EVENT_BYTES {
        return Err("a copy past what a log may hold");
    }
    // (a reset's arena is its literal, and nothing came before it)
    if back == 0 && (arena > literal || prev > 0) {
        return Err("a reset that copies what it does not hold");
    }
    Ok(total)
}

/// One writer log's decoder: the arena and the previous event. After an error it is of no use:
/// the log is read again from a reset.
#[derive(Debug, Default)]
pub struct Decoder {
    arena: Vec<u8>,
    prev: Vec<u8>,
}

impl Decoder {
    /// The bytes this decoder holds.
    pub fn bytes(&self) -> usize {
        self.arena.capacity() + self.prev.capacity()
    }

    /// The event of a recipe and literal (`header`'s rest), which must be the log's next. The
    /// bytes are a writer's: any are decoded or refused. Nothing is allocated for what they
    /// only claim: a recipe is checked whole (every copy inside the arena or the previous
    /// event, the event at most `MAX_EVENT_BYTES`, the arena at most `ARENA_HARD_MAX`) before
    /// a byte is copied, and the event is yielded only if it hashes to what the recipe says.
    pub fn decode(&mut self, body: &[u8]) -> Result<Vec<u8>> {
        let mut i = 0;
        let n = get_varint(body, &mut i)?;
        // (tag, offset, length); an inline run's offset is into `body`. Every op takes at
        // least two of the recipe's bytes, so the list is bounded by the recipe
        let (mut ops, mut total) = (vec![], 0usize);
        for _ in 0..n {
            let tag = *body.get(i).context("a recipe ends inside an op")?;
            i += 1;
            let (off, len) = match tag {
                0 | 3 => (get_len(body, &mut i)?, get_len(body, &mut i)?),
                1 => {
                    let len = get_len(body, &mut i)?;
                    ensure!(len <= body.len() - i, "an inline run past the recipe");
                    i += len;
                    (i - len, len)
                }
                _ => bail!("recipe op {tag}"),
            };
            ensure!(len > 0, "an empty op");
            total = total
                .checked_add(len)
                .filter(|&t| t <= MAX_EVENT_BYTES)
                .with_context(|| format!("an event over {MAX_EVENT_BYTES} bytes"))?;
            ops.push((tag, off, len));
        }
        ensure!(get_len(body, &mut i)? == total, "an event's length");
        let hash = body.get(i..i + 8).context("a recipe without its hash")?;
        let literal = &body[i + 8..];
        let arena = self.arena.len() + literal.len();
        ensure!(arena <= ARENA_HARD_MAX, "an arena over {ARENA_HARD_MAX}");
        for &(tag, off, len) in &ops {
            let within = match tag {
                0 => arena,
                3 => self.prev.len(),
                _ => continue,
            };
            ensure!(
                off.checked_add(len).is_some_and(|end| end <= within),
                "a copy of {len} bytes at {off} of {within}"
            );
        }
        self.arena.extend_from_slice(literal);
        let mut out = Vec::with_capacity(total);
        for (tag, off, len) in ops {
            let src = match tag {
                0 => &self.arena,
                3 => &self.prev,
                _ => body,
            };
            out.extend_from_slice(&src[off..off + len]);
        }
        ensure!(xxh3_64(&out).to_le_bytes() == hash, "an event's hash");
        self.prev.clone_from(&out);
        Ok(out)
    }
}

#[cfg(any(test, feature = "sessions"))]
#[doc(hidden)]
pub mod sessions {
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    pub enum Turn {
        /// the conversation gets a message
        Say(Vec<u8>),
        /// a byte of its header changes
        Edit(u8),
        /// its oldest message is dropped
        Forget,
        /// the other conversation goes on in this stream
        Switch,
        /// an event that shares nothing
        Other(Vec<u8>),
        /// the same request again
        Again,
        /// the producer lets go of its arena
        Park,
    }

    pub fn turns(n: usize) -> impl Strategy<Value = Vec<Turn>> {
        let bytes = |n| prop::collection::vec(any::<u8>(), 0..n);
        prop::collection::vec(
            prop_oneof![
                8 => bytes(260).prop_map(Turn::Say),
                1 => any::<u8>().prop_map(Turn::Edit),
                1 => Just(Turn::Forget),
                2 => Just(Turn::Switch),
                1 => bytes(400).prop_map(Turn::Other),
                1 => Just(Turn::Again),
                1 => Just(Turn::Park),
            ],
            0..n,
        )
    }

    /// The events of `turns` (`None`: a park before the next one).
    pub fn events(turns: &[Turn]) -> Vec<Option<Vec<u8>>> {
        let mut convs = [(vec![b'a'; 70], vec![]), (vec![b'b'; 90], vec![])];
        let (mut at, mut last) = (0, vec![]);
        let mut out = vec![];
        for t in turns {
            let (head, msgs): &mut (Vec<u8>, Vec<Vec<u8>>) = &mut convs[at];
            match t {
                Turn::Say(m) => msgs.push(m.clone()),
                Turn::Edit(b) => head[3] = *b,
                Turn::Forget => drop((!msgs.is_empty()).then(|| msgs.remove(0))),
                Turn::Switch => at = 1 - at,
                Turn::Other(_) | Turn::Again => {}
                Turn::Park => {
                    out.push(None);
                    continue;
                }
            }
            let (head, msgs) = &convs[at];
            last = match t {
                Turn::Other(b) => b.clone(),
                Turn::Again => last,
                _ => [&head[..], &msgs.concat()[..], b"]}"].concat(),
            };
            out.push(Some(last.clone()));
        }
        out
    }

    pub fn limits() -> impl Strategy<Value = super::Extents> {
        (1u32..7, 0usize..3000).prop_map(|(reset_events, arena_bytes)| super::Extents {
            reset_events,
            arena_bytes,
        })
    }
}

/// The codec as properties: whatever a session's events and the producer's limits, they come
/// back byte for byte; and whatever bytes a reader is handed, it rebuilds an event or refuses,
/// and accepts only a recipe that a decoder spelled out the slow way accepts.
#[cfg(test)]
mod props {
    use super::sessions::*;
    use super::*;
    use proptest::prelude::*;

    /// Encodes `events` as one writer log's, a sequence number each: what is stored.
    fn stored(cfg: Extents, events: &[Option<Vec<u8>>]) -> Vec<Vec<u8>> {
        let mut enc = Encoder::new(cfg);
        let mut out = vec![];
        for e in events {
            match e {
                Some(e) => out.push(enc.encode(out.len() as u64, e).unwrap()),
                None => enc.park(),
            }
        }
        out
    }

    /// A decoder that has read `stored`.
    fn replay(stored: &[Vec<u8>]) -> Decoder {
        let mut dec = Decoder::default();
        for s in stored {
            let (back, body) = header(s).unwrap();
            if back == 0 {
                dec = Decoder::default();
            }
            dec.decode(body).unwrap();
        }
        dec
    }

    proptest! {
        /// Why: the mode is only of use if every event comes back as it was sent, whatever
        /// the session did (grew, changed near the top, dropped old output, interleaved,
        /// repeated) and wherever the producer's limits made it start a new arena; and the
        /// limits must hold: an arena starts at least every `reset_events` events and stays
        /// within `arena_bytes` and one event.
        #[test]
        fn any_session_round_trips_within_its_limits(turns in turns(40), cfg in limits()) {
            let events = events(&turns);
            let sent: Vec<&Vec<u8>> = events.iter().flatten().collect();
            let mut enc = Encoder::new(cfg);
            let (mut dec, mut seq) = (Decoder::default(), 0u64);
            for e in &events {
                let Some(e) = e else {
                    enc.park();
                    continue;
                };
                let s = enc.encode(seq, e).unwrap();
                let (back, body) = header(&s).unwrap();
                prop_assert!(back < cfg.reset_events as u64 && back <= seq);
                if back == 0 {
                    dec = Decoder::default();
                }
                prop_assert_eq!(&dec.decode(body).unwrap(), e);
                let most = cfg.arena_bytes + e.len();
                prop_assert!(dec.arena.len() <= most, "{} of {}", dec.arena.len(), most);
                prop_assert_eq!(&dec.arena, &enc.arena);
                prop_assert!(enc.bytes() >= enc.arena.len() + e.len());
                prop_assert_eq!(dec.bytes(), dec.arena.capacity() + dec.prev.capacity());
                seq += 1;
            }
            prop_assert_eq!(seq as usize, sent.len());
        }

        /// Why: the reader's bytes are a writer's, over a network. Whatever they are, an event
        /// is rebuilt or refused, never a panic, and a refusal or an event is all there is.
        #[test]
        fn any_bytes_are_decoded_or_refused(
            turns in turns(6), bytes in prop::collection::vec(any::<u8>(), 0..200), cut: prop::sample::Index,
        ) {
            let mut dec = replay(&stored(Extents::default(), &events(&turns)));
            let _ = header(&bytes).map(|(_, body)| dec.decode(body));
            let _ = dec.decode(&bytes[cut.index(bytes.len() + 1)..]);
        }

        /// Why: bytes that pass the syntax reach the checks that matter: a copy may name only
        /// bytes the arena or the previous event holds. Any well-formed recipe is accepted
        /// exactly when a decoder spelled out the slow way accepts it, with the same event.
        #[test]
        fn a_recipe_is_accepted_only_if_every_copy_is_inside_what_the_log_holds(
            arena in prop::collection::vec(any::<u8>(), 0..60),
            prev in prop::collection::vec(any::<u8>(), 0..60),
            ops in prop::collection::vec(
                (prop_oneof![Just(0u8), Just(1), Just(3), 0u8..6], 0u64..80, 0u64..40, any::<bool>()), 0..6),
            literal in prop::collection::vec(any::<u8>(), 0..30),
            lie in prop_oneof![4 => Just(0u64), 1 => 1u64..3],
        ) {
            let mut dec = Decoder { arena: arena.clone(), prev: prev.clone() };
            let after = [&arena[..], &literal[..]].concat();
            // the slow way: each op's bytes, or None where it names what is not there
            let (mut body, mut want) = (vec![], Some(vec![]));
            put_varint(&mut body, ops.len() as u64);
            for &(tag, off, len, far) in &ops {
                // (now and then an offset no arena reaches)
                let off = if far { off << 57 } else { off };
                body.push(tag);
                let src = match tag {
                    0 => &after,
                    3 => &prev,
                    _ => &literal, // inline: any bytes
                };
                if tag == 1 {
                    let run = &src[..(len as usize).min(src.len())];
                    put_varint(&mut body, run.len() as u64);
                    body.extend_from_slice(run);
                    want = want.filter(|_| !run.is_empty()).map(|w| [&w[..], run].concat());
                    continue;
                }
                put_varint(&mut body, off);
                put_varint(&mut body, len);
                let run = usize::try_from(off).ok()
                    .and_then(|o| src.get(o..o.checked_add(len as usize)?))
                    .filter(|r| !r.is_empty() && (tag == 0 || tag == 3));
                want = want.zip(run).map(|(w, r)| [&w[..], r].concat());
            }
            let built = want.clone().unwrap_or_default();
            put_varint(&mut body, built.len() as u64 + lie);
            body.extend_from_slice(&xxh3_64(&built).to_le_bytes());
            body.extend_from_slice(&literal);
            let got = dec.decode(&body);
            match want.filter(|_| lie == 0) {
                Some(w) => {
                    prop_assert_eq!(got.unwrap(), w.clone());
                    prop_assert_eq!((dec.arena, dec.prev), (after, w));
                }
                None => prop_assert!(got.is_err(), "{:?}", got),
            }
        }

        /// Why: the event's hash is what stands between a damaged or mismatched event and a
        /// reader's caller. Any one byte changed, or the end cut off, and the event is refused
        /// (or is still the same event: a number written another way).
        #[test]
        fn a_damaged_event_is_refused(
            turns in turns(8), at: prop::sample::Index, flip in 1u8..=255, cut: bool,
        ) {
            let events = events(&turns);
            let sent: Vec<&Vec<u8>> = events.iter().flatten().collect();
            let stored = stored(Extents::default(), &events);
            let Some((last, before)) = stored.split_last() else { return Ok(()) };
            let mut dec = match header(last).unwrap().0 {
                0 => Decoder::default(),
                _ => replay(before),
            };
            let at = at.index(last.len());
            let mut bad = last.clone();
            match cut {
                true => bad.truncate(at),
                false => bad[at] ^= flip,
            }
            if let Ok(e) = header(&bad).and_then(|(_, body)| dec.decode(body)) {
                prop_assert_eq!(&e, *sent.last().unwrap());
            }
        }

        /// Why: the HTTP door takes a stranger's encoded events and checks them with no arena
        /// (`check`). It must take every event an encoder makes, at its sequence number, and
        /// refuse only what no decoder of its log would take: damaged (a byte changed, cut,
        /// grown) or any bytes, wherever `check` says yes is a decoder's to judge, and wherever
        /// a decoder of the log takes them `check` does too.
        #[test]
        fn check_takes_what_an_encoder_makes_and_refuses_only_what_a_decoder_refuses(
            turns in turns(8), cfg in limits(), at: prop::sample::Index, flip in 1u8..=255,
            how in 0u8..4, junk in prop::collection::vec(any::<u8>(), 0..40), seq_less in 0u64..3,
        ) {
            let events = events(&turns);
            let stored = stored(cfg, &events);
            for (seq, e) in stored.iter().enumerate() {
                let len = events.iter().flatten().nth(seq).unwrap().len();
                prop_assert_eq!(check(e, seq as u64), Ok(len), "event {}", seq);
            }
            let Some((last, before)) = stored.split_last() else { return Ok(()) };
            let seq = before.len() as u64;
            let back = header(last).unwrap().0;
            let base = (seq - back) as usize;
            let at = at.index(last.len());
            let mut bad = last.clone();
            match how {
                0 => bad.truncate(at),
                1 => bad[at] ^= flip,
                2 => bad.extend(&junk),
                _ => bad = junk.clone(),
            }
            // the decoder a reader of the log has for it: a new one at a reset, else the
            // log's from the event's arena
            if let Ok((b, body)) = header(&bad)
                && b <= seq
            {
                let mut dec = match b {
                    0 => Decoder::default(),
                    _ => replay(&before[base..]),
                };
                if let Ok(event) = dec.decode(body) {
                    prop_assert_eq!(check(&bad, seq), Ok(event.len()));
                }
            }
            // an arena that starts before the log is not one
            if back > 0 {
                prop_assert!(check(last, back - 1 - seq_less.min(back - 1)).is_err());
            }
            prop_assert!(check(&[], seq).is_err() && check(&[VERSION + 1], seq).is_err());
        }

        /// Why: every number of the format is a varint: each must come back as written, and a
        /// reader must not take bytes that encode no 64-bit number for one.
        #[test]
        fn a_number_round_trips_and_one_over_64_bits_is_refused(v: u64, more in 0u8..3) {
            let mut b = vec![];
            put_varint(&mut b, v);
            let mut i = 0;
            prop_assert_eq!(get_varint(&b, &mut i).unwrap(), v);
            prop_assert_eq!(i, b.len());
            prop_assert!(get_varint(&b[..b.len() - 1], &mut 0).is_err(), "cut short");
            // 9 full bytes, then a 10th that says more than the 64th bit, or goes on
            let mut long = vec![0xff; 9];
            long.push([2, 0x81, 0x7f][more as usize]);
            long.push(0);
            prop_assert!(get_varint(&long, &mut 0).is_err());
        }
    }

    fn session(calls: usize) -> Vec<Vec<u8>> {
        // a conversation of `calls` requests, each the one before and 300 new bytes
        let mut x = 7u64;
        let mut rand = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        };
        let mut conv = b"{\"system\":\"you are an agent\",\"messages\":[".to_vec();
        (0..calls)
            .map(|_| {
                conv.extend((0..300).map(|_| rand()));
                [&conv[..], b"]}"].concat()
            })
            .collect()
    }

    #[test]
    fn a_conversation_that_grows_is_stored_about_once() {
        // Why: this is what the mode is for. 40 requests of a conversation that grows by 300
        // bytes hold 250 KB; what is new in them is 12 KB. Stored: that, a recipe per event,
        // and the conversation again at each reset.
        let events = session(40);
        let logical: usize = events.iter().map(|e| e.len()).sum();
        let stored = |reset_events| {
            let mut enc = Encoder::new(Extents {
                reset_events,
                ..Default::default()
            });
            let stored = (events.iter().enumerate()).map(|(i, e)| enc.encode(i as u64, e).unwrap());
            stored.map(|s| s.len()).sum::<usize>()
        };
        assert_eq!(logical, 247_720);
        assert!(stored(64) < 12_000 + 40 * 30, "{}", stored(64));
        // a reset every 8 events stores the conversation so far 5 times
        assert!((30_000..45_000).contains(&stored(8)), "{}", stored(8));
        // an event that shares nothing costs itself and under 20 bytes
        let mut enc = Encoder::new(Extents::default());
        assert!(enc.encode(0, &events[0]).unwrap().len() < events[0].len() + 20);
    }

    /// An event's bytes as the format lays them out: `ops` as (tag, a, b) (an inline run's
    /// `a` is its length and `b` its byte), the event's length, `hash` bytes of hash.
    fn recipe(back: u64, ops: &[(u8, u64, u64)], len: u64, hash: usize, literal: &[u8]) -> Vec<u8> {
        let mut b = vec![VERSION];
        put_varint(&mut b, back);
        put_varint(&mut b, ops.len() as u64);
        for &(tag, x, y) in ops {
            b.push(tag);
            put_varint(&mut b, x);
            match tag {
                1 => b.extend(std::iter::repeat_n(y as u8, x as usize)),
                _ => put_varint(&mut b, y),
            }
        }
        put_varint(&mut b, len);
        b.extend(std::iter::repeat_n(0, hash));
        b.extend(literal);
        b
    }

    #[test]
    fn check_refuses_each_claim_the_bytes_cannot_back() {
        // Why: `check` is the HTTP door's only look at a stranger's recipe. Each thing it is
        // to refuse must be refused, by itself, and the same recipe without the fault taken.
        let max = MAX_EVENT_BYTES as u64;
        let good = recipe(0, &[(1, 3, 7), (0, 0, 4)], 7, 8, b"abcd");
        assert_eq!(check(&good, 0), Ok(7));
        assert_eq!(
            check(&recipe(2, &[(0, 10, 5), (3, 0, 9)], 14, 8, b""), 2),
            Ok(14)
        );
        // each bound, at the bound
        let hard = ARENA_HARD_MAX as u64;
        for (at, len) in [
            (recipe(1, &[(0, 0, max)], max, 8, b""), max),
            (recipe(1, &[(0, hard - 1, 1)], 1, 8, b""), 1),
            (recipe(1, &[(3, max - 1, 1)], 1, 8, b""), 1),
        ] {
            assert_eq!(check(&at, 1), Ok(len as usize));
        }
        let bad = [
            (
                recipe(3, &[(0, 0, 4)], 4, 8, b""),
                2,
                "an arena that starts before its log",
            ),
            (recipe(0, &[(2, 0, 4)], 4, 8, b"abcd"), 0, "a recipe op"),
            (recipe(0, &[(0, 0, 0)], 0, 8, b"abcd"), 0, "an empty op"),
            (
                recipe(0, &[(0, 0, 4)], 5, 8, b"abcd"),
                0,
                "an event's length",
            ),
            (
                recipe(0, &[(0, 0, 4)], 4, 7, b""),
                0,
                "a recipe without its hash",
            ),
            (
                recipe(0, &[(0, 1, 4)], 4, 8, b"abcd"),
                0,
                "a reset that copies",
            ),
            (recipe(0, &[(3, 0, 1)], 1, 8, b""), 0, "a reset that copies"),
            (
                recipe(1, &[(0, 0, max), (0, 0, 1)], max + 1, 8, b""),
                1,
                "MAX_EVENT_BYTES",
            ),
            (
                recipe(1, &[(0, ARENA_HARD_MAX as u64, 1)], 1, 8, b""),
                1,
                "past what a log",
            ),
            (recipe(1, &[(3, max, 1)], 1, 8, b""), 1, "past what a log"),
            (
                recipe(1, &[(0, u64::MAX, 1)], 1, 8, b""),
                1,
                "the address space",
            ),
        ];
        for (bytes, seq, why) in bad {
            let said = check(&bytes, seq).unwrap_err();
            assert!(said.contains(why), "{said:?}, not {why:?}");
        }
        let mut inline = good.clone();
        inline.truncate(5);
        assert!(check(&inline, 0).unwrap_err().contains("past the recipe"));
        // an inline run that ends where the bytes do: the next op is missing, not the run
        let mut ends = good.clone();
        ends.truncate(8);
        assert!(check(&ends, 0).unwrap_err().contains("inside an op"));
        let mut ops = good.clone();
        ops.truncate(3);
        assert!(check(&ops, 0).unwrap_err().contains("inside an op"));
        assert!(check(&[], 0).unwrap_err().contains("without a version"));
        assert!(check(&[VERSION + 1], 0).unwrap_err().contains("version"));
    }

    #[test]
    fn a_recipe_s_claims_cost_nothing_before_they_are_checked() {
        // Why: a reader must not allocate what the bytes merely claim. A recipe of a few
        // bytes that claims 2^60 ops, a copy of 2^62 bytes, an event of 2^40 bytes, or more
        // of an arena than a reader holds, is refused, and the decoder holds what it held.
        let mut dec = Decoder::default();
        dec.decode(
            header(
                &Encoder::new(Extents::default())
                    .encode(0, &[7; 100])
                    .unwrap(),
            )
            .unwrap()
            .1,
        )
        .unwrap();
        let held = dec.bytes();
        let recipe = |parts: &[u64], tail: &[u8]| {
            let mut b = vec![];
            parts.iter().for_each(|&v| put_varint(&mut b, v));
            [&b[..], tail].concat()
        };
        let hash = [0u8; 8];
        for (bad, why) in [
            (recipe(&[1 << 60, 0, 0, 100], &[]), "ops it does not have"),
            (
                recipe(&[1, 0, 1 << 62, 1 << 62, 1 << 63], &hash),
                "a copy past the arena",
            ),
            (
                recipe(&[1, 0, 0, 1 << 40, 1 << 40], &hash),
                "an event over the bound",
            ),
            (
                recipe(&[1, 0, 0, usize::MAX as u64, 0], &hash),
                "a length that overflows",
            ),
            (
                recipe(&[1, 3, 50, 51, 51], &hash),
                "a copy past the previous event",
            ),
            (recipe(&[1, 1, 9], &[1, 2]), "an inline run past the recipe"),
            (recipe(&[1, 0, 0, 0, 0], &hash), "an empty op"),
            (
                recipe(&[1, 2, 0, 1, 1], &hash),
                "a shared blob, which this version has not",
            ),
            (recipe(&[1, 0, 0, 100, 100], &[0; 7]), "no hash"),
            (
                recipe(&[1, 0, 0, 100, 99], &hash),
                "a length that is not its ops'",
            ),
        ] {
            assert!(dec.decode(&bad).is_err(), "{why}");
            assert_eq!(dec.bytes(), held, "{why}");
        }
        // 300 copies of the arena are an event over the bound only when the arena is large;
        // here they are a legitimate 30 KB event, and its hash is what refuses this one
        let mut many = vec![];
        put_varint(&mut many, 300);
        (0..300).for_each(|_| many.extend([0, 0, 100]));
        put_varint(&mut many, 30_000);
        assert!(dec.decode(&[&many[..], &hash].concat()).is_err());
        // an arena past the reader's bound is refused before it is kept (the pages of this
        // one are never touched)
        let mut dec = Decoder {
            arena: vec![0; ARENA_HARD_MAX],
            prev: vec![],
        };
        let empty = xxh3_64(&[]).to_le_bytes();
        assert!(dec.decode(&recipe(&[0, 0], &empty)).unwrap().is_empty());
        let one_more = [recipe(&[0, 0], &empty), vec![0]].concat();
        assert!(dec.decode(&one_more).is_err() && dec.arena.len() == ARENA_HARD_MAX);
        assert!(header(&[]).is_err() && header(&[VERSION + 1, 0]).is_err());
        assert!(header(&[VERSION]).is_err(), "no distance back");
    }

    #[test]
    fn an_arena_has_an_anchor_about_every_64_bytes() {
        // Why: the index is what an open session costs in memory beside its arena, and what
        // finds a message that moved. One window in 64 is an anchor: more would grow the
        // index to the arena's own size, fewer would miss short messages.
        let mut enc = Encoder::new(Extents::default());
        let events = session(200);
        enc.encode(0, events.last().unwrap()).unwrap();
        let (arena, anchors) = (enc.arena.len(), enc.anchors.len());
        assert!(arena > 60_000, "{arena}");
        assert!(
            (arena / 96..arena / 48).contains(&anchors),
            "{anchors} in {arena}"
        );
        assert!(
            enc.bytes() >= arena + arena + anchors * 12,
            "the arena, the event, the index"
        );
        assert!(gear() == GEAR, "the table, built again at run time");
        // which windows are anchors is pinned: a change to the hash or its table changes what
        // every open session costs, and should be a decision
        let mut ends = vec![];
        let h = anchors_of(0, &events[20], |_, end| {
            ends.extend((end as u32).to_le_bytes());
            None
        });
        assert_eq!(
            (ends.len() / 4, xxh3_64(&ends), h),
            (94, 8773833970214974281, 8422712523066560196)
        );
        // and a message that moved (nothing before it in place) is found by them
        let moved = [
            b"a new header, then the old conversation: ",
            &events[150][41..],
        ]
        .concat();
        assert!(enc.encode(1, &moved).unwrap().len() < 200);
    }

    /// The tags of a stored event's ops, and its literal's length.
    fn ops_of(stored: &[u8]) -> (Vec<u8>, usize) {
        let body = header(stored).unwrap().1;
        let (mut i, mut tags) = (0, vec![]);
        for _ in 0..get_varint(body, &mut i).unwrap() {
            tags.push(body[i]);
            i += 1;
            let a = get_len(body, &mut i).unwrap();
            match tags.last() {
                Some(1) => i += a,
                _ => drop(get_varint(body, &mut i)),
            }
        }
        get_varint(body, &mut i).unwrap();
        (tags, body.len() - i - 8)
    }

    /// `n` bytes that repeat nothing.
    fn noise(seed: u8, n: usize) -> Vec<u8> {
        let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ seed as u64;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    #[test]
    fn what_an_event_shares_and_adds_goes_where_the_format_says() {
        // Why: the thresholds decide what a session costs. Bytes the previous event has in
        // place are named as that from 48 bytes on (below, naming them costs more than it
        // saves and pins the reader to the previous event for nothing); a new run of 48 bytes
        // or more joins the arena, where later events find it, and a shorter one stays in the
        // recipe; an arena starts again once it holds `arena_bytes`.
        let first = noise(1, 300);
        let stored_first = Encoder::new(Extents::default()).encode(0, &first).unwrap();
        let second = |edit: std::ops::Range<usize>| {
            let mut enc = Encoder::new(Extents::default());
            enc.encode(0, &first).unwrap();
            let mut e = first.clone();
            e[edit].iter_mut().for_each(|b| *b ^= 0xff);
            let stored = enc.encode(1, &e).unwrap();
            let mut dec = replay(std::slice::from_ref(&stored_first));
            assert_eq!(dec.decode(header(&stored).unwrap().1).unwrap(), e);
            ops_of(&stored)
        };
        assert_eq!(ops_of(&stored_first), (vec![0], 300), "all of it is new");
        // 10 bytes changed in the middle: the two sides from the previous event, 10 inline
        assert_eq!(second(100..110), (vec![3, 1, 3], 0));
        assert_eq!(
            second(100..147),
            (vec![3, 1, 3], 0),
            "47 new bytes stay inline"
        );
        assert_eq!(second(100..148), (vec![3, 0, 3], 48), "48 join the arena");
        // all but the first 48 bytes changed: those are worth naming; 47 are not
        assert_eq!(second(48..300), (vec![3, 0], 252));
        assert_eq!(second(47..300), (vec![0], 300));
        // an earlier request again, after another one (two conversations in one stream):
        // nothing of it is in place in the previous event, all of it is in the arena
        let other = noise(4, 300);
        let mut enc = Encoder::new(Extents::default());
        let stored: Vec<Vec<u8>> = ([&first, &other, &first].iter().enumerate())
            .map(|(i, e)| enc.encode(i as u64, e).unwrap())
            .collect();
        assert_eq!(
            ops_of(&stored[2]),
            (vec![0], 0),
            "one copy, from the arena's start"
        );
        assert_eq!(replay(&stored).prev, first);
        // a request that keeps the previous one's start, then has new bytes, an old request,
        // new bytes and another old one: each old one is one copy, each new run joins the arena
        let (a, b, start) = (noise(5, 400), noise(12, 150), noise(7, 100));
        let before = [&start[..], &noise(8, 300)].concat();
        let mixed = [&start[..], &noise(9, 60), &a, &noise(10, 60), &b].concat();
        let mut enc = Encoder::new(Extents::default());
        let stored: Vec<Vec<u8>> = ([&a, &b, &before, &mixed].iter().enumerate())
            .map(|(i, e)| enc.encode(i as u64, e).unwrap())
            .collect();
        assert_eq!(ops_of(&stored[3]), (vec![3, 0, 0, 0, 0], 120));
        assert_eq!(replay(&stored).prev, mixed);
        // the arena's bound: at it, the next event starts a new one
        let back_of_second = |arena_bytes| {
            let mut enc = Encoder::new(Extents {
                reset_events: 9,
                arena_bytes,
            });
            enc.encode(0, &first).unwrap();
            header(&enc.encode(1, &first).unwrap()).unwrap().0
        };
        assert_eq!((back_of_second(300), back_of_second(301)), (0, 1));
    }

    #[test]
    fn other_bytes_with_an_anchor_s_hash_are_not_copied() {
        // Why: the index is by hash, and a hash is not the bytes. Where an event's window has
        // an anchor's hash, what is copied is what compares equal, and nothing if that is
        // less than 32 bytes back: never a copy of bytes the arena does not hold, never an
        // empty one (a reader refuses those).
        let event = noise(2, 400);
        let mut hit = None;
        anchors_of(0, &event, |h, end| {
            hit = hit.or((end >= 100).then_some((h, end)));
            None
        });
        let (h, end) = hit.unwrap();
        for (same, copied) in [(0, false), (31, false), (32, true), (60, true)] {
            // an arena that ends with the event's `same` bytes before the window's end
            let arena = [&noise(3, 200)[..], &event[end - same..end]].concat();
            let mut enc = Encoder::new(Extents::default());
            let first = enc.encode(0, &arena).unwrap();
            enc.anchors.insert(h, arena.len() as u32);
            let stored = enc.encode(1, &event).unwrap();
            let mut dec = replay(&[first]);
            assert_eq!(dec.decode(header(&stored).unwrap().1).unwrap(), event);
            let want = match copied {
                true => (vec![0, 0, 0], 400 - same),
                false => (vec![0], 400),
            };
            assert_eq!(ops_of(&stored), want, "{same} bytes the same");
        }
    }

    #[test]
    fn an_event_over_the_readers_bound_is_not_encoded_and_a_sequence_that_goes_back_resets() {
        // Why: a reader refuses an event over `MAX_EVENT_BYTES`, so a producer must not store
        // one; and an encoder handed a sequence number at or below its arena's start (a caller's
        // mistake) must start a new arena rather than write a distance back that is wrong.
        let mut enc = Encoder::new(Extents::default());
        assert!(enc.encode(0, &vec![0; MAX_EVENT_BYTES + 1]).is_err());
        assert_eq!(enc.bytes(), 0, "and nothing is kept of it");
        let e = [9u8; 200];
        let back = |enc: &mut Encoder, seq| header(&enc.encode(seq, &e).unwrap()).unwrap().0;
        assert_eq!(
            [back(&mut enc, 5), back(&mut enc, 9), back(&mut enc, 5)],
            [0, 4, 0]
        );
        // (the same number again is a new arena too: a reader starts one at distance 0)
        let again = enc.encode(5, &e).unwrap();
        assert_eq!(replay(&[again]).prev, e);
        // the arena's bound is at most half the readers' hard one
        let huge = Extents {
            reset_events: 1,
            arena_bytes: usize::MAX,
        };
        assert_eq!(Encoder::new(huge).cfg.arena_bytes, ARENA_HARD_MAX / 2);
    }
}

/// `check` over every byte pattern of a short event (Kani): it never panics, ends, and takes
/// only an event of this version long enough for its smallest form (version, back, no ops,
/// a length and the hash: 12 bytes).
#[cfg(kani)]
mod proofs {
    #[kani::proof]
    // 10: the varint loop's ten steps (9 fails its unwinding assertion); every bound past
    // it only unrolls loops 16 bytes never reach (18 took Kani 4x as long)
    #[kani::unwind(10)]
    fn check_is_total_and_takes_only_a_whole_event() {
        let bytes: [u8; 16] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= bytes.len());
        let seq: u64 = kani::any();
        if super::check(&bytes[..len], seq).is_ok() {
            assert!(len >= 12 && bytes[0] == super::VERSION);
        }
    }
}
