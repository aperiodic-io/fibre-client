//! Events larger than a batch (docs/ARCHITECTURE.md): an event of any size up to
//! `MAX_EVENT_BYTES` travels as several events of its writer log, each with a one-byte tag. The
//! SDK cuts and reassembles them (`Producer::set_chunked`, `Consumer::set_chunked`); a node
//! reassembles them to rebuild one event of an extents stream (`crate::extents::rebuild`).
//!
//! **Appendable messages** (#192) ride on the same tags: a producer begins an event before it
//! knows its end (a reply generated as it is read), appends to it as it is written, and commits or aborts it.
//! Begin is a `FIRST` chunk, each append `MIDDLE` chunks, commit `LAST` chunks and abort one
//! `ABORT` tag, all ordinary events of the producer's writer log (`tagged`), so there is no
//! broker protocol. One message is open at a time in a writer log, and nothing else is sent
//! while it is (`Producer::begin` refuses). A reader takes the whole (`Assembly::push`: a
//! message is yielded once, at its commit, as an event cut by `chunks` is; an aborted or
//! unfinished one never) or the deltas (`Assembly::deltas`: each part as it arrives, tagged,
//! with the message's sequence). Either way a reader that resumes inside a message resumes at
//! its first chunk (`boundary`): a delta reader gets the message's parts again from its start,
//! so it rebuilds what it shows. Coalescing is the reader's, in the SDK as for A4, not at the
//! HTTP door: the door reads with the SDK's `Consumer`, so one reassembly serves both, where
//! coalescing at the door would leave SDK readers without it. Not yet on extents streams
//! (every stream of the HTTP door): an extents event is encoded against its arena whole.

use crate::proto::Event;
use anyhow::{Result, bail};

/// A chunked producer cuts an event into chunks of at most this many bytes: two fill one of
/// its batches.
pub const CHUNK_BYTES: usize = 512 << 10;
/// The largest event a chunked consumer puts back together (the codec's bound).
pub const MAX_EVENT_BYTES: usize = 256 << 20;
#[cfg(feature = "agents")]
const _: () = assert!(MAX_EVENT_BYTES == precog_extents::MAX_EVENT_BYTES);

/// The first byte of every event of a chunked stream: the event whole, or its first, a middle
/// or its last chunk.
pub const WHOLE: u8 = 0;
pub const FIRST: u8 = 1;
pub const MIDDLE: u8 = 2;
pub const LAST: u8 = 3;
/// An appendable message's end without a commit: its readers drop it (a delta reader is told).
pub const ABORT: u8 = 4;

/// An event's payload as a chunked producer sends it: tagged chunks of at most `max` bytes.
pub fn chunks(payload: &[u8], max: usize) -> impl Iterator<Item = Vec<u8>> + '_ {
    tagged(payload, max, true, true)
}

/// Part of an event as tagged chunks of at most `max` bytes: the event's start if `opens`
/// (an appendable message's begin), its end if `closes` (its commit); both is `chunks`.
pub fn tagged(
    payload: &[u8],
    max: usize,
    opens: bool,
    closes: bool,
) -> impl Iterator<Item = Vec<u8>> + '_ {
    let n = payload.len().div_ceil(max).max(1);
    (0..n).map(move |i| {
        let tag = match (opens && i == 0, closes && i + 1 == n) {
            (true, true) => WHOLE,
            (true, false) => FIRST,
            (false, true) => LAST,
            (false, false) => MIDDLE,
        };
        let part = &payload[i * max..((i + 1) * max).min(payload.len())];
        [&[tag][..], part].concat()
    })
}

/// A chunked consumer's reassembly of one writer log: the event whose chunks it holds.
#[derive(Default)]
pub struct Assembly {
    /// The first chunk (its sequence and time are the event's), the bytes so far, and the
    /// sequence its next chunk has.
    building: Option<(Event, Vec<u8>, u64)>,
    /// A delta reader's (`Assembly::deltas`).
    deltas: bool,
}

impl Assembly {
    /// A reader of an appendable message's parts as they arrive: `push` yields each event of
    /// the log still tagged (`WHOLE`, `FIRST`, `MIDDLE`, `LAST` or `ABORT`), with the sequence
    /// of its message's first chunk, and holds none of a message's bytes. As for a reader of
    /// whole events, a part whose message's first chunk it did not see is passed over.
    pub fn deltas() -> Assembly {
        Assembly {
            deltas: true,
            ..Default::default()
        }
    }

    /// The next event of the log, in sequence order: the event it completes, if any. An event
    /// is yielded only whole: chunks whose first was not seen are passed over (the reader
    /// started inside the event, the broker dropped its first chunk as a duplicate, retention
    /// cut it), and an event with a chunk missing is dropped. An error leaves it at the next
    /// event's start.
    pub fn push(&mut self, e: Event) -> Result<Option<Event>> {
        // (a gap in the sequence: what was being built never ends)
        let building = self.building.take().filter(|b| b.2 == e.seq);
        let Some((&tag, part)) = e.payload.split_first() else {
            bail!(
                "{}/{} seq {}: an event without a chunk tag",
                e.stream,
                e.writer,
                e.seq
            );
        };
        match (tag, building) {
            (WHOLE, _) if self.deltas => Ok(Some(e)),
            (WHOLE, _) => Ok(Some(Event {
                payload: e.payload.slice(1..),
                ..e
            })),
            (FIRST, _) => {
                let bytes = if self.deltas { vec![] } else { part.to_vec() };
                self.building = Some((e.clone(), bytes, e.seq + 1));
                Ok(self.deltas.then_some(e))
            }
            (MIDDLE | LAST | ABORT, None) => Ok(None),
            // (a delta reader yields the part as the message's, and keeps none of its bytes)
            (MIDDLE | LAST | ABORT, Some((first, bytes, _))) if self.deltas => {
                if tag == MIDDLE {
                    self.building = Some((first.clone(), bytes, e.seq + 1));
                }
                Ok(Some(Event {
                    seq: first.seq,
                    ..e
                }))
            }
            (ABORT, Some(_)) => Ok(None),
            (MIDDLE | LAST, Some((first, mut bytes, _))) => {
                anyhow::ensure!(
                    bytes.len() + part.len() <= MAX_EVENT_BYTES,
                    "{}/{} seq {}: an event over {MAX_EVENT_BYTES} bytes is passed over",
                    first.stream,
                    first.writer,
                    first.seq
                );
                bytes.extend_from_slice(part);
                if tag == MIDDLE {
                    self.building = Some((first, bytes, e.seq + 1));
                    return Ok(None);
                }
                Ok(Some(Event {
                    payload: bytes.into(),
                    ..first
                }))
            }
            _ => bail!("{}/{} seq {}: chunk tag {tag}", e.stream, e.writer, e.seq),
        }
    }

    /// Where the event being built starts: a reader that resumes must start there.
    pub fn boundary(&self) -> Option<u64> {
        self.building.as_ref().map(|b| b.0.seq)
    }
}

/// The chunk codec and the reader's reassembly, as properties: whatever the events' sizes,
/// wherever a reader starts and whatever chunks it never sees, it yields only events that were
/// sent, whole, in order.
#[cfg(test)]
mod props {
    use super::*;
    use bytes::Bytes;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    /// The tagged events of `payloads` as one writer log's, chunked at `max` bytes.
    fn log_of(payloads: &[Vec<u8>], max: usize) -> Vec<Event> {
        let tagged = payloads.iter().flat_map(|p| chunks(p, max));
        (tagged.enumerate())
            .map(|(seq, payload)| Event {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
                seq: seq as u64,
                event_time_us: 7,
                payload: payload.into(),
            })
            .collect()
    }

    /// What a reader yields of the events it is handed, and where it could resume after each.
    fn read(events: impl IntoIterator<Item = Event>) -> (Vec<Vec<u8>>, Vec<u64>) {
        let (mut a, mut out, mut at) = (Assembly::default(), vec![], vec![]);
        for e in events {
            let next = e.seq + 1;
            out.extend(a.push(e).unwrap().map(|e| e.payload.to_vec()));
            at.push(a.boundary().unwrap_or(next));
        }
        (out, at)
    }

    fn payloads() -> impl Strategy<Value = Vec<Vec<u8>>> {
        let one = (any::<u8>(), 0usize..40).prop_map(|(b, n)| vec![b; n]);
        prop::collection::vec(one, 0..12)
    }

    proptest! {
        /// Why: an event of any size must come back as it was sent, byte for byte, whether it
        /// went as one chunk or many, and each chunk must fit the size it was cut for.
        #[test]
        fn any_events_round_trip_in_chunks_of_any_size(payloads in payloads(), max in 1usize..17) {
            let log = log_of(&payloads, max);
            prop_assert!(log.iter().all(|e| e.payload.len() <= max + 1), "a chunk and its tag");
            let (got, at) = read(log.clone());
            prop_assert_eq!(&got, &payloads);
            prop_assert_eq!(at.last().copied().unwrap_or(0), log.len() as u64, "all read");
        }

        /// Why: a reader resumes from a position it committed, or starts where retention left
        /// the stream, which may be inside an event. It must never yield a tail without its
        /// head: from any start it yields exactly the events that begin at or after it. And
        /// wherever it stops, the position it would commit is no later than the start of an
        /// event it has not yielded: resuming there loses nothing.
        #[test]
        fn a_reader_from_anywhere_yields_whole_events_and_resumes_at_an_event_s_start(
            payloads in payloads(), max in 1usize..17, start: prop::sample::Index, stop: prop::sample::Index,
        ) {
            let log = log_of(&payloads, max);
            // where each event begins in the log, and how many chunks it is
            let begins: Vec<(usize, usize)> = payloads.iter().scan(0, |at, p| {
                let n = chunks(p, max).count();
                *at += n;
                Some((*at - n, n))
            }).collect();
            let (start, stop) = (start.index(log.len() + 1), stop.index(log.len() + 1));
            let (from, to) = (start.min(stop), start.max(stop));
            let (got, at) = read(log[from..to].iter().cloned());
            let want: Vec<Vec<u8>> = (begins.iter().zip(&payloads))
                .filter(|((b, n), _)| *b >= from && b + n <= to)
                .map(|(_, p)| p.clone())
                .collect();
            prop_assert_eq!(&got, &want);
            // resuming at the committed position reads the rest, and no event twice
            let resume = at.last().copied().unwrap_or(from as u64) as usize;
            prop_assert!(resume <= to);
            let (rest, _) = read(log[resume..].iter().cloned());
            let after: Vec<Vec<u8>> = (begins.iter().zip(&payloads))
                .filter(|((b, _), _)| *b >= from)
                .map(|(_, p)| p.clone())
                .collect();
            prop_assert_eq!([got, rest].concat(), after);
        }

        /// Why: a reader does not see every chunk a producer sent: the broker drops an event's
        /// first chunk when its dedup id was seen (the others have none), retention cuts a
        /// stream inside an event, a producer dies between two chunks. Whatever is missing, the
        /// reader yields only events that were sent, each whole and in order: never the head
        /// of one with the tail of another.
        #[test]
        fn whatever_chunks_are_missing_a_reader_yields_only_events_that_were_sent(
            payloads in prop::collection::vec((1u8..250, 0usize..40), 0..12), max in 1usize..17,
            missing in prop::collection::vec(any::<bool>(), 0..200),
        ) {
            // (each event's bytes are its own: a mix of two would not equal either)
            let payloads: Vec<Vec<u8>> = (payloads.iter().enumerate())
                .map(|(i, (b, n))| [vec![i as u8; 1], vec![*b; *n]].concat())
                .collect();
            let log = log_of(&payloads, max);
            let seen = (log.into_iter().enumerate())
                .filter(|(i, _)| !missing.get(*i).copied().unwrap_or(false))
                .map(|x| x.1);
            let (got, _) = read(seen);
            let mut sent = payloads.iter();
            for e in &got {
                prop_assert!(sent.any(|p| p == e), "not sent, or out of order: {:?}", e);
            }
        }
    }

    /// One writer log of an appendable-message producer, as a model: whole events, and
    /// messages of parts that end committed, aborted or (the last one only) open.
    #[derive(Clone, Debug)]
    enum Item {
        Whole(Vec<u8>),
        Message(Vec<Vec<u8>>, Option<u8>),
    }

    fn items() -> impl Strategy<Value = Vec<Item>> {
        let item = (any::<u8>(), 0u8..3, prop::collection::vec(0usize..30, 1..5));
        let item = item.prop_map(move |(b, kind, sizes)| match kind {
            0 => Item::Whole(vec![b; sizes[0]]),
            k => {
                // (each part its own bytes: a part dropped or twice would show)
                let parts = (sizes.iter().enumerate())
                    .map(|(i, &n)| [vec![i as u8], vec![b; n]].concat())
                    .collect();
                Item::Message(parts, Some([LAST, ABORT][k as usize - 1]))
            }
        });
        (prop::collection::vec(item, 0..8), any::<bool>()).prop_map(|(mut items, open)| {
            if let (true, Some(Item::Message(_, end))) = (open, items.last_mut()) {
                *end = None;
            }
            items
        })
    }

    /// The log a producer of `items` writes, chunked at `max`, and where each item begins.
    fn message_log(items: &[Item], max: usize) -> (Vec<Event>, Vec<usize>) {
        let (mut payloads, mut begins) = (vec![], vec![]);
        for item in items {
            begins.push(payloads.len());
            match item {
                Item::Whole(p) => payloads.extend(chunks(p, max)),
                Item::Message(parts, end) => {
                    let n = parts.len();
                    for (i, p) in parts.iter().enumerate() {
                        let closes = i + 1 == n && *end == Some(LAST);
                        payloads.extend(tagged(p, max, i == 0, closes && i > 0));
                        if closes && i == 0 {
                            payloads.extend(tagged(&[], max, false, true));
                        }
                    }
                    if *end == Some(ABORT) {
                        payloads.push(vec![ABORT]);
                    }
                }
            }
        }
        let log = (payloads.into_iter().enumerate())
            .map(|(seq, payload)| Event {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
                seq: seq as u64,
                event_time_us: 7,
                payload: payload.into(),
            })
            .collect();
        (log, begins)
    }

    /// What a delta reader shows of the parts it yields: each message's bytes so far by its
    /// sequence, and how it ended (`LAST`: whole). A message's first part starts it over.
    fn shown(parts: &[Event]) -> BTreeMap<u64, (Vec<u8>, Option<u8>)> {
        let mut out = BTreeMap::<u64, (Vec<u8>, Option<u8>)>::new();
        for e in parts {
            let (&tag, part) = e.payload.split_first().unwrap();
            let m = out.entry(e.seq).or_default();
            if tag == WHOLE || tag == FIRST {
                *m = Default::default();
            }
            m.0.extend_from_slice(part);
            // (an event `chunks` cut is a message committed: the same tags)
            m.1 = match tag {
                WHOLE | LAST => Some(LAST),
                ABORT => Some(ABORT),
                _ => None,
            };
        }
        out
    }

    /// What a delta reader of `log` yields, and where it could resume after it.
    fn read_deltas(log: &[Event]) -> (Vec<Event>, u64) {
        let (mut a, mut out, mut at) = (Assembly::deltas(), vec![], 0);
        for e in log {
            at = e.seq + 1;
            out.extend(a.push(e.clone()).unwrap());
            at = a.boundary().unwrap_or(at);
        }
        (out, at)
    }

    proptest! {
        /// Why: a reader of whole events must see a message once, at its commit, as the
        /// bytes of all its parts, and never one that was aborted or is still being written,
        /// from wherever it starts (it passes over a message it started inside), and the
        /// position it would commit is a message's start: resuming there loses nothing.
        #[test]
        fn a_whole_reader_sees_each_committed_message_once_and_no_other(
            items in items(), max in 1usize..17, start: prop::sample::Index, stop: prop::sample::Index,
        ) {
            let (log, begins) = message_log(&items, max);
            let (start, stop) = (start.index(log.len() + 1), stop.index(log.len() + 1));
            let (from, to) = (start.min(stop), start.max(stop));
            let whole = |i: usize| match &items[i] {
                Item::Whole(p) => Some(p.clone()),
                Item::Message(parts, Some(LAST)) => Some(parts.concat()),
                Item::Message(..) => None,
            };
            let ends = |i: usize| begins.get(i + 1).copied().unwrap_or(log.len());
            let (got, at) = read(log[from..to].iter().cloned());
            let want: Vec<Vec<u8>> = (0..items.len())
                .filter(|&i| begins[i] >= from && ends(i) <= to)
                .filter_map(whole)
                .collect();
            prop_assert_eq!(&got, &want);
            let resume = at.last().copied().unwrap_or(from as u64) as usize;
            prop_assert!(resume <= to);
            let (rest, _) = read(log[resume..].iter().cloned());
            let after: Vec<Vec<u8>> = (0..items.len())
                .filter(|&i| begins[i] >= from)
                .filter_map(whole)
                .collect();
            prop_assert_eq!([got, rest].concat(), after);
        }

        /// Why: a reader of deltas (tokens shown as they come) must see every part of a
        /// message as it arrives, in order, with how it ended (committed, aborted, or not
        /// yet), and never a part of a message whose start it did not see. One that stops
        /// anywhere and resumes from its position gets the message it was inside again from
        /// its start, so what it shows is each message whole, as a reader from the start
        /// shows it.
        #[test]
        fn a_delta_reader_sees_every_part_in_order_and_resumes_at_its_message_s_start(
            items in items(), max in 1usize..17, start: prop::sample::Index, stop: prop::sample::Index,
        ) {
            let (log, begins) = message_log(&items, max);
            let (start, stop) = (start.index(log.len() + 1), stop.index(log.len() + 1));
            let (from, to) = (start.min(stop), start.max(stop));
            let want: BTreeMap<u64, (Vec<u8>, Option<u8>)> = (items.iter().zip(&begins))
                .filter(|(_, b)| **b >= from)
                .map(|(item, &b)| match item {
                    Item::Whole(p) => (b as u64, (p.clone(), Some(LAST))),
                    Item::Message(parts, end) => (b as u64, (parts.concat(), *end)),
                })
                .collect();
            let (all, _) = read_deltas(&log[from..]);
            prop_assert!(all.iter().all(|e| e.seq >= from as u64));
            prop_assert_eq!(shown(&all), want.clone());
            // stopped at `to`, resumed from where it stood
            let (some, at) = read_deltas(&log[from..to]);
            let at = if to == from { from as u64 } else { at };
            prop_assert!(at as usize <= to);
            let (rest, _) = read_deltas(&log[at as usize..]);
            let mut view = shown(&some);
            view.extend(shown(&rest));
            prop_assert_eq!(view, want);
        }

        /// Why: a reader does not see every event a producer sent (a dropped first chunk,
        /// retention inside a message, a producer killed mid-message). Whatever is missing, a
        /// whole reader yields only events and committed messages that were sent, in order,
        /// and a delta reader shows of each message a prefix of its bytes, and says it ended
        /// only as it did: never a part of one message as another's, never an end it did not
        /// see.
        #[test]
        fn whatever_parts_are_missing_readers_show_only_what_was_sent(
            items in items(), max in 1usize..17, missing in prop::collection::vec(any::<bool>(), 0..200),
        ) {
            // (each item's bytes its own)
            let items: Vec<Item> = (items.into_iter().enumerate())
                .map(|(i, item)| match item {
                    Item::Whole(p) => Item::Whole([vec![i as u8, 0], p].concat()),
                    Item::Message(mut parts, end) => {
                        parts[0].splice(0..0, [i as u8, 1]);
                        Item::Message(parts, end)
                    }
                })
                .collect();
            let (log, begins) = message_log(&items, max);
            let seen: Vec<Event> = (log.into_iter().enumerate())
                .filter(|(i, _)| !missing.get(*i).copied().unwrap_or(false))
                .map(|x| x.1)
                .collect();
            let (got, _) = read(seen.iter().cloned());
            let mut sent = items.iter().filter_map(|item| match item {
                Item::Whole(p) => Some(p.clone()),
                Item::Message(parts, Some(LAST)) => Some(parts.concat()),
                Item::Message(..) => None,
            });
            for e in &got {
                prop_assert!(sent.any(|p| p == *e), "not sent, or out of order: {:?}", e);
            }
            let (parts, _) = read_deltas(&seen);
            for (seq, (bytes, end)) in shown(&parts) {
                let i = begins.iter().position(|&b| b as u64 == seq);
                let (whole, ended) = match i.map(|i| &items[i]) {
                    Some(Item::Whole(p)) => (p.clone(), Some(LAST)),
                    Some(Item::Message(parts, end)) => (parts.concat(), *end),
                    None => return Err(TestCaseError::fail(format!("no message at {seq}"))),
                };
                prop_assert!(whole.starts_with(&bytes), "at {}: {:?} of {:?}", seq, bytes, whole);
                if end.is_some() {
                    prop_assert_eq!(end, ended);
                }
                if end == Some(LAST) {
                    prop_assert_eq!(bytes, whole);
                }
            }
        }
    }

    #[test]
    fn an_event_past_the_readers_bound_is_refused_and_the_next_one_is_read() {
        // Why: a reader holds an event's chunks in memory until its last one. A writer that
        // never ends an event must not grow a reader without bound: past `MAX_EVENT_BYTES` the
        // event is refused (an error, once) and the reader goes on at the next event.
        let mut a = Assembly::default();
        let chunk = |seq: u64, tag: u8, n: usize| Event {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
            seq,
            event_time_us: 0,
            payload: [vec![tag], vec![0u8; n]].concat().into(),
        };
        let half = MAX_EVENT_BYTES / 2 + 1;
        assert!(a.push(chunk(0, FIRST, half)).unwrap().is_none());
        assert!(a.push(chunk(1, MIDDLE, half)).is_err());
        assert!(
            a.push(chunk(2, LAST, 1)).unwrap().is_none(),
            "its tail is passed over"
        );
        assert_eq!(a.boundary(), None);
        let next = a.push(chunk(3, WHOLE, 3)).unwrap().unwrap();
        assert_eq!((next.seq, next.payload.len()), (3, 3));
        // a tag no version of this reader wrote is an error too
        assert!(a.push(chunk(4, 9, 1)).is_err());
        assert!(
            a.push(Event {
                payload: Bytes::new(),
                ..chunk(5, 0, 0)
            })
            .is_err()
        );
    }
}
