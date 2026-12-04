//! Context extents (docs/ARCHITECTURE.md, "Context extents"): the codec is `precog-extents`
//! (re-exported here); what a node and a reader do with a log of its events is here: one
//! event rebuilt (`rebuild`), and a stream read from anywhere (`Readers`).
#![cfg(feature = "agents")]

pub use precog_extents::*;

use crate::chunks::Assembly;
use crate::proto::{Event, LogId};
use anyhow::{Context, Result, bail, ensure};
use std::collections::HashMap;
/// A reader of a stream keeps at most about this many bytes of arenas and previous events, over
/// all the stream's writer logs; past it the logs it read longest ago lose theirs, and go back
/// to their arena's start when they are next read (a log on its way back keeps its own until it
/// is there, so several going back at once exceed this).
pub const READER_BYTES: usize = 256 << 20;

/// A node rebuilds at most this many stored bytes for one event (`rebuild`): an arena larger
/// than this is read with the SDK, which keeps it.
pub const REBUILD_BYTES: usize = 64 << 20;

/// Where the arena of the event that starts at `seq` starts, from the event as it is stored
/// (its first chunk). `None`: `seq` is not the start of an event.
pub fn arena_start(first_chunk: &Event) -> Result<Option<u64>> {
    let Some((&tag, rest)) = first_chunk.payload.split_first() else {
        bail!("an event without a chunk tag");
    };
    if tag != crate::chunks::WHOLE && tag != crate::chunks::FIRST {
        return Ok(None);
    }
    let back = header(rest)?.0;
    let base = first_chunk.seq.checked_sub(back);
    Ok(Some(base.context("an arena that starts before its log")?))
}

/// The event that starts at sequence `seq`, rebuilt from its writer log's stored events from
/// `base` on (where its arena starts: `arena_start`), in the order given. `None`: the events
/// are not all there (one is missing between `base` and the event's last chunk, or the first
/// is not a reset): the ExtentsRead model in crates/models/src/extents.rs, `Whole`. An error: the events are there and
/// are not an extents log's, or are over `REBUILD_BYTES`.
pub fn rebuild(
    events: impl IntoIterator<Item = Event>,
    base: u64,
    seq: u64,
) -> Result<Option<Vec<u8>>> {
    let (mut asm, mut dec, mut next, mut read) = (Assembly::default(), None, base, 0usize);
    for e in events {
        if e.seq != next {
            return Ok(None);
        }
        (next, read) = (e.seq + 1, read + e.payload.len());
        ensure!(read <= REBUILD_BYTES, "an arena over {REBUILD_BYTES} bytes");
        let Some(e) = asm.push(e)? else { continue };
        let (back, body) = header(&e.payload)?;
        if e.seq == base {
            dec = Some(Decoder::default());
        }
        // (the arena is `base`'s: an event that says otherwise is not of it, and the event at
        // `base` that is not a reset says otherwise)
        let Some(dec) = dec.as_mut().filter(|_| e.seq - base == back) else {
            return Ok(None);
        };
        let event = dec.decode(body)?;
        if e.seq >= seq {
            // (past it: `seq` is inside an event, not the start of one)
            return Ok((e.seq == seq).then_some(event));
        }
    }
    Ok(None)
}

/// What a reader does with one event of a writer log.
#[derive(Debug, PartialEq)]
enum Step {
    /// Nothing to yield: a chunk of an event not yet whole, an event rebuilt on the way back to
    /// where the reader stood, or one passed over.
    None,
    Event(Event),
    /// The reader has no arena for this event: it reads the log again from this sequence
    /// number (where the arena starts), and drops what else it holds of the log.
    Rewind(u64),
}

/// A reader's state for one writer log.
#[derive(Default)]
struct LogReader {
    asm: Assembly,
    /// The decoder, and the sequence number its next event starts at.
    dec: Option<(Decoder, u64)>,
    /// The arena of the events being read cannot be had: they are passed over to a reset.
    lost: bool,
    /// The lowest sequence number a rewind went back to since the last reset that was read.
    tried: Option<u64>,
    /// Events that start below this were yielded, or passed over, before a rewind.
    from: u64,
    /// Where a reader that stops now resumes.
    resume: u64,
    used: u64,
}

impl LogReader {
    fn bytes(&self) -> usize {
        self.dec.as_ref().map_or(0, |d| d.0.bytes())
    }

    fn push(&mut self, e: Event, passed: &mut u64) -> Result<Step> {
        let end = e.seq + 1;
        let step = self.step(e, passed);
        if !matches!(step, Ok(Step::Rewind(_))) {
            // no later than the start of an event whose chunks it holds, and never back
            self.resume = self.resume.max(self.asm.boundary().unwrap_or(end));
        }
        step
    }

    fn step(&mut self, e: Event, passed: &mut u64) -> Result<Step> {
        let end = e.seq + 1;
        let Some(e) = self.asm.push(e)? else {
            return Ok(Step::None);
        };
        let lose = |r: &mut LogReader| {
            (r.dec, r.lost) = (None, true);
        };
        let (back, body) = header(&e.payload).inspect_err(|_| lose(self))?;
        if back == 0 {
            (self.dec, self.lost, self.tried) = (Some((Decoder::default(), e.seq)), false, None);
        } else if self.lost {
            *passed += 1;
            return Ok(Step::None);
        }
        let Some((dec, next)) = self.dec.as_mut().filter(|d| d.1 == e.seq) else {
            // no arena (the reader started here, or dropped it), or events are missing
            // between its last and this one. Missing ones do not come back; an arena is read
            // again from its start, once: if this is the read from there, the start is gone
            let base = e.seq.checked_sub(back);
            let again = (self.dec.is_none() && base.is_some())
                .then_some(base)
                .flatten()
                .filter(|&b| self.tried.is_none_or(|t| b < t));
            lose(self);
            let Some(base) = again else {
                *passed += 1;
                ensure!(base.is_some(), "an arena that starts before its log");
                return Ok(Step::None);
            };
            (self.lost, self.tried, self.asm) = (false, Some(base), Assembly::default());
            self.from = self.from.max(e.seq);
            self.resume = self.resume.max(self.from);
            return Ok(Step::Rewind(base));
        };
        match dec.decode(body) {
            Ok(payload) => {
                *next = end;
                Ok(match e.seq >= self.from {
                    true => Step::Event(Event {
                        payload: payload.into(),
                        ..e
                    }),
                    false => Step::None,
                })
            }
            Err(err) => {
                lose(self);
                Err(err.context(format!(
                    "{}/{} seq {}: its events are passed over to the next reset",
                    e.stream, e.writer, e.seq
                )))
            }
        }
    }
}

/// A reader's state for a stream: every writer log's, within a budget of memory.
pub struct Readers {
    logs: HashMap<LogId, LogReader>,
    budget: usize,
    held: usize,
    tick: u64,
    /// Events passed over: their arena's start was gone, or one before them was missing or
    /// damaged.
    pub passed_over: u64,
    refused: Option<anyhow::Error>,
}

impl Default for Readers {
    fn default() -> Readers {
        Readers::with_budget(READER_BYTES)
    }
}

impl Readers {
    /// Readers that keep about `budget` bytes (the log being read keeps its own whatever it
    /// is).
    pub fn with_budget(budget: usize) -> Readers {
        Readers {
            logs: HashMap::new(),
            budget,
            held: 0,
            tick: 0,
            passed_over: 0,
            refused: None,
        }
    }

    /// The next event of `log` as the broker serves it, in sequence order. An error leaves the
    /// reader at the log's next reset.
    fn push(&mut self, log: &LogId, e: Event) -> Result<Step> {
        self.tick += 1;
        let r = self.logs.entry(log.clone()).or_default();
        let before = r.bytes();
        r.used = self.tick;
        let step = r.push(e, &mut self.passed_over);
        self.held = self.held - before + r.bytes();
        // ponytail: a scan of the stream's logs per eviction; keep them in use order if a
        // reader of thousands of live logs spends its time here
        while self.held > self.budget {
            let idle = (self.logs.iter_mut())
                // (not one on its way back to where it stood: it would never get there)
                .filter(|(l, r)| *l != log && r.dec.as_ref().is_some_and(|d| d.1 > r.from))
                .min_by_key(|(_, r)| r.used);
            let Some((_, r)) = idle else { break };
            self.held -= r.bytes();
            r.dec = None;
        }
        step
    }

    /// One batch's events of `log` past the reader's cursor: the whole events they complete
    /// go to `out`, and their bytes come off `room`. `Some(seq)`: the reader reads the log
    /// again from `seq`, and the rest of the batch is dropped: it has to go back for an
    /// arena, or `room` is used up (0) and `seq` is the event after the last it yielded. The
    /// first error is kept for `take_error`.
    pub fn batch(
        &mut self,
        log: &LogId,
        events: impl IntoIterator<Item = Event>,
        out: &mut Vec<Event>,
        room: &mut usize,
    ) -> Option<u64> {
        for e in events {
            let next = e.seq + 1;
            match self.push(log, e) {
                Ok(Step::None) => {}
                Ok(Step::Event(e)) => {
                    *room = room.saturating_sub(e.payload.len());
                    out.push(e);
                    if *room == 0 {
                        return Some(next);
                    }
                }
                Ok(Step::Rewind(to)) => return Some(to),
                Err(e) => self.refused = self.refused.take().or(Some(e)),
            }
        }
        None
    }

    pub fn take_error(&mut self) -> Option<anyhow::Error> {
        self.refused.take()
    }

    /// Where a reader that stops now resumes reading `log`: after the last event it yielded
    /// or passed over, and no later than the start of an event it holds chunks of.
    pub fn resume(&self, log: &LogId) -> Option<u64> {
        self.logs.get(log).map(|r| r.resume)
    }
}

/// Sessions as agents write them, for the tests: each event is one of two conversations so far
/// (a header and its messages), which the steps extend, edit near the top, cut in the middle or
/// replace.
/// Model-based test of the reader (`Readers`, with the chunk reassembly under it) against a
/// reference: two writer logs of sessions, stored as chunks of any size, read from any position
/// in batches of any size, with a retention trim anywhere in each log, with little or much
/// memory, stopping anywhere and resuming from the position it would commit. The reference is
/// the rule spelled out: a reader yields exactly the events that start at or after its position
/// and whose arena starts at or after the trim, each once, whole, in order.
#[cfg(test)]
mod model {
    use super::*;
    use precog_extents::sessions::*;
    use proptest::prelude::*;

    /// One writer log as the broker holds it: its events (chunks), and per event sent where it
    /// starts, where its arena starts, and its bytes.
    struct Log {
        id: LogId,
        chunks: Vec<Event>,
        sent: Vec<(u64, u64, Vec<u8>)>,
    }

    fn log(writer: &str, cfg: Extents, turns: &[Turn], max: usize) -> Log {
        let id = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        };
        let (mut enc, mut chunks, mut sent) = (Encoder::new(cfg), vec![], vec![]);
        for e in events(turns) {
            let Some(e) = e else {
                enc.park();
                continue;
            };
            let first = chunks.len() as u64;
            let stored = enc.encode(first, &e).unwrap();
            sent.push((first, first - header(&stored).unwrap().0, e));
            for payload in crate::chunks::chunks(&stored, max) {
                chunks.push(Event {
                    stream: id.stream.clone(),
                    writer: id.writer.clone(),
                    epoch: id.epoch,
                    seq: chunks.len() as u64,
                    event_time_us: 0,
                    payload: payload.into(),
                });
            }
        }
        Log { id, chunks, sent }
    }

    /// What the broker serves of a log: from the trim on, without the events in `missing`.
    struct View<'a> {
        log: &'a Log,
        trim: u64,
        missing: &'a [bool],
    }

    impl View<'_> {
        fn from(&self, cursor: u64, n: usize) -> Vec<Event> {
            let gone = |seq: u64| self.missing.get(seq as usize).copied().unwrap_or(false);
            (self.log.chunks.iter())
                .filter(|e| e.seq >= cursor.max(self.trim) && !gone(e.seq))
                .take(n)
                .cloned()
                .collect()
        }
    }

    /// A consumer's loop (`Consumer::take`): reads the logs from `at` in batches of `n` events,
    /// for at most `rounds` rounds, or to the end. Returns what it yielded per log and the
    /// position it would commit. A batch's events are yielded until they come to `room` bytes
    /// (the bytes a poll rebuilds at most): the log is read on from there.
    fn read(
        views: &[View],
        at: &[u64],
        n: usize,
        budget: usize,
        rounds: usize,
        room: usize,
    ) -> (Vec<Vec<Vec<u8>>>, Vec<u64>) {
        let mut readers = Readers::with_budget(budget);
        let (mut cursor, mut resume) = (at.to_vec(), at.to_vec());
        let mut got = vec![vec![]; views.len()];
        for round in 0.. {
            assert!(round < 20_000, "a reader that goes back for ever");
            let mut read = false;
            for (i, v) in views.iter().enumerate() {
                let batch = v.from(cursor[i], n);
                let Some(last) = batch.last() else { continue };
                if round >= rounds {
                    return (got, resume);
                }
                read = true;
                cursor[i] = last.seq + 1;
                let (mut out, mut left) = (vec![], room);
                let back = readers.batch(&v.log.id, batch, &mut out, &mut left);
                if let Some(to) = back {
                    // back for an arena, or on from the cut: the event after the last yielded
                    assert!(to <= cursor[i] && (left == 0 || to < cursor[i]));
                    assert!(left > 0 || out.last().is_some_and(|e| e.seq < to));
                    cursor[i] = to;
                }
                if back.is_none() || left == 0 {
                    resume[i] = resume[i].max(readers.resume(&v.log.id).unwrap());
                }
                got[i].extend(out.into_iter().map(|e| e.payload.to_vec()));
                readers
                    .take_error()
                    .map_or(Ok(()), Err)
                    .expect("events as they were stored");
            }
            if !read {
                break;
            }
        }
        (got, resume)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(192))]

        /// Why: a reader may start anywhere (a committed position, a time, after a reload), the
        /// broker may have trimmed any prefix of a log, a consumer's memory is bounded, and it
        /// may stop anywhere and resume. Through all of it, it must yield exactly the events
        /// the rule says, and the position it commits must lose and repeat nothing.
        #[test]
        fn a_reader_from_anywhere_yields_exactly_the_events_whose_arena_is_there(
            a in turns(24), b in turns(12), cfg in limits(), max in prop_oneof![3usize..40, Just(1 << 20)],
            start in any::<[prop::sample::Index; 2]>(), trim in any::<[prop::sample::Index; 2]>(),
            n in 1usize..9, small: bool, stop in 0usize..40,
            room in prop_oneof![1usize..3000, Just(usize::MAX)],
        ) {
            let logs = [log("a", cfg, &a, max), log("b", cfg, &b, max)];
            let at = |ix: &[prop::sample::Index; 2], i: usize| ix[i].index(logs[i].chunks.len() + 1) as u64;
            let (start, trim) = ([at(&start, 0), at(&start, 1)], [at(&trim, 0), at(&trim, 1)]);
            let views = [0, 1].map(|i| View { log: &logs[i], trim: trim[i], missing: &[] });
            let budget = if small { 0 } else { usize::MAX };
            let want = |i: usize, from: u64| -> Vec<Vec<u8>> {
                (logs[i].sent.iter())
                    .filter(|(first, base, _)| *first >= from && *base >= trim[i])
                    .map(|x| x.2.clone())
                    .collect()
            };
            let (got, end) = read(&views, &start, n, budget, usize::MAX, room);
            for i in 0..2 {
                prop_assert_eq!(&got[i], &want(i, start[i]), "log {}", i);
                // (a log trimmed whole serves nothing: the reader stays where it started)
                let len = logs[i].chunks.len() as u64;
                let end_of = if trim[i] < len { len.max(start[i]) } else { start[i] };
                prop_assert_eq!(end[i], end_of, "all read");
            }
            // a reader that stops, and another from the position it would commit
            let (first, resume) = read(&views, &start, n, budget, stop, room);
            let (rest, _) = read(&views, &resume, n, budget, usize::MAX, room);
            for i in 0..2 {
                prop_assert!(resume[i] >= start[i]);
                let both = [&first[i][..], &rest[i][..]].concat();
                prop_assert_eq!(&both, &want(i, start[i]), "log {} resumed at {}", i, resume[i]);
            }
        }

        /// Why: the broker does not drop events of this mode, but a reader does not rest on
        /// that: whatever events are missing from what it is served (a broker that
        /// deduplicated or compacted, a writer that broke the rules), it yields only events
        /// that were sent, whole, in order, each at most once, and it comes to an end.
        #[test]
        fn whatever_events_are_missing_a_reader_yields_only_events_that_were_sent(
            a in turns(24), cfg in limits(), max in prop_oneof![3usize..40, Just(1 << 20)],
            missing in prop::collection::vec(prop::bool::weighted(0.1), 0..200),
            start: prop::sample::Index, n in 1usize..9, small: bool,
        ) {
            let log = log("a", cfg, &a, max);
            let start = start.index(log.chunks.len() + 1) as u64;
            let view = View { log: &log, trim: 0, missing: &missing };
            let budget = if small { 0 } else { usize::MAX };
            // (errors are expected here: a hole inside an event's chunks is a refusal)
            let mut readers = Readers::with_budget(budget);
            let (mut cursor, mut got) = (start, vec![]);
            for round in 0.. {
                prop_assert!(round < 20_000, "a reader that goes back for ever");
                let batch = view.from(cursor, n);
                let Some(last) = batch.last() else { break };
                cursor = last.seq + 1;
                let mut out = vec![];
                if let Some(to) = readers.batch(&log.id, batch, &mut out, &mut { usize::MAX }) {
                    cursor = to;
                }
                got.extend(out.into_iter().map(|e| (e.seq, e.payload.to_vec())));
            }
            let mut sent = log.sent.iter();
            for (seq, e) in &got {
                prop_assert!(*seq >= start);
                prop_assert!(sent.any(|x| x.0 == *seq && x.2 == *e), "not sent, or out of order: {}", seq);
            }
        }
    }

    proptest! {
        /// Why: a node rebuilds one event for a reader that holds no arena, from what the
        /// node holds: retention may have trimmed any prefix of the log, and a node that is
        /// behind lacks any of its events. It must answer with the event exactly when it
        /// holds every stored event from the arena's start to the event's last chunk, and
        /// with nothing otherwise: never other bytes, and never an error for what is only
        /// not there (the ExtentsRead model in crates/models/src/extents.rs, `Whole`).
        #[test]
        fn a_node_rebuilds_an_event_exactly_when_it_holds_its_whole_arena(
            a in turns(24), cfg in limits(), max in prop_oneof![3usize..40, Just(1 << 20)],
            trim: prop::sample::Index, missing in prop::collection::vec(prop::bool::weighted(0.04), 0..200),
            pick: prop::sample::Index, inside: prop::sample::Index,
        ) {
            let log = log("a", cfg, &a, max);
            if log.sent.is_empty() {
                return Ok(());
            }
            let trim = trim.index(log.chunks.len() + 1) as u64;
            let view = View { log: &log, trim, missing: &missing };
            let at = pick.index(log.sent.len());
            let (first, base, event) = &log.sent[at];
            let end = log.sent.get(at + 1).map_or(log.chunks.len() as u64, |next| next.0);
            let held = |seq: u64| seq >= trim && !missing.get(seq as usize).copied().unwrap_or(false);
            // the stored event says where its arena starts
            let stored = &log.chunks[*first as usize];
            prop_assert_eq!(arena_start(stored).unwrap(), Some(*base));
            let got = rebuild(view.from(*base, usize::MAX), *base, *first).unwrap();
            match (*base..end).all(held) {
                true => prop_assert_eq!(got.as_ref(), Some(event)),
                false => prop_assert_eq!(got, None),
            }
            // a sequence number inside an event is not an event's
            let seq = *first + 1 + inside.index((end - first) as usize) as u64;
            if seq < end {
                prop_assert_eq!(arena_start(&log.chunks[seq as usize]).unwrap(), None);
                let all = View { log: &log, trim: 0, missing: &[] };
                prop_assert_eq!(rebuild(all.from(*base, usize::MAX), *base, seq).unwrap(), None);
            }
        }
    }

    #[test]
    fn a_node_refuses_to_rebuild_what_is_not_an_extents_log_or_is_too_large() {
        // Why: a node rebuilds from a writer's bytes, on a reader's request. An arena over
        // its bound is refused before it is held; events that are not of the mode are an
        // error (the reader asked for the wrong stream), not a missing event; and an arena
        // that is not the one the reader's event names is not used.
        let cfg = Extents {
            reset_events: 3,
            arena_bytes: 1 << 20,
        };
        let turns: Vec<Turn> = (0..5).map(|i| Turn::Say(vec![i; 100])).collect();
        let l = log("a", cfg, &turns, 1 << 20); // arenas start at 0 and 3
        let event = |seq: u64, payload: Vec<u8>| Event {
            seq,
            payload: payload.into(),
            ..l.chunks[0].clone()
        };
        let huge = event(0, vec![0; REBUILD_BYTES + 1]);
        let e = rebuild([huge], 0, 0).unwrap_err().to_string();
        assert!(e.contains("an arena over"), "{e}");
        assert!(
            rebuild([event(0, vec![0, 9, 9])], 0, 0).is_err(),
            "another version"
        );
        assert!(arena_start(&event(0, vec![])).is_err(), "no chunk tag");
        assert!(
            arena_start(&event(2, vec![0, VERSION, 3])).is_err(),
            "before its log"
        );
        // event 4's arena starts at 3: from there it is rebuilt; from another arena's start
        // (0), from an event that is not a reset (1) or from itself (4) it is not
        let from = |base: usize| rebuild(l.chunks[base..].to_vec(), base as u64, 4).unwrap();
        assert_eq!(from(3).as_ref(), Some(&l.sent[4].2));
        assert_eq!((from(0), from(1), from(4)), (None, None, None));
        assert_eq!(
            rebuild(l.chunks.clone(), 0, 9).unwrap(),
            None,
            "past the log's end"
        );
    }

    #[test]
    fn a_reader_past_its_budget_lets_go_of_the_log_it_read_longest_ago() {
        // Why: a consumer of a stream with many writer logs (every producer is one) must not
        // hold every arena it ever read. Past its budget it drops the arena of the log it
        // read longest ago, and only as many as it must; that log goes back to its arena's
        // start when it is read again, and loses nothing.
        let cfg = Extents {
            reset_events: 100,
            arena_bytes: 1 << 20,
        };
        let turns: Vec<Turn> = (0..6).map(|i| Turn::Say(vec![i; 200])).collect();
        let logs = ["a", "b", "c"].map(|w| log(w, cfg, &turns, 1 << 20));
        let one = |r: &mut Readers, i: usize, seq: usize| {
            let mut out = vec![];
            let back = r.batch(&logs[i].id, [logs[i].chunks[seq].clone()], &mut out, &mut {
                usize::MAX
            });
            (back, out.len())
        };
        // (several times: which log goes must not rest on a map's order)
        for _ in 0..8 {
            // what two logs hold after three events each is the budget, exactly
            let mut r = Readers::default();
            for seq in 0..3 {
                assert_eq!(
                    (one(&mut r, 0, seq), one(&mut r, 1, seq)),
                    ((None, 1), (None, 1))
                );
            }
            let two = r.held;
            assert!(two > 2000, "{two}");
            let mut r = Readers::with_budget(two);
            for seq in 0..3 {
                assert_eq!(
                    (one(&mut r, 0, seq), one(&mut r, 1, seq)),
                    ((None, 1), (None, 1))
                );
            }
            assert_eq!(
                r.held, two,
                "at the budget, not over it: nothing is dropped"
            );
            // a third log: over it. The log read longest ago is `a`; `b` keeps its arena
            assert_eq!(one(&mut r, 2, 0), (None, 1));
            assert!(r.held <= two && r.held > two / 2, "{} of {two}", r.held);
            assert_eq!(one(&mut r, 1, 3), (None, 1), "b reads on");
            assert_eq!(
                one(&mut r, 0, 3),
                (Some(0), 0),
                "a goes back to its arena's start"
            );
            // on its way back it keeps its arena whatever the budget, until it is where it stood
            for seq in 0..3 {
                assert_eq!(one(&mut r, 0, seq), (None, 0), "rebuilt, not yielded again");
                assert_eq!(one(&mut r, 2, seq + 1), (None, 1));
            }
            assert_eq!(
                one(&mut r, 0, 3),
                (None, 1),
                "and yields the event it went back for"
            );
        }
    }

    #[test]
    fn a_reader_goes_back_once_passes_over_what_has_no_start_and_reports_damage() {
        // Why: the cases the model reaches now and then, each time, with what the caller sees.
        let cfg = Extents {
            reset_events: 3,
            arena_bytes: 1 << 20,
        };
        let turns: Vec<Turn> = (0..7).map(|i| Turn::Say(vec![i; 100])).collect();
        let l = log("a", cfg, &turns, 1 << 20); // arenas start at 0, 3 and 6
        let view = |trim| View {
            log: &l,
            trim,
            missing: &[],
        };
        let sent = |from: usize| {
            l.sent[from..]
                .iter()
                .map(|x| x.2.clone())
                .collect::<Vec<_>>()
        };
        // from event 5: back to 3, then 5 and 6; with the log trimmed to 4: only 6, and the
        // position a reader would commit is past the events it passed over
        assert_eq!(
            read(&[view(0)], &[5], 2, usize::MAX, usize::MAX, usize::MAX).0[0],
            sent(5)
        );
        let mut readers = Readers::default();
        let mut out = vec![];
        assert_eq!(
            readers.batch(&l.id, view(4).from(5, 9), &mut out, &mut { usize::MAX }),
            Some(3)
        );
        assert_eq!(
            readers.resume(&l.id),
            Some(5),
            "at the event it went back for"
        );
        assert_eq!(
            readers.batch(&l.id, view(4).from(3, 9), &mut out, &mut { usize::MAX }),
            None
        );
        assert_eq!((out.len(), &out[0].payload[..]), (1, &l.sent[6].2[..]));
        assert_eq!(
            (readers.passed_over, readers.resume(&l.id)),
            (2, Some(7)),
            "4 and 5"
        );
        assert!(readers.take_error().is_none(), "retention is not an error");
        // a damaged event is an error, once, and the reader goes on at the next reset
        let mut damaged = view(0).from(0, 9);
        let p = damaged[1].payload.to_vec();
        damaged[1].payload = [&p[..p.len() - 1], &[p[p.len() - 1] ^ 1]].concat().into();
        let (mut readers, mut out) = (Readers::default(), vec![]);
        assert_eq!(
            readers.batch(&l.id, damaged, &mut out, &mut { usize::MAX }),
            None
        );
        let got: Vec<u64> = out.iter().map(|e| e.seq).collect();
        assert_eq!(got, [0, 3, 4, 5, 6]);
        let e = readers.take_error().unwrap().to_string();
        assert!(
            e.contains("s/a seq 1") && readers.take_error().is_none(),
            "{e}"
        );
        assert_eq!(readers.passed_over, 1, "event 2");
        // a reader keeps the arenas of the logs it reads, in its default budget: two logs
        // read in turn do not go back
        let other = log("b", cfg, &turns, 1 << 20);
        let (mut readers, mut out) = (Readers::default(), vec![]);
        for e in l.chunks.iter().zip(&other.chunks) {
            assert_eq!(
                readers.batch(&l.id, [e.0.clone()], &mut out, &mut { usize::MAX }),
                None
            );
            assert_eq!(
                readers.batch(&other.id, [e.1.clone()], &mut out, &mut { usize::MAX }),
                None
            );
        }
        assert_eq!((out.len(), readers.held > 1000), (14, true));
        // a log that claims ever earlier arenas (no producer writes one): the reader goes
        // back only to a start earlier than the one it went back to, so it comes to an end
        let claims = |seq: u64, back: u8| Event {
            seq,
            payload: vec![0, VERSION, back].into(), // a whole event, its distance back
            ..l.chunks[0].clone()
        };
        let (mut readers, mut out) = (Readers::default(), vec![]);
        assert_eq!(
            readers.batch(&l.id, [claims(9, 4)], &mut out, &mut { usize::MAX }),
            Some(5)
        );
        assert_eq!(
            readers.batch(&l.id, [claims(5, 3)], &mut out, &mut { usize::MAX }),
            Some(2),
            "earlier: once more"
        );
        assert_eq!(
            readers.batch(&l.id, [claims(2, 0)], &mut out, &mut { usize::MAX }),
            None,
            "a start, and not a recipe"
        );
        assert!(readers.take_error().is_some());
        let (mut readers, mut out) = (Readers::default(), vec![]);
        assert_eq!(
            readers.batch(&l.id, [claims(9, 4)], &mut out, &mut { usize::MAX }),
            Some(5)
        );
        assert_eq!(
            readers.batch(&l.id, [claims(6, 1), claims(7, 1)], &mut out, &mut {
                usize::MAX
            }),
            None,
            "not earlier"
        );
        assert_eq!((readers.passed_over, out.len()), (2, 0));
        // an event of another mode (no version this reader knows) is an error too
        let mut other = view(0).from(0, 1);
        other[0].payload = vec![0, 9, 9].into(); // chunk tag, then not a version
        assert_eq!(
            readers.batch(&l.id, other, &mut out, &mut { usize::MAX }),
            None
        );
        assert!(
            readers
                .take_error()
                .unwrap()
                .to_string()
                .contains("version 9")
        );
        // an arena that claims to start before its log
        let mut early = view(0).from(4, 1);
        early[0].seq = 0;
        let (mut readers, mut out) = (Readers::default(), vec![]);
        assert_eq!(
            readers.batch(&l.id, early, &mut out, &mut { usize::MAX }),
            None
        );
        assert!(readers.take_error().is_some() && out.is_empty());
    }
}
