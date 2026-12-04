//! Agent conventions over plain streams: no broker protocol of their own.
//!
//! - **Mailbox**: an agent's inbox is the stream [`inbox`]; it reads it through its own reader
//!   group ([`Client::mailbox`]), so what is sent while it is offline waits for it.
//! - **Request/reply**: a [`Message`] carries a correlation id and the stream its reply goes
//!   to; [`Message::reply`] keeps the id, [`Consumer::reply`] takes the reply with it. The id
//!   is also the event's dedup id, so a request (or reply) sent again is stored once. No
//!   timeout: the broker has no scheduled messages, so a requester bounds its own wait.
//! - **Session**: two streams, [`session`]'s input and output (under `<tenant>/agents/`, as
//!   every agent stream), each followed from a cursor.
//! - **Checkpoint**: [`Producer::checkpoint`] puts a reader's stream, cursor and state on a
//!   compacted stream under a key (the newest per key survives); [`Client::restore`] reads it
//!   back, and the reader goes on with `consumer_at(&cp.stream, cp.cursor)`.
#![cfg(feature = "agents")]

use crate::cursor::{cursor_from_wire, cursor_to_wire, now_ms};
use crate::proto::WireCursor;
use crate::{Client, Consumer, Cursor, Producer, Start};
use anyhow::{Context, Result};
use bytes::Bytes;

/// Agent `id`'s mailbox stream.
pub fn inbox(tenant: &str, id: &str) -> String {
    format!("{tenant}/agents/{id}/inbox")
}

/// Session `id`'s (input, output) streams: under `<tenant>/agents/`, as every agent stream, which
/// the HTTP door keeps raw (`precog_gateway::http::raw_stream`).
pub fn session(tenant: &str, id: &str) -> (String, String) {
    let s = format!("{tenant}/agents/sessions/{id}");
    (format!("{s}/in"), format!("{s}/out"))
}

/// A request or a reply: its correlation id, the stream a reply goes to (empty: none), its body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub id: String,
    pub reply_to: String,
    pub body: Bytes,
}

/// A reader's place, as a checkpoint holds it: the stream it reads, its cursor, its state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub stream: String,
    pub cursor: Cursor,
    pub state: Bytes,
}

/// An event's payload: a compact JSON head (never a raw newline), a newline, the body.
fn frame(head: Vec<u8>, body: &[u8]) -> Vec<u8> {
    [&head[..], b"\n", body].concat()
}

fn unframe(payload: &[u8]) -> Result<(&[u8], Bytes)> {
    let at = (payload.iter().position(|&b| b == b'\n')).context("not an agent message")?;
    Ok((&payload[..at], Bytes::copy_from_slice(&payload[at + 1..])))
}

impl Message {
    pub fn encode(&self) -> Vec<u8> {
        let head = serde_json::to_vec(&(&self.id, &self.reply_to)).expect("strings serialize");
        frame(head, &self.body)
    }

    pub fn decode(payload: &[u8]) -> Result<Message> {
        let (head, body) = unframe(payload)?;
        let (id, reply_to) = serde_json::from_slice(head)?;
        Ok(Message { id, reply_to, body })
    }

    /// The reply to this request: its id, for its `reply_to` stream.
    pub fn reply(&self, body: impl Into<Bytes>) -> Message {
        let (id, reply_to, body) = (self.id.clone(), String::new(), body.into());
        Message { id, reply_to, body }
    }
}

impl Checkpoint {
    pub fn encode(&self) -> Vec<u8> {
        let wire = cursor_to_wire(&self.cursor, &self.stream);
        let head = serde_json::to_vec(&(&self.stream, wire)).expect("a cursor serializes");
        frame(head, &self.state)
    }

    pub fn decode(payload: &[u8]) -> Result<Checkpoint> {
        let (head, state) = unframe(payload)?;
        let (stream, wire): (String, WireCursor) = serde_json::from_slice(head)?;
        let cursor = cursor_from_wire(wire, &stream);
        Ok(Checkpoint {
            stream,
            cursor,
            state,
        })
    }
}

impl Client {
    /// Agent `id`'s mailbox, from where its group (`id`) committed, else its start.
    pub async fn mailbox(&self, tenant: &str, id: &str) -> Result<Consumer> {
        let start = Start::Committed {
            or: Box::new(Start::Beginning),
        };
        self.consumer(&inbox(tenant, id), id, start).await
    }

    /// The newest checkpoint under `key` on the compacted `stream`, if any.
    // ponytail: reads every key of the stream; a keyed read if checkpoint streams grow large
    pub async fn restore(&self, stream: &str, key: &str) -> Result<Option<Checkpoint>> {
        newest(self.latest(stream).await?, key)
    }
}

/// `key`'s checkpoint among a compacted stream's newest values.
fn newest(latest: Vec<(Vec<u8>, Bytes)>, key: &str) -> Result<Option<Checkpoint>> {
    let found = latest.into_iter().find(|(k, _)| k == key.as_bytes());
    found.map(|(_, v)| Checkpoint::decode(&v)).transpose()
}

/// The reply with correlation id `id` among `events`, if one is.
fn matching(events: &[crate::Event], id: &str) -> Result<Option<Message>> {
    for e in events {
        let m = Message::decode(&e.payload).with_context(|| e.stream.clone())?;
        if m.id == id {
            return Ok(Some(m));
        }
    }
    Ok(None)
}

impl Producer {
    /// Buffers a message, its correlation id its dedup id (`sync` to have it acknowledged).
    pub fn message(&mut self, m: &Message) {
        self.send(now_ms() * 1000, m.id.as_bytes(), &m.encode());
    }

    /// Buffers a checkpoint under `key`, on a compacted stream (`sync` to have it acknowledged).
    pub fn checkpoint(&mut self, key: &str, cp: &Checkpoint) {
        self.put(now_ms() * 1000, key.as_bytes(), &cp.encode());
    }
}

impl Consumer {
    /// Reads on to the reply with correlation id `id`, passing over the events before it: one
    /// reply stream per requester, a request at a time (else decode and match yourself).
    // ponytail: polls every 50 ms; follow with `Client::tail` if reply latency matters
    pub async fn reply(&mut self, id: &str) -> Result<Message> {
        loop {
            let events = self.poll(crate::MAX_BATCH_BYTES as u32).await?;
            if let Some(m) = matching(&events, id)? {
                return Ok(m);
            }
            if events.is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::LogId;
    use proptest::prelude::*;

    fn event(payload: Vec<u8>) -> crate::Event {
        let (stream, writer) = ("acme/r".into(), "w".into());
        let (epoch, seq, event_time_us) = (1, 0, 0);
        let payload = payload.into();
        crate::Event {
            stream,
            writer,
            epoch,
            seq,
            event_time_us,
            payload,
        }
    }

    /// Why: an agent and a session are found by these names, by every SDK and operator.
    #[test]
    fn names() {
        assert_eq!(inbox("acme", "a1"), "acme/agents/a1/inbox");
        assert_eq!(
            session("acme", "s1"),
            (
                "acme/agents/sessions/s1/in".into(),
                "acme/agents/sessions/s1/out".into()
            )
        );
    }

    /// Why: a message is sent with its correlation id as its dedup id, so a request sent
    /// again is stored once; and stamped with the time it is sent. A checkpoint is put under
    /// its key, which compaction keeps the newest of.
    #[test]
    fn a_message_is_sent_under_its_id_and_a_checkpoint_under_its_key() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        let before = now_ms();
        let m = Message {
            id: "r-1".into(),
            reply_to: "acme/r".into(),
            body: Bytes::from_static(b"q"),
        };
        p.message(&m);
        let cp = Checkpoint {
            stream: "s".into(),
            cursor: Cursor::new(),
            state: Bytes::from_static(b"st"),
        };
        p.checkpoint("s1", &cp);
        let after = now_ms();
        assert_eq!(p.events[0].1, crate::dedup_key(b"r-1"));
        assert_eq!(Message::decode(&p.events[0].2).unwrap(), m);
        assert_eq!(p.events[1].1, b"s1");
        assert_eq!(Checkpoint::decode(&p.events[1].2).unwrap(), cp);
        for e in &p.events {
            assert!(
                (before..=after).contains(&(e.0 / 1000)),
                "{} not in {before}..={after} ms",
                e.0
            );
        }
    }

    /// Why: a restart goes on from its own key's checkpoint, never another agent's; and a
    /// requester takes the reply with its id, passing over others, never a non-message.
    #[test]
    fn the_newest_checkpoint_and_the_reply_are_found_by_key_and_id() {
        let cp = |s: &str| Checkpoint {
            stream: s.into(),
            cursor: Cursor::new(),
            state: Bytes::new(),
        };
        let all = vec![
            (b"s0".to_vec(), cp("a").encode().into()),
            (b"s1".to_vec(), cp("b").encode().into()),
        ];
        assert_eq!(newest(all.clone(), "s1").unwrap(), Some(cp("b")));
        assert_eq!(newest(all, "s2").unwrap(), None);
        let m = |id: &str| Message {
            id: id.into(),
            reply_to: String::new(),
            body: Bytes::new(),
        };
        let evs = [event(m("r-1").encode()), event(m("r-2").encode())];
        assert_eq!(matching(&evs, "r-2").unwrap(), Some(m("r-2")));
        assert_eq!(matching(&evs, "r-3").unwrap(), None);
        assert!(matching(&[event(b"not a message".to_vec())], "r-1").is_err());
    }

    /// Why: a message is these bytes in every SDK: the TypeScript and Python SDKs' tests hold
    /// the same (`clients/typescript/test/mailbox.test.js`, `clients/python/tests/test_agent.py`),
    /// so the three interoperate whatever an id holds: serde_json's escapes, the short ones and
    /// `\u00XX` in lower case for the other controls, and nothing else.
    #[test]
    fn a_message_is_these_bytes_in_every_sdk() {
        let m = |id: &str, reply_to: &str, body: &'static [u8]| Message {
            id: id.into(),
            reply_to: reply_to.into(),
            body: Bytes::from_static(body),
        };
        assert_eq!(
            m("r-1", "acme/r", b"q").encode(),
            b"[\"r-1\",\"acme/r\"]\nq"
        );
        let odd = "a\nb\"c\\d\u{1}\u{1f}\u{7f}/é\u{2028}🌍";
        let enc = m(odd, "", &[0, 10, 255]).encode();
        let head = &enc[..enc.iter().position(|&b| b == b'\n').unwrap()];
        let want = "[\"a\\nb\\\"c\\\\d\\u0001\\u001f\u{7f}/é\u{2028}🌍\",\"\"]";
        assert_eq!(std::str::from_utf8(head).unwrap(), want);
    }

    proptest! {
        /// Why: a request's id and reply stream are how its reply finds the requester; any
        /// string, a newline in it included, must come back as sent, and the body byte for byte.
        #[test]
        fn a_message_comes_back_as_sent(id in ".*", reply_to in ".*", body in prop::collection::vec(any::<u8>(), 0..64)) {
            let m = Message { id, reply_to, body: body.into() };
            prop_assert_eq!(Message::decode(&m.encode()).unwrap(), m.clone());
            prop_assert_eq!(&m.reply("x").id, &m.id);
        }

        /// Why: a reader restarted from a checkpoint must read on from exactly its cursor.
        #[test]
        fn a_checkpoint_comes_back_as_stored(
            logs in prop::collection::btree_map(("[a-z\n]{0,4}", any::<u64>()), any::<u64>(), 0..6),
            state in prop::collection::vec(any::<u8>(), 0..64),
        ) {
            let stream = "acme/agents/sessions/s/in".to_string();
            let cursor: Cursor = (logs.into_iter())
                .map(|((writer, epoch), s)| (LogId { stream: stream.clone(), writer, epoch }, s))
                .collect();
            let cp = Checkpoint { stream, cursor, state: state.into() };
            prop_assert_eq!(Checkpoint::decode(&cp.encode()).unwrap(), cp);
        }

        /// Why: an inbox takes any writer's events: one that is not a message, or one cut
        /// short in its head, is refused and never taken for another message.
        #[test]
        fn damage_is_refused(bytes in prop::collection::vec(any::<u8>(), 0..64), cut in 0usize..64) {
            let _ = (Message::decode(&bytes), Checkpoint::decode(&bytes));
            let m = Message { id: "r-1".into(), reply_to: "acme/r".into(), body: Bytes::from_static(b"{}") };
            let enc = m.encode();
            let head = enc.iter().position(|&b| b == b'\n').unwrap();
            let cut = cut % head;
            let damaged = [&enc[..cut], &enc[head..]].concat();
            prop_assert!(Message::decode(&damaged).is_err());
            prop_assert!(Message::decode(&enc[..cut]).is_err());
        }
    }
}
