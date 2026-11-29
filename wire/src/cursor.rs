//! Reader cursor and time helpers shared by `precog-cluster` and `precog-client`.

use crate::proto::{LogId, WireCursor};
use std::collections::BTreeMap;

/// Per-writer-log sequence frontier: the next sequence number expected for each `(stream, writer, epoch)`.
pub type Cursor = BTreeMap<LogId, u64>;

/// What a node tells a fold (`Store::ends`): per writer log, (where retention took it to, its
/// end); per writer, the epoch it fences below.
pub type Ends = (BTreeMap<LogId, (u64, u64)>, BTreeMap<String, u64>);

/// A cursor's fold (CursorBound, mark): the sequence of an entry that says its epoch, and
/// every lower one of the writer the cursor does not name, is read to its end.
pub const FOLDED: u64 = u64::MAX;

/// Where `cursor` reads `log` from (CursorBound, From): its entry; for a log it does not
/// name, nowhere (`FOLDED`) if a later epoch of its writer is a fold, else its start (None).
pub fn position(cursor: &Cursor, log: &LogId) -> Option<u64> {
    if let Some(&c) = cursor.get(log) {
        return Some(c);
    }
    let mut later = (cursor.range(log..)).take_while(|(l, _)| l.writer == log.writer);
    later
        .any(|(l, &c)| c == FOLDED && l.stream == log.stream)
        .then_some(FOLDED)
}

pub fn cursor_to_wire(c: &Cursor, stream: &str) -> WireCursor {
    c.iter()
        .filter(|(l, _)| l.stream == stream)
        .map(|(l, s)| (l.writer.clone(), l.epoch, *s))
        .collect()
}

pub fn cursor_from_wire(w: WireCursor, stream: &str) -> Cursor {
    w.into_iter()
        .map(|(writer, epoch, s)| {
            (
                LogId {
                    stream: stream.into(),
                    writer,
                    epoch,
                },
                s,
            )
        })
        .collect()
}

pub fn now_ms() -> u64 {
    crate::clock::system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    /// Why: a reader's position and an event's age are counted from it; a clock that read the
    /// epoch would make every event look decades old.
    #[test]
    fn now_is_the_wall_clock_in_milliseconds() {
        let now = super::now_ms();
        assert!(now > 1_577_836_800_000, "after 2020: {now}");
    }
}
