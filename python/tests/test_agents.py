"""PrecogSession (precog_agents.py), an OpenAI Agents SDK session, against the fake door: no
openai-agents needed here (the acceptance scenario runs it under a real Runner)."""
import asyncio
import json
import os
import random
import sys
import unittest
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from fake import Fake  # noqa: E402
from precog import Fenced, Precog, PrecogError, SeqMismatch  # noqa: E402
from precog_agents import PrecogSession  # noqa: E402


def item(i):
    return {"role": "user", "content": f"message {i}"}


def entries(s, stream):
    """The session's entries in the fake's stream, their ids taken out (others' passed over)."""
    out = []
    for b in s.streams.get(stream, []):
        try:
            e = json.loads(b)
        except ValueError:
            continue
        if isinstance(e, dict) and e.pop("id", None):
            out.append(e)
    return out


class Sessions(unittest.TestCase):
    def door(self):
        s = Fake()
        self.addCleanup(s.close)
        return s, Precog(s.url, "good", backoff=0.001)

    def test_a_session_keeps_its_history_as_markers_and_another_process_reads_it(self):
        # Why: the SDK's protocol on an append-only log: add_items appends the items, pop_item
        # and clear_session append a marker, each with an id, and get_items(limit) is the
        # latest `limit` items of the log's fold, in order, read a page at a time; events that
        # are no session's (not JSON, or with no id) are passed over. A second process (a new
        # session object on the same id) reads the same history.
        s, c = self.door()
        c.append("acme/chat", "not json")
        c.append("acme/chat", json.dumps({"items": ["no id"]}))
        a = PrecogSession("acme/chat", c)
        run = asyncio.run
        self.assertEqual(run(a.get_items()), [])
        self.assertIsNone(run(a.pop_item()))
        run(a.add_items([item(i) for i in range(4)]))
        run(a.add_items([item(4)]))
        run(a.add_items([]))
        self.assertEqual(run(a.pop_item()), item(4))
        self.assertEqual(run(a.get_items()), [item(i) for i in range(4)])
        self.assertEqual(run(a.get_items(2)), [item(2), item(3)])
        self.assertEqual(run(a.get_items(0)), [])
        run(a.clear_session())
        run(a.add_items([item(5), item(6)]))
        self.assertEqual(entries(s, "acme/chat"), [
            {"items": [item(i) for i in range(4)]}, {"items": [item(4)]}, {"pop": True},
            {"clear": True}, {"items": [item(5), item(6)]}])
        b = PrecogSession("acme/chat", c, session_settings=SimpleNamespace(limit=1))
        self.assertEqual(b.session_id, "acme/chat")
        self.assertEqual(run(b.get_items()), [item(6)])
        self.assertEqual(run(b.get_items(5)), [item(5), item(6)])

    def test_a_session_that_only_reads_fences_no_one(self):
        # Why: the SDK's pattern is a session object a request: a transcript view, or a request
        # that only reads, must not take the stream from the process mid-turn. A session claims
        # at its first add or pop; its reads before are plain reads.
        s, c = self.door()
        live = PrecogSession("acme/chat", c)
        asyncio.run(live.add_items([item(0)]))
        view = PrecogSession("acme/chat", c)
        self.assertEqual(asyncio.run(view.get_items()), [item(0)])
        asyncio.run(live.add_items([item(1)]))
        self.assertEqual(asyncio.run(view.get_items()), [item(0), item(1)])
        self.assertEqual(asyncio.run(live.get_items()), [item(0), item(1)])

    def test_a_process_a_newer_one_superseded_is_refused_and_appends_nothing(self):
        # Why: two processes on one session never interleave silently. The newer claims the
        # stream at its first add; the older is refused (Fenced, with the newer epoch) at its
        # next operation, a read included, and its items are not stored.
        s, c = self.door()
        old = PrecogSession("acme/chat", c)
        asyncio.run(old.add_items([item(0)]))
        new = PrecogSession("acme/chat", c)
        self.assertEqual(asyncio.run(new.get_items()), [item(0)])
        asyncio.run(new.add_items([item(1)]))
        for op in (lambda: old.add_items([item(2)]), old.get_items, old.pop_item, old.clear_session):
            with self.assertRaises(Fenced) as e:
                asyncio.run(op())
            self.assertEqual(e.exception.epoch, new._owner.epoch)
        self.assertEqual(asyncio.run(new.get_items()), [item(0), item(1)])

    def test_a_turn_read_before_another_process_added_is_refused_its_claim(self):
        # Why: a session reads its turn's history before it claims; if another process added
        # since, its turn was computed from a history it did not see. Its claim is refused
        # (SeqMismatch) and stores nothing: the caller takes a new session and reads again
        # (session.rs, MC_session_no_claim_check).
        s, c = self.door()
        other = PrecogSession("acme/chat", c)
        asyncio.run(other.add_items([item(0)]))
        late = PrecogSession("acme/chat", c)
        self.assertEqual(asyncio.run(late.get_items()), [item(0)])
        asyncio.run(other.add_items([item(1)]))
        with self.assertRaises(SeqMismatch):
            asyncio.run(late.add_items([item(2)]))
        self.assertEqual(entries(s, "acme/chat"), [{"items": [item(0)]}, {"items": [item(1)]}])
        asyncio.run(other.add_items([item(3)]))  # (and the other is not fenced by it)

    def test_an_add_stored_with_its_answer_lost_is_found_by_its_id_and_stored_once(self):
        # Why: an add whose answer was lost after it was stored (the connection cut, or 503)
        # must not fail the call, or the caller sends the items again and the history has them
        # twice: the session reads the log again and finds its entry by its id
        # (session.rs, MC_session_no_recheck). The next pop returns that item.
        s, c = self.door()
        a = PrecogSession("acme/chat", c)
        asyncio.run(a.add_items([item(0)]))
        for i, fault in ((1, "reset-stored"), (2, "503-stored")):
            s.faults.append(fault)
            asyncio.run(a.add_items([item(i)]))
        self.assertEqual(entries(s, "acme/chat"), [{"items": [item(i)]} for i in range(3)])
        self.assertEqual(asyncio.run(a.pop_item()), item(2))
        self.assertEqual(asyncio.run(a.get_items()), [item(0), item(1)])

    def test_an_add_that_lands_after_the_recheck_read_is_stored_once(self):
        # Why: an add still on its way when the client gives up (a timeout) can land after
        # the session's recheck read did not find it. Each append carries the end it read
        # (Precog-Expect-Seq), and one not found is sent again with the same id at the same
        # end: the late one took that end, the copy is refused (SeqMismatch), and a read finds
        # the id. The call succeeds, and the items are stored once
        # (session.rs, MC_session_adds_no_expect_seq).
        s, c = self.door()
        a = PrecogSession("acme/chat", c)
        asyncio.run(a.add_items([item(0)]))
        s.faults.append("late")
        asyncio.run(a.add_items([item(1)]))
        self.assertEqual(entries(s, "acme/chat"), [{"items": [item(0)]}, {"items": [item(1)]}])
        self.assertEqual([h.get("Precog-Expect-Seq") for h in s.owned[-2:]], ["1", "1"])
        self.assertEqual(asyncio.run(a.get_items()), [item(0), item(1)])

    def test_a_session_refused_its_claim_stays_refused(self):
        # Why: a turn refused its claim (SeqMismatch) must not be added by the caller sending
        # it again on the same session object, on the history it did not read: the session is
        # dead after the refusal, every operation refused, and the caller takes a new one.
        s, c = self.door()
        other = PrecogSession("acme/chat", c)
        asyncio.run(other.add_items([item(0)]))
        late = PrecogSession("acme/chat", c)
        asyncio.run(late.get_items())
        asyncio.run(other.add_items([item(1)]))
        for op in (lambda: late.add_items([item(2)]), late.get_items, late.pop_item):
            with self.assertRaises(SeqMismatch):
                asyncio.run(op())
        self.assertEqual(entries(s, "acme/chat"), [{"items": [item(0)]}, {"items": [item(1)]}])

    def test_model_processes_on_one_session_agree_with_the_log(self):
        # Why: the session's model (crates/models/src/session.rs): processes read, add, pop and
        # clear in any interleaving, answers lost after storing and the gateway restarted, a
        # refused process taking a new session. After every step: a read is the log's fold, a
        # pop returned the item the fold removes, no add is stored twice, and no add of a turn
        # succeeded on a history another process wrote to since that turn read it.
        for walk in range(60):
            s, c = self.door()
            rnd, procs, turn, by, n = random.Random(walk), [None, None], [None, None], [], 0

            def fold():
                h = []
                for e in entries(s, "acme/m"):
                    h = [] if "clear" in e else h[:-1] if "pop" in e else h + e["items"]
                return h

            for _ in range(30):
                r, op, fault = rnd.randrange(2), rnd.randrange(4), rnd.randrange(8)
                if procs[r] is None:
                    procs[r], turn[r] = PrecogSession("acme/m", c), None
                if fault == 0:
                    s.restart()
                elif fault == 1:
                    s.faults.append(rnd.choice(["reset-stored", "503-stored", "late"]))
                before, length = fold(), len(s.streams.get("acme/m", []))
                try:
                    if op == 0:
                        asyncio.run(procs[r].add_items([item(n), item(n + 1)][:rnd.randrange(1, 3)]))
                        n += 2
                        if turn[r] is not None:
                            self.assertEqual(by[turn[r]:length], [r] * (length - turn[r]), "a stale turn added")
                    elif op == 1:
                        self.assertEqual(asyncio.run(procs[r].pop_item()), before[-1] if before else None)
                    elif op == 2:
                        asyncio.run(procs[r].clear_session())
                    else:
                        self.assertEqual(asyncio.run(procs[r].get_items()), before)
                        turn[r] = length
                except (PrecogError, OSError):
                    procs[r] = None  # refused, or not known: a new session
                by += [r] * (len(s.streams.get("acme/m", [])) - length)
                s.faults.clear()
            added = [i for e in entries(s, "acme/m") for i in e.get("items", [])]
            self.assertEqual(len(added), len({i["content"] for i in added}), "an add stored twice")


if __name__ == "__main__":
    unittest.main()
