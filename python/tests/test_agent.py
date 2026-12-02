"""Agent mailboxes over HTTP (crates/models/src/mailbox.rs) against the fake door: the Rust
SDK's conventions (clients/rust/src/agent.rs). Against real processes, with a Rust agent:
features/clients.feature."""

import threading
import time
import unittest
from urllib.parse import unquote

from fake import Fake
from precog import Message, Precog, inbox, session


class Agents(unittest.TestCase):
    def door(self):
        s = Fake(page_size=2)
        self.addCleanup(s.close)
        return s, Precog(s.url, "good", backoff=0.001)

    def answer_all(self, c, id, answer, times=1):
        """Agent `id` answers each request in its mailbox with `answer(body)`, `times` times
        (a second: as after a crash before its commit), then commits."""
        mailbox = c.mailbox("acme", id)
        got = mailbox.next(wait=2)
        for m in got:
            for _ in range(times):
                c.send(m.reply_to, m.reply(answer(m.body.decode())))
        mailbox.commit()
        return got

    def test_names_and_a_message_are_the_rust_sdk_s_byte_for_byte(self):
        # Why: an agent and a session are found by these names, and a message is these bytes,
        # by every SDK: the Rust SDK's, byte for byte (the TypeScript SDK's test holds the same
        # bytes), whatever the id holds.
        self.assertEqual(inbox("acme", "a1"), "acme/agents/a1/inbox")
        self.assertEqual(session("acme", "s1"), ("acme/agents/sessions/s1/in", "acme/agents/sessions/s1/out"))
        self.assertEqual(Message("r-1", "acme/r", b"q").encode(), b'["r-1","acme/r"]\nq')
        odd = 'a\nb"c\\d\x01\x1f\x7f/é 🌍'
        head = Message(odd, "", bytes([0, 10, 255])).encode().split(b"\n")[0]
        self.assertEqual(head, '["a\\nb\\"c\\\\d\\u0001\\u001f\x7f/é 🌍",""]'.encode())
        m = Message(odd, "x\ny", bytes([0, 10, 255]))
        self.assertEqual(Message.decode(m.encode()), m)
        self.assertEqual(m.reply("a"), Message(odd, "", "a"))
        for bad in [b"no newline", b'{"id":1}\n', b'["r-1"]\n', b'["r-1",2]\n', b"[\n", b'["\xff",""]\n']:
            with self.assertRaises(ValueError, msg=bad):
                Message.decode(bad)

    def test_a_request_is_answered_and_its_reply_taken_by_its_id(self):
        # Why: a request reaches the agent's mailbox, sent raw under its id as its dedup id
        # (percent-encoded), and its reply comes back to the requester by its id.
        s, c = self.door()
        asker = c.requester("acme/agents/c1/replies")
        id = asker.request(inbox("acme", "a1"), '{"q":"2+2"}', id="r-é/1")
        seen = self.answer_all(c, "a1", lambda q: f"{q} = 4")
        self.assertEqual([(m.id, m.reply_to) for m in seen], [(id, "acme/agents/c1/replies")])
        r = asker.reply(id, timeout=2)
        self.assertEqual((r.id, r.body), (id, b'{"q":"2+2"} = 4'))
        self.assertEqual([unquote(d) for d in s.dedup_ids], [id, id])

    def test_a_requester_that_hears_no_reply_in_its_deadline_is_told_so(self):
        # Why: no scheduled messages: a requester bounds its own wait, and is told.
        _, c = self.door()
        asker = c.requester("acme/agents/c2/replies")
        id = asker.request(inbox("acme", "nobody"), "hello?")
        t0 = time.monotonic()
        self.assertIsNone(asker.reply(id, timeout=0.3))
        self.assertLess(time.monotonic() - t0, 2)

    def test_a_duplicate_reply_and_a_late_one_are_never_taken_for_the_next_request(self):
        # Why: an agent that dies before its commit answers again; a request given up is
        # answered late. Neither is taken for the next request (`OnlyItsReply`).
        _, c = self.door()
        asker = c.requester("acme/agents/c3/replies")
        first = asker.request(inbox("acme", "a3"), "one")
        self.assertIsNone(asker.reply(first, timeout=0.2))
        self.answer_all(c, "a3", lambda q: q + "!", times=2)
        second = asker.request(inbox("acme", "a3"), "two")
        self.answer_all(c, "a3", lambda q: q + "!", times=2)
        self.assertEqual(asker.reply(second, timeout=2).body, b"two!")

    def test_a_requester_restarted_mid_wait_gets_the_reply_that_came_while_it_was_down(self):
        # Why: started again from the position saved with its request (`persist_cursor`).
        _, c = self.door()
        asker = c.requester("acme/agents/c4/replies")
        id = asker.request(inbox("acme", "a4"), "ping")
        saved = asker.cursor
        self.answer_all(c, "a4", lambda q: "pong")
        self.assertEqual(c.requester("acme/agents/c4/replies", cursor=saved).reply(id, timeout=2).body, b"pong")

    def test_a_reply_that_comes_during_the_wait_is_taken(self):
        # Why: the wait polls on until its deadline: a reply that comes during it is taken.
        _, c = self.door()
        asker = c.requester("acme/agents/c6/replies")
        id = asker.request(inbox("acme", "a6"), "later")
        threading.Timer(0.2, lambda: self.answer_all(c, "a6", lambda q: q + "!")).start()
        self.assertEqual(asker.reply(id, timeout=5).body, b"later!")

    def test_an_event_that_is_not_a_message_is_passed_over_and_a_reply_stream_is_an_agent_stream(self):
        # Why: one that is not a message is passed over (logged), never taken for one, and
        # never stops the agent or the requester; a reply stream elsewhere than an agent
        # stream is refused before anything is sent (found in review).
        _, c = self.door()
        c.append(inbox("acme", "a7"), '["only one"]\nnot a message')
        asker = c.requester("acme/agents/c7/replies")
        id = asker.request(inbox("acme", "a7"), "q")
        c.append("acme/agents/c7/replies", '["r",2]\nnot a reply')
        with self.assertLogs("precog", "WARNING") as logged:
            self.answer_all(c, "a7", lambda q: "a")
            self.assertEqual(asker.reply(id, timeout=2).body, b"a")
        self.assertEqual(len(logged.records), 2)
        with self.assertRaises(ValueError):
            c.requester("acme/replies")

    def test_an_agent_s_mailbox_goes_on_from_its_commit_across_a_restart(self):
        # Why: an agent restarted reads from where it committed (its group's position).
        s, c = self.door()
        asker = c.requester("acme/agents/c5/replies")
        for q in ["a", "b", "c"]:
            asker.request(inbox("acme", "a5"), q)
        first = c.mailbox("acme", "a5")
        self.assertEqual([m.body for m in first.next(wait=1)], [b"a", b"b"])
        # (died before its commit: it all again)
        second = c.mailbox("acme", "a5")
        self.assertEqual([m.body for m in second.next(wait=1)], [b"a", b"b"])
        second.commit()
        self.assertEqual(s.groups[("acme/agents/a5/inbox", "a5")] != "", True)
        third = c.mailbox("acme", "a5")
        self.assertEqual([m.body for m in third.next(wait=1)], [b"c"])
        self.assertEqual(third.next(wait=0.1), [])
        c.mailbox("acme", "a5").commit()  # (nothing read: nothing committed)


if __name__ == "__main__":
    unittest.main()
