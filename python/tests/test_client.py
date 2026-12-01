import threading
import time
import unittest

from fake import EPOCH, Fake
from precog import Deleted, Fenced, Forbidden, Precog, PrecogError, QuotaExceeded, RateLimited, Reclaim, SeqMismatch, Unauthorized


class Url(unittest.TestCase):
    def test_a_url_of_another_scheme_or_no_host_is_refused_before_any_connection(self):
        # Why: the key goes in a header of every request. A scheme that is not exactly https
        # was sent over plain HTTP ("htps://", "ftp://": precog#206): only http and https
        # with a host are taken, the rest refused before a byte is sent.
        for url in ["htps://door.example", "ftp://door.example", "door.example", "https:///v1", "http://"]:
            with self.assertRaises(ValueError, msg=url):
                Precog(url, "good")
        for url in ["https://door.example", "http://127.0.0.1:8080/base"]:
            Precog(url, "good")


class Client(unittest.TestCase):
    def door(self, **opts):
        s = Fake(**opts)
        self.addCleanup(s.close)
        return s, Precog(s.url, "good", backoff=0.001)

    def follow(self, s, c, stream="acme/s"):
        """A tail in a thread, and what it has been given so far; it ends when the key does."""
        got = []

        def run():
            with self.assertRaises(Unauthorized):
                for page in c.tail(stream):
                    got.extend(e.body.decode() for e in page.events)

        t = threading.Thread(target=run, daemon=True)
        t.start()

        def until(n):
            deadline = time.monotonic() + 10
            while len(got) < n and time.monotonic() < deadline:
                time.sleep(0.002)

        def stop():
            s.key = "revoked"
            s.drop()
            t.join(10)
            self.assertFalse(t.is_alive())

        return got, until, stop

    # Why: a session is appended, then read by someone who was not there. Every event must
    # come back whole, in order, whatever its bytes, with a position that reads on.
    def test_a_session_appended_is_read_back_whole_page_after_page(self):
        _, c = self.door()
        sent = [b'{"call":0}', "ünï/cödé".encode(), bytes([0, 255, 254, 10]), b""]
        self.assertEqual(c.append("acme/s 1", '{"call":0}'), {"writer": "http-fake", "epoch": EPOCH, "seq": 0})
        for body in sent[1:]:
            c.append("acme/s 1", body)
        got, cursor = [], ""
        while True:
            page = c.read("acme/s 1", cursor)
            if not page.events:
                break
            got += page.events
            cursor = page.cursor
        self.assertEqual([e.seq for e in got], [0, 1, 2, 3])
        self.assertEqual([e.body for e in got], sent)
        self.assertEqual((got[0].writer, got[0].epoch, got[0].time_us), ("http-fake", EPOCH, 0))

    # Why: each refusal asks something different of its caller (a new key, another stream,
    # wait, delete), so each must arrive as its own type, with what the service said.
    def test_each_refusal_is_its_own_error(self):
        s, c = self.door()
        with self.assertRaisesRegex(Forbidden, "other/s") as refused:
            c.read("other/s")
        self.assertEqual((refused.exception.status, refused.exception.code), (403, "forbidden"))
        s.faults.append("507")
        with self.assertRaises(QuotaExceeded) as refused:
            c.append("acme/s", b"x")
        self.assertEqual((refused.exception.status, refused.exception.code), (507, "quota"))
        s.key = "another"
        with self.assertRaises(Unauthorized) as refused:
            c.append("acme/s", b"x")
        self.assertEqual((refused.exception.status, refused.exception.code), (401, "unauthorized"))
        self.assertRaises(Unauthorized, c.list)
        # (a door from before the code: none)
        self.assertIsNone(PrecogError(500, "x").code)
        self.assertRaises(Unauthorized, next, c.tail("acme/s"))
        self.assertTrue(issubclass(Unauthorized, PrecogError))

    # Why: an append has no identity at this door, so one sent twice is stored twice. The
    # door refuses over the rate before it reads the event: that, and nothing else, is sent
    # again.
    def test_an_append_is_sent_again_after_429_and_never_after_an_answer_that_was_lost(self):
        s, c = self.door()
        s.faults += ["429", "429"]
        c.append("acme/s", b"once")
        self.assertEqual(len(s.streams["acme/s"]), 1)
        s.faults.append("503-stored")
        with self.assertRaises(PrecogError) as failed:
            c.append("acme/s", b"unknown")
        self.assertEqual(failed.exception.status, 503)
        s.faults.append("reset-stored")
        self.assertRaises(OSError, c.append, "acme/s", b"lost")
        self.assertEqual(len(s.streams["acme/s"]), 3)
        s.faults += ["429"] * 9
        patient = Precog(s.url, "good", backoff=0.001, retries=2)
        self.assertRaises(RateLimited, patient.append, "acme/s", b"never")
        self.assertEqual(len(s.streams["acme/s"]), 3)

    # Why: a tail is how an agent's watcher follows a session for hours. A connection that
    # drops, even in the middle of a message, must cost it no event and give it none twice.
    def test_a_tail_resumes_from_its_last_position_after_its_connection_drops(self):
        s, c = self.door(page_size=2)
        for i in range(5):
            c.append("acme/s", f"e{i}")
        got, until, stop = self.follow(s, c)
        until(5)
        s.drop()
        c.append("acme/s", "e5")
        until(6)
        s.drop_mid = True
        c.append("acme/s", "e6")
        c.append("acme/s", "e7")
        until(8)
        stop()
        self.assertEqual(got, [f"e{i}" for i in range(8)])

    # Why: a connection can die without a word (a NAT that forgot it). The door says
    # "nothing new" every 15 seconds so that silence means dead: the tail connects again.
    def test_a_tail_that_hears_nothing_connects_again(self):
        s, _ = self.door()
        c = Precog(s.url, "good", backoff=0.001, idle=0.05)
        c.append("acme/s", "e0")
        s.mute = True
        threading.Timer(0.1, lambda: setattr(s, "mute", False)).start()
        self.assertEqual([e.body for e in next(c.tail("acme/s")).events], [b"e0"])

    def test_a_tail_starts_from_the_position_it_is_given(self):
        _, c = self.door(page_size=2)
        for i in range(4):
            c.append("acme/s", f"e{i}")
        tail = c.tail("acme/s", c.read("acme/s").cursor)
        self.assertEqual([e.body for e in next(tail).events], [b"e2", b"e3"])
        tail.close()

    def test_streams_are_listed_and_deleted_and_usage_is_asked_for_a_period(self):
        s, c = self.door()
        for name in ["acme/a", "acme/b", "acme/c"]:
            c.append(name, b"x")
        self.assertEqual(c.list(limit=2), {"streams": ["acme/a", "acme/b"], "more": True})
        self.assertEqual(c.list(prefix="acme/", after="acme/b"), {"streams": ["acme/c"], "more": False})
        self.assertEqual(c.delete("acme/a"), {"deleted_below": EPOCH + 1})
        self.assertNotIn("acme/a", s.streams)
        self.assertEqual(c.usage(from_ms=5, to_ms=9)["appended_events"], 3)
        self.assertEqual(s.asked, "from_ms=5&to_ms=9")

    # Why: a key read from a file ends in a newline, and http.client's error for a header it
    # will not send holds the header: the key would be in every traceback. A key is stripped,
    # and one that still holds whitespace is refused without being repeated.
    def test_a_key_with_a_newline_is_stripped_and_one_with_whitespace_inside_is_refused_unnamed(self):
        s, _ = self.door()
        Precog(s.url, "good\n", backoff=0.001).append("acme/s", b"x")
        with self.assertRaises(ValueError) as refused:
            Precog(s.url, "pk_SE\nCRET")
        self.assertNotIn("SE", str(refused.exception))

    # Why: a `.` or `..` segment is resolved by whatever stands before the door (and by the
    # other clients' platforms), so the name would reach another stream than the one named.
    def test_a_stream_name_with_a_dot_segment_is_refused_before_any_request(self):
        s, c = self.door()
        for name in ["acme/users/../admin", "acme/./x", "..", "acme/.."]:
            with self.assertRaises(ValueError, msg=name):
                c.append(name, b"x")
            with self.assertRaises(ValueError, msg=name):
                c.read(name)
        self.assertEqual(s.streams, {})
        c.append("acme/a..b/.c", b"x")

    # Why: a writer log is named by its writer and epoch, and epoch 0 is one the door takes
    # (`<writer>:0:<seq>`). Taken for none, it was the clock's, so the same arguments named
    # another log each time (the codebase audit of 2026-11-27, finding 8).
    def test_a_writer_of_epoch_0_writes_epoch_0(self):
        s, c = self.door()
        w = c.writer("acme/s", "w", 0)
        self.assertEqual((w.writer, w.epoch), ("w", 0))
        self.assertEqual(w.append(b"x")["epoch"], 0)
        self.assertEqual(c.writer("acme/s", "w", 0).epoch, 0)
        self.assertGreater(c.writer("acme/s", "w").epoch, 0)

    # Why: a delete is a record above every writer, so one sent twice also deletes what was
    # appended between the two: like an append, it is sent again only after 429.
    def test_a_delete_is_not_sent_again_after_an_answer_that_was_lost(self):
        s, c = self.door()
        c.append("acme/s", b"x")
        s.faults.append("503-stored")
        with self.assertRaises(PrecogError) as failed:
            c.delete("acme/s")
        self.assertEqual((failed.exception.status, s.deletes), (503, 1))
        s.faults.append("429")
        c.delete("acme/s")
        self.assertEqual(s.deletes, 2)


    # Why: an answer of 200 whose body does not parse was cut on its way: no answer at all.
    # A request that changes nothing is sent again, as the TypeScript SDK does; an append is
    # not (it may be stored), and says so.
    def test_a_200_that_does_not_parse_is_no_answer_sent_again_only_if_it_changes_nothing(self):
        s, c = self.door()
        c.append("acme/s", b"x")
        s.cut_reads = 2
        self.assertEqual([e.body for e in c.read("acme/s").events], [b"x"])
        s.cut_reads = 9
        with self.assertRaises(ValueError):
            Precog(s.url, "good", backoff=0.001, retries=2).read("acme/s")
        self.assertEqual(s.cut_reads, 6)


if __name__ == "__main__":
    unittest.main()


class Owned(unittest.TestCase):
    def door(self):
        s = Fake()
        self.addCleanup(s.close)
        return s, Precog(s.url, "good", backoff=0.001)

    def test_a_claim_s_appends_take_the_next_sequence_numbers_under_its_epoch(self):
        # Why: an owner's events take the stream's next sequence numbers under its claim's
        # epoch, which the door knows it by. Each append says the epoch to the digit, the time
        # it was given, and an expected sequence number only when asked to.
        s, c = self.door()
        c.append("acme/o", "before")
        o = c.claim("acme/o")
        self.assertGreater(o.epoch, 2**53)
        self.assertEqual(o.next_seq, 1)
        for seq in (1, 2):
            self.assertEqual(o.append(f"e{seq}", time_us=7), {"epoch": o.epoch, "seq": seq, "next_seq": seq + 1})
        self.assertEqual(o.next_seq, 3)
        self.assertEqual(o.append("e3", expect_seq=3)["seq"], 3)
        self.assertEqual(s.owned[0]["Precog-Owner-Epoch"], str(o.epoch))
        self.assertEqual(s.owned[0]["Precog-Time-Us"], "7")
        self.assertNotIn("Precog-Expect-Seq", s.owned[0])
        self.assertEqual(s.owned[2]["Precog-Expect-Seq"], "3")
        self.assertEqual(s.streams["acme/o"], [b"before", b"e1", b"e2", b"e3"])
        # a client that kept its claim's epoch (another process) appends under it
        again = c.owner("acme/o", o.epoch)
        self.assertIsNone(again.next_seq)
        self.assertEqual(again.append("e4")["seq"], 4)
        self.assertEqual(again.next_seq, 5)

    def test_each_refusal_of_an_owner_is_its_own_error_and_none_claims_again_by_itself(self):
        # Why: each refusal asks something different of the caller: a newer claim took the
        # stream, the door holds no owner of the epoch (claim again), the stream is not where
        # the caller thought, the stream is gone. The SDK never claims again by itself: that
        # would fence another writer.
        s, c = self.door()
        first = c.claim("acme/o")
        first.append("a")
        with self.assertRaises(SeqMismatch) as e:
            first.append("b", expect_seq=0)
        self.assertEqual((e.exception.status, e.exception.code, e.exception.next_seq), (409, "seq_mismatch", 1))
        second = c.claim("acme/o")
        with self.assertRaises(Fenced) as e:
            first.append("late")
        self.assertEqual((e.exception.code, e.exception.epoch), ("fenced", second.epoch))
        s.restart()
        with self.assertRaises(Reclaim) as e:
            second.append("after a restart")
        self.assertEqual((e.exception.status, e.exception.code), (409, "reclaim"))
        self.assertEqual(s.owners["acme/o"]["epoch"], second.epoch, "no claim was made")
        third = c.claim("acme/o")
        self.assertEqual(third.next_seq, 1)
        c.delete("acme/o")
        with self.assertRaises(Deleted) as e:
            third.append("gone")
        self.assertEqual((e.exception.status, e.exception.deleted_below), (404, EPOCH + 1))
        for E in (Fenced, Reclaim, SeqMismatch, Deleted):
            self.assertTrue(issubclass(E, PrecogError))

    def test_an_owner_s_append_is_sent_again_only_after_429(self):
        # Why: an owner's append whose answer was lost may be stored; sent again, it would be a
        # second event (or, at the door, a request behind an unknown outcome: reclaim).
        s, c = self.door()
        o = c.claim("acme/o")
        s.faults.append("429")
        self.assertEqual(o.append("a")["seq"], 0)
        s.faults.append("503-stored")
        with self.assertRaises(PrecogError) as e:
            o.append("b")
        self.assertEqual(e.exception.status, 503)
        self.assertEqual(s.streams["acme/o"], [b"a", b"b"])

    def test_an_encoding_owner_sends_each_event_encoded_for_its_claim_s_log(self):
        # Why: an encoding owner's first event is a reset at the claim's next sequence number
        # (the door checks the arena starts in the claim's log), and an event the door refused
        # is not in the stream, so the next names none of its bytes.
        from precog_codec import Encoder

        s, c = self.door()
        c.append("acme/o", "before")
        o = c.claim("acme/o", encode=True)
        want = Encoder()
        a, b = b'{"call":1,"text":"hello"}', b'{"call":1,"text":"hello"},{"call":2}'
        o.append(a)
        o.append(b)
        self.assertEqual(s.streams["acme/o"][1:], [want.encode(1, a), want.encode(2, b)])
        self.assertEqual(s.owned[0]["Content-Type"], "application/x-precog-extents")
        s.faults.append("400")
        with self.assertRaises(PrecogError):
            o.append(b"refused")
        o.append(b)
        self.assertEqual(s.streams["acme/o"][3], Encoder().encode(3, b))

