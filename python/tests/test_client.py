import json
import os
import shutil
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import unittest.mock

import precog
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


class Cassette(unittest.TestCase):
    def test_a_cassette_is_the_base_url_and_headers_that_record_replay_or_time_travel(self):
        # Why: a cassette points an agent's model client at the proxy. Recording names the
        # session; a replay counts its calls afresh each time (a test run twice must not go on
        # from the first run's count); time travel needs the session the rest is recorded to;
        # OpenAI's SDKs take a base URL that ends in /v1.
        c = Precog("https://door.example/", "good")
        self.assertEqual(c.cassette(record="acme/run-1"), {
            "base_url": "https://door.example/v1/proxy/anthropic",
            "headers": {"Precog-Key": "good", "Precog-Session": "acme/run-1"},
        })
        a, b = (c.cassette(replay="acme/run-1", upstream="openai") for _ in range(2))
        self.assertEqual(a["base_url"], "https://door.example/v1/proxy/openai/v1")
        self.assertEqual(a["headers"]["Precog-Replay"], "acme/run-1")
        self.assertRegex(a["headers"]["Precog-Session"], r"^acme/run-1\.replay-[0-9a-f]{8,}$")
        self.assertNotEqual(a["headers"]["Precog-Session"], b["headers"]["Precog-Session"])
        self.assertEqual(c.cassette(replay="acme/run-1", until=3, record="acme/fork")["headers"], {
            "Precog-Key": "good", "Precog-Replay": "acme/run-1", "Precog-Session": "acme/fork",
            "Precog-Replay-Until": "3",
        })
        with self.assertRaises(ValueError):
            c.cassette(replay="acme/run-1", until=3)
        with self.assertRaises(ValueError):
            c.cassette()

    def test_an_upstream_that_is_not_one_path_segment_is_refused(self):
        # Why: the upstream goes in the proxy's URL, and the tenant's key in every call sent
        # there. "../streams/x" sent the agent's calls, key and all, to another of the door's
        # endpoints: an upstream is a plain name, the rest refused before any URL is made.
        c = Precog("https://door.example/", "good")
        for upstream in ["../streams/acme%2Fs", "..", "a/b", "", "a?b", "a b", "a#b"]:
            with self.assertRaises(ValueError, msg=upstream):
                c.cassette(upstream=upstream, record="acme/run-1")


class Sse(unittest.TestCase):
    # Why: an event stream's lines end in CRLF, LF or CR, and reads cut them anywhere, a CRLF
    # included. Every message is read whole, once; a comment is none; a message that never ends
    # is refused at its bound, not held until memory runs out.
    def test_messages_are_read_whatever_the_line_ends_and_the_reads_and_a_huge_one_is_refused(self):
        class Res:
            def __init__(self, chunks):
                self.chunks = list(chunks)

            def read1(self, _):
                return self.chunks.pop(0) if self.chunks else b""

        stream = b": hi\r\n\r\nid: 1\r\ndata:a\r\ndata: b\r\n\r\nevent: error\rdata\r\rdata: c\n\nid: cut"
        want = [{b"id": b"1", b"data": b"a\nb"}, {b"event": b"error", b"data": b""}, {b"data": b"c"}]
        for size in (1, 2, 3, 7, len(stream)):
            got = list(precog._sse(Res(stream[i : i + size] for i in range(0, len(stream), size))))
            self.assertEqual(got, want, size)
        with unittest.mock.patch.object(precog, "_MAX_MESSAGE", 16):
            self.assertEqual(list(precog._sse(Res([b"data: 12345\n\n"]))), [{b"data": b"12345"}])
            with self.assertRaises(ValueError):
                list(precog._sse(Res([b"data: 123456", b"7890123"])))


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

    # Why: a proxy between the client and the door may end its lines in CRLF and write a
    # field's colon with no space and a page's data in more lines than one (the SSE spec allows
    # all three). A tail must give every page all the same, not wait on a message that, read
    # as LF only, never ends.
    def test_a_tail_through_a_proxy_that_writes_crlf_and_data_lines_gives_every_page(self):
        s, c = self.door(page_size=2)
        s.crlf = True
        for i in range(3):
            c.append("acme/s", f"e{i}")
        got, until, stop = self.follow(s, c)
        until(3)
        s.drop()
        c.append("acme/s", "e3")
        until(4)
        stop()
        self.assertEqual(got, [f"e{i}" for i in range(4)])

    # Why: a client that opens a connection (and over the internet a TLS handshake) for every
    # request pays a round trip or three for each. Requests from one thread go one after the
    # other on one connection, opened again when the door closed it meanwhile, with no request
    # lost or failed for it; leaving the client's `with` closes it.
    def test_requests_share_a_connection_opened_again_once_the_door_closes_it(self):
        s, _ = self.door()
        with Precog(s.url, "good", backoff=0.001) as c:
            for i in range(4):
                c.append("acme/s", f"e{i}")
            c.read("acme/s")
            self.assertEqual(s.connections, 1)
            s.close_after = True
            c.append("acme/s", "e4")
            s.close_after = False
            time.sleep(0.05)  # (the door's close reaches the client)
            c.append("acme/s", "e5")  # (an append is not sent again: it must not fail)
            self.assertEqual(s.connections, 2)
        self.assertEqual(len(s.streams["acme/s"]), 6)
        c.read("acme/s")  # (the `with` closed it: a new one)
        self.assertEqual(s.connections, 3)

    # Why: a process with many files open (a server, a crawler) gives a new socket a number
    # of 1024 or more. The check that a kept connection is still open must work there:
    # select.select refuses such a number, and every request failed.
    def test_a_kept_connection_numbered_past_1024_is_used_again(self):
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft < 1100:
            want = 2048 if hard == resource.RLIM_INFINITY else min(2048, hard)
            if want < 1100:
                self.skipTest(f"at most {hard} files open")
            resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))
            self.addCleanup(resource.setrlimit, resource.RLIMIT_NOFILE, (soft, hard))
        s, c = self.door()
        held = []
        self.addCleanup(lambda: [os.close(fd) for fd in held])
        while not held or held[-1] < 1030:
            held.append(os.dup(0))
        os.close(held.pop())  # (every lower number taken: the client's socket gets this one)
        c.append("acme/s", "e0")
        c.append("acme/s", "e1")
        self.assertEqual(s.connections, 1)
        self.assertEqual(len(s.streams["acme/s"]), 2)

    # Why: a thread per job is how many callers share a client. A thread that ends must not
    # leave its connection open for the client's life: one socket a thread, without end.
    def test_a_thread_that_ends_closes_its_kept_connection(self):
        import gc
        s, c = self.door()
        for i in range(8):
            t = threading.Thread(target=c.append, args=("acme/s", f"e{i}"))
            t.start()
            t.join()
        gc.collect()
        self.assertEqual(len(c._conns), 0)
        self.assertEqual(len(s.streams["acme/s"]), 8)

    def test_a_tail_starts_from_the_position_it_is_given(self):
        _, c = self.door(page_size=2)
        for i in range(4):
            c.append("acme/s", f"e{i}")
        tail = c.tail("acme/s", c.read("acme/s").cursor)
        self.assertEqual([e.body for e in next(tail).events], [b"e2", b"e3"])
        tail.close()

    # Why: a client asks for what happened since a time (`from_time`). A read and a tail
    # start there, a tail whose connection drops goes on from its last page, not from the
    # time again, and a time with a cursor is the caller's error. (The fake's time is an
    # event's index.)
    def test_a_read_and_a_tail_start_from_a_time_and_a_tail_resumes_from_its_page(self):
        s, c = self.door(page_size=2)
        for i in range(6):
            c.append("acme/s", f"e{i}")
        self.assertEqual([e.body for e in c.read("acme/s", from_time_us=3).events], [b"e3", b"e4"])
        got = []
        for page in c.tail("acme/s", from_time_us=3):
            got += [e.body for e in page.events]
            if len(got) == 2:
                s.drop()
            if len(got) == 3:
                break
        self.assertEqual(got, [b"e3", b"e4", b"e5"])
        with self.assertRaises(PrecogError) as e:
            c.read("acme/s", c.read("acme/s").cursor, from_time_us=3)
        self.assertEqual(e.exception.status, 400)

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


@unittest.skipUnless(shutil.which("openssl"), "no openssl to make a certificate")
class Tls(unittest.TestCase):
    # Why: a door behind a private CA, or a pinned certificate, is reached with the caller's
    # own SSL context: the client must use the context it is given, and still refuse a
    # certificate nothing it trusts signed.
    def test_a_door_s_certificate_is_checked_against_the_ssl_context_given(self):
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d)
        cert, key = os.path.join(d, "cert.pem"), os.path.join(d, "key.pem")
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj",
                        "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", key, "-out", cert],
                       check=True, capture_output=True)
        s = Fake(tls=(cert, key))
        self.addCleanup(s.close)
        with Precog(s.url, "good", ssl_context=ssl.create_default_context(cafile=cert)) as c:
            c.append("acme/s", "e0")
        with self.assertRaises(ssl.SSLCertVerificationError):
            Precog(s.url, "good", retries=0).append("acme/s", "e1")
        self.assertEqual(s.streams["acme/s"], [b"e0"])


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


class Journals(unittest.TestCase):
    def door(self):
        s = Fake()
        self.addCleanup(s.close)
        return s, Precog(s.url, "good", backoff=0.001)

    def test_a_journal_returns_a_recorded_step_and_runs_a_new_one_once(self):
        # Why: an agent restarted, or a second replica of it, claims the session again and
        # must not run a tool call the session recorded: the journal reads the log after its
        # claim, a page at a time (events that are no journal's passed over), and returns a
        # recorded step's result without running it. A new step runs once and is recorded as
        # {step, result} at the end the journal read, with Precog-Expect-Seq.
        s, c = self.door()
        ran = []

        def tool(name):
            return lambda: ran.append(name) or {"did": name}

        for x in ("x", "y", "z"):
            c.append("acme/agent", x)
        first = c.journal("acme/agent")
        for i in "abcd":
            self.assertEqual(first.step(i, tool(i)), {"did": i})
        self.assertEqual(ran, list("abcd"))
        self.assertEqual(json.loads(s.streams["acme/agent"][6]), {"step": "d", "result": {"did": "d"}})
        self.assertEqual(s.owned[-1]["Precog-Expect-Seq"], "6")
        second = c.journal("acme/agent")
        for i in "abcd":
            self.assertEqual(second.step(i, tool("again " + i)), {"did": i})
        self.assertEqual(second.step("e", tool("e")), {"did": "e"})
        self.assertEqual(ran, list("abcde"))
        self.assertEqual(s.owned[-1]["Precog-Expect-Seq"], "7")

    def test_a_zombie_replica_is_fenced_at_its_next_step_and_each_step_is_recorded_once(self):
        # Why: the zombie-agent problem. A replica a newer claim superseded may run a tool
        # call, but its result is refused (Fenced) and never recorded; the live replica runs
        # the step itself.
        s, c = self.door()
        zombie = c.journal("acme/agent")
        zombie.step("a", lambda: "zombie a")
        live = c.journal("acme/agent")
        self.assertEqual(live.step("a", lambda: "live a"), "zombie a")
        with self.assertRaises(Fenced) as e:
            zombie.step("b", lambda: "zombie b")
        self.assertEqual(e.exception.epoch, live.epoch)
        self.assertEqual(live.step("b", lambda: "live b"), "live b")
        log = [json.loads(b) for b in s.streams["acme/agent"]]
        self.assertEqual(log, [{"step": "a", "result": "zombie a"}, {"step": "b", "result": "live b"}])

    def test_a_step_stored_with_its_answer_lost_and_stepped_again_is_recorded_once(self):
        # Why: a step's result stored with its answer cut on the way back (no status: an
        # owner's append is not sent again) fails the step, and the claim is still good. The
        # caller steps again on the same journal: the tool runs again, and the expected end
        # turns its append into SeqMismatch; the journal reads the log, finds the step
        # recorded, and returns the stored result (journal.rs, MC_journal_no_expect).
        s, c = self.door()
        journal = c.journal("acme/agent")
        runs = []

        def pay():
            runs.append(1)
            return f"paid {len(runs)}"

        s.faults.append("reset-stored")
        with self.assertRaises(OSError):
            journal.step("pay", pay)
        self.assertEqual(journal.step("pay", pay), "paid 1")
        self.assertEqual(len(runs), 2)
        self.assertEqual([json.loads(b) for b in s.streams["acme/agent"]], [{"step": "pay", "result": "paid 1"}])
        self.assertEqual(s.owned[-1]["Precog-Expect-Seq"], "0")

    def test_model_replicas_racing_on_a_journal_record_each_step_once(self):
        # Why: the journal's model (crates/models/src/journal.rs): replicas claim, replay,
        # step and append in any interleaving, with the gateway restarted (Reclaim) and
        # answers lost (503 after the result was stored), each replica claiming again after
        # either. Along any walk no step is recorded twice (RecordedOnce), and every result a
        # replica was given for a step is the one recorded for it.
        import random

        for walk in range(60):
            s, c = self.door()
            rnd, replicas, given = random.Random(walk), [None, None, None], {}
            for i in range(40):
                r, fault = rnd.randrange(3), rnd.randrange(10)
                if fault == 0:
                    s.restart()
                elif fault == 1:
                    s.faults.append("503-stored")
                try:
                    if replicas[r] is None:
                        replicas[r] = c.journal("acme/m")
                    step = f"step-{rnd.randrange(5)}"
                    result = replicas[r].step(step, lambda r=r, i=i: f"{r}:{i}")
                    self.assertEqual(given.setdefault(step, result), result, f"{step} given twice differently")
                except PrecogError:
                    replicas[r] = None  # fenced, reclaim or not known: this replica claims again
                s.faults.clear()
            log = [json.loads(b) for b in s.streams.get("acme/m", [])]
            steps = [e["step"] for e in log]
            self.assertEqual(len(set(steps)), len(steps), f"recorded twice: {steps}")
            for e in log:
                if e["step"] in given:
                    self.assertEqual(given[e["step"]], e["result"])

