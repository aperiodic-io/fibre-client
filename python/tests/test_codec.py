"""The codec in the SDK: the shared library's encoder against the Rust encoder's own bytes
(clients/codec/fixture.json, which the Rust test writes and decodes back), and the writer that
sends what it encodes under keys, against the fake door."""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from fake import Fake

import precog_codec
from precog import Precog, PrecogError, RateLimited
from precog_codec import Encoder

with open(os.path.join(os.path.dirname(__file__), "../../codec/fixture.json")) as f:
    FIXTURE = json.load(f)
EVENTS = [bytes.fromhex(h) for h in FIXTURE["events"]]


class Codec(unittest.TestCase):
    # Why: the door and every reader decode with the Rust codec. What this SDK sends must be
    # byte for byte what the Rust encoder makes of the same session, which decodes back to it.
    def test_the_encoder_makes_the_rust_encoder_s_bytes_of_a_session(self):
        enc = Encoder()
        self.assertEqual([enc.encode(i, e).hex() for i, e in enumerate(EVENTS)], FIXTURE["encoded"])
        # a park starts a new arena: the next event is a reset, and costs about itself
        enc.park()
        self.assertGreater(len(enc.encode(len(EVENTS), EVENTS[9])), len(EVENTS[9]))

    def door(self, **opts):
        s = Fake()
        self.addCleanup(s.close)
        return s, Precog(s.url, "good", backoff=0.001, **opts)

    # Why: over the internet answers are lost. A writer must send the same request again, so
    # the session is stored once, as the Rust encoder would store it, under one key an event.
    def test_a_writer_sends_what_it_encodes_under_its_keys_and_a_retry_stores_nothing_twice(self):
        s, c = self.door()
        w = c.writer("acme/coded", "w", 7)
        s.faults += [None, "503-stored", "429", "reset-stored"]
        for i, e in enumerate(EVENTS):
            self.assertEqual(w.append(e), {"writer": "w", "epoch": 7, "seq": i, "next_seq": i + 1})
        self.assertEqual(list(s.keys), [f"w:7:{i}" for i in range(len(EVENTS))])
        self.assertEqual(list(s.keys.values()), FIXTURE["encoded"])
        self.assertEqual(len(s.streams["acme/coded"]), len(EVENTS))

    # Why: a 409 says the key was used for other bytes, and nothing of this request is stored.
    # The writer must go on in a new log, from a reset, and an append that failed must be sent
    # before the next one, or the log would have a hole its next events name bytes from.
    def test_a_conflict_moves_the_writer_to_a_new_log_and_a_failed_append_goes_before_the_next(self):
        s, c = self.door(retries=2)
        s.keys["w:5:0"] = "ff"
        w = c.writer("acme/coded", "w", 5)
        self.assertEqual(w.append(EVENTS[0]), {"writer": "w", "epoch": 6, "seq": 0, "next_seq": 1})
        self.assertEqual(s.keys["w:6:0"], FIXTURE["encoded"][0])
        s.faults += ["429"] * 3
        with self.assertRaises(RateLimited):
            w.append(EVENTS[1])
        self.assertEqual((w.epoch, w.seq), (6, 1))
        w.append(EVENTS[2])
        self.assertEqual(list(s.keys), ["w:5:0", "w:6:0", "w:6:1", "w:6:2"])
        self.assertEqual(list(s.keys.values())[1:], FIXTURE["encoded"][:3])


    # Why: a refusal for good (400, 413) is the event's, not the log's: the writer must drop
    # it, and the next event goes as a reset at the same sequence, or every later append would
    # send the refused one first and fail with it for ever.
    def test_an_event_refused_for_good_is_dropped_and_the_next_one_goes_in_its_place(self):
        s, c = self.door()
        w = c.writer("acme/coded", "w", 1)
        w.append(EVENTS[0])
        s.faults.append("413")
        with self.assertRaises(PrecogError) as e:
            w.append(EVENTS[1])
        self.assertEqual(e.exception.status, 413)
        self.assertEqual(w.append(EVENTS[2]), {"writer": "w", "epoch": 1, "seq": 1, "next_seq": 2})
        self.assertEqual(s.keys["w:1:1"][:4], "0100")  # (a reset: its arena starts at itself)

    # Why: appends of one writer name each other's bytes in order. Appends from two threads
    # must go one after the other, each at its own sequence.
    def test_appends_from_threads_go_one_after_the_other(self):
        s, c = self.door()
        w = c.writer("acme/coded", "w", 2)
        threads = [threading.Thread(target=w.append, args=(e,)) for e in EVENTS]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(s.keys), sorted(f"w:2:{i}" for i in range(len(EVENTS))))
        self.assertEqual(len(s.streams["acme/coded"]), len(EVENTS))


class Library(unittest.TestCase):
    # Why: `pip install precog` is all a user does. Its wheel must carry the codec built for
    # its platform beside precog_codec, under the name ctypes loads there (.so, .dylib, .dll),
    # and the SDK must encode with it from anywhere, with no PRECOG_CODEC and no build.
    def test_the_codec_loads_from_beside_the_module_with_no_precog_codec(self):
        here = os.path.dirname(os.path.abspath(precog_codec.__file__))
        env = {k: v for k, v in os.environ.items() if k != "PRECOG_CODEC"}
        env["PYTHONPATH"] = here
        run = "import precog_codec as c; print(c._codec()._name); print(c.Encoder().encode(0, bytes.fromhex(%r)).hex())"
        with tempfile.TemporaryDirectory() as cwd:
            out = subprocess.run([sys.executable, "-c", run % FIXTURE["events"][0]], cwd=cwd, env=env,
                                 capture_output=True, text=True)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertEqual(out.stdout.split(), [os.path.join(here, precog_codec._NAME), FIXTURE["encoded"][0]])


if __name__ == "__main__":
    unittest.main()


class Native(unittest.TestCase):
    # Why: threads that build their first encoders at once each loaded the library and set
    # its signatures; one could call it while another was still setting them. It is loaded
    # once, under a lock.
    def test_the_library_is_loaded_once_by_threads_that_ask_at_once(self):
        import ctypes

        loads, real = [], ctypes.CDLL

        def slow(path):
            loads.append(path)
            time.sleep(0.05)
            return real(path)

        saved, precog_codec._lib, ctypes.CDLL = precog_codec._lib, None, slow
        try:
            threads = [threading.Thread(target=precog_codec._codec) for _ in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        finally:
            ctypes.CDLL, precog_codec._lib = real, saved
        self.assertEqual(len(loads), 1)

    # Why: an encoder the library could not make (NULL: no memory) was used as one, and the
    # first encode wrote through NULL. It is refused where it is made.
    def test_an_encoder_the_library_cannot_make_is_refused(self):
        class Native:
            def precog_encoder(self, *_):
                return None

        real = precog_codec._codec
        precog_codec._codec = lambda: Native()
        try:
            self.assertRaises(MemoryError, Encoder)
        finally:
            precog_codec._codec = real

    # Why: an encoder freed at interpreter shutdown, after the module's globals are gone,
    # printed "Exception ignored in ... __del__" and leaked it. It frees with what it holds.
    def test_an_encoder_freed_after_the_module_s_globals_are_gone_frees_cleanly(self):
        run = "import precog_codec as c; e = c.Encoder(); c._codec = None; del e"
        out = subprocess.run([sys.executable, "-c", run], capture_output=True, text=True,
                             env=dict(os.environ, PYTHONPATH=os.path.dirname(os.path.abspath(precog_codec.__file__))))
        self.assertEqual((out.returncode, out.stderr), (0, ""))


class Lock(unittest.TestCase):
    # Why: ctypes lets go of the GIL inside a native call, so two threads sharing an encoder
    # raced on its memory: an encode against another's copy of the output, or a park
    # (precog#206). Every native call of an encoder, and the copy of what it wrote, holds the
    # encoder's lock.
    def test_every_native_call_of_an_encoder_holds_its_lock(self):
        import ctypes

        out = ctypes.create_string_buffer(b"x")
        held = []

        class Native:
            def precog_encoder(self, *_):
                return 1

            def precog_encode(self, *_):
                held.append(enc._lock.locked())
                return 1

            def precog_out(self, _):
                held.append(enc._lock.locked())
                return ctypes.addressof(out)

            def precog_park(self, _):
                held.append(enc._lock.locked())

            def precog_encoder_free(self, _):
                held.append(enc._lock.locked())

        native, real = Native(), precog_codec._codec
        precog_codec._codec = lambda: native
        try:
            enc = Encoder()
            self.assertEqual(enc.encode(0, b"x"), b"x")
            enc.park()
            enc.__del__()
            enc.__del__()  # (freed once)
        finally:
            precog_codec._codec = real
        self.assertEqual(held, [True] * 4)
