"""The model test (AGENTS.md, Formal verification): random appends, reads, tails and dropped
connections against the fake door and a list of what it stored. Whatever the order: a reader
and a tail each get every stored event once, in order, and an append is stored once (when its
answer was lost too: the caller is told it does not know, and nothing is sent again)."""

import contextlib
import os
import random
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import unittest.mock

from fake import Fake
from precog import Precog, PrecogError, Unauthorized


class Model(unittest.TestCase):
    def run_seed(self, seed: int):
        rand = random.Random(seed)
        s = Fake(page_size=rand.randint(1, 4))
        c = Precog(s.url, "good", backoff=0.001)
        stored, read, tailed = [], [], []

        def follow():
            try:
                for page in c.tail("acme/s"):
                    tailed.extend(e.body for e in page.events)
            except Unauthorized:
                pass  # (how the test ends it)

        tail = threading.Thread(target=follow, daemon=True)
        tail.start()
        cursor = ""

        def read_page() -> int:
            nonlocal cursor
            page = c.read("acme/s", cursor)
            read.extend(e.body for e in page.events)
            cursor = page.cursor
            return len(page.events)

        try:
            for _ in range(60):
                op = rand.randrange(10)
                if op < 5:
                    body = rand.randbytes(rand.randrange(40))
                    fault = rand.choice([None, None, "429", "503-stored", "reset-stored"])
                    if fault:
                        s.faults.append(fault)
                    if fault in (None, "429"):
                        c.append("acme/s", body)
                    else:
                        self.assertRaises((PrecogError, OSError), c.append, "acme/s", body)
                    stored.append(body)
                elif op < 8:
                    read_page()
                elif op < 9:
                    s.drop()
                else:
                    s.drop_mid = True
            while read_page():
                pass
            deadline = time.monotonic() + 10
            while len(tailed) < len(stored) and time.monotonic() < deadline:
                time.sleep(0.002)
            self.assertEqual(s.streams.get("acme/s", []), stored, "stored once each")
            self.assertEqual(read, stored, "read")
            self.assertEqual(tailed, stored, "tailed")
        finally:
            s.key = "revoked"
            s.drop()
            tail.join(10)
            s.close()
        self.assertFalse(tail.is_alive())

    def test_model(self):
        for seed in range(1, 41):
            with self.subTest(seed=seed):
                self.run_seed(seed)


    # Why: a tail is left to follow a session for hours, often by a watcher nobody looks at.
    # What trying again cannot change (no such host, a certificate it does not trust, an
    # answer that is not the door's) must end it with the error, or it tries for ever and
    # says nothing; what can change (a connection refused, as while the gateway restarts)
    # must not end it.
    def test_a_tail_ends_on_what_trying_again_cannot_change_and_outlasts_what_it_can(self):
        def ended(url: str, within: float = 2.0):
            """What the tail raised, or None if it was still trying after `within` seconds."""
            said = []

            def run():
                try:
                    next(Precog(url, "good", backoff=0.001).tail("acme/s"))
                except Exception as e:  # noqa: BLE001 (what the test looks at)
                    said.append(e)

            t = threading.Thread(target=run, daemon=True)
            t.start()
            t.join(within)
            return said[0] if said else None

        # (no such host as the resolver says it, whatever the machine's does with the name)
        def unresolved(host, *args, **kwargs):
            if host == "no-such-host.invalid":
                raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")
            return resolve(host, *args, **kwargs)

        resolve = socket.getaddrinfo
        with unittest.mock.patch("socket.getaddrinfo", unresolved):
            self.assertIsInstance(ended("http://no-such-host.invalid"), socket.gaierror)

        with tempfile.TemporaryDirectory() as d:
            key, cert = os.path.join(d, "key.pem"), os.path.join(d, "cert.pem")
            subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
                            "-nodes", "-subj", "/CN=127.0.0.1", "-days", "1", "-keyout", key, "-out", cert],
                           check=True, capture_output=True)
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.load_cert_chain(cert, key)
        untrusted = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(untrusted.close)

        def handshakes():
            while True:
                try:
                    conn, _ = untrusted.accept()
                except OSError:
                    return
                with contextlib.suppress(OSError), tls.wrap_socket(conn, server_side=True):
                    pass

        threading.Thread(target=handshakes, daemon=True).start()
        port = untrusted.getsockname()[1]
        self.assertIsInstance(ended(f"https://127.0.0.1:{port}"), ssl.SSLCertVerificationError)

        s = Fake()
        self.addCleanup(s.close)
        Precog(s.url, "good").append("acme/s", b"x")
        s.garble = True
        self.assertIsInstance(ended(s.url), ValueError)

        closed = socket.create_server(("127.0.0.1", 0))
        port = closed.getsockname()[1]
        closed.close()
        self.assertIsNone(ended(f"http://127.0.0.1:{port}", within=0.2))


if __name__ == "__main__":
    unittest.main()
