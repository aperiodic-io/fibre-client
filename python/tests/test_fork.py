"""Forks of owned streams (docs/OWNED-AND-FORKS.md F2-0) against a Community node and the
gateway, as real processes: the Rust SDK's `Client::fork`."""
import unittest

from community import community
from precog import Forbidden, ForkRefused, Precog


class Forks(unittest.TestCase):
    def test_a_fork_reads_as_the_first_events_its_fork_event_and_its_own_and_a_cut_short_one_goes_on(self):
        """Why: a fork reads as the stream's first `at` events, times and bytes alike, then its
        fork event naming the stream and `at`, then its own. A fork cut short (its stream holds a
        prefix of the copy and no fork event) goes on when asked again; asked again once whole,
        it takes nothing over. A fork at another point, past the end, of a plain stream or to
        one, is refused, each with its code."""
        c = Precog(community(self), "key-acme", backoff=0.02)
        a = c.claim("acme/a")
        for i in range(5):
            a.append(f"e{i}", time_us=100 + i)
        cut = c.claim("acme/b")  # cut short: A's first two events, no fork event
        for i in range(2):
            cut.append(f"e{i}", time_us=100 + i)
        b = c.fork("acme/a", 3, "acme/b")
        self.assertEqual(b.next_seq, 4)
        self.assertGreater(b.epoch, cut.epoch)
        b.append("mine")
        self.assertIsNone(c.fork("acme/a", 3, "acme/b"))
        self.assertEqual([body for _, body in b.read()["events"]],
                         [b"e0", b"e1", b"e2", b'{"at":3,"from":"acme/a","type":"fork"}', b"mine"])
        c.append("acme/plain", "x")
        for frm, at, to, code, length in [("acme/a", 2, "acme/b", "conflict", None),
                                          ("acme/a", 9, "acme/c", "beyond_end", 5),
                                          ("acme/plain", 1, "acme/d", "not_owned", None),
                                          ("acme/a", 1, "acme/plain", "exists", None)]:
            with self.assertRaises(ForkRefused) as e:
                c.fork(frm, at, to)
            self.assertEqual((e.exception.status, e.exception.code, getattr(e.exception, "len", None)),
                             (409, code, length))

    def test_a_fork_to_or_from_another_tenant_is_refused(self):
        """Why: a tenant forks only within its own prefix, and nothing is written elsewhere."""
        url = community(self)
        acme, bolt = Precog(url, "key-acme", backoff=0.02), Precog(url, "key-bolt", backoff=0.02)
        acme.claim("acme/a").append("e0")
        for who in (acme, bolt):
            with self.assertRaises(Forbidden) as e:
                who.fork("acme/a", 1, "bolt/b")
            self.assertEqual(e.exception.status, 403)
        self.assertEqual(bolt.list()["streams"], [])


if __name__ == "__main__":
    unittest.main()
