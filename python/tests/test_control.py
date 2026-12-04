"""An owned stream's control events (docs/OWNED-AND-FORKS.md F1-4) against a Community node
and the gateway, as real processes."""
import unittest

from community import community
from precog import Precog, control_event


class ControlEvents(unittest.TestCase):
    def test_a_claim_is_told_the_checkpoint_and_a_handoff_left_last_and_readers_type_them(self):
        """Why: a claim resumes from the stream's latest checkpoint, and is told its last event
        if a handoff; a handoff fences no one (anyone claims), and readers type both."""
        c = Precog(community(self), "key-acme", backoff=0.02)
        a = c.claim("acme/s")
        self.assertIsNone(a.last_checkpoint)
        a.append("e0")
        self.assertEqual(a.checkpoint({"step": 1})["seq"], 1)
        h = a.handoff("agent-b", "yours")
        b = c.claim("acme/s")
        self.assertEqual(b.last_checkpoint, {"seq": 1, "state": {"step": 1}})
        self.assertEqual(b.last_handoff, {"seq": h["seq"], "from": a.epoch, "to": "agent-b", "note": "yours"})
        self.assertEqual([control_event(body) for _, body in b.read()["events"]],
                         [None, {"type": "checkpoint", "state": {"step": 1}},
                          {"type": "handoff", "from": a.epoch, "to": "agent-b", "note": "yours"}])

    def test_only_a_control_event_is_typed_as_one(self):
        """Why: a reader's payload is a stranger's bytes: another type, or a field missing, is no
        control event; a fork's is typed as the fork event it always was."""
        self.assertEqual(control_event(b'{"at":3,"from":"acme/a","type":"fork"}'),
                         {"type": "fork", "from": "acme/a", "at": 3})
        for other in [b'{"type":"checkpoints","state":1}', b'{"type":"handoff","to":"b","note":""}',
                      b'{"type":"handoff","from":true,"to":"b","note":""}', b'{"type":"fork","from":1,"at":1}',
                      b"[1]", b"text", b"\xff"]:
            self.assertIsNone(control_event(other), other)


if __name__ == "__main__":
    unittest.main()
