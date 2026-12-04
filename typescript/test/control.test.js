// An owned stream's control events (docs/OWNED-AND-FORKS.md F1-4) against a Community node and
// the gateway, as real processes.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Precog, controlEvent } from '../index.js';
import { community } from './community.js';

// Why: a claim resumes from the stream's latest checkpoint, and is told its last event if a
// handoff; a handoff fences no one (anyone claims), and readers type both as control events.
test('a claim is told the checkpoint and a handoff left last, and readers type them', async (t) => {
  const { url, key } = await community(t);
  const c = new Precog({ url, key, backoffMs: 20 });
  const a = await c.claim('acme/s');
  assert.equal(a.lastCheckpoint, null);
  await a.append('e0');
  const ck = await a.checkpoint({ step: 1 });
  assert.equal(ck.seq, 1);
  const h = await a.handoff('agent-b', 'yours');
  const b = await c.claim('acme/s');
  assert.deepEqual(b.lastCheckpoint, { seq: 1, state: { step: 1 } });
  assert.deepEqual(b.lastHandoff, { seq: h.seq, from: a.epoch, to: 'agent-b', note: 'yours' });
  const typed = (await b.read()).events.map((e) => controlEvent(e.body));
  assert.deepEqual(typed, [null, { type: 'checkpoint', state: { step: 1 } }, { type: 'handoff', from: a.epoch, to: 'agent-b', note: 'yours' }]);
});

// Why: a checkpoint's state is the caller's JSON, and a claim gives it back as it was: a field
// named like one of the door's u64s (`epoch`, `from`, `deleted_below`) is the caller's number,
// not a bigint; the claim's own epoch is one.
test("a claim gives a checkpoint's state back as it was, whatever its fields are named", async (t) => {
  const { url, key } = await community(t);
  const c = new Precog({ url, key, backoffMs: 20 });
  const a = await c.claim('acme/s');
  const state = { epoch: 1, from: 2, deleted_below: 3, nested: { epoch: 4 } };
  await a.checkpoint(state);
  const b = await c.claim('acme/s');
  assert.equal(typeof b.epoch, 'bigint');
  assert.deepEqual(b.lastCheckpoint.state, state);
});

// Why: a control event's payload is a stranger's bytes to a reader: one of another type, or
// missing a field, is no control event; a fork's is typed as the fork event it always was.
test('only a control event is typed as one', () => {
  assert.deepEqual(controlEvent('{"at":3,"from":"acme/a","type":"fork"}'), { type: 'fork', from: 'acme/a', at: 3 });
  assert.deepEqual(controlEvent('{"type":"handoff","from":1733000000000000001,"to":"b","note":""}').from, 1733000000000000001n);
  for (const other of ['{"type":"checkpoints","state":1}', '{"type":"handoff","to":"b","note":""}', '{"type":"fork","from":1,"at":1}', '[1]', 'text', new Uint8Array([0xff])]) {
    assert.equal(controlEvent(other), null, String(other));
  }
});
