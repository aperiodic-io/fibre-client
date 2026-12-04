// The codec in the SDK: the WebAssembly encoder against the Rust encoder's own bytes
// (clients/codec/fixture.json, which the Rust test writes and decodes back), and the writer
// that sends what it encodes under keys, against the fake door.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { Encoder, memoryBytes } from '../codec.js';
import { Precog, RateLimited } from '../index.js';
import { fake } from './fake.js';

const fixture = JSON.parse(readFileSync(new URL('../../codec/fixture.json', import.meta.url)));
const events = fixture.events.map((h) => Buffer.from(h, 'hex'));
const hex = (b) => Buffer.from(b).toString('hex');

// Why: the door and every reader decode with the Rust codec. What this SDK sends must be
// byte for byte what the Rust encoder makes of the same session, which decodes back to it.
test('the encoder makes the Rust encoder\'s bytes of a session', () => {
  const enc = new Encoder();
  assert.deepEqual(events.map((e, seq) => hex(enc.encode(seq, e))), fixture.encoded);
  // a park starts a new arena: the next event is a reset, and costs about itself
  enc.park();
  assert.ok(enc.encode(events.length, events[9]).length > events[9].length);
  enc.free();
});

// Why: over the internet answers are lost. A writer must send the same request again, so the
// session is stored once, as the Rust encoder would store it, under one key an event.
test('a writer sends what it encodes under its keys, and a retry stores nothing twice', async () => {
  const s = await fake();
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const w = c.writer('acme/coded', { writer: 'w', epoch: 7n });
  s.faults.push(null, '503-stored', '429', 'reset-stored');
  for (const [i, e] of events.entries()) {
    const at = await w.append(e);
    assert.deepEqual(at, { writer: 'w', epoch: 7n, seq: i, next_seq: i + 1 });
  }
  assert.deepEqual([...s.keys.keys()], events.map((_, i) => `w:7:${i}`));
  assert.deepEqual([...s.keys.values()], fixture.encoded);
  assert.equal(s.streams.get('acme/coded').length, events.length);
  await s.close();
});

// Why: a 409 says the key was used for other bytes, and nothing of this request is stored.
// The writer must go on in a new log, from a reset, and an append that failed must be sent
// before the next one, or the log would have a hole its next events name bytes from.
test('a conflict moves the writer to a new log, and a failed append goes before the next', async () => {
  const s = await fake();
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1, retries: 2 });
  s.keys.set('w:5:0', 'ff');
  const w = c.writer('acme/coded', { writer: 'w', epoch: 5n });
  assert.deepEqual(await w.append(events[0]), { writer: 'w', epoch: 6n, seq: 0, next_seq: 1 });
  assert.equal(s.keys.get('w:6:0'), fixture.encoded[0]);
  s.faults.push('429', '429', '429');
  await assert.rejects(w.append(events[1]), RateLimited);
  assert.deepEqual(w.log, { writer: 'w', epoch: 6n, seq: 1 });
  await w.append(events[2]);
  assert.deepEqual([...s.keys.keys()], ['w:5:0', 'w:6:0', 'w:6:1', 'w:6:2']);
  assert.deepEqual([...s.keys.values()].slice(1), fixture.encoded.slice(0, 3));
  await s.close();
});

// Why: a service opens a writer a session, for days. Each writer's encoder lives in the one
// WebAssembly memory, which only grows (to 4 GiB, then every encode fails): a writer closed,
// or one dropped, must give its encoder's memory back.
test('writers that are closed give their memory back', async () => {
  const s = await fake();
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const big = new Uint8Array(1 << 20).map((_, i) => (i * 2654435761) >>> 24);
  for (let i = 0; i < 64; i++) {
    const w = c.writer(`acme/w${i}`);
    await w.append(big);
    w.close();
  }
  assert.ok(memoryBytes() < 32 << 20, `${memoryBytes()} bytes of WebAssembly memory`);
  await s.close();
});

// Why: the same of an encoding owner (`claim(stream, { encode: true })`): one dropped without
// `close` (a request handler's, gone with its request) must give its encoder's memory back.
test('encoding owners that are dropped give their memory back', async (t) => {
  setFlagsFromString('--expose-gc');
  const gc = runInNewContext('gc');
  const s = await fake();
  t.after(() => s.close());
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const big = new Uint8Array(1 << 20).map((_, i) => (i * 2654435761) >>> 24);
  const before = memoryBytes();
  for (let i = 0; i < 64; i++) {
    const o = await c.claim(`acme/o${i}`, { encode: true });
    await o.append(big);
    if (i % 4 === 3) {
      gc();
      await new Promise((ok) => setTimeout(ok, 10));
    }
  }
  assert.ok(memoryBytes() - before < 24 << 20, `${memoryBytes() - before} bytes more of WebAssembly memory`);
});

// Why: a refusal for good (400, 413) is the event's, not the log's: the writer must drop it,
// and the next event goes as a reset at the same sequence, or every later append would send
// the refused one first and fail with it for ever.
test('an event refused for good is dropped, and the next one goes in its place', async () => {
  const s = await fake();
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const w = c.writer('acme/coded', { writer: 'w', epoch: 1n });
  await w.append(events[0]);
  s.faults.push('413');
  await assert.rejects(w.append(events[1]), (e) => e.status === 413);
  assert.deepEqual(await w.append(events[2]), { writer: 'w', epoch: 1n, seq: 1, next_seq: 2 });
  // (a reset: its arena starts at itself)
  assert.equal(s.keys.get('w:1:1').slice(0, 4), '0100');
  await s.close();
});

// Why: appends of one writer name each other's bytes in order. Two appends at once must go
// one after the other, each at its own sequence, or the second encodes at the first's.
test('appends made at once go one after the other', async () => {
  const s = await fake();
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const w = c.writer('acme/coded', { writer: 'w', epoch: 2n });
  const at = await Promise.all(events.map((e) => w.append(e)));
  assert.deepEqual(at.map((a) => a.seq), events.map((_, i) => i));
  assert.deepEqual([...s.keys.values()], fixture.encoded);
  await s.close();
});

// Why: a writer closed while an append is in flight freed its encoder at once, and the
// append's refusal then parked the freed handle: a native call on memory that is no longer
// the encoder's (precog#206). A park of a freed encoder does nothing, and a writer gives its
// encoder back once what was queued settles; it appends nothing after close.
test('a writer closed during an append frees its encoder after it, and appends no more', async () => {
  const enc = new Encoder();
  enc.free();
  enc.park(); // (nothing to forget, and no native call on a freed handle)
  assert.throws(() => enc.encode(0, events[0]), /freed/);
  const s = await fake();
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const w = c.writer('acme/closing', { writer: 'w', epoch: 3n });
  await w.append(events[0]);
  s.faults.push('413');
  const pending = w.append(events[1]);
  w.close();
  await assert.rejects(pending, (e) => e.status === 413);
  await assert.rejects(w.append(events[2]), /closed/);
  await s.close();
});
