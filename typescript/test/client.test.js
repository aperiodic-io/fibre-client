import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Deleted, Fenced, Forbidden, Precog, PrecogError, QuotaExceeded, RateLimited, Reclaim, SeqMismatch, Unauthorized, sse } from '../index.js';
import { Encoder } from '../codec.js';
import { EPOCH, fake } from './fake.js';

const text = (e) => new TextDecoder().decode(e.body);

async function door(t, opts) {
  const s = await fake(opts);
  t.after(() => s.close());
  return [s, new Precog({ url: s.url, key: 'good', backoffMs: 1 })];
}

// Why: a session is appended, then read by someone who was not there. Every event must come
// back whole, in order, whatever its bytes, with a position that reads on from where it stopped.
test('a session appended is read back whole, page after page', async (t) => {
  const [, c] = await door(t);
  const sent = ['{"call":0}', 'ünï/cödé', new Uint8Array([0, 255, 254, 10]), ''];
  for (const [i, body] of sent.entries()) {
    assert.deepEqual(await c.append('acme/s 1', body), { writer: 'http-fake', epoch: EPOCH, seq: i });
  }
  const got = [];
  for (let cursor = ''; ; ) {
    const page = await c.read('acme/s 1', { cursor });
    if (page.events.length === 0) break;
    got.push(...page.events);
    cursor = page.cursor;
  }
  assert.deepEqual(got.map((e) => e.seq), [0, 1, 2, 3]);
  assert.equal(text(got[0]), sent[0]);
  assert.equal(text(got[1]), sent[1]);
  assert.deepEqual(got[2].body, sent[2]);
  assert.equal(got[3].body.length, 0);
});

// Why: an epoch is nanoseconds since 1970, past 2^53: as a number it is rounded, and names
// another writer log than the one the event is in. It comes back exact, as a bigint, from
// every answer that holds one.
test('an epoch comes back exact from an append, a read, a tail and a delete', async (t) => {
  const [, c] = await door(t);
  assert.equal((await c.append('acme/s', 'x')).epoch, EPOCH);
  assert.equal((await c.read('acme/s')).events[0].epoch, EPOCH);
  for await (const page of c.tail('acme/s')) {
    assert.equal(page.events[0].epoch, EPOCH);
    break;
  }
  assert.equal((await c.delete('acme/s')).deleted_below, EPOCH + 1n);
});

// Why: each refusal asks something different of its caller (a new key, another stream, wait,
// delete), so each must arrive as its own type, with what the service said.
test('each refusal is its own error', async (t) => {
  const [s, c] = await door(t);
  await assert.rejects(c.read('other/s'), (e) => e instanceof Forbidden && e.status === 403 && e.code === 'forbidden' && /other\/s/.test(e.message));
  s.faults.push('507');
  await assert.rejects(c.append('acme/s', 'x'), (e) => e instanceof QuotaExceeded && e.status === 507 && e.code === 'quota');
  s.key = 'another';
  await assert.rejects(c.append('acme/s', 'x'), (e) => e instanceof Unauthorized && e.status === 401 && e.code === 'unauthorized');
  await assert.rejects(c.list(), Unauthorized);
  await assert.rejects(c.tail('acme/s').next(), (e) => e instanceof Unauthorized && e.code === 'unauthorized');
  assert.ok(new Unauthorized(401, '') instanceof PrecogError);
  // (a door from before the code: none)
  assert.equal(new PrecogError(500, 'x').code, undefined);
});

// Why: an append has no identity at this door, so one sent twice is stored twice. The door
// refuses over the rate before it reads the event: that, and nothing else, is sent again.
test('an append is sent again after 429 and never after an answer that was lost', async (t) => {
  const [s, c] = await door(t);
  s.faults.push('429', '429');
  await c.append('acme/s', 'once');
  assert.equal(s.streams.get('acme/s').length, 1);
  s.faults.push('503-stored');
  await assert.rejects(c.append('acme/s', 'unknown'), (e) => e instanceof PrecogError && e.status === 503);
  s.faults.push('reset-stored');
  await assert.rejects(c.append('acme/s', 'lost'));
  assert.equal(s.streams.get('acme/s').length, 3);
  s.faults.push(...Array(9).fill('429'));
  const patient = new Precog({ url: s.url, key: 'good', backoffMs: 1, retries: 2 });
  await assert.rejects(patient.append('acme/s', 'never'), RateLimited);
  assert.equal(s.streams.get('acme/s').length, 3);
});

// Why: a tail is how an agent's watcher follows a session for hours. A connection that drops,
// even in the middle of a message, must cost it no event and give it none twice.
test('a tail resumes from its last position after its connection drops', async (t) => {
  const [s, c] = await door(t, { pageSize: 2 });
  for (let i = 0; i < 5; i++) await c.append('acme/s', `e${i}`);
  const stop = new AbortController();
  const got = [];
  const follow = (async () => {
    for await (const page of c.tail('acme/s', { signal: stop.signal })) got.push(...page.events.map(text));
  })();
  const until = async (n) => {
    while (got.length < n) await new Promise((ok) => setTimeout(ok, 2));
  };
  await until(5);
  s.drop();
  await c.append('acme/s', 'e5');
  await until(6);
  s.dropMid = true;
  await c.append('acme/s', 'e6');
  await c.append('acme/s', 'e7');
  await until(8);
  stop.abort();
  await follow;
  assert.deepEqual(got, ['e0', 'e1', 'e2', 'e3', 'e4', 'e5', 'e6', 'e7']);
});

// Why: a connection can die without a word (a NAT that forgot it). The door says "nothing
// new" every 15 seconds so that silence means dead: the tail must connect again by itself.
test('a tail that hears nothing connects again', async (t) => {
  const [s] = await door(t);
  const c = new Precog({ url: s.url, key: 'good', backoffMs: 1, idleMs: 30 });
  s.mute = true;
  setTimeout(() => (s.mute = false), 60);
  await c.append('acme/s', 'e0');
  for await (const page of c.tail('acme/s')) {
    assert.deepEqual(page.events.map(text), ['e0']);
    break;
  }
});

test('a tail starts from the position it is given', async (t) => {
  const [, c] = await door(t, { pageSize: 2 });
  for (let i = 0; i < 4; i++) await c.append('acme/s', `e${i}`);
  const { cursor } = await c.read('acme/s');
  for await (const page of c.tail('acme/s', { cursor })) {
    assert.deepEqual(page.events.map(text), ['e2', 'e3']);
    break;
  }
});

test('streams are listed and deleted, and usage is asked for a period', async (t) => {
  const [s, c] = await door(t);
  for (const name of ['acme/a', 'acme/b', 'acme/c']) await c.append(name, 'x');
  assert.deepEqual(await c.list({ limit: 2 }), { streams: ['acme/a', 'acme/b'], more: true });
  assert.deepEqual(await c.list({ prefix: 'acme/', after: 'acme/b' }), { streams: ['acme/c'], more: false });
  assert.deepEqual(await c.delete('acme/a'), { deleted_below: EPOCH + 1n });
  assert.ok(!s.streams.has('acme/a'));
  const u = await c.usage({ fromMs: 5, toMs: 9 });
  assert.equal(u.appended_events, 3);
  assert.equal(u.asked, '?from_ms=5&to_ms=9');
});

// Why: the network cuts an event stream anywhere. However it is cut, the messages are the
// ones sent, and half a message is not one.
test('server-sent messages come out the same however the bytes are cut', () => {
  const stream = ': nothing new\n\nid: a\ndata: {"x":1}\n\nevent: error\ndata: {"error":"e"}\n\nid: b\ndata: half';
  const want = [{ id: 'a', data: '{"x":1}' }, { event: 'error', data: '{"error":"e"}' }];
  for (let cut = 0; cut <= stream.length; cut++) {
    const feed = sse();
    assert.deepEqual([...feed(stream.slice(0, cut)), ...feed(stream.slice(cut))], want, `cut at ${cut}`);
  }
});

// Why: a key read from a file ends in a newline, and the platform's error for a header it
// will not send quotes the header: the key would be in every stack trace. A key is trimmed,
// and one that still holds whitespace is refused without being repeated.
test('a key with a newline is trimmed, and one with whitespace inside is refused unnamed', async (t) => {
  const s = await fake();
  t.after(() => s.close());
  const c = new Precog({ url: s.url, key: 'good\n', backoffMs: 1 });
  await c.append('acme/s', 'x');
  assert.throws(
    () => new Precog({ url: s.url, key: 'pk_SE\nCRET' }),
    (e) => e instanceof TypeError && !/SE|CRET/.test(e.message),
  );
});

// Why: a URL's `.` and `..` segments are resolved before the request leaves, so a name with
// one would reach another stream than the one named (and another than the other clients
// reach by the same name). Such a name is refused here.
test('a stream name with a dot segment is refused before any request', async (t) => {
  const [s, c] = await door(t);
  for (const name of ['acme/users/../admin', 'acme/./x', '..', 'acme/..']) {
    assert.throws(() => c.append(name, 'x'), TypeError, name);
    const read = await c.read(name).catch((e) => e);
    assert.ok(read instanceof TypeError, name);
    // a tail's too, the one a read gives: not taken for a connection that failed, and
    // tried again for ever (the codebase audit of 2026-11-27, finding 8)
    const tail = c.tail(name, { signal: AbortSignal.timeout(500) }).next();
    await assert.rejects(tail, (e) => e instanceof TypeError && e.message === read.message, name);
  }
  assert.equal(s.streams.size, 0);
  await c.append('acme/a..b/.c', 'x'); // dots inside a segment are a name like any other
});

// Why: a request the service never answers must end, or the caller waits for ever.
test('a request that is not answered in time fails', async () => {
  // (a socket would keep the process alive while the request hangs: here a timer does)
  const fetch = (_, { signal }) =>
    new Promise((_, no) => {
      const open = setTimeout(() => {}, 10_000);
      signal.addEventListener('abort', () => (clearTimeout(open), no(signal.reason)));
    });
  const c = new Precog({ url: 'http://door.invalid', key: 'k', fetch, retries: 0, timeoutMs: 20 });
  await assert.rejects(c.append('acme/s', 'x'), (e) => e.name === 'TimeoutError');
});

// Why: an answer of 200 whose body was cut is no answer: an append must not resolve with
// nothing, as if it knew where the event is.
test('a 200 whose body does not parse is an error, not an empty answer', async () => {
  const fetch = async () => new Response('{"seq":', { status: 200 });
  const c = new Precog({ url: 'http://door.invalid', key: 'k', fetch, retries: 0 });
  await assert.rejects(c.append('acme/s', 'x'), SyntaxError);
});

// Why: a delete is a record above every writer, so one sent twice also deletes what was
// appended between the two. Like an append, it is sent again only when the door refused it
// unread (429).
test('a delete is not sent again after an answer that was lost', async (t) => {
  const [s, c] = await door(t);
  await c.append('acme/s', 'x');
  s.faults.push('503-stored');
  await assert.rejects(c.delete('acme/s'), (e) => e.status === 503);
  assert.equal(s.deletes, 1);
  s.faults.push('429');
  await c.delete('acme/s');
  assert.equal(s.deletes, 2);
});

// Why: an owner's events take the stream's next sequence numbers under its claim's epoch,
// which the door knows it by. The epoch is nanoseconds, past 2^53: sent rounded, it names
// no claim and every append is refused. Each append says the claim's epoch to the digit, the
// time it was given, and an expected sequence number only when asked to.
test("a claim's appends take the next sequence numbers under its exact epoch", async (t) => {
  const [s, c] = await door(t);
  await c.append('acme/o', 'before');
  const o = await c.claim('acme/o');
  assert.equal(typeof o.epoch, 'bigint');
  assert.ok(o.epoch > 2n ** 53n);
  assert.equal(o.nextSeq, 1);
  for (const seq of [1, 2]) assert.deepEqual(await o.append(`e${seq}`, { timeUs: 7 }), { epoch: o.epoch, seq, next_seq: seq + 1 });
  assert.equal(o.nextSeq, 3);
  assert.equal((await o.append('e3', { expectSeq: 3 })).seq, 3);
  assert.equal(s.owned[0]['precog-owner-epoch'], String(o.epoch));
  assert.equal(s.owned[0]['precog-time-us'], '7');
  assert.equal(s.owned[0]['precog-expect-seq'], undefined);
  assert.equal(s.owned[2]['precog-expect-seq'], '3');
  assert.deepEqual(s.streams.get('acme/o').map(String), ['before', 'e1', 'e2', 'e3']);
  // a client that kept its claim's epoch (another process) appends under it
  const again = c.owner('acme/o', o.epoch);
  assert.equal(again.nextSeq, undefined);
  assert.equal((await again.append('e4')).seq, 4);
  assert.equal(again.nextSeq, 5);
});

// Why: each refusal of an owner asks something different of its caller: a newer claim took
// the stream (stop, or claim again knowing it fences that one), the door holds no owner of
// the epoch (claim again), the stream is not where the caller thought (read, then decide),
// the stream is gone. Each is its own error with what the caller needs, epochs exact, and
// the SDK never claims again by itself: that would fence another writer.
test('each refusal of an owner is its own error, and none claims again by itself', async (t) => {
  const [s, c] = await door(t);
  const first = await c.claim('acme/o');
  await first.append('a');
  await assert.rejects(first.append('b', { expectSeq: 0 }), (e) => e instanceof SeqMismatch && e.status === 409 && e.code === 'seq_mismatch' && e.nextSeq === 1);
  const second = await c.claim('acme/o');
  await assert.rejects(first.append('late'), (e) => e instanceof Fenced && e.code === 'fenced' && e.epoch === second.epoch);
  s.restart();
  await assert.rejects(second.append('after a restart'), (e) => e instanceof Reclaim && e.status === 409 && e.code === 'reclaim');
  assert.equal(s.owners.get('acme/o').epoch, second.epoch, 'no claim was made');
  const third = await c.claim('acme/o');
  assert.equal(third.nextSeq, 1);
  await c.delete('acme/o');
  await assert.rejects(third.append('gone'), (e) => e instanceof Deleted && e.status === 404 && e.deletedBelow === EPOCH + 1n);
  for (const E of [Fenced, Reclaim, SeqMismatch, Deleted]) assert.ok(new E(409, 'x') instanceof PrecogError);
});

// Why: an owner's append whose answer was lost may be stored; sent again, it would be a
// second event (or, at the door, a request behind an unknown outcome: reclaim). Only a
// refusal before the door read it (429) is sent again.
test("an owner's append is sent again only after 429", async (t) => {
  const [s, c] = await door(t);
  const o = await c.claim('acme/o');
  s.faults.push('429');
  assert.equal((await o.append('a')).seq, 0);
  s.faults.push('503-stored');
  await assert.rejects(o.append('b'), (e) => e.status === 503);
  assert.deepEqual(s.streams.get('acme/o').map(String), ['a', 'b']);
});

// Why: an encoding owner sends what each event adds to its claim's log, whose arena the door
// checks starts in that log: its first event is a reset at the claim's next sequence number.
// An event the door refused is not in the stream, so the next event names none of its bytes.
test("an encoding owner sends each event encoded for its claim's log", async (t) => {
  const [s, c] = await door(t);
  await c.append('acme/o', 'before');
  const o = await c.claim('acme/o', { encode: true });
  const want = new Encoder();
  const [a, b] = ['{"call":1,"text":"hello"}', '{"call":1,"text":"hello"},{"call":2}'];
  await o.append(a);
  await o.append(b);
  const sent = s.streams.get('acme/o').slice(1).map((x) => new Uint8Array(x));
  assert.deepEqual(sent, [want.encode(1, new TextEncoder().encode(a)), want.encode(2, new TextEncoder().encode(b))]);
  assert.equal(s.owned[0]['content-type'], 'application/x-precog-extents');
  s.faults.push('400');
  await assert.rejects(o.append('refused'), (e) => e.status === 400);
  await o.append(b);
  assert.deepEqual(new Uint8Array(s.streams.get('acme/o')[3]), new Encoder().encode(3, new TextEncoder().encode(b)));
});

