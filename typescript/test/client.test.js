import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import http from 'node:http';
import { test } from 'node:test';
import { Deleted, Fenced, Forbidden, Precog, PrecogError, QuotaExceeded, RateLimited, Reclaim, SeqMismatch, Unauthorized, controlEvent, sse } from '../index.js';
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
// Why: a gateway that restarts closes every connection a client holds in its pool, and each
// request sent on one fails at once ("other side closed"), however many the client holds (seen
// in CI: six in a row, past the retries, after a restart). A request that is safe to send again
// is sent on another connection without spending a try; one that is not (an append) is not
// sent again, as before.
test('a request on connections the service closed goes on another, past the retries', async (t) => {
  const [s, real] = await door(t);
  const closed = () => Object.assign(new TypeError('fetch failed'), { cause: Object.assign(new Error('other side closed'), { code: 'UND_ERR_SOCKET' }) });
  let left = 8;
  const fetch = (url, init) => (left-- > 0 ? Promise.reject(closed()) : globalThis.fetch(url, init));
  await real.append('acme/s', 'x');
  const c = new Precog({ url: s.url, key: 'good', fetch, backoffMs: 1, retries: 2 });
  assert.equal((await c.read('acme/s')).events.length, 1);
  left = 1;
  await assert.rejects(c.append('acme/s', 'y'), (e) => e instanceof TypeError && e.cause.code === 'UND_ERR_SOCKET');
  // (and not for ever: a service that closes every connection is said so)
  left = 1000;
  await assert.rejects(c.read('acme/s'), (e) => e instanceof TypeError);
  assert.ok(left > 900, `${1000 - left} connections tried`);
});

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

// Why: a client asks for what happened since a time (`from_time`). A read and a tail start
// there, a tail whose connection drops goes on from its last page, not from the time again,
// and a time with a cursor is the caller's error. (The fake's time is an event's index.)
test('a read and a tail start from a time, and a tail resumes from its page', async (t) => {
  const [s, c] = await door(t, { pageSize: 2 });
  for (let i = 0; i < 6; i++) await c.append('acme/s', `e${i}`);
  assert.deepEqual((await c.read('acme/s', { fromTimeUs: 3 })).events.map(text), ['e3', 'e4']);
  const stop = new AbortController();
  const got = [];
  for await (const page of c.tail('acme/s', { fromTimeUs: 3, signal: stop.signal })) {
    got.push(...page.events.map(text));
    if (got.length === 2) s.drop();
    if (got.length === 3) break;
  }
  assert.deepEqual(got, ['e3', 'e4', 'e5']);
  const { cursor } = await c.read('acme/s');
  await assert.rejects(c.read('acme/s', { cursor, fromTimeUs: 3 }), (e) => e instanceof PrecogError && e.status === 400);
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

// Why: an agent restarted, or a second replica of it, claims the session again and must not
// run a tool call the session recorded: the journal reads the log after its claim, a page at
// a time, and returns a recorded step's result without running it. A new step runs once and
// is recorded as `{step, result}` at the end the journal read, with Precog-Expect-Seq.
test('a journal returns a recorded step and runs a new one once, recording it at the end it read', async (t) => {
  const [s, c] = await door(t);
  const ran = [];
  const tool = (name) => async () => (ran.push(name), { did: name });
  // (events that are no journal's, a page of them: passed over)
  for (const x of ['x', 'y', 'z']) await c.append('acme/agent', x);
  const first = await c.journal('acme/agent');
  for (const id of ['a', 'b', 'c', 'd']) assert.deepEqual(await first.step(id, tool(id)), { did: id });
  assert.deepEqual(ran, ['a', 'b', 'c', 'd']);
  assert.deepEqual(JSON.parse(String(s.streams.get('acme/agent')[6])), { step: 'd', result: { did: 'd' } });
  assert.equal(s.owned.at(-1)['precog-expect-seq'], '6');
  // a replica: the four recorded steps come back (over pages of three), none runs again
  const second = await c.journal('acme/agent');
  for (const id of ['a', 'b', 'c', 'd']) assert.deepEqual(await second.step(id, tool(`again ${id}`)), { did: id });
  assert.deepEqual(await second.step('e', tool('e')), { did: 'e' });
  assert.deepEqual(ran, ['a', 'b', 'c', 'd', 'e']);
  assert.equal(s.owned.at(-1)['precog-expect-seq'], '7');
});

// Why: the zombie-agent problem. A replica a newer claim superseded may run a tool call, but
// its result is refused (Fenced) and never recorded; the live replica runs the step itself,
// and every step is recorded once.
test('a zombie replica is fenced at its next step, and each step is recorded once', async (t) => {
  const [s, c] = await door(t);
  const zombie = await c.journal('acme/agent');
  await zombie.step('a', async () => 'zombie a');
  const live = await c.journal('acme/agent');
  assert.equal(await live.step('a', async () => 'live a'), 'zombie a');
  await assert.rejects(zombie.step('b', async () => 'zombie b'), (e) => e instanceof Fenced && e.epoch === live.epoch);
  assert.equal(await live.step('b', async () => 'live b'), 'live b');
  const log = s.streams.get('acme/agent').map((b) => JSON.parse(String(b)));
  assert.deepEqual(log, [{ step: 'a', result: 'zombie a' }, { step: 'b', result: 'live b' }]);
});

// Why: the journal's model (crates/models/src/journal.rs): replicas claim, replay, step and
// append in any interleaving, with the gateway restarted (Reclaim) and answers lost (503 after
// the result was stored), each replica claiming again after either. Along any walk, no step
// is recorded twice (RecordedOnce), and every result a replica was given for a step is the
// one recorded for it: a step runs again only where its result was never recorded.
test('model: replicas racing on a journal record each step once, and return what is recorded', async (t) => {
  for (let walk = 0; walk < 60; walk++) {
    const [s, c] = await door(t);
    let seed = walk + 1;
    const rand = (n) => ((seed = (seed * 48271) % 2147483647) % n);
    const replicas = [null, null, null];
    const given = new Map();
    for (let i = 0; i < 40; i++) {
      const r = rand(3);
      const fault = rand(10);
      if (fault === 0) s.restart();
      else if (fault === 1) s.faults.push('503-stored');
      try {
        replicas[r] ??= await c.journal('acme/m');
        const id = `step-${rand(5)}`;
        const result = await replicas[r].step(id, async () => `${r}:${i}`);
        if (given.has(id)) assert.equal(result, given.get(id), `${id} given twice differently`);
        given.set(id, result);
      } catch (e) {
        if (!(e instanceof PrecogError)) throw e;
        replicas[r] = null; // fenced, reclaim or not known: this replica claims again
      }
      s.faults.length = 0;
    }
    const log = (s.streams.get('acme/m') ?? []).map((b) => JSON.parse(String(b)));
    const steps = log.map((e) => e.step);
    assert.equal(new Set(steps).size, steps.length, `recorded twice: ${steps}`);
    for (const e of log) if (given.has(e.step)) assert.equal(given.get(e.step), e.result);
  }
});

// Why: a step's result stored with its answer cut on the way back (no status: an owner's
// append is not sent again) fails the step, and the claim is still good. The caller steps
// again on the same journal: the tool runs again (its result never came back), and the
// expected end turns its append into SeqMismatch; the journal reads the log, finds the step
// recorded, and returns the stored result. One record (crates/models/src/journal.rs,
// MC_journal_no_expect: without the expected end it is recorded twice).
test('a step stored with its answer lost and stepped again is recorded once, returning what was stored', async (t) => {
  const [s, c] = await door(t);
  const journal = await c.journal('acme/agent');
  let runs = 0;
  const pay = async () => `paid ${++runs}`;
  s.faults.push('reset-stored');
  await assert.rejects(journal.step('pay', pay), (e) => !(e instanceof PrecogError));
  assert.equal(await journal.step('pay', pay), 'paid 1');
  assert.equal(runs, 2);
  assert.deepEqual(s.streams.get('acme/agent').map((b) => JSON.parse(String(b))), [{ step: 'pay', result: 'paid 1' }]);
  assert.equal(s.owned.at(-1)['precog-expect-seq'], '0');
});


// Why: a cassette points an agent's model client at the proxy. Recording names the session;
// a replay counts its calls afresh each time (a test run twice must not go on from the first
// run's count); time travel needs the session the rest is recorded to; OpenAI's SDKs take a
// base URL that ends in /v1.
test('a cassette is the base url and headers that record, replay or time travel', () => {
  const c = new Precog({ url: 'https://door.example/', key: 'good' });
  assert.deepEqual(c.cassette({ record: 'acme/run-1' }), {
    baseURL: 'https://door.example/v1/proxy/anthropic',
    headers: { 'precog-key': 'good', 'precog-session': 'acme/run-1' },
  });
  const a = c.cassette({ replay: 'acme/run-1', upstream: 'openai' });
  const b = c.cassette({ replay: 'acme/run-1', upstream: 'openai' });
  assert.equal(a.baseURL, 'https://door.example/v1/proxy/openai/v1');
  assert.equal(a.headers['precog-replay'], 'acme/run-1');
  assert.match(a.headers['precog-session'], /^acme\/run-1\.replay-[0-9a-f]{8,}$/);
  assert.notEqual(a.headers['precog-session'], b.headers['precog-session']);
  assert.deepEqual(c.cassette({ replay: 'acme/run-1', until: 3, record: 'acme/fork' }).headers, {
    'precog-key': 'good', 'precog-replay': 'acme/run-1', 'precog-session': 'acme/fork', 'precog-replay-until': '3',
  });
  assert.throws(() => c.cassette({ replay: 'acme/run-1', until: 3 }), TypeError);
  assert.throws(() => c.cassette({}), TypeError);
  // (an upstream is one path segment, a name the gateway's config holds: one that is not
  // would reach another path of the door than the proxy's)
  for (const upstream of ['..', '.', 'a/b', '../streams/acme', 'a?x=1', 'a#b', '', 'a b']) {
    assert.throws(() => c.cassette({ record: 'acme/r', upstream }), TypeError, upstream);
  }
});

// Why: a proxy in front of the door may end its lines with CRLF (or CR), and the spec lets a
// server write `data:x` without the space and a message's data over several lines. Each must
// be taken as the spec says, or a tail behind such a proxy yields nothing, ever, and holds
// everything it is sent.
test('server-sent messages are parsed as the spec says: CRLF, CR, no space, data on lines', () => {
  const lf = ': c\n\nid: a\ndata: {"x":1}\n\nevent: error\ndata:{"error":"e"}\n\ndata: l1\ndata:l2\n\ndata\n\nid: b\ndata: half';
  const want = [{ id: 'a', data: '{"x":1}' }, { event: 'error', data: '{"error":"e"}' }, { data: 'l1\nl2' }, { data: '' }];
  for (const eol of ['\n', '\r\n', '\r']) {
    const stream = lf.replaceAll('\n', eol);
    for (let cut = 0; cut <= stream.length; cut++) {
      const feed = sse();
      assert.deepEqual([...feed(stream.slice(0, cut)), ...feed(stream.slice(cut))], want, `${JSON.stringify(eol)} cut at ${cut}`);
    }
    const feed = sse();
    assert.deepEqual([...stream].flatMap((c) => feed(c)), want, `${JSON.stringify(eol)} a character at a time`);
  }
});

// Why: what a parser holds of a message not yet ended is the server's to grow: a message past
// any page the door sends is refused, not held until memory runs out.
test('a server-sent message past the bound is refused, not held', () => {
  const mib = 'x'.repeat(1 << 20);
  for (const line of [mib, `data: ${mib}\n`]) {
    const feed = sse();
    assert.throws(() => { for (let i = 0; i < 80; i++) feed(line); }, RangeError);
  }
});

// Why: the same, end to end: a tail behind a proxy that writes CRLF yields its pages.
test('a tail through a proxy that ends lines with CRLF yields its pages', async (t) => {
  const page = JSON.stringify({ events: [{ writer: 'w', epoch: 1, seq: 0, time_us: 0, text: 'e0' }], cursor: 'c1' });
  const server = http.createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(`: nothing new\r\n\r\nid: c1\r\ndata: ${page}\r\n\r\n`);
  });
  await new Promise((ok) => server.listen(0, '127.0.0.1', ok));
  t.after(() => { server.closeAllConnections(); server.close(); });
  const c = new Precog({ url: `http://127.0.0.1:${server.address().port}`, key: 'good', idleMs: 2000 });
  for await (const p of c.tail('acme/s', { signal: AbortSignal.timeout(2000) })) {
    assert.deepEqual(p.events.map(text), ['e0']);
    return;
  }
  assert.fail('no page');
});

// Why: a checkpoint's state is the caller's JSON: a field of it named like one of the door's
// u64s (`epoch`, `deleted_below`, `from`) is the caller's number, not a bigint, wherever it
// is; only the door's own fields are. A string that looks like the parser's marker stays one.
test("only the door's own u64 fields are bigints, never a caller's", () => {
  const state = { epoch: 1, from: 2, deleted_below: 3, nested: { epoch: 4, events: [{ epoch: 5 }] }, s: '\u00006' };
  assert.deepEqual(controlEvent(JSON.stringify({ type: 'checkpoint', state })), { type: 'checkpoint', state });
  assert.deepEqual(controlEvent(JSON.stringify({ type: 'checkpoint', state: [{ from: 7 }] })).state, [{ from: 7 }]);
  assert.equal(controlEvent('{"type":"handoff","from":1733000000000000001,"to":"b","note":"n"}').from, 1733000000000000001n);
});

// Why: a browser's page or an edge runtime has no node:fs. The SDK must load there, and a
// client that encodes nothing must work; only an encoder needs the codec, and says why not.
test('the SDK loads where there is no node:fs, and only an encoder needs it', () => {
  const hooks = "export async function resolve(s, c, next) { if (/^(node:)?fs$/.test(s)) throw new Error('no fs here'); return next(s, c); }";
  const register = `import { register } from 'node:module'; register(${JSON.stringify(`data:text/javascript,${encodeURIComponent(hooks)}`)});`;
  // (no node:fs to import, and no `process.getBuiltinModule` to ask for it)
  const run = (code) =>
    spawnSync(process.execPath, ['--import', `data:text/javascript,${encodeURIComponent(register)}`, '--input-type=module', '-e', `delete process.getBuiltinModule; ${code}`], {
      cwd: new URL('..', import.meta.url), encoding: 'utf8',
    });
  const loaded = run("const { Precog } = await import('./index.js'); new Precog({ url: 'http://x', key: 'k' }).cassette({ record: 'a' }); console.log('loaded')");
  assert.equal(loaded.stdout.trim(), 'loaded', loaded.stderr);
  const encoder = run("const { Encoder } = await import('./codec.js'); try { new Encoder(); } catch (e) { console.log(e.name, e.message) }");
  assert.match(encoder.stdout, /^Error .*codec/, encoder.stderr);
});
