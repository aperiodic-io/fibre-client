// `precog/resumable-stream` against a Community node and the gateway, as real processes.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { test } from 'node:test';
import { Precog } from '../index.js';
import { StreamIdInUse, createResumableStreamContext } from '../resumable-stream.js';
import { community } from './community.js';
import { fake } from './fake.js';

const all = async (stream) => {
  let text = '';
  for await (const chunk of stream) text += chunk;
  return text;
};
const sleep = (ms) => new Promise((ok) => setTimeout(ok, ms));
/** A source the test feeds: the stream, its controller; `cancelled` once its reader gave up. */
const source = () => {
  const s = { cancelled: false };
  s.stream = new ReadableStream({ start: (c) => (s.c = c), cancel: () => (s.cancelled = true) });
  return s;
};
/** Until `s` is cancelled, within 10 s. */
const cancelled = async (s) => {
  for (let i = 0; !s.cancelled; i++) {
    assert.ok(i < 500, 'the source was not cancelled');
    await sleep(20);
  }
};
/** Until the stream `acme/chat/<id>` holds `n` events: its chunks' text. */
const stored = async (precog, id, n) => {
  for (;;) {
    const events = [];
    for (let page = await precog.read(`acme/chat/${id}`); page.events.length; page = await precog.read(`acme/chat/${id}`, { cursor: page.cursor })) {
      events.push(...page.events);
    }
    if (events.length >= n) return events.map((e) => JSON.parse(new TextDecoder().decode(e.body)).chunk ?? '').join('');
    await sleep(20);
  }
};

async function door(t, options) {
  const { url, key, restartGateway } = await community(t);
  const precog = new Precog({ url, key, backoffMs: 20 });
  return { url, key, precog, restartGateway, ctx: createResumableStreamContext({ precog, keyPrefix: 'acme/chat', ...options }) };
}

// Why: the point of keeping the stream in Precog, not in the producer's memory. The process
// that runs the model dies mid-answer; a reader elsewhere still gets every chunk it stored, in
// order, and is not left waiting for a producer that is gone: it ends once nothing new comes
// for `idleMs`. The app starts the answer again under a new id: the old one is refused.
test('a producer killed mid-stream is resumed whole from another process, and a reader of it ends', { timeout: 60_000 }, async (t) => {
  const { url, key, precog, ctx } = await door(t, { idleMs: 1000 });
  const producer = spawn(process.execPath, [new URL('produce.mjs', import.meta.url).pathname, 'killed'], {
    env: { ...process.env, PRECOG_URL: url, PRECOG_KEY: key },
    stdio: 'inherit',
  });
  t.after(() => producer.kill('SIGKILL'));
  // (until c4 is stored, by its text: the stream's first event is the start, which has no chunk,
  // so five events were c0 to c3, and a kill then left no c4)
  while (!(await stored(precog, 'killed', 0)).includes('c4 ')) await sleep(20);
  producer.kill('SIGKILL');
  await new Promise((ok) => producer.once('exit', ok));
  assert.equal(await ctx.hasExistingStream('killed'), true);
  const text = await all(await ctx.resumeExistingStream('killed'));
  // (read once the reader ended: an append in flight at the kill may land after it)
  assert.equal(text, await stored(precog, 'killed', 0));
  assert.match(text, /^c0 c1 c2 c3 c4 /);
  assert.equal(text, Array.from({ length: text.split(' ').length - 1 }, (_, i) => `c${i} `).join(''));
  // a restart: the same id is refused, a new one starts
  await assert.rejects(ctx.createNewResumableStream('killed', () => assert.fail('made')), StreamIdInUse);
  const again = source();
  const fresh = await ctx.createNewResumableStream('killed-2', () => again.stream);
  again.c.enqueue('again');
  again.c.close();
  assert.equal(await all(fresh), 'again');
});

// Why: a chat open on a phone and a laptop follows one answer. Each reader, and the producer's
// own response, gets the whole text once, and each ends at the done event. A reader that
// gives up (a tab closed) stops reading at once and takes nothing from the others.
test('two readers on one stream each get it whole, and one that cancels leaves the rest', { timeout: 30_000 }, async (t) => {
  // (with `waitUntil`, as Next.js's `after`: it is given the producer's work; the other tests
  // pass none, and the producer runs all the same)
  const works = [];
  const { ctx } = await door(t, { waitUntil: (work) => works.push(work) });
  assert.equal(await ctx.hasExistingStream('two'), null);
  assert.equal(await ctx.resumeExistingStream('two'), undefined);
  const s = source();
  const own = await ctx.resumableStream('two', () => s.stream);
  s.c.enqueue('Hello');
  assert.equal(await ctx.hasExistingStream('two'), true);
  const [a, b] = [await ctx.resumeExistingStream('two'), await ctx.resumableStream('two', () => assert.fail('started twice'))];
  const gone = await ctx.resumeExistingStream('two');
  const first = gone.getReader();
  assert.equal((await first.read()).value, 'Hello');
  const t0 = Date.now();
  await first.cancel();
  assert.ok(Date.now() - t0 < 1000, 'a cancel waited on the tail');
  s.c.enqueue(', ');
  s.c.enqueue('world');
  s.c.close();
  assert.deepEqual(await Promise.all([all(own), all(a), all(b)]), Array(3).fill('Hello, world'));
  assert.equal(s.cancelled, false);
  assert.equal(works.length, 1);
  await works[0];
  assert.equal(await ctx.hasExistingStream('two'), 'DONE');
  assert.equal(await ctx.resumableStream('two', () => assert.fail('started again')), null);
});

// Why: a chat's id names many answers; a stream id names one. A second start under an id in
// use would replay the first answer to every reader and stop at its end: it is refused, and
// it does not take the stream from the producer that has it.
test('a stream id in use is refused a new start, live or ended, and its producer goes on', { timeout: 30_000 }, async (t) => {
  const { ctx } = await door(t);
  const s = source();
  const own = await ctx.createNewResumableStream('reused', () => s.stream);
  s.c.enqueue('first');
  await assert.rejects(ctx.createNewResumableStream('reused', () => assert.fail('made')), StreamIdInUse);
  s.c.enqueue(' answer');
  s.c.close();
  assert.equal(await all(own), 'first answer');
  await assert.rejects(ctx.createNewResumableStream('reused', () => assert.fail('made')), StreamIdInUse);
});

// Why: two requests that resume or start one id at once both find no stream. However their
// claims fall, no reader gets one answer cut into another: each gets a prefix of one answer,
// whole, and the stream ends.
test('two resumableStream calls at once on one id give no reader two answers', { timeout: 30_000 }, async (t) => {
  const { ctx } = await door(t);
  const made = [];
  const make = () => {
    const s = source();
    made.push(s);
    for (const w of ['one ', 'two ', 'three']) s.c.enqueue(`${made.length}:${w}`);
    s.c.close();
    return s.stream;
  };
  const got = await Promise.all([ctx.resumableStream('race', make), ctx.resumableStream('race', make)]);
  const texts = await Promise.all(got.filter(Boolean).map(all));
  assert.ok(texts.length >= 1 && made.length >= 1);
  for (const text of texts) {
    const n = text[0];
    assert.ok(`${n}:one ${n}:two ${n}:three`.startsWith(text), text);
  }
  assert.equal(await ctx.hasExistingStream('race'), 'DONE');
});

// Why: the AI SDK resumes from the characters the client already shows (a JavaScript string's
// length). A skip that ends inside a chunk gives the rest of that chunk, one past a chunk's end
// skips into the next, characters past one byte included; a start ignores it, as Vercel's does.
test('a skip in the middle of a chunk, past a chunk and past multi-byte characters', { timeout: 30_000 }, async (t) => {
  const { precog, ctx } = await door(t);
  const s = source();
  const own = await ctx.createNewResumableStream('skip', () => s.stream, 2);
  s.c.enqueue('héllo ');
  s.c.enqueue('🌍 wörld');
  await stored(precog, 'skip', 3);
  const skips = [3, 8, 10];
  const resumed = await Promise.all(skips.map((n) => ctx.resumeExistingStream('skip', n)));
  s.c.enqueue('!');
  s.c.close();
  assert.deepEqual(await Promise.all([own, ...resumed].map(all)), ['héllo 🌍 wörld!', 'lo 🌍 wörld!', ' wörld!', 'örld!']);
});

// Why: Vercel's resumable streams lose abort. A stop from any process ends every reader and
// cancels the producer's source (the model call) at once, not at its next chunk: a model
// thinking or waiting on a tool sends none for a long time.
test('a stop from another context cancels the producer at once and ends its readers', { timeout: 30_000 }, async (t) => {
  const { url, key, precog, ctx } = await door(t);
  const s = source();
  const own = await ctx.createNewResumableStream('stop', () => s.stream);
  s.c.enqueue('partial');
  await stored(precog, 'stop', 2);
  const reader = await ctx.resumeExistingStream('stop');
  const elsewhere = createResumableStreamContext({ precog: new Precog({ url, key }), keyPrefix: 'acme/chat' });
  await elsewhere.stop('stop');
  assert.deepEqual(await Promise.all([all(own), all(reader)]), ['partial', 'partial']);
  await cancelled(s);
  assert.equal(await ctx.hasExistingStream('stop'), 'DONE');
});

// Why: a model call that fails, or one that fails to start, must not leave readers waiting:
// the stream stops, or is never started.
test('a source that fails stops the stream, and one that fails to start starts none', { timeout: 30_000 }, async (t) => {
  const { ctx } = await door(t);
  const s = source();
  const own = await ctx.createNewResumableStream('failed', () => s.stream);
  s.c.enqueue('so far');
  s.c.error(new Error('the model call failed'));
  assert.equal(await all(own), 'so far');
  assert.equal(await ctx.hasExistingStream('failed'), 'DONE');
  await assert.rejects(ctx.createNewResumableStream('unmade', () => { throw new Error('no model'); }), /no model/);
  assert.equal(await ctx.hasExistingStream('unmade'), null);
});

// Why: the gateway that holds the producer's claim restarts (a deploy): it holds no owner, and
// the producer's next append is refused for good. The stream stops, through a claim of its
// own, and its readers end, rather than waiting on a producer that can append nothing.
test('a producer whose gateway restarted stops the stream, and its readers end', { timeout: 30_000 }, async (t) => {
  const { precog, ctx, restartGateway } = await door(t);
  const s = source();
  const own = await ctx.createNewResumableStream('reclaim', () => s.stream);
  s.c.enqueue('before');
  await stored(precog, 'reclaim', 2);
  await restartGateway();
  s.c.enqueue(' after');
  assert.equal(await all(own), 'before');
  await cancelled(s);
  assert.equal(await ctx.hasExistingStream('reclaim'), 'DONE');
});

// Why: a node of the stream fails over (a restart, a rolling deploy) as a user presses stop.
// An owner's append is not sent again after a 503 (it may be stored), so the stop event was
// refused, stop() threw and the chat went on (#507, clients.feature's resumed chat, 2 of 7). A
// second stop event is harmless (readers end at the first), so stop claims again and appends
// it again, past a refusal and past a lost answer, and gives up after a few tries.
test('a stop refused while a node fails over is sent again, and stops the stream', { timeout: 30_000 }, async (t) => {
  const s = await fake();
  t.after(() => s.close());
  const precog = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const ctx = createResumableStreamContext({ precog, keyPrefix: 'acme/chat' });
  const stops = () => (s.streams.get('acme/chat/c') ?? []).map(String).filter((e) => e === '{"stop":true}').length;
  // (a fault a request: the claim's, then the stop's)
  s.faults.push(undefined, '503');
  await ctx.stop('c');
  assert.equal(stops(), 1);
  s.faults.push(undefined, '503-stored');
  await ctx.stop('c');
  assert.equal(stops(), 3, 'a lost answer: stopped again, as harmless');
  s.faults.push(...Array(20).fill([undefined, '503']).flat());
  await assert.rejects(ctx.stop('c'), (e) => e.status === 503);
  assert.ok(s.faults.length > 0, 'it gave up before every try was used');
});

// Why: the producer's own append is refused as a node fails over, and it stops the stream so
// that its readers end; that stop, refused as well, was dropped, and the readers waited out
// `idleMs` on a stream no one would end. It is sent again as `stop` sends it.
test('a producer refused as a node fails over stops the stream past a refusal of its stop', { timeout: 30_000 }, async (t) => {
  const s = await fake();
  t.after(() => s.close());
  const precog = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
  const works = [];
  const ctx = createResumableStreamContext({ precog, keyPrefix: 'acme/chat', waitUntil: (w) => works.push(w) });
  // (a fault a request: the claim, the start, the chunk refused; the producer's claim, its
  // stop refused)
  s.faults.push(undefined, undefined, '503', undefined, '503');
  const src = source();
  await ctx.createNewResumableStream('p', () => src.stream);
  src.c.enqueue('lost');
  await works[0];
  const events = (s.streams.get('acme/chat/p') ?? []).map(String);
  assert.equal(events.at(-1), '{"stop":true}', events.join(' '));
});
