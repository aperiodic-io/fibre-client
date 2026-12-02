// Agent mailboxes over HTTP (crates/models/src/mailbox.rs) against a Community node and the
// gateway, as real processes: the Rust SDK's conventions (clients/rust/src/agent.rs).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Precog, decodeMessage, encodeMessage, inbox, reply, session } from '../index.js';
import { community } from './community.js';

const text = (b) => new TextDecoder().decode(b);

async function door(t) {
  const { url, key } = await community(t);
  return new Precog({ url, key, backoffMs: 20 });
}

/** An agent of `precog` that answers each request in its mailbox with `answer(body)`, `times`
 *  times each (a second: as after a crash before its commit), then commits. */
async function answerAll(precog, id, answer, times = 1) {
  const mailbox = precog.mailbox('acme', id);
  const got = await mailbox.next({ waitMs: 5000 });
  for (const m of got) for (let i = 0; i < times; i++) await precog.send(m.replyTo, reply(m, answer(text(m.body))));
  await mailbox.commit();
  return got;
}

// Why: an agent and a session are found by these names, and a message is these bytes, by
// every SDK: the Rust SDK's (`agent::inbox`, `Message::encode`), byte for byte, whatever the
// id holds (a newline, a quote, a control character, any script).
test('names and a message are the Rust SDK\'s, byte for byte', () => {
  assert.equal(inbox('acme', 'a1'), 'acme/agents/a1/inbox');
  assert.deepEqual(session('acme', 's1'), ['acme/agents/sessions/s1/in', 'acme/agents/sessions/s1/out']);
  const m = { id: 'r-1', replyTo: 'acme/r', body: 'q' };
  assert.equal(text(encodeMessage(m)), '["r-1","acme/r"]\nq');
  // (serde_json's escapes: the short ones, \u00XX in lower case for the other controls, and
  // nothing else: not `/`, not U+2028, not a non-ASCII character)
  const odd = 'a\nb"c\\d\x01\x1f\x7f/é 🌍';
  assert.equal(text(encodeMessage({ id: odd, body: new Uint8Array([0, 10, 255]) })).split('\n')[0], '["a\\nb\\"c\\\\d\\u0001\\u001f\x7f/é 🌍",""]');
  const back = decodeMessage(encodeMessage({ id: odd, replyTo: 'x\ny', body: new Uint8Array([0, 10, 255]) }));
  assert.deepEqual(back, { id: odd, replyTo: 'x\ny', body: new Uint8Array([0, 10, 255]) });
  assert.deepEqual(reply(back, 'a'), { id: odd, replyTo: '', body: 'a' });
  for (const bad of ['no newline', '{"id":1}\n', '["r-1"]\n', '["r-1",2]\n', '[\n']) {
    assert.throws(() => decodeMessage(new TextEncoder().encode(bad)), TypeError, bad);
  }
});

// Why: the promise of request and reply. A request reaches the agent's mailbox, whatever
// was there before it; its reply comes back to the requester by its id, as sent.
test('a request is answered by an agent and its reply taken by its id', { timeout: 30_000 }, async (t) => {
  const precog = await door(t);
  const asker = precog.requester('acme/agents/c1/replies');
  const id = await asker.request(inbox('acme', 'a1'), '{"q":"2+2"}');
  const seen = await answerAll(precog, 'a1', (q) => `${q} = 4`);
  assert.deepEqual(seen.map((m) => [m.id, m.replyTo]), [[id, 'acme/agents/c1/replies']]);
  const r = await asker.reply(id, { timeoutMs: 5000 });
  assert.equal(r.id, id);
  assert.equal(text(r.body), '{"q":"2+2"} = 4');
});

// Why: the broker has no scheduled messages: a requester bounds its own wait, and is told
// there was no reply, not left waiting.
test('a requester that hears no reply in its deadline is told so', { timeout: 30_000 }, async (t) => {
  const precog = await door(t);
  const asker = precog.requester('acme/agents/c2/replies');
  const id = await asker.request(inbox('acme', 'nobody'), 'hello?');
  const t0 = Date.now();
  assert.equal(await asker.reply(id, { timeoutMs: 500 }), null);
  assert.ok(Date.now() - t0 < 5000);
});

// Why: an agent that dies after its reply and before its commit answers the request again;
// and a request given up is answered late. The requester takes each reply once, by its id,
// and never one of these for its next request (the model's `OnlyItsReply`).
test('a duplicate reply and a late one are never taken for the next request', { timeout: 30_000 }, async (t) => {
  const precog = await door(t);
  const asker = precog.requester('acme/agents/c3/replies');
  const first = await asker.request(inbox('acme', 'a3'), 'one');
  assert.equal(await asker.reply(first, { timeoutMs: 300 }), null);
  await answerAll(precog, 'a3', (q) => `${q}!`, 2);
  const second = await asker.request(inbox('acme', 'a3'), 'two');
  await answerAll(precog, 'a3', (q) => `${q}!`, 2);
  const r = await asker.reply(second, { timeoutMs: 5000 });
  assert.equal(text(r.body), 'two!');
});

// Why: a requester's process dies mid-wait, and the reply comes while it is down. Started
// again from the position it saved with the request, it still gets the reply (the model's
// `persist_cursor`).
test('a requester restarted mid-wait gets the reply that came while it was down', { timeout: 30_000 }, async (t) => {
  const precog = await door(t);
  const asker = precog.requester('acme/agents/c4/replies');
  const id = await asker.request(inbox('acme', 'a4'), 'ping');
  const saved = asker.cursor;
  await answerAll(precog, 'a4', () => 'pong');
  const again = precog.requester('acme/agents/c4/replies', { cursor: saved });
  assert.equal(text((await again.reply(id, { timeoutMs: 5000 })).body), 'pong');
});

// Why: an inbox takes any writer's events: one that is not a message is passed over (with a
// warning), never taken for one, and never stops the agent or the requester (found in review).
// A reply stream is an agent stream (`<tenant>/agents/...`, the door's raw streams): one
// elsewhere is refused before anything is sent, as the door would refuse its replies.
test('an event that is not a message is passed over, and a reply stream is an agent stream', { timeout: 30_000 }, async (t) => {
  const precog = await door(t);
  // (frames the door takes, as every event of an agent stream, that are not messages)
  await precog.append(inbox('acme', 'a7'), '["only one"]\nnot a message');
  const asker = precog.requester('acme/agents/c7/replies');
  const id = await asker.request(inbox('acme', 'a7'), 'q');
  await precog.append('acme/agents/c7/replies', '["r",2]\nnot a reply');
  const warned = t.mock.method(console, 'warn', () => {});
  await answerAll(precog, 'a7', () => 'a');
  assert.equal(text((await asker.reply(id, { timeoutMs: 5000 })).body), 'a');
  assert.equal(warned.mock.callCount(), 2);
  assert.throws(() => precog.requester('acme/replies'), TypeError);
});

// Why: an agent restarted reads its mailbox from where it committed: a request it read and
// did not commit comes again, one it committed does not.
test('an agent\'s mailbox goes on from its commit across a restart', { timeout: 30_000 }, async (t) => {
  const precog = await door(t);
  const asker = precog.requester('acme/agents/c5/replies');
  for (const q of ['a', 'b']) await asker.request(inbox('acme', 'a5'), q);
  const first = precog.mailbox('acme', 'a5');
  assert.deepEqual((await first.next({ waitMs: 5000 })).map((m) => text(m.body)), ['a', 'b']);
  // (died before its commit: all of it again)
  const second = precog.mailbox('acme', 'a5');
  assert.deepEqual((await second.next({ waitMs: 5000 })).map((m) => text(m.body)), ['a', 'b']);
  await second.commit();
  await asker.request(inbox('acme', 'a5'), 'c');
  const third = precog.mailbox('acme', 'a5');
  assert.deepEqual((await third.next({ waitMs: 5000 })).map((m) => text(m.body)), ['c']);
  assert.deepEqual(await third.next({ waitMs: 200 }), []);
});
