// Forks of owned streams (docs/OWNED-AND-FORKS.md F2-0) against a Community node and the
// gateway, as real processes: the Rust SDK's `Client::fork`.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ForkRefused, Forbidden, Precog } from '../index.js';
import { community } from './community.js';

const text = (b) => new TextDecoder().decode(b);

// Why: a fork reads as the stream's first `at` events, times and bytes alike, then its fork
// event naming the stream and `at`, then the fork's own events. A fork cut short (its stream
// holds a prefix of the copy and no fork event) goes on from where it got to when asked again;
// asked again once it finished, it finds the stream whole and takes nothing over. A fork at
// another point, past the end, of a plain stream or to one, is refused, each with its code.
test('a fork reads as the first events, its fork event and its own, and a fork cut short goes on', async (t) => {
  const { url, key } = await community(t);
  const c = new Precog({ url, key, backoffMs: 20 });
  const a = await c.claim('acme/a');
  for (let i = 0; i < 5; i++) await a.append(`e${i}`, { timeUs: 100 + i });
  // cut short: B holds A's first two events and no fork event
  const cut = await c.claim('acme/b');
  for (let i = 0; i < 2; i++) await cut.append(`e${i}`, { timeUs: 100 + i });
  const b = await c.fork({ from: 'acme/a', at: 3, to: 'acme/b' });
  assert.equal(b.nextSeq, 4);
  assert.ok(b.epoch > cut.epoch);
  await b.append('mine');
  assert.equal(await c.fork({ from: 'acme/a', at: 3, to: 'acme/b' }), null);
  const page = await b.read();
  assert.deepEqual(page.events.map((e) => text(e.body)), ['e0', 'e1', 'e2', '{"at":3,"from":"acme/a","type":"fork"}', 'mine']);
  await c.append('acme/plain', 'x');
  const refused = (code, len) => (e) => e instanceof ForkRefused && e.status === 409 && e.code === code && e.len === len;
  await assert.rejects(c.fork({ from: 'acme/a', at: 2, to: 'acme/b' }), refused('conflict'));
  await assert.rejects(c.fork({ from: 'acme/a', at: 9, to: 'acme/c' }), refused('beyond_end', 5));
  await assert.rejects(c.fork({ from: 'acme/plain', at: 1, to: 'acme/d' }), refused('not_owned'));
  await assert.rejects(c.fork({ from: 'acme/a', at: 1, to: 'acme/plain' }), refused('exists'));
});

// Why: a tenant forks only within its own prefix: neither to another tenant's stream nor from
// one, and nothing is written there.
test('a fork to or from another tenant is refused', async (t) => {
  const { url, key } = await community(t);
  const acme = new Precog({ url, key, backoffMs: 20 });
  const bolt = new Precog({ url, key: 'key-bolt', backoffMs: 20 });
  await (await acme.claim('acme/a')).append('e0');
  await assert.rejects(acme.fork({ from: 'acme/a', at: 1, to: 'bolt/b' }), (e) => e instanceof Forbidden && e.status === 403);
  await assert.rejects(bolt.fork({ from: 'acme/a', at: 1, to: 'bolt/b' }), (e) => e instanceof Forbidden && e.status === 403);
  assert.deepEqual((await bolt.list()).streams, []);
});
