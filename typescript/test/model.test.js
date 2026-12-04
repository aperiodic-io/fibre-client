// The model test (AGENTS.md, Formal verification): random appends, reads, tails and dropped
// connections against the fake door and a list of what it stored. Whatever the order: a
// reader and a tail each get every stored event once, in order, and an append is stored once
// unless its answer was lost (then once, and the caller is told it does not know).
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import https from 'node:https';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Precog } from '../index.js';
import { fake } from './fake.js';

// (mulberry32: the run of a seed is the same every time)
function rng(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

for (let seed = 1; seed <= 40; seed++) {
  test(`model: seed ${seed}`, async () => {
    const rand = rng(seed);
    const pick = (n) => Math.floor(rand() * n);
    const s = await fake({ pageSize: 1 + pick(4) });
    const c = new Precog({ url: s.url, key: 'good', backoffMs: 1 });
    const hex = (b) => Buffer.from(b).toString('hex');
    const [stored, read, tailed] = [[], [], []];
    const stop = new AbortController();
    const follow = (async () => {
      for await (const page of c.tail('acme/s', { signal: stop.signal })) tailed.push(...page.events.map((e) => hex(e.body)));
    })();
    let cursor = '';
    const readPage = async () => {
      const page = await c.read('acme/s', { cursor });
      read.push(...page.events.map((e) => hex(e.body)));
      cursor = page.cursor;
      return page.events.length;
    };
    try {
      for (let step = 0; step < 60; step++) {
        const op = pick(10);
        if (op < 5) {
          const body = Uint8Array.from({ length: pick(40) }, () => pick(256));
          const fault = [null, null, '429', '503-stored', 'reset-stored'][pick(5)];
          if (fault) s.faults.push(fault);
          const sent = c.append('acme/s', body);
          await (fault && fault !== '429' ? assert.rejects(sent) : sent);
          stored.push(hex(body));
        } else if (op < 8) await readPage();
        else if (op < 9) s.drop();
        else s.dropMid = true;
      }
      while (await readPage()) {}
      for (let i = 0; tailed.length < stored.length && i < 2000; i++) await new Promise((ok) => setTimeout(ok, 2));
      assert.deepEqual(s.streams.get('acme/s')?.map(hex) ?? [], stored, 'stored once each');
      assert.deepEqual(read, stored, 'read');
      assert.deepEqual(tailed, stored, 'tailed');
    } finally {
      stop.abort();
      await follow;
      await s.close();
    }
  });
}

// Why: a tail is left to follow a session for hours, often by a watcher nobody looks at.
// What trying again cannot change (no such host, a certificate it does not trust, an answer
// that is not the door's) must end it with the error, or it tries for ever and says nothing;
// what can change (a connection refused, as while the gateway restarts) must not end it.
test('model: a tail ends on what trying again cannot change, and outlasts what it can', async (t) => {
  const tail = (url, fetch) => new Precog({ url, key: 'good', backoffMs: 1, fetch }).tail('acme/s', { signal: AbortSignal.timeout(2000) }).next();
  // (no such host as Node's fetch says it, whatever the machine's resolver does with the name)
  const unresolved = async (url) => {
    const cause = Object.assign(new Error(`getaddrinfo ENOTFOUND ${new URL(url).hostname}`), { code: 'ENOTFOUND' });
    throw new TypeError('fetch failed', { cause });
  };
  await assert.rejects(tail('http://no-such-host.invalid', unresolved), (e) => e.cause?.code === 'ENOTFOUND');

  const dir = mkdtempSync(join(tmpdir(), 'precog-tls-'));
  const [key, cert] = [join(dir, 'key.pem'), join(dir, 'cert.pem')];
  execFileSync('openssl', ['req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-subj', '/CN=127.0.0.1', '-days', '1', '-keyout', key, '-out', cert], { stdio: 'ignore' });
  const untrusted = https.createServer({ key: readFileSync(key), cert: readFileSync(cert) }, (_, res) => res.end());
  await new Promise((ok) => untrusted.listen(0, '127.0.0.1', ok));
  t.after(() => untrusted.close());
  await assert.rejects(tail(`https://127.0.0.1:${untrusted.address().port}`), (e) => /CERT/.test(e.cause?.code));

  const s = await fake();
  t.after(() => s.close());
  await new Precog({ url: s.url, key: 'good' }).append('acme/s', 'x');
  s.garble = true;
  await assert.rejects(tail(s.url), SyntaxError);

  const closed = net.createServer();
  await new Promise((ok) => closed.listen(0, '127.0.0.1', ok));
  const { port } = closed.address();
  await new Promise((ok) => closed.close(ok));
  const c = new Precog({ url: `http://127.0.0.1:${port}`, key: 'good', backoffMs: 1 });
  assert.deepEqual(await c.tail('acme/s', { signal: AbortSignal.timeout(200) }).next(), { done: true, value: undefined });
});
