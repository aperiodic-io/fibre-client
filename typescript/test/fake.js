// The service's HTTP door as the tests need it (crates/gateway/src/http.rs is the real one):
// streams in memory, a position that is an index, and the faults a network has.
import http from 'node:http';

const token = (i) => Buffer.from(String(i)).toString('base64url');
const index = (t) => (t ? Number(Buffer.from(t, 'base64url').toString()) : 0);
/** An epoch as the real door's: nanoseconds since 1970, past the integers a number holds. */
export const EPOCH = 1795419701882271098n;
// (JSON.stringify writes no bigint: the number's digits, as the door's serde_json writes it)
const json = (v) => JSON.stringify(v, (_, x) => (typeof x === 'bigint' ? `@bigint@${x}` : x)).replace(/"@bigint@(\d+)"/g, '$1');

function event(body, seq) {
  const text = body.toString('utf8');
  const e = { writer: 'http-fake', epoch: EPOCH, seq, time_us: 0 };
  return Buffer.from(text).equals(body) ? { ...e, text } : { ...e, base64: body.toString('base64') };
}

/** Starts a door on a free port. `s.streams` is what it stores; `s.faults` are taken one an
 *  append: '429' and '507' refuse it unstored (and '503' an owner's, as a node failing over does), '503-stored' and 'reset-stored' store it and
 *  lose the answer. `s.dropMid`: the next tail message is cut in half and the connection
 *  with it. `s.drop()`: every open tail's connection goes. `s.mute`: a tail opened now hears nothing more.
 *  `s.garble`: a tail's messages are not JSON. Owned streams: `s.owners` (name -> the newest
 *  claim's epoch, whether this door holds its owner, the delete's floor), `s.restart()` (the
 *  door holds no owner), `s.owned` (each owned append's headers, as sent). */
export async function fake({ pageSize = 3 } = {}) {
  const s = { streams: new Map(), keys: new Map(), key: 'good', faults: [], dropMid: false, appends: 0, owners: new Map(), owned: [] };
  let clock = EPOCH - 1000n;
  s.restart = () => s.owners.forEach((o) => (o.held = false));
  const tails = new Map();
  const page = (name, from) => {
    const got = (s.streams.get(name) ?? []).slice(from, from + pageSize);
    return { events: got.map((b, i) => event(b, from + i)), cursor: token(from + got.length) };
  };
  s.drop = () => tails.forEach((_, res) => res.destroy());
  const server = http.createServer((req, res) => {
    const u = new URL(req.url, 'http://door');
    const say = (status, v) => {
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(json(v));
    };
    if (req.headers.authorization !== `Bearer ${s.key}`) return say(401, { code: 'unauthorized', error: "a tenant's token" });
    if (u.pathname === '/v1/usage') return say(200, { requests: 1, appended_events: s.appends, appended_bytes: 0, read_bytes: 0, stored: null, stored_at_ms: 0, asked: u.search });
    if (u.pathname === '/v1/streams') {
      const prefix = u.searchParams.get('prefix') ?? 'acme/';
      const after = u.searchParams.get('after') ?? '';
      const limit = Number(u.searchParams.get('limit') ?? 100);
      const names = [...s.streams.keys()].filter((n) => n.startsWith(prefix) && n > after).sort();
      return say(200, { streams: names.slice(0, limit), more: names.length > limit });
    }
    const m = /^\/v1\/streams\/(.+?)(\/events|\/tail|\/claim)?$/.exec(u.pathname);
    if (!m) return say(404, { code: 'not_found', error: 'no such request' });
    const name = decodeURIComponent(m[1]);
    if (!name.startsWith('acme/')) return say(403, { code: 'forbidden', error: `forbidden: ${name}` });
    // (a fake's time is an event's index; the door's rules: not with a cursor, and a
    // reconnect's Last-Event-ID over it)
    const [cursor, time] = [u.searchParams.get('cursor'), u.searchParams.get('from_time')];
    if (time !== null && cursor) return say(400, { code: 'bad_request', error: 'a cursor or a from_time, not both' });
    const at = req.headers['last-event-id'] ?? (time === null ? undefined : null);
    const from = at === null ? Number(time) : index(cursor || at);
    if (req.method === 'DELETE' && !m[2]) {
      const fault = s.faults.shift();
      if (fault === '429') return say(429, { code: 'rate_limited', error: 'over the rate: try again' });
      s.streams.delete(name);
      s.deletes = (s.deletes ?? 0) + 1;
      if (s.owners.has(name)) s.owners.get(name).floor = EPOCH + 1n;
      if (fault === '503-stored') return say(503, { code: 'unavailable', error: 'no answer in time' });
      return say(200, { deleted_below: EPOCH + 1n });
    }
    if (req.method === 'POST' && m[2] === '/claim') {
      const fault = s.faults.shift();
      if (fault === '429') return say(429, { code: 'rate_limited', error: 'over the append rate: try again' });
      const o = s.owners.get(name) ?? { floor: 0n };
      clock = (clock > o.floor ? clock : o.floor) + 1n;
      s.owners.set(name, { ...o, epoch: clock, held: true });
      return say(200, { epoch: clock, next_seq: (s.streams.get(name) ?? []).length });
    }
    if (req.method === 'POST' && m[2] === '/events' && req.headers['precog-owner-epoch'] !== undefined) {
      const parts = [];
      req.on('data', (c) => parts.push(c));
      req.on('end', () => {
        s.owned.push(req.headers);
        const fault = s.faults.shift();
        if (fault === '429') return say(429, { code: 'rate_limited', error: 'over the append rate: try again' });
        if (fault === '400') return say(400, { code: 'bad_request', error: 'not an encoded event' });
        if (fault === '503') return say(503, { code: 'unavailable', error: 'no node took it in time' });
        const epoch = BigInt(req.headers['precog-owner-epoch']);
        const o = s.owners.get(name);
        const events = s.streams.get(name) ?? [];
        if (o?.floor > epoch) return say(404, { code: 'deleted', error: 'the stream is deleted', deleted_below: o.floor });
        if (o?.epoch > epoch) return say(409, { code: 'fenced', error: `fenced: an owner of epoch ${o.epoch} took the stream over`, epoch: o.epoch });
        if (o?.epoch !== epoch || !o.held) return say(409, { code: 'reclaim', error: 'this gateway holds no owner of the stream at that epoch: claim it again' });
        const expect = req.headers['precog-expect-seq'];
        if (expect !== undefined && Number(expect) !== events.length) {
          return say(409, { code: 'seq_mismatch', error: `the stream's next sequence number is ${events.length}`, next_seq: events.length });
        }
        events.push(Buffer.concat(parts));
        s.streams.set(name, events);
        if (fault === '503-stored') return say(503, { code: 'unavailable', error: 'no answer in time' });
        if (fault === 'reset-stored') return req.socket.destroy();
        say(200, { epoch, seq: events.length - 1, next_seq: events.length });
      });
      return;
    }
    if (req.method === 'POST' && m[2] === '/events') {
      const parts = [];
      req.on('data', (c) => parts.push(c));
      req.on('end', () => {
        const fault = s.faults.shift();
        if (fault === '429') return say(429, { code: 'rate_limited', error: 'over the append rate: try again' });
        if (fault === '507') return say(507, { code: 'quota', error: 'the tenant stores 9 of 5 bytes: delete streams' });
        if (fault === '413') return say(413, { code: 'too_large', error: 'an event over 64 MiB' });
        const events = s.streams.get(name) ?? [];
        s.streams.set(name, events);
        const body = Buffer.concat(parts);
        if (req.headers['content-type'] === 'application/x-precog-extents') {
          // an encoded event under its key (`s.keys`: key -> its bytes, as hex), one sequence
          const key = req.headers['idempotency-key'];
          const [writer, epoch, seq] = key.split(':');
          const at = { writer, epoch: BigInt(epoch), seq: Number(seq), next_seq: Number(seq) + 1 };
          const had = s.keys.get(key);
          if (had !== undefined && had !== body.toString('hex')) return say(409, { code: 'conflict', error: 'the key names other bytes' });
          if (had === undefined) {
            s.keys.set(key, body.toString('hex'));
            events.push(body);
            s.appends++;
          }
          if (fault === 'reset-stored') return req.socket.destroy();
          if (fault === '503-stored') return say(503, { code: 'unavailable', error: 'no answer in time' });
          return say(200, at);
        }
        events.push(body);
        s.appends++;
        tails.forEach((pump) => pump());
        if (fault === 'reset-stored') return req.socket.destroy();
        if (fault === '503-stored') return say(503, { code: 'unavailable', error: 'no answer in time' });
        say(200, { writer: 'http-fake', epoch: EPOCH, seq: events.length - 1 });
      });
      return;
    }
    if (req.method === 'GET' && m[2] === '/events' && req.headers['precog-owner-epoch'] !== undefined) {
      // an owner's read: its claim's log from `from`, refused as its append is
      const epoch = BigInt(req.headers['precog-owner-epoch']);
      const o = s.owners.get(name);
      const events = s.streams.get(name) ?? [];
      if (o?.floor > epoch) return say(404, { code: 'deleted', error: 'the stream is deleted', deleted_below: o.floor });
      if (o?.epoch > epoch) return say(409, { code: 'fenced', error: 'fenced', epoch: o.epoch });
      if (o?.epoch !== epoch || !o.held) return say(409, { code: 'reclaim', error: 'this gateway holds no owner of the stream at that epoch' });
      const at = Number(u.searchParams.get('from') ?? 0);
      const got = events.slice(at, at + pageSize).map((b, i) => {
        const e = event(b, at + i);
        return { seq: e.seq, ...(e.text !== undefined ? { text: e.text } : { base64: e.base64 }) };
      });
      return say(200, { events: got, next_seq: events.length });
    }
    if (req.method === 'GET' && m[2] === '/events') return say(200, page(name, from));
    if (req.method === 'GET' && m[2] === '/tail') {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.write(': nothing new\n\n');
      if (s.mute) return; // (a connection that died without saying so)
      let at = from;
      const pump = () => {
        while (at < (s.streams.get(name) ?? []).length && !res.destroyed) {
          const p = page(name, at);
          at += p.events.length;
          const message = s.garble ? 'id: x\ndata: {"events":\n\n' : `id: ${p.cursor}\ndata: ${json(p)}\n\n`;
          if (s.dropMid) {
            s.dropMid = false;
            res.write(message.slice(0, message.length >> 1), () => res.destroy());
            return;
          }
          res.write(message);
        }
      };
      tails.set(res, pump);
      res.on('close', () => tails.delete(res));
      return pump();
    }
    say(404, { code: 'not_found', error: 'no such request' });
  });
  await new Promise((ok) => server.listen(0, '127.0.0.1', ok));
  s.url = `http://127.0.0.1:${server.address().port}`;
  s.close = () => {
    s.drop();
    server.closeAllConnections();
    return new Promise((ok) => server.close(ok));
  };
  return s;
}
