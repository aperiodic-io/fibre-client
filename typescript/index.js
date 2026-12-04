// Client of a Precog service's HTTP door (docs/ARCHITECTURE.md, "The HTTP door"). Only the
// platform: `fetch`, a `ReadableStream` for the tail, and WebAssembly for the codec
// (`codec.js`). Node 20.16+, Deno 2.1+, Bun 1.2.6+. (Not a
// browser's page: the door sends no CORS headers, and a tenant's key there is anyone's.)

/** The service refused a request, or answered with an error: its status, what it said, and
 *  its machine-readable `code` (e.g. "forbidden", "conflict"; undefined from a door that
 *  sends none). */
export class PrecogError extends Error {
  constructor(status, message, code) {
    super(message);
    this.name = new.target.name;
    this.status = status;
    this.code = code;
  }
}
/** 401: the key is not one the service takes (unknown or revoked). */
export class Unauthorized extends PrecogError {}
/** 403: the stream is outside the key's prefix, or the key may not do this. */
export class Forbidden extends PrecogError {}
/** 429: over the tenant's append rate, still after the retries. */
export class RateLimited extends PrecogError {}
/** 507: the tenant is at its quota of stored bytes: delete streams. */
export class QuotaExceeded extends PrecogError {}
/** 409 `fenced`: a newer claim (`epoch`, a bigint) took the stream over; this owner's
 *  appends are refused for good. */
export class Fenced extends PrecogError {}
/** 409 `reclaim`: the gateway holds no owner of this claim's epoch (it restarted, or this is
 *  another gateway): nothing was stored. Claim again to go on, knowing that a claim fences
 *  whoever claimed since. */
export class Reclaim extends PrecogError {}
/** 409 `seq_mismatch`: the stream's next sequence number (`nextSeq`) is not the one the
 *  append expected: nothing was stored. */
export class SeqMismatch extends PrecogError {}
/** 404 `deleted`: the stream was deleted below `deletedBelow` (a bigint, an epoch). */
export class Deleted extends PrecogError {}
/** 409 refusing a fork (`code`): `not_owned` (the stream forked is not owned), `beyond_end`
 *  (past its end: it has `len` events), `conflict` (the stream forked to is a fork of it at
 *  another point), `exists` (the stream forked to is no fork of it). Nothing was taken over. */
export class ForkRefused extends PrecogError {}
const FORK_REFUSED = ['not_owned', 'beyond_end', 'conflict', 'exists'];

import { Encoder } from './codec.js';

/** A writer or an encoding owner dropped without `close` gives its encoder back when it is
 *  collected. */
const dropped = new FinalizationRegistry((encoder) => encoder.free());

const TYPED = { 401: Unauthorized, 403: Forbidden, 429: RateLimited, 507: QuotaExceeded };
// (a status with several codes: the code says which)
const CODED = { fenced: Fenced, reclaim: Reclaim, seq_mismatch: SeqMismatch, deleted: Deleted };

/** The error a refusal of `status` with body `said` is, with what its body says beside. */
function refusal(status, said) {
  const e = new (CODED[said.code] ?? TYPED[status] ?? PrecogError)(status, said.error ?? `HTTP ${status}`, said.code);
  if (said.epoch !== undefined) e.epoch = said.epoch;
  if (said.next_seq !== undefined) e.nextSeq = said.next_seq;
  if (said.deleted_below !== undefined) e.deletedBelow = said.deleted_below;
  if (said.len !== undefined) e.len = said.len;
  return e;
}
const sleep = (ms) => new Promise((ok) => setTimeout(ok, ms));
/** The connections a request goes on, past its retries, that the service closed in the pool
 *  (Node's `fetch` keeps a few per host: more than that is a service closing every one). */
const CLOSED = 32;

/** A stream's name as it goes into a path: `/` stays (a name is a path under its prefix).
 *  A `.` or `..` segment is refused: a URL resolves those before the request is sent, however
 *  they are encoded, and the request would reach another stream than the one named. */
function path(stream) {
  const parts = stream.split('/');
  if (parts.some((p) => p === '.' || p === '..')) throw new TypeError(`a stream name with a "." or ".." segment: ${stream}`);
  return `/v1/streams/${parts.map(encodeURIComponent).join('/')}`;
}

// The door's `epoch` and `deleted_below` are u64 nanoseconds since 1970, past the integers a
// number holds (2^53), and so is a handoff's `from` (an epoch). Each is given as a bigint where
// the door puts it (its path, `*` an array's element), and nowhere else: a checkpoint's state
// is the caller's JSON, whatever its fields are named. The text is walked once for the
// numbers at those paths, then parsed, and those set from their digits.
// ponytail: JSON.parse's reviver `context.source` does it once the floor is Node 21
const DOOR = ['epoch', 'deleted_below', 'events.*.epoch', 'last_handoff.from'];
/** A handoff event's own (`controlEvent`). */
const CONTROL = ['from'];
const TOKEN = /\s*("[^"\\]*(?:\\.[^"\\]*)*"|[{}[\],:]|[^\s{}[\],:"]+)/y;
function parse(text, paths = DOOR) {
  const want = new Set(paths.map((p) => p.replaceAll('.', '\0')));
  const [stack, big] = [[], []];
  TOKEN.lastIndex = 0;
  for (let m; (m = TOKEN.exec(text)); ) {
    const [t, top] = [m[1], stack.at(-1)];
    if (t === '{') stack.push({ key: null, expectKey: true });
    else if (t === '[') stack.push({ index: 0 });
    else if (t === '}' || t === ']') stack.pop();
    else if (t === ',') top && ('index' in top ? top.index++ : (top.expectKey = true));
    else if (t === ':') top && (top.expectKey = false);
    else if (top?.expectKey) top.key = JSON.parse(t);
    else if (/^\d+$/.test(t) && want.has(stack.map((f) => ('index' in f ? '*' : f.key)).join('\0'))) {
      big.push([stack.map((f) => ('index' in f ? f.index : f.key)), t]);
    }
  }
  const v = JSON.parse(text);
  for (const [path, digits] of big) {
    const parent = path.slice(0, -1).reduce((o, k) => o?.[k], v);
    if (parent && typeof parent === 'object') parent[path.at(-1)] = BigInt(digits);
  }
  return v;
}

/** The control event an owned stream's event is (docs/OWNED-AND-FORKS.md, "Control events"):
 *  `{type: 'checkpoint', state}`, `{type: 'handoff', from, to, note}` or `{type: 'fork', from,
 *  at}`; null for any other event. */
export function controlEvent(body) {
  let v;
  try {
    v = parse(typeof body === 'string' ? body : new TextDecoder('utf-8', { fatal: true }).decode(body), CONTROL);
  } catch {
    return null;
  }
  const str = (k) => typeof v?.[k] === 'string';
  const num = (k) => Number.isSafeInteger(v?.[k]) && v[k] >= 0;
  switch (v?.type) {
    case 'checkpoint': return 'state' in v ? { type: v.type, state: v.state } : null;
    case 'handoff': return typeof v.from === 'bigint' && str('to') && str('note') ? { type: v.type, from: v.from, to: v.to, note: v.note } : null;
    case 'fork': return str('from') && num('at') ? { type: v.type, from: v.from, at: v.at } : null;
    default: return null;
  }
}

/** What a tail cannot outlast by trying again: no such host, a certificate it does not
 *  trust (Node's codes), an answer that is not the door's (one that does not parse, a message
 *  past `SSE_CHARS`). Anything else is the connection's. */
// ponytail: Node's error codes; Deno's and Bun's when someone tails from there
const permanent = (e) =>
  e instanceof SyntaxError || e instanceof RangeError || /^(ENOTFOUND$|ERR_TLS_CERT|CERT_|UNABLE_TO_|DEPTH_ZERO|SELF_SIGNED|HOSTNAME_MISMATCH)/.test(e?.cause?.code ?? '');

// ponytail: `atob` and a copy a byte; `Uint8Array.fromBase64` once the platforms have it
function event({ text, base64, ...e }) {
  const body = text !== undefined ? new TextEncoder().encode(text) : Uint8Array.from(atob(base64), (c) => c.charCodeAt(0));
  return { ...e, body };
}
const page = (p) => ({ events: p.events.map(event), cursor: p.cursor });
/** A read's `from_time` parameter, if it has a time. */
const at = (timeUs) => (timeUs === undefined ? {} : { from_time: String(timeUs) });

/** The most of one server-sent message a parser holds, in characters: a page of the door's is
 *  a few MiB at most (an event and a read's bytes, as base64). */
const SSE_CHARS = 64 << 20;
/** A parser of server-sent events (the HTML spec's: lines end in CRLF, LF or CR, one space
 *  after the colon is dropped, data lines are joined by LF): give it the text as it arrives, it
 *  returns the messages that are complete (`id`, `data`, `event`; a comment is none). A message
 *  past `SSE_CHARS` is a `RangeError`. */
export function sse() {
  // (`held`: the line not yet ended, in pieces, each chunk looked at once)
  let [held, heldChars, m, size, cr] = [[], 0, {}, 0, false];
  return (chunk) => {
    const messages = [];
    // (a CR that ended the chunk before was a line's end, and may be a CRLF's first half)
    if (cr && chunk[0] === '\n') [chunk, cr] = [chunk.slice(1), false];
    const eol = /\r\n|\r|\n/g;
    let start = 0;
    for (let x; (x = eol.exec(chunk)); ) {
      const line = held.join('') + chunk.slice(start, x.index);
      [held, heldChars, start] = [[], 0, eol.lastIndex];
      size += line.length;
      if (line === '') {
        if (m.data !== undefined) messages.push(m);
        [m, size] = [{}, 0];
        continue;
      }
      const at = line.indexOf(':');
      if (at === 0) continue;
      const [field, value] = at < 0 ? [line, ''] : [line.slice(0, at), line.slice(at + (line[at + 1] === ' ' ? 2 : 1))];
      m[field] = field === 'data' && m.data !== undefined ? `${m.data}\n${value}` : value;
    }
    if (chunk.length) cr = chunk.endsWith('\r');
    if (start < chunk.length) {
      held.push(chunk.slice(start));
      heldChars += chunk.length - start;
    }
    if (size + heldChars > SSE_CHARS) throw new RangeError(`a server-sent message past ${SSE_CHARS} characters`);
    return messages;
  };
}

/** Agent `id`'s mailbox stream (the Rust SDK's `agent::inbox`). */
export const inbox = (tenant, id) => `${tenant}/agents/${id}/inbox`;
/** Session `id`'s input and output streams (`agent::session`). */
export const session = (tenant, id) => [`${tenant}/agents/sessions/${id}/in`, `${tenant}/agents/sessions/${id}/out`];

/** A request or a reply as an event holds it, the Rust SDK's `Message::encode`: its head
 *  `[id, replyTo]` as compact JSON (the escapes serde_json makes: JSON.stringify's), a newline,
 *  the body (a string is sent as UTF-8). `replyTo`: the stream its reply goes to ('': none). */
export function encodeMessage({ id, replyTo = '', body = '' }) {
  const head = new TextEncoder().encode(`${JSON.stringify([id, replyTo])}\n`);
  body = typeof body === 'string' ? new TextEncoder().encode(body) : body;
  const out = new Uint8Array(head.length + body.length);
  out.set(head);
  out.set(body, head.length);
  return out;
}

/** The message an event holds (`Message::decode`); a `TypeError` if it holds none. */
export function decodeMessage(bytes) {
  const at = bytes.indexOf(10);
  let head;
  try {
    head = at < 0 ? null : JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes.subarray(0, at)));
  } catch {}
  if (!Array.isArray(head) || head.length !== 2 || !head.every((x) => typeof x === 'string')) {
    throw new TypeError('not an agent message');
  }
  return { id: head[0], replyTo: head[1], body: bytes.slice(at + 1) };
}

/** The messages of a page: an event that holds none is passed over, with a warning (an inbox
 *  takes any writer's events: one is never taken for a message, nor stops its reader). */
function messages(page, stream) {
  return page.events.flatMap((e) => {
    try {
      return [decodeMessage(e.body)];
    } catch {
      console.warn(`precog: passed over ${stream} seq ${e.seq}: not an agent message`);
      return [];
    }
  });
}

/** Whether `stream` is an agent convention's (`<tenant>/agents/...`): the HTTP door writes and
 *  reads those raw, as the Rust SDK's producers do. */
const agentStream = (stream) => /^[^/]+\/agents\/./.test(stream);

/** The reply to request `m`: its id, for its `replyTo` stream (`Message::reply`). */
export const reply = (m, body) => ({ id: m.id, replyTo: '', body });

export class Precog {
  #url;
  #headers;
  #fetch;
  #retries;
  #backoffMs;
  #idleMs;
  #timeoutMs;

  /** `url`: the service's (https://...). `key`: the tenant's. `retries`: how often a request
   *  that is safe to send again is, each wait twice the last from `backoffMs`. `idleMs`: a
   *  tail that hears nothing this long is dead (the door says "nothing new" every 15 s).
   *  `timeoutMs`: a request (not a tail) with no answer after this long has failed. */
  constructor({ url, key, fetch = globalThis.fetch, retries = 5, backoffMs = 200, idleMs = 45_000, timeoutMs = 60_000 }) {
    // (a key read from a file ends in a newline; the platform's error for a header it will
    // not send quotes the header, so a bad key is refused here, unnamed)
    key = String(key).trim();
    if (/[\s\x00-\x1f\x7f]/.test(key)) throw new TypeError('the key holds whitespace or a control character');
    this.#timeoutMs = timeoutMs;
    this.#url = url.replace(/\/+$/, '');
    this.#headers = { authorization: `Bearer ${key}` };
    this.#fetch = fetch;
    this.#retries = retries;
    this.#backoffMs = backoffMs;
    this.#idleMs = idleMs;
  }

  /** A cassette for an agent's model client (docs/PROXY.md): the base URL of the proxy for
   *  `upstream` and the headers to send with every call, for `new Anthropic({ baseURL,
   *  defaultHeaders: headers })` or OpenAI's alike. `record`: the session the calls are
   *  recorded in. `replay`: the recording that answers them, counted from the first call
   *  for each cassette; a call the recording does not hold is refused (409). `until` with
   *  `replay` and `record`: time travel, the first `until` calls from the recording and the
   *  rest live, all recorded in `record`. */
  cassette({ upstream = 'anthropic', record, replay, until }) {
    if (until !== undefined && (replay === undefined || record === undefined)) {
      throw new TypeError('until goes with replay, and records the rest in record');
    }
    if (record === undefined && replay === undefined) throw new TypeError('record, replay or both');
    // (one path segment, as the gateway's `proxy_upstreams` names it: anything else would
    // reach another path of the door than the proxy's)
    if (!/^[\w~-][\w.~-]*$/.test(upstream)) throw new TypeError(`an upstream is a name of letters, digits and -_.~, not first a '.': ${upstream}`);
    const headers = { 'precog-key': this.#headers.authorization.slice('Bearer '.length) };
    if (replay !== undefined) headers['precog-replay'] = replay;
    headers['precog-session'] = record ?? `${replay}.replay-${crypto.randomUUID().slice(0, 8)}`;
    if (until !== undefined) headers['precog-replay-until'] = String(until);
    // (OpenAI's SDKs take a base URL with its /v1; Anthropic's add it to each path)
    const baseURL = `${this.#url}/v1/proxy/${upstream}${upstream === 'openai' ? '/v1' : ''}`;
    return { baseURL, headers };
  }

  /** One request, sent again while `again(status)` says its answer allows it (status 0: no
   *  answer at all). The answer's JSON, or the error its status is. */
  async #ask(method, at, body, again, headers = this.#headers) {
    for (let tries = 0, closed = 0; ; tries++) {
      let status = 0;
      let said;
      try {
        const signal = AbortSignal.timeout(this.#timeoutMs);
        const res = await this.#fetch(this.#url + at, { method, headers, body, signal });
        status = res.status;
        // (an answer of 200 that does not parse was cut on its way: no answer at all)
        if (res.ok) return parse(await res.text().finally(() => (status = 0)));
        said = await res.text().then(parse).catch(() => ({}));
      } catch (e) {
        // a connection the service closed as it sat in the pool (a gateway that restarted
        // closes them all): the request goes on another at once, not a try of the budget, as
        // the platform throws that connection out; within `CLOSED`, should every one be closed
        if (again(0) && e?.cause?.code === 'UND_ERR_SOCKET' && closed++ < CLOSED) {
          tries--;
          continue;
        }
        if (tries >= this.#retries || !again(0)) throw e;
      }
      if (status && (tries >= this.#retries || !again(status))) throw refusal(status, said);
      await sleep(this.#backoffMs * 2 ** tries);
    }
  }

  /** A request that changes nothing: sent again after any answer that is not the service's
   *  last word. */
  #idempotent(method, at) {
    return this.#ask(method, at, undefined, (status) => [0, 429, 502, 503].includes(status));
  }

  /** Appends one event (a string is sent as UTF-8): where it is stored.
   *
   *  Stored at least once, not exactly once: the door gives an append no identity, so the
   *  only one sent again is one the door refused before reading it (429, over the rate). An
   *  append that fails any other way (503, a connection lost) may be stored: the caller
   *  decides whether a second copy is worse than none. */
  append(stream, body) {
    return this.#ask('POST', `${path(stream)}/events`, body, (status) => status === 429);
  }

  /** A writer of `stream` that encodes its events itself and sends what each adds to what
   *  its writer log holds: an agent's request that repeats the conversation crosses the
   *  network as what is new in it. Each event goes under a key that names its batch, so it is
   *  stored once however often it is sent: the same request again after no answer, 429, 502
   *  or 503, up to `retries`. An append that still failed is sent again before the next
   *  one, so the log has no hole. One append at a time. `writer` and `epoch` name the log
   *  (a random name and now, in nanoseconds): two writers of one name and epoch are the same
   *  log, and must send the same events at the same times. */
  writer(stream, { writer = `sdk-${crypto.randomUUID().slice(0, 18)}`, epoch = BigInt(Date.now()) * 1_000_000n } = {}) {
    const at = `${path(stream)}/events`;
    const encoder = new Encoder();
    let [seq, pending, queue, closed] = [0, null, Promise.resolve(), false];
    // (an event in a new log goes again from a reset: the old log's arena is not the new one's)
    const encode = (body, time) => ({ body, time, seq, bytes: encoder.encode(seq, body) });
    const send = async () => {
      for (let conflicts = 0; ; conflicts++) {
        const headers = { ...this.#headers, 'content-type': 'application/x-precog-extents',
          'idempotency-key': `${writer}:${epoch}:${pending.seq}`, 'precog-time-us': String(pending.time) };
        try {
          const stored = await this.#ask('POST', at, pending.bytes, (status) => [0, 429, 502, 503].includes(status), headers);
          [seq, pending] = [stored.next_seq, null];
          return stored;
        } catch (e) {
          // 400, 413: the event's for good. It is dropped, and its bytes with it: the next
          // event goes as a reset, at its sequence
          if (e instanceof PrecogError && (e.status === 400 || e.status === 413)) {
            pending = null;
            encoder.park();
            throw e;
          }
          // 409: the key names other bytes (another writer of this log): nothing of this one
          // is stored, and it goes in a new log
          if (!(e instanceof PrecogError && e.status === 409) || conflicts > 0) throw e;
          [epoch, seq] = [epoch + 1n, 0];
          encoder.park();
          pending = encode(pending.body, pending.time);
        }
      }
    };
    const append = async (body, timeUs) => {
      if (pending) await send();
      pending = encode(typeof body === 'string' ? new TextEncoder().encode(body) : body, timeUs);
      return send();
    };
    const w = {
      /** Appends one event (a string is sent as UTF-8), of the time `timeUs` (now, in
       *  microseconds since 1970): where it is stored, and `next_seq`. Appends made at once
       *  go one after the other, in the order they were made. */
      append: (body, { timeUs = Date.now() * 1000 } = {}) => {
        if (closed) return Promise.reject(new TypeError('the writer was closed'));
        const done = queue.then(() => append(body, timeUs));
        queue = done.catch(() => {});
        return done;
      },
      /** Gives the writer's encoder back once the appends made before settle: it appends
       *  nothing more (one in flight still uses the encoder: precog#206). */
      close: () => {
        closed = true;
        dropped.unregister(w);
        queue.then(() => encoder.free());
      },
      /** The writer log it writes now. */
      get log() {
        return { writer, epoch, seq };
      },
    };
    dropped.register(w, encoder, w);
    return w;
  }

  /** Takes `stream` over as its owner, at a new epoch, through the gateway, which holds the
   *  owner for this claim's appends (`Owner`): every event below `nextSeq` is acknowledged,
   *  and an owner of an older claim is fenced. With `encode`, its appends are encoded. */
  async claim(stream, { encode = false } = {}) {
    const at = await this.#idempotent('POST', `${path(stream)}/claim`);
    const o = this.owner(stream, at.epoch, { nextSeq: at.next_seq, encode });
    return Object.assign(o, { lastCheckpoint: at.checkpoint ?? null, lastHandoff: at.last_handoff ?? null });
  }

  /** Forks owned stream `from` at sequence number `at` to owned stream `to`, of the same
   *  tenant: `to` reads as `from`'s first `at` events, then a fork event `{"at","from","type":
   *  "fork"}` at `at`. The owner of `to`'s new claim, whose events go on at `at + 1`; null if
   *  `to` already is this fork whole (claim it to write). Asked again, it goes on where a fork
   *  cut short got to. Refused: `ForkRefused` (409), `Forbidden` (403: another tenant's).
   *  null can be this caller's own fork: a retry after its answer was lost finds it whole. */
  async fork({ from, at, to }) {
    const body = JSON.stringify({ at, to });
    let f;
    try {
      f = await this.#ask('POST', `${path(from)}/fork`, body, (status) => [0, 429, 502, 503].includes(status));
    } catch (e) {
      if (e.status === 409 && FORK_REFUSED.includes(e.code)) throw Object.assign(new ForkRefused(e.status, e.message, e.code), e.len !== undefined && { len: e.len });
      throw e;
    }
    return f.whole ? null : this.owner(to, f.epoch, { nextSeq: f.next_seq });
  }

  /** The owner of a claim of `stream` made before (by this process or another that kept its
   *  `epoch`): no request until its first append. */
  owner(stream, epoch, { nextSeq, encode = false } = {}) {
    const at = `${path(stream)}/events`;
    const encoder = encode ? new Encoder() : null;
    let queue = Promise.resolve();
    const append = async (body, { expectSeq, timeUs = Date.now() * 1000 } = {}) => {
      body = typeof body === 'string' ? new TextEncoder().encode(body) : body;
      const headers = { ...this.#headers, 'precog-owner-epoch': String(epoch), 'precog-time-us': String(timeUs) };
      if (expectSeq !== undefined) headers['precog-expect-seq'] = String(expectSeq);
      if (encoder) {
        headers['content-type'] = 'application/x-precog-extents';
        // (a claim made elsewhere, its next sequence not known here: a reset, from the first)
        body = encoder.encode(o.nextSeq ?? 0, body);
        if (o.nextSeq === undefined) encoder.park();
      }
      try {
        const stored = await this.#ask('POST', at, body, (status) => status === 429, headers);
        o.nextSeq = stored.next_seq;
        return stored;
      } catch (e) {
        // (an event not stored, or not known to be: the next one names none of its bytes)
        encoder?.park();
        throw e;
      }
    };
    // an owner's control event (F1-4): its state, or `{to, note}`, as an append is sent
    const control = async (kind, value, { expectSeq } = {}) => {
      const headers = { ...this.#headers, 'precog-owner-epoch': String(epoch), 'content-type': 'application/json' };
      if (expectSeq !== undefined) headers['precog-expect-seq'] = String(expectSeq);
      // (the gateway's arena of encoded events ends at an event that is not one)
      encoder?.park();
      const stored = await this.#ask('POST', `${path(stream)}/${kind}`, JSON.stringify(value), (status) => status === 429, headers);
      o.nextSeq = stored.next_seq;
      return stored;
    };
    const queued = (f) => {
      const done = queue.then(f);
      queue = done.catch(() => {});
      return done;
    };
    const o = {
      stream,
      epoch,
      nextSeq,
      /** A claim's: the stream's latest checkpoint `{seq, state}`, and its last event if a
       *  handoff `{seq, from, to, note}` (null: none). */
      lastCheckpoint: null,
      lastHandoff: null,
      /** Appends a checkpoint of `state` (JSON), as `append` does: the next claim is told it,
       *  and the nodes' retention keeps the stream from it. */
      checkpoint: (state, options) => queued(() => control('checkpoint', state, options)),
      /** Appends a handoff to `to`, with `note`, as `append` does: advisory, it fences no one;
       *  the next claim is told it while it is the stream's last event. */
      handoff: (to, note = '', options) => queued(() => control('handoff', { to, note }, options)),
      /** Appends one event (a string is sent as UTF-8) at the stream's next sequence number,
       *  of the time `timeUs` (now, µs); with `expectSeq`, only at that one (`SeqMismatch`).
       *  Sent again only after 429: one whose answer was lost may be stored, and the gateway
       *  then answers this claim `Reclaim`. Appends made at once go one after the other. */
      append: (body, options) => queued(() => append(body, options)),
      /** The claim's log from sequence number `from`, a page of it (`maxBytes`), each event
       *  with its `seq`, and the sequence number the next event takes: the log as the gateway's
       *  owner holds it, up to what is acknowledged, no superseded owner's events. */
      read: async ({ from = 0, maxBytes } = {}) => {
        const q = new URLSearchParams({ from, ...(maxBytes && { max_bytes: maxBytes }) });
        const headers = { ...this.#headers, 'precog-owner-epoch': String(epoch) };
        const p = await this.#ask('GET', `${at}?${q}`, undefined, (status) => [0, 429, 502, 503].includes(status), headers);
        return { events: p.events.map(event), next_seq: p.next_seq };
      },
      /** Gives an encoding owner's encoder back once the appends made before settle (one
       *  dropped without it gives it back when it is collected). */
      close: () => {
        dropped.unregister(o);
        return queue.then(() => encoder?.free());
      },
    };
    if (encoder) dropped.register(o, encoder, o);
    return o;
  }

  /** An agent's journal of its tool calls in `stream` (crates/models/src/journal.rs): it
   *  claims the stream, which fences every replica that claimed it before, and reads what is
   *  recorded. `step(id, fn)` returns the result recorded for `id`, or runs `fn` and records
   *  its result (JSON) at the end it read (`Precog-Expect-Seq`). A replica a newer claim
   *  superseded is refused (`Fenced`) and records nothing: its `fn` may have run, and the live
   *  replica runs the step itself. Each step is recorded once; its tool is run again only
   *  where a run's result was never recorded (make a tool with side effects idempotent, or
   *  check before it acts). `Reclaim` and an outcome not known: take a new journal. */
  async journal(stream) {
    const owner = await this.claim(stream);
    const recorded = new Map();
    const replay = async () => {
      for (let from = 0; ; ) {
        const page = await owner.read({ from });
        for (const e of page.events) {
          from = e.seq + 1;
          let entry;
          try {
            entry = JSON.parse(new TextDecoder().decode(e.body));
          } catch {
            continue; // (not a journal's entry)
          }
          if (entry?.step !== undefined && !recorded.has(entry.step)) recorded.set(entry.step, entry.result);
        }
        owner.nextSeq = page.next_seq;
        if (!page.events.length || from >= page.next_seq) return;
      }
    };
    await replay();
    const step = async (id, fn) => {
      if (recorded.has(id)) return recorded.get(id);
      const result = await fn();
      const body = JSON.stringify({ step: id, result });
      try {
        await owner.append(body, { expectSeq: owner.nextSeq });
      } catch (e) {
        // (the log's end is not where it was read: read again, and the step may be recorded)
        if (!(e instanceof SeqMismatch)) throw e;
        await replay();
        if (recorded.has(id)) return recorded.get(id);
        await owner.append(body, { expectSeq: owner.nextSeq });
      }
      recorded.set(id, result);
      return result;
    };
    let queue = Promise.resolve();
    return {
      stream,
      epoch: owner.epoch,
      /** The result recorded for step `id`, or `fn`'s, recorded. Steps go one at a time. */
      step: (id, fn) => {
        const done = queue.then(() => step(id, fn));
        queue = done.catch(() => {});
        return done;
      },
    };
  }

  /** The events after `cursor` ('' is the stream's start), whole, and the position after
   *  them. No events: the stream ends here, for now. `fromTimeUs` (in place of `cursor`):
   *  from the first event the service stored at or after that time, microseconds since 1970. */
  async read(stream, { cursor = '', fromTimeUs, maxBytes } = {}) {
    const q = new URLSearchParams({ cursor, ...at(fromTimeUs), ...(maxBytes && { max_bytes: maxBytes }) });
    return page(await this.#idempotent('GET', `${path(stream)}/events?${q}`));
  }

  /** Follows the stream from `cursor`: each page of events as it is stored, until `signal`
   *  aborts or the loop is left. A connection that drops is opened again from the position
   *  after the last page given, so no event is lost and none comes twice. Throws what the
   *  service will not change its mind about (401, 403, 400, 404), and what trying again
   *  cannot change: no such host, a certificate it does not trust, an answer that does not
   *  parse. */
  async *tail(stream, { cursor = '', fromTimeUs, signal } = {}) {
    // (a name no request can carry is the caller's error, as a read's: not a connection's)
    const named = path(stream);
    for (let tries = 0; !signal?.aborted; tries++) {
      const idle = new AbortController();
      const cut = signal ? AbortSignal.any([signal, idle.signal]) : idle.signal;
      const alive = () => setTimeout(() => idle.abort(), this.#idleMs);
      let timer = alive();
      try {
        const url = `${this.#url}${named}/tail?${new URLSearchParams({ cursor, ...at(fromTimeUs) })}`;
        const res = await this.#fetch(url, { headers: this.#headers, signal: cut });
        if (res.status >= 400 && res.status < 500 && res.status !== 429) {
          throw refusal(res.status, await res.text().then(parse).catch(() => ({})));
        }
        if (res.ok) {
          const [feed, text, reader] = [sse(), new TextDecoder(), res.body.getReader()];
          for (let ended = false; !ended; ) {
            const { done, value } = await reader.read();
            if (done) break;
            clearTimeout(timer);
            timer = alive();
            for (const m of feed(text.decode(value, { stream: true }))) {
              // (the door ends a tail it cannot go on with by saying why: connect again,
              // and the answer to that says whether it is for good)
              if ((ended = m.event === 'error')) break;
              const p = parse(m.data);
              // (on from the page: the time was where it started)
              [cursor, fromTimeUs] = [p.cursor, undefined];
              tries = 0;
              yield page(p);
            }
          }
        }
      } catch (e) {
        if (e instanceof PrecogError || permanent(e)) throw e;
        // anything else is the connection's: again, from the last position
      } finally {
        clearTimeout(timer);
        idle.abort();
      }
      if (!signal?.aborted) await sleep(this.#backoffMs * 2 ** Math.min(tries, 6));
    }
  }

  /** Sends `message` (`{ id, replyTo, body }`) to `stream`, an agent's inbox or a
   *  requester's reply stream (a stream under `<tenant>/agents/`, which the door keeps raw), as the Rust SDK's `Producer::message` does: its correlation id its
   *  dedup id, so a message sent again is stored once where the nodes keep dedup ids. Sent again after no answer, 429, 502 or 503: a duplicate
   *  is a reader's to pass over (a reply is taken by its id). Where it is stored. */
  send(stream, message) {
    const headers = { ...this.#headers, 'precog-dedup-id': encodeURIComponent(message.id) };
    const again = (status) => [0, 429, 502, 503].includes(status);
    return this.#ask('POST', `${path(stream)}/events`, encodeMessage(message), again, headers);
  }

  /** A requester whose replies come to `replyTo` (a stream of its own, under
   *  `<tenant>/agents/`, e.g. `acme/agents/<requester>/replies`: one request at a time,
   *  as the Rust SDK's `Consumer::reply`; crates/models/src/mailbox.rs). `cursor`: the
   *  position it saved, to wait again after a restart. */
  requester(replyTo, { cursor } = {}) {
    if (!agentStream(replyTo)) throw new TypeError(`a reply stream is an agent stream, <tenant>/agents/...: ${replyTo}`);
    // the reply stream's position now: a seek to now (one, for a requester's first request;
    // counted against the tenant's rate as a seek), past the replies stored before it
    const end = async () => (await this.read(replyTo, { fromTimeUs: Date.now() * 1000, maxBytes: 1 })).cursor;
    const r = {
      replyTo,
      /** Where it reads its replies on from: save it with a request to wait again after a
       *  restart (the model's `persist_cursor`). */
      cursor,
      /** Sends a request (`body`) to `stream` under `id` (a random one): the id. Its reply
       *  stream's position is taken first, so a reply that comes before the wait is read
       *  (`cursor_before_send`). */
      request: async (stream, body, { id = crypto.randomUUID() } = {}) => {
        r.cursor ??= await end();
        await this.send(stream, { id, replyTo, body });
        return id;
      },
      /** The reply to request `id` (`{ id, replyTo, body }`), passing over every other (a late
       *  reply to a request given up, a duplicate: `match_by_id`), or `null` if none came in
       *  `timeoutMs`. */
      reply: async (id, { timeoutMs = 30_000 } = {}) => {
        const signal = AbortSignal.timeout(timeoutMs);
        for await (const page of this.tail(replyTo, { cursor: r.cursor ?? '', signal })) {
          const got = messages(page, replyTo);
          r.cursor = page.cursor;
          const found = got.find((m) => m.id === id);
          if (found) return found;
        }
        return null;
      },
    };
    return r;
  }

  /** Agent `id`'s mailbox (`inbox(tenant, id)`), read as the Rust SDK's `Client::mailbox`:
   *  from where its group (`id`) committed, else its start, so what is sent while it is down
   *  waits for it. `commit` once its replies are sent (`commit_after_reply`). */
  mailbox(tenant, id) {
    const stream = inbox(tenant, id);
    const at = `${path(stream)}/cursor?${new URLSearchParams({ group: id })}`;
    let cursor;
    return {
      stream,
      /** The next messages (`{ id, replyTo, body }`): those there, or the first to come in
       *  `waitMs`; none after that. */
      next: async ({ waitMs = 30_000 } = {}) => {
        cursor ??= (await this.#idempotent('GET', at)).cursor;
        let page = await this.read(stream, { cursor });
        if (page.events.length === 0 && waitMs > 0) {
          for await (const p of this.tail(stream, { cursor, signal: AbortSignal.timeout(waitMs) })) {
            page = p;
            break;
          }
        }
        const got = messages(page, stream);
        cursor = page.cursor;
        return got;
      },
      /** Commits what it read as its group's position: a restart reads on from here. */
      commit: async () => {
        if (cursor !== undefined) await this.#ask('POST', at, cursor, (status) => [0, 429, 502, 503].includes(status));
      },
    };
  }

  /** Deletes the stream: everything appended to it before the delete is applied. Like an
   *  append, sent again only after 429: a delete that was applied and is sent again also
   *  deletes what another writer appended in between. */
  delete(stream) {
    return this.#ask('DELETE', path(stream), undefined, (status) => status === 429);
  }

  /** The names of the streams under `prefix` (the key's own, if it has one) that hold
   *  something, after the name `after`; `more`: ask again after the last. */
  list({ prefix, after, limit } = {}) {
    const q = new URLSearchParams({ ...(prefix !== undefined && { prefix }), ...(after && { after }), ...(limit && { limit }) });
    return this.#idempotent('GET', `/v1/streams?${q}`);
  }

  /** What the tenant used in `[fromMs, toMs)`, and the last sample of what it stores. */
  usage({ fromMs, toMs } = {}) {
    const q = new URLSearchParams({ ...(fromMs !== undefined && { from_ms: fromMs }), ...(toMs !== undefined && { to_ms: toMs }) });
    return this.#idempotent('GET', `/v1/usage?${q}`);
  }
}
