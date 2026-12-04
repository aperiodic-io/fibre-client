/** The service refused a request, or answered with an error: its status and what it said. */
export class PrecogError extends Error {
  constructor(status: number, message: string, code?: string);
  readonly status: number;
  /** The door's machine-readable code ("forbidden", "conflict", ...); undefined from a door
   *  that sends none. */
  readonly code: string | undefined;
}
/** 401: the key is not one the service takes (unknown or revoked). */
export class Unauthorized extends PrecogError {}
/** 403: the stream is outside the key's prefix, or the key may not do this. */
export class Forbidden extends PrecogError {}
/** 429: over the tenant's append rate, still after the retries. */
export class RateLimited extends PrecogError {}
/** 507: the tenant is at its quota of stored bytes: delete streams. */
export class QuotaExceeded extends PrecogError {}
/** 409 `fenced`: a newer claim took the stream over; this owner's appends are refused for good. */
export class Fenced extends PrecogError {
  /** The newer claim's epoch. */
  readonly epoch: bigint;
}
/** 409 `reclaim`: the gateway holds no owner of this claim's epoch (restarted, or another
 *  gateway); nothing was stored. Claim again to go on: a claim fences whoever claimed since. */
export class Reclaim extends PrecogError {}
/** 409 `seq_mismatch`: the stream's next sequence number is not the one expected; nothing stored. */
export class SeqMismatch extends PrecogError {
  readonly nextSeq: number;
}
/** 404 `deleted`: the stream was deleted. */
export class Deleted extends PrecogError {
  /** The epoch every claim and writer log below which is deleted. */
  readonly deletedBelow: bigint;
}
/** 409 refusing a fork; nothing was taken over. */
export class ForkRefused extends PrecogError {
  /** `not_owned` (the stream forked is not owned), `beyond_end` (past its end), `conflict`
   *  (the stream forked to is a fork of it at another point), `exists` (it is no fork of it). */
  readonly code: 'not_owned' | 'beyond_end' | 'conflict' | 'exists';
  /** `beyond_end`: how many events the stream forked has. */
  readonly len?: number;
}

/** An event as it was appended, and where it is stored. */
export interface Event {
  writer: string;
  /** Nanoseconds since 1970 as the writer log's: past 2^53, so a bigint, exact. */
  epoch: bigint;
  seq: number;
  /** When the service took it, in microseconds since 1970. */
  time_us: number;
  body: Uint8Array;
}

/** Events, and the position after them: opaque, good for `read` and `tail`. */
export interface Page {
  events: Event[];
  cursor: string;
}

export interface Usage {
  requests: number;
  appended_events: number;
  /** What the appended events hold, as a reader gets them back. */
  appended_bytes: number;
  read_bytes: number;
  /** What the appends' requests carried: less than `appended_bytes` for encoded events. */
  appended_wire_bytes: number;
  /** The newest sample of what the tenant stores: `nodes` of `of` answered. */
  stored: { bytes: number; streams: number; nodes: number; of: number } | null;
  stored_at_ms: number;
}

/** A writer log's writer (`Precog.writer`). */
export interface Writer {
  /** `timeUs`: the event's time, microseconds since 1970 (now). */
  append(body: string | Uint8Array, options?: { timeUs?: number }): Promise<{ writer: string; epoch: bigint; seq: number; next_seq: number }>;
  /** Gives the writer's encoder back (also done when an unclosed writer is collected). */
  close(): void;
  /** The log it writes now: a 409 (another writer of this log) moves it to the next epoch. */
  readonly log: { writer: string; epoch: bigint; seq: number };
}

/** The owner of a claim of a stream (`Precog.claim`, `Precog.owner`): the gateway holds it. */
export interface Owner {
  readonly stream: string;
  /** The claim's epoch: nanoseconds, a bigint, exact. */
  readonly epoch: bigint;
  /** The sequence number the next event takes, as far as this owner knows (undefined for an
   *  owner of a claim made elsewhere, until its first append). */
  readonly nextSeq: number | undefined;
  /** Appends one event at the stream's next sequence number; with `expectSeq`, only there.
   *  `timeUs`: the event's time, microseconds since 1970 (now). Sent again only after 429. */
  append(body: string | Uint8Array, options?: { expectSeq?: number; timeUs?: number }): Promise<{ epoch: bigint; seq: number; next_seq: number }>;
  /** The claim's log from `from` (0), a page of it, each event with its `seq`, and the
   *  sequence number the next event takes (up to what is acknowledged; no superseded owner's). */
  read(options?: { from?: number; maxBytes?: number }): Promise<{ events: { seq: number; body: Uint8Array }[]; next_seq: number }>;
  /** Gives an encoding owner's encoder back. */
  close(): Promise<void>;
  /** A claim's: the stream's latest checkpoint, and its last event if a handoff (null: none). */
  readonly lastCheckpoint: { seq: number; state: unknown } | null;
  readonly lastHandoff: { seq: number; from: bigint; to: string; note: string } | null;
  /** Appends a checkpoint of `state` (JSON), as `append` does: the next claim is told it, and
   *  the nodes' retention keeps the stream from it. */
  checkpoint(state: unknown, options?: { expectSeq?: number }): Promise<{ epoch: bigint; seq: number; next_seq: number }>;
  /** Appends a handoff to `to`, with `note`: advisory, it fences no one; the next claim is told
   *  it while it is the stream's last event. */
  handoff(to: string, note?: string, options?: { expectSeq?: number }): Promise<{ epoch: bigint; seq: number; next_seq: number }>;
}

/** An owned stream's control event (null: another event). */
export type ControlEvent =
  | { type: 'checkpoint'; state: unknown }
  | { type: 'handoff'; from: bigint; to: string; note: string }
  | { type: 'fork'; from: string; at: number };
export function controlEvent(body: string | Uint8Array): ControlEvent | null;

/** An agent's journal of its tool calls (`Precog.journal`). */
export interface Journal {
  readonly stream: string;
  /** Its claim's epoch. */
  readonly epoch: bigint;
  /** The result recorded for step `id`, or `fn`'s result, recorded (as JSON). A replica a
   *  newer claim superseded is refused (`Fenced`) and records nothing. */
  step<T>(id: string, fn: () => T | Promise<T>): Promise<T>;
}

export class Precog {
  constructor(options: {
    /** The service's URL. */
    url: string;
    /** The tenant's key. */
    key: string;
    fetch?: typeof fetch;
    /** How often a request that is safe to send again is (5). */
    retries?: number;
    /** The first wait before a retry, in milliseconds; each next is twice as long (200). */
    backoffMs?: number;
    /** A tail that hears nothing for this long connects again (45,000). */
    idleMs?: number;
    /** A request (not a tail) with no answer after this long has failed. Default 60 s. */
    timeoutMs?: number;
  });
  /** Appends one event. Stored at least once: sent again only after 429. An append that
   *  fails any other way may be stored. */
  append(stream: string, body: string | Uint8Array): Promise<{ writer: string; epoch: bigint; seq: number }>;
  /** A writer that encodes its events (the codec, as WebAssembly) and sends what each adds,
   *  each under a key that names its batch: stored once however often it is sent. An append
   *  that failed is sent again before the next one. One append at a time. */
  writer(stream: string, options?: { writer?: string; epoch?: bigint }): Writer;
  /** Takes the stream over as its owner at a new epoch; the gateway holds the owner. Every
   *  event below `nextSeq` is acknowledged. `encode`: the owner's appends are encoded. */
  claim(stream: string, options?: { encode?: boolean }): Promise<Owner>;
  /** Forks owned stream `from` at sequence number `at` to owned stream `to` (same tenant):
   *  `to` reads as `from`'s first `at` events, then the fork event `{"at","from","type":"fork"}`
   *  at `at`. The owner of `to`'s new claim, whose events go on at `at + 1`; null if `to`
   *  already is this fork whole (claim it to write). Asked again, a fork cut short goes on.
   *  Refused: `ForkRefused` (409), `Forbidden` (403: another tenant's stream). null can be
   *  this caller's own fork: a retry after its answer was lost finds it whole. */
  fork(fork: { from: string; at: number; to: string }): Promise<Owner | null>;
  /** The owner of a claim made before, by its epoch (no request until its first append). */
  owner(stream: string, epoch: bigint, options?: { nextSeq?: number; encode?: boolean }): Owner;
  /** An agent's journal of its tool calls in `stream`: claims it (fencing every replica
   *  before), reads what is recorded, and records each step's result once. */
  journal(stream: string): Promise<Journal>;
  /** The events after `cursor` ('' or none: the start). No events: the stream ends here.
   *  `fromTimeUs` (in place of `cursor`): from the first event stored at or after that time,
   *  microseconds since 1970. */
  read(stream: string, options?: { cursor?: string; fromTimeUs?: number; maxBytes?: number }): Promise<Page>;
  /** Follows the stream; connects again from its last position when the connection drops.
   *  Throws a refusal, and what trying again cannot change (no such host, a certificate it
   *  does not trust, an answer that does not parse). */
  tail(stream: string, options?: { cursor?: string; fromTimeUs?: number; signal?: AbortSignal }): AsyncGenerator<Page, void, void>;
  /** Deletes the stream: `deleted_below`, the epoch (a bigint, as `Event.epoch`) every
   *  writer log below which is deleted. Sent again only after 429. */
  delete(stream: string): Promise<{ deleted_below: bigint }>;
  /** Sends a message to an agent's inbox or a reply stream: raw, its id its dedup id. */
  send(stream: string, message: OutMessage): Promise<{ writer: string; epoch: bigint; seq: number }>;
  /** A requester whose replies come to `replyTo` (under `<tenant>/agents/`; else a `TypeError`);
   *  `cursor`: the one it saved, after a restart. */
  requester(replyTo: string, options?: { cursor?: string }): Requester;
  /** Agent `id`'s mailbox, from its group's committed position. */
  mailbox(tenant: string, id: string): Mailbox;
  list(options?: { prefix?: string; after?: string; limit?: number }): Promise<{ streams: string[]; more: boolean }>;
  usage(options?: { fromMs?: number; toMs?: number }): Promise<Usage>;
  /** A cassette for an agent's model client (docs/PROXY.md): the proxy's base URL for
   *  `upstream` and the headers for every call. `record`: the session recorded to. `replay`:
   *  the recording that answers the calls, counted afresh for each cassette (a call it does
   *  not hold is refused, 409). `until`: time travel, the first `until` calls from `replay`
   *  and the rest live, all recorded in `record`. */
  cassette(options: { upstream?: string; record?: string; replay?: string; until?: number }): {
    baseURL: string;
    headers: Record<string, string>;
  };
}

/** A request or a reply as it is sent: the Rust SDK's `agent::Message`. */
export interface OutMessage {
  id: string;
  /** The stream its reply goes to ('': none). */
  replyTo?: string;
  body?: string | Uint8Array;
}
/** A message as it is read. */
export interface Message {
  id: string;
  replyTo: string;
  body: Uint8Array;
}
export interface Requester {
  readonly replyTo: string;
  /** Where it reads its replies on from: save it with a request to wait again after a restart. */
  cursor: string | undefined;
  /** Sends a request under `id` (a random one): the id. */
  request(stream: string, body: string | Uint8Array, options?: { id?: string }): Promise<string>;
  /** The reply to request `id`, or `null` if none came in `timeoutMs` (30 s). */
  reply(id: string, options?: { timeoutMs?: number }): Promise<Message | null>;
}
export interface Mailbox {
  readonly stream: string;
  /** The next messages, or the first to come in `waitMs` (30 s); none after that. */
  next(options?: { waitMs?: number }): Promise<Message[]>;
  /** Commits what it read as its group's position. */
  commit(): Promise<void>;
}
export function inbox(tenant: string, id: string): string;
export function session(tenant: string, id: string): [string, string];
export function encodeMessage(message: OutMessage): Uint8Array;
/** A `TypeError` if the event holds no message. */
export function decodeMessage(bytes: Uint8Array): Message;
export function reply(request: Message, body: string | Uint8Array): OutMessage;
