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
  /** The events after `cursor` ('' or none: the start). No events: the stream ends here. */
  read(stream: string, options?: { cursor?: string; maxBytes?: number }): Promise<Page>;
  /** Follows the stream; connects again from its last position when the connection drops.
   *  Throws a refusal, and what trying again cannot change (no such host, a certificate it
   *  does not trust, an answer that does not parse). */
  tail(stream: string, options?: { cursor?: string; signal?: AbortSignal }): AsyncGenerator<Page, void, void>;
  /** Deletes the stream: `deleted_below`, the epoch (a bigint, as `Event.epoch`) every
   *  writer log below which is deleted. Sent again only after 429. */
  delete(stream: string): Promise<{ deleted_below: bigint }>;
  list(options?: { prefix?: string; after?: string; limit?: number }): Promise<{ streams: string[]; more: boolean }>;
  usage(options?: { fromMs?: number; toMs?: number }): Promise<Usage>;
}
