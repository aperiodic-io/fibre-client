import type { Precog } from './index.js';

/** Vercel's `resumable-stream` API, kept in a Precog stream (`resumable-stream.js`). */
export interface ResumableStreamContext {
  /** Resumes the stream, or starts it when there is none; `null` when it ended. */
  resumableStream(streamId: string, makeStream: () => ReadableStream<string>, skipCharacters?: number): Promise<ReadableStream<string> | null>;
  /** Starts the stream: claims it, appends `makeStream()`'s chunks, and gives its text back
   *  whole (`skipCharacters` is ignored, as Vercel's is). An id that holds a stream is
   *  refused: `StreamIdInUse`. */
  createNewResumableStream(streamId: string, makeStream: () => ReadableStream<string>, skipCharacters?: number): Promise<ReadableStream<string> | null>;
  /** The stream's text from `skipCharacters`: `undefined` when there is none, `null` when it ended. */
  resumeExistingStream(streamId: string, skipCharacters?: number): Promise<ReadableStream<string> | null | undefined>;
  /** `null` when there is no stream, `"DONE"` when it ended (done or stopped), else `true`. */
  hasExistingStream(streamId: string): Promise<null | true | 'DONE'>;
  /** Stops the stream from anywhere: its producer is fenced and cancels its source, and every reader ends. */
  stop(streamId: string): Promise<void>;
}

/** A start under a stream id that holds a stream already: one generation an id. */
export class StreamIdInUse extends Error {}

export function createResumableStreamContext(options?: {
  /** The client; else one of `PRECOG_URL` and `PRECOG_KEY`. */
  precog?: Precog;
  /** Where the streams go, under the key's prefix (`acme/...`). */
  keyPrefix?: string;
  /** Given each producer's work (Next.js: `after`), so the platform keeps it alive. */
  waitUntil?: ((promise: Promise<unknown>) => void) | null;
  /** A reader that hears nothing new this long ends (its producer died, or stalls): 30 s. */
  idleMs?: number;
}): ResumableStreamContext;
