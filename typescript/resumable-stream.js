// Vercel's `resumable-stream` API (createResumableStreamContext, resumableStream,
// createNewResumableStream, resumeExistingStream, hasExistingStream), kept in a Precog stream
// instead of Redis and a producer's memory. A stream id is the stream `{keyPrefix}/{id}`,
// owned by its producer (`Precog.claim`): a first event, an event a chunk, `{"chunk": "..."}`,
// then `{"done": true}` at its end or `{"stop": true}` when it was stopped. A resume is a tail
// of it, so any number of readers on any machine follow one stream, and what was stored
// outlives the producer's process. A stream id names one answer (one generation), as
// Vercel's do: a chat keeps the id of its answer in flight.
import { Fenced, Precog, SeqMismatch } from './index.js';

const DONE = '{"done":true}';
const STOP = '{"stop":true}';
/** Tries of a stop past refusals and lost answers (`stop`), a growing pause between: 3 s. */
const STOP_TRIES = 5;
// (the first event, appended before the stream is given back: a claimed stream that holds
// nothing yet would read as none, and a second producer would claim it)
const START = '{"chunk":""}';
const decode = (e) => JSON.parse(new TextDecoder().decode(e.body));
const ends = (ev) => ev.done || ev.stop;

/** A start under a stream id that holds a stream already (one generation an id). */
export class StreamIdInUse extends Error {
  constructor(id) {
    super(`stream id ${id} holds a stream already: give each generation an id of its own`);
    this.name = 'StreamIdInUse';
  }
}

/** `precog`: the client (else one of `PRECOG_URL` and `PRECOG_KEY`). `keyPrefix`: where the
 *  streams go, under the key's prefix (`acme/...`). `waitUntil`: given each producer's work,
 *  so a platform that ends a request's process keeps it alive until the stream is stored.
 *  `idleMs`: a reader that hears nothing new this long ends (its producer died, or stalls). */
export function createResumableStreamContext({ precog, keyPrefix = 'resumable-stream', waitUntil = null, idleMs = 30_000 } = {}) {
  precog ??= new Precog({ url: process.env.PRECOG_URL, key: process.env.PRECOG_KEY });
  const name = (id) => `${keyPrefix}/${id}`;

  /** The text of the stream from its start, less its first `skip` characters, as it is
   *  stored, until its done or stop event, or `idleMs` with nothing new. */
  const follow = (id, skip = 0) => {
    const cut = new AbortController();
    const pages = precog.tail(name(id), { signal: cut.signal });
    const end = async () => {
      cut.abort();
      await pages.return();
    };
    return new ReadableStream({
      async pull(c) {
        for (;;) {
          const idle = setTimeout(() => cut.abort(), idleMs);
          const { done, value } = await pages.next().finally(() => clearTimeout(idle));
          if (done) {
            await end();
            return c.close();
          }
          let [text, ended] = ['', false];
          for (const e of value.events) {
            const ev = decode(e);
            if ((ended = ends(ev))) break;
            text += ev.chunk;
          }
          const skipped = Math.min(skip, text.length);
          [text, skip] = [text.slice(skipped), skip - skipped];
          if (text) c.enqueue(text);
          if (ended) {
            await end();
            return c.close();
          }
          if (text) return;
        }
      },
      cancel: end,
    });
  };

  /** Appends each chunk of `source`, then the done event. A stop (another process's claim
   *  and its stop event) cancels the source at once, not at its next append: a model thinking
   *  or waiting on a tool sends nothing for a while. Fenced: a stop took the stream over and
   *  says how it ends. Any other failure stops the stream, by a claim of its own (the
   *  gateway may hold this owner no longer: `Reclaim`), so its readers end. */
  // ponytail: one append a chunk; coalesce what arrives during an append if the model outruns them
  const produce = async (id, owner, source) => {
    const reader = source.getReader();
    const watch = new AbortController();
    (async () => {
      for await (const page of precog.tail(name(id), { signal: watch.signal })) {
        if (page.events.some((e) => decode(e).stop)) return reader.cancel();
      }
    })().catch(() => {});
    try {
      for (let r; !(r = await reader.read()).done; ) await owner.append(JSON.stringify({ chunk: r.value }));
      await owner.append(DONE);
    } catch (e) {
      reader.cancel(e).catch(() => {});
      if (!(e instanceof Fenced)) await ctx.stop(id).catch(() => {});
    } finally {
      watch.abort();
    }
  };

  const ctx = {
    /** `null` when there is no stream, `"DONE"` when it ended (done or stopped), else `true`. */
    // ponytail: reads the stream to its last event; a read from the end once the door has one
    async hasExistingStream(id) {
      let last;
      for (let cursor = ''; ; ) {
        const page = await precog.read(name(id), { cursor });
        if (page.events.length === 0) break;
        [last, cursor] = [page.events.at(-1), page.cursor];
      }
      if (!last) return null;
      return ends(decode(last)) ? 'DONE' : true;
    },

    /** Starts the stream: claims it and appends `makeStream()`'s chunks to it, and gives its
     *  text back whole (`skipCharacters` is ignored, as Vercel's is). An id that holds a
     *  stream is refused (`StreamIdInUse`), and its producer keeps it. */
    async createNewResumableStream(id, makeStream) {
      if ((await ctx.hasExistingStream(id)) !== null) throw new StreamIdInUse(id);
      const source = makeStream();
      let owner;
      try {
        owner = await precog.claim(name(id));
        await owner.append(START, { expectSeq: 0 });
      } catch (e) {
        source.cancel().catch(() => {});
        // another start claimed since this one (the claim, or its first append, is fenced),
        // and has the stream: it goes on
        if (e instanceof Fenced) throw new StreamIdInUse(id);
        if (!(e instanceof SeqMismatch)) throw e;
        // another start appended since the look above, and this claim fenced it: it ends
        // here, so that no reader gets its answer and then this one
        await owner.append(STOP).catch(() => {});
        throw new StreamIdInUse(id);
      }
      // (started whatever `waitUntil` is: an optional call would not evaluate its argument)
      const work = produce(id, owner, source);
      waitUntil?.(work);
      return follow(id);
    },

    /** The stream's text from `skipCharacters`: `undefined` when there is no stream, `null`
     *  when it ended. */
    async resumeExistingStream(id, skipCharacters) {
      const has = await ctx.hasExistingStream(id);
      if (has === null) return undefined;
      return has === 'DONE' ? null : follow(id, skipCharacters);
    },

    /** Resumes the stream, or starts it when there is none; `null` when it ended. */
    async resumableStream(id, makeStream, skipCharacters) {
      if ((await ctx.hasExistingStream(id)) === null) {
        try {
          return await ctx.createNewResumableStream(id, makeStream);
        } catch (e) {
          if (!(e instanceof StreamIdInUse)) throw e;
        }
      }
      return (await ctx.resumeExistingStream(id, skipCharacters)) ?? null;
    },

    /** Stops the stream from anywhere: takes it over from its producer, which is fenced and
     *  cancels its source, and appends the stop event, which ends every reader. A stop refused
     *  (503, a node failing over) or not answered is claimed and appended again, `STOP_TRIES`
     *  in all: one that was stored after all is a second stop event, which no reader reads
     *  (they end at the first), where an owner's append is not sent again (#507). */
    async stop(id) {
      for (let tries = 1; ; tries++) {
        try {
          const owner = await precog.claim(name(id));
          return void (await owner.append(STOP));
        } catch (e) {
          const unsure = e instanceof TypeError || [502, 503].includes(e?.status);
          if (!unsure || tries >= STOP_TRIES) throw e;
          await new Promise((ok) => setTimeout(ok, 100 * 2 ** tries));
        }
      }
    },
  };
  return ctx;
}
