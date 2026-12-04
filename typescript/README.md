# precog (TypeScript)

The client of a Precog service's HTTP door (`index.js`): append, read, tail, own a stream,
fork it, delete, list, usage. [The quickstart](https://github.com/aperiodic-io/precog-core/blob/main/docs/QUICKSTART.md#typescript) shows it with the other
clients. Node 20.16+, Deno 2.1+, Bun 1.2.6+: the first versions with `process.getBuiltinModule`,
which an encoder (`encode: true`) reads `codec.wasm` with; elsewhere everything but encoding works.

## Agent mailboxes: request and reply by correlation id

The Rust SDK's agent conventions (`precog_client::agent`), byte for byte, so a Rust agent
answers a TypeScript or Python requester and the other way round. An agent's mailbox is the
stream `inbox(tenant, id)`; a message is `{ id, replyTo, body }`, sent with its id as its dedup
id (`send`). The agents' streams are those under `<tenant>/agents/` (a session's under
`agents/sessions/`), which the door keeps raw, as the Rust SDK writes them: a requester's reply
stream is one too. Don't put encoded data (a session's log, a recording) under `agents/`.

```js
import { Precog, inbox, reply } from 'precog';
const precog = new Precog({ url: process.env.PRECOG_URL, key: process.env.PRECOG_KEY });

// the requester: one reply stream of its own, a request at a time
const asker = precog.requester('acme/agents/c1/replies');
const id = await asker.request(inbox('acme', 'a1'), '{"q":"2+2"}');
const saved = asker.cursor; // keep it to wait again after a restart
const answer = await asker.reply(id, { timeoutMs: 30_000 }); // null if none came

// the agent: from where its group committed, its replies sent before it commits
const mailbox = precog.mailbox('acme', 'a1');
for (const m of await mailbox.next()) await precog.send(m.replyTo, reply(m, 'four'));
await mailbox.commit();
```

- **A reply is taken by its id**, passing over every other: a late reply to a request given up,
  or a duplicate from an agent that died after its reply and before its commit.
- **No timeout on the service's side**: `reply` bounds its own wait, and gives `null`.
- **A restart mid-wait** waits again from the cursor saved with the request:
  `precog.requester(replyTo, { cursor: saved }).reply(id)`.
- **An event that is not a message** is passed over, with a warning: it never stops a reader.
- **A mailbox** reads from its group's committed position, so what is sent while the agent is
  down waits for it, and a request it read and did not commit comes again.
- **A message sent again** is stored once only where the nodes keep dedup ids
  (`dedup_window_ms`, off by default): a reader passes duplicates over by id.

Python has the same: `inbox`, `Message(id, reply_to, body)` with `encode`, `decode` and
`reply`, and `Precog.send`, `requester` and `mailbox` (`clients/python/precog.py`).

## `precog/resumable-stream`: Vercel's resumable streams, without Redis

The same API as Vercel's [`resumable-stream`](https://www.npmjs.com/package/resumable-stream):
`createResumableStreamContext`, `resumableStream`, `createNewResumableStream`,
`resumeExistingStream` and `hasExistingStream`. Change the import and say where the streams go:

```ts
import { createResumableStreamContext } from 'precog/resumable-stream';
import { after } from 'next/server';

// PRECOG_URL and PRECOG_KEY in the environment (or `precog: new Precog({ url, key })`)
const streams = createResumableStreamContext({ keyPrefix: 'acme/chat', waitUntil: after });
```

A stream id is the Precog stream `{keyPrefix}/{id}`, so `keyPrefix` is under your key's
prefix. **A stream id names one answer** (one generation), as Vercel's do: give each
generation a new id (the AI SDK's `generateId()`) and keep it on the chat while it runs
(`activeStreamId`). `createNewResumableStream` refuses an id that holds a stream
(`StreamIdInUse`), and leaves that stream to its producer.

The producer claims the stream (`Precog.claim`) and appends each chunk as an event,
`{"chunk": "..."}`, then `{"done": true}` at the end. A resume follows that stream from its
start, less `skipCharacters` (characters as a JavaScript string counts them; a start ignores
it, as Vercel's does).

What it adds over the original, which holds the stream in the producer's memory and Redis:

- **The producer's process can die.** Every chunk acknowledged is on the nodes' disks, and a
  reader on another machine resumes it whole. A reader that hears nothing new for `idleMs`
  (30 s; an option of the context) ends there, so a dead producer leaves no reader waiting.
  Nothing finishes the answer: start it again under a new id.
- **Any number of readers, on any device**, follow one stream: each gets the whole text once.
- **Abort works**: `streams.stop(id)` from any process claims the stream, which fences its
  producer, and appends `{"stop": true}`, which ends every reader. The producer sees the stop
  event at once and cancels its source (the model call), even while the model sends nothing.
  `hasExistingStream` then answers `"DONE"`.
- **A failure stops the stream**: a model call that fails, or a producer whose gateway
  restarted (it can append nothing more), appends the stop event by a claim of its own.

`hasExistingStream(id)` answers `null` (no stream), `"DONE"` (it ended or was stopped) or
`true`. `resumeExistingStream` gives `undefined` for no stream and `null` for one that ended.

The AI SDK's routes: the POST that generates starts a stream under a new id and keeps it on
the chat; the resume route,
[`examples/next/app/api/chat/[id]/stream/route.ts`](examples/next/app/api/chat/%5Bid%5D/stream/route.ts),
loads the chat **for the session's user** (anyone who knows a stream id can read its answer:
check who asks before you resume one) and resumes its `activeStreamId`:

```ts
// POST /api/chat: in streamText(...).toUIMessageStreamResponse({ consumeSseStream })
consumeSseStream: async ({ stream }) => {
  const streamId = generateId();
  await saveChat({ id: chatId, activeStreamId: streamId }); // cleared in onFinish
  await streams.createNewResumableStream(streamId, () => stream);
},
```

A stream id with a `.` or `..` path segment is refused with a `TypeError` (it would name
another stream); ids from `generateId()` have none.

Limits, each with its way up:

- One append a chunk, each acknowledged on disk: a model that streams faster than appends
  are acknowledged waits for them. Coalescing the chunks that arrive during an append is the
  upgrade.
- `hasExistingStream` reads the stream to its last event (an answer: kilobytes).
- Two calls that start one id at the very same time: a claim fences, so the later one either
  follows the earlier's answer or ends it there (each reader gets one answer, or the start of
  one, never two). Start a stream from one place (the POST).
- A producer keeps a second tail of its own stream open, for the stop event.

## AG-UI threads

A Precog gateway keeps an agent's [AG-UI](https://docs.ag-ui.com) events in a thread
(`POST /v1/agui/threads/{thread}/events`) and replays them to any device as AG-UI's
server-sent events, from the start or an offset, live, resuming by `Last-Event-ID`. A device
steers the running agent by posting input (user messages, `resume` for interrupts) to
`/v1/agui/threads/{thread}/input`, which the agent follows the same way.
[`examples/agui/thread.ts`](examples/agui/thread.ts) is the device's side as an
`@ag-ui/client` agent: `connectAgent()` replays and follows the thread (its `messages` and
`state` rebuilt as AG-UI's own agents do), and `runAgent()` posts the new user messages and
`resume` as input.

## Cassettes: record once, replay in CI

`precog.cassette({ record })`, `cassette({ replay })` and `cassette({ replay, until, record })`
give the base URL and headers for a model client pointed at the gateway's proxy
(`new Anthropic({ baseURL, defaultHeaders: headers })`): see `docs/PROXY.md`.
