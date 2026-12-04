// A producer of stream id `argv[2]` for the tests, until it is killed: a chunk `c<i> ` every
// 10 ms, on the door of PRECOG_URL and PRECOG_KEY.
import { createResumableStreamContext } from '../resumable-stream.js';

const ctx = createResumableStreamContext({ keyPrefix: 'acme/chat' });
let i = 0;
const source = new ReadableStream({ pull: (c) => new Promise((ok) => setTimeout(() => ok(c.enqueue(`c${i++} `)), 10)) });
await (await ctx.createNewResumableStream(process.argv[2], () => source)).cancel();
