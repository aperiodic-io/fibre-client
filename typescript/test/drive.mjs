// The SDK from a shell, for the acceptance scenarios (features/clients.feature), with the
// CLI's arguments and environment:
//   PRECOG_URL=... PRECOG_KEY=... node drive.mjs append|read|tail <stream> [file] | ls
//   ... node drive.mjs encode <stream> <file>...   (each file by a writer, then each again by
//   a second writer of the same log: every one a retry)
//   ... node drive.mjs claim|claim-encoded <stream> <file>...   (claims the stream, then appends
//   each file: prints the claim and each append as JSON, epochs as strings of their digits)
//   ... node drive.mjs owned <stream> <epoch> <file>   (appends under a claim made before)
//   ... node drive.mjs resume <id> <skip>   (resumes chat <id> of resumable-stream, prefix
//   acme/chat: prints "resumed" once it reads, then the text as a JSON string at its end;
//   "none" for no stream, "done" for one that ended)
//   ... node drive.mjs stop <id>, has <id>   (stops it; prints hasExistingStream as JSON)
//   ... PRECOG_REPLICA=<name> PRECOG_EFFECTS=<file> node drive.mjs journal <stream>   (an agent's
//   replica: takes the session's journal and prints its epoch, then runs each step named on a
//   line of standard input, its tool writing `<name> <step>` to the effects file, and prints
//   the step's result; a refusal is printed as the step's `error` and ends it, status 3)
//   ... node drive.mjs request <inbox> <replyTo> <id> <body>   (an agent's requester: sends the
//   request and prints the cursor it saved with it, as JSON)
//   ... node drive.mjs reply <replyTo> <id> <timeoutMs> [<cursor>]   (waits for request <id>'s
//   reply, from <cursor> if given: prints its body as a JSON string, or "none")
// append prints where it is stored as JSON, its epoch exact (a bigint, written as its digits);
// read and tail print an event a line, as a JSON string. A refusal ends it with status 3
// and `error: <the error's class> <status>` on standard error.
import { appendFileSync, readFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { Precog, PrecogError } from '../index.js';
import { createResumableStreamContext } from '../resumable-stream.js';

const [op, stream, file, ...more] = process.argv.slice(2);
const precog = new Precog({ url: process.env.PRECOG_URL, key: process.env.PRECOG_KEY });
const exact = (v) => JSON.stringify(v, (_, x) => (typeof x === 'bigint' ? String(x) : x));
const print = (page) => page.events.forEach((e) => console.log(JSON.stringify(new TextDecoder().decode(e.body))));
try {
  if (op === 'append') {
    const at = await precog.append(stream, readFileSync(file));
    console.log(JSON.stringify({ ...at, epoch: 0 }).replace('"epoch":0', `"epoch":${at.epoch}`));
  }
  else if (op === 'encode') {
    const log = { writer: `drive-${process.pid}`, epoch: BigInt(Date.now()) * 1_000_000n };
    for (const w of [precog.writer(stream, log), precog.writer(stream, log)]) {
      // (a retry is the same request: the same event at the same time)
      for (const [i, f] of [file, ...more].entries()) {
        console.log(JSON.stringify({ ...(await w.append(readFileSync(f), { timeUs: i })), epoch: String(log.epoch) }));
      }
    }
  } else if (op === 'claim' || op === 'claim-encoded') {
    const o = await precog.claim(stream, { encode: op === 'claim-encoded' });
    console.log(exact({ epoch: o.epoch, next_seq: o.nextSeq }));
    for (const f of [file, ...more]) console.log(exact(await o.append(readFileSync(f))));
  } else if (op === 'owned') {
    console.log(exact(await precog.owner(stream, BigInt(file)).append(readFileSync(more[0]))));
  } else if (op === 'journal') {
    const [who, effects] = [process.env.PRECOG_REPLICA, process.env.PRECOG_EFFECTS];
    const journal = await precog.journal(stream);
    console.log(exact({ epoch: journal.epoch }));
    for await (const id of createInterface({ input: process.stdin })) {
      const tool = () => (appendFileSync(effects, `${who} ${id}\n`), { by: who, step: id });
      try {
        console.log(exact({ step: id, result: await journal.step(id, tool) }));
      } catch (e) {
        if (!(e instanceof PrecogError)) throw e;
        console.log(exact({ step: id, error: `${e.name} ${e.status}${e.epoch !== undefined ? ` ${e.epoch}` : ''}` }));
        process.exit(3);
      }
    }
  } else if (op === 'read') {
    for (let page = await precog.read(stream); page.events.length; page = await precog.read(stream, { cursor: page.cursor })) print(page);
  } else if (op === 'tail') for await (const page of precog.tail(stream)) print(page);
  else if (op === 'resume' || op === 'stop' || op === 'has') {
    const chats = createResumableStreamContext({ precog, keyPrefix: 'acme/chat' });
    if (op === 'stop') await chats.stop(stream);
    else if (op === 'has') console.log(JSON.stringify(await chats.hasExistingStream(stream)));
    else {
      const text = await chats.resumeExistingStream(stream, Number(file));
      if (!text) console.log(text === null ? 'done' : 'none');
      else {
        console.log('resumed');
        let all = '';
        for await (const chunk of text) all += chunk;
        console.log(JSON.stringify(all));
      }
    }
  } else if (op === 'request') {
    const asker = precog.requester(file);
    await asker.request(stream, more[1], { id: more[0] });
    console.log(JSON.stringify(asker.cursor));
  } else if (op === 'reply') {
    const r = await precog.requester(stream, { cursor: more[1] }).reply(file, { timeoutMs: Number(more[0]) });
    console.log(r ? JSON.stringify(new TextDecoder().decode(r.body)) : 'none');
  } else if (op === 'ls') (await precog.list()).streams.forEach((name) => console.log(name));
  else throw new Error(`not an operation: ${op}`);
} catch (e) {
  if (!(e instanceof PrecogError)) throw e;
  console.error(`error: ${e.name} ${e.status}${e.epoch !== undefined ? ` ${e.epoch}` : ''}`);
  process.exit(3);
}
