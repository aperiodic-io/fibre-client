// The SDK from a shell, for the acceptance scenarios (features/clients.feature), with the
// CLI's arguments and environment:
//   PRECOG_URL=... PRECOG_KEY=... node drive.mjs append|read|tail <stream> [file] | ls
//   ... node drive.mjs encode <stream> <file>...   (each file by a writer, then each again by
//   a second writer of the same log: every one a retry)
//   ... node drive.mjs claim|claim-encoded <stream> <file>...   (claims the stream, then appends
//   each file: prints the claim and each append as JSON, epochs as strings of their digits)
//   ... node drive.mjs owned <stream> <epoch> <file>   (appends under a claim made before)
// append prints where it is stored as JSON, its epoch exact (a bigint, written as its digits);
// read and tail print an event a line, as a JSON string. A refusal ends it with status 3
// and `error: <the error's class> <status>` on standard error.
import { readFileSync } from 'node:fs';
import { Precog, PrecogError } from '../index.js';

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
  } else if (op === 'read') {
    for (let page = await precog.read(stream); page.events.length; page = await precog.read(stream, { cursor: page.cursor })) print(page);
  } else if (op === 'tail') for await (const page of precog.tail(stream)) print(page);
  else if (op === 'ls') (await precog.list()).streams.forEach((name) => console.log(name));
  else throw new Error(`not an operation: ${op}`);
} catch (e) {
  if (!(e instanceof PrecogError)) throw e;
  console.error(`error: ${e.name} ${e.status}${e.epoch !== undefined ? ` ${e.epoch}` : ''}`);
  process.exit(3);
}
