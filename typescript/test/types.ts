// Checked by `tsc` (CI, job `sdk-clients`), never run: the declarations say what the tests use.
import { Forbidden, Precog, PrecogError, type Page } from '../index.js';

export async function session(url: string, key: string): Promise<string[]> {
  const precog = new Precog({ url, key, retries: 3, backoffMs: 100, idleMs: 30_000 });
  const at: { writer: string; epoch: bigint; seq: number } = await precog.append('acme/s', '{"call":0}');
  await precog.append('acme/s', new Uint8Array([at.seq]));
  const page: Page = await precog.read('acme/s', { cursor: '', maxBytes: 1 << 20 });
  const bodies = page.events.map((e) => new TextDecoder().decode(e.body));
  for await (const next of precog.tail('acme/s', { cursor: page.cursor, signal: AbortSignal.timeout(10) })) {
    bodies.push(String(next.events[0].time_us));
  }
  const w = precog.writer('acme/coded', { writer: 'w', epoch: 1n });
  const coded: { next_seq: number; epoch: bigint } = await w.append('{"call":1}');
  bodies.push(String(coded.next_seq + w.log.seq), String(coded.epoch));
  const epoch: bigint = page.events[0].epoch;
  bodies.push(String(epoch + 1n));
  const { streams, more } = await precog.list({ prefix: 'acme/', limit: 10 });
  const used = await precog.usage({ fromMs: 0 });
  try {
    const below: bigint = (await precog.delete(streams[0])).deleted_below;
    if (below <= epoch) return [String(below)];
  } catch (e) {
    if (e instanceof Forbidden || (e instanceof PrecogError && e.status === 503)) return [e.message];
    throw e;
  }
  return more ? bodies : [String(used.stored?.bytes)];
}
