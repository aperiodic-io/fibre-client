// The extents encoder: Rust's (`precog_extents::Encoder`, clients/codec) compiled to
// WebAssembly, `codec.wasm` beside this file (results/sdk-codec.md: why not a port). An
// event goes as what it adds to what its writer log already holds. node:fs is asked for when
// an encoder is made, not imported: the SDK loads without it (a browser's page, an edge
// runtime), where only an encoder cannot be made.

/** The largest event the codec takes (`precog_extents::MAX_EVENT_BYTES`). */
export const MAX_EVENT_BYTES = 256 << 20;

let codec;
/** The module's exports, instantiated once: every encoder lives in its memory. */
function exports() {
  if (!codec) {
    const fs = globalThis.process?.getBuiltinModule?.('node:fs');
    if (!fs) throw new Error('the codec (codec.wasm) is read with node:fs, which this runtime has not: append unencoded');
    const wasm = fs.readFileSync(new URL('./codec.wasm', import.meta.url));
    codec = new WebAssembly.Instance(new WebAssembly.Module(wasm), {}).exports;
  }
  return codec;
}

/** One writer log's encoder: its events must be encoded in sequence order, and each one
 *  encoded must be stored before the next (the next names its bytes). */
export class Encoder {
  #c;
  constructor({ resetEvents = 0, arenaBytes = 0 } = {}) {
    this.#c = exports().precog_encoder(resetEvents, arenaBytes);
  }
  /** The event at sequence `seq` (a number) as its log stores it. */
  encode(seq, event) {
    const x = exports();
    if (this.#c === undefined) throw new TypeError('the encoder was freed');
    // (before room is asked for it: the codec refuses more, and the memory is 4 GiB at most)
    if (event.length > MAX_EVENT_BYTES) throw new RangeError(`an event of ${event.length} bytes: at most ${MAX_EVENT_BYTES}`);
    const at = x.precog_alloc(event.length);
    // (no room: the codec says so with 0, where nothing of the host's may be written)
    if (at === 0 && event.length > 0) throw new RangeError(`no room in the codec for an event of ${event.length} bytes`);
    new Uint8Array(x.memory.buffer, at, event.length).set(event);
    const n = x.precog_encode(this.#c, BigInt(seq), at, event.length);
    x.precog_free(at, event.length);
    if (n < 0) throw new RangeError(`an event of ${event.length} bytes the codec refuses`);
    return new Uint8Array(x.memory.buffer, x.precog_out(this.#c), n).slice();
  }
  /** Forgets the arena: the next event starts a new one. */
  park() {
    // (a freed encoder has nothing to forget: no native call on its handle, precog#206)
    if (this.#c !== undefined) exports().precog_park(this.#c);
  }
  /** Gives the encoder's memory back; it encodes nothing more. */
  free() {
    if (this.#c !== undefined) exports().precog_encoder_free(this.#c);
    this.#c = undefined;
  }
}

/** The bytes of the WebAssembly memory every encoder lives in (it only grows). */
export const memoryBytes = () => exports().memory.buffer.byteLength;
