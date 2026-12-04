// A Community node and the service's gateway in front of it, as real processes, for the tests
// that need the real HTTP door (owned streams, tails): the binaries from `PRECOG_BIN_DIR`, else
// the workspace's `target/debug` (`cargo build -p precog-gateway && cargo build -p precog-node
// --features enterprise --bin precog-node-community`).
import { spawn, execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync, rmSync, existsSync, openSync } from 'node:fs';
import { createServer, connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const bins = process.env.PRECOG_BIN_DIR ?? new URL('../../../target/debug', import.meta.url).pathname;
const bin = (name) => {
  const p = join(bins, name);
  if (!existsSync(p)) throw new Error(`${p} is not built: cargo build -p precog-gateway && cargo build -p precog-node --features enterprise --bin precog-node-community`);
  return p;
};
const port = () =>
  new Promise((ok) => {
    const s = createServer().listen(0, '127.0.0.1', () => {
      const { port } = s.address();
      s.close(() => ok(port));
    });
  });
const listening = async (p, child) => {
  for (const deadline = Date.now() + 30_000; ; ) {
    const up = await new Promise((ok) => connect(p, '127.0.0.1').on('connect', function () { this.destroy(); ok(true); }).on('error', () => ok(false)));
    if (up) return;
    if (Date.now() > deadline || child.exitCode !== null) throw new Error(`nothing listens on ${p}`);
    await new Promise((ok) => setTimeout(ok, 50));
  }
};

/** Starts both, for the test `t` (stopped after it): the door's URL, a key to `acme/` (`key-bolt`: to `bolt/`), and
 *  `restartGateway()` (killed and started again on its port: it holds no owner after). */
export async function community(t) {
  const dir = mkdtempSync(join(tmpdir(), 'precog-ts-'));
  const [nodePort, httpPort] = [await port(), await port()];
  execFileSync(bin('precog-node-community'), ['init', '--segment-mb', '1', '--base-port', String(nodePort), '--dir', dir]);
  const { token } = JSON.parse(readFileSync(join(dir, 'cluster.json')));
  writeFileSync(join(dir, 'gateway.json'), JSON.stringify({
    listen_http: `127.0.0.1:${httpPort}`, nodes: [`tcp://127.0.0.1:${nodePort}`], node_token: token,
    tokens: [{ token: 'key-acme', prefixes: ['acme/'] }, { token: 'key-bolt', prefixes: ['bolt/'] }],
  }));
  const run = (name, args) => spawn(bin(name), args, { stdio: ['ignore', 'ignore', openSync(join(dir, `${name}.log`), 'a')] });
  const node = run('precog-node-community', ['serve', '--config', join(dir, 'node-0.json')]);
  let gateway = run('precog-gateway-community', ['--config', join(dir, 'gateway.json')]);
  const restartGateway = async () => {
    gateway.kill('SIGKILL');
    await new Promise((ok) => gateway.once('exit', ok));
    gateway = run('precog-gateway-community', ['--config', join(dir, 'gateway.json')]);
    await listening(httpPort, gateway);
  };
  t.after(() => {
    node.kill('SIGKILL');
    gateway.kill('SIGKILL');
    rmSync(dir, { recursive: true, force: true });
  });
  await listening(nodePort, node);
  await listening(httpPort, gateway);
  return { url: `http://127.0.0.1:${httpPort}`, key: 'key-acme', restartGateway };
}
