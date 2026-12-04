"""A Community node and the service's gateway in front of it, as real processes, for the tests
that need the real HTTP door (forks): the binaries from `PRECOG_BIN_DIR`, else the workspace's
`target/debug` (`cargo build -p precog-gateway && cargo build -p precog-node --features
enterprise --bin precog-node-community`). As the TypeScript SDK's test/community.js."""
import json
import os
import shutil
import socket
import subprocess
import tempfile
import time

BINS = os.environ.get("PRECOG_BIN_DIR") or os.path.join(os.path.dirname(__file__), "..", "..", "..", "target", "debug")


def _bin(name: str) -> str:
    p = os.path.join(BINS, name)
    if not os.path.exists(p):
        raise RuntimeError(f"{p} is not built: cargo build -p precog-gateway && cargo build -p precog-node "
                           "--features enterprise --bin precog-node-community")
    return p


def _port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _listening(port: int, proc: subprocess.Popen):
    deadline = time.monotonic() + 30
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            if time.monotonic() > deadline or proc.poll() is not None:
                raise RuntimeError(f"nothing listens on {port}")
            time.sleep(0.05)


def community(test) -> str:
    """Starts both for `test` (stopped at its cleanup): the door's URL. Keys: `key-acme` to
    `acme/`, `key-bolt` to `bolt/`."""
    d = tempfile.mkdtemp(prefix="precog-py-")
    node_port, http_port = _port(), _port()
    subprocess.run([_bin("precog-node-community"), "init", "--segment-mb", "1", "--base-port", str(node_port),
                    "--dir", d], check=True, capture_output=True)
    with open(os.path.join(d, "cluster.json")) as f:
        token = json.load(f)["token"]
    with open(os.path.join(d, "gateway.json"), "w") as f:
        json.dump({"listen_http": f"127.0.0.1:{http_port}", "nodes": [f"tcp://127.0.0.1:{node_port}"],
                   "node_token": token, "tokens": [{"token": "key-acme", "prefixes": ["acme/"]},
                                                   {"token": "key-bolt", "prefixes": ["bolt/"]}]}, f)

    def run(name, *args):
        log = open(os.path.join(d, f"{name}.log"), "ab")
        p = subprocess.Popen([_bin(name), *args], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log)
        log.close()
        test.addCleanup(p.wait)
        test.addCleanup(p.kill)
        return p

    test.addCleanup(shutil.rmtree, d, True)
    node = run("precog-node-community", "serve", "--config", os.path.join(d, "node-0.json"))
    gateway = run("precog-gateway-community", "--config", os.path.join(d, "gateway.json"))
    _listening(node_port, node)
    _listening(http_port, gateway)
    return f"http://127.0.0.1:{http_port}"
