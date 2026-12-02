# precog-client

**Fast, durable event streaming with no leader to fail over.** These are the official clients for
[Precog](https://github.com/aperiodic-io/precog), a leaderless event broker. Send events, read
them back from any node, and pick up where you left off after a crash.

On the same hardware and with the same durability settings, Precog beats Redpanda by:

| | Precog vs Redpanda |
|---|---|
| Throughput | **3.1–4.8x higher** |
| Median ack latency | **2.8–4.2x lower** |
| p99 ack latency | **3–7.4x lower** |
| Broker CPU per record | **2.3–3.0x less** |

([how this was measured](https://github.com/aperiodic-io/precog#results-against-redpanda))

> This repository is mirrored from [aperiodic-io/precog](https://github.com/aperiodic-io/precog)
> (`clients/`). Please open issues and pull requests there.

## Why use it

- **No duplicates.** Every event has a dedup id. If two producer replicas send the same event,
  or a retry sends it twice, Precog stores it once.
- **No lost acks.** An append is acknowledged only after 2 of 3 nodes hold it. A failed append
  is retried on another node automatically, and the retry is safe.
- **No leader election.** Any node accepts any write and serves any read. If a node dies, the
  client moves to another one and carries on.
- **Resume anywhere.** A reader's position (its cursor) is valid on every node. Commit it, crash,
  restart, and continue exactly where you were.
- **Latest value per key.** Compacted streams keep the newest value of every key, for state,
  configs and checkpoints.

## Pick a client

| Language | Connects to | Get it |
|---|---|---|
| **Rust** | the nodes directly (native protocol) | [below](#rust-quickstart) |
| **Go** | the nodes directly (native protocol) | [below](#go-quickstart) |
| **TypeScript** | the service's HTTP gateway | [quickstart](https://github.com/aperiodic-io/precog/blob/main/docs/QUICKSTART.md#typescript) |
| **Python** | the service's HTTP gateway | [quickstart](https://github.com/aperiodic-io/precog/blob/main/docs/QUICKSTART.md#python) |

Use Rust or Go when you run your own Precog cluster. Use TypeScript or Python when you have a
Precog service URL and an API key: the
[quickstart](https://github.com/aperiodic-io/precog/blob/main/docs/QUICKSTART.md) gets you from a
key to your first event in a few minutes.

## Rust quickstart

Add the crate (pin a commit of this repository):

```toml
[dependencies]
precog-client = { git = "https://github.com/aperiodic-io/precog-client", rev = "<commit>" }
tokio = { version = "1", features = ["full"] }
anyhow = "1"
```

Write events, then read them:

```rust
use precog_client::{Client, Start};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // The nodes to connect to. The client fails over between them.
    let client = Client::connect(&["tcp://node-0:7000", "tcp://node-1:7000"], "my-token")?;

    // Write: a stream name and a name for this writer.
    let mut producer = client.producer("orders", "checkout-service");
    producer.send(now_us(), b"order-1001", b"{\"total\": 42}"); // (time, dedup id, payload)
    producer.send(now_us(), b"order-1002", b"{\"total\": 17}");
    producer.sync().await?; // waits until every event sent so far is durable

    // Read: a consumer group starts at its last commit, or at the beginning the first time.
    let start = Start::Committed { or: Box::new(Start::Beginning) };
    let mut consumer = client.consumer("orders", "billing", start).await?;
    for event in consumer.poll(1 << 20).await? {
        println!("{}", String::from_utf8_lossy(&event.payload));
    }
    consumer.commit().await?; // next time, "billing" picks up from here
    Ok(())
}

fn now_us() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_micros() as u64
}
```

That's it. Send the same dedup id twice and it is stored once. Kill a node and the same code
keeps working.

### The main pieces

| You want to | Use |
|---|---|
| Write events | `client.producer(stream, writer)`, then `send` and `sync` |
| Read events and resume after restarts | `client.consumer(stream, group, start)`, then `poll` and `commit` |
| Start reading from somewhere else | `Start::Beginning`, `Start::End`, `Start::Time(ms)` |
| Read from a cursor you saved yourself | `client.consumer_at(stream, cursor)` |
| Keep the newest value of each key | `producer.put(time, key, value)` on a compacted stream, read with `client.latest(stream)` |
| List or delete streams | `client.streams(prefix)`, `client.delete(stream)` |
| Own a stream: one writer, fenced by a newer one | `client.own(stream)`, then `append`; `told()` waits (best effort, `TOLD_WAIT`) until readers read the last append |

The types worth keeping around are `precog_client::{LogId, Addr, Cursor}`: a writer log's id, a
node address and a reader's position.

### Recipe: AI agents (mailboxes, request/reply, checkpoints)

`precog_client::agent` gives you common agent patterns on top of the calls above. There's no
extra protocol, only conventions.

```rust
use precog_client::agent::{self, Checkpoint, Message};

// A mailbox: one stream per agent. Messages wait there while the agent is offline.
let mut inbox = client.mailbox("acme", "a1").await?; // stream acme/agents/a1/inbox

// Request/reply: the request id doubles as the dedup id, so resending a request is safe.
let mut p = client.producer(&agent::inbox("acme", "a1"), "requester");
p.message(&Message { id: "r-1".into(), reply_to: "acme/agents/me/replies".into(), body: body.into() });
p.sync().await?;
// The agent answers each request m by sending m.reply(answer) to m.reply_to. The requester waits:
let answer = client.consumer_at("acme/agents/me/replies", Default::default()).reply("r-1").await?;

// A session: an input stream and an output stream.
let (input, output) = agent::session("acme", "s1"); // acme/sessions/s1/{in,out}

// Checkpoints: after handling a poll, save where you are (and any state) to a compacted stream...
let mut cp = client.producer("acme/agents/checkpoints", "agent-s1");
cp.checkpoint("s1", &Checkpoint { stream: input.clone(), cursor: c.cursor().clone(), state });
cp.sync().await?;
// ...and after a restart, continue from the newest checkpoint.
let c = match client.restore("acme/agents/checkpoints", "s1").await? {
    Some(cp) => client.consumer_at(&cp.stream, cp.cursor),
    None => client.consumer_at(&input, Default::default()),
};
```

Good to know:
- The checkpoint stream must be compacted in the nodes' config:
  `"streams": {"acme/agents/checkpoints": {"compacted": true}}`. One stream can hold checkpoints
  for many agents, one key each.
- Save checkpoints between polls. After a crash, the events since the last checkpoint are read
  again, so give anything the agent writes for them a dedup id (`Message::reply` reuses the
  request's id for you).
- Requests have no built-in timeout. Wrap the wait yourself, for example with
  `tokio::time::timeout`.
- `Consumer::reply` skips replies meant for other ids. Use one reply stream per requester with
  one request at a time, or decode with `Message::decode` and match ids yourself.

### Testing against a real cluster

Turn on the `testkit` feature to start a real Precog cluster in Docker from your tests:

```toml
[dev-dependencies]
precog-client = { git = "https://github.com/aperiodic-io/precog-client", rev = "<commit>", features = ["testkit"] }
```

```rust
use precog_client::testkit::{Cluster, Options};
use serde_json::json;

let mut c = Cluster::new(
    Options::nodes(3)
        .up(&[0, 1]) // start nodes 0 and 1 now, node 2 later
        .stream("state", json!({"compacted": true}))
        .set("rpc_timeout_ms", json!(300)),
)?;
let client = Client::connect(&c.nodes, &c.token)?;
c.start(2)?; // returns once node 2 is answering
c.stop(0)?;  // node 0 keeps its data for its next start
```

The containers are removed when the `Cluster` is dropped. You need `docker` on the `PATH` and a
Linux host.
- By default the nodes use the host's network, each on its own port.
- If your tests run in a container on a docker network, set `PRECOG_TESTKIT_NETWORK=<network>`.
  The nodes join it and are reached by name.
- To test against a different node image, set `PRECOG_TESTKIT_IMAGE`.

## Go quickstart

```sh
go get github.com/aperiodic-io/precog-client/go
```

```go
import precog "github.com/aperiodic-io/precog-client/go"

cl, err := precog.Connect([]string{"tcp://node-0:7000", "tcp://node-1:7000"}, "my-token")

// Write
p := cl.Producer("orders", "checkout-service")
p.Send(timeUs, []byte("order-1001"), payload) // (time, dedup id, payload)
err = p.Sync(ctx) // waits until every event sent so far is durable

// Read, resuming from the group's last commit
c, err := cl.Consumer(ctx, "orders", "billing", precog.Committed(precog.Beginning()))
events, err := c.Poll(ctx, 1<<20)
err = c.Commit(ctx)
```

Compacted streams work the same way: `p.Put(timeUs, key, value)` to write and
`cl.Latest(ctx, stream)` to read the newest value of every key.

## Compatibility: upgrade nodes first

Each version of these clients is tested against one Precog build: the commit named in
`testkit::IMAGE`, published as `ghcr.io/aperiodic-io/precog:sha-<commit>`. A newer client may send
requests an older node rejects. For example, readers synced from precog `a35a244` or later use a
request that nodes from before precog #133 refuse. **Upgrade your nodes before you upgrade your
readers.**

## Contributing

This repository is a mirror of precog's `clients/` folder (plus `crates/extents` as `extents/`
and `crates/wire` as `wire/`), synced on every push to precog's main. Make changes in
[aperiodic-io/precog](https://github.com/aperiodic-io/precog), in the same pull request as any
protocol change they follow. Precog's CI tests these clients against a node built from the same
commit.

Running the tests here:

```sh
cargo test --all-features              # unit, property and model tests; clusters need Docker
cd go && PRECOG_NODE=/path/to/precog-node go test ./...
```

The Go tests start real `precog-node` processes from the binary at `$PRECOG_NODE`. CI copies it
out of the published image.

## License

Apache-2.0
