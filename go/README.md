# fiber-client/go

The Go client for [Fiber](https://github.com/aperiodic-io/fiber-core): it speaks the nodes' native
protocol, to every node of one cluster. It is made in Fiber's `clients/go` and published from
aperiodic-io/fiber-client's `go/`, which takes no pull requests: please open issues there.

```sh
go get github.com/aperiodic-io/fiber-client/go
```

## Usage

```go
import fiber "github.com/aperiodic-io/fiber-client/go"

cl, err := fiber.Connect([]string{"tcp://node-0:7000", "tcp://node-1:7000"}, "my-token")
defer cl.Close()

// Write
p := cl.Producer("orders", "checkout-service")
p.Send(timeUs, []byte("order-1001"), payload) // (time, dedup id, payload)
err = p.Sync(ctx) // waits until every event sent so far is durable

// Read, resuming from the group's last commit
c, err := cl.Consumer(ctx, "orders", "billing", fiber.Committed(fiber.Beginning()))
events, err := c.Poll(ctx, 1<<20)
err = c.Commit(ctx)
```

Compacted streams work the same way: `p.Put(timeUs, key, value)` to write and
`cl.Latest(ctx, stream)` to read the newest value of every key. `cl.Follow` is a live feed of
any number of streams.

`Close` ends the client: requests in flight fail, an append still being retried ends with its
outcome unknown, and a request after it fails with `ErrClosed`. A `Follow` has a connection of
its own: close it with its own `Close`.

## TLS

A node that serves TLS is `tls://host:port`. Its certificate is checked against the system's CAs
and the address's host, or against the CAs of `cl.TLS`, set before the first request:

```go
ca, _ := os.ReadFile("ca.pem")
roots := x509.NewCertPool()
roots.AppendCertsFromPEM(ca)

cl, err := fiber.Connect([]string{"tls://node-0:7000", "tls://node-1:7000"}, "my-token")
cl.TLS = &tls.Config{RootCAs: roots}
```

Clients are known by their token, not by a certificate.

## Timeouts

Set before the first request:

| Field | Default | What |
|---|---|---|
| `RPCTimeout` | 1.5 s | how long a request waits for its node's answer |
| `AppendDeadline` | 30 s | how long an append is tried on the nodes in turn before it fails with its outcome unknown (a retry of the same bytes is safe) |
| `AppendWindow` | 8 | how many frames of appends a node may have unanswered |

A `ctx` bounds how long a call waits, not an append in flight: that one is tried until
`AppendDeadline` or `Close`.

## Tests

```sh
FIBER_NODE=/path/to/fiber-node go test -race ./...
```

The integration tests start real `fiber-node` processes from `$FIBER_NODE` (in fiber:
`cargo build --release -p fiber-cluster --bin fiber-node`), and are skipped without it.
