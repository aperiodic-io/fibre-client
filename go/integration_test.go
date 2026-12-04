package fiber

// The Go client end to end against a real 3-node cluster of fiber-node processes, as
// What a market-data deployment moving off Redpanda needs: two producer replicas send
// the same events with a dedup id; a reader resumes from a committed position on another
// node, or starts at a time; a compacted stream serves its newest values. Needs
// target/release/fiber-node (or $FIBER_NODE); skipped without it.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type cluster struct {
	addrs    []string
	token    string
	procs    map[int]*node
	bin, dir string
}

// node is a running fiber-node, and closed once it exited (its one Wait).
type node struct {
	cmd    *exec.Cmd
	exited chan struct{}
}

func (c *cluster) kill(i int) {
	if p := c.procs[i]; p != nil {
		_ = p.cmd.Process.Kill()
		<-p.exited
		delete(c.procs, i)
	}
}

func nodeBinary(t *testing.T) string {
	bin := os.Getenv("FIBER_NODE")
	if _, err := os.Stat(bin); bin != "" && err != nil {
		t.Fatalf("FIBER_NODE=%s: %v", bin, err) // CI sets it: never skip there
	}
	if bin == "" {
		bin = "../../target/release/fiber-node" // fiber's own build, from clients/go
	}
	if _, err := os.Stat(bin); err != nil {
		t.Skipf("no fiber-node at %s (in fiber: cargo build --release -p fiber-cluster --bin fiber-node; else set FIBER_NODE: the binary is in ghcr.io/aperiodic-io/fiber at /usr/local/bin/fiber-node)", bin)
	}
	abs, _ := filepath.Abs(bin)
	return abs
}

// nextBase is where freeBase looks next: below the kernel's ephemeral ports (32768 on), which
// any connection on the host may be given between a probe and the node's bind (CI's "node 1
// exited before it listened: bind 127.0.0.1:33710", a probe of port 0 released), and clear of
// the acceptance shards' bases (12100 and up, `FIBER_ACCEPTANCE_PORT_BASE`); a run starts at
// a place of its own in 7100..10100, so two runs on one runner seldom probe the same ports.
var nextBase = 7100 + 3*(os.Getpid()%1000)

// freeBase is a port p with p, p+1 and p+2 free (fiber-node init numbers ports from a base).
func freeBase(t *testing.T) int {
	for range 200 {
		base := nextBase
		nextBase += 3
		ok := true
		for i := 0; ok && i < 3; i++ {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if ok = err == nil; ok {
				l.Close()
			}
		}
		if ok {
			return base
		}
	}
	t.Fatal("no three free ports")
	return 0
}

// startCluster writes configs for 3 nodes (stream "state" compacted) and starts nodes `up`;
// the others' addresses stay dead. A test of what several nodes do: on the Community node,
// which runs alone, it is skipped, saying so (`go test -v` lists each).
func startCluster(t *testing.T, up ...int) *cluster {
	c, err := initCluster(t, 3)
	if errors.Is(err, errCommunity) {
		t.Skipf("needs the Enterprise edition: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range up {
		c.start(t, i, nil)
	}
	return c
}

// startAny starts a cluster for a test of what holds on any cluster, one node or three: all 3
// nodes of one, and on the Community node, which runs alone, that one (the public SDK against
// the public node, OPEN-CORE-PLAN H2).
func startAny(t *testing.T) *cluster {
	c, err := initCluster(t, 3)
	if errors.Is(err, errCommunity) {
		c, err = initCluster(t, 1)
	}
	if err != nil {
		t.Fatal(err)
	}
	for i := range c.addrs {
		c.start(t, i, nil)
	}
	return c
}

// errCommunity: the node refused a cluster of more than one, as the Community edition does.
var errCommunity = errors.New("the Community node runs alone")

// communityRefusal: the Community node's refusal of a cluster (`--nodes 3 needs the Enterprise
// edition`) in init's output, as errCommunity, when the run asks for the Community node
// (community: FIBER_EDITION=community, which only CI's sdk-community sets). Elsewhere, or for
// its other refusals, nil: the init error is the test's failure.
func communityRefusal(out string, community bool) error {
	if !community {
		return nil
	}
	for _, l := range strings.Split(out, "\n") {
		l = strings.TrimPrefix(strings.TrimSpace(l), "Error: ")
		if strings.HasPrefix(l, "--nodes ") && strings.Contains(l, " needs the Enterprise edition") {
			return fmt.Errorf("%w: %s", errCommunity, l)
		}
	}
	return nil
}

// initCluster writes configs for n nodes and starts none.
func initCluster(t *testing.T, n int) (*cluster, error) {
	bin := nodeBinary(t)
	dir := t.TempDir()
	base := freeBase(t)
	// (`rpc_timeout_ms` is set at start: the Community node's init has no peers to time out)
	out, err := exec.Command(bin, "init", "--nodes", fmt.Sprint(n), "--dir", dir, "--base-port", fmt.Sprint(base),
		"--segment-mb", "1").CombinedOutput()
	if err != nil {
		if refused := communityRefusal(string(out), os.Getenv("FIBER_EDITION") == "community"); refused != nil {
			return nil, refused
		}
		return nil, fmt.Errorf("init: %v %s", err, out)
	}
	var cf struct {
		Token string   `json:"token"`
		Nodes []string `json:"nodes"`
	}
	b, _ := os.ReadFile(filepath.Join(dir, "cluster.json"))
	if err := json.Unmarshal(b, &cf); err != nil {
		t.Fatal(err)
	}
	c := &cluster{addrs: cf.Nodes, token: cf.Token, procs: map[int]*node{}, bin: bin, dir: dir}
	t.Cleanup(func() {
		for i := range c.procs {
			c.kill(i)
		}
	})
	return c, nil
}

// start starts node i (its config edited by `edit`, if given) and waits until it listens, or
// fails at once if it exits first. No fixed bound: a loaded runner has taken over 10 s to open
// a node (CI's "node 1 not listening"), and a node that cannot start exits with why.
func (c *cluster) start(t *testing.T, i int, edit func(map[string]any)) {
	path := filepath.Join(c.dir, fmt.Sprintf("node-%d.json", i))
	var cfg map[string]any
	b, _ := os.ReadFile(path)
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatal(err)
	}
	cfg["streams"] = map[string]any{"state": map[string]any{"compacted": true}}
	cfg["dedup_window_ms"] = 300000 // (off unless configured: replicas' copies are dropped)
	cfg["rpc_timeout_ms"] = 300
	if edit != nil {
		edit(cfg)
	}
	b, _ = json.Marshal(cfg)
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	log, _ := os.Create(filepath.Join(c.dir, fmt.Sprintf("n%d.log", i)))
	cmd := exec.Command(c.bin, "serve", "--config", path, "--threads", "2")
	cmd.Env = append(os.Environ(), "RUST_LOG=warn")
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	n := &node{cmd: cmd, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(n.exited) }()
	c.procs[i] = n
	addr := strings.TrimPrefix(c.addrs[i], "tcp://")
	for {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			conn.Close()
			return
		}
		select {
		case <-n.exited:
			out, _ := os.ReadFile(log.Name())
			t.Fatalf("node %d exited before it listened (%v): %s", i, cmd.ProcessState, out)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// A producer given one node of a cluster is acknowledged only on two of the stream's nodes, as
// one given them all is: it asks the stream's nodes how many keep it. It asked for one copy, as
// for a cluster of one, and took a batch on that node alone as acknowledged.
func TestAProducerGivenOneNodeIsAckedOnlyOnTwoCopies(t *testing.T) {
	c := startCluster(t)
	for i := range 3 {
		c.start(t, i, nil)
	}
	all := connect(t, c)
	its, _, err := all.nodesOf(context.Background(), "raw.one", all.preferred("raw.one"))
	if err != nil {
		t.Fatal(err)
	}
	cl, err := Connect([]string{c.addrs[its[0]]}, c.token)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	for i := range 3 {
		if i != its[0] {
			c.kill(i)
		}
	}
	p := cl.Producer("raw.one", "w")
	p.Send(0, []byte("e0"), []byte("e0"))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Sync(ctx); err == nil {
		t.Fatal("a batch on one node was acknowledged")
	}
}

// A cursor reads a writer log only as far as it goes on without a gap. A batch that failed
// with its outcome unknown (every node down) left its log a gap no batch filled: the producer went
// on, and what it sent after was acknowledged and read by no consumer. It sends the failed batch
// again, as it was, before the next: both are read, in order.
func TestAProducersBatchesAfterOneThatFailedAreRead(t *testing.T) {
	c := startCluster(t)
	cl := connect(t, c)
	p := cl.Producer("raw.gap", "w")
	p.Send(0, []byte("lost"), []byte("x"))
	// (its outcome unknown at its deadline, 30 s: a context bounds only the wait)
	if err := p.Sync(context.Background()); err == nil {
		t.Fatal("no node is up")
	}
	for i := range 3 {
		c.start(t, i, nil)
	}
	p.Send(1, []byte("after"), []byte("y"))
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, err := cl.Consumer(context.Background(), "raw.gap", "reader", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, context.Background(), r, 4096)); len(got) != 2 {
		t.Fatalf("want x then y: %v", got)
	}
}

func connect(t *testing.T, c *cluster) *Client {
	cl, err := Connect(c.addrs, c.token)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	return cl
}

func drain(t *testing.T, ctx context.Context, r *Consumer, maxBytes uint32) []Event {
	var got []Event
	for {
		evs, err := r.Poll(ctx, maxBytes)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) == 0 {
			return got
		}
		got = append(got, evs...)
	}
}

func payloads(evs []Event) []string {
	var s []string
	for _, e := range evs {
		s = append(s, string(e.Payload))
	}
	return s
}

func numbered(n int) []string {
	var s []string
	for i := range n {
		s = append(s, fmt.Sprintf("t%d", i))
	}
	return s
}

func TestReplicasPublishTheSameEventsAndAReaderSeesEachOnceInWriterOrder(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	a := cl.Producer("raw.trades.x", "producer-a")
	b := cl.Producer("raw.trades.x", "producer-b")
	b.SetCompression(false) // the broker takes both batch formats
	for i := range 50 {
		id := fmt.Sprintf("trade-%d", i)
		a.Send(uint64(i), []byte(id), []byte(fmt.Sprintf("t%d", i)))
		b.Send(uint64(i), []byte(id), []byte(fmt.Sprintf("t%d", i)))
		if i%10 == 9 {
			if err := a.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := b.Sync(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	r, err := cl.Consumer(ctx, "raw.trades.x", "archiver", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, r, 4096)
	seen := map[string]bool{}
	for _, p := range payloads(got) {
		seen[p] = true
	}
	if len(seen) != 50 || len(got) != 50 {
		t.Fatalf("want every event once: %d distinct of %d: %v", len(seen), len(got), payloads(got))
	}
	for _, w := range []string{"producer-a", "producer-b"} {
		last := int64(-1)
		for _, e := range got {
			if e.Writer == w {
				if int64(e.Seq) <= last {
					t.Fatalf("%s out of order at seq %d", w, e.Seq)
				}
				last = int64(e.Seq)
			}
		}
	}
}

// Replica b's copy of a's event is a batch dedup emptied; a reader in small steps reaches it,
// and an empty poll there would read as caught up before b's next event.
func TestAPollIsEmptyOnlyWhenCaughtUpEvenPastABatchDedupEmptied(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	a, b := cl.Producer("s", "a"), cl.Producer("s", "b")
	for _, s := range []struct {
		p       *Producer
		id, val string
	}{{a, "id0", "t0"}, {b, "id0", "t0"}, {b, "id1", "t1"}} {
		s.p.Send(1, []byte(s.id), []byte(s.val))
		if err := s.p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r, err := cl.Consumer(ctx, "s", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, ctx, r, 1)); fmt.Sprint(got) != "[t0 t1]" {
		t.Fatalf("got %v", got)
	}
}

func TestACommittedPositionResumesOnAnotherNode(t *testing.T) {
	c := startCluster(t, 1, 2) // node 0 is down: every client fails over
	ctx := context.Background()
	cl := connect(t, c)
	p := cl.Producer("raw.trades.x", "producer-a")
	for i := range 40 {
		p.Send(uint64(i), []byte(fmt.Sprintf("id%d", i)), []byte(fmt.Sprintf("t%d", i)))
		if i%5 == 4 {
			if err := p.Sync(ctx); err != nil { // batches of 5: the read unit
				t.Fatal(err)
			}
		}
	}
	r, err := cl.Consumer(ctx, "raw.trades.x", "archiver", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	first, err := r.Poll(ctx, 300)
	if err != nil || len(first) == 0 || len(first) >= 40 {
		t.Fatalf("first poll: %d events, %v", len(first), err)
	}
	if err := r.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// the node that took the commit dies; a new archiver resumes through the other one
	// (the commit is acknowledged on 2 copies: both live nodes)
	c.kill(r.node)
	cl2 := connect(t, c)
	r2, err := cl2.Consumer(ctx, "raw.trades.x", "archiver", Committed(Beginning()))
	if err != nil {
		t.Fatal(err)
	}
	// (node 0 back, empty: a read is caught up only when two of the three nodes say so, any
	// two holding a copy of every acked batch; the one left alone cannot say)
	c.start(t, 0, func(cfg map[string]any) { cfg["repair_interval_ms"] = 3_600_000 })
	rest := drain(t, ctx, r2, 1<<20)
	all := append(payloads(first), payloads(rest)...)
	if fmt.Sprint(all) != fmt.Sprint(numbered(40)) {
		t.Fatalf("lost or repeated events: %v", all)
	}
	// an archiver keeps its own cursor in its checkpoint and resumes from it
	r3 := cl2.ConsumerAt("raw.trades.x", r.Cursor())
	if got := payloads(drain(t, ctx, r3, 1<<20)); fmt.Sprint(got) != fmt.Sprint(payloads(rest)) {
		t.Fatalf("from a kept cursor: %v", got)
	}
}

func TestANewGroupStartsAtATime(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	p := cl.Producer("raw.trades.x", "producer-a")
	p.Send(1, []byte("old"), []byte("old"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	since := uint64(time.Now().UnixMilli())
	p.Send(2, []byte("new"), []byte("new"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := cl.Consumer(ctx, "raw.trades.x", "seeded", Committed(AtTime(since)))
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, ctx, r, 1<<20)); fmt.Sprint(got) != "[new]" {
		t.Fatalf("from %d: %v", since, got)
	}
}

// Latest is served by the Rust node from the batches it decompressed itself, so this is also
// the round trip of a Go-compressed block (with lz4 matches) through Rust.
func TestLatestOnACompactedStream(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	s := cl.Producer("state", "collector")
	v2 := strings.Repeat("v2-", 100)
	s.Put(1, []byte("k1"), []byte("v1"))
	s.Put(2, []byte("k1"), []byte(v2))
	s.Put(3, []byte("k2"), []byte("w"))
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	es, err := cl.Latest(ctx, "state")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, e := range es {
		got[string(e.Key)] = string(e.Value)
	}
	if len(es) != 2 || got["k1"] != v2 || got["k2"] != "w" {
		t.Fatalf("latest: %v", got)
	}
}

// A stream whose producers and readers try node `i` first.
func streamOn(t *testing.T, cl *Client, i int) string {
	for n := range 1000 {
		s := fmt.Sprintf("s%d", n)
		if cl.preferred(s) == i {
			return s
		}
	}
	t.Fatal("no stream prefers node", i)
	return ""
}

// Why: a node just started on an empty disk, before repair, answers a read with nothing
// (the codebase audit of 2026-11-27, finding 3). The reader took that for the end, and a
// drain stopped short of an event the other nodes held, acknowledged. An empty page is the
// end only when none of the stream's nodes has more: as the Rust reader does.
func TestAnEmptyPageFromANodeThatIsBehindIsNotTheEnd(t *testing.T) {
	c := startCluster(t, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	stream := streamOn(t, cl, 0)
	p := cl.Producer(stream, "w")
	p.Send(1, []byte("id"), []byte("acknowledged"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	// node 0 is back, empty, and repairs only in an hour
	c.start(t, 0, func(cfg map[string]any) { cfg["repair_interval_ms"] = 3_600_000 })
	r, err := cl.Consumer(ctx, stream, "", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, r, 1<<20)
	if len(got) != 1 || string(got[0].Payload) != "acknowledged" {
		t.Fatalf("read %d events: %+v", len(got), got)
	}
}

// Why: an acknowledged batch is on 2 of 3 nodes. A poll that heard nothing from the node it
// asked and no answer from the other two took the one empty answer for the end, as Client.end
// would not (it needs any n - copies + 1 nodes, EndCoversAcked): an acked event read by no
// reader, and a fork's look at a stream it would take over, with a writer's events on it, saw
// nothing there and took it over (owned_test's ForkExists, CI on an earlier change). It is not caught up:
// the poll says too few of the stream's nodes answered.
func TestAPollIsCaughtUpOnlyWhenEnoughOfTheStreamsNodesAnswered(t *testing.T) {
	c := startCluster(t, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	stream := streamOn(t, cl, 0)
	p := cl.Producer(stream, "w")
	p.Send(1, []byte("id"), []byte("acknowledged"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	// node 0 is back, empty, and repairs only in an hour; the two that hold it go
	c.start(t, 0, func(cfg map[string]any) { cfg["repair_interval_ms"] = 3_600_000 })
	c.kill(1)
	c.kill(2)
	r := cl.ConsumerAt(stream, Cursor{})
	evs, err := r.Poll(ctx, 1<<20)
	if err == nil || !strings.Contains(err.Error(), "answered") {
		t.Fatalf("caught up with an acked event unread: %d events, %v", len(evs), err)
	}
}

// Why: a writer that starts again begins a log of a new epoch, and a reader's cursor names
// every log it read: past a node's cap of them (MAX_CURSOR_LOGS) every read was refused
//. A reader folds the epochs every node fences, as the Rust reader does: the
// cursor keeps a mark and the logs not read to their end, and reads on from it.
func TestAReaderFoldsTheEpochsOfAWriterThatStartedAgain(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	stream := "restarts"
	// (on every node before Sync returns: a node fences an epoch once it holds a later one, and
	// one that has not yet taken the newest start's batch, an ack's 2 copies of 3 aside, keeps
	// the start before it open, unfolded; the fold is right to leave it)
	start := func() *Producer {
		p := cl.Producer(stream, "w")
		p.copies = 3
		return p
	}
	for i := range 20 {
		p := start()
		p.Send(uint64(i), []byte(fmt.Sprint(i)), []byte(fmt.Sprint(i)))
		if err := p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Millisecond) // (a new epoch: the clock's)
	}
	r := cl.ConsumerAt(stream, Cursor{})
	if got := drain(t, ctx, r, 1<<20); len(got) != 20 {
		t.Fatalf("read %d of 20", len(got))
	}
	if n := len(r.Cursor()); n != 20 {
		t.Fatalf("a cursor of %d logs before the fold", n)
	}
	if err := r.fold(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(r.Cursor()); n > 2 {
		t.Fatalf("a cursor of %d logs after the fold: %v", n, r.Cursor())
	}
	// it reads on: nothing of the folded epochs again, and the writer's next start
	p := start()
	p.Send(20, []byte("20"), []byte("20"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	again := cl.ConsumerAt(stream, r.Cursor())
	got := drain(t, ctx, again, 1<<20)
	if len(got) != 1 || string(got[0].Payload) != "20" {
		t.Fatalf("read on from the fold: %+v", got)
	}
	// a cursor kept that long (a group's, a checkpoint's) is folded before it is read from
	long := r.Cursor()
	for e := range uint64(foldAt) {
		long[Log{"w", 1 + e}] = 0 // (epochs no node holds: at their end)
	}
	late := cl.ConsumerAt(stream, long)
	if got := drain(t, ctx, late, 1<<20); len(got) != 1 || string(got[0].Payload) != "20" {
		t.Fatalf("read from a long cursor: %+v", got)
	}
	if n := len(late.Cursor()); n > 2 {
		t.Fatalf("a cursor of %d logs after a poll", n)
	}
}

// One feed follows a set of streams: its answers say its set, it gets each member's
// events, and when the node it is on is killed it ends, and opened again with its set on
// another node it goes on.
func TestAFollowOfSeveralStreamsGoesOnWhenItsNodeIsKilled(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	streams := []string{"follow.a", "follow.b"}
	next := func(f *Follow) ([]Event, *Changed) {
		evs, ch, err := f.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return evs, ch
	}
	open := func(set []string) *Follow {
		f, err := cl.Follow(ctx, set)
		if err != nil {
			t.Fatal(err)
		}
		for strings.Join(f.Members(), ",") != strings.Join(set, ",") {
			if evs, _ := next(f); evs != nil {
				t.Fatalf("a batch before its member's answer: %v", evs)
			}
		}
		return f
	}
	f := open(streams)
	send := func(stream, payload string) {
		p := cl.Producer(stream, "w")
		p.Send(1, nil, []byte(payload))
		if err := p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	got := func(f *Follow, n int) map[string]string {
		seen := map[string]string{}
		for len(seen) < n {
			evs, _ := next(f)
			for _, e := range evs {
				seen[e.Stream] = string(e.Payload)
			}
		}
		return seen
	}
	send("follow.a", "a0")
	send("follow.b", "b0")
	if g := got(f, 2); g["follow.a"] != "a0" || g["follow.b"] != "b0" {
		t.Fatalf("got %v", g)
	}
	if err := f.Change(nil, []string{"follow.a"}); err != nil {
		t.Fatal(err)
	}
	for strings.Join(f.Members(), ",") != "follow.b" {
		next(f)
	}
	// its node killed: the feed ends; opened again with its set, it goes on
	c.kill(cl.preferred("follow.a"))
	if _, _, err := f.Next(ctx); err == nil {
		t.Fatal("the feed went on past its node")
	}
	f = open(f.Members())
	defer f.Close()
	send("follow.b", "b1")
	// a feed opened again is live from its new node's now: it gives what lands there after it
	// opened, b0 too if repair brings it there late (1 run in 10, a node of the two copies
	// killed), and nothing it did not take
	for g := got(f, 1); g["follow.b"] != "b1"; g = got(f, 1) {
		if g["follow.b"] != "b0" {
			t.Fatalf("got %v", g)
		}
	}
}

// Why: a test skips only for the Community node's refusal of a cluster, and only on the run that
// asks for the Community node (FIBER_EDITION=community): elsewhere that refusal is an Enterprise
// binary that lost its edition, a failure. Its other refusals (write caching, an archive,
// --tenant) are a failure on any run.
func TestOnlyTheClusterRefusalSkipsAndOnlyOnTheCommunityRun(t *testing.T) {
	nodes := "Error: --nodes 3 needs the Enterprise edition: a Community node runs alone with one copy\n"
	if err := communityRefusal(nodes, true); !errors.Is(err, errCommunity) {
		t.Fatalf("the cluster refusal on the Community run: %v", err)
	}
	if err := communityRefusal(nodes, false); err != nil {
		t.Fatalf("the cluster refusal elsewhere is a failure, not a skip: %v", err)
	}
	for _, other := range []string{
		"Error: --tenant needs the Enterprise edition: a Community node runs alone with one copy",
		"Error: archive needs the Enterprise edition: a Community node keeps no off-site archive yet",
		"Error: bind: address in use",
	} {
		if err := communityRefusal(other, true); err != nil {
			t.Fatalf("%q read as the cluster refusal: %v", other, err)
		}
	}
}

// A cluster whose nodes serve TLS is written to and read at its tls:// addresses, the nodes'
// certificate checked against the CA the client is given.
func TestAClusterOverTLSIsWrittenAndRead(t *testing.T) {
	c := startCluster(t)
	ca, cert, key, pool := testCerts(t)
	at := func(name string, b []byte) string {
		p := filepath.Join(c.dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	tlsCfg := map[string]any{"cert": at("node.pem", cert), "key": at("node.key", key), "ca": at("ca.pem", ca)}
	for i := range c.addrs {
		c.start(t, i, func(cfg map[string]any) {
			cfg["tls"] = tlsCfg
			for _, p := range cfg["peers"].([]any) {
				peer := p.(map[string]any)
				peer["addr"] = strings.Replace(peer["addr"].(string), "tcp://", "tls://", 1)
			}
		})
	}
	for i := range c.addrs {
		c.addrs[i] = strings.Replace(c.addrs[i], "tcp://", "tls://", 1)
	}
	cl := connect(t, c)
	cl.TLS = &tls.Config{RootCAs: pool}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := cl.Producer("tls-s", "w")
	for _, e := range numbered(10) {
		p.Send(1, nil, []byte(e))
	}
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := cl.Consumer(ctx, "tls-s", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, ctx, r, 1<<20)); strings.Join(got, ",") != strings.Join(numbered(10), ",") {
		t.Fatalf("%v", got)
	}
}
