package precog

// The owner's tests, as clients/rust/src/owned.rs's props: the copy a takeover takes, the log
// it makes of it, and its answers from fake nodes over TCP.

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Why: figure 8 (the model's `MC_owned_last_entry_rank`): a copy that took a newer owner's log
// outranks one whose last entry is of a middle owner, whatever their lengths; between copies
// of one owner's log, the longer wins.
func TestTheBestCopyIsOfTheNewestOwnerThenTheLongest(t *testing.T) {
	a := nodeCopy{0, [][2]uint64{{1, 0}, {3, 1}}, 1}
	b := nodeCopy{1, [][2]uint64{{2, 0}}, 2}
	if got := best([]nodeCopy{a, b}); got.node != 0 {
		t.Fatalf("took node %d", got.node)
	}
	c := nodeCopy{2, [][2]uint64{{1, 0}, {3, 1}}, 3}
	if got := best([]nodeCopy{a, b, c}); got.node != 2 {
		t.Fatalf("took node %d", got.node)
	}
	if best(nil) != nil {
		t.Fatal("a copy of none")
	}
}

// Why: the owner's log is the copy's as far as the copy holds it, then its own: a run past
// where the copy holds is a loser's, and would put its entries on the log.
func TestTheLogTakenIsCutWhereTheCopyHoldsIt(t *testing.T) {
	eq := func(got, want [][2]uint64) {
		t.Helper()
		g, _ := json.Marshal(got)
		w, _ := json.Marshal(want)
		if string(g) != string(w) {
			t.Fatalf("%s, want %s", g, w)
		}
	}
	eq(runs(nodeCopy{0, [][2]uint64{{1, 0}, {2, 4}}, 3}, 5), [][2]uint64{{1, 0}, {5, 3}})
	eq(runs(nodeCopy{0, [][2]uint64{{1, 0}, {2, 4}}, 6}, 5), [][2]uint64{{1, 0}, {2, 4}, {5, 6}})
	eq(runs(nodeCopy{}, 5), [][2]uint64{{5, 0}})
	log := [][2]uint64{{1, 0}, {2, 4}, {5, 6}}
	if e, end := runOf(log, 4); e != 2 || end != 6 {
		t.Fatalf("run of 4: %d, %d", e, end)
	}
	if e, end := runOf(log, 9); e != 5 || end != ^uint64(0) {
		t.Fatalf("run of 9: %d, %d", e, end)
	}
}

// Why: a node's refusal is serde's (`{"fenced":9}`, `{"deleted":7}`, `"malformed"`), and of
// several the agent is told the one that decides: a delete before a fence, the newer epoch of
// two, as the Rust owner's `refused`.
func TestARefusalReadsAsTheNodeSaysItAndTheDecidingOneIsTold(t *testing.T) {
	var r controlResp
	body := `{"op":"copy","fence":9,"log":[[1,0]],"held":3,"refused":{"fenced":9}}`
	if err := json.Unmarshal([]byte(body), &r); err != nil || r.Refused == nil ||
		*r.Refused != (Refused{RefusedFenced, 9}) || r.Held != 3 || r.Log[0] != [2]uint64{1, 0} {
		t.Fatalf("%v %+v", err, r)
	}
	for in, want := range map[string]Refused{
		`{"deleted":7}`: {RefusedDeleted, 7},
		`"malformed"`:   {RefusedMalformed, 0},
	} {
		var got Refused
		if err := json.Unmarshal([]byte(in), &got); err != nil || got != want {
			t.Fatalf("%s: %v %+v", in, err, got)
		}
	}
	for _, in := range []string{`{}`, `{"fenced":1,"deleted":2}`, `{"other":1}`, `"fenced"`, `7`} {
		var got Refused
		if err := json.Unmarshal([]byte(in), &got); err == nil {
			t.Fatalf("%s read as %+v", in, got)
		}
	}
	err := refused([]*Refused{{RefusedFenced, 9}, {RefusedDeleted, 3}, {RefusedMalformed, 0}, {RefusedDeleted, 5}}, 1, 2)
	var got *Refused
	if !errors.As(err, &got) || *got != (Refused{RefusedDeleted, 5}) {
		t.Fatalf("%v", err)
	}
	if !strings.Contains(err.Error(), "1 of the 2 nodes needed") {
		t.Fatal(err)
	}
	if err := refused(nil, 0, 2); errors.As(err, &got) {
		t.Fatalf("a refusal of none: %v", err)
	}
}

// fakeOwned is a node over TCP (clients/rust's props `fake`): it answers a hello with the peer
// protocol, `Nodes` with
// `members` members, and every other control request as `answer` says, given its JSON.
func fakeOwned(t *testing.T, members int, answer func(req map[string]json.RawMessage) (byte, []byte)) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					var hdr [13]byte
					if _, err := io.ReadFull(r, hdr[:]); err != nil {
						return
					}
					body := make([]byte, binary.LittleEndian.Uint32(hdr[:])-9)
					if _, err := io.ReadFull(r, body); err != nil {
						return
					}
					kind, out := byte(kindAck), []byte(nil)
					if hdr[4] == kindHello {
						// (with the protocol: a node that says less is refused)
						out = binary.LittleEndian.AppendUint32(nil, peerProtocol)
					}
					if hdr[4] == kindControl {
						var req map[string]json.RawMessage
						_ = json.Unmarshal(body, &req)
						if string(req["op"]) == `"nodes"` {
							nodes := make([]member, members)
							out, _ = json.Marshal(map[string]any{"op": "nodes", "nodes": nodes})
							kind = kindControlResp
						} else {
							kind, out = answer(req)
						}
					}
					f := encodeFrame(kind, 0, out)
					copy(f[5:13], hdr[5:13])
					if _, err := c.Write(f); err != nil {
						return
					}
				}
			}()
		}
	}()
	return "tcp://" + l.Addr().String()
}

func ownedClient(t *testing.T, addrs ...string) *Client {
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	return cl
}

// Why: a door that refuses an owner (the gateway: through it an owner would count one node's
// promise as a majority's) must reach the agent as that refusal, not as nodes that did not
// answer, which it would wait out and take over again.
func TestARefusedTakeoverIsSaidAsTheRefusal(t *testing.T) {
	door := fakeOwned(t, 1, func(map[string]json.RawMessage) (byte, []byte) {
		return kindError, []byte("forbidden: an owned stream, through the gateway")
	})
	_, err := ownedClient(t, door).Own(context.Background(), "acme/s")
	if err == nil || !strings.Contains(err.Error(), "forbidden: an owned stream") {
		t.Fatalf("%v", err)
	}
}

// Why: only a refusal of the request ends a takeover at once: a node that fails to answer
// otherwise is passed over, and a copy's answer is counted (here a newer owner's fence, which
// the agent is told as a Refused of kind fenced).
func TestANodeThatFailsIsPassedOverAndACopysAnswerCounted(t *testing.T) {
	down := fakeOwned(t, 1, func(map[string]json.RawMessage) (byte, []byte) {
		return kindError, []byte("node shutting down")
	})
	fenced := fakeOwned(t, 1, func(map[string]json.RawMessage) (byte, []byte) {
		return kindControlResp, []byte(`{"op":"copy","fence":9,"log":[],"held":0,"refused":{"fenced":9}}`)
	})
	_, err := ownedClient(t, down, fenced).Own(context.Background(), "acme/s")
	var r *Refused
	if !errors.As(err, &r) || *r != (Refused{RefusedFenced, 9}) {
		t.Fatalf("%v", err)
	}
}

// acceptor is a fake node that takes every owner's log and batch (a node with nothing to
// refuse), and keeps what each request said acknowledged.
type acceptor struct {
	mu      sync.Mutex
	held    uint64
	batches [][]byte
	acked   []uint64
	gone    []uint64
	bad     []string
}

func (a *acceptor) answer(req map[string]json.RawMessage) (byte, []byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if string(req["op"]) == `"fetch_log"` {
		var f struct {
			FromSeq uint64 `json:"from_seq"`
		}
		_ = json.Unmarshal([]byte(`{"from_seq":`+string(req["from_seq"])+`}`), &f)
		var out []byte
		for _, b := range a.batches {
			if p, _ := parseBatch(b); p.end > f.FromSeq {
				out = binary.LittleEndian.AppendUint32(out, uint32(len(b)))
				out = append(out, b...)
			}
		}
		return kindBatches, out
	}
	if string(req["op"]) == `"own"` {
		var acked uint64
		_ = json.Unmarshal(req["acked"], &acked) // (absent: 0, as serde's default)
		a.acked = append(a.acked, acked)
		var gone uint64
		if json.Unmarshal(req["gone"], &gone) == nil {
			a.gone = append(a.gone, gone)
			a.held = max(a.held, gone)
		}
		if b, ok := req["batch"]; ok {
			var bytes []byte
			var nums []uint16 // (an array of numbers, not base64)
			if err := json.Unmarshal(b, &nums); err != nil {
				a.bad = append(a.bad, string(b))
			}
			for _, n := range nums {
				bytes = append(bytes, byte(n))
			}
			p, err := parseBatch(bytes)
			if err != nil || p.log.Writer != ownerWriter || p.first != a.held {
				a.bad = append(a.bad, string(b))
			} else {
				a.held = p.end
				a.batches = append(a.batches, bytes)
			}
		}
	}
	out, _ := json.Marshal(map[string]any{"op": "copy", "fence": 1, "log": json.RawMessage(req["log"]), "held": a.held})
	if req["log"] == nil {
		out, _ = json.Marshal(map[string]any{"op": "copy", "fence": 1, "log": [][2]uint64{}, "held": a.held})
	}
	return kindControlResp, out
}

// last is the most the node was told acknowledged, as a node keeps it (`Copy::mark`, the
// greatest): each append's tell goes out on its own, and an earlier one can come last.
func (a *acceptor) last() (uint64, int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	most := uint64(0)
	for _, n := range a.acked {
		most = max(most, n)
	}
	return most, len(a.bad)
}

// Why: a node down while the others' retention took what it lacks can be brought up from no
// node (the model's `CatchUp`), and a takeover that needs it never finishes: the owner tells it
// where retention left the log at the node it fetches from (`Control::Own`'s `gone`), and sends
// it the rest.
func TestANodeBehindIsToldWhatTheSourcesRetentionTook(t *testing.T) {
	batch := func(seq uint64) []byte {
		b, err := encodeBatch(logID{"acme/s", ownerWriter, 1}, seq, []pending{{time: seq, payload: []byte("e")}}, false)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// held the log to 5, and retention took all below 3
	trimmed := func(req map[string]json.RawMessage) (byte, []byte) {
		if string(req["op"]) == `"fetch_log"` {
			var out []byte
			for _, b := range [][]byte{batch(3), batch(4)} {
				out = binary.LittleEndian.AppendUint32(out, uint32(len(b)))
				out = append(out, b...)
			}
			return kindBatches, out
		}
		return kindControlResp, []byte(`{"op":"copy","fence":2,"log":[[1,0]],"held":5}`)
	}
	behind := &acceptor{}
	cl := ownedClient(t, fakeOwned(t, 3, trimmed), fakeOwned(t, 3, trimmed), fakeOwned(t, 3, behind.answer))
	o, err := cl.Takeover(context.Background(), "acme/s", 2)
	if err != nil || o.Len() != 5 {
		t.Fatalf("%v", err)
	}
	behind.mu.Lock()
	defer behind.mu.Unlock()
	if behind.held != 5 || len(behind.bad) > 0 || !slices.Contains(behind.gone, 3) {
		t.Fatalf("held %d, told gone %v, bad %v", behind.held, behind.gone, behind.bad)
	}
}

// Why: the owner tells the nodes how much of its log it knows acknowledged (`Control::Own`'s
// `acked`, #468) after each append it acknowledged, even when it then goes idle: a node serves
// readers only that far, so an owner that said nothing would leave its last append unread.
func TestAnOwnerTellsTheNodesWhatItKnowsAcknowledged(t *testing.T) {
	nodes := []*acceptor{{}, {}, {}}
	var addrs []string
	for _, n := range nodes {
		addrs = append(addrs, fakeOwned(t, 3, n.answer))
	}
	ctx := context.Background()
	o, err := ownedClient(t, addrs...).Own(ctx, "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint64{0, 2} {
		seq, err := o.Append(ctx, []OwnedEvent{{1, []byte("a")}, {2, []byte("b")}})
		if err != nil || seq != want {
			t.Fatalf("append: %d %v", seq, err)
		}
	}
	if o.Len() != 4 {
		t.Fatalf("len %d", o.Len())
	}
	deadline := time.Now().Add(5 * time.Second)
	for i, n := range nodes {
		for {
			acked, bad := n.last()
			if bad > 0 {
				t.Fatalf("node %d took a damaged batch: %v", i, n.bad)
			}
			if acked == 4 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d was last told %d acknowledged", i, acked)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// Why: an append whose outcome is not known (no majority answered) leaves the owner unable to
// say what the log holds, so it takes no other append until it takes over again.
func TestAnAppendWithoutAMajorityPoisonsTheOwner(t *testing.T) {
	ok := &acceptor{}
	var up atomic.Bool
	up.Store(true)
	flaky := &acceptor{}
	addrs := []string{fakeOwned(t, 2, ok.answer), fakeOwned(t, 2, func(req map[string]json.RawMessage) (byte, []byte) {
		if !up.Load() {
			return kindError, []byte("node shutting down")
		}
		return flaky.answer(req)
	})}
	ctx := context.Background()
	o, err := ownedClient(t, addrs...).Own(ctx, "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	up.Store(false)
	if _, err := o.Append(ctx, []OwnedEvent{{1, []byte("a")}}); err == nil {
		t.Fatal("acknowledged on 1 of 2")
	}
	up.Store(true)
	if _, err := o.Append(ctx, []OwnedEvent{{1, []byte("a")}}); err == nil || !strings.Contains(err.Error(), "take over again") {
		t.Fatalf("%v", err)
	}
}

// Against real nodes (needs precog-node, as integration_test.go): an owner numbers its events
// densely; one that takes over with a node down holds every acknowledged event at its number,
// and the owner it superseded, still running, is refused at its next batch as fenced; a third,
// with the node that was down back behind and another down, holds them all too.
func TestATakeoverHoldsEveryAcknowledgedEventAndFencesTheOwnerItSupersedes(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	events := func(from, n int) []OwnedEvent {
		var es []OwnedEvent
		for i := from; i < from+n; i++ {
			es = append(es, OwnedEvent{uint64(i), []byte(fmt.Sprint("e", i))})
		}
		return es
	}
	reads := func(o *Owner, n int) {
		t.Helper()
		got, err := o.Read(ctx, 0, 1<<20)
		if err != nil || len(got) != n {
			t.Fatalf("read %d of %d: %v", len(got), n, err)
		}
		for i, e := range got {
			if e.Seq != uint64(i) || string(e.Payload) != fmt.Sprint("e", i) {
				t.Fatalf("event %d: seq %d %q", i, e.Seq, e.Payload)
			}
		}
	}
	first, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, from := range []int{0, 5} {
		if seq, err := first.Append(ctx, events(from, 5)); err != nil || seq != uint64(from) {
			t.Fatalf("first's append at %d: %d %v", from, seq, err)
		}
	}
	c.kill(1)
	second, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	if second.Len() != 10 || second.Epoch() <= first.Epoch() {
		t.Fatalf("second at %d, epoch %d after %d", second.Len(), second.Epoch(), first.Epoch())
	}
	var r *Refused
	if _, err := first.Append(ctx, events(10, 1)); !errors.As(err, &r) || r.Kind != RefusedFenced || r.Epoch != second.Epoch() {
		t.Fatalf("the superseded owner's append: %v", err)
	}
	if seq, err := second.Append(ctx, events(10, 5)); err != nil || seq != 10 {
		t.Fatalf("second's append: %d %v", seq, err)
	}
	reads(second, 15)
	c.start(t, 1, nil)
	c.kill(2)
	third, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	reads(third, 15)
	if seq, err := third.Append(ctx, events(15, 1)); err != nil || seq != 15 {
		t.Fatalf("third's append: %d %v", seq, err)
	}
	reads(third, 16)
}

// Why: an owner's fetch, for its reads and for a node it catches up, ends where its log is
// acknowledged (Rust's a_fetch_ends_where_the_log_is_acknowledged): its own run has no end, so
// an append whose outcome is unknown, held on a node, would otherwise be read past Len and
// handed to a node behind.
func TestAFetchEndsWhereTheLogIsAcknowledged(t *testing.T) {
	log := [][2]uint64{{1, 0}, {2, 4}, {5, 6}}
	for _, c := range []struct{ len, seq, epoch, end uint64 }{
		{9, 2, 1, 4}, // an earlier run ends at the next run's start
		{9, 4, 2, 6},
		{9, 6, 5, 9}, // the owner's own run, at len
		{6, 4, 2, 6},
		{5, 4, 2, 5}, // len inside an earlier run
	} {
		if e, end := fetchBound(log, c.len, c.seq); e != c.epoch || end != c.end {
			t.Fatalf("len %d seq %d: %d, %d", c.len, c.seq, e, end)
		}
	}
}

// Why: a poisoned owner's append, held on one node but acknowledged by no majority, is not
// read: Read ends at Len.
func TestAPoisonedOwnersUnacknowledgedBatchIsNotRead(t *testing.T) {
	ok, flaky := &acceptor{}, &acceptor{}
	var up atomic.Bool
	up.Store(true)
	addrs := []string{fakeOwned(t, 2, ok.answer), fakeOwned(t, 2, func(req map[string]json.RawMessage) (byte, []byte) {
		if !up.Load() {
			return kindError, []byte("node shutting down")
		}
		return flaky.answer(req)
	})}
	ctx := context.Background()
	o, err := ownedClient(t, addrs...).Own(ctx, "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Append(ctx, []OwnedEvent{{1, []byte("acked")}}); err != nil {
		t.Fatal(err)
	}
	up.Store(false)
	if _, err := o.Append(ctx, []OwnedEvent{{2, []byte("unknown")}}); err == nil {
		t.Fatal("acknowledged on 1 of 2")
	}
	got, err := o.Read(ctx, 0, 1<<20)
	if err != nil || len(got) != 1 || string(got[0].Payload) != "acked" {
		t.Fatalf("read %d events: %v", len(got), err)
	}
}

// Why: a fork (Rust's owned::fork, docs/OWNED-AND-FORKS.md F2-0) reads as the stream's first
// `at` events, times and bytes alike, then its fork event naming the stream and `at`, then the
// fork's own events. A fork cut short (its stream holds a prefix of the copy and no fork event)
// goes on from where it got to when asked again, and one asked again once it finished finds its
// stream whole and takes nothing over. A fork at another point, past the stream's end, of a
// plain stream or to one, is refused before anything is taken over.
func TestAForkReadsAsTheStreamsFirstEventsAndACutShortForkGoesOn(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	cl := connect(t, c)
	events := func(from, n int) []OwnedEvent {
		var es []OwnedEvent
		for i := from; i < from+n; i++ {
			es = append(es, OwnedEvent{uint64(100 + i), []byte(fmt.Sprint("e", i))})
		}
		return es
	}
	a, err := cl.Own(ctx, "acme/a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, events(0, 5)); err != nil {
		t.Fatal(err)
	}
	// cut short: B holds A's first two events and no fork event
	cut, err := cl.Own(ctx, "acme/b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cut.Append(ctx, events(0, 2)); err != nil {
		t.Fatal(err)
	}
	b, err := cl.Fork(ctx, "acme/a", 3, "acme/b")
	if err != nil || b == nil || b.Len() != 4 || b.Epoch() <= cut.Epoch() {
		t.Fatalf("the fork: %+v %v", b, err)
	}
	if _, err := b.Append(ctx, []OwnedEvent{{200, []byte("mine")}}); err != nil {
		t.Fatal(err)
	}
	if again, err := cl.Fork(ctx, "acme/a", 3, "acme/b"); err != nil || again != nil {
		t.Fatalf("asked again once whole: %+v %v", again, err)
	}
	got := drain(t, ctx, cl.ConsumerAt("acme/b", Cursor{}), 1<<20)
	want := []string{"e0", "e1", "e2", `{"at":3,"from":"acme/a","type":"fork"}`, "mine"}
	if !slices.Equal(payloads(got), want) {
		t.Fatalf("read %q", payloads(got))
	}
	for i := range 3 {
		if got[i].Seq != uint64(i) || got[i].EventTimeUs != uint64(100+i) {
			t.Fatalf("event %d: seq %d time %d", i, got[i].Seq, got[i].EventTimeUs)
		}
	}
	p := cl.Producer("acme/plain", "w")
	p.Send(1, nil, []byte("x"))
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for _, r := range []struct {
		from     string
		at       uint64
		to, kind string
		len      uint64
	}{
		{"acme/a", 2, "acme/b", ForkConflict, 0},
		{"acme/a", 9, "acme/c", ForkBeyondEnd, 5},
		{"acme/plain", 1, "acme/d", ForkNotOwned, 0},
		{"acme/a", 1, "acme/plain", ForkExists, 0},
	} {
		var f *ForkRefused
		if _, err := cl.Fork(ctx, r.from, r.at, r.to); !errors.As(err, &f) || f.Kind != r.kind || f.Len != r.len {
			t.Fatalf("fork %s at %d to %s: %v", r.from, r.at, r.to, err)
		}
	}
}

// Why: a door that refuses an owner (the gateway's frames, where tenants are) refuses a fork
// too, and the agent is told so at once.
func TestAForkThroughADoorThatRefusesOwnersIsSaidAsTheRefusal(t *testing.T) {
	door := fakeOwned(t, 1, func(map[string]json.RawMessage) (byte, []byte) {
		return kindError, []byte("forbidden: an owned stream, through the gateway")
	})
	_, err := ownedClient(t, door).Fork(context.Background(), "acme/a", 1, "bolt/b")
	if err == nil || !strings.Contains(err.Error(), "forbidden: an owned stream") {
		t.Fatalf("%v", err)
	}
}
