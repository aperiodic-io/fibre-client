package fiber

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
	"reflect"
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
	a := nodeCopy{0, [][2]uint64{{1, 0}, {3, 1}}, 1, nil}
	b := nodeCopy{1, [][2]uint64{{2, 0}}, 2, nil}
	if got := best([]nodeCopy{a, b}); got.node != 0 {
		t.Fatalf("took node %d", got.node)
	}
	c := nodeCopy{2, [][2]uint64{{1, 0}, {3, 1}}, 3, nil}
	if got := best([]nodeCopy{a, b, c}); got.node != 2 {
		t.Fatalf("took node %d", got.node)
	}
	if best(nil) != nil {
		t.Fatal("a copy of none")
	}
}

// Why: the model's MC_owned_split_unheld_rank (rule rank_held): a copy that took a newer
// owner's runs and holds less than their inherited prefix ranks by the run it holds to, below
// an older copy holding an acknowledged entry of that prefix; filled, it ranks by the newer run.
func TestACopyShortOfItsNewerRunRanksByTheRunItHoldsTo(t *testing.T) {
	short := nodeCopy{0, [][2]uint64{{1, 0}, {2, 2}}, 1, nil}
	older := nodeCopy{1, [][2]uint64{{1, 0}}, 2, nil}
	if got := best([]nodeCopy{short, older}); got.node != 1 {
		t.Fatalf("best is node %d", got.node)
	}
	filled := nodeCopy{2, [][2]uint64{{1, 0}, {2, 2}}, 2, nil}
	if got := best([]nodeCopy{short, older, filled}); got.node != 2 {
		t.Fatalf("best is node %d", got.node)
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
	eq(runs(nodeCopy{0, [][2]uint64{{1, 0}, {2, 4}}, 3, nil}, 5), [][2]uint64{{1, 0}, {5, 3}})
	eq(runs(nodeCopy{0, [][2]uint64{{1, 0}, {2, 4}}, 6, nil}, 5), [][2]uint64{{1, 0}, {2, 4}, {5, 6}})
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
// several the caller is told the one that decides: a delete before a fence, the newer epoch of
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
// promise as a majority's) must reach the caller as that refusal, not as nodes that did not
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
// the caller is told as a Refused of kind fenced).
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
	// the checkpoint its copy answers with, and the ones each request told it (F1-4)
	ckpt *uint64
	told []uint64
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
		var ckpt uint64
		if json.Unmarshal(req["ckpt"], &ckpt) == nil {
			a.told = append(a.told, ckpt)
		}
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
	out, _ := json.Marshal(map[string]any{"op": "copy", "fence": 1, "log": json.RawMessage(req["log"]), "held": a.held, "ckpt": a.ckpt})
	if req["log"] == nil {
		out, _ = json.Marshal(map[string]any{"op": "copy", "fence": 1, "log": [][2]uint64{}, "held": a.held, "ckpt": a.ckpt})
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
// `acked`) after each append it acknowledged, even when it then goes idle: a node serves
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

// slowTell is an acceptor whose answer to a request that carries no batch (an owner's tell)
// waits `wait` first.
func slowTell(a *acceptor, wait time.Duration) func(map[string]json.RawMessage) (byte, []byte) {
	return func(req map[string]json.RawMessage) (byte, []byte) {
		if _, batch := req["batch"]; string(req["op"]) == `"own"` && !batch {
			time.Sleep(wait)
		}
		return a.answer(req)
	}
}

// Why: a caller that reads its own appends through a consumer reads as far as the nodes were
// told the log is acknowledged, a tell an append sends in the background: Told waits for it,
// so the read needs no polling (Rust's Owner::told).
func TestToldReturnsOnceTheNodesAreTold(t *testing.T) {
	nodes := []*acceptor{{}, {}, {}}
	var addrs []string
	for _, n := range nodes {
		addrs = append(addrs, fakeOwned(t, 3, slowTell(n, 100*time.Millisecond)))
	}
	ctx := context.Background()
	o, err := ownedClient(t, addrs...).Own(ctx, "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Append(ctx, []OwnedEvent{{1, []byte("a")}, {2, []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if err := o.Told(ctx); err != nil {
		t.Fatal(err)
	}
	for i, n := range nodes {
		if acked, _ := n.last(); acked != 2 {
			t.Fatalf("node %d was told %d acknowledged when Told returned", i, acked)
		}
	}
}

// Why: Told is best effort: a node that does not answer (frozen) holds it up no longer than
// toldWait, and hears it with the owner's next request.
func TestToldWaitsForAFrozenNodeNoLongerThanItsBound(t *testing.T) {
	nodes := []*acceptor{{}, {}, {}}
	addrs := []string{fakeOwned(t, 3, nodes[0].answer), fakeOwned(t, 3, nodes[1].answer),
		fakeOwned(t, 3, slowTell(nodes[2], 10*time.Second))}
	ctx := context.Background()
	o, err := ownedClient(t, addrs...).Own(ctx, "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := o.Told(ctx); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < toldWait/2 || took > 2*toldWait {
		t.Fatalf("Told took %v (bound %v)", took, toldWait)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := o.Told(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Told of a cancelled ctx: %v", err)
	}
}

// Why: a claim resumes from the stream's latest checkpoint (F1-4): a takeover keeps the latest
// a copy hands it below its length (a node's is acknowledged), and tells the nodes it with every
// request (`Control::Own`'s `ckpt`, model rule `ckpt_acked`); its own checkpoint, once
// acknowledged, is then the one it tells and reads; a handoff left last is the last word.
func TestATakeoverKeepsTheLatestCheckpointAndTellsIt(t *testing.T) {
	at := func(k uint64) *uint64 { return &k }
	nodes := []*acceptor{{held: 3, ckpt: at(1)}, {held: 3, ckpt: at(2)}, {held: 3, ckpt: at(7)}}
	var addrs []string
	for _, n := range nodes {
		addrs = append(addrs, fakeOwned(t, 3, n.answer))
	}
	ctx := context.Background()
	o, err := ownedClient(t, addrs...).Takeover(ctx, "acme/s", 2)
	if k, ok := o.CheckpointSeq(); err != nil || !ok || k != 2 {
		t.Fatalf("checkpoint %d %v: %v", k, ok, err)
	}
	told := func(want uint64) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for i, n := range nodes {
			for {
				n.mu.Lock()
				ok := slices.Contains(n.told, want)
				n.mu.Unlock()
				if ok {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("node %d was never told checkpoint %d", i, want)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
	}
	told(2)
	seq, err := o.Checkpoint(ctx, 9, json.RawMessage(`{"s":1}`))
	if k, _ := o.CheckpointSeq(); err != nil || seq != 3 || k != 3 {
		t.Fatalf("checkpoint at %d (%v), the owner's %d", seq, err, k)
	}
	told(3)
	k, state, ok, err := o.ReadCheckpoint(ctx)
	if err != nil || !ok || k != 3 || string(state) != `{"s":1}` {
		t.Fatalf("read %d %s %v %v", k, state, ok, err)
	}
	if _, _, ok, err := o.LastHandoff(ctx); ok || err != nil {
		t.Fatalf("a checkpoint read as a handoff: %v", err)
	}
	h, err := o.Handoff(ctx, 10, "worker-b", "yours")
	if err != nil {
		t.Fatal(err)
	}
	seq, e, ok, err := o.LastHandoff(ctx)
	if want := (ControlEvent{Type: "handoff", FromEpoch: 2, To: "worker-b", Note: "yours"}); err != nil || !ok || seq != h || !reflect.DeepEqual(e, want) {
		t.Fatalf("last handoff %d %+v %v %v", seq, e, ok, err)
	}
}

// Why: an owned stream's control events are typed by their payload (F1-4), as the Rust SDK's
// ControlEvent: each reads as its type, a fork's as the fork event it always was, and one of
// another type or missing a field is no control event.
func TestAControlEventReadsAsItsTypeAndOtherEventsAsNone(t *testing.T) {
	for _, c := range []struct {
		payload string
		want    ControlEvent
		ok      bool
	}{
		{`{"state":{"n":[1]},"type":"checkpoint"}`, ControlEvent{Type: "checkpoint", State: json.RawMessage(`{"n":[1]}`)}, true},
		{`{"from":1733000000000000001,"note":"","to":"b","type":"handoff"}`, ControlEvent{Type: "handoff", FromEpoch: 1733000000000000001, To: "b"}, true},
		{string(forkEvent("acme/a", 3)), ControlEvent{Type: "fork", From: "acme/a", At: 3}, true},
		{`{"type":"checkpoints","state":1}`, ControlEvent{}, false},
		{`{"type":"handoff","to":"b","note":""}`, ControlEvent{}, false},
		{`{"type":"fork","from":1,"at":1}`, ControlEvent{}, false},
		{`[1]`, ControlEvent{}, false},
		{"text", ControlEvent{}, false},
	} {
		got, ok := ParseControlEvent([]byte(c.payload))
		if ok != c.ok || (ok && !reflect.DeepEqual(got, c.want)) {
			t.Errorf("%s: %+v %v", c.payload, got, ok)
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

// Against real nodes (needs fiber-node, as integration_test.go): an owner numbers its events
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

// Why: a fork (Rust's owned::fork, the design notes F2-0) reads as the stream's first
// `at` events, times and bytes alike, then its fork event naming the stream and `at`, then the
// fork's own events. A fork cut short (its stream holds a prefix of the copy and no fork event)
// goes on from where it got to when asked again, and one asked again once it finished finds its
// stream whole and takes nothing over. A fork at another point, past the stream's end, of a
// plain stream or to one, is refused before anything is taken over.
func TestAForkReadsAsTheStreamsFirstEventsAndACutShortForkGoesOn(t *testing.T) {
	c := startAny(t)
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
	want := []string{"e0", "e1", "e2", `{"at":3,"from":"acme/a","type":"fork"}`, "mine"}
	// (a reader reads as far as the owner told the nodes it is acknowledged, a tell an append
	// sends in the background: Told waits for it)
	if err := b.Told(ctx); err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, cl.ConsumerAt("acme/b", Cursor{}), 1<<20)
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
	if err := p.Sync(ctx); err != nil {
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
// too, and the caller is told so at once.
func TestAForkThroughADoorThatRefusesOwnersIsSaidAsTheRefusal(t *testing.T) {
	door := fakeOwned(t, 1, func(map[string]json.RawMessage) (byte, []byte) {
		return kindError, []byte("forbidden: an owned stream, through the gateway")
	})
	_, err := ownedClient(t, door).Fork(context.Background(), "acme/a", 1, "bolt/b")
	if err == nil || !strings.Contains(err.Error(), "forbidden: an owned stream") {
		t.Fatalf("%v", err)
	}
}

// Against real nodes (Rust's a_read_leaves_out_a_superseded_owner_s_batch_past_its_run):
// a node answers a fetch from the batch that holds the sequence number asked for, so a read from
// inside a batch reads from there, not from the next batch on. And a superseded owner's batch
// that only a minority took, past its run's end in the new owner's log, is never read.
func TestAReadFromInsideABatchReadsFromThereAndLeavesOutASupersededOwnersBatch(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	ev := func(ps ...string) []OwnedEvent {
		var es []OwnedEvent
		for _, p := range ps {
			es = append(es, OwnedEvent{1, []byte(p)})
		}
		return es
	}
	a, err := connect(t, c).Own(ctx, "loser/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, ev("a0")); err != nil {
		t.Fatal(err)
	}
	// (only node 0 takes the old owner's next batch: refused, at a minority)
	c.kill(1)
	c.kill(2)
	if _, err := a.Append(ctx, ev("loser", "loser")); err == nil {
		t.Fatal("acknowledged on 1 of 3")
	}
	c.start(t, 1, nil)
	c.start(t, 2, nil)
	// (a new owner from the other two, which never saw it)
	c.kill(0)
	b, err := connect(t, c).Own(ctx, "loser/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Append(ctx, ev("b1")); err != nil {
		t.Fatal(err)
	}
	c.start(t, 0, nil)
	// (node 0 brought up to the new owner's log: with node 2 down, it is needed)
	c.kill(2)
	if _, err := b.Append(ctx, ev("b2", "b3")); err != nil {
		t.Fatal(err)
	}
	all := []string{"a0", "b1", "b2", "b3"}
	for from := range len(all) + 1 {
		got, err := b.Read(ctx, uint64(from), 1<<20)
		if err != nil {
			t.Fatalf("from %d: %v", from, err)
		}
		var read []string
		for i, e := range got {
			if e.Seq != uint64(from+i) {
				t.Fatalf("from %d: event %d at %d", from, i, e.Seq)
			}
			read = append(read, string(e.Payload))
		}
		if !slices.Equal(read, all[from:]) {
			t.Fatalf("from %d: %q", from, read)
		}
	}
}

// Why: a refusal of the request (the gateway's "forbidden") is said as itself, as a takeover's
// is, not as an append no majority took; and leaves the owner to take over again.
func TestARefusedAppendIsSaidAsTheRefusal(t *testing.T) {
	var shut atomic.Bool
	door := func(a *acceptor) func(map[string]json.RawMessage) (byte, []byte) {
		return func(req map[string]json.RawMessage) (byte, []byte) {
			if shut.Load() {
				return kindError, []byte("forbidden: an owned stream, through the gateway")
			}
			return a.answer(req)
		}
	}
	cl := ownedClient(t, fakeOwned(t, 2, door(&acceptor{})), fakeOwned(t, 2, door(&acceptor{})))
	o, err := cl.Own(context.Background(), "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	shut.Store(true)
	_, err = o.Append(context.Background(), []OwnedEvent{{1, []byte("a")}})
	if err == nil || !strings.Contains(err.Error(), "forbidden: an owned stream") {
		t.Fatalf("%v", err)
	}
	// (a node that did not refuse it may hold it: its outcome is not known)
	shut.Store(false)
	_, err = o.Append(context.Background(), []OwnedEvent{{1, []byte("b")}})
	if err == nil || !strings.Contains(err.Error(), "take over again") {
		t.Fatalf("%v", err)
	}
}

// Why: a node's refusal does not undo a batch a majority took: the append is acknowledged (a
// caller told otherwise takes over and writes the events twice).
func TestAnAppendAMajorityTookIsAcknowledgedThoughANodeRefusedIt(t *testing.T) {
	var shut atomic.Bool
	refusing := &acceptor{}
	door := func(req map[string]json.RawMessage) (byte, []byte) {
		if shut.Load() {
			return kindError, []byte("forbidden: an owned stream, through the gateway")
		}
		return refusing.answer(req)
	}
	ok1, ok2 := &acceptor{}, &acceptor{}
	cl := ownedClient(t, fakeOwned(t, 3, ok1.answer), fakeOwned(t, 3, ok2.answer), fakeOwned(t, 3, door))
	o, err := cl.Own(context.Background(), "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	shut.Store(true)
	if seq, err := o.Append(context.Background(), []OwnedEvent{{1, []byte("a")}}); err != nil || seq != 0 {
		t.Fatalf("%d %v", seq, err)
	}
	if seq, err := o.Append(context.Background(), []OwnedEvent{{1, []byte("b")}}); err != nil || seq != 1 {
		t.Fatalf("%d %v", seq, err)
	}
}

// Why: a node that says it took part of a batch it was sent holds less than the batch's end
// (Rust's sync: `h >= end`); counting that as progress has the owner tell it, at its next
// fetch, that the rest of the batch went with retention, and it then drops events the log holds.
func TestANodeThatTakesPartOfABatchIsNotSynced(t *testing.T) {
	b, err := encodeBatch(logID{"acme/s", ownerWriter, 1}, 0,
		[]pending{{time: 1, payload: []byte("x")}, {time: 2, payload: []byte("y")}, {time: 3, payload: []byte("z")}}, false)
	if err != nil {
		t.Fatal(err)
	}
	source := func(req map[string]json.RawMessage) (byte, []byte) {
		if string(req["op"]) == `"fetch_log"` {
			out := binary.LittleEndian.AppendUint32(nil, uint32(len(b)))
			return kindBatches, append(out, b...)
		}
		return kindControlResp, []byte(`{"op":"copy","fence":2,"log":[[1,0]],"held":3}`)
	}
	var mu sync.Mutex
	var gone []string
	partial := func(req map[string]json.RawMessage) (byte, []byte) {
		mu.Lock()
		defer mu.Unlock()
		held := 0
		if g, ok := req["gone"]; ok {
			gone = append(gone, string(g))
			held = 3
		} else if _, ok := req["batch"]; ok {
			held = 1
		}
		return kindControlResp, fmt.Appendf(nil, `{"op":"copy","fence":2,"log":[],"held":%d}`, held)
	}
	cl := ownedClient(t, fakeOwned(t, 3, source), fakeOwned(t, 3, partial), fakeOwned(t, 3, partial))
	if _, err := cl.Takeover(context.Background(), "acme/s", 2); err == nil {
		t.Fatal("synced on nodes that took part of a batch")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(gone) > 0 {
		t.Fatalf("told gone %v", gone)
	}
}
