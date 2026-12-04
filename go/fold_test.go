package fiber

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"reflect"
	"testing"
	"time"
)

// (crates/client's fold tests, ported: the Go reader folds as the Rust one does)

func lg(w int, epoch uint64) Log { return Log{fmt.Sprintf("w%d", w), epoch} }

// What the Rust fold's property found (it failed first): the cursor names epoch 3 of w1 only,
// read to its end; a node holds epoch 1 of it, one batch, and fences below 4. The mark at 3
// must not pass over epoch 1, which the cursor reads from its start.
func TestAFoldNamesAnOlderEpochItNeverReadAtItsStart(t *testing.T) {
	c := Cursor{lg(1, 3): 0}
	node := ends{logs: map[Log][2]uint64{lg(1, 1): {0, 1}}, fences: map[string]uint64{"w1": 4}}
	fold(c, []ends{node})
	if want := (Cursor{lg(1, 1): 0, lg(1, 3): folded}); !reflect.DeepEqual(c, want) {
		t.Fatalf("%v, want %v", c, want)
	}
}

// Why: a fold drops what a cursor says of a writer's older epochs (the CursorBound model in crates/models/src/cursor.rs,
// Fold), so it must change where the cursor reads a log only to "nowhere", and only for an epoch
// below the one every node fences below, that the cursor stood at the end of on every node. And
// it must fold what it may: of a writer it folded, nothing it names under its mark is at its
// end, and the old mark is gone. A log retention took to its end on every node is at its end.
func TestAFoldReadsOnFromWhereTheCursorStoodButEpochsReadToTheirEndEverywhere(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for range 20000 {
		old := Cursor{}
		for range rng.Intn(8) {
			s := uint64(rng.Intn(4))
			if rng.Intn(5) == 0 {
				s = folded
			}
			old[lg(rng.Intn(2), uint64(1+rng.Intn(6)))] = s
		}
		var answers []ends
		for range rng.Intn(4) {
			a := ends{logs: map[Log][2]uint64{}, fences: map[string]uint64{}}
			for range rng.Intn(8) {
				tr, s := uint64(rng.Intn(4)), uint64(rng.Intn(4))
				a.logs[lg(rng.Intn(2), uint64(1+rng.Intn(6)))] = [2]uint64{min(tr, s), s}
			}
			for range rng.Intn(3) {
				a.fences[fmt.Sprintf("w%d", rng.Intn(3))] = uint64(rng.Intn(8))
			}
			answers = append(answers, a)
		}
		new := Cursor{}
		for l, s := range old {
			new[l] = s
		}
		fold(new, answers)
		fence := func(w string) uint64 {
			if len(answers) == 0 {
				return 0
			}
			f := ^uint64(0)
			for _, a := range answers {
				f = min(f, a.fences[w])
			}
			return f
		}
		past := func(l Log, at uint64) bool {
			for _, a := range answers {
				if te, ok := a.logs[l]; ok && max(at, te[0]) < te[1] {
					return false
				}
			}
			return true
		}
		for w := range 2 {
			for e := range uint64(8) {
				l := lg(w, e)
				was, _ := position(old, l)
				is, _ := position(new, l)
				if was != is {
					if is != folded {
						t.Fatalf("%v: %d to %d (%v to %v, %+v)", l, was, is, old, new, answers)
					}
					if e >= fence(l.Writer) {
						t.Fatalf("%v is not fenced on every node (%v to %v, %+v)", l, old, new, answers)
					}
					if was != folded && !past(l, was) {
						t.Fatalf("%v at %d: not at its end (%v to %v, %+v)", l, was, old, new, answers)
					}
				}
			}
			of := func(c Cursor) map[uint64]uint64 {
				m := map[uint64]uint64{}
				for l, s := range c {
					if l.Writer == fmt.Sprintf("w%d", w) {
						m[l.Epoch] = s
					}
				}
				return m
			}
			marks := func(c Cursor) []uint64 {
				var ms []uint64
				for e, s := range of(c) {
					if s == folded {
						ms = append(ms, e)
					}
				}
				return ms
			}
			if !reflect.DeepEqual(of(new), of(old)) {
				was, is := marks(old), marks(new)
				if len(is) == 0 || len(is) > max(len(was), 1) {
					t.Fatalf("marks %v to %v (%v to %v, %+v)", was, is, old, new, answers)
				}
				var mark uint64
				have := false
				for _, e := range is {
					if e < fence(fmt.Sprintf("w%d", w)) && (!have || e > mark) {
						mark, have = e, true
					}
				}
				for e, s := range of(new) {
					if have && e < mark && past(lg(w, e), s) {
						t.Fatalf("w%d epoch %d at its end, still named (%v to %v, %+v)", w, e, old, new, answers)
					}
				}
			}
		}
	}
}

// Why: a cursor over what a node takes is refused every read, and grows no more, so a fold
// tried again only once it is longer was never tried again: near the cap a fold is tried
// before every read, at most once a second, and below it once the cursor is longer. A cursor up
// to half the cap costs no fold request until it is longer; a read carries at most a quarter of
// the cap more logs than the last fold left; a fold a node held up is tried again sooner.
func TestAFoldIsTriedAgainNearAndOverTheCap(t *testing.T) {
	now := time.Now()
	for n := range 10000 {
		for _, asked := range []bool{false, true} {
			at, after := nextFold(n, asked, now)
			if at >= maxCursorLogs || at > n+maxCursorLogs/4 {
				t.Fatalf("%d logs from %d before a fold", at, n)
			}
			if n >= foldNear {
				if at > n || !after.Equal(now.Add(foldRetry)) {
					t.Fatalf("near the cap: %d from %d, after %v", at, n, after.Sub(now))
				}
			} else if at <= n || !after.Equal(now) {
				t.Fatalf("%d from %d, after %v", at, n, after.Sub(now))
			}
		}
		if held, _ := nextFold(n, false, now); n < maxCursorLogs/2 {
			if answered, _ := nextFold(n, true, now); held >= answered {
				t.Fatalf("a node down: %d, every node: %d", held, answered)
			}
		}
	}
}

// Why: a node drops the copy of a dedup id that reaches it second, and batches in flight reach
// it in any order: a batch that repeated an id of one in flight could overtake it, and the
// later copy be the one kept, out of the order sent (the Retry model's counterexample, crates/models/src/client.rs).
// It waits for the batches in flight, as the Rust producer does; another id does not wait.
func TestABatchThatRepeatsADedupIdInFlightWaitsForIt(t *testing.T) {
	cl, err := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	p := cl.Producer("s", "w")
	first := make(chan error, 1)
	id := DedupKey([]byte("a"))
	p.inFlight = []flight{{first, []uint64{leU64(id)}, nil}}
	p.flying = map[uint64]bool{leU64(id): true}
	p.dedups = true

	p.Send(1, []byte("b"), []byte("other"))
	if err := p.Flush(context.Background()); err != nil || p.InFlight() != 2 {
		t.Fatalf("another id waited: %v, %d in flight", err, p.InFlight())
	}
	p.inFlight = p.inFlight[:1] // (the bogus node's append is not waited for)
	delete(p.flying, leU64(DedupKey([]byte("b"))))

	p.Send(2, []byte("a"), []byte("again"))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("sent beside the batch in flight with its id: %v", err)
	}
	first <- nil
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p.InFlight() != 1 || !p.flying[leU64(id)] || len(p.flying) != 1 {
		t.Fatalf("%d in flight, ids %v", p.InFlight(), p.flying)
	}
}

func leU64(b []byte) uint64 {
	var x uint64
	for i := 7; i >= 0; i-- {
		x = x<<8 | uint64(b[i])
	}
	return x
}

// (crates/client's forget tests, ported)

// Why: a writer that never comes back is never fenced, so its log stayed named for good and
// the cursor passed the cap. Once retention took all of it on every node, by a
// round of answers per node and one more in a row (the CursorBound model in crates/models/src/cursor.rs, Forget), it
// is dropped; a node that never held it holds nothing of it. On one node's word, or fewer
// rounds, or a batch still held, it is not.
func TestALogRetentionTookEverywhereIsForgottenByARoundPerNodeAndOne(t *testing.T) {
	node := func(tr, e uint64) ends {
		return ends{logs: map[Log][2]uint64{lg(1, 1): {tr, e}}, fences: map[string]uint64{"w1": 1}}
	}
	none := ends{logs: map[Log][2]uint64{}, fences: map[string]uint64{}}
	c := func() Cursor { return Cursor{lg(1, 1): 3} }
	round := []ends{node(3, 3), none}
	f := c()
	forget(f, [][]ends{round, round, round})
	if len(f) != 0 {
		t.Fatalf("%v", f)
	}
	// no node's answer says nothing is gone
	if g := gone(c(), nil); len(g) != 0 {
		t.Fatalf("%v", g)
	}
	for _, r := range [][][]ends{
		{round, round},
		{round, {node(3, 3), node(2, 3)}, round},
		{round, round, {node(3, 3)}},
	} {
		f := c()
		if forget(f, r); !reflect.DeepEqual(f, c()) {
			t.Fatalf("%v: %v", r, f)
		}
	}
	// under the writer's mark the fold has it, not this
	marked := Cursor{lg(1, 1): 3, lg(1, 2): folded}
	f = Cursor{lg(1, 1): 3, lg(1, 2): folded}
	if forget(f, [][]ends{{node(3, 3)}, {node(3, 3)}}); !reflect.DeepEqual(f, marked) {
		t.Fatalf("%v", f)
	}
}

// Why: an unnamed log is read from each node's trim on, so a forget must drop only a log,
// above its writer's mark, that every round says every node trimmed to its end, by more rounds
// than nodes, change nothing else, and drop every such log.
func TestAForgetDropsExactlyWhatEveryRoundSaysRetentionTook(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for range 20000 {
		old := Cursor{}
		for range rng.Intn(8) {
			s := uint64(rng.Intn(4))
			if rng.Intn(5) == 0 {
				s = folded
			}
			old[lg(rng.Intn(2), uint64(1+rng.Intn(4)))] = s
		}
		nodes := 1 + rng.Intn(3)
		var rounds [][]ends
		for range rng.Intn(6) {
			var r []ends
			for range nodes {
				a := ends{logs: map[Log][2]uint64{}, fences: map[string]uint64{}}
				for range rng.Intn(8) {
					tr, s := uint64(rng.Intn(5)), uint64(rng.Intn(5))
					a.logs[lg(rng.Intn(2), uint64(1+rng.Intn(4)))] = [2]uint64{min(tr, s), s}
				}
				r = append(r, a)
			}
			rounds = append(rounds, r)
		}
		new := Cursor{}
		for l, s := range old {
			new[l] = s
		}
		forget(new, rounds)
		took := func(r []ends, l Log) bool {
			for _, a := range r {
				if te, ok := a.logs[l]; ok && te[0] < te[1] {
					return false
				}
			}
			return true
		}
		for l, at := range old {
			above := true
			for m, s := range old {
				if m.Writer == l.Writer && s == folded && m.Epoch >= l.Epoch {
					above = false
				}
			}
			want := at != folded && above && len(rounds) > nodes
			for _, r := range rounds {
				want = want && took(r, l)
			}
			if s, ok := new[l]; ok == want || (ok && s != at) {
				t.Fatalf("%v at %d: %v, want dropped %v (%v)", l, at, new, want, rounds)
			}
		}
		for l := range new {
			if _, ok := old[l]; !ok {
				t.Fatalf("%v named anew", l)
			}
		}
	}
}

// Why: a consumer's fold asks rounds of Ends (rounds) one after the other while the last still
// finds a log gone, up to one more than nodes, and no more: fewer and it forgets nothing, for
// ever and it never reads. A round a node does not answer forgets nothing.
func TestRoundsAreAskedWhileALogIsGoneUpToOneMoreThanNodes(t *testing.T) {
	node := func(tr, e uint64) ends {
		return ends{logs: map[Log][2]uint64{lg(1, 1): {tr, e}}, fences: map[string]uint64{}}
	}
	c := Cursor{lg(1, 1): 1}
	asked := 0
	ask := func(r []ends, err error) func() ([]ends, error) {
		return func() ([]ends, error) { asked++; return r, err }
	}
	for _, tc := range []struct {
		first  []ends
		answer []ends
		err    error
		asked  int
		rounds int
	}{
		{[]ends{node(1, 1), node(1, 1)}, []ends{node(1, 1), node(1, 1)}, nil, 2, 3},
		{[]ends{node(0, 1), node(1, 1)}, []ends{node(1, 1), node(1, 1)}, nil, 0, 1},
		{[]ends{node(1, 1)}, []ends{node(0, 1)}, nil, 1, 2},
		{[]ends{node(1, 1)}, nil, errors.New("down"), 1, 0},
	} {
		asked = 0
		got := rounds(c, tc.first, ask(tc.answer, tc.err))
		if asked != tc.asked || len(got) != tc.rounds {
			t.Fatalf("%v then %v: asked %d, %d rounds", tc.first, tc.answer, asked, len(got))
		}
	}
}

// Why: every poll asks which of its cursor's logs are gone, once per round, and a position
// names up to 4,096 logs, all of one writer after a rollout that kept its name. gone looked
// for the writer's mark over the whole cursor for each log: a first poll from such a position
// took seconds. Measured as growth, not against a clock: 32 times the logs take about 40
// times as long (n log n), and took about 1,000. The bound, 180 (32^1.5), leaves room for a
// loaded machine, which preempts the long run more often than the short one.
func TestAskingWhatIsGoneOfALongCursorIsNotQuadratic(t *testing.T) {
	ask := func(n uint64) time.Duration {
		c, all := Cursor{}, ends{logs: map[Log][2]uint64{}}
		for e := range n {
			c[lg(0, e)] = 0
			all.logs[lg(0, e)] = [2]uint64{1, 1}
		}
		best := time.Duration(1 << 62)
		for range 3 {
			t0 := time.Now()
			if got := len(gone(c, []ends{all, all})); uint64(got) != n {
				t.Fatalf("%d of %d gone", got, n)
			}
			best = min(best, time.Since(t0))
		}
		return best
	}
	small, large := ask(128), ask(4096)
	if large >= 180*small {
		t.Fatalf("%v for 128 logs, %v for 4,096", small, large)
	}
}

// Why: a node refuses a read whose cursor names more than maxCursorLogs writer logs, and a
// reader's cursor stays over that while retention has not taken enough of them on every node
// (more writers live than the cap, a node behind or down: the cursor-writers scenario's "a
// cursor names at most 4096 writer logs: 4160"). Such a read is never sent
// (the CursorBound model in crates/models/src/cursor.rs, Hold): the poll gets nothing till a fold takes it under. Here
// the node does not answer, and the fold is not due: a poll that tried the read would fail.
func TestACursorOverTheCapIsHeldNotSent(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // (nobody listens there now)
	cl, err := Connect([]string{"tcp://" + addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	over := Cursor{}
	for i := range maxCursorLogs + 1 {
		over[Log{fmt.Sprintf("live-%d", i), 1}] = 1
	}
	c := cl.ConsumerAt("s", over)
	c.foldAfter = time.Now().Add(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	evs, err := c.Poll(ctx, 1<<20)
	if err != nil || len(evs) != 0 {
		t.Fatalf("a read with %d logs was tried: %d events, %v", len(over), len(evs), err)
	}
}
