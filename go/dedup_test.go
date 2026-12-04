package fiber

import (
	"encoding/binary"
	"math/rand"
	"testing"
	"time"
)

// Why (crates/models/src/dedup_read.rs, rule window): a stream's log may hold a dedup id
// twice (two producers' copies, both stored), and a consumer delivers it once. One batch plain,
// the other compressed: both of the parser's paths keep the keys.
func TestAConsumerDeliversADedupIDOnceThoughTheLogHoldsItTwice(t *testing.T) {
	var body []byte
	for i, w := range []string{"a", "b"} {
		ev := []pending{{time: 1, key: []byte("x"), payload: []byte(w)}}
		b, err := encodeBatch(logID{"feed", w, 1}, 0, ev, i == 1)
		if err != nil {
			t.Fatal(err)
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
		body = append(body, b...)
	}
	c := &Consumer{cursor: Cursor{}, seen: newSeen(60_000, 100)}
	evs, batches, err := c.take(body)
	if err != nil || batches != 2 || len(evs) != 1 || c.DuplicatesSkipped() != 1 {
		t.Fatalf("%d events of %d batches (%v), %d skipped", len(evs), batches, err, c.DuplicatesSkipped())
	}
	// (a consumer whose nodes keep no window delivers both)
	c = &Consumer{cursor: Cursor{}}
	if evs, _, _ := c.take(body); len(evs) != 2 {
		t.Fatalf("%d events without a window", len(evs))
	}
}

// Why: the window a consumer skips copies by lets an id through once while it holds it, again
// once the window is past, and at its cap the oldest quarter goes first. Against a reference
// that keeps the ids in order, over random runs.
func TestTheWindowLetsAnIDThroughOnceWhileItHoldsIt(t *testing.T) {
	r := rand.New(rand.NewSource(526))
	for run := 0; run < 500; run++ {
		window, cap := uint64(1+r.Intn(2000)), uint64(1+r.Intn(8))
		s := newSeen(window, cap)
		type kept struct {
			k  byte
			at uint64
		}
		var ref []kept
		t0, at := time.Now(), uint64(0)
		skipped, overflowed := uint64(0), uint64(0)
		for op := 0; op < 1+r.Intn(80); op++ {
			k := byte(r.Intn(6))
			at += uint64(r.Intn(1500))
			n := 0
			for n < len(ref) && at-ref[n].at >= window {
				n++
			}
			ref = ref[n:]
			fresh := true
			for _, e := range ref {
				fresh = fresh && e.k != k
			}
			if fresh {
				ref = append(ref, kept{k, at})
				if uint64(len(ref)) > cap {
					n := max(len(ref)/4, 1)
					ref = ref[n:]
					overflowed += uint64(n)
				}
			} else {
				skipped++
			}
			now := t0.Add(time.Duration(at) * time.Millisecond)
			if got := s.admit([]byte{k}, now); got != fresh {
				t.Fatalf("run %d op %d: admit(%d) = %v, want %v", run, op, k, got, fresh)
			}
		}
		if s.skipped != skipped || s.overflowed != overflowed {
			t.Fatalf("run %d: skipped %d overflowed %d, want %d %d", run, s.skipped, s.overflowed, skipped, overflowed)
		}
	}
}

// Why (an earlier change's review): what a rebuild reads back is indexed, not delivered: an id met twice
// there is no copy skipped (index); one delivered twice is (admit).
func TestARebuildIndexesWithoutCountingACopy(t *testing.T) {
	s := newSeen(60_000, 100)
	now := time.Now()
	if !s.index([]byte("x"), now) || s.index([]byte("x"), now) || s.skipped != 0 {
		t.Fatalf("index: skipped %d", s.skipped)
	}
	if s.admit([]byte("x"), now) || s.skipped != 1 {
		t.Fatalf("admit: skipped %d", s.skipped)
	}
}

// Why (an earlier change's review): a consumer's window holds no more ids than its own cap (1M by default,
// about 45 MB) or a lower one it is set to, whatever its nodes keep.
func TestAConsumersWindowIsCappedByItsOwnSettingToo(t *testing.T) {
	c := &Consumer{dedupCap: DedupMaxEntries}
	if s := c.newWindow(60_000, 8_000_000); s.cap != DedupMaxEntries {
		t.Fatalf("cap %d", s.cap)
	}
	c.SetDedupMaxEntries(7)
	if s := c.newWindow(60_000, 100); s.cap != 7 {
		t.Fatalf("cap %d", s.cap)
	}
	if s := c.newWindow(60_000, 3); s.cap != 3 {
		t.Fatalf("cap %d", s.cap)
	}
}
