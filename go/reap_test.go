package precog

import (
	"errors"
	"testing"
)

// Reap takes the outcomes that have arrived, oldest first, and stops at the first batch still
// waiting (acks are reported in order, as Flush and Sync report them).
func TestReapTakesArrivedOutcomesInOrder(t *testing.T) {
	p := &Producer{flying: map[uint64]bool{1: true, 2: true, 3: true}}
	a, b, c := make(chan error, 1), make(chan error, 1), make(chan error, 1)
	p.inFlight = []flight{{ack: a, ids: []uint64{1}}, {ack: b, ids: []uint64{2}}, {ack: c, ids: []uint64{3}}}
	if n, err := p.Reap(); n != 0 || err != nil {
		t.Fatalf("nothing arrived: Reap = %d, %v", n, err)
	}
	a <- nil
	c <- nil // arrived out of order: waits behind b
	if n, err := p.Reap(); n != 1 || err != nil || len(p.inFlight) != 2 {
		t.Fatalf("Reap = %d, %v, %d in flight; want 1, nil, 2", n, err, len(p.inFlight))
	}
	if p.flying[1] {
		t.Fatal("a reaped batch's ids are still in flight")
	}
	if p.Oldest() != (<-chan error)(b) {
		t.Fatal("Oldest is not the oldest batch's channel")
	}
	b <- nil
	if n, _ := p.Reap(); n != 2 || len(p.inFlight) != 0 || p.Oldest() != nil {
		t.Fatalf("Reap = %d with %d in flight; want 2 and none", n, len(p.inFlight))
	}
}

// An outcome received from Oldest finishes the batch through Reaped, as Reap would; an
// unknown outcome leaves the batch to be sent again.
func TestReapedFinishesTheOldest(t *testing.T) {
	p := &Producer{flying: map[uint64]bool{}}
	a := make(chan error, 1)
	p.inFlight = []flight{{ack: a}}
	a <- errors.New("timeout")
	if err := p.Reaped(<-p.Oldest()); err == nil || len(p.inFlight) != 0 || len(p.unsent) != 1 {
		t.Fatalf("Reaped: err %v, %d in flight, %d unsent; want an error, 0, 1", err, len(p.inFlight), len(p.unsent))
	}
}
