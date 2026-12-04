package fiber

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeNode answers a hello with `protocol` (an empty body for 0), and an Append and an
// AppendMany as a node does, one ack per append: one whose batch starts with 'u' is answered
// Unknown in an AppendMany, Ok alone. fail: how the first AppendMany fails ("" none, "error",
// "short": one ack too few). hold: how long its first answer waits. unknown: an Append is
// answered Unknown too.
type fakeNode struct {
	protocol uint32
	fail     string
	hold     time.Duration
	unknown  bool

	mu      sync.Mutex
	alone   map[string]int // batches appended alone
	many    [][]string     // the batches of each AppendMany frame
	answers int
}

func (n *fakeNode) serve(t *testing.T) string {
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
			go n.conn(c)
		}
	}()
	return "tcp://" + l.Addr().String()
}

func (n *fakeNode) conn(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	var wmu sync.Mutex
	answer := func(kind byte, id []byte, body []byte) {
		wmu.Lock()
		defer wmu.Unlock()
		f := encodeFrame(kind, 0, body)
		copy(f[5:13], id)
		c.Write(f)
	}
	ack := func(status byte) []byte { return []byte{status, 2, 0, 0, 0, 0, 0, 0, 0, 0} }
	for {
		var hdr [13]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint32(hdr[:])-9)
		if _, err := io.ReadFull(r, body); err != nil {
			return
		}
		id := append([]byte(nil), hdr[5:13]...)
		n.mu.Lock()
		first := n.answers == 0
		n.answers++
		n.mu.Unlock()
		switch hdr[4] {
		case kindHello:
			n.mu.Lock()
			n.answers--
			n.mu.Unlock()
			var p []byte
			if n.protocol > 0 {
				p = binary.LittleEndian.AppendUint32(nil, n.protocol)
			}
			answer(kindAck, id, p)
		case kindAppend:
			n.mu.Lock()
			n.alone[string(body[1:])]++
			n.mu.Unlock()
			go func() {
				if first {
					time.Sleep(n.hold)
				}
				if n.unknown {
					answer(kindAck, id, ack(3))
				} else {
					answer(kindAck, id, ack(0))
				}
			}()
		case kindAppendMany:
			var batches []string
			var acks []byte
			for b := body; len(b) > 0; {
				m := binary.LittleEndian.Uint32(b)
				batch := b[5 : 4+m]
				batches = append(batches, string(batch))
				if batch[0] == 'u' {
					acks = append(acks, ack(3)...)
				} else {
					acks = append(acks, ack(0)...)
				}
				b = b[4+m:]
			}
			n.mu.Lock()
			fail := ""
			if len(n.many) == 0 {
				fail = n.fail
			}
			n.many = append(n.many, batches)
			n.mu.Unlock()
			go func() {
				if first {
					time.Sleep(n.hold)
				}
				switch fail {
				case "error":
					answer(kindError, id, []byte("no"))
				case "short":
					answer(kindAck, id, acks[10:])
				default:
					answer(kindAck, id, acks)
				}
			}()
		}
	}
}

// appendAll appends batches "b0".. (and "u.." for those `unknown` says) side by side.
func appendAll(t *testing.T, cl *Client, n int, unknown func(int) bool) {
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b := []byte{'b', byte(i)}
			if unknown(i) {
				b[0] = 'u'
			}
			if err := cl.append(context.Background(), 0, b, 2); err != nil {
				t.Errorf("batch %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
}

func TestAppendsWaitingForANodeShareAFrameAndAnUnknownOneIsRetried(t *testing.T) {
	// Why: AppendMany saves a node a frame per append only if appends that wait are put in one
	// frame; the acks are matched to appends by place, and one whose ack is Unknown is retried.
	// The first goes alone, as an Append, while the window has room; those waiting for it go
	// together. The batch the node answers Unknown in a frame is the first (sent alone: answered,
	// not retried) or one that waits (in a frame: retried until it is answered). Which one went
	// first was the goroutines' order before, and the first going alone failed the count.
	for _, u := range []int{0, 7} {
		n := &fakeNode{protocol: peerProtocol, alone: map[string]int{}, hold: 100 * time.Millisecond}
		a := n.serve(t)
		cl, _ := Connect([]string{a}, "t")
		cl.AppendWindow = 1
		name := func(i int) string {
			if i == u {
				return string([]byte{'u', byte(i)})
			}
			return string([]byte{'b', byte(i)})
		}
		var wg sync.WaitGroup
		for i := range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := cl.append(context.Background(), 0, []byte(name(i)), 2); err != nil {
					t.Errorf("batch %d: %v", i, err)
				}
			}()
			// (the first is out, alone, before the others start)
			for i == 0 {
				n.mu.Lock()
				out := len(n.alone)
				n.mu.Unlock()
				if out > 0 {
					break
				}
				time.Sleep(time.Millisecond)
			}
		}
		wg.Wait()
		cl.Close()
		inFrames := map[string]int{}
		for _, f := range n.many {
			for _, b := range f {
				inFrames[b]++
			}
		}
		for i := range 32 {
			if n.alone[name(i)]+inFrames[name(i)] == 0 {
				t.Fatalf("u=%d: batch %d never sent: alone %v, frames %v", u, i, n.alone, n.many)
			}
		}
		if len(n.many) == 0 || len(n.many) > 4 {
			t.Fatalf("u=%d: %d frames for 31 waiting appends: %v", u, len(n.many), n.many)
		}
		switch uName := name(u); {
		case u == 0 && (n.alone[uName] != 1 || inFrames[uName] != 0):
			t.Fatalf("the first, alone, sent again: alone %v, frames %v", n.alone, n.many)
		case u != 0 && (inFrames[uName] == 0 || n.alone[uName] == 0):
			t.Fatalf("u=%d: the Unknown one not retried until answered alone: alone %v, frames %v", u, n.alone, n.many)
		}
	}
}

func TestEachAppendOfAFailedFrameIsRetried(t *testing.T) {
	// Why: a frame whose answer is an error, or not one ack per append, settles none of its
	// appends: each is retried, and none is taken as stored from another's ack.
	for _, fail := range []string{"error", "short"} {
		n := &fakeNode{protocol: peerProtocol, fail: fail, alone: map[string]int{}, hold: 50 * time.Millisecond}
		a := n.serve(t)
		cl, _ := Connect([]string{a}, "t")
		cl.AppendWindow = 1
		appendAll(t, cl, 8, func(int) bool { return false })
		cl.Close()
		sent := len(n.alone)
		for _, f := range n.many {
			sent += len(f)
		}
		if len(n.many) < 2 || sent < 8+len(n.many[0]) {
			t.Fatalf("%s: %d appends in frames %v and %d alone", fail, sent, n.many, len(n.alone))
		}
	}
}

func TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt(t *testing.T) {
	// Why: a node whose hello says a protocol below the oldest this client takes (none: a
	// release before AppendMany, which no release kept since is) closes the connection on a
	// frame of appends, failing every request on it. The client refuses it at the hello, naming
	// the protocol it said and the one it speaks, and sends it nothing.
	for old := uint32(0); old < oldestPeerProtocol; old++ {
		n := &fakeNode{protocol: old, alone: map[string]int{}}
		a := n.serve(t)
		cl, _ := Connect([]string{a}, "t")
		err := cl.append(context.Background(), 0, []byte("b0"), 2)
		cl.Close()
		want := fmt.Sprintf("peer protocol %d", old)
		if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), fmt.Sprintf("speaks %d", peerProtocol)) {
			t.Fatalf("protocol %d: %v", old, err)
		}
		if len(n.many) != 0 || len(n.alone) != 0 {
			t.Fatalf("protocol %d: frames %v, %d alone", old, n.many, len(n.alone))
		}
	}
}

func TestAnOlderNodesRefusalAnswersAnAppendOnlyWhenNothingElseMayHaveStoredIt(t *testing.T) {
	// Why: a node of an older peer protocol was sent nothing, but once an earlier attempt was
	// answered Unknown (or failed after it was sent) the append may be stored: its outcome is
	// unknown, not refused.
	unknown := (&fakeNode{protocol: peerProtocol, unknown: true, alone: map[string]int{}}).serve(t)
	old := (&fakeNode{alone: map[string]int{}}).serve(t)
	cl, _ := Connect([]string{unknown, old}, "t")
	cl.AppendWindow = 0
	err := cl.append(context.Background(), 0, []byte("b0"), 2)
	cl.Close()
	if err == nil || !strings.Contains(err.Error(), "outcome unknown") || !strings.Contains(err.Error(), "peer protocol 0") {
		t.Fatalf("%v", err)
	}
}

// Why: a node reads a frame whole, up to maxFrameBytes, and refuses one of more than
// maxPartsPerFrame appends (a frame of tiny parts held millions of tasks and an answer past what
// a frame holds). The next frame takes as many as fit, of both, and at least one.
func TestAFrameTakesAsManyAppendsAsFitAndNoMoreThanMaxPartsPerFrame(t *testing.T) {
	tiny := make([]waiter, maxPartsPerFrame+2)
	for i := range tiny {
		tiny[i].body = []byte{1}
	}
	if n := frameOf(tiny); n != maxPartsPerFrame {
		t.Fatalf("%d tiny appends in a frame, want %d", n, maxPartsPerFrame)
	}
	half := maxFrameBytes / 2
	big := []waiter{{body: make([]byte, half)}, {body: make([]byte, half)}}
	if n := frameOf(big); n != 1 {
		t.Fatalf("%d appends of half a frame each in one, want 1", n)
	}
}
