package precog

// Owned streams: one owner per stream gives its events dense sequence numbers, and an owner
// that takes over fences the one it supersedes, which stops at its next batch. A port of the
// Rust SDK's owner (clients/rust/src/owned.rs), which is the reference; the protocol is
// precog's crates/models/src/owned.rs (`OwnedStreams`): Takeover is its `Promise` and `Own`
// actions, Append its `Append` and `Adopt`; each node's side is precog_node::owned::Copy.
//
// An owner talks to each of the stream's nodes itself. Its log is runs of (owner epoch, first
// sequence number): the log of the copy it took over, cut where that copy held it, then its
// own epoch's. A batch is acknowledged once a majority of the stream's nodes hold the log
// through it.

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ownerWriter is the writer of an owned stream's logs (proto's OWNER): one log an owner epoch.
const ownerWriter = "__owner"

// A Refused's kinds (proto's Refused).
const (
	RefusedFenced    = "fenced"    // an owner of Epoch took over
	RefusedDeleted   = "deleted"   // the stream is deleted below Epoch
	RefusedMalformed = "malformed" // not a log of the owner's
)

// Refused is the nodes' refusal of an owner, at a majority: errors.As finds it in Takeover's
// and Append's errors.
type Refused struct {
	Kind  string
	Epoch uint64
}

func (r *Refused) Error() string {
	switch r.Kind {
	case RefusedFenced:
		return fmt.Sprintf("precog: fenced: an owner of epoch %d took over", r.Epoch)
	case RefusedDeleted:
		return fmt.Sprintf("precog: the stream is deleted below epoch %d", r.Epoch)
	}
	return "precog: not a log of the owner's"
}

// UnmarshalJSON reads serde's form: {"fenced":9}, {"deleted":7} or "malformed".
func (r *Refused) UnmarshalJSON(b []byte) error {
	var m map[string]uint64
	if json.Unmarshal(b, &r.Kind) == nil && r.Kind == RefusedMalformed {
		return nil
	}
	if json.Unmarshal(b, &m) == nil && len(m) == 1 {
		for k, e := range m {
			if k == RefusedFenced || k == RefusedDeleted {
				r.Kind, r.Epoch = k, e
				return nil
			}
		}
	}
	return fmt.Errorf("precog: a refusal of %s", b)
}

// refused is a node's refusal at a majority as its error: of several, a delete before a fence,
// and the newer epoch of two.
func refused(why []*Refused, got, need int) error {
	rank := func(r *Refused) [2]uint64 {
		switch r.Kind {
		case RefusedDeleted:
			return [2]uint64{2, r.Epoch}
		case RefusedFenced:
			return [2]uint64{1, r.Epoch}
		}
		return [2]uint64{}
	}
	var worst *Refused
	for _, r := range why {
		if a, b := rank(r), worst; b == nil || a[0] > rank(b)[0] || a[0] == rank(b)[0] && a[1] >= rank(b)[1] {
			worst = r
		}
	}
	if worst == nil {
		return fmt.Errorf("precog: %d of the %d nodes needed answered", got, need)
	}
	return fmt.Errorf("precog: %d of the %d nodes needed: %w", got, need, worst)
}

// nodeCopy is a node's copy as it answered: its index, its runs, how far it holds them.
type nodeCopy struct {
	node int
	log  [][2]uint64
	held uint64
}

// best is the copy an owner takes over from: the one whose log is of the newest owner, then
// the one that holds it furthest (model rule `stamp_epoch`: by the epoch of the log a copy
// took, not by its last entry's writer).
func best(copies []nodeCopy) *nodeCopy {
	key := func(c *nodeCopy) [2]uint64 {
		if len(c.log) == 0 {
			return [2]uint64{0, c.held}
		}
		return [2]uint64{c.log[len(c.log)-1][0], c.held}
	}
	var b *nodeCopy
	for i := range copies {
		c := &copies[i]
		if b == nil || key(c)[0] > key(b)[0] || key(c)[0] == key(b)[0] && key(c)[1] >= key(b)[1] {
			b = c
		}
	}
	return b
}

// runs is the owner's log: the copy's runs cut where it holds them, then epoch's.
func runs(c nodeCopy, epoch uint64) [][2]uint64 {
	var log [][2]uint64
	for _, r := range c.log {
		if r[1] < c.held {
			log = append(log, r)
		}
	}
	return append(log, [2]uint64{epoch, c.held})
}

// runOf is the epoch of the run that holds seq, and where that run ends.
func runOf(log [][2]uint64, seq uint64) (uint64, uint64) {
	for i := len(log) - 1; i >= 0; i-- {
		if log[i][1] <= seq {
			if i+1 < len(log) {
				return log[i][0], log[i+1][1]
			}
			return log[i][0], ^uint64(0)
		}
	}
	panic("precog: a log starts at 0")
}

// OwnedEvent is an event an owner appends: its time in µs and its payload.
type OwnedEvent struct {
	TimeUs  uint64
	Payload []byte
}

// Owner is a stream's owner, at one epoch. Not for concurrent use.
type Owner struct {
	cl     *Client
	stream string
	epoch  uint64
	log    [][2]uint64
	len    uint64
	// how far each of the client's nodes holds the log, and how many make a majority of the
	// stream's nodes
	held []uint64
	need int
	// an append's outcome is unknown: the owner takes no other until it takes over again
	poisoned bool
	// how much of its log the owner knows acknowledged, which it tells the nodes with every
	// request (Control::Own's acked): they serve readers that far (model rule
	// `reads_committed`). Below len only while a takeover is not yet held by a majority.
	acked uint64
}

// Own takes stream over at a new epoch, the wall clock in nanoseconds (Rust's Client::own).
func (cl *Client) Own(ctx context.Context, stream string) (*Owner, error) {
	return cl.Takeover(ctx, stream, uint64(time.Now().UnixNano()))
}

// Takeover takes stream over at epoch, above every owner before it. A majority of the
// stream's nodes must promise (model rule `majority_tail`): the owner takes the best of their
// copies, and makes a majority hold it as its own log before it returns. Refused (a *Refused
// of kind fenced) if a majority promised a newer owner, of kind deleted if the stream is
// deleted below epoch; a door's refusal of the request (the gateway serves no owner) is said
// as it is.
func (cl *Client) Takeover(ctx context.Context, stream string, epoch uint64) (*Owner, error) {
	_, r, err := cl.control(ctx, 0, control{Op: "nodes", Stream: stream})
	if err == nil && r.Op != "nodes" {
		err = fmt.Errorf("precog: unexpected %s response", r.Op)
	}
	if err != nil {
		return nil, fmt.Errorf("precog: no node said which nodes the stream has: %w", err)
	}
	need := len(r.Nodes)/2 + 1
	promise, _ := json.Marshal(ownReq{Op: "promise", Stream: stream, Epoch: epoch})
	answers, err := cl.copies(ctx, promise)
	if err != nil {
		return nil, err
	}
	var cs []nodeCopy
	var why []*Refused
	for n, a := range answers {
		switch {
		case a == nil:
		case a.Refused != nil:
			why = append(why, a.Refused)
		default:
			cs = append(cs, nodeCopy{n, a.Log, a.Held})
		}
	}
	if len(cs) < need {
		return nil, refused(why, len(cs), need)
	}
	// (every node: one down now takes the log when it is back)
	o := &Owner{cl: cl, stream: stream, epoch: epoch, held: make([]uint64, len(cl.addrs)), need: need}
	// the copy taken is now the owner's log: a majority takes it, with what it lacks of it. A
	// node that missed a delete hands over what the delete forgot, which the nodes that have it
	// refuse: the copies that name a log below the floor they refuse by are passed over, and
	// the best of the others taken (model rule `delete_refuses`)
	floor := uint64(0)
	for {
		var live []nodeCopy
	copies:
		for _, c := range cs {
			for _, r := range c.log {
				if r[0] < floor {
					continue copies
				}
			}
			live = append(live, c)
		}
		var b nodeCopy
		if c := best(live); c != nil {
			b = *c
		}
		o.log, o.len = runs(b, epoch), b.held
		synced, deleted := 0, floor
		for i := range o.held {
			h, err := o.sync(ctx, i, b.node)
			var r *Refused
			if err == nil && h >= o.len {
				synced++
			} else if errors.As(err, &r) && r.Kind == RefusedDeleted {
				deleted = max(deleted, r.Epoch)
			}
		}
		if synced >= need {
			o.acked = o.len
			o.tell()
			return o, nil
		}
		if deleted <= floor {
			return nil, fmt.Errorf("precog: %d of the %d nodes needed took the log", synced, need)
		}
		floor = deleted
	}
}

func (o *Owner) Epoch() uint64 { return o.epoch }

// Len is the sequence number the next event takes: every one below it is acknowledged.
func (o *Owner) Len() uint64 { return o.len }

// Append appends events at the next sequence numbers: the first of them, once a majority of
// the stream's nodes hold the log through it. An owner superseded at a majority is refused (a
// *Refused of kind fenced) and stores nothing a reader will read. An outcome that is not known
// leaves the owner to take over again (a new Owner).
func (o *Owner) Append(ctx context.Context, events []OwnedEvent) (uint64, error) {
	if o.poisoned {
		return 0, errors.New("precog: an earlier append's outcome is unknown: take over again")
	}
	seq := o.len
	ps := make([]pending, len(events))
	for i, e := range events {
		ps[i] = pending{time: e.TimeUs, payload: e.Payload}
	}
	b, err := encodeBatch(logID{o.stream, ownerWriter, o.epoch}, seq, ps, false)
	if err != nil {
		return 0, err
	}
	end := seq + uint64(len(events))
	answers, _ := o.cl.copies(ctx, o.own(b))
	got, why := 0, []*Refused(nil)
	for i, a := range answers {
		switch {
		case a == nil:
		case a.Refused != nil:
			why = append(why, a.Refused)
		default:
			o.held[i] = a.Held
			if a.Held >= end {
				got++
			}
		}
	}
	// a node behind (down for a while) takes what it lacks from one that holds it
	if got < o.need {
		from := -1
		for i, h := range o.held {
			if h >= end {
				from = i
				break
			}
		}
		for i := 0; from >= 0 && i < len(o.held); i++ {
			if o.held[i] < end {
				if h, err := o.sync(ctx, i, from); err == nil && h >= end {
					got++
				}
			}
		}
	}
	if got < o.need {
		o.poisoned = true
		return 0, refused(why, got, o.need)
	}
	o.len, o.acked = end, end
	o.tell()
	return seq, nil
}

// Read is the log's events from sequence number from, at most about maxBytes of them, from a
// node that holds the log through its end.
func (o *Owner) Read(ctx context.Context, from uint64, maxBytes uint32) ([]Event, error) {
	node := -1
	for i, h := range o.held {
		if h >= o.len {
			node = i
			break
		}
	}
	if node < 0 {
		return nil, errors.New("precog: no node holds the log")
	}
	var out []Event
	bytes := 0
	for seq := from; seq < o.len; {
		got, err := o.fetch(ctx, node, seq, maxBytes)
		if err != nil {
			return nil, err
		}
		if len(got) == 0 {
			return nil, fmt.Errorf("precog: node %d holds nothing at %d", node, seq)
		}
		for _, b := range got {
			bytes += len(b.raw)
			out = append(out, b.events...)
			seq = b.end
		}
		if bytes >= int(maxBytes) {
			break
		}
	}
	return out, nil
}

// ownReq is Control::Promise and Control::Own as JSON.
type ownReq struct {
	Op     string      `json:"op"`
	Stream string      `json:"stream"`
	Epoch  uint64      `json:"epoch"`
	Log    [][2]uint64 `json:"log,omitempty"`
	Batch  numbers     `json:"batch,omitempty"`
	Acked  uint64      `json:"acked,omitempty"` // (#468; serde's default 0 when absent)
	Gone   uint64      `json:"gone,omitempty"`
}

// numbers is bytes as serde's Vec<u8>: an array of numbers.
type numbers []byte

func (b numbers) MarshalJSON() ([]byte, error) {
	out := make([]byte, 0, 2+4*len(b))
	out = append(out, '[')
	for i, x := range b {
		if i > 0 {
			out = append(out, ',')
		}
		out = strconv.AppendUint(out, uint64(x), 10)
	}
	return append(out, ']'), nil
}

// fetchLog is Control::FetchLog as JSON.
type fetchLog struct {
	Op  string `json:"op"`
	Log struct {
		Stream string `json:"stream"`
		Writer string `json:"writer"`
		Epoch  uint64 `json:"epoch"`
	} `json:"log"`
	FromSeq  uint64 `json:"from_seq"`
	MaxBytes uint32 `json:"max_bytes"`
}

// own is the owner's Control::Own, with batch if any.
func (o *Owner) own(batch []byte) []byte {
	b, _ := json.Marshal(ownReq{Op: "own", Stream: o.stream, Epoch: o.epoch, Log: o.log, Batch: batch, Acked: o.acked})
	return b
}

// tell tells every node what the owner knows acknowledged, in the background: the next request
// carries it too, but an owner that goes idle would otherwise leave its last append unread.
func (o *Owner) tell() {
	cl, own := o.cl, o.own(nil)
	go func() {
		for n := range cl.addrs {
			_, _ = cl.ask(context.Background(), n, own)
		}
	}()
}

// ask sends node a request a copy answers.
func (cl *Client) ask(ctx context.Context, node int, body []byte) (*controlResp, error) {
	f, err := cl.call(ctx, node, kindControl, body)
	if err != nil {
		return nil, err
	}
	var r controlResp
	if f.kind != kindControlResp {
		return nil, fmt.Errorf("precog: unexpected frame kind %d", f.kind)
	}
	if err := json.Unmarshal(f.body, &r); err != nil {
		return nil, err
	}
	if r.Op != "copy" {
		return nil, fmt.Errorf("precog: unexpected %s response", r.Op)
	}
	return &r, nil
}

// copies asks every node at once: each one's copy as it answered (nil: no answer, or not one
// of the stream's), and the request's own refusal (a door's, a token's), said as it is, not as
// nodes that did not answer.
func (cl *Client) copies(ctx context.Context, body []byte) ([]*controlResp, error) {
	out := make([]*controlResp, len(cl.addrs))
	errs := make([]error, len(cl.addrs))
	var wg sync.WaitGroup
	for n := range cl.addrs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[n], errs[n] = cl.ask(ctx, n, body)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil && strings.Contains(err.Error(), "forbidden") {
			return out, err
		}
	}
	return out, nil
}

// fetched is a batch of the log as a node sent it.
type fetched struct {
	raw []byte
	*batch
}

// fetchBound is the epoch of the run that holds seq, and where a fetch from it ends: the run's
// end, no further than len, where the log is acknowledged (the owner's own run has no end, and
// past len is an append whose outcome is unknown).
func fetchBound(log [][2]uint64, len, seq uint64) (uint64, uint64) {
	epoch, end := runOf(log, seq)
	return epoch, min(end, len)
}

// fetch is the batches of the log from seq that node from holds, up to their run's end or len.
func (o *Owner) fetch(ctx context.Context, from int, seq uint64, maxBytes uint32) ([]fetched, error) {
	epoch, end := fetchBound(o.log, o.len, seq)
	req := fetchLog{Op: "fetch_log", FromSeq: seq, MaxBytes: maxBytes}
	req.Log.Stream, req.Log.Writer, req.Log.Epoch = o.stream, ownerWriter, epoch
	body, _ := json.Marshal(req)
	f, err := o.cl.call(ctx, from, kindControl, body)
	if err != nil {
		return nil, err
	}
	if f.kind != kindBatches {
		return nil, fmt.Errorf("precog: %s", f.body)
	}
	var out []fetched
	for b := f.body; len(b) >= 4; {
		n := int(binary.LittleEndian.Uint32(b))
		if len(b)-4 < n {
			return nil, errors.New("precog: truncated batches")
		}
		x, err := parseBatch(b[4 : 4+n])
		if err != nil {
			return nil, err
		}
		if x.first >= seq && x.end <= end {
			out = append(out, fetched{b[4 : 4+n], x})
		}
		b = b[4+n:]
	}
	return out, nil
}

// sync has node i take the owner's log (model `Adopt`), and each batch it lacks of it, from
// node from: how far it then holds the log.
func (o *Owner) sync(ctx context.Context, i, from int) (uint64, error) {
	r, err := o.cl.ask(ctx, i, o.own(nil))
	if err != nil {
		return 0, err
	}
	if r.Refused != nil {
		return 0, r.Refused
	}
	held := r.Held
	for held < o.len {
		got, err := o.fetch(ctx, from, held, 1<<20)
		if err != nil {
			return 0, err
		}
		// what node from lacks from held on (of the run, or up to the first batch it has)
		// went with its retention, as it holds the log past it: gone at node i too (model
		// `skip_trimmed`; else a node down while the others' retention ran is never brought up)
		_, first := fetchBound(o.log, o.len, held)
		if len(got) > 0 {
			first = got[0].first
		}
		if first > held {
			req := ownReq{Op: "own", Stream: o.stream, Epoch: o.epoch, Log: o.log, Acked: o.acked, Gone: first}
			body, _ := json.Marshal(req)
			r, err := o.cl.ask(ctx, i, body)
			if err != nil {
				return 0, err
			}
			if r.Refused != nil {
				return 0, r.Refused
			}
			if r.Held < first {
				return 0, fmt.Errorf("precog: node %d took nothing at %d", i, held)
			}
			held = r.Held
			continue
		}
		for _, b := range got {
			// (one it holds past a gap: the append that found it behind sent it)
			if b.end <= held {
				continue
			}
			r, err := o.cl.ask(ctx, i, o.own(b.raw))
			if err != nil {
				return 0, err
			}
			if r.Refused != nil {
				return 0, r.Refused
			}
			if r.Held <= held {
				return 0, fmt.Errorf("precog: node %d took nothing at %d", i, held)
			}
			held = r.Held
		}
	}
	o.held[i] = held
	return held, nil
}
