package fiber

// Owned streams: one owner per stream gives its events dense sequence numbers, and an owner
// that takes over fences the one it supersedes, which stops at its next batch. A port of the
// Rust SDK's owner (clients/rust/src/owned.rs), which is the reference; the protocol is
// fiber's crates/models/src/owned.rs (`OwnedStreams`): Takeover is its `Promise` and `Own`
// actions, Append its `Append` and `Adopt`; each node's side is fiber_node::owned::Copy.
//
// An owner talks to each of the stream's nodes itself. Its log is runs of (owner epoch, first
// sequence number): the log of the copy it took over, cut where that copy held it, then its
// own epoch's. A batch is acknowledged once a majority of the stream's nodes hold the log
// through it.

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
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
		return fmt.Sprintf("fiber: fenced: an owner of epoch %d took over", r.Epoch)
	case RefusedDeleted:
		return fmt.Sprintf("fiber: the stream is deleted below epoch %d", r.Epoch)
	}
	return "fiber: not a log of the owner's"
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
	return fmt.Errorf("fiber: a refusal of %s", b)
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
		return fmt.Errorf("fiber: %d of the %d nodes needed answered", got, need)
	}
	return fmt.Errorf("fiber: %d of the %d nodes needed: %w", got, need, worst)
}

// nodeCopy is a node's copy as it answered: its index, its runs, how far it holds them.
type nodeCopy struct {
	node int
	log  [][2]uint64
	held uint64
	ckpt *uint64
}

// best is the copy an owner takes over from: the one whose log is of the newest owner, then
// the one that holds it furthest (model rule `stamp_epoch`: by the epoch of the log a copy
// took, not by its last entry's writer). The log's epoch is that of its last run starting at
// or below what the copy holds (rule `rank_held`): a copy that took a newer owner's runs and
// holds less than their inherited prefix ranks by the run it holds to, never above an older
// copy holding an acknowledged entry.
func best(copies []nodeCopy) *nodeCopy {
	key := func(c *nodeCopy) [2]uint64 {
		for i := len(c.log) - 1; i >= 0; i-- {
			if c.log[i][1] <= c.held {
				return [2]uint64{c.log[i][0], c.held}
			}
		}
		return [2]uint64{0, c.held}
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

// fromZero is whether a copy's runs are a log of the owner's: none, or the first from 0 (else
// runOf finds no run below it). One that is not is passed over as malformed, never taken over.
func fromZero(log [][2]uint64) bool { return len(log) == 0 || log[0][1] == 0 }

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
	panic("fiber: a log starts at 0")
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
	// the stream's latest checkpoint the owner knows acknowledged (F1-4), told with every
	// request (Control::Own's ckpt, model rule `ckpt_acked`), and the node that handed it at
	// the takeover, which keeps it (-1: the owner's own, which every node of its log holds)
	ckpt     *uint64
	ckptNode int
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
		err = fmt.Errorf("fiber: unexpected %s response", r.Op)
	}
	if err != nil {
		return nil, fmt.Errorf("fiber: no node said which nodes the stream has: %w", err)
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
		case !fromZero(a.Log):
			why = append(why, &Refused{Kind: RefusedMalformed})
		default:
			cs = append(cs, nodeCopy{n, a.Log, a.Held, a.Ckpt})
		}
	}
	if len(cs) < need {
		return nil, refused(why, len(cs), need)
	}
	// (every node: one down now takes the log when it is back)
	o := &Owner{cl: cl, stream: stream, epoch: epoch, held: make([]uint64, len(cl.addrs)), need: need, ckptNode: -1}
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
		// the latest checkpoint a copy handed over, and its node (the model's `Promise`: a
		// node's is acknowledged, so the owner's log holds it)
		o.ckpt, o.ckptNode = nil, -1
		for _, c := range live {
			if c.ckpt != nil && *c.ckpt < o.len && (o.ckpt == nil || *c.ckpt > *o.ckpt) {
				o.ckpt, o.ckptNode = c.ckpt, c.node
			}
		}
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
			return nil, fmt.Errorf("fiber: %d of the %d nodes needed took the log", synced, need)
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
	return o.append(ctx, events, false)
}

// ControlEvent is an owned stream's control event (fiber's the design notes, "Control
// events"; Rust's owned::ControlEvent): an event whose payload is JSON with a "type". Type
// "checkpoint": State, the owner's state; "handoff": the owner of epoch FromEpoch hands the
// stream to To, with Note (advisory: it fences no one); "fork": a fork of From at At.
type ControlEvent struct {
	Type      string
	State     json.RawMessage
	FromEpoch uint64
	To, Note  string
	From      string
	At        uint64
}

// ParseControlEvent is the control event payload is, or false: another event.
func ParseControlEvent(payload []byte) (ControlEvent, bool) {
	var v map[string]json.RawMessage
	if json.Unmarshal(payload, &v) != nil {
		return ControlEvent{}, false
	}
	var e ControlEvent
	field := func(k string, to any) bool {
		raw, ok := v[k]
		return ok && json.Unmarshal(raw, to) == nil
	}
	if !field("type", &e.Type) {
		return ControlEvent{}, false
	}
	var ok bool
	switch e.Type {
	case "checkpoint":
		e.State, ok = v["state"]
	case "handoff":
		ok = field("from", &e.FromEpoch) && field("to", &e.To) && field("note", &e.Note)
	case "fork":
		ok = field("from", &e.From) && field("at", &e.At)
	}
	return e, ok
}

// Checkpoint appends a checkpoint of state (JSON) at time timeUs, as Append does: once
// acknowledged it is the stream's latest, which the owner tells the nodes with its next request
// (model rule `ckpt_acked`): each keeps the log from it (`keep_checkpoint`), and a takeover is
// handed it (ReadCheckpoint). Its sequence number.
func (o *Owner) Checkpoint(ctx context.Context, timeUs uint64, state json.RawMessage) (uint64, error) {
	p, err := json.Marshal(map[string]any{"type": "checkpoint", "state": state})
	if err != nil {
		return 0, err
	}
	return o.append(ctx, []OwnedEvent{{timeUs, p}}, true)
}

// Handoff appends a handoff from this owner to to, with note, at time timeUs, as Append does:
// advisory, it fences no one; the next owner reads it (LastHandoff) while it is the stream's
// last event. Its sequence number.
func (o *Owner) Handoff(ctx context.Context, timeUs uint64, to, note string) (uint64, error) {
	p, _ := json.Marshal(map[string]any{"type": "handoff", "from": o.epoch, "to": to, "note": note})
	return o.append(ctx, []OwnedEvent{{timeUs, p}}, false)
}

// CheckpointSeq is the stream's latest checkpoint the owner knows, and whether there is one.
func (o *Owner) CheckpointSeq() (uint64, bool) {
	if o.ckpt == nil {
		return 0, false
	}
	return *o.ckpt, true
}

// ReadCheckpoint is the stream's latest checkpoint the owner knows, read (ok false: none): from
// the node that handed it over at the takeover, which keeps it, or for the owner's own from a
// node of its log.
func (o *Owner) ReadCheckpoint(ctx context.Context) (seq uint64, state json.RawMessage, ok bool, err error) {
	k, ok := o.CheckpointSeq()
	if !ok {
		return 0, nil, false, nil
	}
	e, err := o.eventAt(ctx, o.ckptNode, k)
	if err != nil {
		return 0, nil, false, err
	}
	c, isCkpt := ParseControlEvent(e)
	if e == nil || !isCkpt || c.Type != "checkpoint" {
		return 0, nil, false, fmt.Errorf("fiber: no checkpoint at %d", k)
	}
	return k, c.State, true, nil
}

// LastHandoff is the stream's last event if it is a handoff and retention left it (ok false:
// none). A handoff followed by any event is no longer the last word.
func (o *Owner) LastHandoff(ctx context.Context) (seq uint64, h ControlEvent, ok bool, err error) {
	if o.len == 0 {
		return 0, ControlEvent{}, false, nil
	}
	e, err := o.eventAt(ctx, -1, o.len-1)
	if err != nil {
		return 0, ControlEvent{}, false, err
	}
	h, ok = ParseControlEvent(e)
	return o.len - 1, h, ok && h.Type == "handoff", nil
}

// eventAt is the payload of the log's event at seq (nil: retention took it), from node (-1: a
// node that holds the log through its end).
func (o *Owner) eventAt(ctx context.Context, node int, seq uint64) ([]byte, error) {
	for i, h := range o.held {
		if node < 0 && h >= o.len {
			node = i
		}
	}
	if node < 0 {
		return nil, errors.New("fiber: no node holds the log")
	}
	got, err := o.fetch(ctx, node, seq, 1, true)
	if err != nil {
		return nil, err
	}
	for _, b := range got {
		for _, e := range b.events {
			if e.Seq == seq {
				return e.Payload, nil
			}
		}
	}
	return nil, nil
}

func (o *Owner) append(ctx context.Context, events []OwnedEvent, ckpt bool) (uint64, error) {
	if o.poisoned {
		return 0, errors.New("fiber: an earlier append's outcome is unknown: take over again")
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
	// (a refusal of the request, said as itself unless a majority took the batch all the same)
	answers, err := o.cl.copies(ctx, o.own(b))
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
		if err != nil {
			return 0, err
		}
		return 0, refused(why, got, o.need)
	}
	o.len, o.acked = end, end
	if ckpt {
		o.ckpt, o.ckptNode = &seq, -1
	}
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
		return nil, errors.New("fiber: no node holds the log")
	}
	var out []Event
	bytes := 0
	for seq := from; seq < o.len; {
		// (from the batch that holds seq: from may be inside one, and its events before from
		// are let go)
		got, err := o.fetch(ctx, node, seq, maxBytes, true)
		if err != nil {
			return nil, err
		}
		if len(got) == 0 {
			return nil, fmt.Errorf("fiber: node %d holds nothing at %d", node, seq)
		}
		for _, b := range got {
			bytes += len(b.raw)
			for _, e := range b.events {
				if e.Seq >= from {
					out = append(out, e)
				}
			}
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
	Acked  uint64      `json:"acked,omitempty"` // (serde's default 0 when absent)
	Gone   uint64      `json:"gone,omitempty"`
	Ckpt   *uint64     `json:"ckpt,omitempty"` // (F1-4; serde's default None when absent)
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
	b, _ := json.Marshal(ownReq{Op: "own", Stream: o.stream, Epoch: o.epoch, Log: o.log, Batch: batch, Acked: o.acked, Ckpt: o.ckpt})
	return b
}

// tell tells every node what the owner knows acknowledged, in the background: the next request
// carries it too, but an owner that goes idle would otherwise leave its last append unread.
func (o *Owner) tell() {
	cl, own := o.cl, o.own(nil)
	go func() {
		for n := range cl.addrs {
			_, _ = cl.ask(cl.ctx, n, own)
		}
	}()
}

// toldWait is the longest Told waits for the nodes to answer (Rust's TOLD_WAIT).
const toldWait = 500 * time.Millisecond

// Told tells every node what the owner knows acknowledged, as Append does in the background,
// and waits for them to answer: once it returns, a reader of each node that answered reads
// through the owner's last append (one that did not hears it with the owner's next request).
// Best effort: it waits toldWait at most. Its error is ctx's (Rust's Owner::told).
func (o *Owner) Told(ctx context.Context) error {
	wait, cancel := context.WithTimeout(ctx, toldWait)
	defer cancel()
	own := o.own(nil)
	var wg sync.WaitGroup
	for n := range o.cl.addrs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = o.cl.ask(wait, n, own)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

// ask sends node a request a copy answers.
func (cl *Client) ask(ctx context.Context, node int, body []byte) (*controlResp, error) {
	f, err := cl.call(ctx, node, kindControl, body)
	if err != nil {
		return nil, err
	}
	var r controlResp
	if f.kind != kindControlResp {
		return nil, fmt.Errorf("fiber: unexpected frame kind %d", f.kind)
	}
	if err := json.Unmarshal(f.body, &r); err != nil {
		return nil, err
	}
	if r.Op != "copy" {
		return nil, fmt.Errorf("fiber: unexpected %s response", r.Op)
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

// fetch is the batches of the log from seq that node from holds, up to their run's end or len:
// from the one that holds seq if holding, else from the first that starts at seq or past it.
func (o *Owner) fetch(ctx context.Context, from int, seq uint64, maxBytes uint32, holding bool) ([]fetched, error) {
	if seq < o.log[0][1] { // (a log handed over by a copy need not start at 0: runOf has no run)
		return nil, fmt.Errorf("fiber: %d is below the log, which starts at %d", seq, o.log[0][1])
	}
	epoch, end := fetchBound(o.log, o.len, seq)
	req := fetchLog{Op: "fetch_log", FromSeq: seq, MaxBytes: maxBytes}
	req.Log.Stream, req.Log.Writer, req.Log.Epoch = o.stream, ownerWriter, epoch
	body, _ := json.Marshal(req)
	f, err := o.cl.call(ctx, from, kindControl, body)
	if err != nil {
		return nil, err
	}
	if f.kind != kindBatches {
		return nil, fmt.Errorf("fiber: %s", f.body)
	}
	var out []fetched
	for b := f.body; len(b) >= 4; {
		n := int(binary.LittleEndian.Uint32(b))
		if len(b)-4 < n {
			return nil, errors.New("fiber: truncated batches")
		}
		x, err := parseBatch(b[4 : 4+n])
		if err != nil {
			return nil, err
		}
		// (the node answers from the batch that holds seq)
		if (holding && x.end > seq || !holding && x.first >= seq) && x.end <= end {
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
		got, err := o.fetch(ctx, from, held, 1<<20, false)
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
			req := ownReq{Op: "own", Stream: o.stream, Epoch: o.epoch, Log: o.log, Acked: o.acked, Gone: first, Ckpt: o.ckpt}
			body, _ := json.Marshal(req)
			r, err := o.cl.ask(ctx, i, body)
			if err != nil {
				return 0, err
			}
			if r.Refused != nil {
				return 0, r.Refused
			}
			if r.Held < first {
				return 0, fmt.Errorf("fiber: node %d took nothing at %d", i, held)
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
			if r.Held < b.end {
				return 0, fmt.Errorf("fiber: node %d took nothing at %d", i, held)
			}
			held = r.Held
		}
	}
	o.held[i] = held
	return held, nil
}

// A ForkRefused's kinds (Rust's owned::ForkRefused; the gateway's 409 codes).
const (
	ForkNotOwned  = "not_owned"  // the stream forked is not owned
	ForkBeyondEnd = "beyond_end" // past the stream's end: it has Len events
	ForkConflict  = "conflict"   // the stream forked to is a fork of it at another point
	ForkExists    = "exists"     // the stream forked to is no fork of it
)

// ForkRefused is a fork refused before anything was taken over: errors.As finds it in Fork's
// error.
type ForkRefused struct {
	Kind string
	Len  uint64 // ForkBeyondEnd: how many events the stream forked has
}

func (r *ForkRefused) Error() string {
	if r.Kind == ForkBeyondEnd {
		return fmt.Sprintf("fiber: fork refused: %s (the stream has %d events)", r.Kind, r.Len)
	}
	return "fiber: fork refused: " + r.Kind
}

// forkEvent is the event a fork of from at at writes at at: serde_json's bytes of Rust's
// owned::fork_event (keys in order; in a string, only `"`, `\` and control characters escaped,
// \b \t \n \f \r short and the rest \u00xx), so that a fork one SDK cut short another goes on
// with.
func forkEvent(from string, at uint64) []byte {
	b := fmt.Appendf(nil, `{"at":%d,"from":"`, at)
	for _, r := range from {
		switch {
		case r == '"' || r == '\\':
			b = append(b, '\\', byte(r))
		case r < 0x20:
			if c := strings.IndexRune("\b\t\n\f\r", r); c >= 0 {
				b = append(b, '\\', "btnfr"[c])
			} else {
				b = fmt.Appendf(b, `\u%04x`, r)
			}
		default:
			b = utf8.AppendRune(b, r)
		}
	}
	return append(b, `","type":"fork"}`...)
}

// forkBatchBytes is the bytes of the events a fork copies at most in one append (Rust's
// FORK_BATCH_BYTES).
const forkBatchBytes = 256 << 10

// Fork forks owned stream from at sequence number at to owned stream to (Rust's Client::fork
// and owned::fork; the model is fiber's crates/models/src/fork.rs, Forks): to reads as from's
// first at events, times and bytes alike, then forkEvent at at. It returns to's owner, at the
// wall clock's epoch, whose events go on at at+1; nil and no error if to already is this fork
// whole (a retry after it finished), whose owner keeps it. Asked again after a fork cut short,
// it goes on from where the copy got to. Refused (a *ForkRefused) before anything is taken
// over. Not cancel-safe midway: a ctx cancelled while it copies leaves to claimed with part of
// the copy and no fork event, which readers read and the next Fork of (from, at, to) goes on
// from.
func (cl *Client) Fork(ctx context.Context, from string, at uint64, to string) (*Owner, error) {
	owned := func(stream string) ([]nodeCopy, error) {
		req, _ := json.Marshal(map[string]string{"op": "owned", "stream": stream})
		answers, err := cl.copies(ctx, req)
		var cs []nodeCopy
		for n, a := range answers {
			if a != nil && a.Refused == nil && fromZero(a.Log) {
				cs = append(cs, nodeCopy{n, a.Log, a.Held, a.Ckpt})
			}
		}
		return cs, err
	}
	// A owned, and held as far as at by a node: else refused before anything is read
	cs, err := owned(from)
	if err != nil {
		return nil, err
	}
	isOwned, held := false, uint64(0)
	for _, c := range cs {
		isOwned = isOwned || len(c.log) > 0
		held = max(held, c.held)
	}
	if !isOwned {
		return nil, &ForkRefused{Kind: ForkNotOwned}
	}
	if at > held {
		return nil, &ForkRefused{Kind: ForkBeyondEnd, Len: held}
	}
	fork := forkEvent(from, at)
	// Start(c): B as its readers read it, against A, before anything is claimed (rules
	// `check_prefix`, `committed_only`, `hide_superseded`)
	a, b := cl.seqs(from), cl.seqs(to)
	k := uint64(0)
	// step compares B's event k with A's (none at at): done once it is this fork's event
	step := func(e Event) (bool, error) {
		var x *Event
		if k < at {
			if x, err = a.next(ctx); err != nil {
				return false, err
			} else if x == nil {
				return false, &ForkRefused{Kind: ForkBeyondEnd, Len: k}
			}
		}
		switch {
		case x != nil && x.EventTimeUs == e.EventTimeUs && bytes.Equal(x.Payload, e.Payload):
		case x == nil && bytes.Equal(e.Payload, fork):
			return true, nil
		case k == 0:
			return false, &ForkRefused{Kind: ForkExists}
		default:
			return false, &ForkRefused{Kind: ForkConflict}
		}
		k++
		return false, nil
	}
	for {
		e, err := b.next(ctx)
		if err != nil {
			return nil, err
		}
		if e == nil {
			break
		}
		if done, err := step(*e); done || err != nil {
			return nil, err
		}
	}
	if b.plain {
		return nil, &ForkRefused{Kind: ForkExists}
	}
	// what B's best copy holds past what its readers read (an owner's appends no reader was
	// told of yet), compared as well before anything is claimed
	if cs, err = owned(to); err != nil {
		return nil, err
	}
	if c := best(cs); c != nil && len(c.log) > 0 {
		peek := &Owner{cl: cl, stream: to, log: c.log, len: c.held}
		for k < c.held {
			got, err := peek.fetch(ctx, c.node, k, 1<<20, false)
			if err != nil {
				return nil, err
			}
			if len(got) == 0 {
				return nil, fmt.Errorf("fiber: node %d holds nothing of %s at %d", c.node, to, k)
			}
			for _, f := range got {
				for _, e := range f.events {
					if done, err := step(e); done || err != nil {
						return nil, err
					}
				}
			}
		}
	}
	o, err := cl.Own(ctx, to)
	if err != nil {
		return nil, err
	}
	// B's owner holds what was compared, no more and no less: an append past the look (a
	// writer's, raced) is no fork's, and the next ask compares it
	if o.Len() != k {
		return nil, fmt.Errorf("fiber: %s changed as it was compared: ask again", to)
	}
	// Copy(c): A's events from B's length (rule `resume_len`), a batch an append; fenced by a
	// newer claim of B (rule `fence`)
	for k < at {
		var batch []OwnedEvent
		size := 0
		for k+uint64(len(batch)) < at {
			e, err := a.peek(ctx)
			if err != nil {
				return nil, err
			}
			if e == nil || len(batch) > 0 && size+len(e.Payload) > forkBatchBytes {
				break
			}
			size += len(e.Payload)
			batch = append(batch, OwnedEvent{e.EventTimeUs, e.Payload})
			_, _ = a.next(ctx)
		}
		if len(batch) == 0 {
			return nil, &ForkRefused{Kind: ForkBeyondEnd, Len: k}
		}
		if _, err := o.Append(ctx, batch); err != nil {
			return nil, err
		}
		k += uint64(len(batch))
	}
	// Finish(c): the fork event at at (rule `stop_at`)
	if _, err := o.Append(ctx, []OwnedEvent{{uint64(time.Now().UnixMicro()), fork}}); err != nil {
		return nil, err
	}
	return o, nil
}

// aheadBytes is the bytes of an owned stream's events a reader holds ahead of the next sequence
// number before it gives up (Rust's AHEAD_BYTES).
// Limitation: 64 MiB, as Rust's; read the logs in the order of the runs if a fork needs more.
const aheadBytes = 64 << 20

// seqs is an owned stream's events by sequence number from 0, as its readers read them (Rust's
// Seqs). plain: it holds a writer's events too.
type seqs struct {
	c     *Consumer
	at    uint64
	ahead map[uint64]Event
	bytes int
	done  bool
	plain bool
}

func (cl *Client) seqs(stream string) *seqs {
	return &seqs{c: cl.ConsumerAt(stream, Cursor{}), ahead: map[uint64]Event{}}
}

// peek is the next event, nil once the readers read no further.
func (s *seqs) peek(ctx context.Context) (*Event, error) {
	for _, ok := s.ahead[s.at]; !s.done && !ok; _, ok = s.ahead[s.at] {
		evs, err := s.c.Poll(ctx, 1<<20)
		if err != nil {
			return nil, err
		}
		s.done = len(evs) == 0
		for _, e := range evs {
			if e.Writer != ownerWriter {
				s.plain = true
			} else if e.Seq >= s.at {
				s.bytes += len(e.Payload)
				s.ahead[e.Seq] = e
			}
		}
		if s.bytes > aheadBytes {
			return nil, fmt.Errorf("fiber: read %d bytes ahead of %d", s.bytes, s.at)
		}
	}
	if e, ok := s.ahead[s.at]; ok {
		return &e, nil
	}
	return nil, nil
}

func (s *seqs) next(ctx context.Context) (*Event, error) {
	e, err := s.peek(ctx)
	if e != nil {
		delete(s.ahead, s.at)
		s.at++
		s.bytes -= len(e.Payload)
	}
	return e, err
}
