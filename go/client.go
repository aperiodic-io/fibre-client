// Package fiber is a Go client for Fiber's native protocol, mirroring the Rust SDK
// (fiber's crates/client):
//
//   - Producer: batches events of one writer log, each with a dedup id, and appends them durably
//     on 2 nodes. A stream's producers all prefer the same node (xxh3(stream) % nodes), so two
//     producer replicas' copies of an event meet one dedup index. A failed append is retried
//     with the same bytes on the next node, which is idempotent.
//   - Consumer: reads a stream from a cursor that is valid on every node, from the stream's
//     nodes (an empty page is the end only when none of them has more); folds the epochs of a
//     writer that started again; starts at a committed position, the beginning, the end or a
//     time; commits.
//   - Client.Latest: a compacted stream's newest value of every key.
//   - Client.Own: an owned stream's owner, who numbers its events densely and fences the one it
//     takes over from (owned.go, a port of the Rust SDK's owner).
package fiber

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/zeebo/xxh3"
)

const (
	// MaxInFlight is how many batches a producer keeps waiting for their acks.
	MaxInFlight = 8
	// MaxBatchEvents is the events per batch before IsFull asks for a flush.
	MaxBatchEvents = 4096
	// MaxBatchBytes is the bytes per batch before IsFull asks for a flush.
	MaxBatchBytes = 1 << 20

	rpcTimeout     = 1500 * time.Millisecond
	appendDeadline = 30 * time.Second

	// maxCursorLogs is the most writer logs a node takes in a cursor (proto's MAX_CURSOR_LOGS).
	maxCursorLogs = 4096
	// folded is a cursor's mark: this epoch of the writer and every one below it are read.
	folded = ^uint64(0)
	// A cursor this long is folded before a read (Consumer.fold); a shorter one costs no
	// request. From foldNear, close to what a node takes, a fold is tried before every read,
	// at most once a foldRetry (crates/client's FOLD_AT, FOLD_NEAR, FOLD_RETRY).
	foldAt    = maxCursorLogs / 4
	foldNear  = maxCursorLogs - foldAt
	foldRetry = time.Second
	// nodesAge is how long a consumer reads from the stream's nodes it was told of.
	nodesAge = 10 * time.Second
)

// DedupKey is a dedup id as it travels: its 8-byte xxh3 (an empty id stays empty: never
// deduplicated).
func DedupKey(id []byte) []byte {
	if len(id) == 0 {
		return nil
	}
	return binary.LittleEndian.AppendUint64(nil, xxh3.Hash(id))
}

// Event is one event read from a stream.
type Event struct {
	Stream, Writer string
	Epoch, Seq     uint64
	EventTimeUs    uint64
	Payload        []byte
}

// Entry is a compacted stream's newest value of a key.
type Entry struct{ Key, Value []byte }

// Log names one writer log within a stream.
type Log struct {
	Writer string
	Epoch  uint64
}

// Cursor is a position in a stream valid on every node: the next sequence per writer log.
type Cursor map[Log]uint64

func (c Cursor) wire() *wireCursor {
	w := wireCursor{}
	for l, s := range c {
		w = append(w, wireEntry{l.Writer, l.Epoch, s})
	}
	sort.Slice(w, func(i, j int) bool {
		return w[i].Writer < w[j].Writer || w[i].Writer == w[j].Writer && w[i].Epoch < w[j].Epoch
	})
	return &w
}

// position is where c is in log l: its entry, else folded if a later epoch of the writer is
// the cursor's mark (store's position).
func position(c Cursor, l Log) (uint64, bool) {
	if s, ok := c[l]; ok {
		return s, true
	}
	for m, s := range c {
		if m.Writer == l.Writer && m.Epoch > l.Epoch && s == folded {
			return folded, true
		}
	}
	return 0, false
}

func cursorFromWire(w wireCursor) Cursor {
	c := Cursor{}
	for _, e := range w {
		c[Log{e.Writer, e.Epoch}] = e.Seq
	}
	return c
}

// Start is where a new consumer starts.
type Start struct {
	kind   int
	timeMs uint64
	or     *Start
}

const (
	startBeginning = iota
	startEnd
	startTime
	startCommitted
)

func Beginning() Start { return Start{kind: startBeginning} }
func End() Start       { return Start{kind: startEnd} }

// AtTime starts at the first batch logged at or after timeMs (ms since the epoch).
func AtTime(timeMs uint64) Start { return Start{kind: startTime, timeMs: timeMs} }

// Committed starts at the group's committed position, or at `or` if it has none.
func Committed(or Start) Start { return Start{kind: startCommitted, or: &or} }

// conn is one multiplexed connection: many requests in flight, responses matched by req_id.
type conn struct {
	nc      net.Conn
	wmu     sync.Mutex
	mu      sync.Mutex
	pending map[uint64]chan frame
	// a live feed's frames, by its req_id (its reader takes them: a full one holds this
	// connection's reads, and so the node's sends)
	feeds  map[uint64]chan frame
	nextID uint64
	err    error
	done   chan struct{}
	// appends waiting for its next AppendMany frame, and how many frames are unanswered
	qmu     sync.Mutex
	waiting []waiter
	out     int
}

// waiter is an append waiting for its frame: its Append body, and where its answer goes.
type waiter struct {
	body []byte
	ch   chan answer
}

type answer struct {
	f   frame
	err error
}

type frame struct {
	kind byte
	body []byte
}

// dial opens addr (tcp://host:port, or tls://host:port with tlsCfg: crypto/tls checks the node's
// certificate against its RootCAs and the host) and says hello.
func dial(ctx context.Context, addr, token string, tlsCfg *tls.Config) (*conn, error) {
	var nc net.Conn
	var err error
	if at, ok := strings.CutPrefix(addr, "tls://"); ok {
		nc, err = (&tls.Dialer{Config: tlsCfg}).DialContext(ctx, "tcp", at)
	} else {
		nc, err = new(net.Dialer).DialContext(ctx, "tcp", strings.TrimPrefix(addr, "tcp://"))
	}
	if err != nil {
		return nil, err
	}
	c := &conn{nc: nc, pending: map[uint64]chan frame{}, feeds: map[uint64]chan frame{}, nextID: 1, done: make(chan struct{})}
	go c.readLoop()
	body, _ := json.Marshal(hello{Token: token})
	// the node answers an accepted hello with an Ack of its protocol (empty before AppendMany)
	// and closes the connection otherwise; one below this client's would close it on a frame of
	// appends, and no release kept is one
	f, err := c.call(ctx, kindHello, body)
	if err != nil {
		c.fail(err)
		return nil, fmt.Errorf("fiber: hello to %s: %w", addr, err)
	}
	var proto uint32
	if len(f.body) >= 4 {
		proto = binary.LittleEndian.Uint32(f.body)
	}
	if proto < oldestPeerProtocol {
		err := fmt.Errorf("%w: %s: a node of peer protocol %d (0: its hello answer says none): this client speaks %d", ErrOldProtocol, addr, proto, peerProtocol)
		c.fail(err)
		return nil, err
	}
	return c, nil
}

func (c *conn) readLoop() {
	r := bufio.NewReaderSize(c.nc, 64<<10)
	var hdr [13]byte
	for {
		if _, err := io.ReadFull(r, hdr[:4]); err != nil {
			c.fail(err)
			return
		}
		n := binary.LittleEndian.Uint32(hdr[:4])
		if n < 9 || n > maxFrameBytes {
			c.fail(fmt.Errorf("fiber: bad frame length %d", n))
			return
		}
		if _, err := io.ReadFull(r, hdr[4:13]); err != nil {
			c.fail(err)
			return
		}
		body := make([]byte, n-9)
		if _, err := io.ReadFull(r, body); err != nil {
			c.fail(err)
			return
		}
		id := binary.LittleEndian.Uint64(hdr[5:13])
		c.mu.Lock()
		ch, call := c.pending[id]
		delete(c.pending, id)
		if !call {
			ch = c.feeds[id]
		}
		c.mu.Unlock()
		if ch != nil {
			select {
			case ch <- frame{hdr[4], body}:
			case <-c.done:
				return
			}
		}
	}
}

func (c *conn) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = fmt.Errorf("fiber: connection closed: %w", err)
		close(c.done)
		c.nc.Close()
	}
}

func (c *conn) call(ctx context.Context, kind byte, body []byte) (frame, error) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return frame{}, c.err
	}
	id := c.nextID
	c.nextID++
	ch := make(chan frame, 1)
	c.pending[id] = ch
	c.mu.Unlock()
	forget := func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}
	c.wmu.Lock()
	d, ok := ctx.Deadline()
	if ok {
		_ = c.nc.SetWriteDeadline(d)
	}
	_, err := c.nc.Write(encodeFrame(kind, id, body))
	if ok { // (this request's, not the shared connection's later writes')
		_ = c.nc.SetWriteDeadline(time.Time{})
	}
	c.wmu.Unlock()
	if err != nil {
		forget()
		c.fail(err)
		return frame{}, err
	}
	select {
	case f := <-ch:
		if f.kind == kindError {
			return f, fmt.Errorf("fiber: remote error: %s", f.body)
		}
		return f, nil
	case <-c.done:
		return frame{}, c.err
	case <-ctx.Done():
		forget()
		return frame{}, ctx.Err()
	}
}

// send writes one frame on id, as a feed's change.
func (c *conn) send(kind byte, id uint64, body []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, err := c.nc.Write(encodeFrame(kind, id, body))
	if err != nil {
		c.fail(err)
	}
	return err
}

// Client talks to every node of one cluster; connections are opened on first use.
type Client struct {
	addrs []string
	token string
	links []link
	// the client's lifetime: what runs in the background for it (an append in flight, an
	// owner's tell) ends at Close, and nothing dials after it
	ctx  context.Context
	stop context.CancelFunc
	// AppendWindow is how many AppendMany frames a node may have unanswered: the appends waiting
	// for it meanwhile go together in the next. 0: each append alone. Set it before the first
	// append.
	AppendWindow int
	// TLS is what a tls:// node is dialed with: its RootCAs the CAs the node's certificate is
	// checked against (nil: the system's), its ServerName the address's host when empty. Set
	// it before the first request.
	TLS *tls.Config
	// RPCTimeout is how long a request waits for its node's answer; AppendDeadline how long an
	// append is tried on the nodes in turn before it fails with its outcome unknown. Connect
	// sets them to 1.5 s and 30 s; 0 or less is that default too. Set them before the first
	// request.
	RPCTimeout, AppendDeadline time.Duration
}

type link struct {
	mu sync.Mutex
	c  *conn
}

// Connect makes a client for the nodes at `nodes` (tcp://host:port each, or tls://host:port of
// nodes that serve TLS: see TLS). It dials nothing yet.
func Connect(nodes []string, token string) (*Client, error) {
	if len(nodes) == 0 {
		return nil, errors.New("fiber: no nodes")
	}
	cl := &Client{token: token, links: make([]link, len(nodes)), AppendWindow: 8,
		RPCTimeout: rpcTimeout, AppendDeadline: appendDeadline}
	cl.ctx, cl.stop = context.WithCancel(context.Background())
	for _, n := range nodes {
		a, ok := strings.CutPrefix(n, "tcp://")
		if !ok {
			a, ok = strings.CutPrefix(n, "tls://")
		}
		if _, _, err := net.SplitHostPort(a); !ok || err != nil {
			return nil, fmt.Errorf("fiber: bad address (want tcp://host:port or tls://host:port): %s", n)
		}
		cl.addrs = append(cl.addrs, n)
	}
	return cl, nil
}

// Close closes every connection of the client's requests (in-flight ones fail) and ends what
// runs in the background for it; a Follow has a connection of its own, closed by its Close.
func (cl *Client) Close() error {
	cl.stop() // (first: a link dialing now holds its mu, and is failed below once it has it)
	for i := range cl.links {
		l := &cl.links[i]
		l.mu.Lock()
		if l.c != nil {
			l.c.fail(errors.New("client closed"))
			l.c = nil
		}
		l.mu.Unlock()
	}
	return nil
}

// preferred is the node a stream's clients try first.
func (cl *Client) preferred(stream string) int {
	return int(xxh3.HashString(stream) % uint64(len(cl.addrs)))
}

func (cl *Client) rpcTimeout() time.Duration {
	if cl.RPCTimeout > 0 {
		return cl.RPCTimeout
	}
	return rpcTimeout
}

func (cl *Client) appendDeadline() time.Duration {
	if cl.AppendDeadline > 0 {
		return cl.AppendDeadline
	}
	return appendDeadline
}

// dial opens a connection to node i, unless the client is closed; Close ends a dial (and its
// TLS handshake and hello) in flight.
func (cl *Client) dial(ctx context.Context, i int) (*conn, error) {
	if cl.ctx.Err() != nil {
		return nil, ErrClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(cl.ctx, cancel)()
	c, err := dial(ctx, cl.addrs[i], cl.token, cl.TLS)
	if err != nil && cl.ctx.Err() != nil {
		return nil, ErrClosed
	}
	return c, err
}

func (cl *Client) link(ctx context.Context, i int) (*conn, error) {
	l := &cl.links[i]
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.c != nil {
		select {
		case <-l.c.done:
		default:
			return l.c, nil
		}
	}
	c, err := cl.dial(ctx, i)
	if err != nil {
		return nil, err
	}
	l.c = c
	return c, nil
}

// call sends one request to node i; on any failure it drops the link, so a hung connection
// is not reused.
func (cl *Client) call(ctx context.Context, i int, kind byte, body []byte) (frame, error) {
	ctx, cancel := context.WithTimeout(ctx, cl.rpcTimeout())
	defer cancel()
	c, err := cl.link(ctx, i)
	if err != nil {
		return frame{}, err
	}
	f, err := c.call(ctx, kind, body)
	if err != nil {
		cl.drop(i, c, err)
	}
	return f, err
}

// drop takes c off link i, if it is still there, and fails it.
func (cl *Client) drop(i int, c *conn, err error) {
	l := &cl.links[i]
	l.mu.Lock()
	if l.c == c {
		l.c = nil
		c.fail(err)
	}
	l.mu.Unlock()
}

// appendOnce sends one attempt of an append to node i, and its answer: in the next AppendMany
// frame to it, with every append waiting when that frame goes, at most AppendWindow frames
// unanswered (fiber's crates/models/src/append_many.rs); alone, as an Append, with a window
// of 0.
func (cl *Client) appendOnce(ctx context.Context, i int, body []byte) (frame, error) {
	ctx, cancel := context.WithTimeout(ctx, cl.rpcTimeout())
	defer cancel()
	c, err := cl.link(ctx, i)
	if err != nil {
		return frame{}, err
	}
	if cl.AppendWindow <= 0 {
		return cl.call(ctx, i, kindAppend, body)
	}
	ch := make(chan answer, 1)
	c.qmu.Lock()
	c.waiting = append(c.waiting, waiter{body, ch})
	start := c.out < cl.AppendWindow
	if start {
		c.out++
	}
	c.qmu.Unlock()
	if start {
		go cl.flush(i, c)
	}
	select {
	case a := <-ch:
		return a.f, a.err
	case <-ctx.Done():
		return frame{}, ctx.Err()
	}
}

// flush sends node i what waits for it on c, a frame at a time, until nothing does: a frame of
// one as an Append. Ack k is append k's, and an answer that is not one ack each fails them all:
// each is then retried on its own (append).
// frameOf is how many of the appends waiting go in the next frame: as many as a frame holds, of
// its bytes and its parts, and at least one.
func frameOf(waiting []waiter) int {
	n, size := 1, 4+len(waiting[0].body)
	for n < min(len(waiting), maxPartsPerFrame) && size+4+len(waiting[n].body) <= maxFrameBytes-1024 {
		size += 4 + len(waiting[n].body)
		n++
	}
	return n
}

func (cl *Client) flush(i int, c *conn) {
	for {
		c.qmu.Lock()
		if len(c.waiting) == 0 {
			c.out--
			c.qmu.Unlock()
			return
		}
		n := frameOf(c.waiting)
		group := append([]waiter(nil), c.waiting[:n]...)
		c.waiting = c.waiting[n:]
		c.qmu.Unlock()
		kind, body := byte(kindAppend), group[0].body
		if n > 1 {
			bodies := make([][]byte, n)
			for k, w := range group {
				bodies[k] = w.body
			}
			kind, body = kindAppendMany, encodeAppendMany(bodies)
		}
		ctx, cancel := context.WithTimeout(cl.ctx, cl.rpcTimeout())
		f, err := c.call(ctx, kind, body)
		cancel()
		if err != nil {
			cl.drop(i, c, err)
		}
		acks := [][]byte{f.body}
		if err == nil && kind == kindAppendMany {
			if f.kind != kindAck {
				err = fmt.Errorf("fiber: unexpected frame kind %d", f.kind)
			} else {
				acks, err = decodeAcks(f.body, n)
			}
		}
		for k, w := range group {
			if err != nil {
				w.ch <- answer{err: err}
			} else {
				w.ch <- answer{f: frame{f.kind, acks[k]}}
			}
		}
	}
}

// control sends a control request to the first node that answers, from `start` round-robin.
func (cl *Client) control(ctx context.Context, start int, req control) (int, controlResp, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return 0, controlResp{}, err
	}
	n := len(cl.addrs)
	for i := range n {
		node := (start + i) % n
		var f frame
		if f, err = cl.call(ctx, node, kindControl, body); err == nil {
			var r controlResp
			if f.kind != kindControlResp {
				err = fmt.Errorf("fiber: unexpected frame kind %d", f.kind)
			} else if err = json.Unmarshal(f.body, &r); err == nil {
				return node, r, nil
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	return 0, controlResp{}, fmt.Errorf("fiber: no node answered: %w", err)
}

// ErrOldProtocol is a node whose hello answer says a peer protocol below this client's: it would
// close the connection on a frame of appends, and no release kept is one.
var ErrOldProtocol = errors.New("fiber: an older node")

// ErrClosed is a request to a client after its Close.
var ErrClosed = errors.New("fiber: client closed")

// ErrRefused is an append a node refused (a conflict, a rejection): none of the batch is stored.
var ErrRefused = errors.New("fiber: append refused")

// append sends batch bytes, starting at `preferred` and failing over round-robin on transport
// errors, timeouts or Unknown outcomes until AppendDeadline. Retrying the same bytes is safe.
func (cl *Client) append(ctx context.Context, preferred int, batch []byte, copies byte) error {
	ctx, cancel := context.WithTimeout(ctx, cl.appendDeadline())
	defer cancel()
	body := encodeAppend(copies, batch)
	n := len(cl.addrs)
	node := preferred % n
	var last error
	// whether an attempt may have stored it: answered Unknown, or failed once it may have been sent
	unknown := false
	for attempt := 1; ; attempt++ {
		f, err := cl.appendOnce(ctx, node, body)
		switch {
		case errors.Is(err, ErrOldProtocol):
			// a deployment to fix, not a node to fail over from (it was sent nothing); the
			// answer only if no attempt before may have stored it
			if unknown {
				return fmt.Errorf("fiber: append outcome unknown after %d attempts: %v, then %w", attempt, last, err)
			}
			return err
		case err != nil:
			last, unknown = err, true
		case f.kind != kindAck || len(f.body) != 10:
			last = fmt.Errorf("fiber: bad ack (kind %d, %d bytes)", f.kind, len(f.body))
		case f.body[0] <= 1: // Ok, Duplicate
			return nil
		case f.body[0] == 2 || f.body[0] == 4: // Conflict, Rejected
			return fmt.Errorf("%w (status %d)", ErrRefused, f.body[0])
		default: // Unknown: fewer copies than asked; retry
			unknown = true
			last = fmt.Errorf("fiber: append outcome unknown (status %d, %d copies)", f.body[0], f.body[1])
		}
		if ctx.Err() != nil {
			return fmt.Errorf("fiber: append outcome unknown after %d attempts: %w", attempt, last)
		}
		node = (node + 1) % n
		if attempt%n == 0 {
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
			}
		}
	}
}

// Producer returns a writer log of `stream` named `writer`, with a new (time-based) epoch.
// A Producer is not safe for concurrent use.
func (cl *Client) Producer(stream, writer string) *Producer {
	return &Producer{
		cl:       cl,
		log:      logID{stream, writer, uint64(time.Now().UnixNano())},
		copies:   byte(min(len(cl.addrs), 2)),
		compress: true,
	}
}

// Consumer returns a reader of `stream` for `group`, starting at `start`.
func (cl *Client) Consumer(ctx context.Context, stream, group string, start Start) (*Consumer, error) {
	cur, err := cl.resolve(ctx, stream, group, start)
	if err != nil {
		return nil, err
	}
	c := cl.ConsumerAt(stream, cur)
	c.group = group
	return c, nil
}

// ConsumerAt returns a reader from a cursor the caller kept; it has no group to commit to.
func (cl *Client) ConsumerAt(stream string, cursor Cursor) *Consumer {
	c := &Consumer{cl: cl, stream: stream, cursor: Cursor{}, node: cl.preferred(stream),
		foldAt: foldAt, foldAfter: time.Now(), dedupCap: DedupMaxEntries}
	for l, s := range cursor {
		c.cursor[l] = s
	}
	return c
}

func (cl *Client) resolve(ctx context.Context, stream, group string, s Start) (Cursor, error) {
	req := control{Op: "cursor_at", Stream: stream}
	switch s.kind {
	case startBeginning:
		return Cursor{}, nil
	case startEnd:
		t := ^uint64(0)
		req.TimeMs = &t
	case startTime:
		req.TimeMs = &s.timeMs
	case startCommitted:
		req = control{Op: "position", Group: group, Stream: stream}
	}
	_, r, err := cl.control(ctx, cl.preferred(stream), req)
	switch {
	case err != nil:
		return nil, err
	case r.Op == "cursor" && r.Cursor != nil:
		return cursorFromWire(*r.Cursor), nil
	case r.Op == "cursor" && s.kind == startCommitted:
		return cl.resolve(ctx, stream, group, *s.or)
	}
	return nil, fmt.Errorf("fiber: unexpected %s response", r.Op)
}

// Latest is a compacted stream's newest value of every key.
// It is merged from as many of the stream's nodes as meet every two that acknowledged a put (a
// consumer's need), each key's newest by the order its node answers with it
// (crates/models/src/latest.rs, rules `quorum` and `ordered`): one node's answer missed a put
// the other two acknowledged.
func (cl *Client) Latest(ctx context.Context, stream string) ([]Entry, error) {
	start := cl.preferred(stream)
	its, _, err := cl.nodesOf(ctx, stream, start)
	nodes := readers(its, err, len(cl.addrs), start)
	need := len(nodes) - min(len(nodes), 2) + 1 // the producers' copies: two at most
	body, _ := json.Marshal(control{Op: "latest", Stream: stream})
	// the need nodes at once, and the next for each that fails
	type result struct {
		a   latestAnswer
		err error
	}
	results := make(chan result, len(nodes))
	ask := func(node int) {
		f, err := cl.call(ctx, node, kindControl, body)
		var r controlResp
		switch {
		case err != nil:
		case f.kind != kindControlResp:
			err = fmt.Errorf("fiber: unexpected frame kind %d", f.kind)
		case json.Unmarshal(f.body, &r) != nil || r.Op != "latest":
			err = fmt.Errorf("fiber: unexpected answer to latest: %.100s", f.body)
		}
		results <- result{latestAnswer{r.entries(), r.Order, r.Floor}, err}
	}
	next, asking := 0, 0
	for ; next < min(need, len(nodes)); next++ {
		asking++
		go ask(nodes[next])
	}
	var answers []latestAnswer
	var last error
	for asking > 0 {
		r := <-results
		asking--
		if r.err != nil {
			last = r.err
		} else {
			answers = append(answers, r.a)
		}
		if len(answers) == need {
			return mergeLatest(answers).entries, nil
		}
		if len(answers)+asking < need && next < len(nodes) {
			asking++
			go ask(nodes[next])
			next++
		}
	}
	return nil, fmt.Errorf("fiber: %d of the %d nodes needed answered: %w", len(answers), need, last)
}

// nodesOf is the stream's nodes (Control::Nodes), as the first node that answers from `start`
// has them: their indexes here, and how many there are. A node this client was not given is
// left out of the indexes, not of the count.
func (cl *Client) nodesOf(ctx context.Context, stream string, start int) ([]int, int, error) {
	its, n, _, err := cl.nodesAndDedup(ctx, stream, start)
	return its, n, err
}

// nodesAndDedup is nodesOf, and the nodes' dedup window and cap (ms, ids), if they keep one.
func (cl *Client) nodesAndDedup(ctx context.Context, stream string, start int) ([]int, int, *[2]uint64, error) {
	asked, r, err := cl.control(ctx, start, control{Op: "nodes", Stream: stream})
	if err != nil {
		return nil, 0, nil, err
	}
	if r.Op != "nodes" {
		return nil, 0, nil, fmt.Errorf("fiber: unexpected %s response", r.Op)
	}
	var its []int
	for _, m := range r.Nodes {
		if m.Addr == "" { // (the node itself, under its config's list)
			its = append(its, asked)
			continue
		}
		for i, a := range cl.addrs {
			if a == m.Addr {
				its = append(its, i)
			}
		}
	}
	if len(its) == 0 {
		return nil, 0, nil, fmt.Errorf("fiber: no node of stream %q is one this client has", stream)
	}
	return its, len(r.Nodes), r.Dedup, nil
}

// readers is the nodes a consumer reads from, the one it last read from first: the stream's
// nodes, or all `n` the client has if the cluster's nodes do not say which they are.
func readers(its []int, err error, n, last int) []int {
	if err != nil {
		its = make([]int, n)
		for i := range its {
			its[i] = i
		}
	}
	at := 0
	for i, x := range its {
		if x == last {
			at = i
			break
		}
	}
	return append(append([]int(nil), its[at:]...), its[:at]...)
}

// ends is what a fold of a cursor of `stream` goes by (Control::Ends): the answer of each of
// the stream's nodes. An error if one does not answer, or is of a version before it.
func (cl *Client) ends(ctx context.Context, stream string) ([]ends, error) {
	its, _, err := cl.nodesOf(ctx, stream, cl.preferred(stream))
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(control{Op: "ends", Stream: stream})
	if err != nil {
		return nil, err
	}
	var out []ends
	for _, node := range its {
		f, err := cl.call(ctx, node, kindControl, body)
		if err != nil {
			return nil, err
		}
		if f.kind != kindControlResp {
			return nil, fmt.Errorf("fiber: a node's answer to ends is of frame kind %d", f.kind)
		}
		var r controlResp
		if err := json.Unmarshal(f.body, &r); err != nil {
			return nil, err
		}
		a, err := r.ends()
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

// nextFold is when a consumer whose cursor is `n` long after a fold (`asked`: it was asked of
// every node) folds next: at what length, and not before when.
func nextFold(n int, asked bool, now time.Time) (int, time.Time) {
	// (once it is longer: writers that each started once fold nothing)
	step := foldAt / 16
	if asked {
		step = foldAt
	}
	after := now
	if n >= foldNear {
		after = now.Add(foldRetry)
	}
	return min(n+step, foldNear), after
}

// fold folds `cursor` by what each of the stream's nodes says (crates/client's fold; the
// CursorBound model, crates/models/src/cursor.rs, Fold). Per writer, an epoch below the one every node fences below
// takes no new batch; one the cursor, or retention, is at the end of on every node is read for
// good. The newest of those it names becomes the writer's mark, and every epoch at or below it
// is dropped from the cursor, or named at its position if it is not at its end.
func fold(cursor Cursor, answers []ends) {
	if len(answers) == 0 {
		return
	}
	fence := map[string]uint64{}
	for w, f := range answers[0].fences {
		fence[w] = f
	}
	for _, a := range answers[1:] {
		for w, f := range fence {
			if x, ok := a.fences[w]; ok {
				fence[w] = min(f, x)
			} else {
				delete(fence, w)
			}
		}
	}
	for writer, f := range fence {
		done := func(l Log) bool {
			at, _ := position(cursor, l)
			if at == folded {
				return true
			}
			for _, a := range answers {
				if te, ok := a.logs[l]; ok && max(at, te[0]) < te[1] {
					return false
				}
			}
			return true
		}
		var below []Log
		for l := range cursor {
			if l.Writer == writer && l.Epoch < f {
				below = append(below, l)
			}
		}
		sort.Slice(below, func(i, j int) bool { return below[i].Epoch < below[j].Epoch })
		// (the newest it names at its end, its old mark too: a fold only if it drops a log)
		var mark uint64
		have, drops := false, false
		for _, l := range below {
			if done(l) {
				mark, have = l.Epoch, true
				drops = drops || cursor[l] != folded
			}
		}
		if !have || !drops {
			continue
		}
		logs := map[Log]bool{}
		for l := range cursor {
			if l.Writer == writer && l.Epoch <= mark {
				logs[l] = true
			}
		}
		for _, a := range answers {
			for l := range a.logs {
				if l.Writer == writer && l.Epoch <= mark {
					logs[l] = true
				}
			}
		}
		at := map[Log]*uint64{}
		for l := range logs {
			if !done(l) {
				p, _ := position(cursor, l)
				at[l] = &p
			} else {
				at[l] = nil
			}
		}
		for l, p := range at {
			if p != nil {
				cursor[l] = *p
			} else {
				delete(cursor, l)
			}
		}
		// (a later mark of a fold when more nodes fenced more says it already)
		m := Log{writer, mark}
		if p, ok := position(cursor, m); !ok || p != folded {
			cursor[m] = folded
		}
	}
}

// Producer appends events of one writer log in batches. A writer log is dense from sequence 0
// within an epoch: a cursor reads it only as far as it goes on without a gap, and stops at a gap
// until it fills. A producer never leaves one: a batch whose outcome is unknown is sent
// again as it was, and after one refused the producer goes on in a new epoch of its writer from 0.
type Producer struct {
	cl      *Client
	log     logID
	nextSeq uint64
	events  []pending
	bytes   int
	copies  byte
	// the stream's first node, once asked (`home`)
	home     int
	asked    bool
	compress bool
	inFlight []flight // oldest first
	// the dedup ids of the batches in flight, and whether this producer sent any (Send with an id)
	flying map[uint64]bool
	// batches whose outcome is unknown (their deadline passed): sent again as they are, in
	// order, before anything newer (a cursor reads a writer log only as far as it goes on
	// without a gap, so a log never skips a sequence of its own)
	unsent []flight
	dedups bool
}

// flight is a batch sent: its outcome, and the dedup ids it carried.
type flight struct {
	ack   chan error
	ids   []uint64
	batch []byte
}

// SetCompression turns payload compression (one lz4 block per batch, the default) on or off.
func (p *Producer) SetCompression(on bool) { p.compress = on }

// Send buffers an event with its dedup id (a Redpanda dedup fork's redpanda-dedup-key; empty: never
// deduplicated), sent as its 8-byte hash. Flush sends it; flush when IsFull.
func (p *Producer) Send(timeUs uint64, dedupID, payload []byte) {
	p.dedups = p.dedups || len(dedupID) > 0
	p.Put(timeUs, DedupKey(dedupID), payload)
}

// Put buffers an event of a compacted stream: key is its compaction key, kept as is.
func (p *Producer) Put(timeUs uint64, key, payload []byte) {
	p.bytes += 14 + len(key) + len(payload)
	p.events = append(p.events, pending{timeUs, append([]byte(nil), key...), append([]byte(nil), payload...)})
}

// IsFull reports whether the buffered events should be flushed.
func (p *Producer) IsFull() bool {
	return len(p.events) >= MaxBatchEvents || p.bytes >= MaxBatchBytes
}

// InFlight is the number of batches sent and not yet acknowledged.
func (p *Producer) InFlight() int { return len(p.inFlight) }

// Flush sends the buffered events as one batch, keeping up to MaxInFlight batches waiting for
// their acks (it waits for the oldest beyond that); Sync waits for all of them. An append
// keeps retrying the same bytes for up to AppendDeadline whatever ctx does, until the
// client's Close; ctx bounds only the wait.
func (p *Producer) Flush(ctx context.Context) error {
	// (what failed with its outcome unknown first, in order: its sequences are the log's)
	if p.flying == nil {
		p.flying = map[uint64]bool{}
	}
	for len(p.unsent) > 0 {
		f := p.unsent[0]
		p.unsent = p.unsent[1:]
		for _, id := range f.ids {
			p.flying[id] = true
		}
		p.put(ctx, f.ids, f.batch)
	}
	if len(p.events) == 0 {
		return nil
	}
	// A node drops the copy of an id that reaches it second, and batches in flight reach it in
	// any order: a batch that repeats an id of one in flight (the application's retry of an
	// event) waits for it, so the first one sent is the one kept and the events stay in the
	// order they were sent (the Retry model in crates/models/src/client.rs).
	var ids []uint64
	if p.dedups {
		for _, e := range p.events {
			if len(e.key) == 8 {
				ids = append(ids, binary.LittleEndian.Uint64(e.key))
			}
		}
	}
	most := MaxInFlight
	for _, id := range ids {
		if p.flying[id] {
			most = 1
		}
	}
	for len(p.inFlight) >= most {
		if err := p.waitOldest(ctx); err != nil {
			return err
		}
	}
	b, err := encodeBatch(p.log, p.nextSeq, p.events, p.compress)
	if err != nil {
		return err
	}
	if p.flying == nil {
		p.flying = map[uint64]bool{}
	}
	for _, id := range ids {
		p.flying[id] = true
	}
	// once: the stream's first node, and as many copies as its nodes say, two at most (not the
	// one of a cluster of one, for a client given one node of many; nor more than a stream on
	// one node takes)
	if !p.asked {
		p.home = p.cl.preferred(p.log.Stream)
		if its, n, err := p.cl.nodesOf(ctx, p.log.Stream, p.home); err == nil {
			p.home, p.copies = its[0], byte(min(n, 2))
		}
		p.asked = true
	}
	p.put(ctx, ids, b)
	p.nextSeq += uint64(len(p.events))
	p.events, p.bytes = nil, 0
	return nil
}

// put sends batch b, carrying dedup ids `ids`, as one more in flight.
func (p *Producer) put(ctx context.Context, ids []uint64, b []byte) {
	ch := make(chan error, 1)
	cl, node, copies := p.cl, p.home, p.copies
	go func() { ch <- cl.append(cl.ctx, node, b, copies) }()
	p.inFlight = append(p.inFlight, flight{ch, ids, b})
}

// Sync flushes and waits until every batch sent so far is acknowledged (durable on 2 nodes).
func (p *Producer) Sync(ctx context.Context) error {
	if err := p.Flush(ctx); err != nil {
		return err
	}
	for len(p.inFlight) > 0 {
		if err := p.waitOldest(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (p *Producer) waitOldest(ctx context.Context) error {
	select {
	case err := <-p.inFlight[0].ack:
		return p.finishOldest(err)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Reap takes the outcomes of the batches in flight that have arrived, oldest first, without
// waiting: the number of batches finished, and the first error among them (a batch refused
// starts a new epoch, one whose outcome is unknown is sent again at the next Flush, as after
// Flush and Sync). Flush reports a batch only when it needs its slot and Sync waits for all
// of them; Reap lets a caller learn of each ack as soon as it is there.
func (p *Producer) Reap() (int, error) {
	n := 0
	var first error
	for len(p.inFlight) > 0 {
		select {
		case err := <-p.inFlight[0].ack:
			n++
			if err := p.finishOldest(err); err != nil && first == nil {
				first = err
			}
		default:
			return n, first
		}
	}
	return n, first
}

// Oldest is the channel the oldest batch in flight reports its outcome on, or nil when none
// is: wait on it with other channels, then hand what it gave to Reaped.
func (p *Producer) Oldest() <-chan error {
	if len(p.inFlight) == 0 {
		return nil
	}
	return p.inFlight[0].ack
}

// Reaped finishes the oldest batch in flight with the outcome received from Oldest.
func (p *Producer) Reaped(err error) error { return p.finishOldest(err) }

// finishOldest retires the oldest batch in flight with its outcome.
func (p *Producer) finishOldest(err error) error {
	{
		// (its ids are in flight no longer, whatever became of it)
		f := p.inFlight[0]
		for _, id := range f.ids {
			delete(p.flying, id)
		}
		p.inFlight = p.inFlight[1:]
		switch {
		case err == nil:
		// refused: none of it is stored, and its log is left a gap no batch fills; the producer
		// goes on in a new epoch of its writer from sequence 0
		case errors.Is(err, ErrRefused):
			p.log.Epoch = max(uint64(time.Now().UnixNano()), p.log.Epoch+1)
			p.nextSeq = 0
		// unknown: sent again as it is at the next Flush (it may be stored: the same bytes are a
		// duplicate, never a second copy)
		default:
			p.unsent = append(p.unsent, f)
		}
		return err
	}
}

// Consumer reads one stream. It is not safe for concurrent use.
type Consumer struct {
	cl     *Client
	stream string
	group  string
	cursor Cursor
	node   int
	// the length of cursor that is folded next (fold), and not before when (nextFold)
	foldAt    int
	foldAfter time.Time
	// the nodes it reads from (readers), and until when they are good for (nodesAge)
	nodes      []int
	nodesUntil time.Time
	// the ids it delivered within the stream's dedup window, once a node said the window
	//: a later copy of one is skipped; rebuilt: it indexed what its cursor is past
	seen    *seen
	rebuilt bool
	// dedupCap: the most ids its window holds, below its nodes' cap (SetDedupMaxEntries)
	dedupCap uint64
}

// seen is the ids a consumer delivered within its stream's dedup window (// crates/models/src/dedup_read.rs, rule window). A stream's log may hold an id twice (dedup at
// the write path is each node's, and best effort): its consumer skips a later copy. At its cap
// the oldest quarter goes, and the window shortens past them (overflowed: not exact there).
type seen struct {
	window     time.Duration
	cap        int
	ids        map[uint64]struct{}
	order      []seenAt
	skipped    uint64
	overflowed uint64
	// stopped: its rebuild stopped at its read bound; what it did not read back is not indexed
	stopped bool
}

// DedupMaxEntries is the most ids a consumer's dedup window holds by default (about 45 B
// each, about 45 MB), or its nodes' cap if lower (Consumer.SetDedupMaxEntries).
const DedupMaxEntries = 1_000_000

// newWindow is the consumer's window, capped by its nodes' cap and its own.
func (c *Consumer) newWindow(windowMs, cap uint64) *seen {
	return newSeen(windowMs, min(cap, c.dedupCap))
}

// SetDedupMaxEntries sets the most ids its dedup window holds, if fewer than its nodes keep:
// set it before the first Poll. DedupMaxEntries by default; past it DedupOverflowed counts.
func (c *Consumer) SetDedupMaxEntries(n uint64) {
	c.dedupCap = n
}

type seenAt struct {
	id uint64
	at time.Time
}

func newSeen(windowMs, cap uint64) *seen {
	return &seen{window: time.Duration(windowMs) * time.Millisecond, cap: max(int(cap), 1),
		ids: map[uint64]struct{}{}}
}

// admit says whether key is new within the window: then it is kept. A copy skipped is counted.
func (s *seen) admit(key []byte, now time.Time) bool {
	fresh := s.index(key, now)
	if !fresh {
		s.skipped++
	}
	return fresh
}

// index is admit that counts no copy: a rebuild's, which indexes what it reads back.
func (s *seen) index(key []byte, now time.Time) bool {
	n := 0
	for n < len(s.order) && now.Sub(s.order[n].at) >= s.window {
		delete(s.ids, s.order[n].id)
		n++
	}
	s.order = s.order[n:]
	id := xxh3.Hash(key)
	if _, ok := s.ids[id]; ok {
		return false
	}
	s.ids[id] = struct{}{}
	s.order = append(s.order, seenAt{id, now})
	if len(s.ids) > s.cap {
		n := max(len(s.ids)/4, 1)
		for _, e := range s.order[:n] {
			delete(s.ids, e.id)
		}
		s.order = s.order[n:]
		s.overflowed += uint64(n)
	}
	return true
}

// DuplicatesSkipped is the copies of an id already delivered that the consumer skipped.
func (c *Consumer) DuplicatesSkipped() uint64 {
	if c.seen == nil {
		return 0
	}
	return c.seen.skipped
}

// DedupOverflowed is the ids its window let go before their time, at its cap (the lower of its
// nodes' dedup_max_entries and its own): a later copy of one is not skipped.
func (c *Consumer) DedupOverflowed() uint64 {
	if c.seen == nil {
		return 0
	}
	return c.seen.overflowed
}

// DedupRebuildStopped says whether its rebuild stopped at its bound (a cap's worth of events
// read past its cursor) before it read back the window: a later copy of an id it did not
// reach is not skipped.
func (c *Consumer) DedupRebuildStopped() bool {
	return c.seen != nil && c.seen.stopped
}

// Poll returns the next events (about maxBytes of batches), per writer in sequence order;
// none when caught up. Fails over to the next node on an error.
func (c *Consumer) Poll(ctx context.Context, maxBytes uint32) ([]Event, error) {
	// a batch can hold no event for this reader (dedup dropped them all, or the cursor is past
	// them): read on, so an empty poll still means caught up
	for {
		evs, batches, err := c.poll(ctx, maxBytes)
		if err != nil || len(evs) > 0 || batches == 0 {
			return evs, err
		}
	}
}

// poll is one read: the events and the number of batches that came back (none: no node had a
// batch past the cursor).
func (c *Consumer) poll(ctx context.Context, maxBytes uint32) ([]Event, int, error) {
	// a cursor that names a log per writer start is folded before a node refuses it, and one
	// that was kept that long (a group's, a checkpoint's) before it is read from
	if now := time.Now(); len(c.cursor) >= c.foldAt && !now.Before(c.foldAfter) {
		err := c.fold(ctx)
		c.foldAt, c.foldAfter = nextFold(len(c.cursor), err == nil, now)
	}
	// a cursor still over what a node reads from is not sent, as every node would refuse it:
	// the poll gets nothing, and the next folds again, foldRetry on, till retention took
	// enough of it on every node (the CursorBound model in crates/models/src/cursor.rs, Hold). While more writer logs
	// than that are live, or a node down holds the fold up, the reader reads nothing
	if len(c.cursor) > maxCursorLogs {
		return nil, 0, nil
	}
	body, err := json.Marshal(control{Op: "read_cursor", Stream: c.stream, Cursor: c.cursor.wire(), MaxBytes: &maxBytes})
	if err != nil {
		return nil, 0, err
	}
	nodes := c.nodes
	if nodes == nil || !time.Now().Before(c.nodesUntil) {
		its, _, dedup, err := c.cl.nodesAndDedup(ctx, c.stream, c.node)
		if dedup != nil && c.seen == nil {
			c.seen = c.newWindow(dedup[0], dedup[1])
		}
		nodes, c.nodesUntil = readers(its, err, len(c.cl.addrs), c.node), time.Now().Add(nodesAge)
	}
	// (before its first delivery: what its cursor is past, indexed, rule rebuild; with no node
	// up that holds it, it waits, rule whole: an error, as an empty poll says caught up)
	if c.seen != nil && !c.rebuilt {
		if !c.rebuild(ctx, nodes, maxBytes) {
			c.nodes = nodes
			return nil, 0, fmt.Errorf("fiber: a read of %s waits for a node that holds what its cursor is past, to read back its dedup window", c.stream)
		}
		c.rebuilt = true
	}
	// a node with nothing past the cursor may be behind (an acked batch is on 2 of 3): caught
	// up only when none of the stream's nodes has more, and enough of them said so that one
	// holds a copy of every acked batch, as Client.end counts them (EndCoversAcked: any
	// n - copies + 1; the producers' copies are min(n, 2))
	var last error
	answered, need := 0, len(nodes)-min(len(nodes), 2)+1
	for _, node := range nodes {
		f, err := c.cl.call(ctx, node, kindControl, body)
		switch {
		case err != nil:
			last = err
		case f.kind != kindBatches:
			last = fmt.Errorf("fiber: unexpected frame kind %d", f.kind)
		default:
			answered++
			evs, batches, err := c.take(f.body)
			if err != nil || batches > 0 {
				c.node, c.nodes = node, nodes
				return evs, batches, err
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	// (a node that did not answer may be one the stream has left: asked for again)
	c.nodes = nil
	if last == nil {
		c.nodes = nodes
	}
	if answered >= need {
		return nil, 0, nil
	}
	return nil, 0, fmt.Errorf("fiber: a read of %s needs %d nodes, %d answered: %w", c.stream, need, answered, last)
}

// fold folds the cursor by what each of the stream's nodes says (fold): an error, and nothing
// folded, if one of them does not answer. If retention took a log it names (gone), it asks
// again, one round after the other with no read between, and forgets what every round says
// (forget).
func (c *Consumer) fold(ctx context.Context) error {
	answers, err := c.cl.ends(ctx, c.stream)
	if err != nil {
		return err
	}
	fold(c.cursor, answers)
	rounds := rounds(c.cursor, answers, func() ([]ends, error) { return c.cl.ends(ctx, c.stream) })
	forget(c.cursor, rounds)
	return nil
}

// rounds is the rounds of Ends a forget of `cursor` goes by (crates/client's Client::rounds):
// `first`, then more asked of `ask`, one after the other, while they still say something of it
// is gone, up to one more than nodes. None if a round is not answered: nothing is forgotten.
func rounds(cursor Cursor, first []ends, ask func() ([]ends, error)) [][]ends {
	out := [][]ends{first}
	left := gone(cursor, first)
	for len(left) > 0 && len(out) <= len(first) {
		r, err := ask()
		if err != nil {
			return nil
		}
		g := gone(cursor, r)
		for l := range left {
			if !g[l] {
				delete(left, l)
			}
		}
		out = append(out, r)
	}
	return out
}

// gone is the logs `cursor` names above their writer's mark that retention took all of on
// every node, up to its end (crates/client's gone; the CursorBound model in crates/models/src/cursor.rs, Forget). A
// node that does not know one holds nothing of it; no answer says nothing is gone.
func gone(cursor Cursor, answers []ends) map[Log]bool {
	out := map[Log]bool{}
	if len(answers) == 0 {
		return out
	}
	// each writer's mark: its latest epoch at folded (a log under it is the fold's)
	mark := map[string]uint64{}
	for m, s := range cursor {
		if e, ok := mark[m.Writer]; s == folded && (!ok || m.Epoch > e) {
			mark[m.Writer] = m.Epoch
		}
	}
	for l, at := range cursor {
		if at == folded {
			continue
		}
		e, marked := mark[l.Writer]
		took := !marked || e < l.Epoch
		for _, a := range answers {
			if te, ok := a.logs[l]; ok && te[0] < te[1] {
				took = false
			}
		}
		if took {
			out[l] = true
		}
	}
	return out
}

// forget drops from `cursor` the logs of writers that are not fenced (a writer that never
// comes back) that every one of `rounds`, asked one after the other with no read
// between, says are gone, if there are more rounds than nodes: a node takes a batch once, but
// after it starts with nothing, so a copy can hide from a round by hopping to a node already
// asked at most once a node, and once more for a wipe. Rounds of one set of nodes only.
// Unnamed, a log is read from each node's trim on.
func forget(cursor Cursor, rounds [][]ends) {
	if len(rounds) == 0 || len(rounds) <= len(rounds[0]) {
		return
	}
	left := gone(cursor, rounds[0])
	for _, r := range rounds[1:] {
		if len(r) != len(rounds[0]) {
			return
		}
		g := gone(cursor, r)
		for l := range left {
			if !g[l] {
				delete(left, l)
			}
		}
	}
	for l := range left {
		delete(cursor, l)
	}
}

func (c *Consumer) take(body []byte) ([]Event, int, error) {
	var out []Event
	batches := 0
	for len(body) >= 4 {
		n := int(binary.LittleEndian.Uint32(body))
		if len(body)-4 < n {
			return nil, 0, errors.New("fiber: truncated batches")
		}
		b, err := parseBatch(body[4 : 4+n])
		if err != nil {
			return nil, 0, err
		}
		batches++
		body = body[4+n:]
		l := Log{b.log.Writer, b.log.Epoch}
		from := c.cursor[l]
		now := time.Now()
		for i, e := range b.events {
			key := b.keys[i]
			if e.Seq >= from && (c.seen == nil || len(key) == 0 || c.seen.admit(key, now)) {
				out = append(out, e)
			}
		}
		c.cursor[l] = b.end
	}
	return out, batches, nil
}

// rebuild is rule rebuild (crates/models/src/dedup_read.rs): a consumer that starts past events
// of the window (a committed cursor, a kept one) first indexes their ids without delivering
// them, so that a later copy of one is skipped. It reads back the logs it is past, from where
// each stood a window ago to its cursor; every other log is left out (its position past its
// end). Rule whole: it reads a node that holds every log up to the cursor's position, and is
// false with none up (it waits: one lacking a copy it delivered would let the other through).
// Past a cap's worth of events read beyond the cursor it stops (stopped); at the window's
// cap the oldest ids go, counted in overflowed.
func (c *Consumer) rebuild(ctx context.Context, nodes []int, maxBytes uint32) bool {
	if len(c.cursor) == 0 {
		return true
	}
	at := func(node int, timeMs uint64) (Cursor, bool) {
		body, err := json.Marshal(control{Op: "cursor_at", Stream: c.stream, TimeMs: &timeMs})
		if err != nil {
			return nil, false
		}
		f, err := c.cl.call(ctx, node, kindControl, body)
		var r controlResp
		if err != nil || json.Unmarshal(f.body, &r) != nil || r.Op != "cursor" || r.Cursor == nil {
			return nil, false
		}
		return cursorFromWire(*r.Cursor), true
	}
	node := -1
	for _, n := range nodes {
		e, ok := at(n, ^uint64(0))
		if !ok {
			continue
		}
		whole := true
		for l, to := range c.cursor {
			// (a folded entry is a writer's older epochs read to their end: not read back)
			if to != folded && e[l] < to {
				whole = false
			}
		}
		if whole {
			node = n
			break
		}
	}
	if node < 0 {
		return false
	}
	back, ok := at(node, uint64(time.Now().Add(-c.seen.window).UnixMilli()))
	if !ok {
		return false
	}
	// (the consumer's own cursor, a valid one, with the logs it is past in the window set back:
	// the rest it reads past its position, nothing it indexes, and it stops once the logs it
	// reads back reach the cursor or it read a cap's worth past it, counted)
	req, backTo := Cursor{}, map[Log]uint64{}
	for l, to := range c.cursor {
		req[l] = to
		if a, ok := back[l]; ok && a < to && to != folded {
			req[l], backTo[l] = a, to
		}
	}
	past := 0
	for len(backTo) > 0 {
		body, err := json.Marshal(control{Op: "read_cursor", Stream: c.stream, Cursor: req.wire(), MaxBytes: &maxBytes})
		if err != nil {
			return false
		}
		f, err := c.cl.call(ctx, node, kindControl, body)
		if err != nil || f.kind != kindBatches {
			return false
		}
		if len(f.body) < 4 {
			return true // (read to the end)
		}
		rest := f.body
		for len(rest) >= 4 {
			n := int(binary.LittleEndian.Uint32(rest))
			if len(rest)-4 < n {
				return false
			}
			b, err := parseBatch(rest[4 : 4+n])
			if err != nil {
				return false
			}
			rest = rest[4+n:]
			l := Log{b.log.Writer, b.log.Epoch}
			req[l] = b.end
			if to, ok := backTo[l]; !ok {
				past += len(b.events)
			} else {
				now := time.Now()
				for i, e := range b.events {
					if k := b.keys[i]; len(k) > 0 && e.Seq < to {
						c.seen.index(k, now)
					}
				}
				if b.end >= to {
					delete(backTo, l)
				}
			}
			// (after any batch: the read's bound; at the window's cap the oldest ids go)
			if past >= c.seen.cap {
				c.seen.stopped = true
				return true
			}
		}
	}
	return true
}

// Cursor is where the consumer is: a position valid on every node (a copy).
func (c *Consumer) Cursor() Cursor {
	cur := Cursor{}
	for l, s := range c.cursor {
		cur[l] = s
	}
	return cur
}

// Commit stores the position as the group's (after the caller has made what it read durable).
func (c *Consumer) Commit(ctx context.Context) error {
	if c.group == "" {
		return errors.New("fiber: a ConsumerAt has no group to commit to")
	}
	_, r, err := c.cl.control(ctx, c.node, control{Op: "commit", Group: c.group, Stream: c.stream, Cursor: c.cursor.wire()})
	if err != nil {
		return err
	}
	if r.Op != "committed" {
		return fmt.Errorf("fiber: unexpected %s response", r.Op)
	}
	return nil
}

// Follow is a live feed of a set of streams on one node, on a connection of its own; the
// node carries the streams it does not hold. One feed takes any number of streams.
type Follow struct {
	c       *conn
	id      uint64
	ch      chan frame
	mu      sync.Mutex // members: Next writes it, Members may read it from another goroutine
	members map[string]bool
}

// Follow opens a feed of streams on the first node that takes it, from the first stream's
// preferred one. When it ends (Next's error), open it again with Members. A feed is live and
// has no position: one opened again starts from its new node's now, so it can miss what was
// written while none was open, and can give again an event the last one gave, one that landed
// on its new node after it opened (repair bringing a copy there late). Tell such an event by
// its (Stream, Writer, Epoch, Seq); read with a Consumer for every event once.
func (cl *Client) Follow(ctx context.Context, streams []string) (*Follow, error) {
	body, _ := json.Marshal(subscribeMany{Add: streams})
	first := 0
	if len(streams) > 0 {
		first = cl.preferred(streams[0])
	}
	var last error
	for i := range cl.links {
		f, err := cl.follow(ctx, (first+i)%len(cl.links), body)
		if err == nil {
			return f, nil
		}
		last = err
	}
	return nil, fmt.Errorf("fiber: no node took the feed: %w", last)
}

func (cl *Client) follow(ctx context.Context, i int, body []byte) (*Follow, error) {
	c, err := cl.dial(ctx, i)
	if err != nil {
		return nil, err
	}
	f := &Follow{c: c, ch: make(chan frame, 64), members: map[string]bool{}}
	c.mu.Lock()
	f.id = c.nextID
	c.nextID++
	c.feeds[f.id] = f.ch
	c.mu.Unlock()
	if err := c.send(kindSubscribeMany, f.id, body); err != nil {
		return nil, err
	}
	return f, nil
}

// Change adds and removes streams (removes first); Next gives its answer's parts.
func (f *Follow) Change(add, remove []string) error {
	body, _ := json.Marshal(subscribeMany{Add: add, Remove: remove})
	return f.c.send(kindSubscribeMany, f.id, body)
}

// Next gives the feed's next batch of events of one stream, or a part of a change's answer:
// one of the two. An error: the feed ended (open it again with Members).
func (f *Follow) Next(ctx context.Context) ([]Event, *Changed, error) {
	var fr frame
	select {
	case fr = <-f.ch:
	case <-f.c.done:
		return nil, nil, f.c.err
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	switch fr.kind {
	case kindPush:
		b, err := parseBatch(fr.body)
		if err != nil {
			return nil, nil, err
		}
		return b.events, nil, nil
	case kindControlResp:
		var ch Changed
		if err := json.Unmarshal(fr.body, &ch); err != nil {
			return nil, nil, err
		}
		f.mu.Lock()
		for _, s := range ch.Removed {
			delete(f.members, s)
		}
		for _, s := range ch.Added {
			f.members[s] = true
		}
		f.mu.Unlock()
		return nil, &ch, nil
	}
	return nil, nil, fmt.Errorf("fiber: feed ended: %s", fr.body)
}

// Members is the feed's set, as its answers so far say.
func (f *Follow) Members() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.members))
	for s := range f.members {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// Close ends the feed and its connection.
func (f *Follow) Close() error {
	f.c.fail(errors.New("closed"))
	return nil
}
