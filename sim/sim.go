// Package sim runs a whole cluster inside one goroutine on virtual time, with
// an adversarial network, crashes, pauses and drifting clocks. A run is a pure
// function of its Options, so any failure replays from its seed.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"math/rand"

	"github.com/ChiranshuDoshi/raft-kvs/linearize"
	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
	"github.com/ChiranshuDoshi/raft-kvs/raft"
	"github.com/ChiranshuDoshi/raft-kvs/replica"
	"github.com/ChiranshuDoshi/raft-kvs/storage"
)

// Virtual milliseconds.
const (
	electionTimeout   = 100
	heartbeatInterval = 20
	tickInterval      = 10
	attemptTimeout    = 150
	opTimeout         = 3000
)

// ReadMode selects how gets are served.
type ReadMode int

const (
	ReadsBySeed ReadMode = iota
	LogReads
	LeaseReads
)

// Options selects a run.
type Options struct {
	Seed    int64
	Nodes   int   // default: 3 or 5, chosen by the seed
	FaultMS int64 // length of the faulty phase, default 6000
	HealMS  int64 // fault-free tail so clients can finish, default 2000
	// MaxDrift bounds each node's clock rate to 1 +- MaxDrift, default 0.09.
	MaxDrift float64
	// Reads selects how gets are served; by default the seed decides.
	Reads ReadMode
	// Lease overrides the lease duration, to show the checker catching an
	// unsafe one.
	Lease int64
}

// Stats describes what a run exercised.
type Stats struct {
	Ops, Pending                           int
	Elections, Crashes, Partitions, Pauses int
	Snapshots                              int // installed from a leader
	Dropped                                int
	LeaseReads                             int
}

// Report is the outcome of a run. Err is nil if every check passed.
type Report struct {
	Seed    int64
	Err     error
	Verdict linearize.Result
	Stats   Stats
	History []linearize.Op
}

type node struct {
	id      uint64
	disk    *faultyDisk
	replica *replica.Replica // nil while crashed
	rate    float64
	offset  int64
	nextAt  int64 // local time of the next tick

	pausedUntil int64
	downUntil   int64
	inbox       []func(now int64) // work that arrived while paused
}

func (n *node) clock(t int64) int64 { return n.offset + int64(n.rate*float64(t)) }

// faultyDisk can kill its node just before or just after a write.
type faultyDisk struct {
	storage.Memory
	failBefore, failAfter bool
	installs              *int
}

var errCrash = errors.New("injected crash")

func (d *faultyDisk) Save(hs *raft.HardState, snap *pb.Snapshot, ents []*pb.Entry) error {
	if d.failBefore {
		return errCrash
	}
	if err := d.Memory.Save(hs, snap, ents); err != nil {
		return err
	}
	if d.failAfter {
		return errCrash
	}
	return nil
}

type delivery struct {
	at, seq int64
	run     func()
}

type queue []delivery

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	return q[i].at < q[j].at || (q[i].at == q[j].at && q[i].seq < q[j].seq)
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(delivery)) }
func (q *queue) Pop() any {
	old := *q
	d := old[len(old)-1]
	*q = old[:len(old)-1]
	return d
}

type world struct {
	opts    Options
	rng     *rand.Rand
	t       int64
	seq     int64 // orders deliveries and history events
	events  queue
	ids     []uint64
	nodes   map[uint64]*node
	blocked map[[2]uint64]bool
	clients []*client
	faulty  bool

	dropRate, dupRate, slowRate float64

	leaders map[uint64]uint64 // term -> leader
	applied map[uint64]string // index -> entry
	history []linearize.Op
	stats   Stats
	err     error
}

func (w *world) fail(format string, args ...any) {
	if w.err == nil {
		w.err = fmt.Errorf("t=%d: "+format, append([]any{w.t}, args...)...)
	}
}

func (w *world) after(delay int64, run func()) {
	w.seq++
	heap.Push(&w.events, delivery{w.t + delay, w.seq, run})
}

// transmit delivers run over the lossy network.
func (w *world) transmit(run func()) {
	copies := 1
	if w.faulty {
		if w.rng.Float64() < w.dropRate {
			w.stats.Dropped++
			return
		}
		if w.rng.Float64() < w.dupRate {
			copies = 2
		}
	}
	for ; copies > 0; copies-- {
		delay := 1 + w.rng.Int63n(5)
		if w.faulty && w.rng.Float64() < w.slowRate {
			delay += w.rng.Int63n(3 * electionTimeout) // arrives late and out of order
		}
		w.after(delay, run)
	}
}

// at runs work on a node now, or when its pause ends.
func (w *world) at(n *node, work func(now int64)) {
	switch {
	case n.replica == nil:
	case w.t < n.pausedUntil:
		n.inbox = append(n.inbox, work)
	default:
		work(n.clock(w.t))
		w.flush(n)
	}
}

func (w *world) send(m *pb.Message) {
	if w.blocked[[2]uint64{m.From, m.To}] {
		w.stats.Dropped++
		return
	}
	w.transmit(func() {
		n := w.nodes[m.To]
		w.at(n, func(now int64) { n.replica.Node.Step(now, m) })
	})
}

func (w *world) boot(n *node) {
	n.rate = 1 + w.opts.MaxDrift*(2*w.rng.Float64()-1)
	n.offset = w.rng.Int63n(1_000_000)
	now := n.clock(w.t)
	r, err := replica.New(replica.Config{
		SnapshotEntries: 25,
		LeaseReads:      w.opts.Reads == LeaseReads,
		Raft: raft.Config{
			ID: n.id, Peers: w.ids,
			ElectionTimeout: electionTimeout, HeartbeatInterval: heartbeatInterval,
			MaxEntriesPerAppend: 8,
			LeaseDuration:       w.opts.Lease,
			Rand:                rand.New(rand.NewSource(w.rng.Int63())),
		},
	}, n.disk, w.send, now)
	if err != nil {
		w.fail("node %d failed to restart: %v", n.id, err)
		return
	}
	r.OnApply = w.checkApply
	n.replica, n.nextAt, n.pausedUntil, n.inbox = r, now+tickInterval, 0, nil
}

// checkApply asserts state machine safety: an index holds one entry, ever.
func (w *world) checkApply(e *pb.Entry) {
	got := fmt.Sprintf("%d/%x", e.Term, e.Data)
	if was, ok := w.applied[e.Index]; ok && was != got {
		w.fail("two different entries applied at index %d", e.Index)
	}
	w.applied[e.Index] = got
}

func (w *world) crash(n *node, downFor int64) {
	n.replica, n.inbox = nil, nil
	n.disk.failBefore, n.disk.failAfter = false, false
	n.downUntil = w.t + downFor
	w.stats.Crashes++
}

func (w *world) flush(n *node) {
	before, served := n.replica.Node.SnapshotIndex(), n.replica.LeaseServed
	err := n.replica.Flush()
	w.stats.LeaseReads += n.replica.LeaseServed - served
	if err != nil {
		if errors.Is(err, errCrash) {
			w.crash(n, 10+w.rng.Int63n(800))
		} else {
			w.fail("node %d: %v", n.id, err)
		}
		return
	}
	node := n.replica.Node
	if node.SnapshotIndex() > before {
		w.stats.Snapshots++
	}
	if node.Role() == raft.Leader {
		if other, ok := w.leaders[node.Term()]; !ok {
			w.leaders[node.Term()] = n.id
			w.stats.Elections++
		} else if other != n.id {
			w.fail("nodes %d and %d both led term %d", other, n.id, node.Term())
		}
	}
}

func (w *world) randomNode() *node { return w.nodes[w.ids[w.rng.Intn(len(w.ids))]] }

// target picks a fault victim, favoring the current leader.
func (w *world) target() *node {
	if w.rng.Intn(2) == 0 {
		var best *node
		for _, id := range w.ids {
			n := w.nodes[id]
			if n.replica != nil && n.replica.Node.Role() == raft.Leader &&
				(best == nil || n.replica.Node.Term() > best.replica.Node.Term()) {
				best = n
			}
		}
		if best != nil {
			return best
		}
	}
	return w.randomNode()
}

func (w *world) injectFault() {
	switch w.rng.Intn(10) {
	case 0: // isolate one node
		v := w.target()
		for _, id := range w.ids {
			if id != v.id {
				w.blocked[[2]uint64{v.id, id}], w.blocked[[2]uint64{id, v.id}] = true, true
			}
		}
		w.stats.Partitions++
	case 1: // split into two groups
		side := map[uint64]bool{}
		for _, id := range w.ids {
			side[id] = w.rng.Intn(2) == 0
		}
		for _, a := range w.ids {
			for _, b := range w.ids {
				if side[a] != side[b] {
					w.blocked[[2]uint64{a, b}] = true
				}
			}
		}
		w.stats.Partitions++
	case 2: // cut one direction of one link
		a, b := w.target(), w.randomNode()
		if a != b {
			w.blocked[[2]uint64{a.id, b.id}] = true
			w.stats.Partitions++
		}
	case 3, 4:
		clear(w.blocked)
	case 5:
		if v := w.target(); v.replica != nil {
			w.crash(v, 10+w.rng.Int63n(1000))
		}
	case 6: // crash in the middle of the next write
		if v := w.target(); v.replica != nil {
			if w.rng.Intn(2) == 0 {
				v.disk.failBefore = true
			} else {
				v.disk.failAfter = true
			}
		}
	case 7, 8: // stall the process while its clock keeps running
		if v := w.target(); v.replica != nil && w.t >= v.pausedUntil {
			v.pausedUntil = w.t + 20 + w.rng.Int63n(5*electionTimeout)
			w.stats.Pauses++
		}
	case 9: // crash everything
		if w.rng.Intn(5) == 0 {
			for _, id := range w.ids {
				if n := w.nodes[id]; n.replica != nil {
					w.crash(n, 10+w.rng.Int63n(300))
				}
			}
		}
	}
}

func (w *world) stepNode(n *node) {
	if n.replica == nil {
		if w.t >= n.downUntil || !w.faulty {
			w.boot(n)
		}
		return
	}
	if w.t < n.pausedUntil {
		return
	}
	// Queued work runs before the timer, the worst order for a stale leader.
	for len(n.inbox) > 0 && n.replica != nil {
		work := n.inbox[0]
		n.inbox = n.inbox[1:]
		work(n.clock(w.t))
		w.flush(n)
	}
	if n.replica != nil && n.clock(w.t) >= n.nextAt {
		n.nextAt = n.clock(w.t) + tickInterval
		n.replica.Node.Tick(n.clock(w.t))
		w.flush(n)
	}
}

// Run executes one seeded run and checks it.
func Run(opts Options) Report {
	if opts.FaultMS == 0 {
		opts.FaultMS = 6000
	}
	if opts.HealMS == 0 {
		opts.HealMS = 2000
	}
	if opts.MaxDrift == 0 {
		opts.MaxDrift = 0.09
	}
	rng := rand.New(rand.NewSource(opts.Seed))
	if opts.Nodes == 0 {
		opts.Nodes = 3 + 2*rng.Intn(2)
	}
	if opts.Reads == ReadsBySeed {
		opts.Reads = LogReads + ReadMode(rng.Intn(2))
	}
	if opts.Lease == 0 {
		opts.Lease = electionTimeout * 4 / 5
	}
	w := &world{
		opts: opts, rng: rng, faulty: true,
		nodes: map[uint64]*node{}, blocked: map[[2]uint64]bool{},
		leaders: map[uint64]uint64{}, applied: map[uint64]string{},
		dropRate: 0.15 * rng.Float64(), dupRate: 0.05 * rng.Float64(), slowRate: 0.1 * rng.Float64(),
	}
	for i := 1; i <= opts.Nodes; i++ {
		w.ids = append(w.ids, uint64(i))
	}
	for _, id := range w.ids {
		w.nodes[id] = &node{id: id, disk: &faultyDisk{}}
		w.boot(w.nodes[id])
	}
	for i := 0; i < 4; i++ {
		w.clients = append(w.clients, newClient(w, i))
	}

	nextFault := 200 + rng.Int63n(300)
	for w.t = 0; w.t < opts.FaultMS+opts.HealMS && w.err == nil; w.t++ {
		if w.faulty && w.t >= opts.FaultMS {
			w.faulty = false
			clear(w.blocked)
			for _, n := range w.nodes {
				n.disk.failBefore, n.disk.failAfter = false, false
			}
		}
		if w.faulty && w.t >= nextFault {
			w.injectFault()
			nextFault = w.t + 30 + rng.Int63n(350)
		}
		for len(w.events) > 0 && w.events[0].at <= w.t {
			heap.Pop(&w.events).(delivery).run()
		}
		for _, id := range w.ids {
			w.stepNode(w.nodes[id])
		}
		for _, c := range w.clients {
			c.step()
		}
	}

	for _, c := range w.clients {
		c.abandon()
	}
	rep := Report{Seed: opts.Seed, Err: w.err, Stats: w.stats, History: w.history}
	var key string
	rep.Verdict, key = linearize.Check(w.history, 5_000_000)
	if rep.Err == nil && rep.Verdict == linearize.Illegal {
		rep.Err = fmt.Errorf("history of key %q is not linearizable", key)
	}
	// Liveness: once faults stop, the cluster must serve requests again.
	if rep.Err == nil {
		for _, c := range w.clients {
			if c.completedAfter < opts.FaultMS {
				rep.Err = fmt.Errorf("client %d made no progress after the network healed", c.index)
			}
		}
	}
	return rep
}

var keys = []string{"a", "b", "c"}

type client struct {
	w              *world
	index          int
	session, seq   uint64
	written        int
	target         int
	req            *kvpb.Request // outstanding request
	call           int64         // its history position
	started        int64
	retryAt        int64
	redirected     bool              // target came from a leader hint; do not rotate off it
	waitUntil      int64             // think time
	seen           map[string]string // last value read per key, for CAS
	completedAfter int64             // start time of the newest completed op
}

func newClient(w *world, i int) *client {
	return &client{w: w, index: i, session: uint64(i + 1), seen: map[string]string{}}
}

func (c *client) invoke() {
	w := c.w
	c.seq++
	c.written++
	req := &kvpb.Request{Key: keys[w.rng.Intn(len(keys))], ClientId: c.session, Seq: c.seq}
	value := []byte(fmt.Sprintf("%d.%d;", c.index, c.written)) // unique per write
	switch p := w.rng.Intn(20); {
	case p < 9:
		req.Op = kvpb.Op_OP_GET
	case p < 12:
		req.Op, req.Value = kvpb.Op_OP_PUT, value
	case p < 16:
		req.Op, req.Value = kvpb.Op_OP_APPEND, value
	case p < 19:
		req.Op, req.Value, req.Expected = kvpb.Op_OP_CAS, value, []byte(c.seen[req.Key])
	default:
		req.Op = kvpb.Op_OP_DELETE
	}
	// A client with a stale idea of the leader is what exposes stale reads.
	if w.rng.Intn(4) == 0 {
		c.target = w.rng.Intn(len(w.ids))
	}
	w.seq++
	c.req, c.call, c.started = req, w.seq, w.t
	c.attempt()
}

func (c *client) attempt() {
	w, req := c.w, c.req
	n := w.nodes[w.ids[c.target]]
	c.redirected = false
	c.retryAt = w.t + attemptTimeout
	w.transmit(func() {
		w.at(n, func(now int64) {
			n.replica.Submit(now, req, func(resp *kvpb.Response) {
				w.transmit(func() { c.receive(req, resp) })
			})
		})
	})
}

func (c *client) receive(req *kvpb.Request, resp *kvpb.Response) {
	if c.req != req {
		return // answer to an op already finished
	}
	w := c.w
	if resp.Status != kvpb.Status_STATUS_OK {
		if resp.Leader != 0 && int(resp.Leader-1) != c.target {
			c.target, c.redirected = int(resp.Leader-1), true
		} else {
			c.target = (c.target + 1) % len(w.ids)
		}
		c.retryAt = w.t + 10 + w.rng.Int63n(20)
		return
	}
	if req.Op == kvpb.Op_OP_GET {
		c.seen[req.Key] = string(resp.Value)
	}
	w.seq++
	w.history = append(w.history, linearize.Op{Call: c.call, Return: w.seq, Input: req, Output: resp})
	w.stats.Ops++
	c.completedAfter, c.req = c.started, nil
	c.waitUntil = w.t + w.rng.Int63n(60)
}

// abandon records an unanswered op. The session ends with it, since the
// server would discard a lower sequence number arriving later.
func (c *client) abandon() {
	if c.req == nil {
		return
	}
	c.w.history = append(c.w.history, linearize.Op{Call: c.call, Pending: true, Input: c.req})
	c.w.stats.Pending++
	c.req = nil
	c.session += 100
	c.seq = 0
}

func (c *client) step() {
	w := c.w
	switch {
	case c.req == nil:
		if w.t >= c.waitUntil && w.t < w.opts.FaultMS+w.opts.HealMS-200 {
			c.invoke()
		}
	case w.t-c.started > opTimeout:
		c.abandon()
	case w.t >= c.retryAt:
		if !c.redirected {
			c.target = (c.target + 1) % len(w.ids) // no answer: try another
		}
		c.attempt()
	}
}
