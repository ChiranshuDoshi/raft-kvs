// Package replica joins a Raft node, its storage and the key-value state
// machine. Like raft.Node it is single-threaded and takes time as an argument,
// so the server and the simulator run exactly the same code.
package replica

import (
	"fmt"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/ChiranshuDoshi/raft-kvs/kv"
	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
	"github.com/ChiranshuDoshi/raft-kvs/raft"
	"github.com/ChiranshuDoshi/raft-kvs/storage"
)

type pending struct {
	term uint64
	done func(*kvpb.Response)
}

type read struct {
	key  string
	done func(*kvpb.Response)
}

// Replica is one server's consensus and state machine.
type Replica struct {
	Node *raft.Node
	// OnApply, if set, observes every committed entry.
	OnApply func(*pb.Entry)

	store   *kv.Store
	disk    storage.Storage
	send    func(*pb.Message)
	pending map[uint64]pending // by log index

	snapshotEvery uint64
	applied       uint64

	leaseReads bool
	reads      []read // waiting for the next Flush
	// LeaseServed counts gets answered without the log.
	LeaseServed int
}

// Config describes a replica.
type Config struct {
	Raft raft.Config
	// SnapshotEntries compacts the log after this many applied entries; 0
	// never compacts.
	SnapshotEntries uint64
	// LeaseReads serves gets from the state of the leader while it holds a lease,
	// instead of appending them to the log. Raft.LeaseDuration must be set.
	LeaseReads bool
}

// New restores a replica from disk. send must not block.
func New(cfg Config, disk storage.Storage, send func(*pb.Message), now int64) (*Replica, error) {
	hs, snap, entries, err := disk.Load()
	if err != nil {
		return nil, err
	}
	r := &Replica{
		Node:          raft.New(cfg.Raft, hs, snap, entries, now),
		store:         kv.NewStore(),
		disk:          disk,
		send:          send,
		pending:       map[uint64]pending{},
		snapshotEvery: cfg.SnapshotEntries,
		leaseReads:    cfg.LeaseReads,
	}
	if snap != nil {
		if err := r.restore(snap); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (r *Replica) restore(s *pb.Snapshot) error {
	if err := r.store.Restore(s.Data); err != nil {
		return fmt.Errorf("restore %d: %w", s.Index, err)
	}
	r.applied = s.Index
	return nil
}

// Submit starts a client request. done is called exactly once, from a later
// call into the replica (or immediately), and must not block.
func (r *Replica) Submit(now int64, req *kvpb.Request, done func(*kvpb.Response)) {
	if r.leaseReads && req.Op == kvpb.Op_OP_GET && r.Node.LeaseValid(now) {
		// Answered after Flush has applied everything committed by now.
		r.reads = append(r.reads, read{req.Key, done})
		return
	}
	data, err := proto.Marshal(req)
	if err != nil {
		panic(err)
	}
	index, term, ok := r.Node.Propose(data)
	if !ok {
		done(r.notLeader())
		return
	}
	// An unanswered request can still hold this slot if leadership was lost and
	// regained since the last Flush.
	if old, ok := r.pending[index]; ok {
		old.done(r.notLeader())
	}
	r.pending[index] = pending{term: term, done: done}
}

func (r *Replica) notLeader() *kvpb.Response {
	return &kvpb.Response{Status: kvpb.Status_STATUS_NOT_LEADER, Leader: r.Node.Leader()}
}

// Flush persists, sends and applies whatever earlier calls produced. An error
// means durability is lost and the replica must stop.
func (r *Replica) Flush() error {
	rd := r.Node.Ready()
	// A leader may send appends while its own disk write is in progress
	// (dissertation section 10.2.1): it handles no reply until Save returns,
	// so it never counts itself toward a commit before the entry is durable.
	// Everything else, votes and acknowledgements above all, must wait.
	var after []*pb.Message
	for _, m := range rd.Messages {
		if m.Type == pb.MessageType_MSG_APPEND && rd.HardState == nil && rd.Snapshot == nil {
			r.send(m)
		} else {
			after = append(after, m)
		}
	}
	if err := r.disk.Save(rd.HardState, rd.Snapshot, rd.Entries); err != nil {
		return fmt.Errorf("persist: %w", err)
	}
	for _, m := range after {
		r.send(m)
	}
	if rd.Restore != nil {
		if err := r.restore(rd.Restore); err != nil {
			return err
		}
	}
	for _, e := range rd.Committed {
		if err := r.apply(e); err != nil {
			return err
		}
	}
	r.serveReads()
	if r.Node.Role() != raft.Leader {
		r.failPending()
	}
	return r.maybeCompact()
}

func (r *Replica) maybeCompact() error {
	if r.snapshotEvery == 0 || r.applied < r.Node.SnapshotIndex()+r.snapshotEvery {
		return nil
	}
	data, err := r.store.Snapshot()
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	r.Node.Compact(r.applied, data) // persisted by the next Flush
	return nil
}

// serveReads runs after the Ready's committed entries are applied, so the state
// covers the commit index each read saw when its lease was checked.
func (r *Replica) serveReads() {
	for _, q := range r.reads {
		r.LeaseServed++
		q.done(r.store.Get(q.key))
	}
	r.reads = r.reads[:0]
}

func (r *Replica) apply(e *pb.Entry) error {
	var resp *kvpb.Response
	r.applied = e.Index
	if r.OnApply != nil {
		r.OnApply(e)
	}
	if len(e.Data) > 0 {
		req := &kvpb.Request{}
		if err := proto.Unmarshal(e.Data, req); err != nil {
			return fmt.Errorf("apply %d: %w", e.Index, err)
		}
		resp = r.store.Apply(req)
	}
	if p, ok := r.pending[e.Index]; ok {
		delete(r.pending, e.Index)
		if p.term == e.Term {
			p.done(resp)
		} else {
			p.done(r.notLeader()) // another leader's entry took the slot
		}
	}
	return nil
}

func (r *Replica) failPending() {
	if len(r.pending) == 0 {
		return
	}
	indexes := make([]uint64, 0, len(r.pending))
	for i := range r.pending {
		indexes = append(indexes, i)
	}
	// A fixed order keeps simulator runs reproducible.
	sort.Slice(indexes, func(i, j int) bool { return indexes[i] < indexes[j] })
	for _, i := range indexes {
		r.pending[i].done(r.notLeader())
		delete(r.pending, i)
	}
}
