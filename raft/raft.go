// Package raft implements the Raft consensus algorithm as a single-threaded
// state machine. It does no I/O and never reads a clock: the caller passes the
// current local time into every call, then drains Ready to learn what to
// persist, send and apply. That makes the same code run under a real server
// and under a deterministic simulator with skewed clocks.
package raft

import (
	"math"
	"math/rand"
	"sort"

	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
)

// Role is a node's current role.
type Role int

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Config parameterizes a Node. Times are in the unit of the caller's clock
// (milliseconds everywhere in this repository).
type Config struct {
	ID                uint64
	Peers             []uint64 // every voter, including ID
	ElectionTimeout   int64    // actual timeout is random in [T, 2T)
	HeartbeatInterval int64
	// LeaseDuration is how long after sending a majority-acknowledged
	// heartbeat a leader may serve reads locally; 0 disables leases. It is
	// safe only if LeaseDuration < ElectionTimeout*(1-d)/(1+d), where clock
	// rates stay within 1 +- d of real time.
	LeaseDuration int64
	// MaxEntriesPerAppend bounds one append message; 0 means unbounded.
	MaxEntriesPerAppend int
	Rand                *rand.Rand
}

// HardState must be durable before any message that depends on it is sent.
type HardState struct {
	Term     uint64
	VotedFor uint64
}

// Ready is the work produced by earlier calls. The caller must persist
// HardState, Snapshot and Entries before sending Messages, then load Restore
// into the state machine before applying Committed.
type Ready struct {
	HardState *HardState
	// Snapshot, if set, replaces the stored snapshot and the whole stored
	// log; Entries then holds everything that follows it.
	Snapshot  *pb.Snapshot
	Entries   []*pb.Entry // otherwise: replace the log from Entries[0].Index on
	Restore   *pb.Snapshot
	Messages  []*pb.Message
	Committed []*pb.Entry
}

type progress struct {
	next  uint64 // next index to send
	match uint64 // highest index known replicated
	heard int64  // local time of the last response
	// acked is the send time, on the leader clock, of the latest message this
	// follower has answered. The lease is measured from it.
	acked int64
	// snapshotUntil suppresses resending a snapshot that may be in flight.
	snapshotUntil int64
}

// Node is one Raft participant. It is not safe for concurrent use.
type Node struct {
	cfg   Config
	hs    HardState
	role  Role
	lead  uint64
	log   raftLog
	votes map[uint64]bool
	prog  map[uint64]*progress

	commit  uint64
	applied uint64

	electionDue  int64
	heartbeatDue int64
	// leaderContact is the last time this node accepted a message from a
	// leader, or the time it started. Votes are refused for one election
	// timeout after it (dissertation section 4.2.3).
	leaderContact int64

	msgs     []*pb.Message
	hsDirty  bool
	unstable uint64 // first log index not yet handed to Ready; 0 if none
	proposed bool   // there are proposals not yet sent to followers

	now       int64 // local time of the latest call
	saveSnap  bool
	restoreTo *pb.Snapshot
}

// New returns a follower restored from durable state. snap may be nil; if not,
// the caller must already have loaded it into the state machine.
func New(cfg Config, hs HardState, snap *pb.Snapshot, entries []*pb.Entry, now int64) *Node {
	n := &Node{cfg: cfg, hs: hs, leaderContact: now, now: now}
	if snap != nil {
		n.log.reset(snap)
		n.commit, n.applied = snap.Index, snap.Index
	}
	n.log.ents = append(n.log.ents, entries...)
	n.resetElectionTimer(now)
	return n
}

// ID returns the node's identifier.
func (n *Node) ID() uint64 { return n.cfg.ID }

// Role returns the current role.
func (n *Node) Role() Role { return n.role }

// Term returns the current term.
func (n *Node) Term() uint64 { return n.hs.Term }

// Leader returns the known leader of the current term, or 0.
func (n *Node) Leader() uint64 { return n.lead }

// Commit returns the commit index.
func (n *Node) Commit() uint64 { return n.commit }

// Ready drains pending work.
func (n *Node) Ready() Ready {
	var rd Ready
	if n.proposed && n.role == Leader {
		for _, p := range n.cfg.Peers {
			if p != n.cfg.ID {
				n.sendAppend(p)
			}
		}
	}
	n.proposed = false
	if n.hsDirty {
		hs := n.hs
		rd.HardState = &hs
		n.hsDirty = false
	}
	if n.saveSnap {
		rd.Snapshot = n.log.snap
		rd.Entries = n.log.slice(n.log.snapIndex+1, n.log.lastIndex())
		n.saveSnap, n.unstable = false, 0
	} else if n.unstable != 0 {
		rd.Entries = n.log.slice(n.unstable, n.log.lastIndex())
		n.unstable = 0
	}
	rd.Restore, n.restoreTo = n.restoreTo, nil
	rd.Messages, n.msgs = n.msgs, nil
	if n.commit > n.applied {
		rd.Committed = n.log.slice(n.applied+1, n.commit)
		n.applied = n.commit
	}
	return rd
}

// SnapshotIndex returns the last index covered by the snapshot.
func (n *Node) SnapshotIndex() uint64 { return n.log.snapIndex }

// Compact discards the log up to index, replacing it with data, the state
// machine after applying exactly that index. Unapplied indexes are refused.
func (n *Node) Compact(index uint64, data []byte) {
	if index <= n.log.snapIndex || index > n.applied {
		return
	}
	term, _ := n.log.term(index)
	n.log.compact(&pb.Snapshot{Index: index, Term: term, Data: data})
	n.saveSnap = true
}

// Tick advances timers.
func (n *Node) Tick(now int64) {
	n.now = now
	if n.role == Leader {
		// Check-quorum: a leader cut off from the majority steps down.
		if now-n.quorum(now, func(p *progress) int64 { return p.heard }) > 2*n.cfg.ElectionTimeout {
			n.becomeFollower(now, n.hs.Term, 0)
			return
		}
		if now >= n.heartbeatDue {
			n.broadcast(now)
		}
		return
	}
	if now >= n.electionDue {
		n.campaign(now, true)
	}
}

// Step processes one message from a peer.
func (n *Node) Step(now int64, m *pb.Message) {
	n.now = now
	fromLeader := m.Type == pb.MessageType_MSG_APPEND || m.Type == pb.MessageType_MSG_SNAPSHOT
	isVote := m.Type == pb.MessageType_MSG_PRE_VOTE || m.Type == pb.MessageType_MSG_VOTE
	if isVote && m.Term >= n.hs.Term && n.hasLiveLeader(now) {
		return // do not even adopt the term: the sender is disruptive
	}

	switch {
	case m.Term > n.hs.Term:
		// Pre-votes carry a term that nobody has adopted yet.
		proposed := m.Type == pb.MessageType_MSG_PRE_VOTE ||
			(m.Type == pb.MessageType_MSG_PRE_VOTE_RESP && !m.Reject)
		if !proposed {
			var lead uint64
			if fromLeader {
				lead = m.From
			}
			n.becomeFollower(now, m.Term, lead)
		}
	case m.Term < n.hs.Term:
		// Tell stale senders about the newer term.
		switch m.Type {
		case pb.MessageType_MSG_APPEND, pb.MessageType_MSG_SNAPSHOT:
			n.send(&pb.Message{Type: pb.MessageType_MSG_APPEND_RESP, To: m.From, Reject: true})
		case pb.MessageType_MSG_PRE_VOTE:
			n.send(&pb.Message{Type: pb.MessageType_MSG_PRE_VOTE_RESP, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case pb.MessageType_MSG_PRE_VOTE:
		grant := m.Term > n.hs.Term && n.log.upToDate(m.LogIndex, m.LogTerm)
		resp := &pb.Message{Type: pb.MessageType_MSG_PRE_VOTE_RESP, To: m.From, Reject: !grant}
		if grant {
			resp.Term = m.Term
		}
		n.send(resp)
	case pb.MessageType_MSG_VOTE:
		grant := (n.hs.VotedFor == 0 || n.hs.VotedFor == m.From) && n.lead == 0 &&
			n.log.upToDate(m.LogIndex, m.LogTerm)
		if grant {
			n.hs.VotedFor = m.From
			n.hsDirty = true
			n.resetElectionTimer(now)
		}
		n.send(&pb.Message{Type: pb.MessageType_MSG_VOTE_RESP, To: m.From, Reject: !grant})
	case pb.MessageType_MSG_PRE_VOTE_RESP:
		if n.role == PreCandidate && n.tally(m) {
			n.campaign(now, false)
		}
	case pb.MessageType_MSG_VOTE_RESP:
		if n.role == Candidate && n.tally(m) {
			n.becomeLeader(now)
		}
	case pb.MessageType_MSG_APPEND, pb.MessageType_MSG_SNAPSHOT:
		n.role, n.lead = Follower, m.From
		n.leaderContact = now
		n.resetElectionTimer(now)
		if m.Type == pb.MessageType_MSG_APPEND {
			n.handleAppend(m)
		} else {
			n.handleSnapshot(m)
		}
	case pb.MessageType_MSG_APPEND_RESP:
		if n.role == Leader {
			n.handleAppendResp(now, m)
		}
	}
}

// LeaseValid reports whether this node may answer a read from its own state.
// No other node can have been elected: a majority heard from us within the
// last election timeout and refuses to vote until it expires. The leader must
// also have committed in its own term, or its commit index may be stale.
func (n *Node) LeaseValid(now int64) bool {
	if n.role != Leader || n.cfg.LeaseDuration == 0 {
		return false
	}
	if t, _ := n.log.term(n.commit); t != n.hs.Term {
		return false
	}
	return n.quorum(now, func(p *progress) int64 { return p.acked })+n.cfg.LeaseDuration > now
}

// hasLiveLeader reports whether this node has recent evidence that the current
// leader is alive, in which case it must not help elect another.
func (n *Node) hasLiveLeader(now int64) bool {
	if n.role == Leader {
		return now-n.quorum(now, func(p *progress) int64 { return p.heard }) < n.cfg.ElectionTimeout
	}
	return now-n.leaderContact < n.cfg.ElectionTimeout
}

// quorum returns the largest value that a majority of nodes have reached,
// counting this node as self.
func (n *Node) quorum(self int64, get func(*progress) int64) int64 {
	vals := []int64{self}
	for _, p := range n.prog {
		vals = append(vals, get(p))
	}
	sort.Slice(vals, func(i, j int) bool { return vals[i] > vals[j] })
	return vals[len(n.cfg.Peers)/2]
}

func (n *Node) send(m *pb.Message) {
	m.From = n.cfg.ID
	if m.Term == 0 {
		m.Term = n.hs.Term
	}
	n.msgs = append(n.msgs, m)
}

func (n *Node) resetElectionTimer(now int64) {
	n.electionDue = now + n.cfg.ElectionTimeout + n.cfg.Rand.Int63n(n.cfg.ElectionTimeout)
}

func (n *Node) becomeFollower(now int64, term, lead uint64) {
	if term != n.hs.Term {
		n.hs = HardState{Term: term}
		n.hsDirty = true
	}
	n.role, n.lead, n.prog = Follower, lead, nil
	n.resetElectionTimer(now)
}

// campaign starts a pre-vote round, or a real election once that succeeded.
func (n *Node) campaign(now int64, pre bool) {
	n.resetElectionTimer(now)
	n.lead, n.prog = 0, nil
	typ, term := pb.MessageType_MSG_VOTE, n.hs.Term+1
	if pre {
		n.role, typ = PreCandidate, pb.MessageType_MSG_PRE_VOTE
	} else {
		n.role = Candidate
		n.hs = HardState{Term: term, VotedFor: n.cfg.ID}
		n.hsDirty = true
	}
	n.votes = map[uint64]bool{n.cfg.ID: true}
	if len(n.cfg.Peers) == 1 {
		if pre {
			n.campaign(now, false)
		} else {
			n.becomeLeader(now)
		}
		return
	}
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.send(&pb.Message{Type: typ, To: p, Term: term,
				LogIndex: n.log.lastIndex(), LogTerm: n.log.lastTerm()})
		}
	}
}

// tally records a vote and reports whether a majority has granted.
func (n *Node) tally(m *pb.Message) bool {
	n.votes[m.From] = !m.Reject
	granted := 0
	for _, ok := range n.votes {
		if ok {
			granted++
		}
	}
	return granted > len(n.cfg.Peers)/2
}

func (n *Node) becomeLeader(now int64) {
	n.role, n.lead = Leader, n.cfg.ID
	n.prog = map[uint64]*progress{}
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.prog[p] = &progress{next: n.log.lastIndex() + 1, heard: now, acked: math.MinInt64 / 2}
		}
	}
	// A no-op in the new term lets entries from earlier terms commit.
	n.appendNew(nil)
	n.maybeCommit()
	n.broadcast(now)
}
