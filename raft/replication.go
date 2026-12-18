package raft

import pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"

// Propose appends data to the log if this node is the leader. It returns the
// index and term assigned; the entry is committed only if an entry with that
// term later shows up at that index in Ready.Committed.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.role != Leader {
		return 0, 0, false
	}
	index = n.appendNew(data)
	n.maybeCommit()
	n.proposed = true // Ready sends one append covering every new proposal
	return index, n.hs.Term, true
}

func (n *Node) appendNew(data []byte) uint64 {
	e := &pb.Entry{Index: n.log.lastIndex() + 1, Term: n.hs.Term, Data: data}
	n.log.ents = append(n.log.ents, e)
	n.markUnstable(e.Index)
	return e.Index
}

func (n *Node) markUnstable(i uint64) {
	if n.unstable == 0 || i < n.unstable {
		n.unstable = i
	}
}

// broadcast sends an append, possibly empty, to every follower.
func (n *Node) broadcast(now int64) {
	n.heartbeatDue = now + n.cfg.HeartbeatInterval
	n.proposed = false
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.sendAppend(p)
		}
	}
}

// sendAppend ships the next batch to a follower and optimistically advances
// next, so later proposals are pipelined. A lost message surfaces as a reject
// of the following heartbeat, which rewinds next.
func (n *Node) sendAppend(to uint64) {
	p := n.prog[to]
	if p.next <= n.log.snapIndex {
		n.sendSnapshot(to, p)
		return
	}
	prev := p.next - 1
	prevTerm, _ := n.log.term(prev)
	last := n.log.lastIndex()
	if max := uint64(n.cfg.MaxEntriesPerAppend); max > 0 && last > prev+max {
		last = prev + max
	}
	n.send(&pb.Message{Type: pb.MessageType_MSG_APPEND, To: to,
		LogIndex: prev, LogTerm: prevTerm,
		Entries: n.log.slice(p.next, last), Commit: n.commit, SentAt: n.now})
	p.next = last + 1
}

// sendSnapshot covers a follower that needs entries already compacted away.
func (n *Node) sendSnapshot(to uint64, p *progress) {
	if n.now < p.snapshotUntil {
		// Still waiting; an empty append keeps the follower from campaigning.
		n.send(&pb.Message{Type: pb.MessageType_MSG_APPEND, To: to,
			LogIndex: n.log.snapIndex, LogTerm: n.log.snapTerm, Commit: n.commit, SentAt: n.now})
		return
	}
	n.send(&pb.Message{Type: pb.MessageType_MSG_SNAPSHOT, To: to, Snapshot: n.log.snap, SentAt: n.now})
	p.snapshotUntil = n.now + n.cfg.ElectionTimeout
	p.next = n.log.snapIndex + 1
}

func (n *Node) handleSnapshot(m *pb.Message) {
	s := m.Snapshot
	resp := &pb.Message{Type: pb.MessageType_MSG_APPEND_RESP, To: m.From, SentAt: m.SentAt}
	switch t, ok := n.log.term(s.Index); {
	case s.Index <= n.commit:
		resp.LogIndex = n.commit
	case ok && t == s.Term: // we already hold everything it covers
		n.commit, resp.LogIndex = s.Index, s.Index
	default:
		n.log.reset(s)
		n.commit, n.applied = s.Index, s.Index
		n.saveSnap, n.restoreTo = true, s
		resp.LogIndex = s.Index
	}
	n.send(resp)
}

func (n *Node) handleAppend(m *pb.Message) {
	resp := &pb.Message{Type: pb.MessageType_MSG_APPEND_RESP, To: m.From, SentAt: m.SentAt}

	// Everything up to commit is known to match the leader, so a stale append
	// that starts before it only needs to learn where we are.
	if m.LogIndex < n.commit {
		resp.LogIndex = n.commit
		n.send(resp)
		return
	}
	if t, ok := n.log.term(m.LogIndex); !ok || t != m.LogTerm {
		resp.Reject, resp.RejectHint = true, n.conflictHint(m.LogIndex)
		n.send(resp)
		return
	}
	for i, e := range m.Entries {
		if t, ok := n.log.term(e.Index); ok && t == e.Term {
			continue // already have it; never truncate on a duplicate
		}
		n.log.ents = append(n.log.ents[:e.Index-n.log.snapIndex-1], m.Entries[i:]...)
		n.markUnstable(e.Index)
		break
	}
	matched := m.LogIndex + uint64(len(m.Entries))
	// Only the prefix this message verified may be committed.
	if c := min(m.Commit, matched); c > n.commit {
		n.commit = c
	}
	resp.LogIndex = matched
	n.send(resp)
}

// conflictHint picks the next index the leader should try, skipping back over
// a whole conflicting term at once.
func (n *Node) conflictHint(prev uint64) uint64 {
	if prev > n.log.lastIndex() {
		return n.log.lastIndex() + 1
	}
	bad, _ := n.log.term(prev)
	i := prev
	for i > n.commit+1 {
		if t, _ := n.log.term(i - 1); t != bad {
			break
		}
		i--
	}
	return i
}

func (n *Node) handleAppendResp(now int64, m *pb.Message) {
	p := n.prog[m.From]
	if p == nil {
		return
	}
	p.heard = now
	p.acked = max(p.acked, m.SentAt)
	if m.Reject {
		next := max(p.match+1, min(m.RejectHint, p.next))
		if next < p.next {
			p.next = next
			n.sendAppend(m.From)
		}
		return
	}
	if m.LogIndex > p.match {
		p.match = m.LogIndex
		p.next = max(p.next, p.match+1)
		if n.maybeCommit() {
			n.broadcast(now) // let followers apply without waiting a heartbeat
		}
	}
	if p.next <= n.log.lastIndex() {
		n.sendAppend(m.From)
	}
}

// maybeCommit advances commit to the highest index stored on a majority,
// provided that entry is from the current term (section 5.4.2).
func (n *Node) maybeCommit() bool {
	c := uint64(n.quorum(int64(n.log.lastIndex()), func(p *progress) int64 { return int64(p.match) }))
	if t, _ := n.log.term(c); c <= n.commit || t != n.hs.Term {
		return false
	}
	n.commit = c
	return true
}
