package raft

import (
	"testing"

	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
)

func leased(t *testing.T) (*cluster, *Node) {
	c := newCluster(t, 3)
	for _, n := range c.nodes {
		n.cfg.LeaseDuration = 80
	}
	c.run(1000)
	return c, c.leader()
}

func TestLeaseExpiresBeforeAnotherLeaderCanBeElected(t *testing.T) {
	c, old := leased(t)
	if !old.LeaseValid(c.now) {
		t.Fatal("healthy leader has no lease")
	}
	c.cut[old.ID()] = true
	for i := 0; i < 100; i++ {
		c.run(10)
		for id, n := range c.nodes {
			if id != old.ID() && n.Role() == Leader && old.LeaseValid(c.now) {
				t.Fatalf("t=%d: node %d leads while %d still holds a lease", c.now, id, old.ID())
			}
		}
	}
	if old.LeaseValid(c.now) {
		t.Fatal("isolated leader kept its lease")
	}
}

// A follower that has learned a newer term, but recently heard from the
// leader, must still refuse to vote.
func TestNoVoteWhileLeaderIsLive(t *testing.T) {
	c, l := leased(t)
	f := c.nodes[l.ID()%3+1]
	other := c.nodes[f.ID()%3+1].ID()
	f.hs = HardState{Term: l.Term() + 1}
	f.lead = 0
	f.Step(c.now, &pb.Message{Type: pb.MessageType_MSG_VOTE, From: other, To: f.ID(),
		Term: f.hs.Term, LogIndex: 1000, LogTerm: 1000})
	if f.hs.VotedFor != 0 {
		t.Fatal("voted inside the leader's lease window")
	}
}
