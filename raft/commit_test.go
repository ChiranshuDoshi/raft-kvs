package raft

import (
	"math/rand"
	"testing"

	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
)

// The scenario of figure 8 in the paper: an entry from an earlier term stored
// on a majority can still be overwritten, so a new leader must not commit it
// by counting replicas.
func TestOldTermEntryIsNotCommittedByCounting(t *testing.T) {
	n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTimeout: 100, HeartbeatInterval: 20,
		Rand: rand.New(rand.NewSource(1))}, HardState{Term: 1}, nil, []*pb.Entry{{Index: 1, Term: 1}}, 0)
	n.campaign(500, false) // term 2
	n.Step(500, &pb.Message{Type: pb.MessageType_MSG_VOTE_RESP, From: 2, To: 1, Term: 2})
	if n.Role() != Leader {
		t.Fatal("not leader")
	}
	ack := func(match uint64) {
		n.Step(501, &pb.Message{Type: pb.MessageType_MSG_APPEND_RESP, From: 2, To: 1, Term: 2, LogIndex: match})
	}
	if ack(1); n.Commit() != 0 {
		t.Fatalf("committed %d from an earlier term", n.Commit())
	}
	if ack(2); n.Commit() != 2 {
		t.Fatalf("commit %d, want 2 once the term's own entry is replicated", n.Commit())
	}
}
