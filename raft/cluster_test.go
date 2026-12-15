package raft

import (
	"math/rand"
	"strings"
	"testing"

	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
)

// cluster drives nodes in lockstep with instant, optionally partitioned,
// message delivery.
type cluster struct {
	t       *testing.T
	now     int64
	nodes   map[uint64]*Node
	cut     map[uint64]bool // isolated nodes
	applied map[uint64][]*pb.Entry
}

func newCluster(t *testing.T, size int) *cluster {
	c := &cluster{t: t, nodes: map[uint64]*Node{}, cut: map[uint64]bool{}, applied: map[uint64][]*pb.Entry{}}
	var peers []uint64
	for i := 1; i <= size; i++ {
		peers = append(peers, uint64(i))
	}
	for _, id := range peers {
		c.nodes[id] = New(Config{ID: id, Peers: peers, ElectionTimeout: 100, HeartbeatInterval: 20,
			Rand: rand.New(rand.NewSource(int64(id)))}, HardState{}, nil, nil, 0)
	}
	return c
}

func (c *cluster) run(ms int64) {
	for end := c.now + ms; c.now < end; c.now += 10 {
		for id := uint64(1); id <= uint64(len(c.nodes)); id++ {
			c.nodes[id].Tick(c.now)
		}
		c.deliver()
	}
}

func (c *cluster) deliver() {
	for {
		var msgs []*pb.Message
		for id := uint64(1); id <= uint64(len(c.nodes)); id++ {
			rd := c.nodes[id].Ready()
			msgs = append(msgs, rd.Messages...)
			if rd.Restore != nil {
				c.restore(id, rd.Restore)
			}
			c.applied[id] = append(c.applied[id], rd.Committed...)
		}
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if !c.cut[m.From] && !c.cut[m.To] {
				c.nodes[m.To].Step(c.now, m)
			}
		}
	}
}

// The test state machine is just the applied entries, so a snapshot of it is
// their data joined by commas.
func (c *cluster) snapshot(id uint64) []byte {
	var parts []string
	for _, e := range c.applied[id] {
		parts = append(parts, string(e.Data))
	}
	return []byte(strings.Join(parts, ","))
}

func (c *cluster) restore(id uint64, s *pb.Snapshot) {
	c.applied[id] = nil
	for _, d := range strings.Split(string(s.Data), ",") {
		c.applied[id] = append(c.applied[id], &pb.Entry{Data: []byte(d)})
	}
}

// leader returns the single leader among connected nodes.
func (c *cluster) leader() *Node {
	c.t.Helper()
	var found *Node
	for id, n := range c.nodes {
		if !c.cut[id] && n.Role() == Leader {
			if found != nil {
				c.t.Fatalf("two connected leaders: %d and %d", found.ID(), id)
			}
			found = n
		}
	}
	if found == nil {
		c.t.Fatal("no leader")
	}
	return found
}
