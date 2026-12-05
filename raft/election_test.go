package raft

import "testing"

func TestElectsOneLeader(t *testing.T) {
	for _, size := range []int{1, 3, 5} {
		c := newCluster(t, size)
		c.run(1000)
		l := c.leader()
		for _, n := range c.nodes {
			if n.Leader() != l.ID() || n.Term() != l.Term() {
				t.Fatalf("size %d: node %d disagrees about the leader", size, n.ID())
			}
		}
	}
}

func TestReelectsAfterLeaderIsolated(t *testing.T) {
	c := newCluster(t, 3)
	c.run(1000)
	old := c.leader()
	c.cut[old.ID()] = true
	c.run(1000)
	if l := c.leader(); l.Term() <= old.Term() {
		t.Fatalf("new leader term %d not above %d", l.Term(), old.Term())
	}
	if old.Role() == Leader {
		t.Fatal("isolated leader did not step down")
	}
}

func TestRejoiningNodeDoesNotDisrupt(t *testing.T) {
	c := newCluster(t, 3)
	c.run(1000)
	l := c.leader()
	term := l.Term()
	follower := l.ID()%3 + 1
	c.cut[follower] = true
	c.run(5000)
	c.cut[follower] = false
	c.run(1000)
	if got := c.leader(); got != l || got.Term() != term {
		t.Fatalf("leadership changed after a follower rejoined (term %d -> %d)", term, got.Term())
	}
}
