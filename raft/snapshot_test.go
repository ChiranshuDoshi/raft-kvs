package raft

import (
	"fmt"
	"testing"
)

func TestLaggingFollowerGetsSnapshot(t *testing.T) {
	c := newCluster(t, 3)
	c.run(1000)
	l := c.leader()
	slow := l.ID()%3 + 1
	c.cut[slow] = true
	for i := 0; i < 10; i++ {
		c.propose(fmt.Sprint(i))
	}
	c.run(100)
	l.Compact(l.Commit(), c.snapshot(l.ID()))
	c.propose("after")
	c.cut[slow] = false
	c.run(1000)

	if got, want := fmt.Sprint(data(c, slow)), fmt.Sprint(data(c, l.ID())); got != want {
		t.Fatalf("follower applied %s, leader %s", got, want)
	}
	if c.nodes[slow].SnapshotIndex() != l.SnapshotIndex() {
		t.Fatalf("follower was not sent the snapshot")
	}
}
