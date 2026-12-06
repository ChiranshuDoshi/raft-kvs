package raft

import (
	"fmt"
	"testing"
)

func data(c *cluster, id uint64) []string {
	var out []string
	for _, e := range c.applied[id] {
		if len(e.Data) > 0 {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func (c *cluster) propose(s string) {
	c.t.Helper()
	if _, _, ok := c.leader().Propose([]byte(s)); !ok {
		c.t.Fatal("propose rejected")
	}
	c.deliver()
}

func TestReplicatesInOrder(t *testing.T) {
	c := newCluster(t, 3)
	c.run(1000)
	for i := 0; i < 20; i++ {
		c.propose(fmt.Sprint(i))
	}
	c.run(100)
	want := fmt.Sprint(data(c, 1))
	if len(data(c, 1)) != 20 {
		t.Fatalf("applied %s", want)
	}
	for id := uint64(2); id <= 3; id++ {
		if got := fmt.Sprint(data(c, id)); got != want {
			t.Fatalf("node %d applied %s, node 1 applied %s", id, got, want)
		}
	}
}

// An isolated leader accepts writes it can never commit; they must be
// overwritten once it rejoins.
func TestDivergentLogIsRepaired(t *testing.T) {
	c := newCluster(t, 3)
	c.run(1000)
	old := c.leader()
	c.propose("a")
	c.cut[old.ID()] = true
	old.Propose([]byte("lost1"))
	old.Propose([]byte("lost2"))
	c.run(1000)
	c.propose("b")
	c.cut[old.ID()] = false
	c.run(1000)
	for id := uint64(1); id <= 3; id++ {
		if got := fmt.Sprint(data(c, id)); got != "[a b]" {
			t.Fatalf("node %d applied %s", id, got)
		}
	}
}

func TestMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 5)
	c.run(1000)
	l := c.leader()
	keep := l.ID()%5 + 1
	for id := uint64(1); id <= 5; id++ {
		if id != l.ID() && id != keep {
			c.cut[id] = true
		}
	}
	before := l.Commit()
	l.Propose([]byte("x"))
	c.run(50)
	if l.Commit() != before {
		t.Fatal("committed without a majority")
	}
}
