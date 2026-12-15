package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/ChiranshuDoshi/raft-kvs/client"
)

type testCluster struct {
	t       *testing.T
	addrs   map[uint64]string
	dirs    map[uint64]string
	servers map[uint64]*Server

	snapshotEntries uint64
}

func startCluster(t *testing.T, size int) *testCluster {
	c := &testCluster{t: t, addrs: map[uint64]string{}, dirs: map[uint64]string{}, servers: map[uint64]*Server{}}
	listeners := map[uint64]net.Listener{}
	for id := uint64(1); id <= uint64(size); id++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id], c.addrs[id], c.dirs[id] = lis, lis.Addr().String(), t.TempDir()
	}
	for id, lis := range listeners {
		c.start(id, lis)
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			s.Stop()
		}
	})
	return c
}

func (c *testCluster) start(id uint64, lis net.Listener) {
	s, err := Start(Config{ID: id, Cluster: c.addrs, DataDir: c.dirs[id], SnapshotEntries: c.snapshotEntries}, lis)
	if err != nil {
		c.t.Fatal(err)
	}
	c.servers[id] = s
}

func (c *testCluster) stop(id uint64) {
	c.servers[id].Stop()
	delete(c.servers, id)
}

func (c *testCluster) restart(id uint64) {
	lis, err := net.Listen("tcp", c.addrs[id])
	if err != nil {
		c.t.Fatal(err)
	}
	c.start(id, lis)
}

func TestSurvivesServerRestarts(t *testing.T) {
	c := startCluster(t, 3)
	clerk, err := client.New(c.addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer clerk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := clerk.Put(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	// Take each server down in turn, which includes the leader once.
	for id := uint64(1); id <= 3; id++ {
		c.stop(id)
		if err := clerk.Append(ctx, "k", []byte("b")); err != nil {
			t.Fatalf("append with server %d down: %v", id, err)
		}
		c.restart(id)
	}
	// And all of them at once: everything must come back from disk.
	for id := uint64(1); id <= 3; id++ {
		c.stop(id)
	}
	for id := uint64(1); id <= 3; id++ {
		c.restart(id)
	}
	v, _, err := clerk.Get(ctx, "k")
	if err != nil || string(v) != "abbb" {
		t.Fatalf("got %q, %v", v, err)
	}
}

func TestSnapshotsCatchUpARestartedServer(t *testing.T) {
	c := startCluster(t, 3)
	for id := range c.servers {
		c.stop(id)
	}
	c.snapshotEntries = 10
	for id := uint64(1); id <= 3; id++ {
		c.restart(id)
	}
	clerk, err := client.New(c.addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer clerk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c.stop(3)
	for i := 0; i < 50; i++ {
		if err := clerk.Append(ctx, "k", []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	c.restart(3)
	// With server 2 gone, nothing commits unless server 3 has caught up.
	c.stop(2)
	v, _, err := clerk.Get(ctx, "k")
	if err != nil || len(v) != 50 {
		t.Fatalf("got %d bytes, %v", len(v), err)
	}
}
