// Package client talks to a raft-kvs cluster.
package client

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
)

// Clerk is one client session. It has at most one request outstanding, so it
// is not safe for concurrent use; make one per goroutine.
type Clerk struct {
	id, seq uint64
	ids     []uint64
	conns   map[uint64]*grpc.ClientConn
	leader  uint64
}

// New returns a clerk for the cluster at the given addresses.
func New(cluster map[uint64]string) (*Clerk, error) {
	c := &Clerk{id: rand.Uint64(), conns: map[uint64]*grpc.ClientConn{}}
	for id, addr := range cluster {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.ids = append(c.ids, id)
		c.conns[id] = conn
	}
	slices.Sort(c.ids)
	c.leader = c.ids[0]
	return c, nil
}

// Close releases the connections.
func (c *Clerk) Close() {
	for _, conn := range c.conns {
		conn.Close()
	}
}

// Get returns the value of key and whether it exists.
func (c *Clerk) Get(ctx context.Context, key string) ([]byte, bool, error) {
	r, err := c.do(ctx, &kvpb.Request{Op: kvpb.Op_OP_GET, Key: key})
	if err != nil {
		return nil, false, err
	}
	return r.Value, r.Found, nil
}

// Put sets key to value.
func (c *Clerk) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.do(ctx, &kvpb.Request{Op: kvpb.Op_OP_PUT, Key: key, Value: value})
	return err
}

// Append appends value to key.
func (c *Clerk) Append(ctx context.Context, key string, value []byte) error {
	_, err := c.do(ctx, &kvpb.Request{Op: kvpb.Op_OP_APPEND, Key: key, Value: value})
	return err
}

// CompareAndSwap sets key to value if it currently equals expected.
func (c *Clerk) CompareAndSwap(ctx context.Context, key string, expected, value []byte) (bool, error) {
	r, err := c.do(ctx, &kvpb.Request{Op: kvpb.Op_OP_CAS, Key: key, Expected: expected, Value: value})
	if err != nil {
		return false, err
	}
	return r.Swapped, nil
}

// Delete removes key.
func (c *Clerk) Delete(ctx context.Context, key string) error {
	_, err := c.do(ctx, &kvpb.Request{Op: kvpb.Op_OP_DELETE, Key: key})
	return err
}

// do retries until the request succeeds or ctx ends. An error leaves the
// outcome of a write unknown.
func (c *Clerk) do(ctx context.Context, req *kvpb.Request) (*kvpb.Response, error) {
	c.seq++
	req.ClientId, req.Seq = c.id, c.seq
	for attempt := 1; ; attempt++ {
		rpc, cancel := context.WithTimeout(ctx, time.Second)
		resp, err := kvpb.NewKVClient(c.conns[c.leader]).Do(rpc, req)
		cancel()
		if err == nil && resp.Status == kvpb.Status_STATUS_OK {
			return resp, nil
		}
		if err == nil && c.conns[resp.Leader] != nil && resp.Leader != c.leader {
			c.leader = resp.Leader
		} else {
			c.leader = c.ids[(slices.Index(c.ids, c.leader)+1)%len(c.ids)]
		}
		if attempt%len(c.ids) == 0 {
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
}
