// Package server runs a replica behind gRPC.
package server

import (
	"context"
	"errors"
	"io"
	"log"
	"math/rand"
	"net"
	"time"

	"google.golang.org/grpc"

	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
	"github.com/ChiranshuDoshi/raft-kvs/raft"
	"github.com/ChiranshuDoshi/raft-kvs/replica"
	"github.com/ChiranshuDoshi/raft-kvs/storage"
)

// Config describes one server.
type Config struct {
	ID                uint64
	Cluster           map[uint64]string // every server's address, including this one
	DataDir           string
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	NoSync            bool // skip fsync; unsafe, for benchmarks only
	SnapshotEntries   uint64
	LeaseReads        bool // serve gets under a leader lease instead of the log
}

type call struct {
	req  *kvpb.Request
	done func(*kvpb.Response)
}

// Server owns a replica. All access to it goes through the run loop.
type Server struct {
	kvpb.UnimplementedKVServer
	pb.UnimplementedRaftTransportServer

	replica *replica.Replica
	disk    *storage.File
	peers   map[uint64]*peer
	grpc    *grpc.Server
	start   time.Time

	recv   chan *pb.Message
	calls  chan call
	status chan chan *kvpb.StatusResponse
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// Start serves on lis and begins participating in the cluster.
func Start(cfg Config, lis net.Listener) (*Server, error) {
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 300 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = cfg.ElectionTimeout / 6
	}
	if cfg.SnapshotEntries == 0 {
		cfg.SnapshotEntries = 100_000
	}
	disk, err := storage.Open(cfg.DataDir, !cfg.NoSync)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		disk:   disk,
		peers:  map[uint64]*peer{},
		start:  time.Now(),
		recv:   make(chan *pb.Message, 4096),
		calls:  make(chan call, 4096),
		status: make(chan chan *kvpb.StatusResponse),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	var ids []uint64
	for id, addr := range cfg.Cluster {
		ids = append(ids, id)
		if id == cfg.ID {
			continue
		}
		if s.peers[id], err = dialPeer(ctx, addr); err != nil {
			cancel()
			disk.Close()
			return nil, err
		}
	}
	// 4/5 of the election timeout tolerates clock rates within 10% of true.
	var lease int64
	if cfg.LeaseReads {
		lease = cfg.ElectionTimeout.Milliseconds() * 4 / 5
	}
	s.replica, err = replica.New(replica.Config{SnapshotEntries: cfg.SnapshotEntries, LeaseReads: cfg.LeaseReads, Raft: raft.Config{
		LeaseDuration:       lease,
		ID:                  cfg.ID,
		Peers:               ids,
		ElectionTimeout:     cfg.ElectionTimeout.Milliseconds(),
		HeartbeatInterval:   cfg.HeartbeatInterval.Milliseconds(),
		MaxEntriesPerAppend: 1024,
		Rand:                rand.New(rand.NewSource(time.Now().UnixNano() + int64(cfg.ID))),
	}}, disk, func(m *pb.Message) {
		if p := s.peers[m.To]; p != nil {
			p.send(m)
		}
	}, 0)
	if err != nil {
		cancel()
		disk.Close()
		return nil, err
	}
	s.grpc = grpc.NewServer(grpc.MaxRecvMsgSize(maxMessage))
	kvpb.RegisterKVServer(s.grpc, s)
	pb.RegisterRaftTransportServer(s.grpc, s)
	go s.run()
	go s.grpc.Serve(lis)
	return s, nil
}

// now is milliseconds on the monotonic clock since the server started.
func (s *Server) now() int64 { return time.Since(s.start).Milliseconds() }

func (s *Server) run() {
	defer close(s.done)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.replica.Node.Tick(s.now())
		case m := <-s.recv:
			s.replica.Node.Step(s.now(), m)
		case c := <-s.calls:
			s.replica.Submit(s.now(), c.req, c.done)
		case reply := <-s.status:
			n := s.replica.Node
			reply <- &kvpb.StatusResponse{Id: n.ID(), Role: n.Role().String(),
				Term: n.Term(), Leader: n.Leader(), Commit: n.Commit()}
		}
		s.drain()
		if err := s.replica.Flush(); err != nil {
			log.Fatalf("raftkv: %v", err)
		}
	}
}

// drain takes everything already queued, so one fsync covers all of it.
func (s *Server) drain() {
	for i := 0; i < 1024; i++ {
		select {
		case m := <-s.recv:
			s.replica.Node.Step(s.now(), m)
		case c := <-s.calls:
			s.replica.Submit(s.now(), c.req, c.done)
		default:
			return
		}
	}
}

var errStopped = errors.New("server stopped")

// Do implements kvpb.KVServer.
func (s *Server) Do(ctx context.Context, req *kvpb.Request) (*kvpb.Response, error) {
	reply := make(chan *kvpb.Response, 1)
	select {
	case s.calls <- call{req, func(r *kvpb.Response) { reply <- r }}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, errStopped
	}
	select {
	case r := <-reply:
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, errStopped
	}
}

// Status implements kvpb.KVServer.
func (s *Server) Status(ctx context.Context, _ *kvpb.StatusRequest) (*kvpb.StatusResponse, error) {
	reply := make(chan *kvpb.StatusResponse, 1)
	select {
	case s.status <- reply:
		return <-reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, errStopped
	}
}

// Send implements pb.RaftTransportServer.
func (s *Server) Send(stream grpc.ClientStreamingServer[pb.Message, pb.SendResponse]) error {
	for {
		m, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&pb.SendResponse{})
		}
		if err != nil {
			return err
		}
		select {
		case s.recv <- m:
		case <-s.ctx.Done():
			return errStopped
		}
	}
}

// Stop shuts the server down.
func (s *Server) Stop() {
	s.cancel()
	s.grpc.Stop()
	<-s.done
	s.disk.Close()
}
