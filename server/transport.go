package server

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
)

// maxMessage bounds one gRPC message; snapshots are sent whole.
const maxMessage = 256 << 20

// peer sends messages to one other server. Raft tolerates loss, so the queue
// drops rather than blocks when the peer is slow or unreachable.
type peer struct {
	conn  *grpc.ClientConn
	queue chan *pb.Message
}

func dialPeer(ctx context.Context, addr string) (*peer, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessage)))
	if err != nil {
		return nil, err
	}
	p := &peer{conn: conn, queue: make(chan *pb.Message, 4096)}
	go p.run(ctx)
	return p, nil
}

func (p *peer) send(m *pb.Message) {
	select {
	case p.queue <- m:
	default:
	}
}

func (p *peer) run(ctx context.Context) {
	defer p.conn.Close()
	client := pb.NewRaftTransportClient(p.conn)
	var stream grpc.ClientStreamingClient[pb.Message, pb.SendResponse]
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-p.queue:
			if stream == nil {
				s, err := client.Send(ctx)
				if err != nil {
					time.Sleep(50 * time.Millisecond)
					continue
				}
				stream = s
			}
			if err := stream.Send(m); err != nil {
				stream = nil // reconnect on the next message
			}
		}
	}
}
