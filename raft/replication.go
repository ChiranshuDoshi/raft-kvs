package raft

import pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"

// broadcast sends a heartbeat to every follower.
func (n *Node) broadcast(now int64) {
	n.heartbeatDue = now + n.cfg.HeartbeatInterval
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.send(&pb.Message{Type: pb.MessageType_MSG_APPEND, To: p})
		}
	}
}

func (n *Node) handleAppend(m *pb.Message) {
	n.send(&pb.Message{Type: pb.MessageType_MSG_APPEND_RESP, To: m.From})
}

func (n *Node) handleAppendResp(now int64, m *pb.Message) {
	if p := n.prog[m.From]; p != nil {
		p.heard = now
	}
}
