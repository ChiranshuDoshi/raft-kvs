// Package storage makes a Raft node's state durable.
package storage

import (
	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
	"github.com/ChiranshuDoshi/raft-kvs/raft"
)

// Storage persists the output of raft.Ready. Save must be durable when it
// returns.
type Storage interface {
	Load() (raft.HardState, *pb.Snapshot, []*pb.Entry, error)
	// Save records hs (if non-nil). If snap is non-nil it replaces the stored
	// snapshot and log, and entries is the whole log after it. Otherwise the
	// log is replaced from entries[0].Index onward.
	Save(hs *raft.HardState, snap *pb.Snapshot, entries []*pb.Entry) error
	Close() error
}

// replaceFrom overwrites log from entries[0].Index on; log[0] has index base+1.
func replaceFrom(log []*pb.Entry, base uint64, entries []*pb.Entry) []*pb.Entry {
	if len(entries) == 0 {
		return log
	}
	keep := entries[0].Index - base - 1
	return append(log[:keep:keep], entries...)
}

// Memory is a Storage that survives only as long as the process. The simulator
// keeps one per node across simulated crashes.
type Memory struct {
	hs      raft.HardState
	snap    *pb.Snapshot
	entries []*pb.Entry
}

// Load returns the stored state.
func (m *Memory) Load() (raft.HardState, *pb.Snapshot, []*pb.Entry, error) {
	return m.hs, m.snap, append([]*pb.Entry(nil), m.entries...), nil
}

// Save stores hs, snap and entries.
func (m *Memory) Save(hs *raft.HardState, snap *pb.Snapshot, entries []*pb.Entry) error {
	if hs != nil {
		m.hs = *hs
	}
	if snap != nil {
		m.snap, m.entries = snap, append([]*pb.Entry(nil), entries...)
		return nil
	}
	var base uint64
	if m.snap != nil {
		base = m.snap.Index
	}
	m.entries = replaceFrom(m.entries, base, entries)
	return nil
}

// Close does nothing.
func (m *Memory) Close() error { return nil }
