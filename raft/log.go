package raft

import pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"

// raftLog is the in-memory log: a snapshot position followed by the entries
// after it. ents[i] has index snapIndex+1+i.
type raftLog struct {
	snapIndex uint64
	snapTerm  uint64
	ents      []*pb.Entry
	snap      *pb.Snapshot // the latest snapshot, kept to send to laggards
}

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.ents)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term reports the term of the entry at index i, and false if the log no
// longer (or does not yet) holds that position.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.snapIndex:
		return l.snapTerm, true
	case i < l.snapIndex || i > l.lastIndex():
		return 0, false
	}
	return l.ents[i-l.snapIndex-1].Term, true
}

// slice returns a copy of entries [lo, hi]. The copy matters: a queued message
// must not change if the log is later truncated and appended to.
func (l *raftLog) slice(lo, hi uint64) []*pb.Entry {
	if lo > hi {
		return nil
	}
	return append([]*pb.Entry(nil), l.ents[lo-l.snapIndex-1:hi-l.snapIndex]...)
}

// reset drops the whole log in favor of s.
func (l *raftLog) reset(s *pb.Snapshot) {
	l.snapIndex, l.snapTerm, l.snap, l.ents = s.Index, s.Term, s, nil
}

// compact drops the entries covered by s, which must be in the log.
func (l *raftLog) compact(s *pb.Snapshot) {
	rest := l.slice(s.Index+1, l.lastIndex())
	l.reset(s)
	l.ents = rest
}

// upToDate implements the election restriction of section 5.4.1.
func (l *raftLog) upToDate(index, term uint64) bool {
	return term > l.lastTerm() || (term == l.lastTerm() && index >= l.lastIndex())
}
