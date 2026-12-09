package storage

import (
	"os"
	"path/filepath"
	"testing"

	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
	"github.com/ChiranshuDoshi/raft-kvs/raft"
)

func entry(i, term uint64) *pb.Entry { return &pb.Entry{Index: i, Term: term} }

func reopen(t *testing.T, f *File) *File {
	t.Helper()
	f.Close()
	g, err := Open(f.dir, true)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestRecoversOverwrittenSuffixAndTornTail(t *testing.T) {
	f, err := Open(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	f.Save(&raft.HardState{Term: 1, VotedFor: 2}, []*pb.Entry{entry(1, 1), entry(2, 1), entry(3, 1)})
	f.Save(&raft.HardState{Term: 2}, []*pb.Entry{entry(2, 2)})

	// Simulate a crash partway through a write.
	w, _ := os.OpenFile(filepath.Join(f.dir, "wal"), os.O_APPEND|os.O_WRONLY, 0o644)
	w.Write([]byte{40, 0, 0, 0, 1, 2, 3})
	w.Close()

	f = reopen(t, f)
	hs, ents, _ := f.Load()
	if hs != (raft.HardState{Term: 2}) || len(ents) != 2 || ents[1].Term != 2 {
		t.Fatalf("got %+v %v", hs, ents)
	}

	// The torn bytes must be gone, or later records would be unreadable.
	f.Save(nil, []*pb.Entry{entry(3, 2)})
	f = reopen(t, f)
	defer f.Close()
	if _, ents, _ = f.Load(); len(ents) != 3 {
		t.Fatalf("lost data after a torn tail: %v", ents)
	}
}
