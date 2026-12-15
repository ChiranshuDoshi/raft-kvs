package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"google.golang.org/protobuf/proto"

	pb "github.com/ChiranshuDoshi/raft-kvs/proto/raftpb"
	"github.com/ChiranshuDoshi/raft-kvs/raft"
)

// The write-ahead log is a sequence of records:
//
//	uint32 payload length | uint32 CRC32C of type+payload | uint8 type | payload
//
// An entry record at index i supersedes everything previously logged at i and
// above. A record cut short by a crash is truncated on open; nothing that
// depended on it was ever sent, because Save had not returned.
const (
	recHardState byte = 1
	recEntry     byte = 2
	headerSize        = 9
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// File is a Storage backed by a directory.
type File struct {
	dir     string
	wal     *os.File
	sync    bool
	hs      raft.HardState
	snap    *pb.Snapshot
	base    uint64 // entries[0] has index base+1
	entries []*pb.Entry
}

// Open loads or creates the storage in dir. With sync false, Save skips fsync,
// which is only safe for benchmarking.
func Open(dir string, sync bool) (*File, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	wal, err := os.OpenFile(filepath.Join(dir, "wal"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	f := &File{dir: dir, wal: wal, sync: sync}
	if err := f.recover(); err != nil {
		wal.Close()
		return nil, err
	}
	// Make the file's directory entry durable too.
	if err := syncDir(dir); err != nil {
		wal.Close()
		return nil, err
	}
	return f, nil
}

func (f *File) recover() error {
	snap, err := readSnapshot(filepath.Join(f.dir, "snapshot"))
	if err != nil {
		return err
	}
	if err := f.replay(); err != nil {
		return err
	}
	if snap == nil {
		if f.base != 0 {
			return errors.New("storage: log is compacted but the snapshot is missing")
		}
		return nil
	}
	f.snap = snap
	return f.trim(snap)
}

// trim reconciles the log with the snapshot. The two differ only if a crash
// hit between writing the snapshot and rewriting the log.
func (f *File) trim(s *pb.Snapshot) error {
	last := f.base + uint64(len(f.entries))
	switch {
	case f.base == s.Index:
	case f.base > s.Index:
		return fmt.Errorf("storage: gap between snapshot %d and log %d", s.Index, f.base+1)
	case s.Index <= last && f.entries[s.Index-f.base-1].Term == s.Term:
		f.entries = f.entries[s.Index-f.base:]
		f.base = s.Index
	default: // the whole log predates or conflicts with the snapshot
		f.base, f.entries = s.Index, nil
	}
	return nil
}

func (f *File) replay() error {
	buf, err := io.ReadAll(f.wal)
	if err != nil {
		return err
	}
	off := 0
	for len(buf)-off >= headerSize {
		size := int(binary.LittleEndian.Uint32(buf[off:]))
		end := off + headerSize + size
		if size < 0 || end > len(buf) ||
			crc32.Checksum(buf[off+8:end], crcTable) != binary.LittleEndian.Uint32(buf[off+4:]) {
			break
		}
		if err := f.apply(buf[off+8], buf[off+headerSize:end]); err != nil {
			return err
		}
		off = end
	}
	if err := f.wal.Truncate(int64(off)); err != nil {
		return err
	}
	_, err = f.wal.Seek(int64(off), io.SeekStart)
	return err
}

func (f *File) apply(typ byte, payload []byte) error {
	switch typ {
	case recHardState:
		if len(payload) != 16 {
			return errors.New("storage: bad hard state record")
		}
		f.hs.Term = binary.LittleEndian.Uint64(payload)
		f.hs.VotedFor = binary.LittleEndian.Uint64(payload[8:])
	case recEntry:
		e := &pb.Entry{}
		if err := proto.Unmarshal(payload, e); err != nil {
			return err
		}
		switch {
		case e.Index == 0:
			return errors.New("storage: entry with index 0")
		case len(f.entries) == 0 || e.Index <= f.base:
			f.base, f.entries = e.Index-1, []*pb.Entry{e}
		case e.Index <= f.base+uint64(len(f.entries))+1:
			f.entries = replaceFrom(f.entries, f.base, []*pb.Entry{e})
		default:
			return fmt.Errorf("storage: gap in log at index %d", e.Index)
		}
	default:
		return fmt.Errorf("storage: unknown record type %d", typ)
	}
	return nil
}

func appendRecord(buf []byte, typ byte, payload []byte) []byte {
	start := len(buf)
	buf = append(buf, make([]byte, 8)...)
	buf = append(buf, typ)
	buf = append(buf, payload...)
	binary.LittleEndian.PutUint32(buf[start:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[start+4:], crc32.Checksum(buf[start+8:], crcTable))
	return buf
}

func encodeHardState(hs raft.HardState) []byte {
	b := binary.LittleEndian.AppendUint64(nil, hs.Term)
	return binary.LittleEndian.AppendUint64(b, hs.VotedFor)
}

// Load returns the recovered state.
func (f *File) Load() (raft.HardState, *pb.Snapshot, []*pb.Entry, error) {
	return f.hs, f.snap, append([]*pb.Entry(nil), f.entries...), nil
}

func appendEntries(buf []byte, entries []*pb.Entry) ([]byte, error) {
	for _, e := range entries {
		payload, err := proto.Marshal(e)
		if err != nil {
			return nil, err
		}
		buf = appendRecord(buf, recEntry, payload)
	}
	return buf, nil
}

// Save makes the batch durable with one fsync, or, for a snapshot, by
// atomically replacing the snapshot file and then the log.
func (f *File) Save(hs *raft.HardState, snap *pb.Snapshot, entries []*pb.Entry) error {
	if hs != nil {
		f.hs = *hs
	}
	if snap != nil {
		return f.install(snap, entries)
	}
	var buf []byte
	if hs != nil {
		buf = appendRecord(buf, recHardState, encodeHardState(*hs))
	}
	buf, err := appendEntries(buf, entries)
	if err != nil || len(buf) == 0 {
		return err
	}
	f.entries = replaceFrom(f.entries, f.base, entries)
	if _, err := f.wal.Write(buf); err != nil {
		return err
	}
	if f.sync {
		return f.wal.Sync()
	}
	return nil
}

func (f *File) install(snap *pb.Snapshot, entries []*pb.Entry) error {
	payload, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	payload = binary.LittleEndian.AppendUint32(payload, crc32.Checksum(payload, crcTable))
	if err := f.writeFile("snapshot", payload); err != nil {
		return err
	}
	buf := appendRecord(nil, recHardState, encodeHardState(f.hs))
	if buf, err = appendEntries(buf, entries); err != nil {
		return err
	}
	if err := f.writeFile("wal", buf); err != nil {
		return err
	}
	wal, err := os.OpenFile(filepath.Join(f.dir, "wal"), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	f.wal.Close()
	f.wal = wal
	f.snap, f.base, f.entries = snap, snap.Index, append([]*pb.Entry(nil), entries...)
	return nil
}

// writeFile atomically replaces a file in the storage directory.
func (f *File) writeFile(name string, data []byte) error {
	path := filepath.Join(f.dir, name)
	tmp, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	defer tmp.Close()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if f.sync {
		if err := tmp.Sync(); err != nil {
			return err
		}
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	if f.sync {
		return syncDir(f.dir)
	}
	return nil
}

func readSnapshot(path string) (*pb.Snapshot, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	n := len(b) - 4
	if n < 0 || crc32.Checksum(b[:n], crcTable) != binary.LittleEndian.Uint32(b[n:]) {
		return nil, errors.New("storage: corrupt snapshot")
	}
	s := &pb.Snapshot{}
	return s, proto.Unmarshal(b[:n], s)
}

// Close closes the log file.
func (f *File) Close() error { return f.wal.Close() }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
