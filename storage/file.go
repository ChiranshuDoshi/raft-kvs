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
	if err := f.replay(); err != nil {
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
		if e.Index == 0 || e.Index > uint64(len(f.entries))+1 {
			return fmt.Errorf("storage: gap in log at index %d", e.Index)
		}
		f.entries = replaceFrom(f.entries, 0, []*pb.Entry{e})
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
func (f *File) Load() (raft.HardState, []*pb.Entry, error) {
	return f.hs, append([]*pb.Entry(nil), f.entries...), nil
}

// Save appends one batch of records and fsyncs once.
func (f *File) Save(hs *raft.HardState, entries []*pb.Entry) error {
	var buf []byte
	if hs != nil {
		f.hs = *hs
		buf = appendRecord(buf, recHardState, encodeHardState(*hs))
	}
	for _, e := range entries {
		payload, err := proto.Marshal(e)
		if err != nil {
			return err
		}
		buf = appendRecord(buf, recEntry, payload)
	}
	if len(buf) == 0 {
		return nil
	}
	f.entries = replaceFrom(f.entries, 0, entries)
	if _, err := f.wal.Write(buf); err != nil {
		return err
	}
	if f.sync {
		return f.wal.Sync()
	}
	return nil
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
