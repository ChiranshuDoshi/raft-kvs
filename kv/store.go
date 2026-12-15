// Package kv is the replicated state machine: a string-keyed map with client
// sessions for exactly-once writes.
package kv

import (
	"bytes"

	"google.golang.org/protobuf/proto"

	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
)

// Store is a deterministic state machine. It is not safe for concurrent use.
type Store struct {
	data     map[string][]byte
	sessions map[uint64]*kvpb.Session
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{data: map[string][]byte{}, sessions: map[uint64]*kvpb.Session{}}
}

// Get reads a key without going through the log.
func (s *Store) Get(key string) *kvpb.Response {
	v, ok := s.data[key]
	return &kvpb.Response{Value: v, Found: ok}
}

// Snapshot serializes the whole state.
func (s *Store) Snapshot() ([]byte, error) {
	return proto.Marshal(&kvpb.State{Data: s.data, Sessions: s.sessions})
}

// Restore replaces the state with a snapshot.
func (s *Store) Restore(b []byte) error {
	st := &kvpb.State{}
	if err := proto.Unmarshal(b, st); err != nil {
		return err
	}
	*s = *NewStore()
	for k, v := range st.Data {
		s.data[k] = v
	}
	for id, session := range st.Sessions {
		s.sessions[id] = session
	}
	return nil
}

// Apply executes one committed request.
func (s *Store) Apply(r *kvpb.Request) *kvpb.Response {
	if r.Op == kvpb.Op_OP_GET {
		return s.Get(r.Key) // reads are idempotent and need no session
	}
	if last := s.sessions[r.ClientId]; last != nil && r.Seq <= last.Seq {
		return last.Response
	}
	old, found := s.data[r.Key]
	resp := &kvpb.Response{Found: found}
	switch r.Op {
	case kvpb.Op_OP_PUT:
		s.data[r.Key] = r.Value
	case kvpb.Op_OP_APPEND:
		// Never grow old in place: earlier responses may still point at it.
		s.data[r.Key] = append(old[:len(old):len(old)], r.Value...)
	case kvpb.Op_OP_CAS:
		if found && bytes.Equal(old, r.Expected) {
			s.data[r.Key] = r.Value
			resp.Swapped = true
		}
	case kvpb.Op_OP_DELETE:
		delete(s.data, r.Key)
	}
	s.sessions[r.ClientId] = &kvpb.Session{Seq: r.Seq, Response: resp}
	return resp
}
