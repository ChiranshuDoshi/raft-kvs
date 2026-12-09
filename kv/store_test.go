package kv

import (
	"testing"

	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
)

func TestRetryIsNotAppliedTwice(t *testing.T) {
	s := NewStore()
	req := &kvpb.Request{Op: kvpb.Op_OP_APPEND, Key: "k", Value: []byte("x"), ClientId: 7, Seq: 1}
	s.Apply(req)
	s.Apply(req)
	if got := string(s.Get("k").Value); got != "x" {
		t.Fatalf("got %q", got)
	}
}

func TestCompareAndSwap(t *testing.T) {
	s := NewStore()
	cas := func(seq uint64, old, new string) bool {
		return s.Apply(&kvpb.Request{Op: kvpb.Op_OP_CAS, Key: "k", Expected: []byte(old),
			Value: []byte(new), ClientId: 1, Seq: seq}).Swapped
	}
	if cas(1, "", "a") {
		t.Fatal("swapped a missing key")
	}
	s.Apply(&kvpb.Request{Op: kvpb.Op_OP_PUT, Key: "k", Value: []byte("a"), ClientId: 1, Seq: 2})
	if cas(3, "b", "c") || !cas(4, "a", "c") {
		t.Fatal("wrong CAS outcome")
	}
}
