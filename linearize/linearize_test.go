package linearize

import (
	"testing"

	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
)

func put(call, ret int64, v string) Op {
	return Op{Call: call, Return: ret, Input: &kvpb.Request{Op: kvpb.Op_OP_PUT, Key: "k", Value: []byte(v)},
		Output: &kvpb.Response{}}
}

// found on a put must match whether the key existed.
func overwrite(call, ret int64, v string) Op {
	op := put(call, ret, v)
	op.Output.Found = true
	return op
}

func get(call, ret int64, v string) Op {
	return Op{Call: call, Return: ret, Input: &kvpb.Request{Op: kvpb.Op_OP_GET, Key: "k"},
		Output: &kvpb.Response{Value: []byte(v), Found: v != ""}}
}

func pendingPut(call int64, v string) Op {
	op := put(call, 0, v)
	op.Pending, op.Output = true, nil
	return op
}

func TestCheck(t *testing.T) {
	cases := []struct {
		name string
		ops  []Op
		want Result
	}{
		{"sequential", []Op{put(1, 2, "a"), get(3, 4, "a")}, Ok},
		{"stale read", []Op{put(1, 2, "a"), overwrite(3, 4, "b"), get(5, 6, "a")}, Illegal},
		{"concurrent read may see either", []Op{put(1, 2, "a"), overwrite(3, 6, "b"), get(4, 5, "a")}, Ok},
		{"reads cannot go back", []Op{put(1, 2, "a"), overwrite(3, 10, "b"), get(4, 5, "b"), get(6, 7, "a")}, Illegal},
		{"pending write applied late", []Op{pendingPut(1, "a"), get(2, 3, ""), get(4, 5, "a")}, Ok},
		{"pending write never applied", []Op{pendingPut(1, "a"), get(2, 3, "")}, Ok},
		{"pending write cannot be undone", []Op{pendingPut(1, "a"), get(2, 3, "a"), get(4, 5, "")}, Illegal},
		{"lost write", []Op{put(1, 2, "a"), get(3, 4, "")}, Illegal},
	}
	for _, c := range cases {
		if got, _ := Check(c.ops, 0); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
