// Package linearize checks key-value histories for linearizability using the
// Wing & Gong search with Lowe's memoization. Keys are independent objects, so
// each is checked on its own.
package linearize

import (
	"slices"
	"strings"

	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
)

// Op is one client operation. Call and Return are positions in a single total
// order of events. A pending op never got a reply: it may have taken effect at
// any time after Call, or not at all.
type Op struct {
	Call, Return int64
	Pending      bool
	Input        *kvpb.Request
	Output       *kvpb.Response // nil if pending
}

// Result is the verdict on a history.
type Result int

const (
	Ok Result = iota
	Illegal
	Unknown // the search budget ran out
)

func (r Result) String() string { return [...]string{"ok", "illegal", "unknown"}[r] }

type state struct {
	value string
	found bool
}

// step applies op to s, reporting false if the observed output is impossible.
func step(s state, op *Op) (state, bool) {
	in, out := op.Input, op.Output
	next := s
	switch in.Op {
	case kvpb.Op_OP_GET:
		return s, out.Found == s.found && string(out.Value) == s.value
	case kvpb.Op_OP_PUT:
		next = state{string(in.Value), true}
	case kvpb.Op_OP_APPEND:
		next = state{s.value + string(in.Value), true}
	case kvpb.Op_OP_DELETE:
		next = state{}
	case kvpb.Op_OP_CAS:
		swap := s.found && s.value == string(in.Expected)
		if out != nil && out.Swapped != swap {
			return s, false
		}
		if swap {
			next = state{string(in.Value), true}
		}
	}
	return next, out == nil || out.Found == s.found
}

// Check checks a history, spending at most budget search steps per key
// (0 means no limit). On failure it also returns the offending key.
func Check(history []Op, budget int) (Result, string) {
	byKey := map[string][]*Op{}
	for i := range history {
		op := &history[i]
		if op.Pending && op.Input.Op == kvpb.Op_OP_GET {
			continue // no effect and no observation
		}
		byKey[op.Input.Key] = append(byKey[op.Input.Key], op)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	verdict, bad := Ok, ""
	for _, k := range keys {
		switch checkKey(byKey[k], budget) {
		case Illegal:
			return Illegal, k
		case Unknown:
			verdict, bad = Unknown, k
		}
	}
	return verdict, bad
}

// event is a node of the doubly linked list of calls and returns.
type event struct {
	op         *Op
	id         int
	ret        *event // set on call events
	prev, next *event
}

func build(ops []*Op) *event {
	type point struct {
		at int64
		e  *event
	}
	var points []point
	for i, op := range ops {
		ret := &event{op: op, id: i}
		call := &event{op: op, id: i, ret: ret}
		end := op.Return
		if op.Pending {
			end = 1<<63 - 1
		}
		points = append(points, point{op.Call, call}, point{end, ret})
	}
	slices.SortStableFunc(points, func(a, b point) int {
		switch {
		case a.at < b.at:
			return -1
		case a.at > b.at:
			return 1
		}
		return 0
	})
	head := &event{}
	last := head
	for _, p := range points {
		last.next, p.e.prev = p.e, last
		last = p.e
	}
	return head
}

// lift removes a call and its return from the list; unlift undoes it.
func lift(call *event) {
	for _, e := range []*event{call, call.ret} {
		e.prev.next = e.next
		if e.next != nil {
			e.next.prev = e.prev
		}
	}
}

func unlift(call *event) {
	for _, e := range []*event{call.ret, call} {
		e.prev.next = e
		if e.next != nil {
			e.next.prev = e
		}
	}
}

func checkKey(ops []*Op, budget int) Result {
	head := build(ops)
	done := make([]byte, (len(ops)+7)/8) // bitset of linearized ops
	seen := map[string]bool{}
	type frame struct {
		call *event
		prev state
	}
	var stack []frame
	var s state
	var key strings.Builder
	e := head.next
	for steps := 0; e != nil; steps++ {
		if budget > 0 && steps > budget {
			return Unknown
		}
		if e.ret != nil { // a call: try to linearize it here
			if next, ok := step(s, e.op); ok {
				done[e.id/8] |= 1 << (e.id % 8)
				key.Reset()
				key.Write(done)
				if next.found {
					key.WriteByte(1)
				} else {
					key.WriteByte(0)
				}
				key.WriteString(next.value)
				if !seen[key.String()] {
					seen[key.String()] = true
					stack = append(stack, frame{e, s})
					s = next
					lift(e)
					e = head.next
					continue
				}
				done[e.id/8] &^= 1 << (e.id % 8)
			}
			e = e.next
			continue
		}
		// A return: its op had to be linearized by now.
		if e.op.Pending {
			return Ok // only pending ops remain
		}
		if len(stack) == 0 {
			return Illegal
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		s = top.prev
		done[top.call.id/8] &^= 1 << (top.call.id % 8)
		unlift(top.call)
		e = top.call.next
	}
	return Ok
}
