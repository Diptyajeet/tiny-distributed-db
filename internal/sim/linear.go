package sim

import (
	"encoding/binary"
	"math"
	"slices"
	"time"
)

// Op is one client operation on a single integer register, as seen from
// outside. An operation takes effect at some instant between Call and Return.
type Op struct {
	Kind         OpKind
	Arg, Old     int64 // Write: Arg. CAS: change Old to Arg.
	Result       int64 // Read: the value. CAS: 1 if it swapped.
	Call, Return time.Duration
}

type OpKind uint8

const (
	OpRead OpKind = iota
	OpWrite
	OpCAS
)

// Never is the Return of an operation whose outcome is unknown. It may take
// effect at any time after Call, or not at all.
const Never = time.Duration(math.MaxInt64)

// apply runs op on a register and reports whether its result is possible.
func (o *Op) apply(v int64) (next int64, ok bool) {
	unknown := o.Return == Never
	switch o.Kind {
	case OpRead:
		return v, unknown || o.Result == v
	case OpWrite:
		return o.Arg, true
	}
	if v == o.Old {
		return o.Arg, unknown || o.Result == 1
	}
	return v, unknown || o.Result == 0
}

// Linearizable reports whether some order of the operations explains every
// result and respects real time: if one returned before another was called, it
// comes first. This is the search of Wing and Gong with Lowe's memoization of
// visited (operations done, value) states.
func Linearizable(ops []Op, initial int64) bool {
	ops = slices.Clone(ops)
	slices.SortStableFunc(ops, func(a, b Op) int { return int(min(max(a.Call-b.Call, -1), 1)) })
	done := make([]uint64, (len(ops)+63)/64)
	left := 0 // completed operations still to place
	for _, o := range ops {
		if o.Return != Never {
			left++
		}
	}
	seen := map[string]bool{}
	var search func(v int64, left, first int) bool
	search = func(v int64, left, first int) bool {
		if left == 0 {
			return true // the rest may never have happened
		}
		for first < len(ops) && done[first/64]>>(first%64)&1 == 1 {
			first++
		}
		key := binary.LittleEndian.AppendUint64(nil, uint64(v))
		for _, w := range done {
			key = binary.LittleEndian.AppendUint64(key, w)
		}
		if seen[string(key)] {
			return false
		}
		seen[string(key)] = true
		// Only an operation called before every pending return can be next.
		deadline := Never
		for i := first; i < len(ops) && ops[i].Call <= deadline; i++ {
			if done[i/64]>>(i%64)&1 == 0 {
				deadline = min(deadline, ops[i].Return)
			}
		}
		for i := first; i < len(ops) && ops[i].Call <= deadline; i++ {
			if done[i/64]>>(i%64)&1 == 1 {
				continue
			}
			next, ok := ops[i].apply(v)
			if !ok {
				continue
			}
			rest := left
			if ops[i].Return != Never {
				rest--
			}
			done[i/64] |= 1 << (i % 64)
			if search(next, rest, first) {
				return true
			}
			done[i/64] &^= 1 << (i % 64)
		}
		return false
	}
	return search(initial, left, 0)
}
