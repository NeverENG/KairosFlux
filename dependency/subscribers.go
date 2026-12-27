package dependency

import (
	"context"
	"hash/maphash"
	"maps"
	"slices"
)

// Reader lists are sorted by rule index. They are derived from the forward
// reads at build/restore time, so neither layout nor seed enters a checkpoint.
type subscriberIndex []map[Read][]int

var subscriberSeed = maphash.MakeSeed()

func newSubscribers(rules int) subscriberIndex {
	n := 1
	for n < 1024 && 16*n < rules {
		n *= 2
	}
	return make(subscriberIndex, n)
}

func (s subscriberIndex) bucket(r Read) int {
	if len(s) == 1 {
		return 0
	}
	return int(maphash.Comparable(subscriberSeed, r) & uint64(len(s)-1))
}

func (s subscriberIndex) readers(r Read) []int {
	if len(s) == 0 {
		return nil
	}
	return s[s.bucket(r)][r]
}

// add is only used while building a new graph in rule order.
func (s subscriberIndex) add(r Read, i int) {
	b := s.bucket(r)
	if s[b] == nil {
		s[b] = make(map[Read][]int)
	}
	s[b][r] = append(s[b][r], i)
}

// Each rule runs at most once, in topological order. A changed read toggles
// one membership, so the accumulated edits are already sorted and unique.
type edgeChanges map[Read][]int

func (edits edgeChanges) record(i int, before, after []Read) {
	for len(before) > 0 && len(after) > 0 {
		switch compare(before[0], after[0]) {
		case -1:
			edits[before[0]] = append(edits[before[0]], i)
			before = before[1:]
		case 1:
			edits[after[0]] = append(edits[after[0]], i)
			after = after[1:]
		default:
			before, after = before[1:], after[1:]
		}
	}
	for _, r := range before {
		edits[r] = append(edits[r], i)
	}
	for _, r := range after {
		edits[r] = append(edits[r], i)
	}
}

// Reconcile each touched list once, even when thousands of readers move
// from one witness to another during the same revision.
func (s subscriberIndex) revise(ctx context.Context, edits edgeChanges) (subscriberIndex, error) {
	next := slices.Clone(s)
	copied := make([]bool, len(s))
	for r, changes := range edits {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b := s.bucket(r)
		if !copied[b] {
			next[b] = maps.Clone(s[b])
			copied[b] = true
		}
		ids := toggleReaders(s[b][r], changes)
		if len(ids) == 0 {
			delete(next[b], r)
			if len(next[b]) == 0 {
				next[b] = nil
			}
			continue
		}
		if next[b] == nil {
			next[b] = make(map[Read][]int)
		}
		next[b][r] = ids
	}
	return next, nil
}

func toggleReaders(old, changes []int) []int {
	if len(old) == 0 {
		return changes
	}
	if slices.Equal(old, changes) {
		return nil
	}
	out := make([]int, 0, len(old)+len(changes))
	for len(old) > 0 && len(changes) > 0 {
		switch {
		case old[0] < changes[0]:
			out = append(out, old[0])
			old = old[1:]
		case old[0] > changes[0]:
			out = append(out, changes[0])
			changes = changes[1:]
		default:
			old, changes = old[1:], changes[1:]
		}
	}
	out = append(out, old...)
	out = append(out, changes...)
	// A mass withdrawal can leave a handful of readers. Do not pin the
	// former list's entire capacity in every subsequent immutable branch.
	if len(out) < cap(out)/4 {
		return slices.Clone(out)
	}
	return out
}
