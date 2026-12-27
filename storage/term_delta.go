package storage

import (
	"hash/maphash"
	"slices"
)

// Recent changes are an exclusion proof, never a source of rows. A hash
// collision or a matching signature may cause a rescan, never a cache hit.
// Both sides share a process-local seed. Nothing here survives a reopen.
var termKeySeed = maphash.MakeSeed()

const termWindow = 64

type termChange struct {
	key   uint64
	terms signature
}

// Called with the memory lock held, in the same order as overlay mutations.
func (m *Engine) recordTermChange(key []byte, terms signature) {
	if m.termChanges == nil {
		m.termChanges = new([termWindow]termChange)
	}
	m.termChanges[m.termEpoch%termWindow] = termChange{maphash.Bytes(termKeySeed, key), terms}
	m.termEpoch++
}

// A filter's answer depends on old physical candidates (even hidden ones)
// and every pointer that can reveal them. Include absent pointer keys too.
// New candidates are checked separately against each incoming signature.
type termFence struct {
	want signature
	keys []uint64
}

func (p *probe) fence() *termFence {
	// Keep hashes only, with a separate 2 MiB cap. This witness remains
	// usable even when candidate payloads exceed the retained prefix budget.
	n := len(p.hits) + len(p.anchors)
	if n > 1<<18 {
		return nil
	}
	f := &termFence{want: p.want, keys: make([]uint64, 0, n)}
	for _, rows := range []map[string][]byte{p.hits, p.anchors} {
		for key := range rows {
			f.keys = append(f.keys, maphash.String(termKeySeed, key))
		}
	}
	slices.Sort(f.keys)
	return f
}

func (f *termFence) affected(change termChange) bool {
	if change.terms.covers(f.want) {
		return true
	}
	_, known := slices.BinarySearch(f.keys, change.key)
	return known
}

// The caller holds m.mu for a bounded check. Never carry a proof across
// an untracked change, an incomplete history, or a result that exceeded its limit.
func (m *Engine) unchanged(prev *termPrefix, current termView) bool {
	if current == prev.view {
		return true
	}
	if prev.fence == nil || prev.view.untracked != current.untracked || current.epoch-prev.view.epoch > termWindow || m.termChanges == nil {
		return false
	}
	for epoch := prev.view.epoch; epoch != current.epoch; epoch++ {
		if prev.fence.affected(m.termChanges[epoch%termWindow]) {
			return false
		}
	}
	return true
}
