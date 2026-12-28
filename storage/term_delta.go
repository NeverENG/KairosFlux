package storage

import (
	"hash/maphash"
	"math/bits"
	"slices"
)

// Recent changes are an exclusion proof, never a source of rows. A hash
// collision or a matching signature may cause a rescan, never a cache hit.
// Both sides share a process-local seed. Nothing here survives a reopen.
var termKeySeed = maphash.MakeSeed()

const (
	// 12 KiB per projected engine, allocated on its first mutation.
	termWindow   = 512
	maxFenceKeys = 1 << 18
	// Preserve the old worst-case binary search depth (64 large lookups)
	// while allowing a narrow subscription to span a longer write burst.
	termSearchBudget = 64 * 19
)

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
	// Keep a bounded record of the latest write to each prefix bucket.
	// A collision can only force another probe, never justify a stale read.
	if n := m.opts.Projection.PartitionBytes; n > 0 && len(key) >= n {
		if m.partitionEpochs == nil {
			m.partitionEpochs = new([4096]uint64)
		}
		m.partitionEpochs[m.partitionSlot(key[:n])] = m.termEpoch
	}
}

func (m *Engine) partitionSlot(prefix []byte) uint64 {
	return maphash.Bytes(termKeySeed, prefix) % uint64(len(m.partitionEpochs))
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
	if n > maxFenceKeys {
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
	if len(f.keys) <= 2 {
		return slices.Contains(f.keys, change.key)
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
	lag := current.epoch - prev.view.epoch
	if prev.fence == nil || prev.view.untracked != current.untracked || lag > termWindow || m.termChanges == nil {
		return false
	}
	// Avoid extending the read-side critical section by a factor of eight
	// for large fences. Above budget, use the ordinary pinned probe.
	if int(lag)*bits.Len(uint(len(prev.fence.keys))) > termSearchBudget {
		return false
	}
	for epoch := prev.view.epoch; epoch != current.epoch; epoch++ {
		if prev.fence.affected(m.termChanges[epoch%termWindow]) {
			return false
		}
	}
	return true
}
