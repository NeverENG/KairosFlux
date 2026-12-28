package storage

import (
	"context"
	"runtime"
	"sync"
)

// Only sidecar I/O is independent of publication order. Shadow checks,
// projection callbacks, and mutations of the candidate set stay on the
// caller. A missing or damaged stripe still needs exact block projection.
type stripeMatch struct {
	rows    [stripeBlocks]uint64
	indexed bool
}
type tableMatches struct {
	stripes         []stripeMatch
	bytes, fallback int
}

const (
	probeWindow       = 24
	maxPlannedStripes = 64
)

// At most one query per engine borrows extra workers, without waiting or
// queuing other readers. Each slot retains at most 64 stripes, so a wide
// lookup carries less than 1 MiB of row masks regardless of table count.
func (m *Engine) scanCandidates(ctx context.Context, p *probe, tables []termTable, revision string) error {
	workers := min(8, runtime.GOMAXPROCS(0))
	if len(tables) < probeWindow || workers == 1 || !m.termPrefetch.CompareAndSwap(false, true) {
		for _, t := range tables {
			if err := p.scan(ctx, t, revision); err != nil {
				return err
			}
		}
		return nil
	}
	defer m.termPrefetch.Store(false)
	var window [probeWindow]tableMatches
	for len(tables) > 0 {
		batch := tables[:min(len(tables), probeWindow)]
		read := func(id int) {
			for i := id; i < len(batch); i += workers {
				if ctx.Err() != nil {
					return
				}
				window[i].read(ctx, batch[i], revision, p.want, p.partition)
			}
		}
		var wg sync.WaitGroup
		for i := 1; i < min(workers, len(batch)); i++ {
			wg.Go(func() { read(i) })
		}
		read(0)
		wg.Wait()
		if err := ctx.Err(); err != nil {
			return err
		}
		for i, t := range batch {
			plan := &window[i]
			p.stats.IndexBytes += plan.bytes
			p.stats.FallbackBlocks += plan.fallback
			if err := p.scanWithMatches(ctx, t, revision, plan.stripes); err != nil {
				return err
			}
		}
		tables = tables[len(batch):]
	}
	return nil
}

func (plan *tableMatches) read(ctx context.Context, t termTable, revision string, want signature, partition []byte) {
	plan.stripes = plan.stripes[:0]
	plan.bytes, plan.fallback = 0, 0
	if t.index == nil {
		return
	}
	n := len(t.index.entries)
	if n == 0 || n > maxPlannedStripes*stripeBlocks {
		return
	}
	stripes := (n + stripeBlocks - 1) / stripeBlocks
	if cap(plan.stripes) < stripes {
		plan.stripes = make([]stripeMatch, stripes)
	} else {
		plan.stripes = plan.stripes[:stripes]
	}
	f, owned := t.openTerms()
	if owned != nil {
		defer owned.Close()
	}
	local := probe{want: want}
	seed := termSeed(t.path, revision)
	lo, hi := partitionBlocks(t.index.entries, partition)
	for i := lo / stripeBlocks; i*stripeBlocks < hi; i++ {
		if ctx.Err() != nil {
			return
		}
		s := &plan.stripes[i]
		first := i * stripeBlocks
		s.indexed = local.masks(f, seed, first, s.rows[:min(stripeBlocks, n-first)])
	}
	plan.bytes, plan.fallback = local.stats.IndexBytes, local.stats.FallbackBlocks
}
