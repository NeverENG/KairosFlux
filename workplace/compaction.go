package workplace

import (
	"context"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

var ErrMaintenance = errors.New("workplace: semantic compaction requires local WAL ownership")

// Retention applies to every catalog in one workplace. KeepLast includes
// the current generation (always retained). Snapshot pins apply to this pass.
type Retention struct {
	KeepLast  uint64
	Snapshots []string
	DryRun    bool
}

type CompactionReport struct {
	Restored                                         bool
	Retries                                          int
	Incremental                                      bool
	Edges                                            int
	Catalogs, BranchSnapshots, Retained, Unavailable int
	Blocks, Live, Reclaimable, Retired               int
	ReclaimableBytes, RetiredBytes                   int64
}

// FollowCompaction reconciles once at startup and after successful LSM
// merges. The callback runs outside both the file lock and the archive gate.
func (w *Workplace) FollowCompaction(ctx context.Context, p Retention, accept func(CompactionReport) error) error {
	if w == nil || accept == nil {
		return ErrInvalid
	}
	port := maintenance.Open(w.archive.db, w.archive.prefix)
	if port == nil {
		return ErrMaintenance
	}
	p.Snapshots = slices.Clone(p.Snapshots)
	return evolution.ObservePublications(ctx, []evolution.PublicationSource{port.Merges}, func(ctx context.Context, _ []int) error {
		r, err := w.CompactSemantic(ctx, p)
		if err != nil {
			return err
		}
		return accept(r)
	})
}

// CompactSemantic does not rewrite an SST in place. Verified unreachable
// objects get WAL tombstones, so replay and subsequent merges agree.
func (w *Workplace) CompactSemantic(ctx context.Context, p Retention) (CompactionReport, error) {
	var r CompactionReport
	if w == nil {
		return r, ErrInvalid
	}
	port := maintenance.Open(w.archive.db, w.archive.prefix)
	if port == nil {
		return r, ErrMaintenance
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	for _, id := range p.Snapshots {
		if !digest(id) {
			return r, ErrInvalid
		}
	}
	port.Maintenance.Lock()
	defer port.Maintenance.Unlock()
	port.Gate.Lock()
	defer port.Gate.Unlock()
	memo, _ := port.Memo.(*reachability)
	if !p.DryRun {
		port.Memo = nil
	}
	// Freeze the old memo, then let publishers proceed during inventory,
	// recovery and graph serialization. Check the epoch before any tombstone.
	// One collision retries against a stable cut to guarantee progress.
	for attempt := 0; ; attempt++ {
		r = CompactionReport{Retries: attempt}
		epoch := port.Epoch.Load()
		if attempt == 0 {
			port.Gate.Unlock()
		}
		t, batch, err := w.planCompaction(ctx, port, p, memo, &r)
		if attempt == 0 {
			port.Gate.Lock()
			if port.Epoch.Load() != epoch {
				memo = nil
				continue
			}
		}
		if err != nil {
			return r, err
		}
		return t.finish(port, p, batch)
	}
}

func (w *Workplace) planCompaction(ctx context.Context, port *maintenance.Port, p Retention, memo *reachability, r *CompactionReport) (*traversal, *maintenance.Batch, error) {
	if memo == nil && !p.DryRun && r.Retries == 0 {
		var err error
		memo, err = w.recoverReachability(ctx, port, p)
		if err != nil {
			return nil, nil, err
		}
		r.Restored = memo != nil
	}
	r.Incremental = !p.DryRun && memo.matches(p)
	if !r.Incremental {
		memo = newReachability(p)
		for _, id := range p.Snapshots {
			memo.pins[id] = true
		}
	}
	t := &traversal{ctx, w, &namespace{db: w.archive, prefix: managedPrefix}, memo, map[string]bool{}, r}
	changed := !r.Incremental || len(memo.added) > 0 || len(memo.advanced) > 0
	var err error
	if r.Incremental {
		err = t.advance()
	} else {
		err = t.rebuild(port)
	}
	if err != nil {
		return nil, nil, err
	}
	if !changed || p.DryRun {
		return t, nil, nil
	}
	batch, err := memo.graph.Prepare(ctx, memo.image)
	if err != nil {
		return nil, nil, err
	}
	// A policy change or retry can replace an existing image whose bank
	// is not represented in the newly rebuilt memo.
	if !r.Incremental {
		prior, err := readCheckpoint(port)
		if err != nil {
			return nil, nil, err
		}
		if prior != nil {
			batch.Image.Alternate = !prior.Image.Alternate
		}
	}
	if err := batch.Write(ctx, port); err != nil {
		return nil, nil, err
	}
	return t, &batch, nil
}

func (t *traversal) finish(port *maintenance.Port, p Retention, batch *maintenance.Batch) (CompactionReport, error) {
	r, memo, roots, ctx := *t.report, t.reachability, t.roots, t.ctx
	t.report = &r
	r.Catalogs, r.BranchSnapshots, r.Retained, r.Unavailable = len(memo.heads), memo.branches, memo.retained, memo.unavailable
	dead := memo.graph.Candidates()
	r.Blocks = memo.graph.Len()
	r.Live = r.Blocks - len(dead)
	r.Reclaimable = len(dead)
	for _, size := range dead {
		r.ReclaimableBytes += int64(size)
	}
	if p.DryRun {
		return r, ctx.Err()
	}
	if batch == nil {
		port.Memo = memo
		return r, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	if err := invalidate(port); err != nil {
		return r, err
	}
	// Retire descriptors before children. After an interruption, a missing
	// historical root is distinguishable from a broken retained closure.
	order := slices.Sorted(maps.Keys(dead))
	slices.SortStableFunc(order, func(a, b string) int {
		if roots[a] == roots[b] {
			return 0
		}
		if roots[a] {
			return -1
		}
		return 1
	})
	// Bound the number of WAL pairs that a queued reader waits behind.
	// Roots precede children, so a new reader between groups either sees
	// an intact generation or an already retired root.
	for group := range slices.Chunk(order, 16) {
		if err := t.retire(port, group); err != nil {
			return r, err
		}
	}
	if err := memo.publishCheckpoint(port, *batch); err != nil {
		return r, err
	}
	memo.graph.Commit()
	port.Memo = memo
	return r, nil
}

func digest(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && strings.ToLower(s) == s
}

func (t *traversal) rebuild(port *maintenance.Port) error {
	ctx, scope := t.ctx, t.w.archive.prefix
	branchPins := map[string]bool{}
	err := port.Walk(ctx, scope, branch.BasisPrefix, func(k string, n uint64, v temporal.Version, _ uint64) error {
		if n != 1 || k != branch.BasisPrefix+v.PersistedHash {
			return ErrCorrupt
		}
		snap, err := branch.BasisSnapshot(v.Payload)
		if err != nil {
			return err
		}
		branchPins[snap] = true
		return nil
	})
	if err != nil {
		return err
	}
	t.branches = len(branchPins)
	for id := range branchPins {
		t.pins[id] = true
	}

	err = port.Walk(ctx, scope, managedPrefix, func(k string, n uint64, v temporal.Version, cur uint64) error {
		key := strings.TrimPrefix(k, managedPrefix)
		if n != 1 || (key != semantic.SurveyBlockKey(v.PersistedHash) && key != viewPrefix+v.PersistedHash) {
			return ErrCorrupt
		}
		return t.graph.Add(key, len(v.Payload))
	})
	if err != nil {
		return err
	}

	var keep []catalogHead

	err = port.Walk(ctx, scope, headPrefix, func(k string, n uint64, v temporal.Version, cur uint64) error {
		if cur == 0 || !digest(strings.TrimPrefix(k, headPrefix)) {
			return ErrCorrupt
		}
		// Ignore a staged head without its publication pointer.
		if n > cur {
			return nil
		}
		h, err := readHead(v.Payload)
		if err != nil {
			return err
		}
		if n == cur {
			t.heads[k] = cur
		}
		if !h.Managed {
			return nil
		}
		root := semantic.SurveyBlockKey(h.Survey)
		t.roots[root] = true
		if cur-n < max(t.policy.KeepLast, 1) || t.pins[h.Snapshot] {
			if !t.graph.Has(root) && n != cur {
				// Widening retention cannot bring back retired generations.
				t.unavailable++
				return nil
			}
			keep = append(keep, h)
		}
		return nil
	})
	if err != nil {
		return err
	}

	for _, h := range keep {
		if err := t.apply(h, 1); err != nil {
			return err
		}
	}
	return nil
}

func (t *traversal) retire(port *maintenance.Port, keys []string) error {
	port.Readers.Lock()
	defer port.Readers.Unlock()
	for _, key := range keys {
		if err := t.ctx.Err(); err != nil {
			return err
		}
		if err := port.Retire(t.w.archive.prefix+managedPrefix+key, key[len(key)-64:]); err != nil {
			return err
		}
		semantic.ForgetSurveyBlock(port.Pages, key)
		t.report.Retired++
		t.report.RetiredBytes += int64(t.graph.Candidates()[key])
	}
	return nil
}
