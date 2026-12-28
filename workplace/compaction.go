package workplace

import (
	"context"
	"encoding/hex"
	"encoding/json"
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
	pins := map[string]bool{}
	for _, id := range p.Snapshots {
		if !digest(id) {
			return r, ErrInvalid
		}
		pins[id] = true
	}
	port.Gate.Lock()
	defer port.Gate.Unlock()
	scope := w.archive.prefix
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
		return r, err
	}
	r.BranchSnapshots = len(branchPins)
	dead := map[string]int{}
	err = port.Walk(ctx, scope, managedPrefix, func(k string, n uint64, v temporal.Version, cur uint64) error {
		key := strings.TrimPrefix(k, managedPrefix)
		if n != 1 || (key != semantic.SurveyBlockKey(v.PersistedHash) && key != viewPrefix+v.PersistedHash) {
			return ErrCorrupt
		}
		dead[key] = len(v.Payload)
		return nil
	})
	if err != nil {
		return r, err
	}
	r.Blocks = len(dead)
	var keep []catalogHead
	roots := map[string]bool{}
	err = port.Walk(ctx, scope, headPrefix, func(k string, n uint64, v temporal.Version, cur uint64) error {
		if cur == 0 || !digest(strings.TrimPrefix(k, headPrefix)) {
			return ErrCorrupt
		}
		// Ignore a staged head without its publication pointer.
		if n > cur {
			return nil
		}
		var h catalogHead
		if json.Unmarshal(v.Payload, &h) != nil || !digest(h.Snapshot) || !digest(h.Survey) || !digest(h.View) {
			return ErrCorrupt
		}
		if n == cur {
			r.Catalogs++
		}
		if !h.Managed {
			return nil
		}
		root := semantic.SurveyBlockKey(h.Survey)
		roots[root] = true
		if cur-n < max(p.KeepLast, 1) || pins[h.Snapshot] || branchPins[h.Snapshot] {
			if _, ok := dead[root]; !ok && n != cur {
				// Widening retention cannot bring back retired generations.
				r.Unavailable++
				return nil
			}
			keep = append(keep, h)
		}
		return nil
	})
	if err != nil {
		return r, err
	}
	objects := &namespace{db: w.archive, prefix: managedPrefix}
	live := map[string]bool{}
	for _, h := range keep {
		keys, err := semantic.SurveyBlocks(ctx, objects, h.Survey, h.Snapshot)
		if err != nil {
			return r, err
		}
		for _, key := range append(keys, viewPrefix+h.View) {
			if _, ok := dead[key]; !ok {
				return r, ErrCorrupt
			}
			live[key] = true
		}
		r.Retained++
	}
	for k := range live {
		delete(dead, k)
	}
	r.Live = len(live)
	r.Reclaimable = len(dead)
	for _, size := range dead {
		r.ReclaimableBytes += int64(size)
	}
	if p.DryRun {
		return r, ctx.Err()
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
	for _, key := range order {
		if err := ctx.Err(); err != nil {
			return r, err
		}
		if err := port.Retire(w.archive.prefix+managedPrefix+key, key[len(key)-64:]); err != nil {
			return r, err
		}
		r.Retired++
		r.RetiredBytes += int64(dead[key])
	}
	return r, nil
}

func digest(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && strings.ToLower(s) == s
}
