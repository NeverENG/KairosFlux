package profile

import (
	"context"

	"encoding/json"
	"slices"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/fold"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const (
	checkpointPrefix = "kf:profile:v1:"
	// Bound how much locality a composed block may lose after restore.
	fanIn = fold.FanIn
)

// The snapshot's canonical pin order is the implicit key for Events.
// Runs follow group first appearance, then business order within the group.
type checkpoint struct {
	Snapshot, Revision string
	Steps              []string
	BlockSize          int
	Events             []Event
	Runs               []fold.Run
}
type RestoreStats = fold.RestoreStats

func (b Summary) table() fold.Table {
	paths := make([][][]int, 2)
	for i := range paths {
		paths[i] = make([][]int, len(b.exits))
	}
	for j, t := range b.exits {
		for lane, p := range []path{t.certain, t.possible} {
			for _, pos := range p {
				paths[lane][j] = append(paths[lane][j], pos-b.from)
			}
		}
	}
	return fold.Table{Rows: b.until - b.from, Paths: paths}
}

func (p *Plan) bind(t fold.Table, start int) (Summary, error) {
	if len(t.Paths) != 2 || len(t.Paths[0]) != len(p.steps)+1 || len(t.Paths[1]) != len(p.steps)+1 || t.Rows > len(p.rows)-start {
		return Summary{}, ErrCoverage
	}
	b := Summary{plan: p, from: start, until: start + t.Rows, exits: make([]transition, len(p.steps)+1)}
	for j := range b.exits {
		for _, pos := range t.Paths[0][j] {
			b.exits[j].certain = append(b.exits[j].certain, pos+start)
		}
		for _, pos := range t.Paths[1][j] {
			b.exits[j].possible = append(b.exits[j].possible, pos+start)
		}
	}
	return b, nil
}

// DefinitionID identifies the event decoder revision and ordered steps.
// Block size affects physical placement only.
func (x *Index) DefinitionID() string {
	raw, _ := json.Marshal(struct {
		Revision string
		Steps    []string
	}{x.def.Revision, x.def.Steps})
	return temporal.HashPayload(raw)
}

// Save persists normalized observations and all-entry transitions. Only the
// final checkpoint binds the reusable mathematical tables to specific evidence.
func (x *Index) Save(ctx context.Context, a evidence.Archive) (string, error) {
	if x == nil || a == nil || x.snapshot == nil {
		return "", ErrInvalidInput
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	c := checkpoint{Snapshot: x.SnapshotID(), Revision: x.def.Revision, Steps: x.def.Steps, BlockSize: x.size}
	if !utf8.ValidString(c.Revision) {
		return "", ErrInvalidInput
	}
	for _, step := range c.Steps {
		if !utf8.ValidString(step) {
			return "", ErrInvalidInput
		}
	}
	seen := map[Group]bool{}
	for _, cut := range x.snapshot.Cuts() {
		for _, ref := range cut.Refs {
			e := x.events[ref]
			if !utf8.ValidString(e.Group.Subject) || !utf8.ValidString(e.Group.Object) || !utf8.ValidString(e.Kind) {
				return "", ErrInvalidInput
			}
			c.Events = append(c.Events, e)
			p := x.groups[e.Group]
			if seen[e.Group] || p == nil {
				continue
			}
			seen[e.Group] = true
			// A restored block may itself cover a whole run. Limit the row
			// span as well as the leaf count across repeated save/restore cycles.
			for blocks := p.blocks; len(blocks) > 0; {
				n := min(fanIn, len(blocks))
				for n > 1 && (blocks[n-1].until-blocks[0].from-1)/x.size >= fanIn {
					n--
				}
				batch := blocks[:n]
				blocks = blocks[n:]
				r, err := saveRun(ctx, a, batch)
				if err != nil {
					return "", err
				}
				c.Runs = append(c.Runs, r)
			}
		}
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id := temporal.HashPayload(raw)
	if err := immutable.Put(a, checkpointPrefix+id, id, raw, "profile"); err != nil {
		return "", err
	}
	return id, nil
}

// Predict the expected digest using the independent in-memory algebra.
func saveRun(ctx context.Context, a evidence.Archive, blocks []Summary) (fold.Run, error) {
	leaves := make([]fold.Table, len(blocks))
	total := blocks[0]
	for i, b := range blocks {
		leaves[i] = b.table()
		if i == 0 {
			continue
		}
		var err error
		total, err = total.Then(b)
		if err != nil {
			return fold.Run{}, err
		}
	}
	return fold.Save(ctx, a, leaves, total.table())
}

// Restore rebinds a checkpoint without calling Decode. The caller must change
// Revision whenever the decoder changes. The returned index supports Refresh.
func Restore(ctx context.Context, a Reader, id string, s *evidence.Snapshot, def Definition) (*Index, RestoreStats, error) {
	var stats RestoreStats
	if a == nil || len(id) != 64 || s == nil || s.ID() == "" || !def.valid() {
		return nil, stats, ErrInvalidInput
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	raw, err := immutable.ReadView(a, checkpointPrefix+id, 1, id)
	if err != nil {
		return nil, stats, err
	}
	var c checkpoint
	if json.Unmarshal(raw, &c) != nil || c.BlockSize <= 0 || c.Snapshot != s.ID() || c.Revision != def.Revision || !slices.Equal(c.Steps, def.Steps) {
		return nil, stats, ErrCoverage
	}
	def.Steps = slices.Clone(def.Steps)
	x := &Index{snapshot: s, def: def, size: c.BlockSize, complete: true, events: map[Ref]Event{}, groups: map[Group]*projection{}}
	cuts := s.Cuts()
	for _, cut := range cuts {
		x.complete = x.complete && cut.Complete
	}
	var order []Group
	seen := map[Group]bool{}
	w := s.Scope()
	for _, cut := range cuts {
		for _, ref := range cut.Refs {
			if len(c.Events) == 0 {
				return nil, stats, ErrCoverage
			}
			e := c.Events[0]
			c.Events = c.Events[1:]
			if e.Group.Subject == "" || e.Unknown != (e.Kind == "") {
				return nil, stats, ErrCoverage
			}
			x.events[ref] = e
			if !seen[e.Group] {
				order = append(order, e.Group)
				seen[e.Group] = true
			}
			if e.At < w.From || e.At >= w.Until {
				continue
			}
			if x.groups[e.Group] == nil {
				x.groups[e.Group] = &projection{plan: x.plan(e.Group)}
			}
			p := x.groups[e.Group].plan
			p.rows = append(p.rows, observation{e, ref})
		}
	}
	for _, g := range order {
		p := x.groups[g]
		if p == nil {
			continue
		}
		if _, err := p.plan.ordered(); err != nil {
			return nil, stats, err
		}
		total, err := p.plan.Summarize(0, 0)
		if err != nil {
			return nil, stats, err
		}
		for total.until < len(p.plan.rows) {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			if len(c.Runs) == 0 {
				return nil, stats, ErrCoverage
			}
			table, err := c.Runs[0].Load(ctx, a, &stats)
			if err != nil {
				return nil, stats, err
			}
			c.Runs = c.Runs[1:]
			b, err := p.plan.bind(table, total.until)
			if err != nil {
				return nil, stats, err
			}
			p.blocks = append(p.blocks, b)
			total, err = total.Then(b)
			if err != nil {
				return nil, stats, err
			}
		}
		p.result, err = total.Result()
		if err != nil {
			return nil, stats, err
		}
	}
	if len(c.Events) != 0 || len(c.Runs) != 0 {
		return nil, stats, ErrCoverage
	}
	return x, stats, nil
}
