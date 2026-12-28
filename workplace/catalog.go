package workplace

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

var (
	ErrCatalogConflict = errors.New("workplace: catalog already advanced")
	ErrCatalogContract = errors.New("workplace: incompatible catalog plan")
)

// A single versioned pointer commits all three immutable roots. Only
// successful conditional publication transfers ownership to the next writer.
type catalogHead struct{ Contract, Snapshot, Survey, Graph string }

type journal struct {
	store         Store
	key, contract string
	generation    uint64
}

func (i Index) journal(w *Workplace, p Plan) (*journal, error) {
	if w == nil || !valid(p.CatalogName) || !valid(p.Domain) || p.Limit < 1 || p.MinDistinct < 2 || i.model.Decode == nil {
		return nil, ErrInvalid
	}
	refs := slices.Clone(p.References)
	slices.Sort(refs)
	raw, err := json.Marshal(struct {
		Scope              evidence.Scope
		Domain, Projection string
		References         []string
		Limit, MinDistinct int
	}{w.Scope(p.Scope), p.Domain, temporal.HashPayload([]byte(i.Projection().Revision)), append([]string{}, refs...), p.Limit, p.MinDistinct})
	if err != nil {
		return nil, err
	}
	return &journal{store: w.Archive(), key: "kf:catalog:v1:" + temporal.HashPayload([]byte(p.CatalogName)), contract: temporal.HashPayload(raw)}, nil
}

// OpenCatalog reads the most recent published cut, even if live inputs
// have advanced. It never subscribes, decodes business data or invokes rules.
func (i Index) OpenCatalog(ctx context.Context, w *Workplace, p Plan) (Update, error) {
	j, err := i.journal(w, p)
	if err != nil {
		return Update{}, err
	}
	_, u, err := j.restore(ctx, i.model, p.Rules)
	return u, err
}

func (j *journal) restore(ctx context.Context, m semantic.Model, rules []dependency.Rule) (*semantic.Survey, Update, error) {
	if err := ctx.Err(); err != nil {
		return nil, Update{}, err
	}
	v, ok, err := j.store.CurrentVersion(j.key)
	if err != nil {
		return nil, Update{}, err
	}
	if !ok {
		return nil, Update{}, ErrNotFound
	}
	var h catalogHead
	if v.LogicalKey != j.key || v.Seq == 0 || v.PersistedHash != v.PayloadHash() || json.Unmarshal(v.Payload, &h) != nil {
		return nil, Update{}, ErrCorrupt
	}
	if h.Contract != j.contract {
		return nil, Update{}, ErrCatalogContract
	}
	snap, err := evidence.Open(ctx, j.store, h.Snapshot)
	if err != nil {
		return nil, Update{}, err
	}
	survey, catalog, err := m.RestoreSurvey(ctx, j.store, h.Survey, snap)
	if err != nil {
		return nil, Update{}, err
	}
	projection, err := catalog.Projection()
	if err != nil {
		return nil, Update{}, err
	}
	graph, err := dependency.Restore(ctx, j.store, h.Graph, dependency.Input{Snapshot: snap, Projections: []dependency.Projection{projection}}, rules...)
	if err != nil {
		return nil, Update{}, err
	}
	j.generation = v.Seq
	return survey, Update{Generation: v.Seq, Snapshot: snap, Catalog: catalog, Graph: graph, Dependencies: dependency.Report{Before: snap.ID(), After: snap.ID(), Reused: len(rules)}}, nil
}

func (j *journal) publish(ctx context.Context, s *semantic.Survey, u *Update) error {
	survey, err := s.Save(ctx, j.store)
	if err != nil {
		return err
	}
	graph, err := u.Graph.Save(ctx, j.store)
	if err != nil {
		return err
	}
	data, err := json.Marshal(catalogHead{j.contract, u.Snapshot.ID(), survey, graph})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	seq, ok, err := j.store.PutVersionedIf(j.key, j.generation, data, time.Now().UnixNano(), "catalog", 1)
	if err != nil {
		return err
	}
	if !ok {
		return ErrCatalogConflict
	}
	if seq != j.generation+1 {
		return ErrCorrupt
	}
	j.generation, u.Generation = seq, seq
	return nil
}
