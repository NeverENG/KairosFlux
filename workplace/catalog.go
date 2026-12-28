package workplace

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

var (
	ErrCatalogRetired  = errors.New("workplace: catalog generation retired")
	ErrCatalogConflict = errors.New("workplace: catalog already advanced")
	ErrCatalogContract = errors.New("workplace: incompatible catalog plan")
)

const headPrefix = "kf:catalog:v1:"
const managedPrefix = "kf:managed:v1:"

// A single conditional pointer commits all immutable roots.
type catalogHead struct {
	Contract, Snapshot, Survey, Graph, View string
	Managed                                 bool `json:",omitempty"`
}

type journal struct {
	store         Store
	managed       *objectStore
	port          *maintenance.Port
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
	port := maintenance.Open(w.archive.db, w.archive.prefix)
	return &journal{
		managed:  &objectStore{namespace: &namespace{db: w.archive, prefix: managedPrefix}, port: port},
		store:    w.Archive(),
		port:     port,
		key:      headPrefix + temporal.HashPayload([]byte(p.CatalogName)),
		contract: temporal.HashPayload(raw),
	}, nil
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

const viewPrefix = "kf:catalog-view:v1:"

// ReadCatalog returns the discovery view and its generation. It checks the
// plan but needs no rule implementations, evidence blocks or survey state.
func (i Index) ReadCatalog(ctx context.Context, w *Workplace, p Plan) (semantic.Catalog, uint64, error) {
	j, err := i.journal(w, p)
	if err != nil {
		return semantic.Catalog{}, 0, err
	}
	defer j.protect()()
	h, err := j.head(ctx)
	if err != nil {
		return semantic.Catalog{}, 0, err
	}
	raw, err := immutable.ReadView(j.objects(h.Managed), viewPrefix+h.View, 1, h.View)
	if err != nil {
		return semantic.Catalog{}, 0, err
	}
	var c semantic.Catalog
	if json.Unmarshal(raw, &c) != nil || c.Snapshot != "" || c.Domain != p.Domain || c.MinDistinct != p.MinDistinct {
		return semantic.Catalog{}, 0, ErrCorrupt
	}
	c.Snapshot = h.Snapshot
	return c, j.generation, nil
}

// Keep the evidence binding on the head so structurally identical
// generations share one view even when their evidence IDs differ.
func encodeView(c semantic.Catalog) ([]byte, string, error) {
	c.Snapshot = ""
	raw, err := json.Marshal(c)
	if err != nil {
		return nil, "", err
	}
	return raw, temporal.HashPayload(raw), nil
}

func (j *journal) head(ctx context.Context) (catalogHead, error) {
	if err := ctx.Err(); err != nil {
		return catalogHead{}, err
	}
	v, ok, err := j.store.CurrentVersion(j.key)
	if err != nil {
		return catalogHead{}, err
	}
	if !ok {
		return catalogHead{}, ErrNotFound
	}
	return j.decodeHead(v)
}

func (j *journal) decodeHead(v evidence.Version) (catalogHead, error) {
	var h catalogHead
	if v.LogicalKey != j.key || v.Seq == 0 || v.PersistedHash != v.PayloadHash() || json.Unmarshal(v.Payload, &h) != nil {
		return catalogHead{}, ErrCorrupt
	}
	if len(h.View) != 64 || len(h.Snapshot) != 64 {
		return catalogHead{}, ErrCorrupt
	}
	if h.Managed && j.port == nil {
		return catalogHead{}, ErrMaintenance
	}
	if h.Contract != j.contract {
		return catalogHead{}, ErrCatalogContract
	}
	j.generation = v.Seq
	return h, nil
}

func (j *journal) restore(ctx context.Context, m semantic.Model, rules []dependency.Rule) (*semantic.Survey, Update, error) {
	defer j.protect()()
	h, err := j.head(ctx)
	if err != nil {
		return nil, Update{}, err
	}
	return j.resume(ctx, m, rules, h)
}

// OpenCatalogGeneration reopens retained history, never an unpublished WAL tail.
func (i Index) OpenCatalogGeneration(ctx context.Context, w *Workplace, p Plan, generation uint64) (Update, error) {
	if generation == 0 {
		return Update{}, ErrInvalid
	}
	j, err := i.journal(w, p)
	if err != nil {
		return Update{}, err
	}
	defer j.protect()()
	h, err := j.head(ctx)
	if err != nil {
		return Update{}, err
	}
	if generation > j.generation {
		return Update{}, ErrNotFound
	}
	if generation < j.generation {
		v, ok, err := j.store.GetVersion(j.key, generation)
		if err != nil {
			return Update{}, err
		}
		if !ok || v.Seq != generation {
			return Update{}, ErrCorrupt
		}
		h, err = j.decodeHead(v)
		if err != nil {
			return Update{}, err
		}
		if h.Managed {
			_, found, err := j.objects(true).GetVersion(semantic.SurveyBlockKey(h.Survey), 1)
			if err != nil {
				return Update{}, err
			}
			if !found {
				return Update{}, ErrCatalogRetired
			}
		}
	}
	_, u, err := j.resume(ctx, i.model, p.Rules, h)
	return u, err
}

func (j *journal) resume(ctx context.Context, m semantic.Model, rules []dependency.Rule, h catalogHead) (*semantic.Survey, Update, error) {
	snap, err := evidence.Open(ctx, j.store, h.Snapshot)
	if err != nil {
		return nil, Update{}, err
	}
	survey, catalog, err := m.RestoreSurvey(ctx, j.objects(h.Managed), h.Survey, snap)
	if err != nil {
		return nil, Update{}, err
	}
	_, viewID, err := encodeView(catalog)
	if err != nil || viewID != h.View {
		return nil, Update{}, ErrCorrupt
	}
	projection, err := catalog.Projection()
	if err != nil {
		return nil, Update{}, err
	}
	graph, err := dependency.Restore(ctx, j.store, h.Graph, dependency.Input{Snapshot: snap, Projections: []dependency.Projection{projection}}, rules...)
	if err != nil {
		return nil, Update{}, err
	}
	return survey, Update{Generation: j.generation, Snapshot: snap, Catalog: catalog, Graph: graph, Dependencies: dependency.Report{Before: snap.ID(), After: snap.ID(), Reused: len(rules)}}, nil
}

func (j *journal) publish(ctx context.Context, s *semantic.Survey, u *Update) error {
	if j.port != nil {
		j.port.Gate.RLock()
		defer j.port.Gate.RUnlock()
		if err := j.managed.start(); err != nil {
			return err
		}
	}
	objects := j.objects(j.port != nil)
	survey, err := s.Save(ctx, objects)
	if err != nil {
		return err
	}
	graph, err := u.Graph.Save(ctx, j.store)
	if err != nil {
		return err
	}
	view, id, err := encodeView(u.Catalog)
	if err != nil {
		return err
	}
	if err := immutable.Put(objects, viewPrefix+id, id, view, "catalog-view"); err != nil {
		return err
	}
	data, err := json.Marshal(catalogHead{j.contract, u.Snapshot.ID(), survey, graph, id, j.port != nil})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if j.port != nil {
		if err := j.managed.seal(j.key); err != nil {
			return err
		}
	}
	seq, ok, err := j.store.PutVersionedIf(j.key, j.generation, data, time.Now().UnixNano(), "catalog", 1)
	if j.port != nil && (ok || err != nil) {
		j.port.Record(j.key, seq, len(data), err)
	}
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

// Readers exclude retirement only. Inventory and edge propagation can run
// concurrently, and application callbacks never hold a lease.
func (j *journal) protect() func() {
	if j.port == nil {
		return func() {}
	}
	j.port.Readers.RLock()
	return j.port.Readers.RUnlock
}

func (j *journal) objects(managed bool) Store {
	if !managed {
		return j.store
	}
	return j.managed
}

// ReadTermCount reads a single column statistic at the published generation.
// It does not open a snapshot or rebuild a posting index.
func (i Index) ReadTermCount(ctx context.Context, w *Workplace, p Plan, e semantic.Endpoint, token string) (count int, generation uint64, err error) {
	j, err := i.journal(w, p)
	if err != nil {
		return 0, 0, err
	}
	defer j.protect()()
	h, err := j.head(ctx)
	if err != nil {
		return 0, 0, err
	}
	n, found, err := i.model.TermCount(ctx, j.objects(h.Managed), h.Survey, h.Snapshot, e, token)
	if err != nil {
		return 0, 0, err
	}
	if !found {
		return 0, j.generation, ErrNotFound
	}
	return n, j.generation, nil
}

// ReadTermCounts returns an ordered batch from one published generation.
func (i Index) ReadTermCounts(ctx context.Context, w *Workplace, p Plan, e semantic.Endpoint, tokens []string) (counts []int, generation uint64, err error) {
	j, err := i.journal(w, p)
	if err != nil {
		return nil, 0, err
	}
	defer j.protect()()
	h, err := j.head(ctx)
	if err != nil {
		return nil, 0, err
	}
	n, found, err := i.model.TermCounts(ctx, j.objects(h.Managed), h.Survey, h.Snapshot, e, tokens)
	if err != nil {
		return nil, 0, err
	}
	if !found {
		return nil, j.generation, ErrNotFound
	}
	return n, j.generation, nil
}
