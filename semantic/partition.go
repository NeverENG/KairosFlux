package semantic

import (
	"strconv"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Partitions shares a single immutable projection across independently
// addressable sources. resolve must be deterministic for a given revision.
// Returning "" excludes metadata and unknown sources from the vocabulary.
type Partitions struct {
	model    Model
	width    int
	revision string
	resolve  func(prefix string) string
}

func (m Model) Partitions(revision string, width int, resolve func(string) string) (Partitions, error) {
	if m.Decode == nil || !valid(m.Revision) || !valid(revision) || width < 1 || resolve == nil {
		return Partitions{}, belief.ErrInvalid
	}
	return Partitions{m, width, term("kf:partition-index:1", revision, strconv.Itoa(width), m.Revision), resolve}, nil
}

func (p Partitions) Projection() storage.Projection {
	return Index{model: p.model, revision: p.revision, layout: &p}.Projection()
}

// Index binds the physical partition and the source name together.
// Its evidence reader must resolve local keys in this same partition.
func (p Partitions) Index(prefix string) (Index, error) {
	if p.resolve == nil || len(prefix) != p.width {
		return Index{}, belief.ErrInvalid
	}
	source := p.resolve(prefix)
	if !valid(source) {
		return Index{}, belief.ErrInvalid
	}
	return Index{model: p.model, revision: p.revision, layout: &p, partition: prefix, source: source}, nil
}

func (i Index) terms(f Filter) ([]string, error) {
	terms, err := f.terms()
	if err != nil {
		return nil, err
	}
	if i.partition != "" {
		terms = append([]string{i.partition}, terms...)
	}
	return terms, nil
}

// SubscribeAll discovers previously unknown families in a single partition.
// Unlike an authority this selection never asserts complete coverage.
func (i Index) SubscribeAll(db LiveReader, limit int) (Subscription, error) {
	if i.partition == "" {
		return Subscription{}, belief.ErrInvalid
	}
	return i.subscribe(db, []string{i.partition, term("row")}, limit, false)
}
