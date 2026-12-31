package workplace

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Exploration binds a runtime schema to a catalog. Select only sees rules
// derived from discovery rows. Limit caps tracked hypotheses, including
// refuted ones. The host may explicitly start a new study with a new schema.
type Exploration struct {
	Schema semantic.ContextSchema
	Policy belief.Policy
	Limit  int
	Select func(belief.Implication) bool
	// Manifest supplies the authoritative key -> payload hash inventory per
	// source for this scope. Missing or mismatched inventories remain partial.
	// Called on catalog updates. The host must supply an immutable view.
	Manifest func() map[string]map[string]string
}

// Explore follows the native catalog subscription. Pass the last accepted
// belief IDs to resume. Commit IDs with the consumer's generation only after
// accepting the whole batch. Offline changes are reconciled against the head.
func (i Index) Explore(ctx context.Context, w *Workplace, p Plan, x Exploration, prior []string, accept func(context.Context, Update, []belief.Finding) error) error {
	if accept == nil || w == nil || p.CatalogName == "" || x.Limit < 1 || len(prior) > x.Limit || x.Policy.MinDiscovery < 1 || x.Policy.MinValidation < 1 || len(x.Schema[p.Domain]) == 0 {
		return ErrInvalid
	}
	allowed := map[string]bool{p.Domain: true}
	for _, name := range p.References {
		allowed[name] = true
	}
	for name := range x.Schema {
		if !allowed[name] {
			return ErrInvalid
		}
	}
	m, err := x.Schema.Miner()
	if err != nil {
		return err
	}
	ids := append([]string(nil), prior...)
	return i.Follow(ctx, w, p, func(ctx context.Context, u Update) error {
		snapshot := u.Snapshot
		if x.Manifest != nil {
			// Keep the base catalog conservative. The belief snapshot records
			// coverage separately without mutating the shared discovery view.
			snapshot, err = coveredSnapshot(ctx, w.Archive(), snapshot, x.Manifest())
			if err != nil {
				return err
			}
		}
		results, err := m.Track(ctx, w.Archive(), snapshot, p.Domain, x.Policy, x.Limit, ids, x.Select)
		if err != nil {
			return err
		}
		next := make([]string, len(results))
		for j, r := range results {
			next[j] = r.Belief.ID()
		}
		if err := accept(ctx, u, results); err != nil {
			return err
		}
		ids = next
		return nil
	})
}

func coveredSnapshot(ctx context.Context, a evidence.Archive, s *evidence.Snapshot, inventory map[string]map[string]string) (*evidence.Snapshot, error) {
	var rows []evidence.Source
	changed := false
	for _, c := range s.Cuts() {
		expected, known := inventory[c.Name]
		complete := known && expected != nil && len(c.Refs) == len(expected)
		if complete {
			for _, ref := range c.Refs {
				if expected[ref.Key] != ref.PayloadHash {
					complete = false
					break
				}
			}
		}
		changed = changed || c.Complete != complete
		c.Complete = complete
		rows = append(rows, evidence.Source{Cut: c})
	}
	if !changed {
		return s, nil
	}
	return s.Advance(ctx, a, rows...)
}
