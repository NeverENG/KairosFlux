package semantic

import (
	"context"
	"encoding/hex"
	"encoding/json"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const prefix = "kf:semantic:v1:"

// The evaluated prefix is ordered identically to the discovery catalog.
// The remaining suffix is material: unevaluated alternatives block resolution.
type checkpoint struct {
	Revision, Snapshot string
	Discovery          Catalog
	Evaluated          []string
}

// Save persists the competition, including failed and untested hypotheses.
// Individual verification ledgers were already sealed by Verify or Advance.
func (s Study) Save(ctx context.Context) (string, error) {
	if s.archive == nil || s.snapshot == nil {
		return "", belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, data, err := s.checkpoint()
	if err != nil {
		return "", err
	}
	if err := immutable.Put(s.archive, prefix+id, id, data, "semantic"); err != nil {
		return "", err
	}
	return id, nil
}

// Open restores the frozen candidate universe. Rebuilding the secondary
// indexes uses the current pinned snapshot, never today's live source data.
func (m Model) Open(ctx context.Context, a evidence.Archive, id string) (Study, error) {
	if a == nil || len(id) != 64 || m.Decode == nil || !valid(m.Revision) {
		return Study{}, belief.ErrInvalid
	}
	if _, err := hex.DecodeString(id); err != nil {
		return Study{}, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return Study{}, err
	}
	data, err := immutable.ReadView(a, prefix+id, 1, id)
	if err != nil {
		return Study{}, err
	}
	var c checkpoint
	if json.Unmarshal(data, &c) != nil || c.Revision != m.Revision || len(c.Evaluated) > len(c.Discovery.Candidates) {
		return Study{}, belief.ErrInvalid
	}
	s, err := evidence.Open(ctx, a, c.Snapshot)
	if err != nil {
		return Study{}, err
	}
	out := Study{archive: a, revision: c.Revision, discovery: c.Discovery, snapshot: s}
	for i, revision := range c.Evaluated {
		candidate := c.Discovery.Candidates[i]
		h, err := m.Hypothesis(candidate.Relation)
		if err != nil {
			return Study{}, err
		}
		b, err := belief.OpenOn(ctx, a, revision, s, m.Program())
		if err != nil {
			return Study{}, err
		}
		if b.Hypothesis().ID() != h.ID() {
			return Study{}, belief.ErrInvalid
		}
		out.findings = append(out.findings, Finding{candidate, b, b.NovelMatches()})
	}
	return out, nil
}

func (s Study) checkpoint() (string, []byte, error) {
	c := checkpoint{Revision: s.revision, Snapshot: s.snapshot.ID(), Discovery: s.discovery}
	for _, f := range s.findings {
		c.Evaluated = append(c.Evaluated, f.Belief.ID())
	}
	data, err := json.Marshal(c)
	if err != nil {
		return "", nil, err
	}
	id := temporal.HashPayload(data)
	return id, data, nil
}
