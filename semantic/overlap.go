package semantic

import "context"

// Keep even sub-threshold overlaps. One further unique value may promote
// a relation, or a duplicated target may demote it without a source edit.
type overlap struct{ Hits, Distinct, Collisions int }

type postings map[string]map[Endpoint]int

type tokenIndex struct {
	queries, targets postings
	scores           map[Relation]overlap
}

func newTokenIndex() tokenIndex {
	return tokenIndex{make(postings), make(postings), make(map[Relation]overlap)}
}

func (s *overlap) contribute(freq, targets, sign int) {
	switch {
	case freq == 0 || targets == 0:
	case targets == 1:
		s.Hits += sign * freq
		s.Distinct += sign
	default:
		s.Collisions += sign * freq
	}
}

// Each change replaces one endpoint's frequency. Updating both sides in
// either order telescopes through the same intermediate contribution.
func (x tokenIndex) replace(domain string, e Endpoint, token string, n int) {
	query := e.Family.Source == domain
	own, other := x.queries, x.targets
	if !query {
		own, other = other, own
	}
	old := own[token][e]
	if n == old {
		return
	}
	for peer, freq := range other[token] {
		rel := Relation{e, peer}
		if !query {
			rel = Relation{peer, e}
		}
		score := x.scores[rel]
		if query {
			score.contribute(old, freq, -1)
			score.contribute(n, freq, 1)
		} else {
			score.contribute(freq, old, -1)
			score.contribute(freq, n, 1)
		}
		if score == (overlap{}) {
			delete(x.scores, rel)
		} else {
			x.scores[rel] = score
		}
	}
	own.record(e, token, n)
}

func (x postings) record(e Endpoint, token string, n int) {
	row := x[token]
	if n == 0 {
		delete(row, e)
		if len(row) == 0 {
			delete(x, token)
		}
		return
	}
	if row == nil {
		row = map[Endpoint]int{}
		x[token] = row
	}
	row[e] = n
}

// The reverse map is derived from the saved histograms. Restoring it
// requires no pair matching, payload decoding or validation-set access.
func (x tokenIndex) populate(ctx context.Context, groups map[Family]*familyStats, domain string, restore bool) error {
	for family, g := range groups {
		for path, c := range g.columns {
			for token, n := range c.counts {
				if err := ctx.Err(); err != nil {
					return err
				}
				e := Endpoint{family, path}
				if restore {
					if family.Source == domain {
						x.queries.record(e, token, n)
					} else {
						x.targets.record(e, token, n)
					}
				} else {
					x.replace(domain, e, token, n)
				}
			}
		}
	}
	return nil
}
