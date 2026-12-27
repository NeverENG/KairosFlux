package profile

import "slices"

// Each path contains positions consumed after the given entry state.
// Its length is the advance, so the exit is entry + len(path).
type path []int
type transition struct{ certain, possible path }

// Summary is sealed to a single immutable plan and an exact interval of ranks.
// It cannot be combined across loads, even if the definitions have equal names.
type Summary struct {
	plan        *Plan
	from, until int
	exits       []transition
}

// Summarize uses [from,until) in sorted manifest order. Empty ranges are identities.
func (p *Plan) Summarize(from, until int) (Summary, error) {
	if p == nil || len(p.steps) == 0 || from < 0 || from > until || until > len(p.rows) {
		return Summary{}, ErrCoverage
	}
	s := Summary{plan: p, from: from, until: until, exits: make([]transition, len(p.steps)+1)}
	for entry := range p.steps {
		s.exits[entry] = p.advance(entry, from, until)
	}
	return s, nil
}

// Replay evaluates the single initial state in one pass. Use Summarize when
// an interval has to work for an arbitrary state handed off by its predecessor.
func (p *Plan) Replay() (Result, error) {
	if p == nil || len(p.steps) == 0 {
		return Result{}, ErrCoverage
	}
	return p.explain(p.advance(0, 0, len(p.rows))), nil
}

func (p *Plan) advance(entry, from, until int) transition {
	var t transition
	for i := from; i < until; i++ {
		e := p.rows[i].event
		sure := entry + len(t.certain)
		if sure == len(p.steps) {
			break
		}
		if e.Kind == p.steps[sure] {
			t.certain = append(t.certain, i)
		}
		possible := entry + len(t.possible)
		if possible < len(p.steps) && (e.Unknown || e.Kind == p.steps[possible]) {
			t.possible = append(t.possible, i)
		}
	}
	return t
}

// Then composes left followed by right. Associative, not commutative.
// The absorbing state has an empty path, including across empty segments.
func (left Summary) Then(right Summary) (Summary, error) {
	if left.plan == nil || left.plan != right.plan || left.until != right.from {
		return Summary{}, ErrCoverage
	}
	out := Summary{plan: left.plan, from: left.from, until: right.until, exits: make([]transition, len(left.exits))}
	for entry, l := range left.exits {
		out.exits[entry] = transition{
			certain:  slices.Concat(l.certain, right.exits[entry+len(l.certain)].certain),
			possible: slices.Concat(l.possible, right.exits[entry+len(l.possible)].possible),
		}
	}
	return out, nil
}

type Truth string

const (
	Unknown Truth = "unknown"
	True    Truth = "true"
	False   Truth = "false"
)

// Match identifies an observed step or a hypothetical use of an unknown slot.
type Match struct {
	Ref     Ref
	Step    string
	Assumed bool
}

// Result describes one field. Certain and Possible are prefix witnesses over
// available slots only. An input gap can admit additional, unseen slots.
type Result struct {
	Group             Group
	From, Until       int64
	Revision          string
	Value             Truth
	Complete          bool
	Certain, Possible []Match
}

// Result requires coverage of the entire declared manifest, even when
// upstream coverage of the business window is explicitly incomplete.
func (s Summary) Result() (Result, error) {
	p := s.plan
	if p == nil || s.from != 0 || s.until != len(p.rows) {
		return Result{}, ErrCoverage
	}
	return p.explain(s.exits[0]), nil
}

func (p *Plan) explain(t transition) Result {
	result := Result{
		Group: p.input.Group, From: p.input.From, Until: p.input.Until,
		Revision: p.revision, Value: truth(len(p.steps), len(t.certain), len(t.possible), p.input.Complete), Complete: p.input.Complete,
	}
	witness := func(indices path) []Match {
		out := make([]Match, len(indices))
		for i, pos := range indices {
			row := p.rows[pos]
			out[i] = Match{Ref: row.ref, Step: p.steps[i], Assumed: row.event.Unknown}
		}
		return out
	}
	result.Certain = witness(t.certain)
	result.Possible = witness(t.possible)
	return result
}

func truth(steps, certain, possible int, complete bool) Truth {
	if certain == steps {
		return True
	}
	if complete && possible < steps {
		return False
	}
	return Unknown
}
