package semantic

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

var ErrNoCompetition = errors.New("semantic: no competing predictions with observed disagreement")

// Exploration bounds one search across two sources aligned by case key.
// Supply Schema for custom observations. Otherwise infer raw text and JSON
// booleans and path-array features with Vocabulary.
type Exploration struct {
	Domain, Target string
	// JSONText infers each nested string field independently in the domain.
	// Keys and non-string values are not free text. An explicit Schema wins.
	JSONText bool
	// ReuseExact accepts a previously published fork only if its full
	// commit ID matches the freshly verified plan. Other names remain protected.
	ReuseExact bool
	// Since restricts ranking to newly observed or reversed disagreements.
	// Discovery and verification still use the entire current cut.
	Since *evidence.Snapshot
	// Focus limits Since to new discovery counterexamples from the same
	// transition and excludes the already tested pair, including aliases.
	Focus             *CounterexampleFocus
	Schema            ContextSchema
	Vocabulary        TextVocabulary
	Policy            belief.Policy
	MaxPairs, Samples int
}

// CounterexampleFocus pins an exploration to the archived judgments, never
// to caller-editable replay reports. Its zero value is invalid.
type CounterexampleFocus struct {
	from, to, domain string
	keys             map[string][2]bool
	tested           [2]prediction
	rules            [2]belief.Implication
	failures         [2]int
	judgments        [2]*belief.Belief
}

type prediction struct {
	condition, result            Feature
	source, target, when, expect string
}

func identifyPrediction(schema ContextSchema, r belief.Implication) prediction {
	return prediction{schema[r.If.Source][r.If.Field], schema[r.Then.Source][r.Then.Field], r.If.Source, r.Then.Source, r.If.Value, r.Then.Value}
}

func (r ExperimentReplay) CounterexampleFocus(ctx context.Context) (*CounterexampleFocus, error) {
	return r.review.CounterexampleFocus(ctx)
}

// CounterexampleFocus also works on a reopened replay checkpoint. A change
// resolving one contradiction while the other persists is not a new failure.
func (r ExperimentReview) CounterexampleFocus(ctx context.Context) (*CounterexampleFocus, error) {
	prior, err := (ExperimentReplay{review: r}).atRound(ctx, 1)
	if err != nil {
		return nil, err
	}
	changes, err := belief.DiscoveryCounterexamples(ctx, prior.target.judgment, prior.source.judgment, r.target.judgment, r.source.judgment)
	if err != nil {
		return nil, err
	}
	return r.focusFor(prior.target.judgment.SnapshotID(), changes), nil
}

// Called only with a freshly computed delta from the pinned judgments.
func (r ExperimentReview) focusFor(from string, changes []belief.CounterexampleUpdate) *CounterexampleFocus {
	f := &CounterexampleFocus{from: from, to: r.target.judgment.SnapshotID(), domain: r.target.experiment.Rule.If.Source, keys: map[string][2]bool{}}
	f.judgments = [2]*belief.Belief{r.target.judgment, r.source.judgment}
	for i, x := range []Experiment{r.target.experiment, r.source.experiment} {
		f.rules[i] = x.Rule
		f.tested[i] = identifyPrediction(x.Schema, x.Rule)
	}
	for _, c := range changes {
		entered := [2]bool{c.After.Left == belief.Contradicts && c.Before.Left != belief.Contradicts, c.After.Right == belief.Contradicts && c.Before.Right != belief.Contradicts}
		if entered[0] || entered[1] {
			f.keys[c.Key] = entered
			for i, failed := range entered {
				if failed {
					f.failures[i]++
				}
			}
		}
	}
	return f
}

// DisagreementOrigins partitions the selected pair's new discovery
// disagreements by the previous evidence, using the same frozen schema.
// An absent or unknown observation never counts as a reversal.
type DisagreementOrigins struct {
	PreviouslyUnaligned int // at least one required row was absent from a complete source
	UncertainAlignment  int // missing rows were only on incomplete sources
	Unknown             int // aligned, but the trigger or a required outcome was unknown
	Activated           int // trigger was explicitly false
	Split               int // trigger held and both outcomes explicitly agreed
	Reversed            int // trigger held and the opposite prediction was supported
}

// DisagreementExamples holds the first ranked discovery key for each
// nonempty origin. Keys refer to the same frozen pair as Competition.Review.
type DisagreementExamples struct {
	PreviouslyUnaligned, UncertainAlignment, Unknown string
	Activated, Split, Reversed                       string
}

// Keys returns examples for Review.ExplainCases, starting with changes to
// previously observed predictions. Empty categories contribute no key.
func (e DisagreementExamples) Keys() []string {
	var keys []string
	for _, k := range [...]string{e.Reversed, e.Split, e.Activated, e.PreviouslyUnaligned, e.Unknown, e.UncertainAlignment} {
		if k != "" {
			keys = append(keys, k)
		}
	}
	return keys
}

// FocusAttempt describes a discovery-only reference search. When Evaluated
// is false, the first winner already met this reference's upper bound.
// Zero matches on an evaluated reference means no eligible challenger.
type FocusAttempt struct {
	ReferenceRevision       string
	NewFailures, NewMatches int
	PriorSupport            belief.Counts
	Ceiling, Score          float64
	Evaluated, Selected     bool
	// Challenger describes a proposed rule, even on the unpublished side.
	// MinContrast is the weaker discovery difference used for ranking.
	Challenger  StudyPrediction `json:",omitzero"`
	MinContrast float64         `json:",omitzero"`
}

type Competition struct {
	// InitialID is set by FollowExploration before Started. It resumes
	// the verified pair before a first replay checkpoint exists.
	InitialID string
	// FocusAttempts reports the two references in search order only when
	// they compete for one slot. ExploreNext pins a copy in StudyDecision.
	FocusAttempts    [2]FocusAttempt
	Choices          [2]belief.Association
	Disagreements    int
	NewDisagreements int
	// Origins sums to NewDisagreements and is zero on initial exploration.
	Origins        DisagreementOrigins
	OriginExamples DisagreementExamples
	origins        *originReview
	// CoverageFallback means no primary comparison qualified. A better
	// observed association replaced a sparse leader for this trigger.
	CoverageFallback bool
	// PriorSupport is set for focused searches. It describes how the new
	// prediction treats discovery cases supporting the reference on this cut.
	PriorSupport belief.Counts
	// RankedCases counts aligned discovery rows compared across candidates.
	// It excludes contrast mining and verification of the two final predictions.
	RankedCases   int
	PriorSnapshot string
	ExampleKey    string
	Heads         [2]*branch.Branch
	Review        ExperimentReview
}

// Diagnostic candidates score zero for continuation. This uses only
// discovery evidence, even if the selected pair is later verified.
func (c *Competition) advanceScore(minDiscovery int) float64 {
	if c.NewDisagreements == 0 {
		return 0
	}
	return continuationScore(c.NewDisagreements, c.PriorSupport, minDiscovery, c.minContrast())
}

func (c *Competition) minContrast() float64 {
	return min(c.Choices[0].Difference(), c.Choices[1].Difference())
}

func continuationScore(matches int, prior belief.Counts, minDiscovery int, contrast float64) float64 {
	if matches-prior.Contradicts <= prior.Unknown {
		return 0
	}
	gain := float64(matches - prior.Contradicts - prior.Unknown)
	return contrast * gain / (gain + float64(minDiscovery))
}

// A reference's contrast cannot exceed its observed hit rate when
// triggered. Every new failure can contribute at most one net match.
// focusSides already required a positive discovery support count.
func (q Exploration) focusAttempt(side int) FocusAttempt {
	b := q.Focus.judgments[side]
	counts := b.Verification().Discovery
	rate := float64(counts.Supports) / float64(counts.Supports+counts.Contradicts)
	failures := q.Focus.failures[side]
	n := float64(failures)
	return FocusAttempt{ReferenceRevision: b.ID(), NewFailures: failures, Ceiling: rate * n / (n + float64(q.Policy.MinDiscovery))}
}

func (a *FocusAttempt) record(c *Competition, schema ContextSchema, policy belief.Policy) {
	a.Evaluated = true
	a.NewMatches = c.NewDisagreements
	a.PriorSupport = c.PriorSupport
	if c.NewDisagreements == 0 {
		return
	}
	proposal := c.Choices[1].With
	definition := identifyPrediction(schema, proposal.Rule)
	a.Challenger = StudyPrediction{Hypothesis: proposal.Hypothesis.ID(), Rule: proposal.Rule, Condition: definition.condition, Outcome: definition.result, Policy: policy}
	a.MinContrast = c.minContrast()
	a.Score = c.advanceScore(policy.MinDiscovery)
}

// Rank eligible archived predictions before spending any vocabulary slots.
func (q Exploration) focusSides() []int {
	f := q.Focus
	if f == nil || q.Schema != nil {
		return nil
	}
	var sides []int
	order := [2]int{0, 1}
	if f.failures[1] > f.failures[0] {
		order = [2]int{1, 0}
	}
	for _, i := range order {
		old := f.tested[i]
		if f.failures[i] == 0 || old.target != q.Target || old.when != "true" || old.expect != "true" {
			continue
		}
		// A positive Boolean contrast needs MinDiscovery joint hits and
		// at least as many observed controls. Outside is an upper bound
		// on controls because the outcome can still be missing there.
		// Never spend the last anchor slot on an impossible comparison.
		counts := f.judgments[i].Verification().Discovery
		if counts.Supports < q.Policy.MinDiscovery || counts.Outside < q.Policy.MinDiscovery {
			continue
		}
		sides = append(sides, i)
	}
	return sides
}

// During a focused search only the archived triggers can lead to eligible
// trials. Relearning them would evict a rare trigger after vocabulary drift.
// Leave at least one slot for a challenger within the original target limit.
func (q Exploration) focusedObservations(ctx context.Context, s *evidence.Snapshot, sides []int) (ContextSchema, error) {
	f, v := q.Focus, q.Vocabulary
	if v.Limit < 2 {
		return nil, ErrNoCompetition
	}
	schema := ContextSchema{q.Domain: {}, q.Target: {}}
	// Two independent experiments may use the same alias for different
	// predicates. Preserve the definitions without overwriting either.
	pin := func(fields map[string]Feature, name string, feature Feature) {
		for _, prior := range fields {
			if prior == feature {
				return
			}
		}
		for {
			if _, used := fields[name]; !used {
				break
			}
			name += "#"
		}
		fields[name] = feature
	}
	var selected [2]bool
	for _, i := range sides {
		old := f.tested[i]
		if len(schema[q.Target]) >= v.Limit-1 {
			break
		}
		selected[i] = true
		pin(schema[q.Domain], f.rules[i].If.Field, old.condition)
		pin(schema[q.Target], f.rules[i].Then.Field, old.result)
	}
	if len(schema[q.Target]) == 0 {
		return nil, ErrNoCompetition
	}
	v.Limit -= len(schema[q.Target])
	// A previously tested result for the same trigger cannot challenge
	// itself, even when its branch has no new failures. Exclude it before
	// applying the limit, without adding it to the frozen schema.
	excluded := maps.Clone(schema[q.Target])
	if len(schema[q.Domain]) == 1 {
		for _, condition := range schema[q.Domain] {
			for i, old := range f.tested {
				if old.condition == condition && old.target == q.Target && old.when == "true" && old.expect == "true" {
					pin(excluded, f.rules[i].Then.Field, old.result)
				}
			}
		}
	}
	// Global frequency alone can fill every remaining slot with fields
	// absent from every new counterexample. Prefer the largest net gain on
	// one active side. Only discovery keys reach this hook.
	var baseline [2]int
	for i, active := range selected {
		if active {
			baseline[i] = f.judgments[i].Verification().Discovery.Supports
		}
	}
	priority := func(key string) featurePriority {
		var p featurePriority
		failed := f.keys[key]
		for i, active := range selected {
			if !active {
				continue
			}
			if failed[i] {
				p.failures = 1
				p.failed[i] = true
				p.hits[i] = 1
			}
			switch verdict, _ := f.judgments[i].VerdictAt(key); verdict {
			case belief.Unknown:
				// Domain and target are distinct. The implication only reads
				// the target after a true trigger, even if the outcome is missing.
				if f.judgments[i].ReadSourceAt(key, q.Target) {
					p.observed.trigger[i] = 1
				}
			case belief.Outside:
				p.observed.control[i] = 1
			case belief.Contradicts:
				p.observed.trigger[i] = 1
			case belief.Supports:
				p.observed.trigger[i] = 1
				p.supporting = 1
				p.hits[i] = 1
			}
		}
		if p.hits != [2]int{} {
			p.baseline = baseline
		}
		return p
	}
	terms, err := v.inferTargets(ctx, s, q.Domain, q.Target, nil, excluded, true, priority, nil, q.Policy.MinDiscovery)
	if err != nil {
		return nil, err
	}
	if len(terms) == 0 {
		return nil, ErrNoCompetition
	}
	return schema.withTerms(q.Target, terms), nil
}

func (q Exploration) inferObservations(ctx context.Context, s *evidence.Snapshot, rankedKeys []string, sides []int, report *discoveryScan) (ContextSchema, error) {
	if q.Focus != nil {
		return q.focusedObservations(ctx, s, sides)
	}
	window := targetWindow{ranked: rankedKeys, prior: q.Since}
	if report != nil {
		report.Screen = &OutcomeScreen{}
		window.screen = report.Screen
		window.track = report.track
		// Count domain keys, including those with no target payload. Missing
		// observations can only be filled once per discovery case.
		for key := range s.Sources()[q.Domain].KeysAfter("") {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !belief.ValidationKey(key) {
				window.screen.DiscoveryCases++
			}
		}
	}
	right, err := q.Vocabulary.inferTargets(ctx, s, q.Domain, q.Target, nil, nil, true, nil, &window, q.Policy.MinDiscovery)
	if err != nil {
		return nil, err
	}
	if len(window.opposed) > 0 {
		rankedKeys = window.opposed
	}
	left, err := q.Vocabulary.inferText(ctx, s, q.Domain, q.JSONText, nil, nil, rankedKeys, q.Policy.MinDiscovery)
	if err != nil {
		return nil, err
	}
	if report != nil {
		report.Triggers, report.Outcomes = len(left), len(right)
		if p := report.track; p != nil {
			for _, term := range right {
				if term.Feature == p.Feature {
					p.Field = term.Text
					break
				}
			}
		}
		if err := q.planOutcomeChecks(ctx, s, report.Screen, left); err != nil {
			return nil, err
		}
	}
	if len(left) == 0 || len(right) < 2 {
		return nil, ErrNoCompetition
	}
	return ContextSchema{}.withTerms(q.Domain, left).withTerms(q.Target, right), nil
}

// disagreement returns the leader's observed value only when one prediction
// holds and the other fails. Unknown, outside and agreement have no direction.
func (t *Competition) disagreement(left, right map[string]string) string {
	a, b := t.Choices[0].With.Rule, t.Choices[1].With.Rule
	if left[a.If.Field] != a.If.Value {
		return ""
	}
	u, v := right[a.Then.Field], right[b.Then.Field]
	if u == "true" && v == "false" || u == "false" && v == "true" {
		return u
	}
	return ""
}

type alignedCase struct {
	left, right        map[string]string
	missing, uncertain bool
}

// recordOrigin is called only for a new, observed opposition. The old
// direction, if present, has already been checked for equality.
func (t *Competition) recordOrigin(key string, old alignedCase, direction string) {
	t.NewDisagreements++
	record := func(count *int, example *string) {
		if *count == 0 {
			*example = key
		}
		*count++
	}
	a, b := t.Choices[0].With.Rule, t.Choices[1].With.Rule
	x, y := old.right[a.Then.Field], old.right[b.Then.Field]
	switch {
	case old.uncertain:
		record(&t.Origins.UncertainAlignment, &t.OriginExamples.UncertainAlignment)
	case old.missing:
		record(&t.Origins.PreviouslyUnaligned, &t.OriginExamples.PreviouslyUnaligned)
	case direction != "":
		record(&t.Origins.Reversed, &t.OriginExamples.Reversed)
	case old.left[a.If.Field] == "false":
		record(&t.Origins.Activated, &t.OriginExamples.Activated)
	case old.left[a.If.Field] == "true" && x == y && (x == "true" || x == "false"):
		record(&t.Origins.Split, &t.OriginExamples.Split)
	default:
		record(&t.Origins.Unknown, &t.OriginExamples.Unknown)
	}
}

// Both cuts use the same frozen decoder, including newly inferred fields.
func (q Exploration) aligned(s *evidence.Snapshot, m belief.Miner, views map[string]evidence.SourceView, key string) (alignedCase, error) {
	domain, target := views[q.Domain], views[q.Target]
	x, hasX := domain.Lookup(key)
	y, hasY := target.Lookup(key)
	if !hasX || !hasY {
		knownAbsent := !hasX && domain.Complete() || !hasY && target.Complete()
		return alignedCase{missing: true, uncertain: !knownAbsent}, nil
	}
	decode := func(pin evidence.Ref) (map[string]string, error) {
		raw, err := s.Resolve(pin)
		if err != nil {
			return nil, err
		}
		return m.Decode(pin.Source, raw)
	}
	left, err := decode(x)
	if err != nil {
		return alignedCase{}, err
	}
	right, err := decode(y)
	return alignedCase{left: left, right: right}, err
}

// Filter the manifest delta before inferring a vocabulary or decoding rows.
// Only keys still present on both sides can produce a new disagreement.
func (q Exploration) rankingKeys(ctx context.Context, s *evidence.Snapshot) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f := q.Focus; f != nil {
		if q.Since == nil || f.keys == nil || f.domain != q.Domain || f.from != q.Since.ID() || f.to != s.ID() {
			return nil, belief.ErrInvalid
		}
		if len(f.keys) == 0 {
			return nil, ErrNoCompetition
		}
	}
	if q.Since == nil {
		return nil, nil
	}
	delta, err := q.Since.Diff(s)
	if err != nil {
		return nil, err
	}
	views := s.Sources()
	if _, ok := views[q.Domain]; !ok {
		return nil, belief.ErrInvalid
	}
	if _, ok := views[q.Target]; !ok {
		return nil, belief.ErrInvalid
	}
	changed := map[string]bool{}
	for _, c := range delta.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r := c.After
		if q.Focus != nil && q.Focus.keys[r.Key] == ([2]bool{}) {
			continue
		}
		if r.Seq == 0 || (r.Source != q.Domain && r.Source != q.Target) || r.PayloadHash == c.Before.PayloadHash || changed[r.Key] || belief.ValidationKey(r.Key) {
			continue
		}
		if _, ok := views[q.Domain].Lookup(r.Key); !ok {
			continue
		}
		if _, ok := views[q.Target].Lookup(r.Key); ok {
			changed[r.Key] = true
		}
	}
	if len(changed) == 0 {
		return nil, ErrNoCompetition
	}
	return slices.Sorted(maps.Keys(changed)), nil
}

// betterCoverage compares alternatives for the same trigger. Only an
// observed outcome where the condition fires can witness a disagreement.
// Count both supports and contradictions. If neither improves on the
// leader there, preserve the whole-population fallback. Equal coverage
// retains the deterministic contrast order.
func betterCoverage(candidate, current, leader belief.Association) bool {
	observed := func(a belief.Association) int { return a.With.Support + a.WithMisses }
	x, y := observed(candidate), observed(current)
	if x != y && max(x, y) > observed(leader) {
		return x > y
	}
	return candidate.Unobserved < current.Unobserved
}

// challenge compares each trigger's strongest association to its alternatives.
// A sparse leader can have one additional, better observed reference.
// This keeps the candidate list linear in MaxPairs. Missing observations never
// count as disagreements. Ties retain Contrasts' deterministic order.
func (q Exploration) challenge(ctx context.Context, s *evidence.Snapshot, m belief.Miner, schema ContextSchema, keys []string, previous *CounterexampleFocus, report *discoveryScan) (Competition, error) {
	// The selected pair shares its antecedent. When the reference holds,
	// an unobserved candidate cannot be credited as preserving support.
	var observed [2]map[string]belief.Counts
	type pairKey struct{ condition, outcome string }
	var window map[pairKey]int
	var visit func(string, map[string]string, map[string]string)
	if q.Focus != nil {
		for i := range observed {
			observed[i] = map[string]belief.Counts{}
		}
		visit = func(key string, _, fields map[string]string) {
			for side, reference := range q.Focus.judgments {
				if v, _ := reference.VerdictAt(key); v != belief.Supports {
					continue
				}
				for name, value := range fields {
					counts := observed[side][name]
					switch value {
					case "true":
						counts.Supports++
					case "false":
						counts.Contradicts++
					default:
						continue
					}
					observed[side][name] = counts
				}
			}
		}
	} else if len(keys) > 0 {
		// Count only explicit outcomes on changed discovery cases where
		// the trigger fires. Every entry was already charged to MaxPairs.
		window = map[pairKey]int{}
		visit = func(key string, left, right map[string]string) {
			if _, ok := slices.BinarySearch(keys, key); !ok {
				return
			}
			// Only a row with two explicitly opposed outcomes can
			// distinguish predictions. Agreement and missing values
			// must not crowd out a reference on the rows that matter.
			var yes, no bool
			for _, value := range right {
				yes = yes || value == "true"
				no = no || value == "false"
				if yes && no {
					break
				}
			}
			if !yes || !no {
				return
			}
			for x, a := range left {
				if a != "true" {
					continue
				}
				for y, b := range right {
					if b == "true" || b == "false" {
						window[pairKey{x, y}]++
					}
				}
			}
		}
	}
	candidates, err := m.ObserveAlignedContrasts(ctx, s, q.Domain, q.Target, q.Policy.MinDiscovery, q.MaxPairs, visit)
	if err != nil {
		return Competition{}, err
	}
	type trial struct {
		Competition
		side int
	}
	var trials []trial
	add := func(first, other belief.Association, side int) {
		trials = append(trials, trial{Competition{Choices: [2]belief.Association{first, other}}, side})
	}
	if q.Focus == nil {
		windowHits := func(a belief.Association) int {
			r := a.With.Rule
			return window[pairKey{r.If.Field, r.Then.Field}]
		}
		leaders := map[string]belief.Association{}
		coverage := map[string]belief.Association{}
		pair := func(first, other belief.Association, fallback bool) {
			if previous != nil {
				x, y := identifyPrediction(schema, first.With.Rule), identifyPrediction(schema, other.With.Rule)
				if (x == previous.tested[0] && y == previous.tested[1]) || (x == previous.tested[1] && y == previous.tested[0]) {
					return
				}
			}
			add(first, other, 0)
			trials[len(trials)-1].CoverageFallback = fallback
		}
		for _, a := range candidates {
			field := a.With.Rule.If.Field
			first, ok := leaders[field]
			if !ok {
				leaders[field] = a
				continue
			}
			pair(first, a, false)
			prior, found := coverage[field]
			if !found {
				prior = first
			}
			// On equal window coverage retain the full discovery tie-break.
			x, y := windowHits(a), windowHits(prior)
			if x > y || x == y && betterCoverage(a, prior, first) {
				coverage[field] = a
			}
		}
		// Append after all primary pairs. Count exact disagreements in
		// the same pass without enumerating every pair of alternatives.
		if len(coverage) > 0 {
			for _, a := range candidates {
				field := a.With.Rule.If.Field
				anchor, ok := coverage[field]
				if !ok || a.With.Rule == leaders[field].With.Rule || a.With.Rule == anchor.With.Rule {
					continue
				}
				pair(anchor, a, true)
			}
		}
	} else {
		// Keep the failed prediction as the reference even when its contrast
		// is weaker. Match definitions, so field aliases cannot recycle the pair.
		var anchors [2]*belief.Association
		for i := range candidates {
			p := identifyPrediction(schema, candidates[i].With.Rule)
			for side, old := range q.Focus.tested {
				if p == old && anchors[side] == nil {
					anchors[side] = &candidates[i]
				}
			}
		}
		for _, a := range candidates {
			p := identifyPrediction(schema, a.With.Rule)
			if slices.Contains(q.Focus.tested[:], p) {
				continue
			}
			for i, anchor := range anchors {
				if anchor != nil && p.condition == q.Focus.tested[i].condition {
					add(*anchor, a, i)
				}
			}
		}
	}
	if report != nil {
		report.Positive, report.Trials = len(candidates), len(trials)
		if p := report.track; p != nil && p.Field != "" {
			for _, a := range candidates {
				if a.With.Rule.Then.Field == p.Field {
					p.Positive++
				}
			}
		}
	}
	if len(trials) == 0 {
		return Competition{}, ErrNoCompetition
	}
	ranked := 0
	compare := func(key string, left, right map[string]string, old alignedCase) {
		ranked++
		for i := range trials {
			t := &trials[i]
			d := t.disagreement(left, right)
			if report != nil {
				a, b := t.Choices[0].With.Rule, t.Choices[1].With.Rule
				if left[a.If.Field] == a.If.Value {
					switch {
					case d != "":
						report.Opposed++
					case right[a.Then.Field] == "" || right[b.Then.Field] == "":
						report.Missing++
					default:
						report.Agreed++
					}
				}
			}
			if d == "" || q.Focus != nil && (d != "false" || !q.Focus.keys[key][t.side]) {
				continue
			}
			if q.Since != nil {
				before := t.disagreement(old.left, old.right)
				if before == d {
					continue
				}
				t.recordOrigin(key, old, before)
			} else {
				t.Disagreements++
			}
			if t.ExampleKey == "" {
				t.ExampleKey = key
			}
		}
	}
	if q.Since != nil {
		current, prior := s.Sources(), q.Since.Sources()
		for _, key := range keys {
			if err := ctx.Err(); err != nil {
				return Competition{}, err
			}
			now, err := q.aligned(s, m, current, key)
			if err != nil {
				return Competition{}, err
			}
			old, err := q.aligned(q.Since, m, prior, key)
			if err != nil {
				return Competition{}, err
			}
			compare(key, now.left, now.right, old)
		}
	} else {
		err = belief.Explore(ctx, s, q.Domain, func(c *belief.Case) error {
			x, ok := c.Payload(q.Domain)
			if !ok {
				return nil
			}
			y, present := c.Payload(q.Target)
			if !present && report == nil {
				return nil
			}
			left, err := m.Decode(q.Domain, x)
			if err != nil {
				return err
			}
			var right map[string]string
			if present {
				right, err = m.Decode(q.Target, y)
				if err != nil {
					return err
				}
			}
			compare(c.Key(), left, right, alignedCase{})
			return nil
		})
		if err != nil {
			return Competition{}, err
		}
	}
	// Count all comparisons before the ranking loop can skip fallbacks.
	if report != nil && report.track != nil && report.track.Field != "" {
		for i := range trials {
			if report.track.matches(trials[i].Choices) {
				report.track.Trials++
				report.track.Opposed += trials[i].Disagreements
			}
		}
	}
	var best Competition
	var score float64
	var bestFollow bool
	for _, t := range trials {
		if t.CoverageFallback && score > 0 && !best.CoverageFallback {
			break
		}
		// Reward a strong weaker prediction, discounting isolated disagreements.
		n := float64(t.Disagreements)
		if q.Since != nil {
			n = float64(t.NewDisagreements)
		}
		penalty := 0
		if q.Focus != nil {
			kept := observed[t.side][t.Choices[1].With.Rule.Then.Field]
			kept.Unknown = t.Choices[0].With.Support - kept.Supports - kept.Contradicts
			t.PriorSupport = kept
			penalty = kept.Contradicts + kept.Unknown
		}
		// Rank viable challengers by net evidence. Counting gross wins
		// can reward a high contrast obtained by dropping prior supports.
		// Keep the original diagnostic ranking if none can advance.
		var rank float64
		if q.Focus != nil {
			rank = t.advanceScore(q.Policy.MinDiscovery)
		}
		follow := rank > 0
		if !follow {
			contrast := min(t.Choices[0].Difference(), t.Choices[1].Difference())
			rank = contrast * n / (n + float64(q.Policy.MinDiscovery) + float64(penalty))
		}
		better := rank > score
		if q.Focus != nil && q.Schema == nil && rank == score && score > 0 {
			// The miner orders tied associations by serialized field aliases.
			// Preserve contrast and support precedence, then use the same
			// natural name as the vocabulary shortlist.
			a, b := t.Choices[1], best.Choices[1]
			if a.Difference() == b.Difference() && a.With.Support == b.With.Support {
				better = inferredTargetName(a.With.Rule.Then.Field) < inferredTargetName(b.With.Rule.Then.Field)
			}
		}
		if rank > 0 && (follow && !bestFollow || follow == bestFollow && better) {
			best, score, bestFollow = t.Competition, rank, follow
		}
	}
	if score == 0 {
		return Competition{}, ErrNoCompetition
	}
	if q.Since != nil {
		best.PriorSnapshot = q.Since.ID()
	}
	if report != nil && report.track != nil {
		report.track.Selected = report.track.matches(best.Choices)
	}
	best.RankedCases = ranked
	return best, nil
}

// Run freezes both choices before verification. Use root's archive and a
// fresh prefix. Fork publications are separate CAS operations. On failure
// Heads reports any published branches. No merge or root movement occurs.
func (q Exploration) Run(ctx context.Context, a branch.Store, root *branch.Branch, actor, prefix, key string, rules ...dependency.Rule) (Competition, error) {
	m, err := q.validate(a, root, actor, prefix, key)
	if err != nil {
		return Competition{}, err
	}
	return q.run(ctx, a, root, actor, prefix, key, m, nil, rules...)
}

func (q Exploration) run(ctx context.Context, a branch.Store, root *branch.Branch, actor, prefix, key string, m belief.Miner, previous *CounterexampleFocus, rules ...dependency.Rule) (Competition, error) {
	schema, s := q.Schema, root.Snapshot()
	keys, err := q.rankingKeys(ctx, s)
	if err != nil {
		return Competition{}, err
	}
	choose := func(sides []int) (Competition, error) {
		if q.Schema == nil {
			var err error
			schema, err = q.inferObservations(ctx, s, keys, sides, nil)
			if err != nil {
				return Competition{}, err
			}
			m, err = schema.Miner()
			if err != nil {
				return Competition{}, err
			}
		}
		return q.challenge(ctx, s, m, schema, keys, previous, nil)
	}
	sides := q.focusSides()
	out, err := choose(sides)
	if len(sides) == 2 && q.Vocabulary.Limit == 2 && (err == nil || err == ErrNoCompetition) {
		attempts := [2]FocusAttempt{q.focusAttempt(sides[0]), q.focusAttempt(sides[1])}
		attempts[0].record(&out, schema, q.Policy)
		winner := 0
		if attempts[0].Score < attempts[1].Ceiling {
			firstSchema, firstMiner := schema, m
			other, otherErr := choose(sides[1:])
			if otherErr != nil && otherErr != ErrNoCompetition {
				return Competition{}, otherErr
			}
			attempts[1].record(&other, schema, q.Policy)
			if err == ErrNoCompetition || attempts[1].Score > attempts[0].Score {
				out, err = other, otherErr
				winner = 1
			} else {
				schema, m = firstSchema, firstMiner
			}
		}
		attempts[winner].Selected = true
		out.FocusAttempts = attempts
	}
	if err != nil {
		return Competition{}, err
	}
	return q.publishCompetition(ctx, a, root, actor, prefix, key, s, m, schema, out, rules...)
}

func (q Exploration) publishCompetition(ctx context.Context, a branch.Store, root *branch.Branch, actor, prefix, key string, s *evidence.Snapshot, m belief.Miner, schema ContextSchema, out Competition, rules ...dependency.Rule) (Competition, error) {
	var err error
	var results [2]*belief.Belief
	for i, c := range out.Choices {
		results[i], err = m.TestRule(ctx, a, s, c.With.Rule, q.Policy)
		if err != nil {
			return out, err
		}
	}
	var forks [2]branch.ForkPlan
	for i, suffix := range []string{"/leader", "/challenger"} {
		x := Experiment{Schema: schema, Rule: out.Choices[i].With.Rule, Policy: q.Policy}
		plan, err := x.stageVerified(ctx, root, actor, key, results[i])
		if err != nil {
			return out, err
		}
		forks[i] = branch.ForkPlan{Name: prefix + suffix, Plan: plan}
	}
	heads, err := root.PublishForks(ctx, forks[:], q.ReuseExact)
	copy(out.Heads[:], heads)
	if err != nil {
		return out, err
	}
	out.Review, err = ReviewExperimentConflict(ctx, a, out.Heads[0], out.Heads[1], key, q.Samples, rules...)
	// Reuse the verified winner pair's group counts. This avoids ranking every
	// candidate against unchanged rows. Holdout cases never affect this total.
	if err == nil && q.Since != nil {
		out.origins = &originReview{out.PriorSnapshot, out.OriginExamples, out.Review}
		for _, g := range out.Review.Groups {
			if (g.Target == belief.Supports && g.Source == belief.Contradicts) || (g.Target == belief.Contradicts && g.Source == belief.Supports) {
				out.Disagreements += g.Count - g.Validation
			}
		}
	}
	return out, err
}

func validExplorationRoot(a branch.Store, root *branch.Branch, actor, prefix, key string) bool {
	return a != nil && root != nil && root.Snapshot() != nil && valid(actor) && valid(prefix) && valid(key) && root.Claim(key) == nil
}

func (q Exploration) validate(a branch.Store, root *branch.Branch, actor, prefix, key string) (belief.Miner, error) {
	if !validExplorationRoot(a, root, actor, prefix, key) {
		return belief.Miner{}, belief.ErrInvalid
	}
	return q.discoveryMiner()
}

func (q Exploration) discoveryMiner() (belief.Miner, error) {
	if q.Samples < 0 || q.MaxPairs < 1 || q.Policy.MinDiscovery < 1 || q.Policy.MinValidation < 1 || q.Domain == q.Target {
		return belief.Miner{}, belief.ErrInvalid
	}
	schema := q.Schema
	var m belief.Miner
	var err error
	if schema != nil {
		m, err = schema.Miner()
		if err != nil {
			return belief.Miner{}, err
		}
	} else if v := q.Vocabulary; v.MinDocuments < 2 || v.Limit < 1 || v.MaxDistinct < v.Limit {
		return belief.Miner{}, belief.ErrInvalid
	}
	return m, nil
}

// DiscoveryReport describes a bounded initial search. Agreed, Opposed and
// Missing count trial/case pairs with a true trigger, not distinct keys.
// Positive and downstream counts stay zero when inference stops early.
type DiscoveryReport struct {
	Snapshot                 string
	Triggers, Outcomes       int
	Positive, Trials         int
	Agreed, Opposed, Missing int
	// Screen is nil for an explicit schema.
	Screen *OutcomeScreen
}

// InspectDiscovery explains the initial Run search without accessing validation
// rows or publishing branches. No competition is a valid report. Incremental
// and focused searches have different ranking windows and are rejected.
func (q Exploration) InspectDiscovery(ctx context.Context, snapshot *evidence.Snapshot) (DiscoveryReport, error) {
	return q.inspectDiscovery(ctx, snapshot, nil)
}

type discoveryScan struct {
	*DiscoveryReport
	track *OutcomeProgress
}

func (q Exploration) inspectDiscovery(ctx context.Context, snapshot *evidence.Snapshot, track *OutcomeProgress) (DiscoveryReport, error) {
	report, _, err := q.selectInitial(ctx, snapshot, track)
	return report, err
}

type initialChoice struct {
	schema      ContextSchema
	miner       belief.Miner
	competition Competition
}

// StartExploration runs initial discovery once and verifies and publishes
// only when it selects a pair. A nil competition with nil error means wait
// for more evidence. On publication errors inspect any returned Heads as
// with Run. Since and Focus are unsupported, as in InspectDiscovery.
func (q Exploration) StartExploration(ctx context.Context, a branch.Store, root *branch.Branch, actor, prefix, key string, rules ...dependency.Rule) (DiscoveryReport, *Competition, error) {
	if !validExplorationRoot(a, root, actor, prefix, key) {
		return DiscoveryReport{}, nil, belief.ErrInvalid
	}
	s := root.Snapshot()
	report, choice, err := q.selectInitial(ctx, s, nil)
	if err != nil || choice == nil {
		return report, nil, err
	}
	out, err := q.publishCompetition(ctx, a, root, actor, prefix, key, s, choice.miner, choice.schema, choice.competition, rules...)
	return report, &out, err
}

func (q Exploration) frozen() Exploration {
	// Keep the search definition stable across calls into the producer.
	if q.Schema != nil {
		q.Schema = maps.Clone(q.Schema)
		for name, defs := range q.Schema {
			q.Schema[name] = maps.Clone(defs)
		}
	}
	return q
}

// AwaitCompetition searches root and consumes ordered successors until the
// first verified pair or end of input. next must honor context cancellation
// and return (nil, nil) at EOF. waiting, if set, receives each unsuccessful
// search, not duplicates or validation-only updates. No background goroutine
// survives return. Inspect partial Heads on publication errors as with Run.
func (q Exploration) AwaitCompetition(ctx context.Context, a branch.Store, root *branch.Branch, actor, prefix, key string, next func(context.Context) (*branch.Branch, error), waiting func(DiscoveryReport) error, rules ...dependency.Rule) (*Competition, error) {
	if next == nil || !validExplorationRoot(a, root, actor, prefix, key) {
		return nil, belief.ErrInvalid
	}
	q = q.frozen()
	rules = slices.Clone(rules)
	search := true
	for {
		// Pin before callbacks, even when the producer reuses its handle.
		previous := *root.Snapshot()
		if search {
			report, pair, err := q.StartExploration(ctx, a, root, actor, prefix, key, rules...)
			if err != nil || pair != nil {
				return pair, err
			}
			if waiting != nil {
				if err := waiting(report); err != nil {
					return nil, err
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		head, err := next(ctx)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if head == nil {
			return nil, nil
		}
		if !validExplorationRoot(a, head, actor, prefix, key) {
			return nil, belief.ErrInvalid
		}
		search, err = q.discoveryChanged(ctx, &previous, head.Snapshot())
		if err != nil {
			return nil, err
		}
		root = head
	}
}

// Even a retraction can change which associations clear the control floor.
// Recheck new pins with identical bytes too, to refresh evidence references.
func (q Exploration) discoveryChanged(ctx context.Context, before, after *evidence.Snapshot) (bool, error) {
	if before.ID() == after.ID() {
		return false, nil
	}
	current := after.Sources()
	changed, err := before.AnyChange(ctx, after, func(change evidence.Change) bool {
		ref := change.After
		if ref.Seq == 0 {
			ref = change.Before
		}
		// Discovery enumerates domain keys. An early target has no
		// influence until its domain row arrives. A simultaneous domain
		// removal is itself a change, regardless of source ordering.
		switch ref.Source {
		case q.Domain:
			return !belief.ValidationKey(ref.Key)
		case q.Target:
			_, aligned := current[q.Domain].Lookup(ref.Key)
			return aligned && !belief.ValidationKey(ref.Key)
		}
		return false
	})
	if err != nil || changed {
		return changed, err
	}
	prior := before.Sources()
	for _, name := range []string{q.Domain, q.Target} {
		if prior[name].Complete() != current[name].Complete() {
			return true, nil
		}
	}
	return false, nil
}

func (q Exploration) selectInitial(ctx context.Context, snapshot *evidence.Snapshot, track *OutcomeProgress) (DiscoveryReport, *initialChoice, error) {
	if snapshot == nil || q.Since != nil || q.Focus != nil {
		return DiscoveryReport{}, nil, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return DiscoveryReport{}, nil, err
	}
	m, err := q.discoveryMiner()
	if err != nil {
		return DiscoveryReport{}, nil, err
	}
	s := *snapshot
	schema := q.Schema
	report := DiscoveryReport{Snapshot: s.ID(), Triggers: len(schema[q.Domain]), Outcomes: len(schema[q.Target])}
	scan := &discoveryScan{DiscoveryReport: &report, track: track}
	if schema == nil {
		schema, err = q.inferObservations(ctx, &s, nil, nil, scan)
		if err == ErrNoCompetition {
			return report, nil, nil
		}
		if err != nil {
			return DiscoveryReport{}, nil, err
		}
		m, err = schema.Miner()
		if err != nil {
			return DiscoveryReport{}, nil, err
		}
	}
	out, err := q.challenge(ctx, &s, m, schema, nil, nil, scan)
	if err == ErrNoCompetition {
		return report, nil, nil
	}
	if err != nil {
		return DiscoveryReport{}, nil, err
	}
	return report, &initialChoice{schema: schema, miner: m, competition: out}, nil
}

// OutcomeReview replays the previous collection plan before reporting the
// next one. Results follow Previous.Screen.Requests, even if the selected
// predicate changed or is no longer among the rejected candidates.
type OutcomeReview struct {
	Previous, Next DiscoveryReport
	Results        []OutcomeResult
	// Reassessed applies the original predicate to the new discovery cut.
	// Nil if the old screen had no rejected candidate. Zero MinAdditional
	// means it passes the count thresholds, not necessarily the shortlist.
	Reassessed *OutcomeGap
	// GuidanceContrast rechecks the original trigger and outcome across
	// the new discovery cohort, even if neither field remains shortlisted.
	// Nil when no guidance was used on the previous cut.
	GuidanceContrast *belief.ContrastAssessment
	// GuidanceChanges is present exactly when GuidanceContrast is.
	GuidanceChanges *GuidanceChanges
	// Progress follows the same predicate through the next discovery search.
	// Like Reassessed it is nil only when there was no rejected candidate.
	Progress *OutcomeProgress
	// RequestedOnly holds the previous vocabulary boundary and all other
	// observations fixed. Nil only when the old vocabulary excluded nothing.
	RequestedOnly *OutcomeProjection
	// WithoutResolved masks only the resolved values of the tracked
	// predicate on the new cut. All other predicates keep their new counts.
	WithoutResolved *OutcomeProjection
}

// GuidanceChanges tracks transitions into and out of the original
// implication's discovery counterexamples, including unrequested cases.
// Exited includes lost observations and does not imply a correction.
type GuidanceChanges struct {
	EnteredRequested, EnteredUnrequested, Exited int
	// EnteredFrom covers both requested and unrequested cases.
	EnteredFrom, ExitedTo GuidanceStates
	// Examples pins up to Samples new unrequested contradictions in
	// snapshot delta order. Requested cases are already in Results.
	Examples []GuidanceExample
	// Rechecks identifies up to Samples former contradictions that lost
	// evidence. RecheckCount includes those beyond the sample budget.
	RecheckCount int
	Rechecks     []GuidanceGap
}

// GuidanceGap points to the first missing input of the frozen implication.
// Before pins a contradiction. After may lack either or both records.
type GuidanceGap struct {
	Before, After OutcomeCheck
	Missing       belief.GapField
	Availability  belief.GapAvailability
}

// GuidanceExample keeps both source pins on each cut. A zero pin denotes
// absence on that cut. The current domain and target pins are both present.
type GuidanceExample struct {
	Before, After OutcomeCheck
	// Prior is empty if the domain key was absent from the earlier cut.
	Prior belief.Verdict
}

// GuidanceStates partitions the non-contradicting side of a transition.
// Absent means no domain membership on that cut, not a confirmed deletion.
type GuidanceStates struct {
	Supports, Outside, Unknown, Absent int
}

func (s *GuidanceStates) count(v belief.Verdict) {
	switch v {
	case belief.Supports:
		s.Supports++
	case belief.Outside:
		s.Outside++
	case belief.Unknown:
		s.Unknown++
	case "":
		s.Absent++
	}
}

func guidanceVerdict(trigger, outcome string) belief.Verdict {
	if trigger == "false" {
		return belief.Outside
	}
	if trigger == "true" {
		switch outcome {
		case "true":
			return belief.Supports
		case "false":
			return belief.Contradicts
		}
	}
	return belief.Unknown
}

// OutcomeProjection varies resolved requests for a single predicate.
// Zero cost clears the corresponding frozen vocabulary boundary.
type OutcomeProjection struct {
	Hits, Misses, Unknown int
	ShortlistCost         uint64
}

// OutcomeProgress tracks the previous feature by definition. Field is empty
// outside the new vocabulary. Opposed counts trial/case pairs. Selected means
// the winning discovery pair includes the field, before any verification.
type OutcomeProgress struct {
	Feature Feature
	Field   string
	// HitFloor is the minimum total hits needed to beat the current
	// competitors, excluding this predicate. Other screen checks still apply.
	HitFloor                  int
	Positive, Trials, Opposed int
	Selected                  bool
}

func (p *OutcomeProgress) matches(pair [2]belief.Association) bool {
	return p.Field != "" && (pair[0].With.Rule.Then.Field == p.Field || pair[1].With.Rule.Then.Field == p.Field)
}

type OutcomeStatus string

const (
	OutcomeHit     OutcomeStatus = "hit"
	OutcomeMiss    OutcomeStatus = "miss"
	OutcomePending OutcomeStatus = "pending"
	OutcomeGone    OutcomeStatus = "gone"
)

// OutcomeResult separates the outcome value from the original implication.
// Gone means the domain key is absent on this cut, not necessarily deleted.
type OutcomeResult struct {
	Request, Current OutcomeCheck
	Status           OutcomeStatus
	// GuidanceVerdict rechecks the frozen trigger on the current domain
	// record, including fallback requests. Empty without prior guidance
	// or if this domain key is absent from the new cut.
	GuidanceVerdict belief.Verdict
}

// ReviewOutcomeChecks derives both plans from pinned discovery data with
// the same settings. It never takes a caller-edited request or publishes
// a branch. Explicit schemas have no inferred outcome screening plan.
func (q Exploration) ReviewOutcomeChecks(ctx context.Context, before, after *evidence.Snapshot) (OutcomeReview, error) {
	return q.ObserveOutcomeChecks(ctx, before, after, GuidanceObserver{})
}

// GuidanceObserver receives every example and recheck, including those
// beyond Samples. Both callbacks are optional and receive values, not
// references to the report. Requested cases remain in OutcomeReview.Results.
type GuidanceObserver struct {
	Unrequested func(GuidanceExample) error
	Recheck     func(GuidanceGap) error
}

// ObserveOutcomeChecks runs the same review and visits changes synchronously
// in snapshot delta order. A callback error aborts the review. Only commit
// accumulated observations after the entire call returns successfully.
func (q Exploration) ObserveOutcomeChecks(ctx context.Context, before, after *evidence.Snapshot, observer GuidanceObserver) (OutcomeReview, error) {
	return q.observeOutcomeChecks(ctx, before, after, observer, nil)
}

func (q Exploration) observeOutcomeChecks(ctx context.Context, before, after *evidence.Snapshot, observer GuidanceObserver, follow func(GuidanceGap, belief.Miner, belief.Implication) error) (OutcomeReview, error) {
	if err := ctx.Err(); err != nil {
		return OutcomeReview{}, err
	}
	if q.Schema != nil || q.Since != nil || q.Focus != nil || before == nil || after == nil {
		return OutcomeReview{}, belief.ErrInvalid
	}
	first, last := *before, *after
	delta, err := first.Diff(&last)
	if err != nil {
		return OutcomeReview{}, err
	}
	old, err := q.InspectDiscovery(ctx, &first)
	if err != nil {
		return OutcomeReview{}, err
	}
	var progress *OutcomeProgress
	if gap := old.Screen.Closest; gap != nil {
		progress = &OutcomeProgress{Feature: gap.Feature}
	}
	next, err := q.inspectDiscovery(ctx, &last, progress)
	if err != nil {
		return OutcomeReview{}, err
	}
	review := OutcomeReview{Previous: old, Next: next, Progress: progress}
	if old.Screen.Closest == nil {
		return review, nil
	}
	field := outcomeName(old.Screen.Closest.Feature)
	schema := ContextSchema{q.Target: {field: old.Screen.Closest.Feature}}
	guidance := old.Screen.Guidance
	if guidance != nil {
		schema[q.Domain] = map[string]Feature{guidance.Field: guidance.Trigger}
		review.GuidanceChanges = &GuidanceChanges{}
		review.GuidanceContrast = &belief.ContrastAssessment{
			Rule: belief.Implication{
				If:   belief.Attribute{Source: q.Domain, Field: guidance.Field, Value: "true"},
				Then: belief.Attribute{Source: q.Target, Field: field, Value: "true"},
			},
			TriggerHits: guidance.TriggerHits, TriggerMisses: guidance.TriggerMisses,
			ControlHits: guidance.ControlHits, ControlMisses: guidance.ControlMisses,
		}
	}
	m, err := schema.Miner()
	if err != nil {
		return OutcomeReview{}, err
	}
	if follow != nil && review.GuidanceContrast != nil {
		rule := review.GuidanceContrast.Rule
		observer.Recheck = func(gap GuidanceGap) error { return follow(gap, m, rule) }
	}
	review.Reassessed, err = q.reassessOutcome(ctx, m, &first, &last, delta, &review, observer)
	if err != nil {
		return OutcomeReview{}, err
	}
	gap := old.Screen.Closest
	projected := &OutcomeProjection{Hits: gap.Hits, Misses: gap.Misses, Unknown: gap.Unknown}
	views := last.Sources()
	for _, request := range old.Screen.Requests {
		if err := ctx.Err(); err != nil {
			return OutcomeReview{}, err
		}
		key := request.Domain.Key
		domain, present := views[q.Domain].Lookup(key)
		target, found := views[q.Target].Lookup(key)
		var outcome string
		result := OutcomeResult{Request: request, Current: OutcomeCheck{Domain: domain, Target: target}, Status: OutcomePending}
		if !present {
			result.Status = OutcomeGone
		} else if found {
			data, err := last.Resolve(target)
			if err != nil {
				return OutcomeReview{}, err
			}
			fields, err := m.Decode(q.Target, data)
			if err != nil {
				return OutcomeReview{}, err
			}
			outcome = fields[field]
			switch outcome {
			case "true":
				result.Status = OutcomeHit
				projected.Hits++
				projected.Unknown--
			case "false":
				result.Status = OutcomeMiss
				projected.Misses++
				projected.Unknown--
			}
		}
		if guidance != nil && present {
			// The trigger may have changed independently of the requested
			// outcome. A miss alone is not a counterexample.
			raw, err := last.Resolve(domain)
			if err != nil {
				return OutcomeReview{}, err
			}
			left, err := m.Decode(q.Domain, raw)
			if err != nil {
				return OutcomeReview{}, err
			}
			result.GuidanceVerdict = guidanceVerdict(left[guidance.Field], outcome)
		}
		review.Results = append(review.Results, result)
	}
	// Resolved requests can only add known values. If the old candidate
	// already had enough hits, its original hits are a safe lower bound.
	floor := gap.Hits + old.Screen.ShortlistMinHits
	projected.ShortlistCost, _, _ = outcomeNeed(projected.Hits, projected.Misses, floor, q.Policy.MinDiscovery)
	review.RequestedOnly = projected
	// Each resolved key still belongs to the new domain. Masking the
	// predicate leaves other observations on the same row unchanged.
	current := review.Reassessed
	masked := &OutcomeProjection{
		Hits:    current.Hits - (projected.Hits - gap.Hits),
		Misses:  current.Misses - (projected.Misses - gap.Misses),
		Unknown: current.Unknown + (gap.Unknown - projected.Unknown),
	}
	masked.ShortlistCost, _, _ = outcomeNeed(masked.Hits, masked.Misses, progress.HitFloor, q.Policy.MinDiscovery)
	review.WithoutResolved = masked
	return review, nil
}

// Reuse the previous counts. An edit on both sources is one case, and
// a domain membership change alone can expose or remove an outcome.
func (q Exploration) reassessOutcome(ctx context.Context, m belief.Miner, first, last *evidence.Snapshot, delta evidence.Delta, review *OutcomeReview, observer GuidanceObserver) (*OutcomeGap, error) {
	old, cases := review.Previous.Screen.Closest, review.Next.Screen.DiscoveryCases
	contrast, changes := review.GuidanceContrast, review.GuidanceChanges
	requested := map[string]bool{}
	if changes != nil {
		for _, r := range review.Previous.Screen.Requests {
			requested[r.Domain.Key] = true
		}
	}
	field := outcomeName(old.Feature)
	hits, misses := old.Hits, old.Misses
	apply := func(s *evidence.Snapshot, sign int) func(string, *belief.GapField) (belief.Verdict, error) {
		views := s.Sources()
		return func(key string, missing *belief.GapField) (belief.Verdict, error) {
			domain, present := views[q.Domain].Lookup(key)
			if !present {
				if missing != nil {
					*missing = belief.GapField{Source: q.Domain, Field: contrast.Rule.If.Field}
				}
				return "", nil
			}
			var outcome string
			if ref, ok := views[q.Target].Lookup(key); ok {
				raw, err := s.Resolve(ref)
				if err != nil {
					return "", err
				}
				fields, err := m.Decode(q.Target, raw)
				if err != nil {
					return "", err
				}
				outcome = fields[field]
				switch outcome {
				case "true":
					hits += sign
				case "false":
					misses += sign
				}
			}
			if contrast == nil {
				return "", nil
			}
			// Even without an outcome, a known false trigger is outside.
			data, err := s.Resolve(domain)
			if err != nil {
				return "", err
			}
			left, err := m.Decode(q.Domain, data)
			if err != nil {
				return "", err
			}
			v := guidanceVerdict(left[contrast.Rule.If.Field], outcome)
			switch v {
			case belief.Unknown:
				if missing != nil {
					*missing = belief.GapField{Source: q.Domain, Field: contrast.Rule.If.Field}
					if left[contrast.Rule.If.Field] == "true" {
						*missing = belief.GapField{Source: q.Target, Field: field}
					}
				}
			case belief.Supports:
				contrast.TriggerHits += sign
			case belief.Contradicts:
				contrast.TriggerMisses += sign
			case belief.Outside:
				switch outcome {
				case "true":
					contrast.ControlHits += sign
				case "false":
					contrast.ControlMisses += sign
				}
			}
			return v, nil
		}
	}
	remove, add := apply(first, -1), apply(last, 1)
	before, after := first.Sources(), last.Sources()
	pins := func(views map[string]evidence.SourceView, key string) OutcomeCheck {
		domain, _ := views[q.Domain].Lookup(key)
		target, _ := views[q.Target].Lookup(key)
		return OutcomeCheck{Domain: domain, Target: target}
	}
	seen := map[string]bool{}
	for _, change := range delta.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ref := change.After
		if ref.Seq == 0 {
			ref = change.Before
		}
		if (ref.Source != q.Domain && ref.Source != q.Target) || seen[ref.Key] || belief.ValidationKey(ref.Key) {
			continue
		}
		seen[ref.Key] = true
		was, err := remove(ref.Key, nil)
		if err != nil {
			return nil, err
		}
		var missing belief.GapField
		var capture *belief.GapField
		if was == belief.Contradicts {
			capture = &missing
		}
		now, err := add(ref.Key, capture)
		if err != nil {
			return nil, err
		}
		if changes == nil || was == now {
			continue
		}
		if was == belief.Contradicts {
			changes.Exited++
			changes.ExitedTo.count(now)
			// An absent domain key on a complete cut is no longer in
			// scope. Incomplete membership still needs confirmation.
			if now == belief.Unknown || now == "" && !after[q.Domain].Complete() {
				changes.RecheckCount++
				if observer.Recheck != nil || len(changes.Rechecks) < q.Samples {
					gap := GuidanceGap{
						Before: pins(before, ref.Key), After: pins(after, ref.Key),
						Missing: missing, Availability: belief.GapAvailabilityAt(after[missing.Source], ref.Key),
					}
					if observer.Recheck != nil {
						if err := observer.Recheck(gap); err != nil {
							return nil, err
						}
					}
					if len(changes.Rechecks) < q.Samples {
						changes.Rechecks = append(changes.Rechecks, gap)
					}
				}
			}
			continue
		}
		if now != belief.Contradicts {
			continue
		}
		changes.EnteredFrom.count(was)
		switch {
		case requested[ref.Key]:
			changes.EnteredRequested++
		default:
			changes.EnteredUnrequested++
			if observer.Unrequested != nil || len(changes.Examples) < q.Samples {
				example := GuidanceExample{Before: pins(before, ref.Key), After: pins(after, ref.Key), Prior: was}
				if observer.Unrequested != nil {
					if err := observer.Unrequested(example); err != nil {
						return nil, err
					}
				}
				if len(changes.Examples) < q.Samples {
					changes.Examples = append(changes.Examples, example)
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if hits < 0 || misses < 0 || hits+misses > cases {
		return nil, belief.ErrInvalid
	}
	if contrast != nil {
		contrast.Unpaired = cases - contrast.TriggerHits - contrast.TriggerMisses - contrast.ControlHits - contrast.ControlMisses
		contrast.Classify(q.Policy.MinDiscovery)
	}
	screen := OutcomeScreen{DiscoveryCases: cases}
	minHits := q.Policy.MinDiscovery
	if screen.record(old.Feature, hits, misses, max(q.Vocabulary.MinDocuments, minHits), minHits) {
		return &OutcomeGap{Feature: old.Feature, Hits: hits, Misses: misses, Unknown: cases - hits - misses}, nil
	}
	return screen.Closest, nil
}

// GuidanceResolution rechecks a lost counterexample under its original
// predicates. Pending is non-nil if more evidence is needed. An empty
// verdict denotes absent domain membership, not a negative observation.
type GuidanceResolution struct {
	Request GuidanceGap
	Current OutcomeCheck
	Verdict belief.Verdict
	Pending *GuidanceGap
}

// GuidanceFollowup accounts only for the tasks opened between Baseline
// and Interrupted. Retired denotes absence on a complete domain cut.
type GuidanceFollowup struct {
	Baseline, Interrupted, Current                 string
	Confirmed, Supports, Outside, Retired, Pending int
}

// FollowGuidanceRechecks reconstructs all old gaps, including those past
// Samples, then visits their current states without trusting a supplied list.
// A nil visitor requests counts only. Discard callbacks on any error.
func (q Exploration) FollowGuidanceRechecks(ctx context.Context, baseline, interrupted, current *evidence.Snapshot, visit func(GuidanceResolution) error) (GuidanceFollowup, error) {
	if err := ctx.Err(); err != nil {
		return GuidanceFollowup{}, err
	}
	if baseline == nil || interrupted == nil || current == nil {
		return GuidanceFollowup{}, belief.ErrInvalid
	}
	first, middle, last := *baseline, *interrupted, *current
	// A version may disappear or change in the middle and return with
	// different bytes. Adjacent comparisons cannot detect that conflict.
	if err := first.CheckCompatible(&last); err != nil {
		return GuidanceFollowup{}, err
	}
	if err := middle.CheckCompatible(&last); err != nil {
		return GuidanceFollowup{}, err
	}
	views := last.Sources()
	out := GuidanceFollowup{Baseline: first.ID(), Interrupted: middle.ID(), Current: last.ID()}
	follow := func(gap GuidanceGap, m belief.Miner, rule belief.Implication) error {
		key := gap.Before.Domain.Key
		domain, present := views[q.Domain].Lookup(key)
		target, found := views[q.Target].Lookup(key)
		row := GuidanceResolution{Request: gap, Current: OutcomeCheck{Domain: domain, Target: target}}
		missing := belief.GapField{Source: q.Domain, Field: rule.If.Field}
		if present {
			raw, err := last.Resolve(domain)
			if err != nil {
				return err
			}
			left, err := m.Decode(q.Domain, raw)
			if err != nil {
				return err
			}
			trigger := left[rule.If.Field]
			var outcome string
			if trigger == "true" {
				missing = belief.GapField{Source: q.Target, Field: rule.Then.Field}
				if found {
					raw, err := last.Resolve(target)
					if err != nil {
						return err
					}
					right, err := m.Decode(q.Target, raw)
					if err != nil {
						return err
					}
					outcome = right[rule.Then.Field]
				}
			}
			row.Verdict = guidanceVerdict(trigger, outcome)
		}
		switch {
		case row.Verdict == belief.Contradicts:
			out.Confirmed++
		case row.Verdict == belief.Supports:
			out.Supports++
		case row.Verdict == belief.Outside:
			out.Outside++
		case !present && views[q.Domain].Complete():
			out.Retired++
		default:
			out.Pending++
			row.Pending = &GuidanceGap{Before: gap.Before, After: row.Current, Missing: missing, Availability: belief.GapAvailabilityAt(views[missing.Source], key)}
		}
		if visit != nil {
			return visit(row)
		}
		return nil
	}
	if _, err := q.observeOutcomeChecks(ctx, &first, &middle, GuidanceObserver{}, follow); err != nil {
		return GuidanceFollowup{}, err
	}
	return out, nil
}
