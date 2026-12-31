package semantic

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"math/bits"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// InferPathFeatures discovers arrays anywhere under JSON objects. It proposes
// path prefixes and filename suffixes only when another fully observed row
// can rule them out. Missing, null and mixed arrays cannot establish absence.
// Only discovery cases in the domain are joined to the candidate source.
func (v TextVocabulary) InferPathFeatures(ctx context.Context, s *evidence.Snapshot, domain, source string) ([]TextTerm, error) {
	return v.inferPaths(ctx, s, domain, source, nil, nil, false, nil)
}

// InferJSONFeatures considers native boolean fields alongside path-array
// predicates in one discovery scan. Both families share the vocabulary budget.
// A boolean needs an explicit false observation, never just missing values.
func (v TextVocabulary) InferJSONFeatures(ctx context.Context, s *evidence.Snapshot, domain, source string) ([]TextTerm, error) {
	return v.inferPaths(ctx, s, domain, source, nil, nil, true, nil)
}

// ExtendPaths proposes additional path patterns from changed records or
// records newly joined to the domain. Verify the returned features on the
// whole current snapshot in a separate study. Existing fields are retained.
func (v TextVocabulary) ExtendPaths(ctx context.Context, before, after *evidence.Snapshot, domain, source string, schema ContextSchema) (ContextSchema, []TextTerm, error) {
	changed, err := schema.changedRows(ctx, before, after, domain, source)
	if err != nil {
		return nil, nil, err
	}
	terms, err := v.inferPaths(ctx, after, domain, source, changed, schema[source], false, nil)
	if err != nil {
		return nil, nil, err
	}
	return schema.withTerms(source, terms), terms, nil
}

// Each case contributes at most once per cohort and candidate, even when
// a path occurs repeatedly or both prior predictions failed on that case.
type featurePriority struct {
	failures, supporting int
	hits, baseline       [2]int
	failed               [2]bool
	gainSide             uint8 // meaningful only for a positive gain
	// observed is cohort membership for a row and positive counts for a term.
	observed, negative focusCohorts
	// Largest candidate contrast among sides with the best positive gain.
	gainContrast float64
}

// Unknown triggers belong to neither cohort, regardless of the candidate value.
type focusCohorts struct{ trigger, control [2]int }

func (c *focusCohorts) add(row focusCohorts) {
	for i := range c.trigger {
		c.trigger[i] += row.trigger[i]
		c.control[i] += row.control[i]
	}
}

// Match the explicit true/false comparison used by the association miner.
// A missing reference outcome does not prevent evaluating a known trigger.
func (p *featurePriority) retainEligibleSides(minHits int) bool {
	ok := false
	best := 0
	p.gainContrast = 0
	for i, failed := range p.failed {
		joint := p.observed.trigger[i]
		controls := p.observed.control[i] + p.negative.control[i]
		if !failed || joint < minHits || controls < minHits {
			p.hits[i] = 0
			continue
		}
		difference := float64(joint)/float64(joint+p.negative.trigger[i]) - float64(p.observed.control[i])/float64(controls)
		if difference <= 0 {
			p.hits[i] = 0
			continue
		}
		ok = true
		// Never borrow contrast from a weaker side or change diagnostic order.
		gain := p.hits[i] - p.baseline[i]
		if gain > 0 && cmp.Or(
			cmp.Compare(gain, best),
			cmp.Compare(difference, p.gainContrast),
			cmp.Compare(joint, p.gainSupport()),
		) > 0 {
			best, p.gainContrast, p.gainSide = gain, difference, uint8(i)
		}
	}
	return ok
}

// Match the association miner's support tie-break. Global frequency
// includes controls and rows with unknown triggers, neither is joint support.
func (p *featurePriority) gainSupport() int {
	if p.gainContrast == 0 {
		return 0
	}
	return p.observed.trigger[p.gainSide]
}

type columnObservations struct {
	total   int
	cohorts focusCohorts
}

func (n columnObservations) add(row focusCohorts) columnObservations {
	n.total++
	n.cohorts.add(row)
	return n
}

// On a given side, new failures and current supports are disjoint.
// Hits on their union must exceed the old support count for a net gain.
// Never pool gains across sides. Full contrast checks still follow.
func (p featurePriority) bestGain() int {
	// Preserve the diagnostic order when neither side can advance.
	return max(0, p.hits[0]-p.baseline[0], p.hits[1]-p.baseline[1])
}

func (v TextVocabulary) inferPaths(ctx context.Context, s *evidence.Snapshot, domain, source string, changed map[string]bool, existing map[string]Feature, includeBooleans bool, priority func(string) featurePriority) ([]TextTerm, error) {
	return v.inferTargets(ctx, s, domain, source, changed, existing, includeBooleans, priority, nil, 1)
}

// OutcomeScreen partitions inferred predicates before the vocabulary limit.
// Rejections are counted at their first failed check. Closest is nil when
// every predicate made the shortlist. Even an eligible predicate can miss
// the vocabulary cutoff. Passing this screen implies no association.
type OutcomeScreen struct {
	DiscoveryCases                                   int
	Considered, FewHits, NoMiss, TooSparse, Eligible int
	Closest                                          *OutcomeGap
	// ShortlistCost includes the current frequency cutoff, assuming all
	// other candidates stay fixed. Zero when every predicate is shortlisted.
	ShortlistCost uint64
	// ShortlistMinHits is the additional hits component of ShortlistCost,
	// including name precedence at the last occupied vocabulary slot.
	ShortlistMinHits int
	Requests         []OutcomeCheck
	// Guidance explains why the first requests were prioritized.
	Guidance *OutcomeGuidance
}

// OutcomeGuidance is a discovery-only contrast for Closest.Feature.
// The first Prioritized requests have an observed true trigger. Their
// outcomes remain unknown and may contradict the proposed implication.
type OutcomeGuidance struct {
	Trigger                    Feature
	Field                      string
	TriggerHits, TriggerMisses int
	ControlHits, ControlMisses int
	Prioritized                int
}

// OutcomeCheck pins a discovery case with an unknown Closest.Feature.
// A zero Target indicates an absent target row, not a negative observation.
type OutcomeCheck struct {
	Domain, Target evidence.Ref
}

// Resolve only the selected predicate, stopping at the smaller of the
// sample budget and the deficit. No validation payload is accessed.
func (q Exploration) planOutcomeChecks(ctx context.Context, s *evidence.Snapshot, screen *OutcomeScreen, terms []TextTerm) error {
	gap := screen.Closest
	if gap == nil || screen.ShortlistCost > uint64(gap.Unknown) || q.Samples == 0 {
		return nil
	}
	limit := int(min(uint64(q.Samples), screen.ShortlistCost))
	schema := ContextSchema{q.Target: {"outcome": gap.Feature}}
	// Only look for a supporting trigger when the outcome already meets
	// the count thresholds and the single-outcome scan fits the pair budget.
	if gap.MinAdditional == 0 && len(terms) <= q.MaxPairs && gap.Unknown > limit {
		schema = schema.withTerms(q.Domain, terms)
	}
	m, err := schema.Miner()
	if err != nil {
		return err
	}
	if len(schema[q.Domain]) > 0 {
		available := map[string]bool{}
		contrasts, err := m.ObserveAlignedContrasts(ctx, s, q.Domain, q.Target, q.Policy.MinDiscovery, q.MaxPairs,
			func(_ string, left, right map[string]string) {
				if _, known := right["outcome"]; known {
					return
				}
				for field, value := range left {
					if value == "true" {
						available[field] = true
					}
				}
			})
		if err != nil {
			return err
		}
		for _, c := range contrasts {
			field := c.With.Rule.If.Field
			if available[field] {
				screen.Guidance = &OutcomeGuidance{
					Field: field, Trigger: schema[q.Domain][field],
					TriggerHits: c.With.Support, TriggerMisses: c.WithMisses,
					ControlHits: c.Without.Support, ControlMisses: c.WithoutMisses,
				}
				break
			}
		}
	}
	var fallback []OutcomeCheck
	sources := s.Sources()
	domain, target := sources[q.Domain], sources[q.Target]
	for key := range domain.KeysAfter("") {
		if err := ctx.Err(); err != nil {
			return err
		}
		if belief.ValidationKey(key) {
			continue
		}
		ref, present := target.Lookup(key)
		if present {
			data, err := s.Resolve(ref)
			if err != nil {
				return err
			}
			fields, err := m.Decode(q.Target, data)
			if err != nil {
				return err
			}
			if _, known := fields["outcome"]; known {
				continue
			}
		}
		row, _ := domain.Lookup(key)
		check := OutcomeCheck{Domain: row, Target: ref}
		if g := screen.Guidance; g != nil {
			data, err := s.Resolve(row)
			if err != nil {
				return err
			}
			left, err := m.Decode(q.Domain, data)
			if err != nil {
				return err
			}
			if left[g.Field] != "true" {
				if len(fallback) < limit {
					fallback = append(fallback, check)
				}
				continue
			}
			g.Prioritized++
		}
		screen.Requests = append(screen.Requests, check)
		if len(screen.Requests) == limit {
			return ctx.Err()
		}
	}
	if remaining := limit - len(screen.Requests); remaining <= len(fallback) {
		screen.Requests = append(screen.Requests, fallback[:remaining]...)
		return ctx.Err()
	}
	// Inference and decoding must agree on the available unknowns.
	return belief.ErrInvalid
}

// OutcomeGap describes a predicate. MinAdditional is a lower bound
// on additional known observations, including filling existing gaps. It
// assumes favorable values and ignores alignment with individual triggers.
type OutcomeGap struct {
	Feature               Feature
	Hits, Misses, Unknown int
	// MinHits and MinMisses are components of MinAdditional. Remaining
	// observations may have either value.
	MinHits, MinMisses int
	MinAdditional      uint64
	// MinNewCases assumes all unknowns can be resolved favorably and
	// existing known outcomes are fixed.
	MinNewCases uint64
}

func outcomeNeed(hits, misses, required, minHits int) (uint64, int, int) {
	// The same observation can satisfy both a polarity and a total deficit.
	// Use unsigned arithmetic for twice a potentially MaxInt threshold.
	moreHits, moreMisses := max(0, required-hits), max(0, 1-misses)
	need := uint64(moreHits) + uint64(moreMisses)
	total, known := 2*uint64(minHits), uint64(hits)+uint64(misses)
	if known < total {
		need = max(need, total-known)
	}
	return need, moreHits, moreMisses
}

func (s *OutcomeScreen) record(f Feature, hits, misses, required, minHits int) bool {
	s.Considered++
	switch {
	case hits < required:
		s.FewHits++
	case misses == 0:
		s.NoMiss++
	case hits-minHits+misses < minHits:
		s.TooSparse++
	default:
		s.Eligible++
		return true
	}
	need, moreHits, moreMisses := outcomeNeed(hits, misses, required, minHits)
	unknown := s.DiscoveryCases - hits - misses
	newCases := need - min(need, uint64(unknown))
	if old := s.Closest; old != nil {
		// Inferred features are Boolean paths or array predicates. Resolve
		// ties by new cases needed, then support and definition.
		g := old.Feature
		order := cmp.Or(cmp.Compare(need, old.MinAdditional), cmp.Compare(newCases, old.MinNewCases),
			cmp.Compare(old.Hits, hits),
			cmp.Compare(old.Misses, misses), strings.Compare(f.Path, g.Path),
			strings.Compare(f.ItemPath, g.ItemPath), strings.Compare(f.Pattern, g.Pattern))
		if order > 0 || order == 0 && (!f.Any || g.Any) {
			return false
		}
	}
	s.Closest = &OutcomeGap{
		Feature: f, Hits: hits, Misses: misses, Unknown: unknown,
		MinHits: moreHits, MinMisses: moreMisses, MinAdditional: need, MinNewCases: newCases,
	}
	return false
}

func outcomeName(f Feature) string {
	if f.Boolean {
		if !f.Any {
			return f.Path
		}
		encoded, _ := json.Marshal([3]string{"boolean", f.Path, f.ItemPath})
		return string(encoded)
	}
	parts := []string{f.Path}
	if f.ItemPath != "" {
		parts = append(parts, f.ItemPath)
	}
	name, _ := json.Marshal(append(parts, f.Pattern))
	return string(name)
}

func cutoffHits(f Feature, required int, last TextTerm) int {
	hits := last.Documents
	if outcomeName(f) > last.Text {
		hits++
	}
	return max(required, hits)
}

// targetWindow carries discovery keys in sorted order. Only the text
// vocabulary uses opposed. The full ranked window still drives verification.
type targetWindow struct {
	track           *OutcomeProgress
	screen          *OutcomeScreen
	ranked, opposed []string
	prior           *evidence.Snapshot
}

func (v TextVocabulary) inferTargets(ctx context.Context, s *evidence.Snapshot, domain, source string, changed map[string]bool, existing map[string]Feature, includeBooleans bool, priority func(string) featurePriority, window *targetWindow, minHits int) ([]TextTerm, error) {
	if s == nil || v.MinDocuments < 2 || v.Limit < 1 || v.MaxDistinct < v.Limit {
		return nil, belief.ErrInvalid
	}
	if _, ok := s.Sources()[source]; !ok {
		return nil, belief.ErrInvalid
	}
	if changed != nil && len(changed) == 0 {
		return nil, ctx.Err()
	}
	// Allocate masks only for observations on ranked rows. Bound extra
	// words by the vocabulary budget. Never rank a truncated window.
	var ranked []string
	if window != nil && v.Limit >= 2 {
		ranked = window.ranked
	}
	words := (len(ranked) + 63) / 64
	remaining := v.MaxDistinct
	var block int
	var bit uint64
	mark := func(m rowMask) rowMask {
		if bit == 0 {
			return m
		}
		if m == nil {
			if remaining < words-1 {
				ranked = nil
				bit = 0
				return nil
			}
			remaining -= words - 1
			m = make(rowMask, words)
		}
		m[block] |= bit
		return m
	}
	type count struct {
		positive, negative       rowMask
		hits, completeHits, last int
		misses                   int
	}
	counts := map[Feature]count{}
	type columnKey struct{ path, item string }
	complete := map[columnKey]columnObservations{}
	empty := map[string]columnObservations{}
	knownRows := map[columnKey]rowMask{}
	emptyRows := map[string]rowMask{}
	var weights map[Feature]featurePriority
	if priority != nil {
		weights = map[Feature]featurePriority{}
	}
	var weight featurePriority
	hit := func(f Feature, n *count, completeList bool) {
		n.hits++
		n.positive = mark(n.positive)
		if weight.observed != (focusCohorts{}) {
			w := weights[f]
			w.failures += weight.failures
			w.supporting += weight.supporting
			if weight.hits != [2]int{} {
				w.baseline = weight.baseline
			}
			for i := range w.hits {
				w.hits[i] += weight.hits[i]
				w.failed[i] = w.failed[i] || weight.failed[i]
			}
			w.observed.add(weight.observed)
			if completeList {
				// Array misses are complete observations minus complete hits.
				// Subtract here and add column totals once at the end.
				for i := range w.negative.trigger {
					w.negative.trigger[i] -= weight.observed.trigger[i]
					w.negative.control[i] -= weight.observed.control[i]
				}
			}
			weights[f] = w
		}
	}
	observeBool := func(f Feature, token string) error {
		n, known := counts[f]
		if !known && len(counts) >= v.MaxDistinct {
			return ErrVocabularyLimit
		}
		if token == "true" {
			hit(f, &n, false)
		} else if token == "false" {
			n.misses++
			if weight.observed != (focusCohorts{}) {
				w := weights[f]
				w.negative.add(weight.observed)
				weights[f] = w
			}
			n.negative = mark(n.negative)
		}
		counts[f] = n
		return nil
	}
	row := 0
	err := exploreArrays(ctx, s, domain, source, changed, includeBooleans, func(caseKey string, lists arraySelection, fields map[string]Scalar) error {
		row++
		if len(ranked) > 0 {
			bit = 0
			if i, ok := slices.BinarySearch(ranked, caseKey); ok {
				block, bit = i/64, 1<<(i%64)
			}
		}
		if priority != nil {
			weight = priority(caseKey)
		}
		if includeBooleans {
			for key, scalar := range fields {
				if scalar.Kind != "boolean" || key == "value" {
					continue
				}
				f := Feature{Path: strings.TrimPrefix(key, "value"), Boolean: true}
				if err := observeBool(f, scalar.Token); err != nil {
					return err
				}
			}
		}
		for key, array := range lists.paths {
			path := strings.TrimPrefix(key, "value")
			if path == "" {
				continue
			}
			if array.rows == 0 {
				if _, ok := empty[path]; !ok && len(empty) >= v.MaxDistinct {
					return ErrVocabularyLimit
				}
				empty[path] = empty[path].add(weight.observed)
				if bit != 0 {
					emptyRows[path] = mark(emptyRows[path])
				}
			}
			for item, col := range array.booleans {
				token, ok := col.value(array.rows)
				if !ok {
					continue
				}
				f := Feature{Path: path, Any: true, Boolean: true, ItemPath: item}
				if err := observeBool(f, token); err != nil {
					return err
				}
			}
			for itemPath, list := range array.columns {
				col := columnKey{path, itemPath}
				if !list.unknown {
					if _, seen := complete[col]; !seen && len(complete) >= v.MaxDistinct {
						return ErrVocabularyLimit
					}
					complete[col] = complete[col].add(weight.observed)
					if bit != 0 {
						knownRows[col] = mark(knownRows[col])
					}
				}
				add := func(pattern string) error {
					f := Feature{Path: path, ItemPath: itemPath, Pattern: pattern, Any: true}
					n, seen := counts[f]
					if n.last == row {
						return nil
					}
					if !seen && len(counts) >= v.MaxDistinct {
						return ErrVocabularyLimit
					}
					n.last = row
					hit(f, &n, !list.unknown)
					if !list.unknown {
						n.completeHits++
					}
					counts[f] = n
					return nil
				}
				for _, item := range list.items {
					if err := ctx.Err(); err != nil {
						return err
					}
					if prefix, _, ok := strings.Cut(item, "/"); ok && prefix != "" && len(prefix) <= 64 {
						if err := add("^" + regexp.QuoteMeta(prefix+"/")); err != nil {
							return err
						}
					}
					base := item[strings.LastIndexByte(item, '/')+1:]
					if dot := strings.LastIndexByte(base, '.'); dot >= 0 && dot < len(base)-1 && len(base)-dot <= 17 {
						if err := add(regexp.QuoteMeta(base[dot:]) + "$"); err != nil {
							return err
						}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	known := map[Feature]bool{}
	for _, f := range existing {
		known[f] = true
	}
	// Focus compares definitions across schema revisions. An archived
	// alias may occupy a new predicate's natural name. Generated names
	// start with / or [, so prefixing # cannot collide with another term.
	// Ordinary extensions still skip occupied names.
	var out []TextTerm
	add := func(name string, documents int, f Feature) {
		for {
			if _, occupied := existing[name]; !occupied {
				break
			}
			if priority == nil {
				return
			}
			name = "#" + name
		}
		out = append(out, TextTerm{Text: name, Documents: documents, Feature: f})
	}
	required := max(v.MinDocuments, minHits)
	for f, n := range counts {
		if known[f] || priority != nil && weights[f].failures == 0 {
			continue
		}
		if n.hits < required && (window == nil || window.screen == nil) {
			continue
		}
		// Even with perfect alignment, a contrast needs minHits joint
		// positives and another minHits observations on control rows.
		// Partial arrays can provide hits but never misses.
		w := weights[f]
		misses := n.misses
		if !f.Boolean {
			column, blanks := complete[columnKey{f.Path, f.ItemPath}], empty[f.Path]
			misses = column.total + blanks.total - n.completeHits
			if priority != nil {
				w.negative.add(column.cohorts)
				w.negative.add(blanks.cohorts)
			}
		}
		if window != nil && window.screen != nil {
			// Retain complete array misses for the post-ranking pass, even
			// for predicates that pass the initial count thresholds.
			if !f.Boolean {
				n.misses = misses
				counts[f] = n
			}
			if !window.screen.record(f, n.hits, misses, required, minHits) {
				continue
			}
		} else if misses == 0 || n.hits-minHits+misses < minHits {
			continue
		}
		if priority != nil {
			if !w.retainEligibleSides(minHits) {
				continue
			}
			weights[f] = w
		}
		add(outcomeName(f), n.hits, f)
	}
	// Bound the extra scan even when most eligible fields were absent
	// from all changed cases and needed no masks.
	if len(ranked) == 0 || len(out) < 2 || words-1 > v.MaxDistinct/len(out) {
		short, err := rankArrayTerms(ctx, out, v.Limit, weights)
		if err == nil && window != nil && window.track != nil {
			// rankArrayTerms sorts out in place before truncation. If the
			// tracked field is shortlisted, the first runner-up, not the
			// tracked field itself, can take its slot.
			p := window.track
			p.HitFloor = required
			remaining := v.Limit
			for _, term := range out {
				if term.Feature == p.Feature {
					continue
				}
				remaining--
				if remaining == 0 {
					p.HitFloor = cutoffHits(p.Feature, required, term)
					break
				}
			}
		}
		if err != nil || window == nil || window.screen == nil || window.screen.Considered == len(short) {
			return short, err
		}
		// Include eligible predicates just outside the vocabulary. A zero
		// deficit against the last slot means the predicate is already in
		// the shortlist, including the exact tie at its boundary.
		screen := window.screen
		viable := OutcomeScreen{DiscoveryCases: screen.DiscoveryCases}
		unreachable := OutcomeScreen{DiscoveryCases: screen.DiscoveryCases}
		for f, n := range counts {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			floor := required
			if len(short) == v.Limit {
				floor = cutoffHits(f, required, short[len(short)-1])
			}
			need, _, _ := outcomeNeed(n.hits, n.misses, floor, minHits)
			if need == 0 {
				continue
			}
			if need <= uint64(screen.DiscoveryCases-n.hits-n.misses) {
				viable.record(f, n.hits, n.misses, floor, minHits)
			} else {
				unreachable.record(f, n.hits, n.misses, floor, minHits)
			}
		}
		best := viable.Closest
		if best == nil {
			best = unreachable.Closest
		}
		if best == nil {
			return nil, belief.ErrInvalid
		}
		// Keep the initial screening deficit distinct from the cost of
		// entering the vocabulary. An eligible runner-up has zero deficit.
		screen.ShortlistCost = best.MinAdditional
		screen.ShortlistMinHits = best.MinHits
		best.MinAdditional, best.MinHits, best.MinMisses = outcomeNeed(best.Hits, best.Misses, required, minHits)
		best.MinNewCases = best.MinAdditional - min(best.MinAdditional, uint64(best.Unknown))
		screen.Closest = best
		return short, nil
	}
	out, err = rankArrayTerms(ctx, out, len(out), weights)
	if err != nil {
		return nil, err
	}
	values := func(f Feature, word int) (uint64, uint64) {
		n := counts[f]
		yes := n.positive.at(word)
		if f.Boolean {
			return yes, n.negative.at(word)
		}
		known := knownRows[columnKey{f.Path, f.ItemPath}].at(word) | emptyRows[f.Path].at(word)
		return yes, known &^ yes
	}
	// Keep the frequency shortlist if any of its oppositions could be
	// new. Otherwise try one pair involving a field beyond the limit.
	short := out[:min(len(out), v.Limit)]
	if err := window.collect(ctx, s, domain, source, short, words, values); err != nil {
		return nil, err
	}
	if len(window.opposed) != 0 || len(short) == len(out) {
		return slices.Clone(short), nil
	}
	alternative, err := retainOpposition(ctx, out, v.Limit, words, values)
	if err != nil {
		return nil, err
	}
	if alternative != nil {
		if err := window.collect(ctx, s, domain, source, alternative, words, values); err != nil {
			return nil, err
		}
		if len(window.opposed) != 0 {
			return alternative, nil
		}
	}
	return slices.Clone(short), nil
}

func (window *targetWindow) collect(ctx context.Context, s *evidence.Snapshot, domain, source string, out []TextTerm, words int, values func(Feature, int) (uint64, uint64)) error {
	// With unchanged trigger input, a current opposition can only be
	// new if at least one of its observed endpoints changed. Compare
	// under the selected definitions, not the old vocabulary. Appended
	// rows and possible trigger activations need no old payload read.
	before, after := window.prior.Sources(), s.Sources()
	var decoder belief.Miner
	potential := func(key string, w int, bit uint64) (bool, error) {
		old, aligned := before[domain].Lookup(key)
		now, _ := after[domain].Lookup(key)
		pin, known := before[source].Lookup(key)
		if !aligned || !known || old.PayloadHash != now.PayloadHash {
			return true, nil
		}
		if decoder.Decode == nil {
			m, err := ContextSchema{}.withTerms(source, out).Miner()
			if err != nil {
				return false, err
			}
			decoder = m
		}
		raw, err := window.prior.Resolve(pin)
		if err != nil {
			return false, err
		}
		fields, err := decoder.Decode(source, raw)
		if err != nil {
			return false, err
		}
		for _, term := range out {
			pos, neg := values(term.Feature, w)
			if pos&bit != 0 && fields[term.Text] != "true" || neg&bit != 0 && fields[term.Text] != "false" {
				return true, nil
			}
		}
		return false, nil
	}
	// Reuse the masks of the fields that survived selection. A positive
	// and a negative must be observed on the very same discovery row.
	for w := range words {
		if err := ctx.Err(); err != nil {
			return err
		}
		var yes, no uint64
		for _, term := range out {
			pos, neg := values(term.Feature, w)
			yes |= pos
			no |= neg
		}
		for mask := yes & no; mask != 0; mask &= mask - 1 {
			if err := ctx.Err(); err != nil {
				return err
			}
			i := bits.TrailingZeros64(mask)
			key := window.ranked[w*64+i]
			ok, err := potential(key, w, 1<<i)
			if err != nil {
				return err
			}
			if ok {
				window.opposed = append(window.opposed, key)
			}
		}
	}
	return nil
}

type rowMask []uint64

func (m rowMask) at(word int) uint64 {
	if m == nil {
		return 0
	}
	return m[word]
}

// Respect global frequency order across blocks. Skip the already tested prefix,
// stop at the first new field opposed by any earlier one, then find the earliest such partner across
// all blocks. Bits in different words never identify the same case.
func retainOpposition(ctx context.Context, out []TextTerm, limit, words int, values func(Feature, int) (uint64, uint64)) ([]TextTerm, error) {
	yes, no := make(rowMask, words), make(rowMask, words)
	opposed := func(f Feature, eligible bool) bool {
		for w := range words {
			pos, neg := values(f, w)
			if eligible && (pos&no[w] != 0 || neg&yes[w] != 0) {
				return true
			}
			yes[w] |= pos
			no[w] |= neg
		}
		return false
	}
	for i, t := range out {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !opposed(t.Feature, i >= limit) {
			continue
		}
		for j, earlier := range out[:i] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			for w := range words {
				a, b := values(earlier.Feature, w)
				pos, neg := values(t.Feature, w)
				if a&neg == 0 && b&pos == 0 {
					continue
				}
				pair := slices.Clone(out[:limit])
				if j >= limit-1 {
					pair[limit-2] = earlier
				}
				pair[limit-1] = t
				return pair, nil
			}
		}
		break
	}
	return nil, nil
}

func exploreArrays(ctx context.Context, s *evidence.Snapshot, domain, source string, changed map[string]bool, keepBool bool, visit func(string, arraySelection, map[string]Scalar) error) error {
	return belief.Explore(ctx, s, domain, func(c *belief.Case) error {
		if changed != nil && !changed[c.Key()] {
			return nil
		}
		data, ok := c.Payload(source)
		if !ok || !utf8.Valid(data) {
			return nil
		}
		if !json.Valid(data) {
			return belief.ErrInvalid
		}
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		lists := arraySelection{booleans: keepBool, all: true, paths: map[string]*arrayFields{}}
		fields := map[string]Scalar{}
		if err := walkFields(d, "value", fields, 0, keepBool, &lists); err != nil {
			return err
		}
		return visit(c.Key(), lists, fields)
	})
}

// Generated targets start with / or [. Ignore prefixes added solely
// to avoid an archived alias. Never normalize user-defined field names.
func inferredTargetName(name string) string {
	return strings.TrimLeft(name, "#")
}

func rankArrayTerms(ctx context.Context, out []TextTerm, limit int, weights map[Feature]featurePriority) ([]TextTerm, error) {
	slices.SortFunc(out, func(a, b TextTerm) int {
		if weights != nil {
			x, y := weights[a.Feature], weights[b.Feature]
			if order := cmp.Or(
				cmp.Compare(y.bestGain(), x.bestGain()),
				cmp.Compare(y.gainContrast, x.gainContrast),
				cmp.Compare(y.gainSupport(), x.gainSupport()),
				cmp.Compare(y.failures, x.failures),
				cmp.Compare(y.supporting, x.supporting),
			); order != 0 {
				return order
			}
			a.Text, b.Text = inferredTargetName(a.Text), inferredTargetName(b.Text)
		}
		return cmp.Or(cmp.Compare(b.Documents, a.Documents), strings.Compare(a.Text, b.Text))
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(out) > limit {
		out = slices.Clone(out[:limit])
	}
	return out, nil
}
