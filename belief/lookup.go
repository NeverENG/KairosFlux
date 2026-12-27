package belief

import (
	"context"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Operator supports aligned programs and snapshot-local secondary indexes.
type Operator interface {
	bind(Hypothesis) (Program, *IndexSpec, error)
}

func (p Program) bind(Hypothesis) (Program, *IndexSpec, error) { return p, nil, nil }

type IndexedProgram struct {
	Program
	Index func(Hypothesis) (IndexSpec, error)
}

func (p IndexedProgram) bind(h Hypothesis) (Program, *IndexSpec, error) {
	if p.Index == nil {
		return Program{}, nil, ErrInvalid
	}
	h.Parameters = slices.Clone(h.Parameters)
	spec, err := p.Index(h)
	return p.Program, &spec, err
}

// IndexSpec extracts one canonical value per eligible target record. An
// empty token in an eligible record means the index cannot prove absence.
type IndexSpec struct {
	Source  string
	Extract func(key string, payload []byte) (token string, eligible bool, err error)
}

type lookup struct {
	spec     IndexSpec
	complete bool
	gaps     int
	tokens   map[string]string          // target key -> digest; empty digest is a gap
	buckets  map[string][]string        // digest -> sorted target keys
	readers  map[string]map[string]bool // digest -> probing cases, including misses
}

func (idx *lookup) exhaustive() bool { return idx.complete && idx.gaps == 0 }

func (idx *lookup) add(s *evidence.Snapshot, pin evidence.Ref) error {
	data, err := s.Resolve(pin)
	if err != nil {
		return err
	}
	token, eligible, err := idx.spec.Extract(pin.Key, data)
	if err != nil || !eligible {
		return err
	}
	if token == "" {
		idx.tokens[pin.Key] = ""
		idx.gaps++
		return nil
	}
	digest := temporal.HashPayload([]byte(token))
	idx.tokens[pin.Key] = digest
	keys := idx.buckets[digest]
	// Preserve backing arrays shared with prior revisions.
	if idx.readers != nil {
		keys = slices.Clip(keys)
	}
	i, _ := slices.BinarySearch(keys, pin.Key)
	idx.buckets[digest] = slices.Insert(keys, i, pin.Key)
	return nil
}

func buildIndex(ctx context.Context, s *evidence.Snapshot, spec *IndexSpec) (*lookup, error) {
	if spec == nil {
		return nil, nil
	}
	source, ok := s.Sources()[spec.Source]
	if !ok || spec.Extract == nil {
		return nil, ErrInvalid
	}
	idx := &lookup{spec: *spec, complete: source.Complete(), tokens: map[string]string{}, buckets: map[string][]string{}}
	for _, k := range source.Keys() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pin, _ := source.Lookup(k)
		if err := idx.add(s, pin); err != nil {
			return nil, err
		}
	}
	return idx, nil
}

// Unique tests exact cardinality. Two known matches suffice to refute
// uniqueness even in a partial cut. Empty buckets are dependencies too.
func (c *Case) Unique(token string) Verdict {
	if c.index == nil || token == "" || c.bucket != "" {
		c.invalid = true
		return Unknown
	}
	c.bucket = temporal.HashPayload([]byte(token))
	return c.index.verdict(c.bucket)
}
func (idx *lookup) verdict(bucket string) Verdict {
	n := len(idx.buckets[bucket])
	switch {
	case n > 1:
		return Contradicts
	case !idx.exhaustive():
		return Unknown
	case n == 0:
		return Contradicts
	default:
		return Supports
	}
}

// Match names the observed bucket without storing its raw identifier.
type Match struct {
	Source, Digest string
	Exhaustive     bool
	Count          int
}

func (idx *lookup) advance(ctx context.Context, s *evidence.Snapshot, d evidence.Delta, dirty map[string]bool) (*lookup, error) {
	if idx == nil {
		return nil, nil
	}
	next := *idx
	next.complete = s.Sources()[idx.spec.Source].Complete()
	changed := map[string]bool{}
	cloned := false
	for _, c := range d.Changes {
		if c.Before.Source != idx.spec.Source && c.After.Source != idx.spec.Source {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !cloned {
			next.tokens = maps.Clone(idx.tokens)
			next.buckets = maps.Clone(idx.buckets)
			cloned = true
		}
		if old, ok := next.tokens[c.Before.Key]; ok {
			delete(next.tokens, c.Before.Key)
			if old == "" {
				next.gaps--
			} else {
				keys := next.buckets[old]
				i, _ := slices.BinarySearch(keys, c.Before.Key)
				next.buckets[old] = slices.Delete(slices.Clone(keys), i, i+1)
				if len(keys) == 1 {
					delete(next.buckets, old)
				}
				changed[old] = true
			}
		}
		if c.After.Seq != 0 {
			if err := next.add(s, c.After); err != nil {
				return nil, err
			}
			if k := next.tokens[c.After.Key]; k != "" {
				changed[k] = true
			}
		}
	}
	coverage := idx.exhaustive() != next.exhaustive()
	if coverage {
		for bucket := range idx.readers {
			changed[bucket] = true
		}
	}
	for bucket := range changed {
		recheck := coverage || !slices.Equal(idx.buckets[bucket], next.buckets[bucket])
		for key := range idx.readers[bucket] {
			dirty[key] = dirty[key] || recheck
		}
	}
	return &next, nil
}

// NovelMatches counts distinct supported validation tokens absent from
// discovery. Repeated references to a familiar target contribute zero.
func (b *Belief) NovelMatches() int {
	tokens := map[string]uint8{}
	for key, t := range b.rec.Trials {
		if t.Bucket == "" {
			continue
		}
		if !ValidationKey(key) {
			tokens[t.Bucket] |= 1
		} else if t.Verdict == Supports {
			tokens[t.Bucket] |= 2
		}
	}
	n := 0
	for _, mask := range tokens {
		if mask == 2 {
			n++
		}
	}
	return n
}

// wire derives the inverse index from the verified case ledger. Buckets are
// copied only when a subject changes its probe, not on target-only edits.
func (idx *lookup) wire(before, after map[string]trial, r Impact) {
	if idx == nil {
		return
	}
	if idx.readers == nil {
		idx.readers = map[string]map[string]bool{}
		for key, t := range after {
			if t.Bucket == "" {
				continue
			}
			if idx.readers[t.Bucket] == nil {
				idx.readers[t.Bucket] = map[string]bool{}
			}
			idx.readers[t.Bucket][key] = true
		}
		return
	}
	copied := map[string]bool{}
	edit := func(bucket string) map[string]bool {
		if !copied[bucket] {
			if len(copied) == 0 {
				idx.readers = maps.Clone(idx.readers)
			}
			idx.readers[bucket] = maps.Clone(idx.readers[bucket])
			copied[bucket] = true
		}
		if idx.readers[bucket] == nil {
			idx.readers[bucket] = map[string]bool{}
		}
		return idx.readers[bucket]
	}
	for _, key := range slices.Concat(r.Checked, r.Removed) {
		a, b := before[key].Bucket, after[key].Bucket
		if a == b {
			continue
		}
		if a != "" {
			users := edit(a)
			delete(users, key)
			if len(users) == 0 {
				delete(idx.readers, a)
			}
		}
		if b != "" {
			edit(b)[key] = true
		}
	}
}
