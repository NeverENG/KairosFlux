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
	tokens   map[string]string   // target key -> digest; empty digest is a gap
	buckets  map[string][]string // digest -> sorted target keys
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

func (idx *lookup) advance(ctx context.Context, s *evidence.Snapshot, d evidence.Delta, trials map[string]trial, dirty map[string]bool) (*lookup, error) {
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
			// Append to an unchanged bucket must not overwrite a sibling's backing array.
			for k, v := range next.buckets {
				next.buckets[k] = slices.Clip(v)
			}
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
	if coverage || len(changed) > 0 {
		for key, t := range trials {
			if t.Bucket == "" || !coverage && !changed[t.Bucket] {
				continue
			}
			dirty[key] = dirty[key] || coverage || !slices.Equal(idx.buckets[t.Bucket], next.buckets[t.Bucket])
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
