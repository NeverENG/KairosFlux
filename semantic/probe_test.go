package semantic

import (
	"context"
	"fmt"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/internal/pagepool"
)

type bufferedProbe struct {
	*meteredArchive
	h pagepool.Handle
}

func (a *bufferedProbe) SemanticPages() pagepool.Handle { return a.h }
func agentProbe(db *kf.Engine, id string, e Endpoint, mode string) (probeFunc, func() string) {
	a := &bufferedProbe{&meteredArchive{Engine: db}, pagepool.Handle{Pool: pagepool.New(4 << 20), Scope: "bench"}}
	f := serialAgent(a, id, e)
	if mode == "batch" {
		f = func(ctx context.Context, tokens []string) ([]int, error) {
			v, ok, err := KV().TermCounts(ctx, a, id, "cut", e, tokens)
			if !ok && err == nil {
				err = fmt.Errorf("missing column")
			}
			return v, err
		}
	}
	// Same shared descriptors and pages, without adaptive execution.
	if mode == "serial" {
		f = func(ctx context.Context, tokens []string) ([]int, error) {
			q := newProbe(a)
			c, err := KV().lookupColumn(ctx, &q, id, "cut", e)
			if err != nil || c == nil {
				return nil, fmt.Errorf("column: %v", err)
			}
			v := make([]int, len(tokens))
			for i, k := range tokens {
				if !valid(k) {
					return nil, fmt.Errorf("bad token")
				}
				v[i], err = q.lookup(ctx, c, k)
				if err != nil {
					return nil, err
				}
			}
			return v, nil
		}
	}
	return f, func() string {
		s := a.h.Pool.Stats()
		if s.Resident > s.Budget || s.Protected > s.Resident || int64(s.Loads) != a.reads.Load() {
			panic(fmt.Sprintf("inconsistent charges %+v", s))
		}
		return fmt.Sprintf("reads=%d %+v", a.reads.Load(), s)
	}
}
