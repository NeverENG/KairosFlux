package pagepool

import (
	"context"
	"sync"
	"sync/atomic"
)

// Execute keeps short and hot batches serial. Once two consecutive paths
// fault, let a bounded set of helpers pull work without window barriers.
func (h Handle) Execute(ctx context.Context, n int, visit func(int) (bool, error)) error {
	cold := false
	for i := 0; i < n; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		miss, err := visit(i)
		if err != nil {
			return err
		}
		if cold && miss && n >= 8 && n-i > 2 && h.Pool != nil && len(h.Pool.loads) < 8 {
			return h.Pool.drain(ctx, i+1, n, visit)
		}
		cold = miss
	}
	return ctx.Err()
}

// Each worker owns an error slot. All earlier indices were issued before
// a failure, so joining and choosing the lowest preserves input order.
func (p *Pool) drain(ctx context.Context, start, n int, visit func(int) (bool, error)) error {
	var next atomic.Int64
	next.Store(int64(start))
	var wg sync.WaitGroup
	var failures [5]struct {
		index int
		err   error
	}
	run := func(worker int) {
		hot := false
		for ctx.Err() == nil {
			i := int(next.Add(1) - 1)
			if i >= n {
				return
			}
			if worker != 0 {
				p.prefetched.Add(1)
			}
			miss, err := visit(i)
			if err != nil {
				failures[worker].index, failures[worker].err = i, err
				next.Store(int64(n))
				return
			}
			if worker != 0 && (hot && !miss || len(p.loads) >= 8) {
				return
			}
			hot = !miss
		}
	}
launch:
	for j := 1; j < min(len(failures), n-start); j++ {
		select {
		case p.ahead <- struct{}{}:
			wg.Go(func() { defer func() { <-p.ahead }(); run(j) })
		default:
			break launch
		}
	}
	run(0)
	wg.Wait()
	var result error
	for _, f := range failures {
		if f.err != nil && f.index < n {
			n, result = f.index, f.err
		}
	}
	if result != nil {
		return result
	}
	return ctx.Err()
}
