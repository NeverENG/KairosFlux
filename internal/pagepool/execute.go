package pagepool

import (
	"context"
	"sync"
)

// Execute uses verified demand misses to choose a lookahead window.
// Probe the first two requests serially. Hot windows contract; cold
// windows overlap independent paths. No guessed address or detached I/O.
func (h Handle) Execute(ctx context.Context, n int, visit func(int) (miss bool, err error)) error {
	p := h.Pool
	width := 1
	cold := 0
	for start := 0; start < n; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if p == nil || n < 8 || width == 1 {
			miss, err := visit(start)
			if err != nil {
				return err
			}
			if miss {
				cold++
			} else {
				cold = 0
			}
			start++
			if cold >= 2 && n >= 8 && p != nil {
				width = 3
			}
			continue
		}
		size := min(n-start, width)
		var wg sync.WaitGroup
		var misses [5]bool
		var errs [5]error
		run := func(i int) { misses[i], errs[i] = visit(start + i) }
		scheduled := 0
	ahead:
		for i := 1; i < size && len(p.loads) < 8; i++ {
			select {
			case p.ahead <- struct{}{}:
				scheduled++
				p.prefetched.Add(1)
				wg.Go(func() { defer func() { <-p.ahead }(); run(i) })
			default:
				break ahead
			}
		}
		run(0)
		wg.Wait()
		cold = 0
		for i := 0; i <= scheduled; i++ {
			if errs[i] != nil {
				return errs[i]
			}
			if misses[i] {
				cold++
			}
		}
		start += 1 + scheduled
		if scheduled == 0 || cold*2 <= scheduled+1 {
			width = 1
			cold = 0
		} else {
			width = 5
		}
	}
	return ctx.Err()
}
