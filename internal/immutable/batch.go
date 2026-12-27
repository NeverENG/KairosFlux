package immutable

import (
	"context"
	"sync"
)

// BatchSize bounds both the staging array and per-call parallelism.
const BatchSize = 16

// Record describes one independent create-only write. Publication records
// that refer to these writes must wait for PutAll to succeed.
type Record struct {
	Key, Hash string
	Data      []byte
}

// PutAll lets concurrency-safe stores group independent writes at their WAL.
// Other archives retain serial calls in input order. A failed group may leave
// reusable immutable records, but no work continues after return.
func PutAll(ctx context.Context, a Archive, source string, records []Record) error {
	width := 1
	if c, ok := a.(interface{ ArchiveConcurrency() int }); ok && len(records) > 1 {
		width = min(BatchSize, max(1, c.ArchiveConcurrency()))
	}
	for len(records) > 0 {
		n := min(len(records), width)
		group := records[:n]
		records = records[n:]
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(group) == 1 {
			r := group[0]
			if err := Put(a, r.Key, r.Hash, r.Data, source); err != nil {
				return err
			}
			continue
		}
		errs := make([]error, len(group))
		var wg sync.WaitGroup
		for i, r := range group {
			wg.Go(func() {
				if err := ctx.Err(); err != nil {
					errs[i] = err
					return
				}
				errs[i] = Put(a, r.Key, r.Hash, r.Data, source)
			})
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}
