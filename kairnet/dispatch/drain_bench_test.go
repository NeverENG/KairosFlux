package dispatch

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

type timedDispatch struct {
	handler.Request
	start   time.Time
	elapsed time.Duration
}
type timedRouter struct{ handler.BaseRouter }

func (*timedRouter) Handle(r handler.Request) {
	req := r.(*timedDispatch)
	req.elapsed = time.Since(req.start)
}

// Preallocate decoded request shells to isolate the dispatcher.
func BenchmarkDispatchLatency(b *testing.B) {
	for _, clients := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			m := drainPool(8, 64, &timedRouter{})
			requests := make([]timedDispatch, b.N)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := range min(clients, b.N) {
				req := NewRequest(codec.NewMessage("read", nil), &drainConn{id: uint32(i)})
				wg.Go(func() {
					<-start
					for j := i; j < b.N; j += clients {
						r := &requests[j]
						r.Request = req
						r.start = time.Now()
						m.SendMsgToTaskQueue(r)
					}
				})
			}
			b.ResetTimer()
			close(start)
			wg.Wait()
			m.Stop()
			b.StopTimer()
			latencies := make([]time.Duration, b.N)
			for i := range requests {
				if requests[i].elapsed == 0 {
					b.Fatal("missing dispatch", i)
				}
				latencies[i] = requests[i].elapsed
			}
			slices.Sort(latencies)
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "frames/s")
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(latencies[(b.N*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
			}
		})
	}
}
