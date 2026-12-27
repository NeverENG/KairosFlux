package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Echo one small receipt over loopback. No storage or model work is timed.
func BenchmarkReceiptCall(b *testing.B) {
	type receipt struct {
		Sequence int    `json:"sequence"`
		Snapshot string `json:"snapshot"`
	}
	skill := Skill{ID: "receipt", Name: "receipt", Description: "test", Tags: []string{"test"}, Run: func(_ context.Context, raw json.RawMessage) (any, error) {
		var r receipt
		if json.Unmarshal(raw, &r) != nil {
			return nil, ErrInvalidInput
		}
		return r, nil
	}}
	h, err := NewHandler("http://localhost", "receipts", "test", skill)
	if err != nil {
		b.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	client, err := NewPooledClient(srv.Client().Transport.(*http.Transport), 8, 10*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	defer client.CloseIdleConnections()
	hash := strings.Repeat("ab", 32)
	for _, workers := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("clients=%d", workers), func(b *testing.B) {
			var wg sync.WaitGroup
			gate := make(chan struct{})
			samples := make([]time.Duration, b.N)
			ctx := b.Context()
			for w := range min(b.N, workers) {
				wg.Go(func() {
					<-gate
					for j := w; j < b.N; j += workers {
						r := receipt{j, hash}
						var got receipt
						start := time.Now()
						err := Call(ctx, client, srv.URL, skill.ID, r, &got)
						samples[j] = time.Since(start)
						if err != nil || got != r {
							b.Error(j, got, err)
							return
						}
					}
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			close(gate)
			wg.Wait()
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "req/s")
			slices.Sort(samples)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(samples[(len(samples)*p-1)/100])/1e3, fmt.Sprintf("p%d-us", p))
			}
		})
	}
}
