package semantic_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/changes"
)

type pageTransport struct {
	http.RoundTripper
	requests atomic.Int64
	after    func(int64)
}

func (p *pageTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	n := p.requests.Add(1)
	res, err := p.RoundTripper.RoundTrip(req)
	if err == nil && p.after != nil {
		p.after(n)
	}
	return res, err
}

func TestPagedAttribution(t *testing.T) {
	const total = 768
	ctx := t.Context()
	fx := prepareObjectDeliveries(t, 2, false, total/48)
	access, revoke := context.WithCancel(ctx)
	defer revoke()
	reader := fx.feed.BindRecent(access, fx.binding, fx.rules...)
	s := changesServer(t, reader, remoteSub, total)
	client := s.Client()
	if d, err := changes.Next(ctx, client, s.URL, remoteSub); d != nil || !errors.Is(err, a2a.ErrResultLimit) {
		t.Fatal("single response", err)
	}
	if d, err := changes.NextPaged(ctx, client, s.URL, remoteSub, total-1); d != nil || !errors.Is(err, a2a.ErrResultLimit) {
		t.Fatal("client cap", err)
	}
	limited := changesServer(t, reader, "small", total-1)
	if d, err := changes.NextPaged(ctx, limited.Client(), limited.URL, "small", total); d != nil || !errors.Is(err, a2a.ErrResultLimit) {
		t.Fatal("server cap", err)
	}
	prefix, count, err := reader.NextRange(ctx, remoteSub, 0, 64)
	if err != nil || count != total || len(prefix.Changed) != 64 {
		t.Fatal(count, err)
	}
	if ok, err := prefix.Ack(ctx); ok || err == nil {
		t.Fatal("partial acknowledgement")
	}
	type reply struct {
		Continue, Receipt string
		Batch             changes.Batch
	}
	page := func(token string) (reply, error) {
		var v reply
		err := a2a.Call(ctx, client, s.URL, changes.SkillID, map[string]string{"subscription": remoteSub, "action": "page", "continue": token}, &v)
		return v, err
	}
	part, err := page("")
	if err != nil || part.Continue == "" || part.Receipt != "" || len(part.Batch.Changes) != 256 {
		t.Fatal("first page", err)
	}
	var confirmed struct{ Advanced bool }
	if err := a2a.Call(ctx, client, s.URL, changes.SkillID, map[string]string{"subscription": remoteSub, "action": "ack", "receipt": part.Continue}, &confirmed); err != nil || confirmed.Advanced {
		t.Fatal("continuation confirmed a partial batch", err)
	}
	// Publication advances in the middle of a read. The head now looks
	// identical to version 1, but version 2 must not be skipped.
	for i := 2; i < 4; i++ {
		if ok, err := fx.feed.Publish(ctx, uint64(i), prefix.Tracker); !ok || err != nil {
			t.Fatal(i, ok, err)
		}
	}
	retry, err := page("")
	if err != nil || retry.Continue != part.Continue {
		t.Fatal("restart invalidated an existing page")
	}
	middle, err := page(part.Continue)
	if err != nil || middle.Batch.Sequence != 1 || middle.Receipt != "" || middle.Continue == "" {
		t.Fatal("mixed publication", err)
	}
	// Drop one response after the server generated it. No client delivery
	// should be exposed and the next attempt must still begin at sequence 1.
	lost := &http.Client{Transport: &dropPage{RoundTripper: client.Transport}}
	if d, err := changes.NextPaged(ctx, lost, s.URL, remoteSub, total); d != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("lost page", err)
	}
	interrupted, stop := context.WithCancel(ctx)
	defer stop()
	tr := &pageTransport{RoundTripper: client.Transport, after: func(n int64) {
		if n == 2 {
			stop()
		}
	}}
	if d, err := changes.NextPaged(interrupted, &http.Client{Transport: tr}, s.URL, remoteSub, total); d != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("cancel", err)
	}
	var original changes.Batch
	for i := uint64(1); i <= 4; i++ {
		d, err := changes.NextPaged(ctx, client, s.URL, remoteSub, total)
		if err != nil || d == nil || d.Sequence != i {
			t.Fatal(i, err)
		}
		if i == 1 {
			original = d.Batch
		}
		if i == 4 {
			if len(d.Changes) != 0 {
				t.Fatal("expected empty transition")
			}
		} else if err := checkPaged(d, original, total); err != nil {
			t.Fatal(err)
		}
		if ok, err := d.Ack(ctx); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if _, err := page(part.Continue); err == nil {
			t.Fatal("stale page accepted")
		}
	}
	if d, err := changes.NextPaged(ctx, client, s.URL, remoteSub, total); d != nil || err != nil {
		t.Fatal(d, err)
	}
	other := changesServer(t, reader, "revoked", total)
	transport := &pageTransport{RoundTripper: other.Client().Transport, after: func(n int64) {
		if n == 1 {
			revoke()
		}
	}}
	if d, err := changes.NextPaged(ctx, &http.Client{Transport: transport}, other.URL, "revoked", total); d != nil || err == nil {
		t.Fatal("revocation", err)
	}
}

type dropPage struct {
	http.RoundTripper
	calls int
}

func (p *dropPage) RoundTrip(req *http.Request) (*http.Response, error) {
	p.calls++
	if p.calls == 2 {
		return loseConfirmation{p.RoundTripper}.RoundTrip(req)
	}
	return p.RoundTripper.RoundTrip(req)
}

func checkPaged(d *changes.Delivery, original changes.Batch, total int) error {
	if len(d.Changes) != total || len(original.Changes) != total {
		return errors.New("incomplete batch")
	}
	if d.Sequence%2 == 1 && (original.Checkpoint != d.Checkpoint || !slices.Equal(original.Changes, d.Changes)) {
		return errors.New("different restoration")
	}
	for i, c := range d.Changes {
		prev := original.Changes[i]
		if prev.State != semantic.Corroborated || prev.Proof == "" || c.Alias != prev.Alias {
			return fmt.Errorf("alias %d", i)
		}
		if d.Sequence%2 == 0 && (c.State != semantic.Pending || c.Withdrawn != prev.Proof || c.Proof != "") {
			return fmt.Errorf("withdrawal %d", i)
		}
	}
	return nil
}

// Each consumer reads 3 complete transitions (A -> B -> A) and confirms
// only after checking every alias. No business side effects in the timer.
func BenchmarkPagedAttribution(b *testing.B) {
	const waves = 3
	for _, total := range []int{1536, 12288} {
		setup := prepareObjectDeliveries(b, waves, false, total/48)
		for _, n := range []int{1, 8} {
			b.Run(fmt.Sprintf("aliases=%d/consumers=%d", total, n), func(b *testing.B) {
				if b.N != 1 {
					b.Fatal("use -benchtime=1x")
				}
				reader := setup.feed.BindRecent(b.Context(), setup.binding, setup.rules...)
				lat := make([]time.Duration, n*waves)
				var wg sync.WaitGroup
				start := make(chan struct{})
				var requests atomic.Int64
				for j := range n {
					name := fmt.Sprintf("agent/%d/%d", n, j)
					s := changesServer(b, reader, name, total)
					tr := &pageTransport{RoundTripper: s.Client().Transport}
					client := &http.Client{Transport: tr, Timeout: 30 * time.Second}
					wg.Go(func() {
						var original changes.Batch
						<-start
						for i := range waves {
							begin := time.Now()
							d, err := changes.NextPaged(b.Context(), client, s.URL, name, total)
							if err != nil || d == nil || d.Sequence != uint64(i+1) {
								b.Error(name, i, err)
								return
							}
							if i == 0 {
								original = d.Batch
							}
							if err := checkPaged(d, original, total); err != nil {
								b.Error(name, i, err)
								return
							}
							if ok, err := d.Ack(b.Context()); !ok || err != nil {
								b.Error(ok, err)
								return
							}
							lat[j*waves+i] = time.Since(begin)
						}
						requests.Add(tr.requests.Load())
					})
				}
				setup.journal.reads.Store(0)
				b.ReportAllocs()
				b.ResetTimer()
				close(start)
				wg.Wait()
				b.StopTimer()
				slices.Sort(lat)
				b.ReportMetric(float64(setup.journal.reads.Load()), "manifests")
				b.ReportMetric(float64(requests.Load()), "requests")
				b.ReportMetric(float64(len(lat)*total)/b.Elapsed().Seconds(), "changes/s")
				for _, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(lat[(len(lat)*p-1)/100])/1e6, fmt.Sprintf("p%d-ms", p))
				}
			})
		}
	}
}
