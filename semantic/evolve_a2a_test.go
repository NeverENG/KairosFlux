package semantic_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/skills/changes"
)

func TestAutonomousProfileDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	f, p, db := paymentPlan(t)
	reader := f.Bind(ctx, p.Bindings, p.Rules...)
	stores := replayCase{Dir: t.TempDir()}
	var offline atomic.Bool
	offline.Store(true)
	var retries atomic.Int32
	var accepted [2]atomic.Int32
	var boxes []changes.Inbox
	var targets []changes.Target
	for j, name := range []string{"reminders", "research"} {
		box := changes.Inbox{Store: stores.store(t, name, true), Subscription: name}
		boxes = append(boxes, box)
		pull, err := changes.Skill(reader, name, 128)
		if err != nil {
			t.Fatal(err)
		}
		h, err := a2a.NewHandler("http://localhost", name, "source", pull)
		if err != nil {
			t.Fatal(err)
		}
		pub := httptest.NewServer(h)
		defer pub.Close()
		notify, err := box.NotifySkill(pub.Client(), pub.URL, 128)
		if err != nil {
			t.Fatal(err)
		}
		recv, err := a2a.NewHandler("http://localhost", name, "consumer", notify)
		if err != nil {
			t.Fatal(err)
		}
		peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if j == 1 && offline.Load() {
				w.WriteHeader(503)
				return
			}
			result := httptest.NewRecorder()
			recv.ServeHTTP(result, r)
			if result.Code == 200 && accepted[j].Add(1) == 1 {
				// Drop the first successful reply, after durable receive and ACK.
				w.WriteHeader(503)
				return
			}
			for k, v := range result.Header() {
				w.Header()[k] = v
			}
			w.WriteHeader(result.Code)
			_, _ = w.Write(result.Body.Bytes())
		}))
		defer peer.Close()
		targets = append(targets, changes.Target{Subscription: name, Client: peer.Client(), URL: peer.URL, Retry: func(err error) {
			if retries.Add(1) <= 4 {
				t.Log(name, "retry", err)
			}
		}})
	}
	start := func() func() {
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- changes.Run(run, f, p, targets...) }()
		return func() {
			stop()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("run: %v", err)
			}
		}
	}
	await := func(j int, want uint64) {
		t.Helper()
		for {
			n, err := boxes[j].Head(ctx)
			if err != nil || n > want {
				t.Fatal(j, n, want, err)
			}
			if n == want && accepted[j].Load() >= 2 {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal("timeout", j, n, want)
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	write := func(value string) {
		t.Helper()
		if _, err := db.PutVersioned("txn/1", []byte(value), time.Now().UnixNano(), "billing", 1); err != nil {
			t.Fatal(err)
		}
	}
	func() {
		stop := start()
		defer stop()
		await(0, 2)
		begin := time.Now()
		for range 8 {
			write("reversed")
			write("paid")
		}
		await(0, 18)
		if n, err := boxes[1].Head(ctx); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		t.Logf("16 revisions to online inbox in %v, second peer offline", time.Since(begin))
	}()
	write("reversed")
	write("paid")
	offline.Store(false)
	stop := start()
	defer stop()
	for j, box := range boxes {
		await(j, 20)
		previous := ""
		for seq := uint64(1); seq <= 20; seq++ {
			c, _, err := box.Lookup(ctx, seq, "payer/0")
			if err != nil || c == nil {
				t.Fatal(seq, err)
			}
			want := profile.True
			if seq > 2 && seq%2 == 1 {
				want = profile.Unknown
			}
			if c.Value != want || c.Proof == "" || c.Proof == previous || seq > 2 && c.Withdrawn != previous || seq <= 2 && c.Withdrawn != "" {
				t.Fatalf("seq %d %+v previous %s", seq, c, previous)
			}
			previous = c.Proof
			if seq > 1 {
				other, _, err := box.Lookup(ctx, seq, "payer/1")
				if err != nil || other != nil {
					t.Fatal(seq, other, err)
				}
			}
		}
		t.Log(box.Subscription, "verified 20 publications, 18 superseded proofs")
	}
	if retries.Load() < 3 {
		t.Fatal("missing retries")
	}
}
