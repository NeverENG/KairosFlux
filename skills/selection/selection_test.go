package selection

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func TestHTTPRefreshAndRetraction(t *testing.T) {
	ctx := context.Background()
	index, err := semantic.KV().Index("profiles")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: index.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	archive, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	put := func(k, v string) {
		if _, err := db.PutVersioned(k, []byte(v), 1, "test", 1); err != nil {
			t.Fatal(err)
		}
	}
	put("p:0", `{"ref":"M0"}`)
	watch, err := index.Watch(db, semantic.Filter{Contains: []string{"M0"}})
	if err != nil {
		t.Fatal(err)
	}
	scope := evidence.Scope{Name: "membership", Until: 10}
	skill, err := Skill(watch, archive, scope, 1)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := a2a.NewHandler("http://localhost", "profiles", "selected evidence", skill)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()
	read := func() *evidence.Snapshot {
		s, err := Refresh(ctx, srv.Client(), srv.URL, archive, scope, "profiles")
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	a := read()
	if read().ID() != a.ID() {
		t.Fatal("unstable snapshot")
	}
	if _, err := Refresh(ctx, srv.Client(), srv.URL, archive, evidence.Scope{Name: "other", Until: 10}, "profiles"); err == nil {
		t.Fatal("scope substitution")
	}
	put("p:1", `{"ref":"M0"}`)
	raw, _ := json.Marshal(request{scope})
	if _, err := skill.Run(ctx, raw); !errors.Is(err, ErrTooManyRows) {
		t.Fatal(err)
	}
	if got, err := Refresh(ctx, srv.Client(), srv.URL, archive, scope, "profiles"); err != ErrTooManyRows || got != nil {
		t.Fatal("expected a typed rejection without a snapshot", got, err)
	}
	if old, err := evidence.Open(ctx, archive, a.ID()); err != nil || old.ID() != a.ID() {
		t.Fatal("lost published snapshot on overflow", err)
	}
	put("p:0", `{"ref":"M1"}`)
	b := read()
	delta, err := a.Diff(b)
	if err != nil || len(delta.Changes) != 2 || delta.Changes[0].Before.Key != "p:0" || delta.Changes[1].After.Key != "p:1" {
		t.Fatal(err, delta)
	}
	old, err := evidence.Open(ctx, archive, a.ID())
	if err != nil {
		t.Fatal(err)
	}
	payload, err := old.Resolve(delta.Changes[0].Before)
	if err != nil || string(payload) != `{"ref":"M0"}` {
		t.Fatal(err, string(payload))
	}

	// A closed source cannot certify freshness, even on a warm cache hit.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := Refresh(ctx, srv.Client(), srv.URL, archive, scope, "profiles"); err == nil || got != nil {
		t.Fatal("returned a fresh receipt from a closed source", got, err)
	}
	archived, err := evidence.Open(ctx, archive, b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if v, err := archived.Resolve(delta.Changes[1].After); err != nil || string(v) != `{"ref":"M0"}` {
		t.Fatal("lost independent historical evidence", string(v), err)
	}
}

// Keep the same key and matching token while changing the supporting version.
// A response may overlap a commit, but cannot predate an acknowledged write.
func TestRefreshConcurrentRevisions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	idx, err := semantic.KV().Index("profiles")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	archive, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	watch, err := idx.Watch(db, semantic.Filter{Contains: []string{"M0"}})
	if err != nil {
		t.Fatal(err)
	}
	scope := evidence.Scope{Name: "mixed", Until: 100}
	skill, err := Skill(watch, archive, scope, 1)
	if err != nil {
		t.Fatal(err)
	}
	h, err := a2a.NewHandler("http://localhost", "mix", "test", skill)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	var committed atomic.Uint64
	payload := func(n uint64) string { return fmt.Sprintf(`{"ref":"M0","revision":%d}`, n) }
	write := func(n uint64) {
		seq, err := db.PutVersioned("p:0", []byte(payload(n)), int64(n), "test", 1)
		if err != nil || seq != n {
			t.Errorf("commit %d got %d %v", n, seq, err)
			return
		}
		committed.Store(n)
	}
	read := func() {
		minSeq := committed.Load()
		s, err := Refresh(ctx, srv.Client(), srv.URL, archive, scope, "profiles")
		if err != nil {
			t.Error(err)
			return
		}
		pin, ok := s.Sources()["profiles"].Lookup("p:0")
		if !ok || pin.Seq < minSeq {
			t.Errorf("stale %v after %d", pin, minSeq)
			return
		}
		v, err := s.Resolve(pin)
		if err != nil || string(v) != payload(pin.Seq) {
			t.Errorf("mixed payload at %d: %s %v", pin.Seq, v, err)
		}
	}
	write(1)
	for round := range 16 {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 38 {
			wg.Go(func() { <-start; read() })
		}
		wg.Go(func() { <-start; write(uint64(2*round + 2)); write(uint64(2*round + 3)) })
		close(start)
		wg.Wait()
		if t.Failed() {
			return
		}
	}
	read()
}

// Hold admitted requests before publication. Every client must either reach
// the barrier or observe overload before the database is allowed to proceed.
func TestRefreshBurst(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	idx, err := semantic.KV().Index("profiles")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	archive, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if _, err := db.PutVersioned("p:0", []byte(`{"ref":"M0"}`), 1, "test", 1); err != nil {
		t.Fatal(err)
	}
	watch, err := idx.Watch(db, semantic.Filter{Contains: []string{"M0"}})
	if err != nil {
		t.Fatal(err)
	}
	scope := evidence.Scope{Name: "burst", Until: 10}
	const clients = 64
	for _, budget := range []int{0, 8} {
		t.Run(fmt.Sprintf("limit=%d", budget), func(t *testing.T) {
			skill, err := Skill(watch, archive, scope, 1)
			if err != nil {
				t.Fatal(err)
			}
			run := skill.Run
			release := make(chan struct{})
			admitted := make(chan struct{}, clients)
			skill.Run = func(ctx context.Context, input json.RawMessage) (any, error) {
				admitted <- struct{}{}
				select {
				case <-release:
					return run(ctx, input)
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			want := clients
			if budget > 0 {
				want = budget
				skill, err = a2a.Limit(skill, budget)
				if err != nil {
					t.Fatal(err)
				}
			}
			h, err := a2a.NewHandler("http://localhost", "profiles", "test", skill)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(h)
			defer srv.Close()
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			read := func() (*evidence.Snapshot, error) {
				return Refresh(ctx, srv.Client(), srv.URL, archive, scope, "profiles")
			}
			rejected := make(chan error, clients)
			ids := make(chan string, clients)
			for range clients {
				go func() {
					s, err := read()
					if err != nil {
						rejected <- err
						return
					}
					ids <- s.ID()
				}()
			}
			count := 0
			for range clients {
				select {
				case <-admitted:
					count++
				case err := <-rejected:
					if !errors.Is(err, a2a.ErrBusy) {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			unblock()
			if count != want {
				t.Fatalf("admitted %d, want %d", count, want)
			}
			var id string
			for range count {
				select {
				case got := <-ids:
					if got == "" || id != "" && got != id {
						t.Fatal("inconsistent snapshot", got, id)
					}
					id = got
				case err := <-rejected:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if next, err := read(); err != nil || next.ID() != id {
				t.Fatal("failed to recover", err)
			}
			t.Logf("admitted=%d rejected=%d verified=%d recovered=true", count, clients-count, count)
		})
	}
}
