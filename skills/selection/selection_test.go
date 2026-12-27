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
