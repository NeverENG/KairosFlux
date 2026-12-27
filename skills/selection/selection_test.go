package selection

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"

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
