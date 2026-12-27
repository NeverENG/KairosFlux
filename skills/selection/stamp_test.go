package selection

import (
	"encoding/json"
	"errors"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

type interruptedArchive struct {
	evidence.Archive
	reject bool
}

var errArchiveOffline = errors.New("archive offline")

func (a *interruptedArchive) PutVersionedIf(key string, n uint64, raw []byte, ts int64, src string, schema uint32) (uint64, bool, error) {
	if a.reject {
		return 0, false, errArchiveOffline
	}
	return a.Archive.PutVersionedIf(key, n, raw, ts, src, schema)
}

func TestWatchStampPublication(t *testing.T) {
	ctx := t.Context()
	idx, err := semantic.KV().Index("events")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dest, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer dest.Close()
	a := &interruptedArchive{Archive: dest}
	w, err := idx.Watch(db, semantic.Filter{Contains: []string{"M0"}})
	if err != nil {
		t.Fatal(err)
	}
	scope := evidence.Scope{Name: "membership", Until: 10}
	skill, err := Skill(w, a, scope, 1)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(request{scope})
	check := func(seq uint64) string {
		t.Helper()
		reply, err := skill.Run(ctx, raw)
		if err != nil {
			t.Fatal(err)
		}
		id := reply.(receipt).Snapshot
		snap, err := evidence.Open(ctx, a, id)
		if err != nil {
			t.Fatal(err)
		}
		pin, ok := snap.Sources()["events"].Lookup("p")
		if ok != (seq != 0) || pin.Seq != seq {
			t.Fatal("wrong committed cut", seq, pin)
		}
		return id
	}
	check(0)
	for j := 1; j <= 2; j++ {
		if _, err := db.PutVersioned("p", []byte(`{"ref":"M0"}`), int64(j), "test", 1); err != nil {
			t.Fatal(err)
		}
		// Same payload with a new sequence. A different subscriber refreshes first.
		src, mark, _, err := w.ReadSince(ctx, "peer", 1, semantic.WatchStamp{})
		if err != nil || len(src.Refs) != 1 {
			t.Fatal(err)
		}
		moved, next, _, err := w.ReadSince(ctx, "other", 1, mark)
		if err != nil || mark.Same(next) || moved.Position != "other" || len(moved.Refs) != 1 {
			t.Fatal("position change", err)
		}
		a.reject = true
		if r, err := skill.Run(ctx, raw); r != nil || !errors.Is(err, errArchiveOffline) {
			t.Fatal("failed publish", r, err)
		}
		a.reject = false
		if check(uint64(j)) != check(uint64(j)) {
			t.Fatal("unstable retry")
		}
	}
	if _, err := db.PutVersioned("p", []byte(`{"ref":"M1"}`), 3, "test", 1); err != nil {
		t.Fatal(err)
	}
	check(0)
}
