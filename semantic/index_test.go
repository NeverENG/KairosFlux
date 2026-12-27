package semantic_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func TestIndexEvidenceAndReplay(t *testing.T) {
	ctx := context.Background()
	index, err := semantic.KV().Index("events")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	open := func(path string, projection storage.Projection) *kf.Engine {
		db, err := kf.NewEmbedded(kf.Options{DataDir: path, Projection: projection})
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open(dir, index.Projection())
	defer func() { db.Close() }()
	archive := open(t.TempDir(), storage.Projection{})
	defer archive.Close()
	put := func(k, v string) {
		if _, err := db.PutVersioned(k, []byte(v), 10, "agent", 1); err != nil {
			t.Fatal(err)
		}
	}
	put("event:0", `{"ref":{"a":9007199254740993},"tag":"blue"}`)
	put("event:1", `{"ref":{"a":"001"},"tag":"blue"}`)
	put("other:0", `{"ref":{"a":"9007199254740993"},"tag":"blue"}`)
	filter := semantic.Filter{Template: "event:*", Contains: []string{"9007199254740993"}, Equal: map[string]string{"value/tag": "blue"}}
	selectAt := func(pos string, n int) evidence.Source {
		t.Helper()
		src, _, err := index.Select(ctx, db, pos, filter)
		if err != nil || src.Complete || len(src.Refs) != n {
			t.Fatal(err, src)
		}
		return src
	}
	watch, err := index.Watch(db, filter)
	if err != nil {
		t.Fatal(err)
	}
	src, _, err := watch.Read(ctx, "1")
	if err != nil || len(src.Refs) != 1 {
		t.Fatal(err, src)
	}
	pin := src.Refs[0]
	if pin.Key != "event:0" {
		t.Fatal(pin)
	}
	old, err := evidence.Capture(ctx, archive, evidence.Scope{Name: "blue", Until: 30}, src)
	if err != nil {
		t.Fatal(err)
	}
	put("event:0", `{"tag":"red"}`)
	delta, _, err := watch.Read(ctx, "2")
	if err != nil || len(delta.Refs) != 0 {
		t.Fatal(err, delta)
	}
	next, err := old.Advance(ctx, archive, delta)
	if err != nil {
		t.Fatal(err)
	}
	d, err := old.Diff(next)
	if err != nil || len(d.Changes) != 1 || d.Changes[0].Before != pin || d.Changes[0].After.Key != "" {
		t.Fatal(d, err)
	}
	db.Close()
	db = open(dir, index.Projection())
	selectAt("3", 0)
	if _, err := old.Resolve(pin); err != nil {
		t.Fatal(err)
	}
	filter = semantic.Filter{Equal: map[string]string{"value/ref/a": "001"}}
	if selectAt("4", 1).Refs[0].Key != "event:1" {
		t.Fatal("lost leading zero")
	}
	wrong, _ := semantic.KV().Index("other")
	if _, _, err := wrong.Select(ctx, db, "4", filter); !errors.Is(err, storage.ErrProjection) {
		t.Fatal(err)
	}
}

func TestIndexAfterTornWALRestart(t *testing.T) {
	idx, err := semantic.KV().Index("events")
	if err != nil {
		t.Fatal(err)
	}
	opts := kf.Options{DataDir: t.TempDir(), Projection: idx.Projection()}
	open := func() *kf.Engine {
		t.Helper()
		db, err := kf.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	write := func(want uint64, payload string) {
		t.Helper()
		db := open()
		defer db.Close()
		if seq, err := db.PutVersioned("event:1", []byte(payload), 1, "test", 1); err != nil || seq != want {
			t.Fatal(seq, err)
		}
	}
	write(1, `{"tag":"old"}`)
	f, err := os.OpenFile(filepath.Join(opts.DataDir, "wal.log"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write([]byte{storage.WALOpPut, 0, 0, 0, 1, 0, 0, 0, 12, 'k', 'v'})
	if closeErr := f.Close(); err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	write(2, `{"tag":"new"}`)
	db := open()
	defer db.Close()
	for _, term := range []string{"old", "new"} {
		src, _, err := idx.Select(t.Context(), db, "after", semantic.Filter{Contains: []string{term}})
		if err != nil || term == "old" && len(src.Refs) != 0 || term == "new" && (len(src.Refs) != 1 || src.Refs[0].Seq != 2) {
			t.Fatal(term, src.Refs, err)
		}
	}
	if old, ok, err := db.GetVersion("event:1", 1); err != nil || !ok || string(old.Payload) != `{"tag":"old"}` {
		t.Fatal(old, ok, err)
	}
}
