package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/fold"
	"github.com/ChronoBrew/KairosFlux/profile"
)

type splitArchive struct {
	snapshotStore
	split bool
}

func (a *splitArchive) PutVersionedIf(key string, seq uint64, data []byte, at int64, source string, schema uint32) (uint64, bool, error) {
	n, ok, err := a.TemporalStore.PutVersionedIf(key, seq, data, at, source, schema)
	if ok && !a.split && strings.HasPrefix(key, fold.Prefix) {
		a.storage.Flush()
		a.split = true
	}
	return n, ok, err
}

func TestPersistentSummaryCompaction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := &config.GlobalConfig{Mode: config.ModeStandalone, WALPath: filepath.Join(dir, "wal.log"), SSTablePath: dir, MaxCompactionSize: 2}
	open := func() snapshotStore {
		kv, err := NewKVServerWithConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return snapshotStore{kv, NewTemporalStore(kv)}
	}
	db := open()
	defer func() { db.Close() }()
	g := profile.Group{Subject: "a"}
	calls := 0
	def := profile.Definition{Revision: "ab/1", Steps: []string{"A", "B"}, Decode: func(b []byte) (profile.Event, error) {
		calls++
		e := profile.Event{Group: g, At: int64(b[0]), Kind: string(b[1])}
		if e.Kind == "?" {
			e.Kind = ""
			e.Unknown = true
		}
		return e, nil
	}}
	c := evidence.Cut{Name: "x", Position: "1", Complete: true}
	put := func(key string, b []byte) evidence.Ref {
		seq, err := db.PutVersioned(key, b, 1, "test", 1)
		if err != nil {
			t.Fatal(err)
		}
		return evidence.Pin(key, seq, b)
	}
	// Source key order is the reverse of business order.
	for _, item := range []string{"3B", "2?", "1A"} {
		c.Refs = append(c.Refs, put(string(item[1]), []byte(item)))
	}
	s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "s", Until: 100}, evidence.Source{Cut: c, Reader: db})
	if err != nil {
		t.Fatal(err)
	}
	x, err := profile.Build(s, def, 1)
	if err != nil {
		t.Fatal(err)
	}
	want := x.Result(g)
	if want.Value != profile.True || !want.Possible[1].Assumed {
		t.Fatal(want)
	}
	archive := &splitArchive{snapshotStore: db}
	id, err := x.Save(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	if !archive.split {
		t.Fatal("missing split")
	}
	check := func(hits, reads int) *profile.Index {
		t.Helper()
		y, stats, err := profile.Restore(ctx, db, id, s, def)
		if err != nil {
			t.Fatal(err)
		}
		if calls != 3 || stats.DerivedHits != hits || stats.LeafReads != reads || !reflect.DeepEqual(y.Result(g), want) {
			t.Fatalf("got %+v calls=%d result=%+v", stats, calls, y.Result(g))
		}
		t.Logf("hits=%d leaf reads=%d", stats.DerivedHits, stats.LeafReads)
		return y
	}
	check(0, 3)
	db.storage.Flush()
	db.storage.CompactSSTable(0)
	db.Checkpoint()
	check(1, 0)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	s, err = evidence.Open(ctx, db, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	y := check(1, 0)
	paths, err := filepath.Glob(filepath.Join(dir, "*_L1_*.sst.derived"))
	if err != nil || len(paths) != 1 {
		t.Fatal(paths, err)
	}
	if err := os.Truncate(paths[0], 38); err != nil {
		t.Fatal(err)
	}
	check(0, 3)
	bad := def
	bad.Revision = "ab/2"
	if _, _, err := profile.Restore(ctx, db, id, s, bad); !errors.Is(err, profile.ErrCoverage) {
		t.Fatal(err)
	}
	c.Position = "2"
	c.Refs[0] = put("B", []byte("3X"))
	next, err := s.Advance(ctx, db, evidence.Source{Cut: c, Reader: db})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := profile.Restore(ctx, db, id, next, def); !errors.Is(err, profile.ErrCoverage) {
		t.Fatal(err)
	}
	updated, report, err := y.Refresh(next)
	if err != nil || calls != 4 || report.Decoded != 1 || updated.Result(g).Value != profile.Unknown || !report.Groups[g].ProofInvalidated {
		t.Fatal(err, report, calls)
	}
}
