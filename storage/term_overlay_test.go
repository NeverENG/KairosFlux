package storage

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

// The observer has the immutable candidates and their disk anchors. Evict
// idle descriptors so any attempt to re-pin the files becomes observable.
func TestTermOverlayReuse(t *testing.T) {
	p := wordIndex()
	p.Anchor = func(k []byte) string { return "head/" + strings.SplitN(string(k), "/", 2)[0] }
	p.Visible = func(k, _, head []byte) (bool, error) { return string(k) == string(head), nil }
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p, MaxCompactionSize: 2})
	defer db.Close()
	put := func(k, v string) {
		t.Helper()
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	put("a/1", "match")
	put("head/a", "a/1")
	put("head/b", "b/1")
	db.Flush()
	cursor := db.TrackTerms(p.Revision, "match")
	check := func(want ...string) ProbeStats {
		t.Helper()
		rows, stats, err := cursor.Read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		for _, r := range rows {
			keys = append(keys, string(r.Key))
		}
		if !slices.Equal(keys, want) {
			t.Fatal(keys, want, stats)
		}
		return stats
	}
	check("a/1")
	path := db.sst.Metas()[0].Filepath
	db.sst.closeFile(path)
	open := func() bool {
		db.sst.fdMu.RLock()
		defer db.sst.fdMu.RUnlock()
		return db.sst.fdCache[path] != nil
	}
	put("a/2", "match")
	check("a/1")
	put("head/a", "a/2")
	if s := check("a/2"); s.ReusedResult || s.ReusedTables != 1 || open() {
		t.Fatal("reopened known anchor", s)
	}
	if err := db.Delete([]byte("head/a")); err != nil {
		t.Fatal(err)
	}
	check()
	put("head/a", "a/1")
	check("a/1")
	if open() {
		t.Fatal("lost reusable disk state")
	}
	// b was not previously a candidate. Its anchor exists only on disk.
	put("b/1", "match")
	if s := check("a/1", "b/1"); !open() || s.AnchorBlocks == 0 {
		t.Fatal("missing anchor lookup", s)
	}
	db.sst.closeFile(path)
	put("head/b", "b/2")
	check("a/1")
	if open() {
		t.Fatal("newly cached anchor not reused")
	}
	put("head/b", "b/1")
	if rows, _, err := cursor.ReadLimit(t.Context(), 1); rows != nil || !errors.Is(err, ErrRowLimit) {
		t.Fatal(rows, err)
	}
	check("a/1", "b/1")
	db.Flush()
	db.CompactSSTable(0)
	put("head/a", "a/2")
	if s := check("a/2", "b/1"); s.ReusedTables != 0 {
		t.Fatal("retired layout", s)
	}
}

// During the first pass the new candidate is visible only through a disk
// anchor that was not in the prefix. Change both memory and file layout
// before the retry. The fallback must discard the speculative hit entirely.
func TestTermOverlayRetry(t *testing.T) {
	p := wordIndex()
	var onAnchor func()
	p.Anchor = func(k []byte) string {
		if onAnchor != nil {
			fn := onAnchor
			onAnchor = nil
			fn()
		}
		return "head/" + string(k)
	}
	p.Visible = func(_, _, v []byte) (bool, error) { return string(v) == "live", nil }
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	put := func(key, value string) {
		if err := db.Put([]byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	put("head/a", "live")
	db.Flush()
	c := db.TrackTerms(p.Revision, "match")
	if rows, _, err := c.Read(t.Context()); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	put("a", "match")
	onAnchor = func() {
		put("a", "removed")
		put("head/b", "live")
		db.Flush()
		put("b", "match")
	}
	rows, _, err := c.Read(t.Context())
	if err != nil || len(rows) != 1 || string(rows[0].Key) != "b" {
		t.Fatal(rows, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	put("b", "match updated")
	onAnchor = cancel
	if rows, _, err := c.Read(ctx); !errors.Is(err, context.Canceled) || rows != nil {
		t.Fatal(rows, err)
	}
	if rows, s, err := c.Read(t.Context()); err != nil || s.ReusedResult || len(rows) != 1 || string(rows[0].Value) != "match updated" {
		t.Fatal(rows, s, err)
	}
}
