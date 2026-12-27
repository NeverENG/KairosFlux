package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestTermStamp(t *testing.T) {
	ctx := t.Context()
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	c := db.TrackTerms(p.Revision, "red")
	put := func(k, v string) {
		t.Helper()
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	var zero TermStamp
	if zero.Same(zero) {
		t.Fatal("zero matched")
	}
	check := func(prior TermStamp, n int, same bool) TermStamp {
		t.Helper()
		rows, stamp, _, err := c.ReadSince(ctx, 0, prior)
		if err != nil || stamp.Same(prior) != same || len(rows) != n || same && rows != nil {
			t.Fatal(n, len(rows), stamp.Same(prior), err)
		}
		return stamp
	}
	empty := check(zero, 0, false)
	check(empty, 0, true)
	put("a", "red")
	first := check(empty, 1, false)
	put("unrelated", "blue")
	db.Flush()
	check(first, 0, true)
	other := db.TrackTerms(p.Revision, "red")
	if rows, s, _, err := other.ReadSince(ctx, 0, first); err != nil || s.Same(first) || len(rows) != 1 {
		t.Fatal("cursor isolation", err)
	}
	put("b", "red")
	second := check(first, 2, false)
	if rows, _, _, err := c.ReadSince(ctx, 1, second); !errors.Is(err, ErrRowLimit) || rows != nil {
		t.Fatal("limit bypass", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err := c.ReadSince(cancelled, 0, second); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// A distinct consumer may have filled the cache in the meantime.
	check(first, 2, false)
	check(second, 0, true)
	put("a", "red "+strings.Repeat("x", 1<<20))
	big := check(second, 2, false)
	check(big, 2, false)
}
