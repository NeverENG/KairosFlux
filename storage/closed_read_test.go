package storage

import (
	"errors"
	"os"
	"testing"
)

func TestClosedReadViews(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	if err := db.Put([]byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	c := db.TrackTerms(p.Revision, "old")
	if rows, _, err := c.Read(t.Context()); err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get([]byte("k")); v != nil || !errors.Is(err, os.ErrClosed) {
		t.Error("point", v, err)
	}
	if err := db.ScanRangeChecked(nil, nil, func(k, v []byte) bool { t.Error("visited", string(k)); return true }); !errors.Is(err, os.ErrClosed) {
		t.Error("scan", err)
	}
	if rows, _, err := db.LookupTerms(t.Context(), p.Revision, "old"); rows != nil || !errors.Is(err, os.ErrClosed) {
		t.Error("probe", rows, err)
	}
	if rows, _, err := c.Read(t.Context()); rows != nil || !errors.Is(err, os.ErrClosed) {
		t.Error("cached", rows, err)
	}
}

func TestCursorQueuedAtClose(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	c := db.TrackTerms(p.Revision, "old")
	c.gate <- struct{}{}
	defer func() { <-c.gate }()
	result := make(chan error, 1)
	go func() { _, _, err := c.Read(t.Context()); result <- err }()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
}
