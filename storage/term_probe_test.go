package storage

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
)

func wordIndex() Projection {
	return Projection{Revision: "words/1", Terms: func(_, v []byte, emit func(string)) error {
		for word := range strings.FieldsSeq(string(v)) {
			emit(word)
		}
		return nil
	}}
}

func TestTermProbeStripes(t *testing.T) {
	ctx := context.Background()
	opts := Options{Dir: t.TempDir(), MaxMemTableSize: 10000, MaxCompactionSize: 2, Projection: wordIndex()}
	db := NewEngine(opts)
	defer func() { db.Close() }()
	check := func(want ...string) ProbeStats {
		t.Helper()
		got, stats, err := db.LookupTerms(ctx, opts.Projection.Revision, "blue", "rare")
		var keys []string
		for _, r := range got {
			keys = append(keys, string(r.Key))
		}
		if err != nil || !slices.Equal(want, keys) {
			t.Fatal(keys, stats, err)
		}
		return stats
	}
	for i := range 8201 {
		v := "blue common"
		if i%2 == 1 {
			v = "red rare"
		}
		if i == 16 || i == 4096 || i == 8200 {
			v = "blue rare"
		}
		if err := db.Put([]byte(fmt.Sprintf("%04d", i)), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	check("0016", "4096", "8200")
	db.Flush()
	stats := check("0016", "4096", "8200")
	t.Logf("8201 rows, 3 exact matches: %+v", stats)
	if stats.BlocksRead != 3 || stats.BlocksSkipped != 126 || stats.RowsChecked != 3 {
		t.Fatal(stats)
	}
	if err := db.Put([]byte("0016"), []byte("blue")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("8200")); err != nil {
		t.Fatal(err)
	}
	check("4096")
	db.Flush()
	if check("4096").ShadowBlocks != 1 {
		t.Fatal("missed shadow")
	}
	db.CompactSSTable(0)
	if check("4096").BlocksRead != 1 {
		t.Fatal("stale postings")
	}
	db.Close()
	db = NewEngine(opts)
	check("4096")
	path := db.sst.Metas()[0].Filepath + termSuffix
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	clear(data[:128*(stripeBlocks*8+4)])
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if got := check("4096"); got.FallbackBlocks != 64 {
		t.Fatal(got)
	}
	db.Close()
	opts.Projection.Revision = "words/2"
	db = NewEngine(opts)
	if check("4096").FallbackBlocks != 129 {
		t.Fatal("revision mismatch")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if check("4096").FallbackBlocks != 129 {
		t.Fatal("missing sidecar")
	}
}

func TestTermProjectionRevisions(t *testing.T) {
	db := NewEngine(Options{Dir: t.TempDir(), MaxCompactionSize: 3, Projection: wordIndex()})
	defer db.Close()
	rng := rand.New(rand.NewSource(12))
	var cursors [7]*TermCursor
	for i := range cursors {
		cursors[i] = db.TrackTerms("words/1", fmt.Sprint(i))
	}
	for round := range 25 {
		for range 75 {
			k := []byte(fmt.Sprint(rng.Intn(250)))
			var err error
			if rng.Intn(4) == 0 {
				err = db.Delete(k)
			} else {
				err = db.Put(k, []byte(fmt.Sprint(rng.Intn(7))))
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if round%2 == 0 {
			db.Flush()
			db.CompactSSTable(0)
		}
		for i := range 7 {
			term := fmt.Sprint(i)
			var want, got []string
			db.ScanRange(nil, nil, func(k, v []byte) bool {
				if string(v) == term {
					want = append(want, string(k))
				}
				return true
			})
			rows, _, err := db.LookupTerms(context.Background(), "words/1", term)
			tracked, _, trackErr := cursors[i].Read(context.Background())
			if trackErr != nil || !slices.EqualFunc(rows, tracked, func(a, b LogEntry) bool { return string(a.Key) == string(b.Key) && string(a.Value) == string(b.Value) }) {
				t.Fatal("cursor diverged", round, term, trackErr)
			}
			for _, r := range rows {
				got = append(got, string(r.Key))
			}
			if err != nil || !slices.Equal(got, want) {
				t.Fatal(round, term, err, got, want)
			}
		}
	}
}

func TestTermProjectionError(t *testing.T) {
	bad := errors.New("decode")
	p := wordIndex()
	p.Terms = func(_, v []byte, emit func(string)) error {
		if string(v) == "bad" {
			return bad
		}
		emit(string(v))
		return nil
	}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	key := []byte("key")
	if err := db.Put(key, []byte("bad")); err != nil {
		t.Fatal(err)
	}
	db.Flush()
	if _, _, err := db.LookupTerms(context.Background(), p.Revision, "x"); err != bad {
		t.Fatal(err)
	}
	if err := db.Delete(key); err != nil {
		t.Fatal(err)
	}
	if rows, _, err := db.LookupTerms(context.Background(), p.Revision, "x"); err != nil || len(rows) != 0 {
		t.Fatal(err, rows)
	}
}

func TestProbePinnedAnchors(t *testing.T) {
	p := wordIndex()
	p.Anchor = func([]byte) string { return "head" }
	p.Visible = func(k, v, head []byte) (bool, error) { return string(k) == string(head), nil }
	db := NewEngine(Options{Dir: t.TempDir(), MaxCompactionSize: 2, Projection: p})
	defer db.Close()
	put := func(k, v string) {
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	put("v1", "match")
	put("head", "v1")
	db.Flush()
	check := func(key string) {
		t.Helper()
		rows, _, err := db.LookupTerms(context.Background(), p.Revision, "match")
		if err != nil {
			t.Fatal(err)
		}
		if key == "" && len(rows) == 0 {
			return
		}
		if len(rows) != 1 || string(rows[0].Key) != key {
			t.Fatal(key, rows)
		}
	}
	put("v2", "match")
	check("v1")
	put("head", "v2")
	check("v2")
	db.Flush()
	check("v2")
	db.CompactSSTable(0)
	check("v2")
	if err := db.Delete([]byte("head")); err != nil {
		t.Fatal(err)
	}
	check("")
}

func TestProjectionOwnsMemory(t *testing.T) {
	db := NewEngine(Options{Dir: t.TempDir(), Projection: wordIndex()})
	defer db.Close()
	key, value := []byte("k"), []byte("old")
	if err := db.Put(key, value); err != nil {
		t.Fatal(err)
	}
	key[0] = 'z'
	value[0] = 'n'
	read, err := db.Get([]byte("k"))
	if err != nil {
		t.Fatal(err)
	}
	read[1] = 'x'
	for i := range 2 {
		rows, _, err := db.LookupTerms(context.Background(), "words/1", "old")
		if err != nil || len(rows) != 1 || string(rows[0].Value) != "old" {
			t.Fatal(i, rows, err)
		}
		db.Flush()
	}
}

func TestDisjointFilesAndStreamingFallback(t *testing.T) {
	db := NewEngine(Options{Dir: t.TempDir(), Projection: wordIndex(), MaxCompactionSize: 40})
	defer db.Close()
	for i := range 12 {
		for j := range 64 {
			k := fmt.Sprintf("%03d", i*64+j)
			if err := db.Put([]byte(k), []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		db.Flush()
	}
	check := func() ProbeStats {
		got, stats, err := db.LookupTerms(context.Background(), "words/1", "001")
		if err != nil || len(got) != 1 || stats.RowsChecked > 3 {
			t.Fatal(err, stats)
		}
		return stats
	}
	if s := check(); s.ShadowBlocks != 0 {
		t.Fatal(s)
	}
	for _, m := range db.sst.Metas() {
		if err := os.Remove(m.Filepath + termSuffix); err != nil {
			t.Fatal(err)
		}
	}
	if s := check(); s.FallbackBlocks != 12 {
		t.Fatal(s)
	}
}

func TestCursorResultLifetime(t *testing.T) {
	db := NewEngine(Options{Dir: t.TempDir(), Projection: wordIndex(), MaxCompactionSize: 40})
	defer db.Close()
	cursor := db.TrackTerms("words/1", "yes")
	check := func(n int, reused bool) {
		t.Helper()
		rows, stats, err := cursor.Read(context.Background())
		if err != nil || len(rows) != n || stats.ReusedResult != reused {
			t.Fatal(rows, stats, err)
		}
		if n > 0 {
			if string(rows[0].Key) != "k" || string(rows[0].Value) != "yes" {
				t.Fatal("caller mutated cached result")
			}
			rows[0].Key[0] = 'a'
			rows[0].Value[0] = 'z'
		}
	}
	check(0, false)
	check(0, true)
	for _, word := range []string{"yes", "no", "yes"} {
		if err := db.Put([]byte("k"), []byte(word)); err != nil {
			t.Fatal(err)
		}
		n := 0
		if word == "yes" {
			n = 1
		}
		check(n, false)
		check(n, true)
	}
	db.Flush()
	check(1, true)
	check(1, true)
	if err := db.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	check(0, false)
	check(0, true)
	db.Flush()
	check(0, true)
	if err := db.FlushToSSTable([]LogEntry{{Key: []byte("k"), Value: []byte("yes")}}); err != nil {
		t.Fatal(err)
	}
	check(1, false)
	check(1, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := cursor.Read(ctx); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestTermVerificationIsPerRow(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	for i, value := range []string{"a a", "b b", "b a a", "b", "a b", "a a a"} {
		key := []byte{byte('0' + i)}
		if err := db.Put(key, []byte(value)); err != nil {
			t.Fatal(err)
		}
		// Force every row through exact verification, including false positives.
		db.mu.Lock()
		db.active.record(key, signature{^uint64(0), ^uint64(0)})
		db.mu.Unlock()
	}
	for range 2 {
		rows, stats, err := db.LookupTerms(t.Context(), p.Revision, "a", "b", "a")
		if err != nil || stats.RowsChecked != 6 || len(rows) != 2 || string(rows[0].Key) != "2" || string(rows[1].Key) != "4" {
			t.Fatal(rows, stats, err)
		}
		db.Flush()
	}
}

func TestCursorRowLimit(t *testing.T) {
	p := wordIndex()
	p.Anchor = func([]byte) string { return "head" }
	p.Visible = func(k, v, head []byte) (bool, error) { return string(k) != string(head), nil }
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	for _, key := range []string{"a", "b", "c", "d"} {
		if err := db.Put([]byte(key), []byte("yes")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Put([]byte("head"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	db.Flush()
	cursor := db.TrackTerms(p.Revision, "yes")
	reject := func(limit, checked int, reused bool) {
		t.Helper()
		rows, stats, err := cursor.ReadLimit(t.Context(), limit)
		if err != ErrRowLimit || rows != nil || stats.RowsChecked != checked || stats.ReusedResult != reused {
			t.Fatal(rows, stats, err)
		}
	}
	reject(1, 2, false)
	reject(1, 0, true)
	reject(2, 3, false)
	reject(1, 0, true)
	rows, stats, err := cursor.Read(t.Context())
	if err != nil || len(rows) != 3 || stats.HiddenRows != 1 || string(rows[0].Key) != "b" {
		t.Fatal(rows, stats, err)
	}
	reject(2, 0, true)
	rows, stats, err = cursor.ReadLimit(t.Context(), 3)
	if err != nil || len(rows) != 3 || !stats.ReusedResult {
		t.Fatal(rows, stats, err)
	}
	if err := db.Delete([]byte("d")); err != nil {
		t.Fatal(err)
	}
	reject(1, 2, false)
	db.Flush()
	reject(1, 0, true)
	if err := db.Delete([]byte("c")); err != nil {
		t.Fatal(err)
	}
	rows, stats, err = cursor.ReadLimit(t.Context(), 1)
	if err != nil || len(rows) != 1 || string(rows[0].Key) != "b" || stats.ReusedResult {
		t.Fatal(rows, stats, err)
	}
}

func TestTermTargetRetainsHistory(t *testing.T) {
	p := wordIndex()
	p.Anchor = func(k []byte) string { return string(k[:1]) + "-head" }
	expectedErr := errors.New("untrusted anchor")
	var calls int
	p.Visible = func(k, v, head []byte) (bool, error) {
		calls++
		if string(head) == "bad" {
			return false, expectedErr
		}
		return string(k) == string(head), nil
	}
	p.Target = func(anchor string, head []byte) (string, bool) {
		if len(head) == 0 || string(head) == "bad" {
			return "", false
		}
		return string(head), true
	}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	put := func(key, value string) {
		t.Helper()
		if err := db.Put([]byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"a1", "a2", "a3", "b1", "b2", "b3"} {
		put(key, "hit")
	}
	put("a-head", "a2")
	put("b-head", "b1")
	db.Flush()
	cursor := db.TrackTerms(p.Revision, "hit")
	check := func(wantCalls int, want ...string) {
		t.Helper()
		calls = 0
		rows, stats, err := cursor.ReadLimit(t.Context(), 2)
		if err != nil || len(rows) != len(want) || calls != wantCalls || stats.HiddenRows != 6-len(want) {
			t.Fatal(err, rows, calls, stats)
		}
		for i, r := range rows {
			if string(r.Key) != want[i] {
				t.Fatal(rows)
			}
		}
	}
	check(2, "a2", "b1")
	put("a-head", "a1")
	check(2, "a1", "b1")
	put("b-head", "b9")
	check(1, "a1")
	// A target from the wrong group cannot hijack another group's hit.
	put("b-head", "a1")
	check(6, "a1")
	put("a-head", "bad")
	if rows, _, err := cursor.Read(t.Context()); !errors.Is(err, expectedErr) || rows != nil {
		t.Fatal(rows, err)
	}
	put("a-head", "a3")
	put("b-head", "b2")
	if rows, _, err := cursor.ReadLimit(t.Context(), 1); err != ErrRowLimit || rows != nil {
		t.Fatal(rows, err)
	}
	check(2, "a3", "b2")
	if err := db.Delete([]byte("a-head")); err != nil {
		t.Fatal(err)
	}
	check(6, "b2")
}
