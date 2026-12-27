package storage

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// One visible revision per profile. A lookup must check both the candidate
// and its current pointer, even for a point selection.
func BenchmarkTermMemory(b *testing.B) {
	for _, profiles := range []int{512, 32768} {
		p := wordIndex()
		p.Anchor = func(k []byte) string { return "h" + string(k) }
		p.Visible = func(k, v, anchor []byte) (bool, error) { return string(k) == string(anchor), nil }
		db := NewEngine(Options{Dir: b.TempDir(), Projection: p, MaxMemTableSize: profiles*2 + 1})
		for i := range profiles {
			k := fmt.Sprintf("k%06d", i)
			if err := db.Put([]byte(k), []byte("shared "+k)); err != nil {
				b.Fatal(err)
			}
			if err := db.Put([]byte("h"+k), []byte(k)); err != nil {
				b.Fatal(err)
			}
		}
		for _, term := range []string{"k000000", "shared"} {
			b.Run(fmt.Sprintf("rows=%d/%s", profiles*2, term), func(b *testing.B) {
				delays := make([]time.Duration, b.N)
				want := 1
				if term == "shared" {
					want = profiles
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					start := time.Now()
					rows, stats, err := db.LookupTerms(b.Context(), p.Revision, term)
					delays[i] = time.Since(start)
					if err != nil || len(rows) != want || stats.MemoryRows != profiles*2 {
						b.Fatal(err, len(rows), stats)
					}
					for j, row := range rows {
						if len(row.Key) != 7 || string(row.Value) != "shared "+string(row.Key) || (j > 0 && string(rows[j-1].Key) >= string(row.Key)) {
							b.Fatal(row)
						}
					}
					if string(rows[0].Key) != "k000000" {
						b.Fatal(rows[0])
					}
				}
				b.StopTimer()
				slices.Sort(delays)
				for _, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(delays[(len(delays)*p+99)/100-1])/1e6, fmt.Sprintf("p%d-ms", p))
				}
			})
		}
		db.Close()
	}
}

func TestTermMemoryOverlayOrder(t *testing.T) {
	p := wordIndex()
	p.Anchor = func([]byte) string { return "head" }
	p.Visible = func(k, v, head []byte) (bool, error) { return string(k) == string(head), nil }
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	put := func(k, v string) {
		t.Helper()
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	check := func(key string) {
		t.Helper()
		rows, _, err := db.LookupTerms(t.Context(), p.Revision, "match")
		if err != nil || key == "" && len(rows) != 0 || key != "" && (len(rows) != 1 || string(rows[0].Key) != key) {
			t.Fatalf("expected %q, got %v %v", key, rows, err)
		}
	}
	put("v1", "match")
	put("head", "v1")
	db.Flush()
	put("v2", "match")
	put("head", "v2")
	// Freeze a dirty generation before its SST is published.
	db.mu.Lock()
	db.dirty = db.active
	db.active = newSkipList(db.opts.SkipListMaxLevel, db.opts.SkipListP)
	db.mu.Unlock()
	check("v2")
	put("v2", "other")
	check("")
	put("head", "v1")
	check("v1")
	if err := db.Delete([]byte("v1")); err != nil {
		t.Fatal(err)
	}
	check("")
	put("v1", "match")
	check("v1")
	if err := db.Delete([]byte("head")); err != nil {
		t.Fatal(err)
	}
	check("")
	db.Flush()
	check("")
	db.Flush()
	check("")
}

// A history can have many matching revisions but only one visible head.
func BenchmarkTermHistory(b *testing.B) {
	const revisions = 32768
	p := wordIndex()
	p.Anchor = func([]byte) string { return "head" }
	p.Visible = func(k, v, head []byte) (bool, error) { return string(k) == string(head), nil }
	db := NewEngine(Options{Dir: b.TempDir(), Projection: p, MaxMemTableSize: revisions + 1})
	defer db.Close()
	for i := range revisions {
		if err := db.Put([]byte(fmt.Sprintf("v%05d", i)), []byte("shared")); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Put([]byte("head"), []byte("v32767")); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		rows, stats, err := db.LookupTerms(b.Context(), p.Revision, "shared")
		if err != nil || len(rows) != 1 || string(rows[0].Key) != "v32767" || stats.HiddenRows != revisions-1 || stats.RowsChecked != 1 {
			b.Fatal(err, len(rows), stats)
		}
	}
}
