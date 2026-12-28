package storage

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

func TestPartitionProbe(t *testing.T) {
	ctx := t.Context()
	bad := errors.New("unreadable row")
	p := Projection{Revision: "prefix/1", PartitionBytes: 2, Terms: func(k, v []byte, emit func(string)) error {
		if string(v) == "bad" {
			return bad
		}
		emit(string(v))
		return nil
	}}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p, MaxCompactionSize: 2, MaxMemTableSize: 10000})
	defer db.Close()
	put := func(k, v string) {
		t.Helper()
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	put("aa/x", "ok")
	// Force a signature positive on every foreign row, including rows
	// sharing a boundary block. None may reach the verifier for aa.
	put("bb/x", "bad")
	if _, _, err := db.LookupTerms(ctx, p.Revision, "ok"); !errors.Is(err, ErrProjection) {
		t.Fatal(err)
	}
	check := func(want int) ProbeStats {
		t.Helper()
		rows, s, err := db.LookupTerms(ctx, p.Revision, "aa", "ok")
		if err != nil || len(rows) != want || want == 1 && string(rows[0].Key) != "aa/x" {
			t.Fatal(rows, s, err)
		}
		return s
	}
	if s := check(1); s.MemoryRows != 1 {
		t.Fatal(s)
	}
	cursor := db.TrackTerms(p.Revision, "aa", "ok")
	_, stamp, _, err := cursor.ReadSince(ctx, 1, TermStamp{})
	if err != nil {
		t.Fatal(err)
	}
	// Pick a distinct bucket deterministically even with a randomized seed.
	prefix := "bb"
	for i := 0; db.partitionSlot([]byte(prefix)) == db.partitionSlot([]byte("aa")); i++ {
		prefix = fmt.Sprintf("%02x", i)
	}
	for i := range 2 * termWindow {
		put(fmt.Sprintf("%s/%04d", prefix, i), "bad")
	}
	if _, next, s, err := cursor.ReadSince(ctx, 1, stamp); err != nil || !s.ReusedResult || !next.Same(stamp) {
		t.Fatal(s, err)
	}
	db.Flush()
	if s := check(1); s.BlocksSkipped == 0 {
		t.Fatal(s)
	}
	put("aa/x", "off")
	if rows, _, err := cursor.Read(ctx); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	db.Flush()
	db.CompactSSTable(0)
	if len(db.sst.Metas()) != 1 {
		t.Fatal("missing merge")
	}
	check(0)
	if err := os.Remove(db.sst.Metas()[0].Filepath + termSuffix); err != nil {
		t.Fatal(err)
	}
	if s := check(0); s.FallbackBlocks == 0 {
		t.Fatal(s)
	}
	if _, _, err := db.LookupTerms(ctx, p.Revision, "bb", "ok"); !errors.Is(err, bad) {
		t.Fatal(err)
	}
}

func TestPartitionLateStripe(t *testing.T) {
	p := wordIndex()
	p.PartitionBytes = 2
	p.Revision = "late/1"
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p, MaxCompactionSize: 100, MaxMemTableSize: 20000})
	defer db.Close()
	for j := range probeWindow {
		rows := []LogEntry{entry(fmt.Sprintf("zz/%02d", j), "red")}
		if j == 0 {
			rows = nil
			for i := range stripeBlocks*SSTableBlockSize + 9 {
				rows = append(rows, entry(fmt.Sprintf("aa/%06d", i), "red"))
			}
			rows = append(rows, entry("zz/00", "red"))
		}
		if err := db.sst.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
		got, stats, err := db.LookupTerms(t.Context(), p.Revision, "zz", "red")
		if err != nil || len(got) != j+1 || stats.BlocksRead != j+1 || stats.FallbackBlocks != 0 || stats.BlocksSkipped != stripeBlocks {
			t.Fatal(j, len(got), stats, err)
		}
	}
}
