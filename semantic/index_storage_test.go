package semantic

import (
	"context"
	"fmt"
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func TestSemanticBlockPruning(t *testing.T) {
	idx, err := KV().Index("profiles")
	if err != nil {
		t.Fatal(err)
	}
	p := idx.Projection()
	db := storage.NewEngine(storage.Options{Dir: t.TempDir(), Projection: p, MaxMemTableSize: 40000, MaxCompactionSize: 2})
	defer db.Close()
	put := func(i int, seq uint64, owner int) {
		k := fmt.Sprintf("profile/%05d", i)
		raw := []byte(fmt.Sprintf(`{"owner":"M%d","region":"east"}`, owner))
		head := temporal.CurrentValue{Seq: seq, PayloadHash: temporal.HashPayload(raw)}
		if err := db.Put([]byte(temporal.VersionStorageKey(k, seq)), temporal.EncodeVersionRecord(temporal.Version{Payload: raw, PersistedHash: head.PayloadHash})); err != nil {
			t.Fatal(err)
		}
		if err := db.Put([]byte(temporal.CurrentStorageKey(k)), temporal.EncodeCurrentValue(head)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 16384 {
		put(i, 1, i)
	}
	db.Flush()
	terms, err := (Filter{Equal: map[string]string{"value/owner": "M8192", "value/region": "east"}}).terms()
	if err != nil {
		t.Fatal(err)
	}
	cursor := db.TrackTerms(p.Revision, terms...)
	query := func(n int) storage.ProbeStats {
		t.Helper()
		rows, stats, err := cursor.Read(context.Background())
		t.Logf("matches=%d stats=%+v", len(rows), stats)
		if err != nil || len(rows) != n || stats.BlocksRead+stats.AnchorBlocks > 50 || (stats.ReusedTables == 0 && stats.BlocksSkipped < 460) {
			t.Fatal(err, stats)
		}
		return stats
	}
	query(1)
	if got := query(1); got.BlocksRead+got.AnchorBlocks+got.IndexBytes != 0 || got.ReusedTables != 1 {
		t.Fatal(got)
	}
	put(8192, 2, 100000)
	query(0)
	db.Flush()
	if got := query(0); !got.ReusedResult || got.ReusedTables != 2 {
		t.Fatal(got)
	}
	db.CompactSSTable(0)
	if got := query(0); !got.ReusedResult || got.ReusedTables != 1 {
		t.Fatal(got)
	}
	put(8192, 3, 8192)
	if got := query(1); got.ReusedResult || got.ReusedTables != 0 {
		t.Fatal(got)
	}
}
