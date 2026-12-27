package semantic

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Every historical version matches. Rotate the visible head on each lookup
// to exclude exact-result reuse and rule out simply picking the largest key.
func BenchmarkProfileHistory(b *testing.B) {
	const revisions = 32768
	const logical = "profile/0500001"
	idx, err := KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	projection := idx.Projection()
	db := storage.NewEngine(storage.Options{Dir: b.TempDir(), Projection: projection, MaxMemTableSize: revisions + 2})
	defer db.Close()
	data := []byte(`{"owner":"M500001","region":"east"}`)
	hash := temporal.HashPayload(data)
	raw := temporal.EncodeVersionRecord(temporal.Version{Payload: data, PersistedHash: hash})
	for i := 1; i <= revisions; i++ {
		if err := db.Put([]byte(temporal.VersionStorageKey(logical, uint64(i))), raw); err != nil {
			b.Fatal(err)
		}
	}
	terms, err := (Filter{Equal: map[string]string{"value/owner": "M500001"}}).terms()
	if err != nil {
		b.Fatal(err)
	}
	head := []byte(temporal.CurrentStorageKey(logical))
	for _, mode := range []string{"memory", "flushed"} {
		if mode == "flushed" {
			db.Flush()
		}
		b.Run(mode, func(b *testing.B) {
			cursor := db.TrackTerms(projection.Revision, terms...)
			var samples []time.Duration
			b.ReportAllocs()
			for b.Loop() {
				seq := uint64((len(samples)*7919)%revisions + 1)
				pointer := temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: seq, PayloadHash: hash})
				if err := db.Put(head, pointer); err != nil {
					b.Fatal(err)
				}
				start := time.Now()
				rows, stats, err := cursor.Read(b.Context())
				samples = append(samples, time.Since(start))
				if err != nil || len(rows) != 1 || string(rows[0].Key) != temporal.VersionStorageKey(logical, seq) ||
					stats.HiddenRows != revisions-1 || stats.RowsChecked != 1 {
					b.Fatal(seq, err, len(rows), stats)
				}
			}
			slices.Sort(samples)
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(samples[(q*len(samples)-1)/100])/1e6, fmt.Sprintf("p%d-ms", q))
			}
		})
	}
}

func TestProfileTargetRequiresExactEvidence(t *testing.T) {
	idx, err := KV().Index("profiles")
	if err != nil {
		t.Fatal(err)
	}
	p := idx.Projection()
	db := storage.NewEngine(storage.Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	const logical = "用户:v1:current"
	data := []byte(`{"owner":"M1"}`)
	hash := temporal.HashPayload(data)
	raw := temporal.EncodeVersionRecord(temporal.Version{Payload: data, PersistedHash: hash})
	for seq := uint64(1); seq <= 3; seq++ {
		if err := db.Put([]byte(temporal.VersionStorageKey(logical, seq)), raw); err != nil {
			t.Fatal(err)
		}
	}
	terms, err := (Filter{Contains: []string{"M1"}}).terms()
	if err != nil {
		t.Fatal(err)
	}
	cursor := db.TrackTerms(p.Revision, terms...)
	pointer := func(digest string) []byte {
		return temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 2, PayloadHash: digest})
	}
	for _, head := range [][]byte{{0xff}, pointer(temporal.HashPayload(nil)), pointer(hash)} {
		if err := db.Put([]byte(temporal.CurrentStorageKey(logical)), head); err != nil {
			t.Fatal(err)
		}
		rows, _, err := cursor.Read(t.Context())
		if bytes.Equal(head, pointer(hash)) {
			if err != nil || len(rows) != 1 || string(rows[0].Key) != temporal.VersionStorageKey(logical, 2) {
				t.Fatal(rows, err)
			}
		} else if !errors.Is(err, evidence.ErrEvidence) || rows != nil {
			t.Fatal(rows, err)
		}
	}
}
