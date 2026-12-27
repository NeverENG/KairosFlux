package evidence_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

type profileBlocks map[string][]byte

func (rows profileBlocks) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	body, ok := rows[key]
	return evidence.Version{LogicalKey: key, Seq: seq, Payload: body}, ok, nil
}

func profileCut(n, round int) evidence.Source {
	rows := make(profileBlocks, n)
	cut := evidence.Cut{Name: "profiles", Position: fmt.Sprint(round), Complete: true}
	for i := range n {
		key := fmt.Sprintf("user/%03d", i)
		rows[key] = []byte(fmt.Sprintf(`{"id":%d,"revision":%d}`, i, round))
		cut.Refs = append(cut.Refs, evidence.Pin(key, uint64(round), rows[key]))
	}
	return evidence.Source{Cut: cut, Reader: rows}
}

type timedArchive struct {
	*kf.Engine
	manifestStart time.Time
}

func (a *timedArchive) PutVersionedIf(key string, seq uint64, body []byte, at int64, source string, schema uint32) (uint64, bool, error) {
	if strings.HasPrefix(key, "kf:evidence:v1:manifest:") {
		a.manifestStart = time.Now()
	}
	return a.Engine.PutVersionedIf(key, seq, body, at, source, schema)
}

// A fresh cut per operation. Include source verification, durable publication
// and manifest acknowledgement. Reopen every manifest outside the timer.
func BenchmarkCapturePublication(b *testing.B) {
	for _, n := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("blocks=%d", n), func(b *testing.B) {
			opts := kf.Options{DataDir: b.TempDir()}
			db, err := kf.NewEmbedded(opts)
			if err != nil {
				b.Fatal(err)
			}
			a := &timedArchive{Engine: db}
			var ids []string
			var total, blocks, manifest []time.Duration
			scope := evidence.Scope{Name: "profile", Until: 100}
			b.ReportAllocs()
			for b.Loop() {
				src := profileCut(n, len(ids)+1)
				begin := time.Now()
				snap, err := evidence.Capture(b.Context(), a, scope, src)
				end := time.Now()
				if err != nil {
					db.Close()
					b.Fatal(err)
				}
				if a.manifestStart.Before(begin) {
					db.Close()
					b.Fatal("missing manifest")
				}
				total = append(total, end.Sub(begin))
				blocks = append(blocks, a.manifestStart.Sub(begin))
				manifest = append(manifest, end.Sub(a.manifestStart))
				ids = append(ids, snap.ID())
			}
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}
			for label, samples := range map[string][]time.Duration{"total": total, "blocks": blocks, "root": manifest} {
				slices.Sort(samples)
				for _, q := range []int{50, 95, 99} {
					b.ReportMetric(float64(samples[(len(samples)*q-1)/100])/1e6, fmt.Sprintf("%s-p%d-ms", label, q))
				}
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "cuts/s")
			db, err = kf.Open(opts)
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			for i, id := range ids {
				snap, err := evidence.Open(b.Context(), db, id)
				if err != nil {
					b.Fatal(err)
				}
				want := profileCut(n, i+1)
				view := snap.Sources()["profiles"]
				if len(view.Keys()) != n || view.Position() != want.Position || !view.Complete() {
					b.Fatal("wrong cut", i)
				}
				for _, r := range want.Refs {
					got, ok := view.Lookup(r.Key)
					if !ok || got.Seq != r.Seq || got.PayloadHash != r.PayloadHash {
						b.Fatal("wrong block", r)
					}
				}
			}
		})
	}
}
