package selection

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Same selection, different validation costs. The direct path exercises
// publication alone. HTTP clients also verify all archived blocks.
func BenchmarkWideRefresh(b *testing.B) {
	const rows = 512
	idx, err := semantic.KV().Index("events")
	if err != nil {
		b.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: b.TempDir(), Projection: idx.Projection()})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	archive, err := kf.NewEmbedded(kf.Options{DataDir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer archive.Close()
	for i := range rows {
		if _, err := db.PutVersioned(fmt.Sprintf("p:%04d", i), []byte(fmt.Sprintf(`{"ref":"M0","event":%d}`, i)), 1, "fixture", 1); err != nil {
			b.Fatal(err)
		}
	}
	w, err := idx.Watch(db, semantic.Filter{Contains: []string{"M0"}})
	if err != nil {
		b.Fatal(err)
	}
	scope := evidence.Scope{Name: "profile/M0", Until: 10}
	skill, err := Skill(w, archive, scope, rows)
	if err != nil {
		b.Fatal(err)
	}
	h, err := a2a.NewHandler("http://localhost", "events", "test", skill)
	if err != nil {
		b.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	client, err := a2a.NewPooledClient(srv.Client().Transport.(*http.Transport), 8, 20*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	defer client.CloseIdleConnections()
	ctx := b.Context()
	read := func() (*evidence.Snapshot, error) { return Refresh(ctx, client, srv.URL, archive, scope, "events") }
	first, err := read()
	if err != nil || len(first.Sources()["events"].Keys()) != rows {
		b.Fatal("initial cut", err)
	}
	raw, _ := json.Marshal(request{scope})
	b.Run("publish", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			r, err := skill.Run(ctx, raw)
			if err != nil || r != (receipt{first.ID()}) {
				b.Fatal(r, err)
			}
		}
	})
	b.Run("http", func(b *testing.B) { benchmarkRefreshClients(b, read, first.ID()) })
	if _, err := db.PutVersioned("p:0000", []byte(`{"ref":"M1"}`), 2, "fixture", 1); err != nil {
		b.Fatal(err)
	}
	next, err := read()
	if err != nil || next.ID() == first.ID() || len(next.Sources()["events"].Keys()) != rows-1 {
		b.Fatal("retraction", err)
	}
}
