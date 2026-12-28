package semantic

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/storage"
)

type meteredArchive struct {
	*kf.Engine
	reads, attempts, created, submitted, written atomic.Int64
}

func (a *meteredArchive) GetVersion(k string, n uint64) (evidence.Version, bool, error) {
	a.reads.Add(1)
	return a.Engine.GetVersion(k, n)
}
func (a *meteredArchive) PutVersionedIf(k string, n uint64, b []byte, ts int64, src string, schema uint32) (uint64, bool, error) {
	a.attempts.Add(1)
	a.submitted.Add(int64(len(b)))
	seq, ok, err := a.Engine.PutVersionedIf(k, n, b, ts, src, schema)
	if ok {
		a.created.Add(1)
		a.written.Add(int64(len(b)))
	}
	return seq, ok, err
}

// Opt in to a real single-column WAL/LSM experiment. The input is distinct
// histogram tokens, not rows flowing through the model.
func TestIncrementalScale(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("KF_SCALE_TERMS"))
	if n < 1000 {
		t.Skip("set KF_SCALE_TERMS >= 1000")
	}
	dir := t.TempDir()
	opts := kf.Options{DataDir: dir, MemTableMaxInflightBytes: 16 << 20}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	var last string
	a := &meteredArchive{Engine: db}
	c := &column{counts: make(map[string]int, n)}
	for i := range n {
		c.counts[strconv.Itoa(i)] = 1
	}
	before := storage.ReadCompactionStats()
	for iter := 0; iter <= 3; iter++ {
		start := time.Now()
		if iter > 0 {
			c.setCount("303", iter+1)
		}
		c.field.Usable = n + iter
		c.field.Kinds = map[string]int{"string": n + iter}
		col, err := c.persist(t.Context(), a)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(col)
		if err != nil {
			t.Fatal(err)
		}
		last, err = putSurvey(a, col)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("terms=%d step=%d elapsed=%s get=%d put=%d created=%d submitted=%d written=%d descriptor=%d", n, iter, time.Since(start), a.reads.Swap(0), a.attempts.Swap(0), a.created.Swap(0), a.submitted.Swap(0), a.written.Swap(0), len(raw))
	}
	var bytes int64
	if err := filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			bytes += info.Size()
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	after := storage.ReadCompactionStats()
	t.Logf("files=%d flush=%d merged=%d", bytes, after.FlushBytes-before.FlushBytes, after.CompactionBytes-before.CompactionBytes)

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil
	c = nil
	a = nil
	runtime.GC()
	start := time.Now()
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("engine open %s", time.Since(start))
	a = &meteredArchive{Engine: db}
	start = time.Now()
	var col savedColumn
	if err := readSurvey(a, last, &col); err != nil {
		t.Fatal(err)
	}
	resumed, err := col.open(t.Context(), a, "term", n+3)
	if err != nil {
		t.Fatal(err)
	}
	if err := resumed.load(t.Context(), "303"); err != nil || resumed.counts["303"] != 4 {
		t.Fatal("cold lookup", err)
	}
	t.Logf("first count=4 reads=%d elapsed=%s loaded=%d", a.reads.Swap(0), time.Since(start), len(resumed.counts))
	if len(resumed.counts) > pageCapacity {
		t.Fatal("unbounded lookup")
	}
	start = time.Now()
	resumed.setCount("303", 5)
	resumed.field.Usable++
	resumed.field.Kinds["string"]++
	next, err := resumed.persist(t.Context(), a)
	if err != nil || a.reads.Load() != 0 || a.attempts.Load() > 6 {
		t.Fatal("edit", err)
	}
	t.Logf("edit elapsed=%s reads=%d writes=%d", time.Since(start), a.reads.Load(), a.attempts.Load())
	start = time.Now()
	if _, err := next.restore(t.Context(), db); err != nil || len(next.Tokens) != n {
		t.Fatal(err, len(next.Tokens))
	}
	for i := range n {
		want := 1
		if i == 303 {
			want = 5
		}
		if next.Tokens[strconv.Itoa(i)] != want {
			t.Fatalf("count mismatch at %d", i)
		}
	}
	t.Logf("verified %d updated counts in %s", n, time.Since(start))
	next.Tokens = nil
	col.Tokens = nil
	db = measureSpines(t, db, col, next, n, opts)
}

// Compare two persisted Survey closures over the actual column. Exclude
// envelope creation, inventory and WAL retirement from both traversals.
func measureSpines(t *testing.T, db *kf.Engine, old, next savedColumn, n int, opts kf.Options) *kf.Engine {
	seal := func(col savedColumn, rows int) string {
		col.Kinds = map[string]int{"string": rows}
		f, err := putSurvey(db, savedFamily{Family: Family{Source: "test", Template: "*"}, Rows: rows, Columns: map[string]savedColumn{"term": col}})
		if err != nil {
			t.Fatal(err)
		}
		root, err := putSurvey(db, surveyRoot{Snapshot: "benchmark", Families: []string{f}})
		if err != nil {
			t.Fatal(err)
		}
		return root
	}
	prev, tip := seal(old, n+3), seal(next, n+4)
	a := &meteredArchive{Engine: db}
	graph := maintenance.NewReachability()
	visited := 0
	walk := func(root string, delta int) {
		err := WalkSurvey(t.Context(), a, root, "benchmark", func(key string) (bool, error) {
			visited++
			if delta > 0 && !graph.Has(key) {
				if err := graph.Add(key, 0); err != nil {
					return false, err
				}
			}
			return graph.Edge(key, delta)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	cold := time.Now()
	walk(prev, 1)
	t.Logf("full graph=%v reads=%d", time.Since(cold), a.reads.Swap(0))
	port := maintenance.Open(db, "benchmark:")
	writeStart := time.Now()
	batch, err := graph.Prepare(t.Context(), maintenance.Image{})
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(t.Context(), port); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(batch.Image)
	if err != nil {
		t.Fatal(err)
	}
	if err := port.Save("root", raw); err != nil {
		t.Fatal(err)
	}
	t.Logf("checkpoint write=%s pages=%d", time.Since(writeStart), len(batch.Image.Pages))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	a.Engine = db
	port = maintenance.Open(db, "benchmark:")
	cold = time.Now()
	raw, err = port.Load("root")
	var image maintenance.Image
	if err != nil || json.Unmarshal(raw, &image) != nil {
		t.Fatal("bad image", err)
	}
	graph, err = maintenance.Restore(t.Context(), port, image)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("checkpoint restore=%s pages=%d live=%d", time.Since(cold), len(image.Pages), graph.Len())
	visited = 0
	start := time.Now()
	walk(tip, 1)
	walk(prev, -1)
	t.Logf("handoff elapsed=%s reads=%d edges=%d unreachable=%d", time.Since(start), a.reads.Swap(0), visited, len(graph.Candidates()))
	start = time.Now()
	keys, err := SurveyBlocks(t.Context(), a, tip, "benchmark")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("full closure elapsed=%s reads=%d edges=%d", time.Since(start), a.reads.Load(), len(keys))
	if len(keys) != graph.Len()-len(graph.Candidates()) {
		t.Fatal("incorrect retained count")
	}
	for _, k := range keys {
		if _, dead := graph.Candidates()[k]; dead || !graph.Has(k) {
			t.Fatal("lost reachable block", k)
		}
	}
	return db
}
