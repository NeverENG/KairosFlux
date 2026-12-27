package semantic

import (
	"slices"
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func TestImpliedTokenKeepsPath(t *testing.T) {
	f := Filter{Equal: map[string]string{"value/owner": "abc", "value/buyer": "abc"}, Contains: []string{"abc", "abc"}}
	terms, err := f.terms()
	if err != nil || len(terms) != 3 || !slices.Contains(terms, term("any", "abc")) {
		t.Fatal(terms, err)
	}
	idx, err := KV().Index("profiles")
	if err != nil {
		t.Fatal(err)
	}
	opts := storage.Options{Dir: t.TempDir(), Projection: idx.Projection()}
	db := storage.NewEngine(opts)
	for k, raw := range map[string]string{"a": `{"owner":"abc","buyer":"abc"}`, "b": `{"owner":"xyz","buyer":"abc"}`, "c": `{"owner":"abc","buyer":"xyz"}`} {
		hash := temporal.HashPayload([]byte(raw))
		if err := db.Put([]byte(temporal.VersionStorageKey(k, 1)), temporal.EncodeVersionRecord(temporal.Version{Payload: []byte(raw), PersistedHash: hash})); err != nil {
			t.Fatal(err)
		}
		if err := db.Put([]byte(temporal.CurrentStorageKey(k)), temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 1, PayloadHash: hash})); err != nil {
			t.Fatal(err)
		}
	}
	check := func() {
		t.Helper()
		for _, query := range [][]string{terms, {term("at", "value/owner", "abc"), term("at", "value/buyer", "abc")}} {
			rows, s, err := db.LookupTerms(t.Context(), opts.Projection.Revision, query...)
			if err != nil || s.FallbackBlocks != 0 || len(rows) != 1 || string(rows[0].Key) != temporal.VersionStorageKey("a", 1) {
				t.Fatal(rows, s, err)
			}
		}
	}
	check()
	db.Flush()
	check()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = storage.NewEngine(opts)
	defer db.Close()
	check()
}
