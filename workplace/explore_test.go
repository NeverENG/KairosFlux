package workplace

import (
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestExplorationCoverageRequiresExactInventory(t *testing.T) {
	ctx := t.Context()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	data := []byte("item")
	seq, err := db.PutVersioned("row", data, 1, "sample", 1)
	if err != nil {
		t.Fatal(err)
	}
	pin := evidence.Pin("row", seq, data)
	base, err := evidence.Capture(ctx, db, evidence.Scope{Name: "study", Until: 2}, evidence.Source{Reader: db, Cut: evidence.Cut{Name: "sample", Position: "1", Refs: []evidence.Ref{pin}}})
	if err != nil {
		t.Fatal(err)
	}
	full, err := coveredSnapshot(ctx, db, base, map[string]map[string]string{"sample": {"row": pin.PayloadHash}})
	if err != nil || !full.Complete() || base.Complete() || base.ID() == full.ID() {
		t.Fatal(err)
	}
	for _, inventory := range []map[string]string{nil, {}, {"row": "wrong"}, {"other": pin.PayloadHash}, {"row": pin.PayloadHash, "extra": pin.PayloadHash}} {
		partial, err := coveredSnapshot(ctx, db, full, map[string]map[string]string{"sample": inventory})
		if err != nil || partial.Complete() || partial.ID() != base.ID() {
			t.Fatal(err, inventory)
		}
	}
}
