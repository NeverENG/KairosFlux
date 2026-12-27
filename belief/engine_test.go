package belief_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestAgentBranchAndRecovery(t *testing.T) {
	ctx := context.Background()
	opts := kf.Options{DataDir: t.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	// Key identity joins two independently named sources. Each adapter below
	// stores a source-local version in the same embedded database.
	orders := evidence.Cut{Name: "orders", Position: "1", Complete: true}
	receipts := evidence.Cut{Name: "receipts", Position: "1", Complete: true}
	put := func(c *evidence.Cut, key, value string) {
		n, err := db.PutVersioned(key, []byte(value), 42, c.Name, 1)
		if err != nil {
			t.Fatal(err)
		}
		pin := evidence.Pin(key, n, []byte(value))
		for i, old := range c.Refs {
			if old.Key == key {
				c.Refs[i] = pin
				return
			}
		}
		c.Refs = append(c.Refs, pin)
	}
	var bad string
	contrast := false
	for i := range 64 {
		k := fmt.Sprint(i)
		switch {
		case !belief.ValidationKey(k) && !contrast:
			contrast = true
			put(&orders, k, "pending")
			put(&receipts, k, "no")
		case belief.ValidationKey(k) && bad == "":
			bad = k
			put(&orders, k, "paid")
			put(&receipts, k, "no")
		default:
			put(&orders, k, "paid")
			put(&receipts, k, "yes")
		}
	}
	capture := func() *evidence.Snapshot {
		s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "accounts", Until: 100}, evidence.Source{Cut: orders, Reader: db}, evidence.Source{Cut: receipts, Reader: db})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := capture()
	miner := belief.Miner{Revision: "status/v1", Decode: func(source string, payload []byte) (map[string]string, error) {
		return map[string]string{"status": string(payload)}, nil
	}}
	results, err := miner.Investigate(ctx, db, s, "orders", belief.Policy{MinDiscovery: 3, MinValidation: 3}, 10)
	if err != nil || len(results) != 1 {
		t.Fatal(err, len(results))
	}
	b := results[0].Belief
	if b.Verification().State != belief.Refuted || b.Counterexamples(1)[0].Key != bad {
		t.Fatal(b.Verification())
	}
	t.Logf("candidate %+v, verification %+v", results[0].Proposal.Rule, b.Verification())
	rule := dependency.Rule{ID: "review", Revision: "1", Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
		data, ok := v.Projected(branch.Space, "relationship")
		if !ok {
			return nil, nil
		}
		var receipt belief.Receipt
		if err := json.Unmarshal(data, &receipt); err != nil {
			return nil, err
		}
		return dependency.Fields{"status": []byte(receipt.State)}, nil
	}}
	main, err := branch.Create(ctx, db, "main", "owner", dependency.Input{Snapshot: s}, rule)
	if err != nil {
		t.Fatal(err)
	}
	agent, err := main.Fork(ctx, "investigation")
	if err != nil {
		t.Fatal(err)
	}
	draft, err := b.Stage(ctx, agent, "analyst", "relationship")
	if err != nil {
		t.Fatal(err)
	}
	agent, err = draft.Apply(ctx)
	if err != nil {
		t.Fatal(err)
	}
	claim := agent.Claim("relationship")
	if len(claim.Reads) != 2 {
		t.Fatal(claim)
	}
	preview, err := main.Preview(ctx, agent, "reviewer")
	if err != nil || len(preview.Impact.Steps) != 1 {
		t.Fatal(err, preview)
	}
	if _, ok := main.Get("relationship"); ok {
		t.Fatal("preview leaked")
	}
	if _, err := preview.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	put(&receipts, bad, "yes")
	receipts.Position = "2"
	next, impact, err := b.Advance(ctx, capture())
	if err != nil || impact.After != belief.Supported || len(impact.Checked) != 1 || impact.Reused != 63 {
		t.Fatal(err, impact)
	}
	t.Logf("after correction %+v", impact)
	if _, err := next.Stage(ctx, agent, "analyst", "relationship"); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	main, err = branch.Open(ctx, db, "main", rule)
	if err != nil {
		t.Fatal(err)
	}
	old, err := belief.FromBranch(ctx, db, main, "relationship", miner.Program())
	if err != nil || old.ID() != b.ID() {
		t.Fatal(err)
	}
	latest, err := belief.Open(ctx, db, next.ID(), miner.Program())
	if err != nil {
		t.Fatal(err)
	}
	prev, ok, err := latest.Previous(ctx)
	if err != nil || !ok || prev.ID() != old.ID() || latest.Verification().State != belief.Supported {
		t.Fatal(err)
	}
}
