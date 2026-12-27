package semantic_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func TestRoleBoundProfile(t *testing.T) {
	ctx := t.Context()
	base, archive := dataset(t, "", "")
	o, err := semantic.KV().Ontology(base)
	if err != nil {
		t.Fatal(err)
	}
	payer := ownership
	payer.Role = "payer"
	// Both roles resolve to the same account. Only the payer has a payment.
	target, ok := base.Sources()[account.Source].Lookup("acct/X900")
	if !ok {
		t.Fatal("missing target")
	}
	g, err := attribution.Group(payer, target, "book")
	if err != nil {
		t.Fatal(err)
	}
	def := profile.Definition{Revision: "paid/v1", Steps: []string{"paid"}, Decode: func(data []byte) (profile.Event, error) {
		return profile.Event{Group: g, At: 1, Kind: string(data)}, nil
	}}
	payload := []byte("paid")
	seq, created, err := archive.PutVersionedIf("txn/1", 0, payload, 1, "test", 1)
	if err != nil || !created {
		t.Fatal(err, created)
	}
	source := evidence.Source{Reader: archive, Cut: evidence.Cut{Name: "payments", Position: "1", Refs: []evidence.Ref{evidence.Pin("txn/1", seq, payload)}}}
	events, err := evidence.Capture(ctx, archive, base.Scope(), source)
	if err != nil {
		t.Fatal(err)
	}
	index, err := profile.Build(events, def, 1)
	if err != nil {
		t.Fatal(err)
	}
	run := func(p semantic.Predicate, budget int, providers ...semantic.Provider) {
		t.Helper()
		plan, err := o.Plan(ctx, semantic.Question{Source: "members", Key: "m:M0", Role: p.Role, Target: account}, providers...)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		report, err := plan.Run(ctx, budget)
		if err != nil {
			t.Fatal(err)
		}
		for _, step := range report.Attempts {
			if step.Err != nil {
				t.Fatal(step.Err)
			}
		}
		o = report.Ontology
		t.Logf("role=%s state=%s run_us=%d", p.Role, o.Lookup(p, "m:M0").State, time.Since(start).Microseconds())
	}
	check := func(p semantic.Predicate, state semantic.IdentityState, want profile.Truth) string {
		t.Helper()
		d, err := attribution.Lookup(index, o, p, "m:M0", "book")
		if err != nil || d.Identity.State != state || d.SnapshotID != index.SnapshotID() {
			t.Fatal(d, err)
		}
		if state != semantic.Corroborated {
			if d.Result != nil || d.Proof != "" {
				t.Fatal("unresolved identity attributed a payment", d)
			}
			return ""
		}
		if d.Result == nil || d.Result.Value != want || d.Proof == "" || d.Identity.Role != p.Role ||
			len(d.Identity.Evidence) != 2 || d.Identity.Evidence[0].Binding.Right.Key != "acct/X900" {
			t.Fatal(d)
		}
		return d.Proof
	}
	a := publish(t, "registry", "", payer)
	b := publish(t, "billing", "", payer)
	run(payer, 1, a, b)
	check(payer, semantic.Pending, "")
	run(payer, 1, a, b)
	original := check(payer, semantic.Corroborated, profile.True)
	// A different revision of the same account is not the event's subject.
	reissued := target
	reissued.Seq++
	otherGroup, err := attribution.Group(payer, reissued, "book")
	if err != nil || index.Result(otherGroup).Value != profile.Unknown {
		t.Fatal("reissued account inherited payment", err)
	}
	run(ownership, 2, publish(t, "registry", "", ownership), publish(t, "billing", "", ownership))
	ownerProof := check(ownership, semantic.Corroborated, profile.Unknown)
	if ownerProof == original || check(payer, semantic.Corroborated, profile.True) != original {
		t.Fatal("unrelated role changed payer evidence")
	}
	changed := publish(t, "billing", "swap", payer)
	run(payer, 0, a, changed)
	check(payer, semantic.Pending, "")
	run(payer, 1, a, changed)
	check(payer, semantic.Conflicting, "")
	// Swapping two assignments must quarantine exactly those two subjects.
	for i := range 48 {
		d, err := attribution.Lookup(index, o, payer, fmt.Sprintf("m:M%d", i), "book")
		if err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			if d.Identity.State != semantic.Conflicting || d.Result != nil || d.Proof != "" {
				t.Fatalf("subject %d escaped conflict: %+v", i, d)
			}
		} else if d.Identity.State != semantic.Corroborated || d.Result == nil || d.Result.Value != profile.Unknown || d.Identity.Evidence[0].Binding.Right.Key != fmt.Sprintf("acct/X%d", 900-i) {
			t.Fatalf("subject %d affected by another person's dispute: %+v", i, d)
		}
	}
	if check(ownership, semantic.Corroborated, profile.Unknown) != ownerProof {
		t.Fatal("payer dispute changed ownership")
	}
	run(payer, 1, a, b)
	if check(payer, semantic.Corroborated, profile.True) != original {
		t.Fatal("same evidence failed to reproduce the same proof")
	}

	source.Refs = nil
	source.Position = "2"
	after, err := events.Advance(ctx, archive, source)
	if err != nil {
		t.Fatal(err)
	}
	index, _, err = index.Refresh(after)
	if err != nil || check(payer, semantic.Corroborated, profile.Unknown) == original {
		t.Fatal("withdrawal did not invalidate the proof", err)
	}
	other, err := evidence.Capture(ctx, archive, evidence.Scope{Name: "test", Until: 11}, source)
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := profile.Build(other, def, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attribution.Lookup(wrong, o, payer, "m:M0", "book"); err != semantic.ErrCutMismatch {
		t.Fatal("accepted a different time window", err)
	}
}
