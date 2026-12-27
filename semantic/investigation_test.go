package semantic_test

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/identity"
)

var ownership = semantic.Predicate{Left: member, Right: account, Role: "owner"}

func publish(t testing.TB, domain, variant string, role semantic.Predicate) semantic.Provider {
	t.Helper()
	s, a := bridge(t, domain, variant, 2)
	return serveStudy(t, s, a, domain, role)
}

func serveStudy(t testing.TB, s semantic.Study, a evidence.Archive, domain string, role semantic.Predicate) semantic.Provider {
	t.Helper()
	ctx := context.Background()
	skills, err := identity.Publish(ctx, s, role)
	if err != nil {
		t.Fatal(err)
	}
	h, err := a2a.NewHandler("http://localhost", "test", "test", skills...)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	p, err := identity.Discover(ctx, srv.Client(), srv.URL, semantic.KV(), a)
	if err != nil || p.Domain != domain || p.Predicate() != role || p.Position != "v1" {
		t.Fatal(p, err)
	}
	return p
}

func TestDiscoverCapability(t *testing.T) {
	ctx := context.Background()
	p := publish(t, "registry", "", ownership)
	s, err := p.Ask(ctx, p.Inquiry)
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.Save(ctx)
	if err != nil || p.StudyID != id {
		t.Fatal(err, id)
	}
}

func TestOntologyRevision(t *testing.T) {
	ctx := context.Background()
	base, _ := dataset(t, "", "")
	o, err := semantic.KV().Ontology(base)
	if err != nil {
		t.Fatal(err)
	}
	learn := func(o semantic.Ontology, domain, variant string, p semantic.Predicate) semantic.Ontology {
		s, _ := bridge(t, domain, variant, 2)
		next, err := o.Learn(ctx, p, s)
		if err != nil {
			t.Fatal(err)
		}
		return next
	}
	a := learn(o, "registry", "", ownership)
	b := learn(a, "billing", "", ownership)
	c := learn(b, "billing", "swap", ownership)
	if len(o.Terms()) != 0 || a.Lookup(ownership, "m:M0").State != semantic.Pending || b.Lookup(ownership, "m:M0").State != semantic.Corroborated || c.Lookup(ownership, "m:M0").State != semantic.Conflicting || c.Lookup(ownership, "m:M2").State != semantic.Corroborated {
		t.Fatal(c.Terms())
	}
	if len(c.Terms()[0].Paths) != 2 {
		t.Fatal(c.Terms())
	}
	payer := ownership
	payer.Role = "payer"
	d := learn(c, "orders", "forward", payer)
	terms := d.Terms()
	if len(terms) != 2 || terms[1].Paths[0].Collision == nil {
		t.Fatal(terms)
	}
	terms[1].Paths[0].Collision.First.Bridge.Key = "changed"
	if d.Terms()[1].Paths[0].Collision.First.Bridge.Key == "changed" {
		t.Fatal("mutable graph")
	}
}

func TestInvestigation(t *testing.T) {
	ctx := context.Background()
	base, _ := dataset(t, "", "")
	o, _ := semantic.KV().Ontology(base)
	q := semantic.Question{Source: "members", Key: "m:M0"}
	a := publish(t, "billing", "", ownership)
	b := publish(t, "registry", "", ownership)
	run := func(o semantic.Ontology, budget int, providers ...semantic.Provider) semantic.Report {
		t.Helper()
		plan, err := o.Plan(ctx, q, providers...)
		if err != nil {
			t.Fatal(err)
		}
		report, err := plan.Run(ctx, budget)
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	if _, err := o.Plan(ctx, q, a, a); err != semantic.ErrRedundant {
		t.Fatal(err)
	}
	first := run(o, 1, b, a)
	if !first.Attempts[1].Deferred || first.Conclusions[0].After.State != semantic.Pending {
		t.Fatal(first.Attempts)
	}
	next := run(first.Ontology, 1, b, a)
	if next.Attempts[0].Action != semantic.Reuse || next.Attempts[1].Action != semantic.Challenge || next.Conclusions[0].After.State != semantic.Corroborated {
		t.Fatal(next.Attempts)
	}
	changed := publish(t, "billing", "swap", ownership)
	wait := run(next.Ontology, 0, changed, b)
	if wait.Conclusions[0].After.State != semantic.Pending || len(wait.Ontology.Terms()[0].Missing) != 1 {
		t.Fatal(wait)
	}
	wrong := changed
	wrong.Ask = a.Ask
	bad := run(next.Ontology, 1, wrong, b)
	if bad.Attempts[1].Err != semantic.ErrCutMismatch || bad.Conclusions[0].After.State != semantic.Pending {
		t.Fatal(bad.Attempts)
	}
	conflict := run(next.Ontology, 1, b, changed)
	if conflict.Attempts[1].Action != semantic.Revise || conflict.Conclusions[0].Before.State != semantic.Corroborated || conflict.Conclusions[0].After.State != semantic.Conflicting {
		t.Fatal(conflict.Attempts)
	}
	fixed := run(conflict.Ontology, 1, b, a)
	if fixed.Conclusions[0].After.State != semantic.Corroborated {
		t.Fatal(fixed.Attempts)
	}
}

func TestInterpretWithoutSelfConfirmation(t *testing.T) {
	ctx := context.Background()
	base, _ := dataset(t, "", "")
	o, _ := semantic.KV().Ontology(base)
	var registry semantic.Study
	for _, domain := range []string{"registry", "billing"} {
		s, _ := bridge(t, domain, "", 2)
		if domain == "registry" {
			registry = s
		}
		var err error
		o, err = o.Learn(ctx, ownership, s)
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(s semantic.Study, n int, state semantic.IdentityState) semantic.Interpretation {
		t.Helper()
		results, err := o.Interpret(ctx, s, n)
		if err != nil || len(results) != 1 || results[0].State != state {
			t.Fatal(results, err)
		}
		return results[0]
	}
	check(registry, 2, semantic.Pending)
	unknown, _ := bridge(t, "events", "", 2)
	hit := check(unknown, 2, semantic.Corroborated)
	if hit.Matched != 48 || hit.Role != "owner" {
		t.Fatal(hit)
	}
	check(unknown, 49, semantic.Pending)
	changed, _ := bridge(t, "events", "swap", 2)
	mismatch := check(changed, 2, semantic.Conflicting)
	if mismatch.Counterexample == nil || mismatch.Counterexample.First.Right == mismatch.Counterexample.Second.Right {
		t.Fatal(mismatch)
	}
}

func TestResumeOntology(t *testing.T) {
	ctx := context.Background()
	m := semantic.KV()
	base, archive := dataset(t, "", "")
	o, _ := m.Ontology(base)
	s, source := bridge(t, "registry", "", 2)
	o, err := o.Learn(ctx, ownership, s)
	if err != nil {
		t.Fatal(err)
	}
	p := publish(t, "billing", "", ownership)
	q := semantic.Question{Source: "members", Key: "m:M0"}
	plan, err := o.Plan(ctx, q, p)
	if err != nil {
		t.Fatal(err)
	}
	report, err := plan.Run(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	id, err := report.Ontology.Save(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := m.OpenOntology(ctx, base, archive, id, map[string]evidence.Archive{"registry": source})
	if err != nil {
		t.Fatal(err)
	}
	again, err := opened.Save(ctx, archive)
	if err != nil || id != again || len(opened.Terms()[0].Missing) != 1 {
		t.Fatal(err, id, again)
	}
	resume, err := opened.Plan(ctx, q, p)
	if err != nil {
		t.Fatal(err)
	}
	result, err := resume.Run(ctx, 1)
	if err != nil || result.Conclusions[0].After.State != semantic.Corroborated {
		t.Fatal(err, result.Attempts)
	}
	if _, err := m.OpenOntology(ctx, base, archive, id, nil); err == nil {
		t.Fatal("missing archive silently dropped")
	}
}
