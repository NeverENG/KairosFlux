package semantic_test

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/identity"
)

var ownership = semantic.Predicate{Left: member, Right: account, Role: "owner"}

func publish(t *testing.T, domain, variant string, role semantic.Predicate) semantic.Provider {
	t.Helper()
	ctx := context.Background()
	s, a := bridge(t, domain, variant, 2)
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
