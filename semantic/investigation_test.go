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
