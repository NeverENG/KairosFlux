package semantic_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/identity"
)

func authority(t *testing.T, domain string) semantic.Peer {
	t.Helper()
	ctx := context.Background()
	witness, archive := bridge(t, domain, "", 2)
	skill, err := identity.Skill(ctx, witness, member, account)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := a2a.NewHandler("http://localhost", "registry", "independent bridge", skill)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || bytes.Contains(body, []byte("m:M0")) || bytes.Contains(body, []byte("acct/X900")) {
			t.Error("unexpected identity disclosure")
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return semantic.Peer{Domain: domain, Position: "v1", Left: member, Right: account, Role: "owner", Ask: identity.Remote(srv.Client(), srv.URL, semantic.KV(), archive)}
}

func TestBlindInquiry(t *testing.T) {
	ctx := context.Background()
	local, _ := bridge(t, "orders", "", 2)
	p := authority(t, "registry")
	got, err := local.Identify(ctx, member, account, "m:M0", p)
	if err != nil || got.State != semantic.Corroborated || got.Role != "owner" || len(got.Evidence) != 2 || len(got.Questions) != 1 || got.Evidence[1].Binding.Right.Key != "acct/X900" {
		t.Fatal(err, got)
	}
	q := got.Questions[0]
	q.Position = "old"
	if _, err := p.Ask(ctx, q); err == nil {
		t.Fatal("accepted wrong cut")
	}
}
