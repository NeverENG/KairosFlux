package changes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func TestIncompleteResponse(t *testing.T) {
	const sub = "alerts"
	proof := strings.Repeat("d", 64)
	blocked := Change{Alias: "account", State: semantic.Conflicting, Withdrawn: proof}
	if !blocked.valid() || !(Change{Alias: "x", State: semantic.Corroborated, Value: profile.Unknown, Proof: proof}).valid() {
		t.Fatal("blocked and unknown must stay distinct")
	}
	for _, modify := range []func(*response){
		func(r *response) { r.Subscription = "other" },
		func(r *response) { r.CaughtUp = true },
		func(r *response) { r.Batch = nil; r.Receipt = "" },
		func(r *response) { r.Batch.Subscription = "other" },
		func(r *response) { r.Batch.Sequence = 0 },
		func(r *response) { r.Batch.Checkpoint = "" },
		func(r *response) { r.Batch.Changes = nil },
		func(r *response) { r.Batch.Changes = append(r.Batch.Changes, blocked) },
		func(r *response) { r.Batch.Changes[0].Value = profile.False },
		func(r *response) { r.Batch.Changes[0].State = semantic.Corroborated },
		func(r *response) { r.Receipt = "" },
	} {
		r := response{Subscription: sub, Batch: &Batch{sub, 1, proof, []Change{blocked}}, Receipt: "nonce"}
		modify(&r)
		skill := a2a.Skill{ID: SkillID, Name: "incomplete", Tags: []string{"test"}, Description: "Incomplete receipt", Run: func(context.Context, json.RawMessage) (any, error) { return r, nil }}
		h, err := a2a.NewHandler("http://localhost", "test", "test", skill)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(h)
		d, err := Next(t.Context(), srv.Client(), srv.URL, sub)
		srv.Close()
		if d != nil || !errors.Is(err, attribution.ErrFeed) {
			t.Fatal(r, d, err)
		}
	}
}

func TestLimits(t *testing.T) {
	if _, err := Skill(nil, "name", 1); !errors.Is(err, a2a.ErrInvalidInput) {
		t.Fatal(err)
	}
	for _, aliases := range [][]string{make([]string, 3000), {strings.Repeat("x", maxBatchBytes+1)}} {
		d := &attribution.Delivery{Changed: aliases}
		if b, err := project(t.Context(), "test", d, 4000); b != nil || !errors.Is(err, a2a.ErrResultLimit) {
			t.Fatal(b, err)
		}
	}
}
