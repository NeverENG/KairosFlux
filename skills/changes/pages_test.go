package changes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Even a well-formed final page cannot authorize a partial delivery when
// the sequence, ordering, size or checkpoint changed between requests.
func TestRejectBrokenPages(t *testing.T) {
	for _, tc := range []struct {
		name      string
		breakPage func(*pageReply, *pageReply)
	}{
		{"early receipt", func(a, b *pageReply) { a.Receipt = "premature" }},
		{"no continuation", func(a, b *pageReply) { a.Continue = "" }},
		{"zero progress", func(a, b *pageReply) { a.Batch.Changes = []Change{} }},
		{"missing position", func(a, b *pageReply) { a.Position = nil }},
		{"changed subscription", func(a, b *pageReply) { b.Batch.Subscription = "other" }},
		{"changed sequence", func(a, b *pageReply) { b.Batch.Sequence++ }},
		{"changed checkpoint", func(a, b *pageReply) { b.Batch.Checkpoint = strings.Repeat("b", 64) }},
		{"changed count", func(a, b *pageReply) { b.Position.Total++ }},
		{"overlap", func(a, b *pageReply) { b.Position.Offset-- }},
		{"missing row", func(a, b *pageReply) { b.Position.Offset++ }},
		{"duplicate alias", func(a, b *pageReply) { b.Batch.Changes[0].Alias = "a" }},
		{"false end", func(a, b *pageReply) { *b = pageReply{response: response{Subscription: "s", CaughtUp: true}} }},
		{"extra cursor", func(a, b *pageReply) { b.Continue = "extra" }},
		{"unconfirmed", func(a, b *pageReply) { b.Receipt = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			makePage := func(offset int, alias string) pageReply {
				batch := &Batch{Subscription: "s", Sequence: 1, Checkpoint: strings.Repeat("a", 64), Changes: []Change{{Alias: alias, State: semantic.Pending}}}
				return pageReply{response: response{Subscription: "s", Batch: batch}, Position: &position{offset, 2}}
			}
			first, last := makePage(0, "a"), makePage(1, "b")
			first.Continue = "next"
			last.Receipt = "receipt"
			tc.breakPage(&first, &last)
			skill := a2a.Skill{ID: SkillID, Name: "test", Description: "broken pages", Tags: []string{"test"}, Run: func(_ context.Context, raw json.RawMessage) (any, error) {
				var q request
				if json.Unmarshal(raw, &q) != nil || q.Action != "page" {
					return nil, a2a.ErrInvalidInput
				}
				if q.Continue == "" {
					return first, nil
				}
				return last, nil
			}}
			h, err := a2a.NewHandler("http://localhost", "test", "test", skill)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(h)
			defer srv.Close()
			if d, err := NextPaged(t.Context(), srv.Client(), srv.URL, "s", 3); d != nil || !errors.Is(err, attribution.ErrFeed) {
				t.Fatal(d, err)
			}
		})
	}
}
