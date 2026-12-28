package semantic_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/changes"
)

func TestDiscoverAndReattribute(t *testing.T) { runDiscovery(t, false) }
func TestUnseenOrderHistory(t *testing.T)     { runDiscovery(t, true) }

func runDiscovery(t *testing.T, history bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	files := replayCase{Dir: t.TempDir()}
	journal := files.store(t, "journal", true)
	base := datasetIn(t, journal, "", "")
	model := semantic.KV()
	o, err := model.Ontology(base)
	if err != nil {
		t.Fatal(err)
	}
	payer := ownership
	payer.Role = "payer"
	billing, bi := liveSource(t, "billing")
	registry, ri := liveSource(t, "registry")
	orders, oi := liveSource(t, "orders")
	datasetIn(t, billing, "billing", "")
	datasetIn(t, registry, "registry", "")
	sub := func(db *kf.Engine, i semantic.Index, f semantic.Filter) semantic.Subscription {
		t.Helper()
		s, err := i.Subscribe(db, f, 100)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	authority := func(s semantic.Subscription) semantic.Authority {
		return semantic.Authority{Family: s, Role: payer, PerBinding: true, MinDistinct: 5, Policy: belief.Policy{MinDiscovery: 5, MinValidation: 3}, Budget: 4}
	}
	discovery := semantic.Discovery{
		Events: []semantic.Subscription{sub(orders, oi, semantic.Filter{Template: "txn/*", Equal: map[string]string{"value/state": "paid"}})},
		Authorities: []semantic.Authority{
			authority(sub(registry, ri, semantic.Filter{Template: "entry/*"})),
			authority(sub(billing, bi, semantic.Filter{Template: "bill#*"})),
		},
	}
	// The seed knows neither a transaction key nor an identity mapping.
	events, err := evidence.Capture(ctx, journal, base.Scope(), evidence.Source{Cut: evidence.Cut{Name: "orders", Position: "start"}})
	if err != nil {
		t.Fatal(err)
	}
	accounts := base.Sources()[account.Source]
	def := profile.Definition{Revision: "payments/auto-v1", Steps: []string{"paid"}, Decode: func(data []byte) (profile.Event, error) {
		var row struct{ Account, Item, State string }
		if err := json.Unmarshal(data, &row); err != nil {
			return profile.Event{}, err
		}
		ref, ok := accounts.Lookup(row.Account)
		if !ok {
			return profile.Event{}, semantic.ErrUnverified
		}
		g, err := attribution.Group(payer, ref, row.Item)
		return profile.Event{Group: g, Kind: row.State, At: 1}, err
	}}
	x, err := profile.Build(events, def, 4)
	if err != nil {
		t.Fatal(err)
	}
	audience := attribution.Audience{
		Role: payer, Object: "book", Limit: 100,
		Alias: func(pin evidence.Ref) string { return "payer/" + strings.TrimPrefix(pin.Key, "m:M") },
	}
	queries, err := audience.Queries(ctx, o)
	if err != nil || len(queries) != 48 {
		t.Fatal(len(queries), err)
	}
	var calls int
	rules := replayRules(&calls)
	tr, err := attribution.Track(ctx, x, o, queries, rules...)
	if err != nil {
		t.Fatal(err)
	}
	seed, err := tr.Save(ctx, journal)
	if err != nil {
		t.Fatal(err)
	}
	f := attribution.Feed{Store: journal, Name: "book/auto"}
	b := attribution.Bindings{Model: model, Definition: def, Studies: map[string]evidence.Archive{"billing": journal, "registry": journal}}
	commits := make(chan attribution.Report, 20)
	plan := attribution.Plan{Seed: seed, Bindings: b, Discovery: &discovery, Rules: rules, Committed: func(_ uint64, r attribution.Report) { commits <- r }}
	bad := discovery
	bad.Authorities = []semantic.Authority{authority(discovery.Events[0])}
	if err := bad.Follow(ctx, o, events, journal, map[string]evidence.Archive{"orders": journal}, func(context.Context, semantic.Ontology, *evidence.Snapshot) error { return nil }); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("accepted filtered authority", err)
	}
	if history {
		discovery.History = []semantic.Subscription{sub(orders, oi, semantic.Filter{Template: "txn/*"})}
		discovery.Events = nil
	}
	box := changes.Inbox{Store: files.store(t, "inbox", true), Subscription: "alerts"}
	source := changesServer(t, f.Bind(ctx, b, rules...), box.Subscription, 100)
	skill, err := box.NotifySkill(source.Client(), source.URL, 100)
	if err != nil {
		t.Fatal(err)
	}
	h, err := a2a.NewHandler("http://localhost", "alerts", "alerts", skill)
	if err != nil {
		t.Fatal(err)
	}
	peer := httptest.NewServer(h)
	defer peer.Close()
	target := changes.Target{Client: peer.Client(), URL: peer.URL, Subscription: box.Subscription, Retry: func(err error) { t.Log("retry", err) }}
	finished := make(chan struct{})
	var runErr error
	start := func() func() {
		run, stop := context.WithCancel(ctx)
		go func() { runErr = changes.Run(run, f, plan, target); close(finished) }()
		return func() {
			stop()
			<-finished
			if !errors.Is(runErr, context.Canceled) {
				t.Errorf("runner: %v", runErr)
			}
		}
	}
	put := func(db *kf.Engine, key, data string) {
		t.Helper()
		if _, err := db.PutVersioned(key, []byte(data), 1, "fixture", 1); err != nil {
			t.Fatal(err)
		}
	}
	var seq uint64
	await := func() attribution.Report {
		t.Helper()
		seq++
		var r attribution.Report
		select {
		case r = <-commits:
		case <-finished:
			t.Fatal(seq, runErr)
		case <-ctx.Done():
			t.Fatal(seq, ctx.Err())
		}
		for {
			n, err := box.Head(ctx)
			if err != nil || (!history && n > seq) {
				t.Fatal(n, seq, err)
			}
			if n >= seq {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal(n, ctx.Err())
			case <-time.After(5 * time.Millisecond):
			}
		}
		t.Logf("seq=%d event changes=%d decoded=%d roles=%d rechecked=%d reused=%d withdrawn=%d", seq, len(r.Profile.Delta.Changes), r.Profile.Decoded, len(r.ChangedRoles), r.Rechecked, r.Dependencies.Reused, len(r.Withdrawn))
		return r
	}
	check := func(i int, state semantic.IdentityState, value profile.Truth) *changes.Change {
		t.Helper()
		c, _, err := box.Lookup(ctx, seq, fmt.Sprintf("payer/%d", i))
		if err != nil || c == nil || c.State != state || c.Value != value {
			t.Fatalf("seq=%d payer=%d got=%+v err=%v", seq, i, c, err)
		}
		return c
	}
	const paid = `{"account":"acct/X900","item":"book","state":"paid"}`
	const key = "txn/unseen-719"
	func() {
		defer start()()
		await()
		check(0, semantic.Corroborated, profile.Unknown)
		put(orders, "other/719", paid)
		put(orders, key, paid)
		if r := await(); r.Rechecked != 1 || r.Dependencies.Reused != 47 || r.Profile.Decoded != 1 || len(r.ChangedRoles) != 0 {
			t.Fatal(r)
		}
		original := check(0, semantic.Corroborated, profile.True)
		put(billing, "bill#800", `{"party":"M0","debit":"X899"}`)
		if r := await(); len(r.Withdrawn) != 2 || r.Rechecked != 2 || r.Dependencies.Reused != 46 {
			t.Fatalf("wrong conflict radius: %v", r.Withdrawn)
		}
		check(1, semantic.Conflicting, "")
		if c, _, err := box.Lookup(ctx, seq, "payer/2"); err != nil || c != nil {
			t.Fatal("unrelated proof reissued", c, err)
		}
		if c := check(0, semantic.Conflicting, ""); c.Withdrawn != original.Proof {
			t.Fatal(c)
		}
		put(billing, "bill#799", `{"party":"M1","debit":"X900"}`)
		await()
		// The two sources disagree on exactly two members.
		_, id, err := f.Head(ctx)
		if err != nil {
			t.Fatal(err)
		}
		restored, err := attribution.Restore(ctx, journal, id, b, rules...)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 48 {
			want := semantic.Corroborated
			if i < 2 {
				want = semantic.Conflicting
			}
			d, err := restored.Explain(fmt.Sprintf("payer/%d", i))
			if err != nil || d.Identity.State != want {
				t.Fatal(i, d.Identity.State, err)
			}
		}
		put(registry, "entry/100", `{"principal":"M0","ref":{"code":"X899"}}`)
		await()
		put(registry, "entry/101", `{"principal":"M1","ref":{"code":"X900"}}`)
		if r := await(); r.Profile.Decoded != 0 || len(r.ChangedRoles) != 1 {
			t.Fatal(r)
		}
		check(0, semantic.Corroborated, profile.Unknown)
		check(1, semantic.Corroborated, profile.True)
	}()
	if history {
		// None of these revisions was observable live. The index only shows
		// version three. Reconstruct both transitions and check the A2A proof.
		const late = "txn/never-registered"
		for _, state := range []string{"paid", "void", "paid"} {
			put(orders, late, fmt.Sprintf(`{"account":"acct/X899","item":"book","state":%q}`, state))
		}
		finished = make(chan struct{})
		plan.Seed = ""
		defer start()()
		var previous string
		for i, want := range []profile.Truth{profile.True, profile.Unknown, profile.True} {
			r := await()
			delta := r.Profile.Delta.Changes
			if len(delta) != 1 || delta[0].After.Key != late || delta[0].After.Seq != uint64(i+1) || r.Rechecked != 1 {
				t.Fatal(delta, r.Rechecked)
			}
			c := check(0, semantic.Corroborated, want)
			if i > 0 && c.Withdrawn != previous {
				t.Fatal(c, previous)
			}
			previous = c.Proof
		}
		return
	}
	// Resume with the original event outside the selection. No duplicate seed.
	put(orders, key, `{"state":"void"}`)
	finished = make(chan struct{})
	plan.Seed = ""
	defer start()()
	if r := await(); r.Rechecked != 1 || r.Dependencies.Reused != 47 || len(r.ChangedRoles) != 0 {
		t.Fatal(r)
	}
	if c := check(1, semantic.Corroborated, profile.Unknown); c.Withdrawn == "" {
		t.Fatal(c)
	}
	put(orders, "txn/new", paid)
	await()
	last := check(1, semantic.Corroborated, profile.True)
	// Loss of a required bridge field must not leave a verified path active.
	put(billing, "bill#799", `{"party":"M1"}`)
	await()
	if c := check(1, semantic.Pending, ""); c.Withdrawn != last.Proof {
		t.Fatal(c)
	}
	put(billing, "bill#799", `{"party":"M1","debit":"X900"}`)
	await()
	check(1, semantic.Corroborated, profile.True)
}

func TestAudienceBounds(t *testing.T) {
	base, _ := dataset(t, "", "")
	o, err := semantic.KV().Ontology(base)
	if err != nil {
		t.Fatal(err)
	}
	a := attribution.Audience{Role: ownership, Object: "book", Limit: 47, Alias: func(evidence.Ref) string { return "same" }}
	if q, err := a.Queries(t.Context(), o); q != nil || !errors.Is(err, semantic.ErrRowLimit) {
		t.Fatal(q, err)
	}
	a.Limit = 48
	if q, err := a.Queries(t.Context(), o); q != nil || !errors.Is(err, profile.ErrInvalidInput) {
		t.Fatal(q, err)
	}
}
