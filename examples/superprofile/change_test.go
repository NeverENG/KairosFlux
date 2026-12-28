package superprofile_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/identity"
)

// Only revision IDs come from Git. Both authorities and all checks are fixtures.
func TestChangeProfile(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	check(err)
	defer db.Close()
	ids := strings.Fields(os.Getenv("KF_CHANGE_IDS"))
	if len(ids) == 0 {
		for i := range 48 {
			ids = append(ids, fmt.Sprintf("sha%d", i))
		}
	}
	if len(ids) != 48 {
		t.Fatal("expected 48 revisions")
	}
	scope := evidence.Scope{Name: "release-candidate", Until: 10}
	source := func(name, position string) evidence.Source {
		return evidence.Source{Reader: db, Cut: evidence.Cut{Name: name, Position: position, Complete: true}}
	}
	put := func(s *evidence.Source, key, value string) evidence.Ref {
		seq, err := db.PutVersioned(key, []byte(value), 1, s.Name, 1)
		check(err)
		return evidence.Pin(key, seq, []byte(value))
	}
	capture := func(inputs ...evidence.Source) *evidence.Snapshot {
		snap, err := evidence.Capture(ctx, db, scope, inputs...)
		check(err)
		return snap
	}
	changes, builds := source("git", "v1"), source("runs", "v1")
	for i, id := range ids {
		changes.Refs = append(changes.Refs, put(&changes, "commit/"+id, "{}"))
		builds.Refs = append(builds.Refs, put(&builds, fmt.Sprintf("run/B%d", 900-i), "{}"))
	}
	base := capture(changes, builds)
	model := semantic.KV()
	ontology, err := model.Ontology(base)
	check(err)
	// The input formats differ. Do not tell the investigator which columns join.
	provider := func(domain string, swap bool) semantic.Provider {
		pos := "v1"
		if swap {
			pos = "v2"
		}
		bridge := source(domain, pos)
		for i, id := range ids {
			j := i
			if swap && i < 2 {
				j = 1 - i
			}
			row := fmt.Sprintf(`{"head":%q,"task":{"id":"B%d"}}`, id, 900-j)
			if domain == "provenance" {
				row = fmt.Sprintf(`{"job":"B%d","material":%q}`, 900-j, id)
			}
			bridge.Refs = append(bridge.Refs, put(&bridge, fmt.Sprintf("%s/%d", domain, i), row))
		}
		study, err := model.Investigate(ctx, db, capture(changes, builds, bridge), domain, 5, belief.Policy{MinDiscovery: 5, MinValidation: 3}, 2)
		check(err)
		pairs, err := study.DiscoverConcepts(ctx)
		check(err)
		if len(pairs) != 1 || pairs[0].Blocked != nil || len(pairs[0].Concepts) != 1 {
			t.Fatalf("ambiguous bridge %v", pairs)
		}
		pair := pairs[0]
		c := pair.Concepts[0]
		t.Logf("%s %s %s ↔ %s %s pairs=%d", domain, pos, c.Left.From.Path, c.Right.From.Path, c.Cardinality(), c.Pairs)
		role := semantic.Predicate{Left: pair.Left, Right: pair.Right, Role: "candidate-build"}
		if role.Left.Source != "git" {
			role.Left, role.Right = role.Right, role.Left
		}
		skills, err := identity.Publish(ctx, study, role)
		check(err)
		handler, err := a2a.NewHandler("http://localhost", domain, domain, skills...)
		check(err)
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		p, err := identity.Discover(ctx, srv.Client(), srv.URL, model, db)
		check(err)
		return p
	}
	ci, provenance := provider("ci", false), provider("provenance", false)
	key := changes.Refs[0].Key
	investigate := func(budget int, want semantic.IdentityState) {
		plan, err := ontology.Plan(ctx, semantic.Question{Source: "git", Key: key}, ci, provenance)
		check(err)
		r, err := plan.Run(ctx, budget)
		check(err)
		for _, step := range r.Attempts {
			check(step.Err)
		}
		if len(r.Conclusions) != 1 || r.Conclusions[0].After.State != want {
			t.Fatalf("expected %s, got %v", want, r.Conclusions)
		}
		ontology = r.Ontology
		t.Logf("%s identity=%s", key, want)
	}
	investigate(1, semantic.Pending)
	investigate(1, semantic.Corroborated)
	role := ci.Predicate()
	// The workflow is a product choice. A confirmed run needs a build followed by a pass.
	type event struct {
		Run, Kind string
		At        int64
	}
	def := profile.Definition{Revision: "candidate/v1", Steps: []string{"built", "passed"}, Decode: func(data []byte) (profile.Event, error) {
		var e event
		if err := json.Unmarshal(data, &e); err != nil {
			return profile.Event{}, err
		}
		target, ok := base.Sources()["runs"].Lookup(e.Run)
		if !ok {
			return profile.Event{}, fmt.Errorf("unknown run %s", e.Run)
		}
		g, err := attribution.Group(role, target, "checks")
		return profile.Event{Group: g, At: e.At, Kind: e.Kind}, err
	}}
	events := source("checks", "v0")
	events.Complete = false
	record := func(i int, kind string, at int64) evidence.Ref {
		raw, err := json.Marshal(event{builds.Refs[i].Key, kind, at})
		check(err)
		return put(&events, fmt.Sprintf("check/%d/%d", i, at), string(raw))
	}
	queries := map[string]attribution.Query{}
	var rules []dependency.Rule
	for i, ref := range changes.Refs {
		alias := ref.Key
		queries[alias] = attribution.Query{Predicate: role, Key: alias, Object: "checks"}
		rules = append(rules, dependency.Rule{ID: alias, Revision: "follow-up/v1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			value, ok := v.Projected(alias, "value")
			action := "verify identity"
			if ok {
				switch profile.Truth(value) {
				case profile.True:
					action = "verified"
				case profile.False:
					action = "request check"
				default:
					action = "await evidence"
				}
			}
			return dependency.Fields{"action": []byte(action)}, nil
		}})
		events.Refs = append(events.Refs, record(i, "built", 1))
		if i != 0 {
			events.Refs = append(events.Refs, record(i, "passed", 2))
		}
	}
	snap := capture(events)
	idx, err := profile.Build(snap, def, 8)
	check(err)
	tr, err := attribution.Track(ctx, idx, ontology, queries, rules...)
	check(err)
	show := func(want string) attribution.Decision {
		action, ok := tr.Graph().Get(key, "action")
		if !ok || string(action) != want {
			t.Fatalf("action=%s want=%s", action, want)
		}
		d, err := tr.Explain(key)
		check(err)
		t.Logf("action=%s attestations=%d proof=%.12s", action, len(d.Identity.Evidence), d.Proof)
		return d
	}
	show("await evidence")
	refresh := func(next *evidence.Snapshot) attribution.Report {
		updated, r, err := tr.Refresh(ctx, ontology, next)
		check(err)
		tr = updated
		t.Logf("decoded=%d rechecked=%d reused=%d withdrawn=%d", r.Profile.Decoded, r.Rechecked, r.Dependencies.Reused, len(r.Withdrawn))
		return r
	}
	events.Position, events.Complete = "v1", true
	slot := len(events.Refs)
	events.Refs = append(events.Refs, record(0, "failed", 2))
	snap, err = snap.Advance(ctx, db, events)
	check(err)
	refresh(snap)
	show("request check")
	revise := func(pos, kind string) {
		events.Position = pos
		events.Refs[slot] = record(0, kind, 2)
		snap, err = snap.Advance(ctx, db, events)
		check(err)
		r := refresh(snap)
		if r.Profile.Decoded != 1 || r.Rechecked != 1 || r.Dependencies.Reused != 47 {
			t.Fatal("unexpected fanout")
		}
	}
	revise("v2", "passed")
	accepted := show("verified")
	if accepted.Result == nil || len(accepted.Result.Certain) != 2 || accepted.Result.Certain[1].Ref.Seq != events.Refs[slot].Seq {
		t.Fatal("missing corrected witness")
	}
	revise("v3", "failed")
	corrected := show("request check")
	provenance = provider("provenance", true)
	investigate(1, semantic.Conflicting)
	r := refresh(nil)
	if corrected.Proof == "" || r.Withdrawn[key] != corrected.Proof || show("verify identity").Result != nil {
		t.Fatal("stale attribution")
	}
	ci = provider("ci", true)
	investigate(1, semantic.Corroborated)
	refresh(nil)
	rebound := show("verified")
	if rebound.Identity.Evidence[0].Binding.Right.Key != builds.Refs[1].Key || rebound.Proof == accepted.Proof {
		t.Fatal("incorrect binding")
	}
	for i, ref := range changes.Refs {
		action, _ := tr.Graph().Get(ref.Key, "action")
		if i != 1 && string(action) != "verified" {
			t.Fatalf("unexpected reminder for %s", ref.Key)
		}
		if string(action) == "request check" {
			d, err := tr.Explain(ref.Key)
			check(err)
			if d.Result == nil || d.Result.Value != profile.False || len(d.Identity.Evidence) != 2 {
				t.Fatal("unverified reminder")
			}
			t.Logf("TODO %s %s", ids[i], d.Identity.Evidence[0].Binding.Right.Key)
		} else if i == 1 {
			t.Fatal("lost follow-up")
		}
	}
}
