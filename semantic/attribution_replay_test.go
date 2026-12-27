package semantic_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

type replayCase struct {
	Dir, Paid, Pending, Conflict, Removed, Reissued, Proof string
}

func (r replayCase) store(t testing.TB, name string, create bool) *kf.Engine {
	t.Helper()
	open := kf.Open
	if create {
		open = kf.NewEmbedded
	}
	db, err := open(kf.Options{DataDir: filepath.Join(r.Dir, name)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func replayRules(calls *int) []dependency.Rule {
	return objectRules(calls, 1)
}

func objectRules(calls *int, objects int) []dependency.Rule {
	var rules []dependency.Rule
	for i := range 48 * objects {
		alias := fmt.Sprintf("payer/%d", i)
		rules = append(rules, dependency.Rule{ID: alias, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			(*calls)++
			f := dependency.Fields{}
			for _, k := range []string{"state", "value", "proof"} {
				if data, ok := v.Projected(alias, k); ok {
					f[k] = data
				}
			}
			return f, nil
		}})
	}
	return rules
}

func paymentDefinition(t testing.TB, calls *int) profile.Definition {
	t.Helper()
	payer := ownership
	payer.Role = "payer"
	target := evidence.Pin("acct/X900", 1, []byte("{}"))
	target.Source = account.Source
	group, err := attribution.Group(payer, target, "book")
	if err != nil {
		t.Fatal(err)
	}
	return profile.Definition{Revision: "payments/v1", Steps: []string{"paid"}, Decode: func(data []byte) (profile.Event, error) {
		(*calls)++
		return profile.Event{Group: group, Kind: string(data), At: 1}, nil
	}}
}

// Only the root IDs and the authorized local archive locations cross the
// process boundary. The original HTTP providers are stopped before replay.
func TestAttributionReplay(t *testing.T) {
	if os.Getenv("KF_TEST_ATTRIBUTION_READER") == "1" {
		var r replayCase
		if err := json.NewDecoder(os.Stdin).Decode(&r); err != nil {
			t.Fatal(err)
		}
		r.replay(t)
		return
	}
	r := replayCase{Dir: t.TempDir()}
	if !t.Run("publish", func(t *testing.T) { inputs := r.publish(t); r.interrupt(t, inputs) }) {
		return
	}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAttributionReplay$", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), "KF_TEST_ATTRIBUTION_READER=1")
	cmd.Stdin = bytes.NewReader(raw)
	out, err := cmd.CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte("replayed=48")) {
		t.Fatalf("%v\n%s", err, out)
	}
	for line := range bytes.Lines(out) {
		if bytes.Contains(line, []byte("replayed=48")) {
			t.Log(string(line))
		}
	}
}

func (r *replayCase) publish(t testing.TB) replayInputs {
	return r.publishObjects(t, 1)
}

// Additional objects widen the same 48-member role, without inventing
// new identities or changing the original book transaction.
func (r *replayCase) publishObjects(t testing.TB, objects int) replayInputs {
	ctx := t.Context()
	pins := r.store(t, "pins", true)
	archive := r.store(t, "archive", true)
	base := datasetIn(t, pins, "", "")
	o, err := semantic.KV().Ontology(base)
	if err != nil {
		t.Fatal(err)
	}
	payer := ownership
	payer.Role = "payer"
	studies := map[string]evidence.Archive{}
	provider := func(domain, variant string) semantic.Provider {
		db := r.store(t, domain+variant, true)
		studies[domain+variant] = db
		snap := datasetIn(t, db, domain, variant)
		return serveStudy(t, studyIn(t, db, snap, domain, 2), db, domain, payer)
	}
	registry, billing, changed := provider("registry", ""), provider("billing", ""), provider("billing", "swap")
	payload := []byte("paid")
	seq, err := pins.PutVersioned("txn/1", payload, 1, "payments", 1)
	if err != nil {
		t.Fatal(err)
	}
	src := evidence.Source{Reader: pins, Cut: evidence.Cut{Name: "payments", Position: "1", Refs: []evidence.Ref{evidence.Pin("txn/1", seq, payload)}}}
	events, err := evidence.Capture(ctx, pins, base.Scope(), src)
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	x, err := profile.Build(events, paymentDefinition(t, &calls), 1)
	if err != nil {
		t.Fatal(err)
	}
	items := make([]string, objects)
	items[0] = "book"
	for i := 1; i < objects; i++ {
		items[i] = fmt.Sprintf("item-%d", i)
	}
	queries := map[string]attribution.Query{}
	for i := range 48 * objects {
		queries[fmt.Sprintf("payer/%d", i)] = attribution.Query{Predicate: payer, Key: fmt.Sprintf("m:M%d", i%48), Object: items[i/48]}
	}
	save := func(other semantic.Provider, budget int) string {
		t.Helper()
		plan, err := o.Plan(ctx, semantic.Question{Source: member.Source, Key: "m:M0", Role: payer.Role, Target: account}, registry, other)
		if err != nil {
			t.Fatal(err)
		}
		report, err := plan.Run(ctx, budget)
		if err != nil {
			t.Fatal(err)
		}
		o = report.Ontology
		tr, err := attribution.Track(ctx, x, o, queries, objectRules(&calls, objects)...)
		if err != nil {
			t.Fatal(err)
		}
		id, err := tr.Save(ctx, archive)
		if err != nil {
			t.Fatal(err)
		}
		if r.Proof == "" {
			d, err := tr.Explain("payer/0")
			if err != nil || d.Result == nil || d.Result.Value != profile.True {
				t.Fatal(d, err)
			}
			r.Proof = d.Proof
		}
		return id
	}
	r.Paid = save(billing, 2)
	r.Pending = save(changed, 0)
	r.Conflict = save(changed, 1)
	src.Position = "2"
	src.Refs = nil
	removed, err := events.Advance(ctx, pins, src)
	if err != nil {
		t.Fatal(err)
	}
	r.Removed = removed.ID()
	seq, err = pins.PutVersioned("txn/1", payload, 2, "payments", 1)
	if err != nil || seq != 2 {
		t.Fatal(seq, err)
	}
	src.Position = "3"
	src.Refs = []evidence.Ref{evidence.Pin("txn/1", seq, payload)}
	reissued, err := removed.Advance(ctx, pins, src)
	if err != nil {
		t.Fatal(err)
	}
	r.Reissued = reissued.ID()
	return replayInputs{archive: archive, pins: pins, studies: studies}
}

func (r replayCase) replay(t *testing.T) {
	ctx := t.Context()
	pins, archive := r.store(t, "pins", false), r.store(t, "archive", false)
	registry, billing, changed := r.store(t, "registry", false), r.store(t, "billing", false), r.store(t, "billingswap", false)
	var calls, decodes int
	rules := replayRules(&calls)
	bindings := attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(t, &decodes), Base: pins, Events: pins, Studies: map[string]evidence.Archive{"registry": registry, "billing": billing}}
	restore := func(id string) *attribution.Tracker {
		t.Helper()
		tr, err := attribution.Restore(ctx, archive, id, bindings, rules...)
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}
	start := time.Now()
	tr := restore(r.Paid)
	elapsed := time.Since(start)
	r.resumeFeed(t, archive, bindings, rules)
	d, err := tr.Explain("payer/0")
	if err != nil || d.Proof != r.Proof || len(d.Identity.Evidence) != 2 || d.Result == nil || d.Result.Value != profile.True {
		t.Fatal(d, err)
	}
	for i := range 48 {
		key := fmt.Sprintf("payer/%d", i)
		d, err := tr.Explain(key)
		proof, ok := tr.Graph().Get(key, "proof")
		if err != nil || !ok || string(proof) != d.Proof || d.Identity.State != semantic.Corroborated {
			t.Fatal(key, d, err)
		}
	}
	if id, err := tr.Save(ctx, archive); err != nil || id != r.Paid {
		t.Fatal(id, err)
	}
	same, noop, err := tr.Refresh(ctx, restore(r.Paid).Ontology(), nil)
	if err != nil || same != tr || noop.Rechecked != 0 || noop.Dependencies.Reused != 48 {
		t.Fatal("reopened identical evidence was invalidated", err, noop)
	}
	bad := bindings
	bad.Studies = nil
	reject := func(b attribution.Bindings, rules []dependency.Rule) {
		t.Helper()
		if result, err := attribution.Restore(ctx, archive, r.Paid, b, rules...); err == nil || result != nil {
			t.Fatal("accepted incompatible checkpoint")
		}
	}
	reject(bad, rules)
	bad = bindings
	bad.Events = archive
	reject(bad, rules)
	bad = bindings
	bad.Definition.Revision = "v2"
	reject(bad, rules)
	rules[0].Revision = "v2"
	reject(bindings, rules)
	rules[0].Revision = "1"
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := attribution.Restore(canceled, archive, r.Paid, bindings, rules...); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	bad = bindings
	bad.Model.Revision = "different"
	reject(bad, rules)
	bindings.Studies["billing"] = changed
	if result, err := attribution.Restore(ctx, archive, r.Paid, bindings, rules...); result != nil || err == nil || !strings.Contains(err.Error(), "billing") {
		t.Fatal("missing source not identified", err)
	}
	pending, conflict := restore(r.Pending), restore(r.Conflict)
	if len(conflict.Ontology().ChangedRoles(pending.Ontology())) != 1 {
		t.Fatal("missing study and verified study must differ")
	}
	if calls != 0 || decodes != 0 {
		t.Fatal(calls, decodes)
	}
	for _, tc := range []struct {
		tracker *attribution.Tracker
		state   semantic.IdentityState
		blocked int
	}{{pending, semantic.Pending, 48}, {conflict, semantic.Conflicting, 2}} {
		blocked := 0
		for i := range 48 {
			d, err := tc.tracker.Explain(fmt.Sprintf("payer/%d", i))
			if err != nil {
				t.Fatal(err)
			}
			if d.Identity.State == tc.state && d.Result == nil && d.Proof == "" {
				blocked++
			}
		}
		if blocked != tc.blocked {
			t.Fatal(blocked, tc.state)
		}
	}
	removed, err := evidence.Open(ctx, pins, r.Removed)
	if err != nil {
		t.Fatal(err)
	}
	next, report, err := tr.Refresh(ctx, tr.Ontology(), removed)
	if err != nil || report.Withdrawn["payer/0"] != r.Proof || len(report.Withdrawn) != 1 || report.Rechecked != 1 || calls != 1 || decodes != 0 {
		t.Fatal(report, err, calls, decodes)
	}
	if value, _ := next.Graph().Get("payer/0", "value"); string(value) != string(profile.Unknown) {
		t.Fatal(string(value))
	}
	bindings.Studies["billing"] = billing
	failure := errors.New("publication blocked")
	for _, stage := range []string{"dependency", "attribution"} {
		gate := &rejectPublication{Archive: archive, stage: stage, err: failure}
		if id, err := next.Save(ctx, gate); id != "" || !errors.Is(err, failure) || gate.manifest != (stage == "attribution") {
			t.Fatal("publication order", stage, id, err)
		}
	}
	removedID, err := next.Save(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	resumed := restore(removedID)
	reissued, err := evidence.Open(ctx, pins, r.Reissued)
	if err != nil {
		t.Fatal(err)
	}
	active, delta, err := resumed.Refresh(ctx, resumed.Ontology(), reissued)
	if err != nil || delta.Rechecked != 1 || delta.Dependencies.Reused != 47 || decodes != 1 || calls != 2 {
		t.Fatal(err, delta, calls, decodes)
	}
	decision, err := active.Explain("payer/0")
	if err != nil || decision.Result == nil || decision.Result.Value != profile.True || decision.Proof == r.Proof {
		t.Fatal(err, decision)
	}
	if _, impact, err := tr.Refresh(ctx, conflict.Ontology(), nil); err != nil || impact.Withdrawn["payer/0"] != r.Proof || len(impact.Withdrawn) != 2 {
		t.Fatal(impact, err)
	}
	if old, _ := tr.Explain("payer/0"); old.Proof != r.Proof {
		t.Fatal("prior proof mutated")
	}
	t.Logf("replayed=48 restore=%s rechecked=%d reused=%d", elapsed, report.Rechecked, report.Dependencies.Reused)
}

type replayInputs struct {
	archive, pins evidence.Archive
	studies       map[string]evidence.Archive
}

// A poller may obtain the same checkpoint through a separate read path.
// Isolate the handoff from the cold archive load and provider discovery.
func BenchmarkAttributionReplayHandoff(b *testing.B) {
	r := replayCase{Dir: b.TempDir()}
	inputs := r.publish(b)
	var calls int
	rules := replayRules(&calls)
	bindings := attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(b, &calls), Base: inputs.pins, Events: inputs.pins, Studies: inputs.studies}
	open := func() *attribution.Tracker {
		tr, err := attribution.Restore(b.Context(), inputs.archive, r.Paid, bindings, rules...)
		if err != nil {
			b.Fatal(err)
		}
		return tr
	}
	a, o := open(), open().Ontology()
	var checked int
	b.ReportAllocs()
	for b.Loop() {
		_, report, err := a.Refresh(b.Context(), o, nil)
		if err != nil || len(report.Withdrawn) != 0 || report.Dependencies.Reused != 48 {
			b.Fatal(err, report)
		}
		checked += report.Rechecked
	}
	b.ReportMetric(float64(checked)/float64(b.N), "rechecked/op")
}

type rejectPublication struct {
	evidence.Archive
	stage    string
	err      error
	manifest bool
}

func (a *rejectPublication) PutVersionedIf(k string, n uint64, p []byte, at int64, source string, schema uint32) (uint64, bool, error) {
	if source == "attribution" {
		a.manifest = true
	}
	if source == a.stage {
		return 0, false, a.err
	}
	return a.Archive.PutVersionedIf(k, n, p, at, source, schema)
}

// Open from retained archives. The timer excludes setup and live A2A.
func BenchmarkAttributionRestore(b *testing.B) {
	r := replayCase{Dir: b.TempDir()}
	inputs := r.publish(b)
	var calls int
	rules := replayRules(&calls)
	bindings := attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(b, &calls), Base: inputs.pins, Events: inputs.pins, Studies: inputs.studies}
	samples := make([]time.Duration, b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for j := range samples {
		start := time.Now()
		tr, err := attribution.Restore(b.Context(), inputs.archive, r.Paid, bindings, rules...)
		samples[j] = time.Since(start)
		if err != nil || calls != 0 || tr == nil {
			b.Fatal(err, calls)
		}
	}
	b.StopTimer()
	slices.Sort(samples)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(samples[(len(samples)*p-1)/100])/1000, fmt.Sprintf("p%d-us", p))
	}
}
