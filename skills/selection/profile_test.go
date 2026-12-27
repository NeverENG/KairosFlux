package selection_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/selection"
)

// Two independent agents use the same local key. Only an explicit subject
// and object binding may connect the events, never a matching storage key.
func TestCrossSourceProfile(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	scope := evidence.Scope{Name: "purchase", Until: 100}
	open := func(opts kf.Options) *kf.Engine {
		t.Helper()
		opts.DataDir = t.TempDir()
		db, err := kf.NewEmbedded(opts)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	agent := func(name string) (*kf.Engine, func() *evidence.Snapshot) {
		t.Helper()
		idx, err := semantic.KV().Index(name)
		if err != nil {
			t.Fatal(err)
		}
		db := open(kf.Options{Projection: idx.Projection()})
		archive := open(kf.Options{})
		t.Cleanup(func() { db.Close(); archive.Close() })
		watch, err := idx.Watch(db, semantic.Filter{Contains: []string{"live"}})
		if err != nil {
			t.Fatal(err)
		}
		skill, err := selection.Skill(watch, archive, scope, 20)
		if err != nil {
			t.Fatal(err)
		}
		h, err := a2a.NewHandler("http://localhost", name, "purchase evidence", skill)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		return db, func() *evidence.Snapshot {
			t.Helper()
			s, err := selection.Refresh(ctx, srv.Client(), srv.URL, archive, scope, name)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
	}
	browse, views := agent("browse")
	orders, purchases := agent("orders")
	dst := open(kf.Options{})
	defer dst.Close()
	put := func(db *kf.Engine, key, actor, kind, state string, at int) {
		t.Helper()
		raw := fmt.Sprintf(`{"actor":%q,"kind":%q,"state":%q,"item":"book","at":%d}`, actor, kind, state, at)
		if _, err := db.PutVersioned(key, []byte(raw), int64(at), "fixture", 1); err != nil {
			t.Fatal(err)
		}
	}
	put(browse, "event:1", "Ada", "view", "live", 1)
	put(orders, "event:1", "Ada", "buy", "live", 2)
	put(orders, "event:2", "Ada", "buy", "live", 3)
	put(orders, "event:3", "Ben", "buy", "live", 4)
	left := views()
	join := func() *evidence.Snapshot {
		t.Helper()
		s, err := evidence.Join(ctx, dst, purchases(), left)
		if err != nil || s.Complete() {
			t.Fatal(s, err)
		}
		return s
	}
	initial := join()
	def := profile.Definition{Revision: "purchase/1", Steps: []string{"view", "buy"}, Decode: func(data []byte) (profile.Event, error) {
		var v struct {
			Actor, Kind, Item string
			At                int64
		}
		err := json.Unmarshal(data, &v)
		return profile.Event{Group: profile.Group{Subject: v.Actor, Object: v.Item}, At: v.At, Kind: v.Kind}, err
	}}
	g := profile.Group{Subject: "Ada", Object: "book"}
	index, err := profile.Build(initial, def, 1)
	if err != nil {
		t.Fatal(err)
	}
	first := index.Result(g)
	if first.Value != profile.True || len(first.Certain) != 2 || first.Certain[0].Ref.Source != "browse" || first.Certain[1].Ref.Source != "orders" || first.Certain[1].Ref.Key != "event:1" {
		t.Fatal(first)
	}
	var rules []dependency.Rule
	for _, field := range []string{"value", "proof"} {
		rules = append(rules, dependency.Rule{ID: field, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			data, ok := v.Projected("p", field)
			if !ok {
				return nil, fmt.Errorf("missing %s", field)
			}
			return dependency.Fields{"out": data}, nil
		}})
	}
	tracker, err := index.Track(ctx, map[string]profile.Group{"p": g}, rules...)
	if err != nil {
		t.Fatal(err)
	}
	change := func(key, state string, at int, want profile.Truth, witness string, runs int) {
		t.Helper()
		begin := time.Now()
		put(orders, key, "Ada", "buy", state, at)
		next, report, err := tracker.Refresh(ctx, join())
		if err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(begin)
		got := next.Index().Result(g)
		value, ok := next.Graph().Get("value", "out")
		if !ok || string(value) != string(want) || got.Value != want || got.Complete ||
			len(report.Dependencies.Steps) != runs || len(report.Profile.Delta.Changes) != 1 || len(report.Profile.Groups) != 1 {
			t.Fatal(got, report)
		}
		if (state == "withdrawn" && report.Profile.Decoded != 0) || (state == "live" && report.Profile.Decoded != 1) {
			t.Fatal("unexpected profile decodes", report.Profile)
		}
		if witness != "" && (len(got.Certain) != 2 || got.Certain[1].Ref.Key != witness || got.Certain[1].Ref.Source != "orders") {
			t.Fatal(got)
		}
		if runs == 1 && report.Dependencies.Steps[0].Rule != "proof" {
			t.Fatal(report)
		}
		t.Logf("event=%s state=%s value=%s witness=%s decoded=%d rules=%d elapsed_us=%d", key, state, want, witness, report.Profile.Decoded, runs, elapsed.Microseconds())
		tracker = next
	}
	change("event:1", "withdrawn", 2, profile.True, "event:2", 1)
	change("event:2", "withdrawn", 3, profile.Unknown, "", 2)
	change("event:1", "live", 2, profile.True, "event:1", 2)
	if tracker.Index().Result(g).Certain[1].Ref.Seq == first.Certain[1].Ref.Seq {
		t.Fatal("reinstatement reused the withdrawn revision")
	}
	replay, err := evidence.Open(ctx, dst, initial.ID())
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range first.Certain {
		if data, err := replay.Resolve(m.Ref); err != nil || !json.Valid(data) {
			t.Fatal(m, err)
		}
	}
}
