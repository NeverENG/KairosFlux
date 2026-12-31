package workplace_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Hide summary text at ingestion, then release exactly one requested row
// per round. Each interpretation is replayed and compared to a full scan.
func TestDelayedReviewEvidence(t *testing.T) {
	pattern := os.Getenv("KF_REVIEW_REPORT_GLOB")
	if pattern == "" {
		t.Skip("needs archived reports")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	files, err := filepath.Glob(pattern)
	must(err)
	reports, err := loadAuditReports(files)
	must(err)
	if len(reports) == 0 {
		t.Fatal("no reports")
	}
	ctx := t.Context()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	must(err)
	defer db.Close()
	cut := evidence.Cut{Name: "reports", Position: "0", Complete: true}
	for id, r := range reports {
		raw, err := json.Marshal(map[string]string{"Kind": r.Kind})
		must(err)
		seq, err := db.PutVersioned(id, raw, 1, "reports", 1)
		must(err)
		cut.Refs = append(cut.Refs, evidence.Pin(id, seq, raw))
	}
	snap, err := evidence.Capture(ctx, db, evidence.Scope{Name: "delay", Until: int64(len(reports) + 2)}, evidence.Source{Cut: cut, Reader: db})
	must(err)
	root, err := branch.Create(ctx, db, "0", "test", dependency.Input{Snapshot: snap})
	must(err)
	var heads []*branch.Branch
	for i, filter := range []string{".+", "^go$"} {
		x := semantic.Experiment{Schema: semantic.ContextSchema{"reports": {"scope": {Path: "/Kind", Pattern: filter}, "summary": {Path: "/Checked", Pattern: "常规和边界用例各通过"}}}, Rule: belief.Implication{If: belief.Attribute{Source: "reports", Field: "scope", Value: "true"}, Then: belief.Attribute{Source: "reports", Field: "summary", Value: "true"}}, Policy: belief.Policy{MinDiscovery: 1, MinValidation: 1}}
		h, err := root.Fork(ctx, fmt.Sprintf("0-%d", i))
		must(err)
		p, b, err := x.Stage(ctx, db, h, "tester", "claim")
		must(err)
		if b.Verification().State != belief.Inconclusive {
			t.Fatal("absence treated as evidence")
		}
		h, err = p.Apply(ctx)
		must(err)
		heads = append(heads, h)
	}
	resolved := map[string]bool{}
	var calls, inspected int
	needs, changed, reused := 0, 0, 0
	for round := 1; round <= len(reports); round++ {
		reqs, err := semantic.PlanExperimentRefresh(ctx, db, heads, "claim", 1)
		must(err)
		if len(reqs) != 1 || reqs[0].Pin == nil || resolved[reqs[0].Key] {
			t.Fatal(reqs)
		}
		req := reqs[0]
		report := reports[req.Key]
		expected := 1
		if report.Kind == "go" {
			expected++
		}
		if len(req.Needs) != expected {
			t.Fatal(req)
		}
		needs += expected
		raw, err := json.Marshal(report)
		must(err)
		n, ok, err := db.PutVersionedIf(req.Key, req.Pin.Seq, raw, int64(round+1), "reports", 1)
		must(err)
		if !ok {
			t.Fatal("refresh failed")
		}
		if _, written, err := db.PutVersionedIf(req.Key, req.Pin.Seq, raw, int64(round+1), "reports", 1); err != nil || written {
			t.Fatal("stale retry", err)
		}
		resolved[req.Key] = true
		for j, pin := range cut.Refs {
			if pin.Key == req.Key {
				cut.Refs[j] = evidence.Pin(req.Key, n, raw)
			}
		}
		cut.Position = fmt.Sprint(round)
		snap, err = snap.Advance(ctx, db, evidence.Source{Cut: cut, Reader: db})
		must(err)
		root, err = branch.Create(ctx, db, cut.Position, "tester", dependency.Input{Snapshot: snap})
		must(err)
		for i, h := range heads {
			dst, err := root.Fork(ctx, fmt.Sprintf("%d-%d", round, i))
			must(err)
			p, r, err := semantic.ReplayExperiment(ctx, db, h, dst, "tester", "claim")
			must(err)
			dst, err = p.Apply(ctx)
			must(err)
			heads[i], err = branch.Open(ctx, db, dst.Name())
			must(err)
			x, got, err := semantic.OpenExperiment(ctx, db, heads[i], "claim")
			must(err)
			m, err := x.Schema.Miner()
			must(err)
			full, err := m.TestRule(ctx, db, snap, x.Rule, x.Policy)
			must(err)
			diff, err := full.Compare(got)
			must(err)
			if len(diff.Changes) != 0 || full.Verification() != got.Verification() {
				t.Fatal("replay mismatch")
			}
			want := belief.Contradicts
			if strings.Contains(report.Checked, "常规和边界用例各通过") {
				want = belief.Supports
			}
			if i == 1 && report.Kind != "go" {
				want = belief.Outside
			}
			w, ok := got.Explain(req.Key)
			if !ok || w.Verdict != want {
				t.Fatal(w, want)
			}
			decode := m.Decode
			m.Decode = func(source string, raw []byte) (map[string]string, error) {
				calls++
				return decode(source, raw)
			}
			attrs, err := m.Inspect(got, req.Key)
			must(err)
			inspected++
			if len(attrs) != 2 && want != belief.Outside || want == belief.Outside && len(attrs) != 1 {
				t.Fatal(attrs)
			}
			if want == belief.Outside {
				if len(r.Impact.Changes) != 0 {
					t.Fatal("unobserved field changed verdict")
				}
			} else if len(r.Impact.Changes) != 1 || r.Impact.Changes[0] != (belief.VerdictChange{Key: req.Key, Before: belief.Unknown, After: want}) {
				t.Fatal(r.Impact.Changes)
			}
			changed += len(r.Impact.Changes)
			reused += r.Impact.Reused
		}
	}
	pending, err := semantic.PlanExperimentRefresh(ctx, db, heads, "claim", 1)
	must(err)
	if inspected != calls {
		t.Fatal("repeated decode", inspected, calls)
	}
	if len(pending) != 0 || changed != needs {
		t.Fatal(pending, changed, needs)
	}
	t.Logf("inspections=%d decode calls=%d", inspected, calls)
	t.Logf("rows=%d requests=%d verdict transitions=%d reused=%d pending=%d", len(reports), len(resolved), changed, reused, len(pending))
}
