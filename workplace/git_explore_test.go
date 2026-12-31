package workplace_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

const gitChangeCodes = "AMDTUXB"

type commitRow struct {
	key, title, body string
	files, status    []string
}

// With -z, an empty field starts each commit. File names are never split
// on whitespace, quoted by Git, or interpreted as commit headers.
func parseGitRows(raw []byte) ([]commitRow, error) {
	var rows []commitRow
	fields := bytes.Split(raw, []byte{0})
	if len(fields) < 2 || len(fields[len(fields)-1]) != 0 {
		return nil, errors.New("truncated git history")
	}
	fields = fields[:len(fields)-1]
	for len(fields) > 0 {
		if len(fields) < 4 || len(fields[0]) != 0 || (len(fields[1]) != 40 && len(fields[1]) != 64) {
			return nil, errors.New("unexpected git record")
		}
		row := commitRow{string(fields[1]), string(fields[2]), string(fields[3]), []string{}, nil}
		fields = fields[4:]
		for len(fields) > 0 && len(fields[0]) > 0 {
			status := fields[0]
			if len(row.files) == 0 {
				status = bytes.TrimPrefix(status, []byte("\n"))
			}
			if len(status) != 1 || !strings.Contains(gitChangeCodes, string(status)) || len(fields) < 2 {
				return nil, errors.New("unexpected git status")
			}
			row.status = append(row.status, string(status))
			item := fields[1]
			if !utf8.Valid(item) || len(item) == 0 {
				return nil, errors.New("unrepresentable git path")
			}
			row.files = append(row.files, string(item))
			fields = fields[2:]
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// Opt-in integration fixture. Only the adapter knows about Git.
func TestExploreGitHistory(t *testing.T) {
	if os.Getenv("KF_GIT_EXPLORE") != "1" {
		t.Skip("set KF_GIT_EXPLORE=1 in a Git checkout")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	repo := os.Getenv("KF_GIT_REPO")
	if repo == "" {
		repo = "."
	}
	raw, err := exec.CommandContext(ctx, "git", "-C", repo, "log", "-z", "--reverse", "--topo-order", "--no-merges", "--format=%x00%H%x00%s%x00%b", "--name-status", "--no-renames", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parseGitRows(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) < 2 {
		t.Fatal("need at least two non-merge commits")
	}
	split := min(200, len(rows)*2/3)
	idx, err := workplace.NewIndex(semantic.KV(), "message", "diff")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	w, err := workplace.Create(ctx, db, "history")
	if err != nil {
		t.Fatal(err)
	}
	msg, err := w.Source("message")
	if err != nil {
		t.Fatal(err)
	}
	changes, err := w.Source("diff")
	if err != nil {
		t.Fatal(err)
	}
	added := os.Getenv("KF_GIT_INFER") == "added"
	sparse := os.Getenv("KF_GIT_INFER") == "sparse"
	if sparse {
		// Simulate one unavailable status per multi-file commit in memory.
		for i := range rows {
			if len(rows[i].files) > 1 {
				rows[i].status[0] = ""
			}
		}
	}
	budget := len(rows)
	batched := os.Getenv("KF_GIT_INFER") == "budget"
	if batched {
		budget = 4
	}
	recoverGaps := batched || os.Getenv("KF_GIT_INFER") == "recover"
	original := map[string][]string{}
	if recoverGaps {
		// Simulate a delayed status feed after learning on the initial cut.
		for i := split; i < len(rows); i++ {
			original[rows[i].key] = rows[i].status
			rows[i].status = make([]string, len(rows[i].files))
		}
	}
	contrast := os.Getenv("KF_GIT_INFER") == "contrast"
	refine := contrast || os.Getenv("KF_GIT_INFER") == "refine"
	conditions := refine || recoverGaps || sparse || os.Getenv("KF_GIT_INFER") == "conditions"
	grow := refine || os.Getenv("KF_GIT_INFER") == "grow"
	extend := grow || os.Getenv("KF_GIT_INFER") == "extend"
	branchGaps := os.Getenv("KF_GIT_INFER") == "branch-refresh"
	if branchGaps {
		// Simulate a delayed status feed only on the initial branch cut.
		for i := 0; i < split; i++ {
			original[rows[i].key] = rows[i].status
			rows[i].status = make([]string, len(rows[i].files))
		}
	}
	forks := branchGaps || os.Getenv("KF_GIT_INFER") == "branches"
	objects := forks || extend || added || conditions || os.Getenv("KF_GIT_INFER") == "objects"
	nested := objects || os.Getenv("KF_GIT_INFER") == "nested"
	manifest := map[string]map[string]string{"message": {}, "diff": {}}
	write := func(batch []commitRow) error {
		for _, row := range batch {
			key, title := row.key, row.title
			message := []byte(title)
			if nested {
				if !utf8.ValidString(title) || !utf8.ValidString(row.body) {
					return errors.New("invalid UTF-8 commit message")
				}
				doc, err := json.Marshal(map[string]any{"commit": map[string]string{"subject": title, "body": row.body}})
				if err != nil {
					return err
				}
				message = doc
			}
			var files any = row.files
			if objects {
				files = row.entries()
			}
			doc, err := json.Marshal(map[string]any{"changes": map[string]any{"paths": strings.Join(row.files, "\n"), "files": files}})
			if err != nil {
				return err
			}
			manifest["message"][key] = evidence.Pin(key, 1, message).PayloadHash
			manifest["diff"][key] = evidence.Pin(key, 1, doc).PayloadHash
			for _, item := range []struct {
				store   workplace.Store
				payload []byte
			}{{msg, message}, {changes, doc}} {
				if _, written, err := item.store.PutVersionedIf(key, 0, item.payload, 1, "git", 1); err != nil {
					return err
				} else if !written {
					return errors.New("duplicate commit")
				}
			}
		}
		return nil
	}
	if err := write(rows[:split]); err != nil {
		t.Fatal(err)
	}
	auto := nested || os.Getenv("KF_GIT_INFER") == "all"
	schema := semantic.ContextSchema{}
	if !auto {
		schemaPath := os.Getenv("KF_GIT_SCHEMA")
		if schemaPath == "" {
			schemaPath = "testdata/git-context.json"
		}
		def, err := os.ReadFile(schemaPath)
		if err != nil {
			t.Fatal(err)
		}

		decoder := json.NewDecoder(bytes.NewReader(def))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&schema); err != nil {
			t.Fatal(err)
		}
		if decoder.Decode(new(any)) != io.EOF {
			t.Fatal("trailing schema data")
		}
	}
	expectedDocs := map[string]int{}
	plan := workplace.Plan{CatalogName: "changes", Domain: "message", References: []string{"diff"}, Limit: len(rows) + 1, Scope: evidence.Scope{Name: "history", Until: 2}, MinDistinct: 2}
	if auto || os.Getenv("KF_GIT_INFER") == "1" {
		// Seed the vocabulary before importing later commits. No title dictionary
		// or holdout payload may participate in feature selection.
		delete(schema, "message")
		stop := errors.New("vocabulary frozen")
		err = idx.Follow(ctx, w, plan, func(ctx context.Context, u workplace.Update) error {
			v := semantic.TextVocabulary{MinDocuments: 3, Limit: 48, MaxDistinct: 50000}
			infer := v.InferTextFeatures
			if nested {
				infer = v.InferJSONTextFeatures
			}
			terms, err := infer(ctx, u.Snapshot, "message")
			if err != nil {
				return err
			}
			if len(terms) == 0 {
				return errors.New("insufficient recurring terms")
			}
			schema["message"] = map[string]semantic.Feature{}
			for _, term := range terms {
				schema["message"][term.Text] = term.Feature
			}
			t.Logf("inferred %d message features", len(terms))
			if auto {
				pv := semantic.TextVocabulary{MinDocuments: 3, Limit: 24, MaxDistinct: 50000}
				inferPaths := pv.InferPathFeatures
				if conditions {
					inferPaths = pv.InferPathConditions
				}
				paths, err := inferPaths(ctx, u.Snapshot, "message", "diff")
				if err != nil {
					return err
				}
				if len(paths) == 0 {
					return errors.New("insufficient recurring path features")
				}
				schema["diff"] = map[string]semantic.Feature{}
				for _, term := range paths {
					if added {
						term.Feature.WherePath = "/status"
						term.Feature.WherePattern = "^A$"
						term.Text = "added " + term.Text
					}
					schema["diff"][term.Text] = term.Feature
					if conditions {
						expectedDocs[term.Text] = term.Documents
					}
				}
				t.Logf("inferred %d array features", len(paths))
			}
			return stop
		})
		if !errors.Is(err, stop) {
			t.Fatal(err)
		}
	}
	x := workplace.Exploration{Schema: schema, Policy: belief.Policy{MinDiscovery: 3, MinValidation: 1}, Limit: 32, Select: func(r belief.Implication) bool {
		return r.If.Value == "true" && r.Then.Source == "diff" && r.Then.Value == "true"
	}}
	done := errors.New("done")
	x.Manifest = func() map[string]map[string]string { return manifest }
	byKey := map[string]*commitRow{}
	for i := range rows {
		byKey[rows[i].key] = &rows[i]
	}
	miner, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	var baseline, head *evidence.Snapshot
	round, wantRounds := 0, 2
	pending := map[string]bool{}
	previous := map[string][]string{}
	last := map[string]*belief.Belief{}
	liveChanges := map[string][]belief.VerdictChange{}
	refreshed := map[string]bool{}
	err = idx.Explore(ctx, w, plan, x, nil, func(ctx context.Context, u workplace.Update, results []belief.Finding) error {
		round++
		if extend {
			if round == 1 {
				baseline = u.Snapshot
			}
			head = u.Snapshot
		}
		t.Logf("round %d rows %d tracked %d", round, len(manifest["message"]), len(results))
		if forks {
			if len(results) == 0 {
				t.Fatal("no hypothesis to fork")
			}
			r := results[0]
			s, err := evidence.Open(ctx, w.Archive(), r.Belief.SnapshotID())
			if err != nil {
				t.Fatal(err)
			}
			if round == 1 {
				checkExperimentForks(t, ctx, w.Archive(), s, semantic.Experiment{Schema: schema, Rule: r.Rule, Policy: x.Policy})
				if branchGaps {
					batch := branchRefreshPlan(t, ctx, w.Archive(), "", len(rows))
					if len(batch) == 0 {
						t.Fatal("missing delayed status requests")
					}
					for _, req := range batch {
						row := byKey[req.Key]
						if req.Source != "diff" || req.Pin == nil || len(req.Needs) != 2 || row == nil || len(original[req.Key]) == 0 || refreshed[req.Key] {
							t.Fatal(req)
						}
						refreshed[req.Key] = true
						row.status = original[req.Key]
						doc, err := json.Marshal(map[string]any{"changes": map[string]any{"paths": strings.Join(row.files, "\n"), "files": row.entries()}})
						if err != nil {
							t.Fatal(err)
						}
						n, written, err := changes.PutVersionedIf(req.Key, req.Pin.Seq, doc, 2, "git", 1)
						if err != nil || !written {
							t.Fatal("stale refresh", err)
						}
						manifest["diff"][req.Key] = evidence.Pin(req.Key, n, doc).PayloadHash
					}
					t.Logf("branch refresh: %d missing observations, %d distinct writes", 2*len(batch), len(batch))
				}
			} else {
				replayed := checkExperimentReplay(t, ctx, w.Archive(), s)
				if branchGaps {
					if pending := branchRefreshPlan(t, ctx, w.Archive(), "next-", len(rows)); len(pending) != 0 {
						t.Fatal("still missing", pending)
					}
					for _, r := range replayed {
						var support, refute int
						for _, change := range r.Impact.Changes {
							if !refreshed[change.Key] {
								continue
							}
							if change.Before != belief.Unknown {
								t.Fatal(change)
							}
							switch change.After {
							case belief.Supports:
								support++
							case belief.Contradicts:
								refute++
							default:
								t.Fatal(change)
							}
						}
						if support+refute != len(refreshed) {
							t.Fatal("lost observations")
						}
						t.Logf("branch resolved unknown: supports=%d contradicts=%d", support, refute)
					}
				}
			}
		}
		current := map[string]*belief.Belief{}
		for _, r := range results {
			current[r.Belief.ID()] = r.Belief
			if recoverGaps && len(r.Impact.Changes) > 0 {
				liveChanges[r.Belief.ID()] = r.Impact.Changes
			}
			if r.Impact.Before != "" && (len(r.Impact.Checked) > 0 || len(r.Impact.Removed) > 0 || len(r.Impact.Changes) > 0) {
				checkVerdictChanges(t, last[r.Belief.ParentID()], r)
			}
			v := r.Belief.Verification()
			if recoverGaps && round > 2 && r.Impact.Before != "" {
				for _, key := range previous[r.Belief.ParentID()] {
					w, found := r.Belief.Explain(key)
					if !found || w.Verdict != belief.Supports && w.Verdict != belief.Contradicts {
						t.Fatal("unresolved witness", w)
					}
				}
				delete(previous, r.Belief.ParentID())
				for _, key := range r.Impact.Checked {
					if !pending[key] {
						t.Fatal("unrequested recheck", key)
					}
				}
			}
			if !v.Complete {
				t.Fatal("incomplete inventory", r.Rule)
			}
			if round == 2 && r.Impact.Before != "" {
				expected := split
				for key := range refreshed {
					w, ok := last[r.Belief.ParentID()].Explain(key)
					if !ok {
						t.Fatal("missing prior case", key)
					}
					for _, pin := range w.Pins {
						if pin.Source == "diff" {
							expected--
							if !slices.Contains(r.Impact.Checked, key) {
								t.Fatal("missed refreshed dependency", key)
							}
							break
						}
					}
				}
				if r.Impact.Reused != expected {
					t.Fatal("unexpected reuse", r.Impact.Reused, expected)
				}
			}
			t.Logf("%s => %s %s -> %s supports %d/%d contradictions %d/%d checked %d reused %d", r.Rule.If.Field, r.Rule.Then.Field, r.Impact.Before, v.State, v.Discovery.Supports, v.Validation.Supports, v.Discovery.Contradicts, v.Validation.Contradicts, len(r.Impact.Checked), r.Impact.Reused)
			if r.Impact.Before == belief.Supported && v.State == belief.Refuted {
				prev, ok, err := r.Belief.Previous(ctx)
				if err != nil || !ok || prev.Verification().State != belief.Supported {
					t.Fatal("missing history", err)
				}
			}
			if v.State == belief.Refuted {
				for _, w := range r.Belief.Counterexamples(3) {
					observations, err := schema.Trace(r.Belief, w.Key)
					if err != nil || len(observations) != 2 {
						t.Fatal(observations, err)
					}
					if added || conditions {
						checkConditionTrace(t, byKey[w.Key], r.Rule.Then, observations[1], schema["diff"])
					}
					detail, err := json.Marshal(observations)
					if err != nil {
						t.Fatal(err)
					}
					t.Log("counterexample", w.Key, "pins", len(w.Pins), "observations", string(detail))
				}
			}
		}
		last = current
		if round == 1 {
			return write(rows[split:])
		}
		if len(previous) != 0 {
			t.Fatal("missing refreshed lineage", previous)
		}
		var batch []belief.RefreshRequest
		if recoverGaps {
			var err error
			batch, err = miner.PlanRefresh(ctx, results, budget)
			if err != nil || len(batch) > budget {
				t.Fatal(batch, err)
			}
		}
		if len(batch) > 0 {
			wantRounds++
			clear(pending)
			requests := 0
			for _, req := range batch {
				if req.Source != "diff" || req.Pin == nil || refreshed[req.Key] {
					t.Fatal("invalid refresh", req)
				}
				key, seq := req.Key, req.Pin.Seq
				pending[key] = true
				refreshed[key] = true
				for _, need := range req.Needs {
					previous[need.BeliefID] = append(previous[need.BeliefID], key)
					requests++
				}
				row := byKey[key]
				if len(original[key]) == 0 {
					t.Fatal("no original status", key)
				}
				row.status = original[key]
				doc, err := json.Marshal(map[string]any{"changes": map[string]any{"paths": strings.Join(row.files, "\n"), "files": row.entries()}})
				if err != nil {
					return err
				}
				next, written, err := changes.PutVersionedIf(key, seq, doc, 2, "git", 1)
				if err != nil || !written {
					t.Fatal("conditional refresh failed", key, err)
				}
				manifest["diff"][key] = evidence.Pin(key, next, doc).PayloadHash
			}
			t.Logf("refresh %d missing observations from %d records", requests, len(batch))
			return nil
		}
		if recoverGaps {
			keys := make([]string, len(rows))
			for i, row := range rows {
				keys[i] = row.key
			}
			n := 0
			for _, r := range results {
				reopened, err := belief.Open(ctx, w.Archive(), r.Belief.ID(), miner.Program())
				if err != nil {
					t.Fatal(err)
				}
				page, err := reopened.CaseHistory(ctx, keys, round)
				if err != nil || page.Next != "" {
					t.Fatal("incomplete case history", err)
				}
				for _, rev := range page.Revisions {
					if rev.Parent == "" {
						continue
					}
					if !slices.Equal(liveChanges[rev.Revision], rev.Changes) {
						t.Fatal("history differs from live changes", rev.Revision)
					}
					n += len(rev.Changes)
					delete(liveChanges, rev.Revision)
				}
			}
			if len(liveChanges) != 0 {
				t.Fatal("missing archived changes", len(liveChanges))
			}
			t.Logf("replayed %d case changes across %d judgments", n, len(results))
		}
		if added || conditions {
			// Compare against a direct scan only after the study is frozen.
			checkFileConditions(t, rows, schema["diff"], split, expectedDocs)
		}
		return done
	})
	if !errors.Is(err, done) || round != wantRounds {
		t.Fatal(round, err)
	}
	if extend {
		v := semantic.TextVocabulary{MinDocuments: 3, Limit: 48, MaxDistinct: 50000}
		expanded, terms, err := v.ExtendText(ctx, baseline, head, "message", schema)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("extension found %d additional features", len(terms))
		newPaths := map[string]bool{}
		if grow {
			pv := semantic.TextVocabulary{MinDocuments: 3, Limit: 24, MaxDistinct: 50000}
			var paths []semantic.TextTerm
			expanded, paths, err = pv.ExtendPaths(ctx, baseline, head, "message", "diff", expanded)
			if err != nil {
				t.Fatal(err)
			}
			for _, term := range paths {
				newPaths[term.Text] = true
				pattern := regexp.MustCompile(term.Feature.Pattern)
				hits := 0
				for _, row := range rows[split:] {
					if belief.ValidationKey(row.key) {
						continue
					}
					for _, file := range row.files {
						if pattern.MatchString(file) {
							hits++
							break
						}
					}
				}
				if hits != term.Documents {
					t.Fatal("incorrect changed document count", term, hits)
				}
				t.Log("additional path", term.Text, hits)
			}
			t.Logf("extension found %d additional path features", len(paths))
		}
		guards := map[string]semantic.Feature{}
		if refine {
			pv := semantic.TextVocabulary{MinDocuments: 3, Limit: 24, MaxDistinct: 50000}
			var extra []semantic.TextTerm
			expanded, extra, err = pv.ExtendPathConditions(ctx, baseline, head, "message", "diff", expanded)
			if err != nil {
				t.Fatal(err)
			}
			hits := map[string]int{}
			for _, term := range extra {
				guards[term.Text] = term.Feature
				hits[term.Text] = term.Documents
				t.Log("new condition", term.Text, term.Documents)
			}
			t.Logf("extension found %d additional conditions", len(extra))
			if len(extra) == 0 {
				return
			}
			checkFileConditions(t, rows[split:], guards, len(rows)-split, hits)
		}
		if len(terms) == 0 && len(newPaths) == 0 && len(guards) == 0 {
			return
		}
		original, err := schema.Miner()
		if err != nil || original.Revision != miner.Revision {
			t.Fatal("old vocabulary changed", err)
		}
		fresh := map[string]bool{}
		for _, term := range terms {
			fresh[term.Text] = true
		}
		next := x
		next.Schema = expanded
		next.Select = func(r belief.Implication) bool {
			if refine {
				_, ok := guards[r.Then.Field]
				return ok && x.Select(r)
			}
			return (fresh[r.If.Field] || newPaths[r.Then.Field]) && x.Select(r)
		}
		err = idx.Explore(ctx, w, plan, next, nil, func(ctx context.Context, u workplace.Update, results []belief.Finding) error {
			if u.Snapshot.ID() != head.ID() {
				t.Fatal("study snapshot changed")
			}
			counts := map[belief.State]int{}
			for _, r := range results {
				if !next.Select(r.Rule) || r.Belief.ParentID() != "" || r.Belief.Hypothesis().Revision == miner.Revision {
					t.Fatal("mixed schema lineages")
				}
				state := r.Belief.Verification().State
				counts[state]++
				t.Log("new candidate", r.Rule.If.Field, r.Rule.Then.Field, state)
				if state == belief.Refuted {
					witness := r.Belief.Counterexamples(1)
					if len(witness) != 1 {
						t.Fatal("missing counterexample")
					}
					if obs, err := expanded.Trace(r.Belief, witness[0].Key); err != nil || len(obs) != 2 {
						t.Fatal(obs, err)
					}
				}
			}
			t.Log("extension judgments", len(results), counts)
			if contrast {
				testGitAssociations(t, ctx, w.Archive(), u.Snapshot, expanded, guards)
			}
			return done
		})
		if !errors.Is(err, done) {
			t.Fatal(err)
		}
	}
}

func TestGitRowsPreservePaths(t *testing.T) {
	id := strings.Repeat("a", 40)
	rows, err := parseGitRows([]byte("\x00" + id + "\x00title\x1e\x00body\nnext\x00\nM\x00first.go\nsecond.md\x00A\x00 last \x00\x00" + id + "\x00\x00\x00"))
	if err != nil || len(rows) != 2 || rows[0].title != "title\x1e" || rows[0].body != "body\nnext" || strings.Join(rows[0].status, "") != "MA" || len(rows[0].files) != 2 || rows[0].files[0] != "first.go\nsecond.md" || rows[0].files[1] != " last " || len(rows[1].files) != 0 {
		t.Fatal(rows, err)
	}
}

func (row commitRow) entries() []map[string]string {
	items := make([]map[string]string, len(row.files))
	for i, path := range row.files {
		items[i] = map[string]string{"path": path}
		if row.status[i] != "" {
			items[i]["status"] = row.status[i]
		}
	}
	return items
}

func checkFileConditions(t *testing.T, rows []commitRow, defs map[string]semantic.Feature, split int, expectedDocs map[string]int) {
	t.Helper()
	m, err := (semantic.ContextSchema{"diff": defs}).Miner()
	if err != nil {
		t.Fatal(err)
	}
	patterns := map[string]*regexp.Regexp{}
	guards := map[string]*regexp.Regexp{}
	for name, def := range defs {
		if def.ItemPath != "/path" || def.WherePath != "/status" {
			t.Fatal("unexpected inferred fields", def)
		}
		patterns[name] = regexp.MustCompile(def.Pattern)
		guards[name] = regexp.MustCompile(def.WherePattern)
	}
	splitMatches, confirmed, unknown, recovered := 0, 0, 0, 0
	docs := map[string]int{}
	for index, row := range rows {
		data, err := json.Marshal(map[string]any{"changes": map[string]any{"files": row.entries()}})
		if err != nil {
			t.Fatal(err)
		}
		got, err := m.Decode("diff", data)
		if err != nil {
			t.Fatal(err)
		}
		for name, re := range patterns {
			anyPath, anyStatus, same, gap := false, false, false, false
			for i, path := range row.files {
				hit := re.MatchString(path)
				gap = gap || hit && row.status[i] == ""
				matched := guards[name].MatchString(row.status[i])
				anyPath = anyPath || hit
				anyStatus = anyStatus || matched
				same = same || (hit && matched)
			}
			want := "false"
			if same {
				want = "true"
				confirmed++
				if index < split && !belief.ValidationKey(row.key) {
					docs[name]++
					if row.status[0] == "" {
						recovered++
					}
				}
			} else if gap {
				unknown++
				want = ""
			} else if anyPath && anyStatus {
				splitMatches++
			}
			if got[name] != want {
				t.Fatal(row.key, name, got[name], same)
			}
		}
	}
	for name, n := range expectedDocs {
		if docs[name] != n {
			t.Fatal("discovery support differs from direct scan", name, n, docs[name])
		}
	}
	t.Logf("unknown %d, discovery hits in partial records %d", unknown, recovered)
	t.Logf("same-item checks %d confirmed %d split matches excluded %d", len(rows)*len(defs), confirmed, splitMatches)
}

func checkConditionTrace(t *testing.T, row *commitRow, expected belief.Attribute, obs semantic.Observation, defs map[string]semantic.Feature) {
	t.Helper()
	if row == nil {
		t.Fatal("missing original commit")
	}
	c := obs.Condition
	if len(row.files) == 0 {
		if c != nil {
			t.Fatal("empty commit has an item sample")
		}
		return
	}
	if c == nil || c.Index < 0 || c.Index >= len(row.files) || !c.ItemKnown {
		t.Fatal("missing condition evidence", row.key, c)
	}
	path, status := row.files[c.Index], row.status[c.Index]
	f := defs[expected.Field]
	hit := regexp.MustCompile(f.Pattern).MatchString(path)
	pass := regexp.MustCompile(f.WherePattern).MatchString(status)
	if (!obs.Truncated && obs.Sample != path) || c.WhereKnown != (status != "") || c.WhereSample != status || c.ItemMatched != hit || c.WhereMatched != pass || hit && pass {
		t.Fatal("counterexample disagrees with original item", row.key, path, status, obs, c)
	}
}

// Check the incremental report against both pinned revisions, including
// corrections that did not change the overall judgment.
func checkVerdictChanges(t *testing.T, old *belief.Belief, r belief.Finding) {
	t.Helper()
	if old == nil {
		t.Fatal("missing previous revision")
	}
	byKey := map[string]belief.VerdictChange{}
	for i, c := range r.Impact.Changes {
		if c.Before == c.After || i > 0 && r.Impact.Changes[i-1].Key >= c.Key {
			t.Fatal("invalid correction", c)
		}
		byKey[c.Key] = c
		if c.Before == belief.Unknown || c.After == belief.Contradicts {
			t.Logf("case change %s %q -> %q overall %s -> %s", c.Key, c.Before, c.After, r.Impact.Before, r.Impact.After)
		}
	}
	for _, keys := range [][]string{r.Impact.Checked, r.Impact.Removed} {
		for _, key := range keys {
			before, _ := old.Explain(key)
			after, _ := r.Belief.Explain(key)
			c, found := byKey[key]
			if found != (before.Verdict != after.Verdict) || found && (c.Before != before.Verdict || c.After != after.Verdict) {
				t.Fatal("incorrect case change", key, c)
			}
			delete(byKey, key)
		}
	}
	if len(byKey) > 0 {
		t.Fatal("unexpected case changes", byKey)
	}
}

func testGitAssociations(t *testing.T, ctx context.Context, archive evidence.Archive, snapshot *evidence.Snapshot, schema semantic.ContextSchema, guards map[string]semantic.Feature) {
	t.Helper()
	m, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := m.Associations(ctx, snapshot, "message", "diff", 3, 50000)
	if err != nil {
		t.Fatal(err)
	}
	var selected []belief.Association
	for _, a := range rows {
		if _, ok := guards[a.With.Rule.Then.Field]; ok {
			selected = append(selected, a)
		}
	}
	t.Logf("associations with new conditions %d", len(selected))
	for _, a := range selected[:min(len(selected), 5)] {
		var validation [2]belief.Counts
		for i, p := range []belief.Proposal{a.With, a.Without} {
			b, err := belief.Verify(ctx, archive, snapshot, p.Hypothesis, m.Program(), belief.Policy{MinDiscovery: 3, MinValidation: 1})
			if err != nil {
				t.Fatal(err)
			}
			v := b.Verification()
			validation[i] = v.Validation
			if v.Discovery.Supports != p.Support || v.Discovery.Contradicts != []int{a.WithMisses, a.WithoutMisses}[i] {
				t.Fatal("inconsistent discovery counts", a, v)
			}
			if i == 0 {
				examples := b.Counterexamples(1)
				if v.State != belief.Refuted || len(examples) != 1 {
					t.Fatal("exception omitted", a)
				}
				obs, err := schema.Trace(b, examples[0].Key)
				if err != nil || len(obs) != 2 || obs[1].Value != "false" {
					t.Fatal(obs, err)
				}
				t.Log("strict counterexample", examples[0].Key)
			}
		}
		t.Logf("contrast %s => %s discovery %d/%d vs %d/%d holdout %d/%d vs %d/%d", a.With.Rule.If.Field, a.With.Rule.Then.Field, a.With.Support, a.With.Support+a.WithMisses, a.Without.Support, a.Without.Support+a.WithoutMisses, validation[0].Supports, validation[0].Supports+validation[0].Contradicts, validation[1].Supports, validation[1].Supports+validation[1].Contradicts)
	}
}
