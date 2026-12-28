package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"slices"
	"strconv"
	"strings"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Check a citation against the original file, not against generated prose.
func verify(v *dependency.View, query investigation, reply verdict) ([]string, bool) {
	if reply.Number != query.Number || len(reply.Citations) == 0 || len(reply.Citations) > 4 || reply.Counterexample == "" || reply.Title == "" || reply.Reason == "" {
		return nil, false
	}
	var refs []string
	for _, id := range reply.Citations {
		if id < 1 || id > len(query.Evidence) {
			return nil, false
		}
		x := query.Evidence[id-1]
		raw, ok := v.Payload("main", x.Path)
		if !ok || x.ID != id || x.Line < 1 || strings.TrimSpace(x.Code) == "" {
			return nil, false
		}
		lines := strings.Split(string(raw), "\n")
		end := x.Line + strings.Count(x.Code, "\n")
		if end > len(lines) || strings.Join(lines[x.Line-1:end], "\n") != x.Code {
			return nil, false
		}
		refs = append(refs, fmt.Sprintf("%s:%d", x.Path, x.Line))
	}
	return refs, true
}

type record struct {
	Proposal           proposal
	Search, Challenge  investigation
	Support, Objection verdict
}

func reconcile(v *dependency.View, r record) decision {
	a, b := r.Support, r.Objection
	left, lok := verify(v, r.Search, a)
	right, rok := verify(v, r.Challenge, b)
	refs := append(left, right...)
	slices.Sort(refs)
	refs = slices.Compact(refs)
	status := "待核实"
	quiet := false
	if lok && rok && a.State == b.State {
		switch a.State {
		case "covered":
			if len(refs) > 1 {
				status = "已有实现"
				quiet = true
			}
		case "retired":
			if len(r.Search.MissingPaths) == len(r.Proposal.Files) && len(r.Proposal.Files) > 0 {
				status = "原目标已移除"
				quiet = true
				for _, file := range r.Proposal.Files {
					if _, ok := v.Pin("main", file.Filename); ok || file.Status != "modified" || !v.Complete("main") {
						status = "待核实"
						quiet = false
					}
				}
			}
		case "partial":
			status = "部分覆盖"
		case "missing":
			status = "尚未覆盖"
		}
	}
	title, reason := b.Title, b.Reason
	if status == "待核实" {
		title = "核对 " + r.Proposal.Title
		reason = "现有证据不足，保留待办。"
		if lok && rok && a.State != b.State {
			reason = "两轮核对结论不同，请查看反例。"
		}
	}
	return decision{Title: title, Reason: reason, Status: status, Quiet: quiet,
		Detail: "意图 · " + r.Search.Intent + "\n核对 · " + a.Reason + "\n反例与边界 · " + b.Counterexample + "\n依据 · " + strings.Join(refs, "、")}
}

func decide(ctx context.Context, outStream io.Writer, dir string, in input, p []proposal, files map[string]string, a, b []investigation, c, d map[int]verdict) error {
	db, err := kf.NewEmbedded(kf.Options{DataDir: dir + "/data"})
	if err != nil {
		return err
	}
	defer db.Close()
	source := func(name, position string) evidence.Source {
		return evidence.Source{Reader: db, Cut: evidence.Cut{Name: name, Position: position, Complete: true}}
	}
	main := source("main", in.Base)
	put := func(s *evidence.Source, key string, data []byte) error {
		seq, err := db.PutVersioned(key, data, 1, s.Name, 1)
		if err == nil {
			s.Refs = append(s.Refs, evidence.Pin(key, seq, data))
		}
		return err
	}
	// The file manifest includes skipped binary files; they can never prove absence.
	for name, text := range files {
		if err := put(&main, name, []byte(text)); err != nil {
			return err
		}
	}
	sources := []evidence.Source{main}
	var rules []dependency.Rule
	for i, q := range a {
		n := q.Number
		j := slices.IndexFunc(p, func(f proposal) bool { return f.Number == n })
		if j < 0 || c[n].Number != n || d[n].Number != n {
			continue
		}
		key := "pr/" + strconv.Itoa(n)
		data, err := json.Marshal(record{p[j], q, b[i], c[n], d[n]})
		if err != nil {
			return err
		}
		src := source(key, p[j].Head)
		if err := put(&src, key, data); err != nil {
			return err
		}
		sources = append(sources, src)
		rules = append(rules, dependency.Rule{ID: key, Revision: "intent/v2", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			raw, ok := v.Payload(key, key)
			if !ok {
				return nil, dependency.ErrInvalid
			}
			var r record
			if err := json.Unmarshal(raw, &r); err != nil {
				return nil, err
			}
			if v.Position(key) != r.Proposal.Head || v.Position("main") != in.Base {
				return nil, dependency.ErrInvalid
			}
			output, err := json.Marshal(reconcile(v, r))
			return dependency.Fields{"decision": output}, err
		}})
	}
	snapshot, err := evidence.Capture(ctx, db, evidence.Scope{Name: "review", Until: 2}, sources...)
	if err != nil {
		return err
	}
	graph, err := dependency.Build(ctx, dependency.Input{Snapshot: snapshot}, rules...)
	if err != nil {
		return err
	}
	out := map[string]json.RawMessage{}
	for _, r := range rules {
		if raw, ok := graph.Get(r.ID, "decision"); ok {
			out[strings.TrimPrefix(r.ID, "pr/")] = raw
		}
	}
	return json.NewEncoder(outStream).Encode(out)
}
