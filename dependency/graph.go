package dependency

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
)

var ErrInvalid = errors.New("dependency: invalid input or graph")

// Rule order is topological. Bump Revision when the deterministic function changes.
type Rule struct {
	ID, Revision string
	Eval         func(context.Context, *View) (Fields, error)
}

type node struct {
	Values Fields
	Reads  []Read
}

// Graph is immutable. The subscriber index can be shared across branches.
type Graph struct {
	facts       facts
	rules       []Rule
	order       map[string]int
	nodes       nodePages
	subscribers subscriberIndex
}

type Step struct {
	Rule    string
	Causes  []Read
	Changed []string
}

type Report struct {
	Before, After string
	Steps         []Step
	Reused        int
}

func (g *Graph) SnapshotID() string { return g.facts.snapshot.ID() }
func (g *Graph) Get(id, name string) ([]byte, bool) {
	i, ok := g.order[id]
	if !ok {
		return nil, false
	}
	return field(g.nodes.at(i).Values, name)
}

// FieldNames returns a sorted, independent list of published outputs.
// It does not evaluate rules or consult current source heads.
func (g *Graph) FieldNames(id string) []string {
	i, ok := g.order[id]
	if !ok {
		return nil
	}
	return slices.Sorted(maps.Keys(g.nodes.at(i).Values))
}

func (g *Graph) Reads(id string) []Read {
	i, ok := g.order[id]
	if !ok {
		return nil
	}
	return slices.Clone(g.nodes.at(i).Reads)
}

// Subscribers returns direct readers in evaluation order. Their downstream
// consumers are scheduled only if the observed field actually changes.
func (g *Graph) Subscribers(r Read) []string {
	ids := g.subscribers.readers(r)
	out := make([]string, len(ids))
	for j, i := range ids {
		out[j] = g.rules[i].ID
	}
	return out
}

func prepare(in Input, rules []Rule) (*Graph, error) {
	f, err := bind(in)
	if err != nil {
		return nil, err
	}
	g := &Graph{facts: f, rules: slices.Clone(rules), order: map[string]int{}, nodes: newNodePages(len(rules)), subscribers: newSubscribers(len(rules))}
	for i, r := range rules {
		_, duplicate := g.order[r.ID]
		if duplicate || !valid(r.ID) || !valid(r.Revision) || r.Eval == nil {
			return nil, ErrInvalid
		}
		g.order[r.ID] = i
	}
	return g, nil
}

func Build(ctx context.Context, in Input, rules ...Rule) (*Graph, error) {
	g, err := prepare(in, rules)
	if err != nil {
		return nil, err
	}
	for i := range rules {
		n, err := g.evaluate(ctx, i)
		if err != nil {
			return nil, err
		}
		g.nodes.set(i, n)
		for _, r := range n.Reads {
			g.subscribers.add(r, i)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return g, nil
}

func compare(a, b Read) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Source, b.Source), cmp.Compare(a.Key, b.Key))
}

func (g *Graph) evaluate(ctx context.Context, i int) (node, error) {
	if err := ctx.Err(); err != nil {
		return node{}, err
	}
	v := View{g: g, index: i}
	out, err := g.rules[i].Eval(ctx, &v)
	if err == nil {
		err = v.err
	}
	if err != nil {
		return node{}, fmt.Errorf("rule %q: %w", g.rules[i].ID, err)
	}
	values, err := freeze(out)
	if err != nil {
		return node{}, err
	}
	return node{values, v.sortedReads()}, nil
}

func changed(a, b Fields) []string {
	var keys []string
	for k, x := range a {
		if y, ok := b[k]; !ok || !bytes.Equal(x, y) {
			keys = append(keys, k)
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

type queue []int

func (q queue) Len() int           { return len(q) }
func (q queue) Less(i, j int) bool { return q[i] < q[j] }
func (q queue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)        { *q = append(*q, x.(int)) }
func (q *queue) Pop() any          { last := len(*q) - 1; i := (*q)[last]; *q = (*q)[:last]; return i }

func (g *Graph) seeds(f facts, delta *ProjectionDelta, emit func(Read)) error {
	if g.facts.snapshot != f.snapshot {
		d, err := g.facts.snapshot.Diff(f.snapshot)
		if err != nil {
			return err
		}
		membership := map[string]bool{}
		for _, c := range d.Changes {
			p := c.Before
			if p.Seq == 0 {
				p = c.After
			}
			emit(Read{Version, p.Source, p.Key})
			if c.Before.PayloadHash != c.After.PayloadHash {
				emit(Read{Content, p.Source, p.Key})
			}
			if c.Before.Seq == 0 || c.After.Seq == 0 {
				membership[p.Source] = true
			}
		}
		for source := range membership {
			emit(Read{Membership, source, ""})
		}
		for id, c := range f.cuts {
			old := g.facts.cuts[id]
			if old.Complete() != c.Complete() {
				emit(Read{Coverage, id, ""})
			}
			if old.Position() != c.Position() {
				emit(Read{Cursor, id, ""})
			}
		}
	}
	compareAlias := func(id string) {
		for _, key := range changed(g.facts.external.get(id), f.external.get(id)) {
			emit(Read{Projected, id, key})
		}
	}
	if delta != nil {
		for id := range delta.Replace {
			compareAlias(id)
		}
		return nil
	}
	for _, bucket := range g.facts.external {
		for id := range bucket {
			compareAlias(id)
		}
	}
	for _, bucket := range f.external {
		for id := range bucket {
			if g.facts.external.get(id) == nil {
				compareAlias(id)
			}
		}
	}
	return nil
}

// Refresh evaluates each affected rule at most once, in dependency order.
// Only changed output fields enqueue subscribers. Rewiring is independent of
// output equality and becomes visible only in the new graph.
func (g *Graph) Refresh(ctx context.Context, in Input) (*Graph, Report, error) {
	if err := ctx.Err(); err != nil {
		return nil, Report{}, err
	}
	f, err := bind(in)
	if err != nil {
		return nil, Report{}, err
	}
	return g.propagate(ctx, f, nil)
}

func (g *Graph) propagate(ctx context.Context, f facts, delta *ProjectionDelta) (*Graph, Report, error) {
	next := *g
	next.facts = f
	var q queue
	// Collect directly in the report's cause slices. A seed or changed
	// output is emitted once, and each subscriber list contains unique IDs.
	pending := map[int][]Read{}
	emit := func(r Read) {
		for _, i := range g.subscribers.readers(r) {
			if pending[i] == nil {
				heap.Push(&q, i)
			}
			pending[i] = append(pending[i], r)
		}
	}
	if err := g.seeds(f, delta, emit); err != nil {
		return nil, Report{}, err
	}
	report := Report{Before: g.SnapshotID(), After: next.SnapshotID(), Reused: len(g.rules)}
	if len(q) > 0 {
		next.nodes = slices.Clone(g.nodes)
	}
	// The queue pops in topological order. New work can only follow the
	// current rule, so after leaving a page we will never write it again.
	writable := -1
	var edits edgeChanges
	for len(q) > 0 {
		i := heap.Pop(&q).(int)
		n, err := next.evaluate(ctx, i)
		if err != nil {
			return nil, Report{}, err
		}
		old := g.nodes.at(i)
		page := i / nodesPerPage
		if page != writable {
			next.nodes.detach(page, writable)
			writable = page
		}
		next.nodes.set(i, n)
		if !slices.Equal(n.Reads, old.Reads) {
			if edits == nil {
				edits = make(edgeChanges)
			}
			edits.record(i, old.Reads, n.Reads)
		}
		id := g.rules[i].ID
		causes := pending[i]
		slices.SortFunc(causes, compare)
		step := Step{Rule: id, Causes: causes, Changed: changed(old.Values, n.Values)}
		report.Steps = append(report.Steps, step)
		report.Reused--
		for _, k := range step.Changed {
			emit(Read{Output, id, k})
		}
	}
	// The current wave uses the previous graph's subscribers. Publish
	// dynamic dependencies only after all evaluations have succeeded.
	if len(edits) > 0 {
		updated, err := g.subscribers.revise(ctx, edits)
		if err != nil {
			return nil, Report{}, err
		}
		next.subscribers = updated
	}
	if err := ctx.Err(); err != nil {
		return nil, Report{}, err
	}
	return &next, report, nil
}
