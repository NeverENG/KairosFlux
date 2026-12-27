package dependency

import (
	"context"
	"errors"
	"math/rand"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
)

func TestReaderToggles(t *testing.T) {
	rng := rand.New(rand.NewSource(1227))
	for range 512 {
		var old, edits, want []int
		for i := range 256 {
			before, after := rng.Intn(2) == 0, rng.Intn(2) == 0
			if before {
				old = append(old, i)
			}
			if after {
				want = append(want, i)
			}
			if before != after {
				edits = append(edits, i)
			}
		}
		base := slices.Clone(old)
		if got := toggleReaders(old, edits); !slices.Equal(got, want) || !slices.Equal(base, old) {
			t.Fatal(old, edits, got, want)
		}
	}
}

func TestSubscriberBranches(t *testing.T) {
	ctx := t.Context()
	in := memory{}.input(t, "1", true)
	id := in.Snapshot.ID()
	const count = 513
	rules := make([]Rule, count)
	for i := range rules {
		name := strconv.Itoa(i)
		rules[i] = rule(name, func(v *View) string {
			route, _ := v.Projected("routes", name)
			data, _ := v.Projected(string(route), "proof")
			return string(data)
		})
	}
	inputs := func(offset int) Input {
		routes := Fields{}
		for i := range count {
			routes[rules[i].ID] = []byte(strconv.Itoa((i + offset) % 7))
		}
		return Input{Snapshot: in.Snapshot, Projections: []Projection{{id, map[string]Fields{"routes": routes}}}}
	}
	initial := inputs(0)
	base, err := Build(ctx, initial, rules...)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for offset := range 16 {
		wg.Go(func() {
			input := inputs(offset)
			next, r, err := base.Apply(ctx, in.Snapshot, ProjectionDelta{id, id, input.Projections[0].Values})
			if err != nil {
				t.Error(err)
				return
			}
			for _, step := range r.Steps {
				if len(step.Changed) != 0 {
					t.Error("unchanged answer propagated")
					return
				}
			}
			full, err := Build(ctx, input, rules...)
			if err != nil || !reflect.DeepEqual(next.subscribers, full.subscribers) {
				t.Error("edge mismatch", offset, err)
				return
			}
			readers := next.Subscribers(Read{Projected, "0", "proof"})
			trigger := ProjectionDelta{id, id, map[string]Fields{"0": {"proof": []byte("now known")}}}
			_, delta, err := next.Apply(ctx, in.Snapshot, trigger)
			if err != nil || len(delta.Steps) != len(readers) {
				t.Error("wrong fanout", err)
				return
			}
			for i, step := range delta.Steps {
				if step.Rule != readers[i] || !slices.Equal(step.Changed, []string{"v"}) {
					t.Error("stale reader", step)
					return
				}
			}
			a := memory{}
			key, err := next.Save(ctx, a)
			if err != nil {
				t.Error(err)
				return
			}
			restored, err := Restore(ctx, a, key, input, rules...)
			if err != nil || !reflect.DeepEqual(restored.subscribers, full.subscribers) {
				t.Error("bad restore", err)
			}
		})
	}
	wg.Wait()
	fresh, err := Build(ctx, initial, rules...)
	if err != nil || !reflect.DeepEqual(base.subscribers, fresh.subscribers) {
		t.Fatal("parent changed", err)
	}
}

func TestSubscriberBucketSharing(t *testing.T) {
	before := newSubscribers(8192)
	changed := Read{Projected, "changed", "value"}
	before.add(changed, 0)
	var other Read
	for i := 0; ; i++ {
		other = Read{Projected, strconv.Itoa(i), "value"}
		if before.bucket(changed) != before.bucket(other) {
			break
		}
	}
	before.add(other, 1)
	edits := edgeChanges{changed: {0, 2}}
	after, err := before.revise(t.Context(), edits)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(after.readers(changed), []int{2}) || !slices.Equal(before.readers(changed), []int{0}) {
		t.Fatal("shared modified list")
	}
	if &after.readers(other)[0] != &before.readers(other)[0] {
		t.Fatal("copied unchanged list")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := before.revise(ctx, edits); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("published canceled revision")
	}
}

func TestSubscriberMassWithdrawal(t *testing.T) {
	var g Graph
	if len(g.Subscribers(Read{})) != 0 {
		t.Fatal("unexpected readers")
	}
	ids := make([]int, 32768)
	for i := range ids {
		ids[i] = i
	}
	left := toggleReaders(ids, ids[1:])
	if len(left) != 1 || left[0] != 0 || cap(left) > 4 {
		t.Fatal("retained withdrawn readers", len(left), cap(left))
	}
}
