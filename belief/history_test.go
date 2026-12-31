package belief

import (
	"context"
	"reflect"
	"slices"
	"testing"
)

func TestCaseHistory(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	train := keys(3, false)
	for _, k := range train {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	f.orders.set(train[2], "pending")
	f.receipts.set(train[2], "no")
	m := Miner{"one", func(_ string, b []byte) (map[string]string, error) {
		return map[string]string{"status": string(b)}, nil
	}}
	rows, err := m.Track(ctx, f.store, f.snapshot(t, true), "orders", Policy{2, 1}, 1, nil, nil)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	root := rows[0].Belief
	key := train[0]
	advance := func(b *Belief) *Belief {
		t.Helper()
		next, _, err := b.Advance(ctx, f.snapshot(t, true))
		if err != nil {
			t.Fatal(err)
		}
		return next
	}
	f.receipts.set(key, "no")
	branch := advance(root)
	delete(f.receipts, key)
	missing := advance(root)
	head := missing
	for i := 0; i < checkpointInterval; i++ {
		f.orders.set(train[1], "paid")
		head = advance(head)
	}
	delete(f.orders, key)
	removed := advance(head)
	page, err := removed.CaseHistory(ctx, []string{key}, 1)
	if err != nil || page.Next != head.ID() || len(page.Revisions) != 1 || !slices.Equal(page.Revisions[0].Changes, []VerdictChange{{key, Unknown, ""}}) {
		t.Fatal(page, err)
	}
	cursor, err := Open(ctx, f.store, page.Next, m.Program())
	if err != nil {
		t.Fatal(err)
	}
	empty, err := cursor.CaseHistory(ctx, []string{key}, checkpointInterval)
	if err != nil || len(empty.Revisions) != 0 || empty.Next != missing.ID() {
		t.Fatal(empty, err)
	}
	want := []CaseRevision{
		{removed.ID(), head.ID(), []VerdictChange{{key, Unknown, ""}}},
		{missing.ID(), root.ID(), []VerdictChange{{key, Supports, Unknown}}},
		{root.ID(), "", []VerdictChange{{key, "", Supports}}},
	}
	query := []string{"unseen", key, key}
	all, err := removed.CaseHistory(ctx, query, checkpointInterval+3)
	if err != nil || all.Next != "" || !reflect.DeepEqual(all.Revisions, want) || query[0] != "unseen" {
		t.Fatal(all, err)
	}
	fork, err := branch.CaseHistory(ctx, []string{key}, 2)
	if err != nil || len(fork.Revisions) != 2 || fork.Revisions[0].Changes[0].After != Contradicts {
		t.Fatal(fork, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := root.CaseHistory(cancelled, query, 1); err != context.Canceled {
		t.Fatal(err)
	}
	delete(f.store, prefix+missing.ID())
	if page, err := removed.CaseHistory(ctx, query, checkpointInterval+3); err == nil || len(page.Revisions) > 0 || page.Next != "" {
		t.Fatal("partial history on interrupted chain", page, err)
	}
}
