package belief

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestCompareAlternativesSharedLoss(t *testing.T) {
	ctx := t.Context()
	f, _, l, r := replayFixture(t, 8)
	keys := keys(8, false)
	for _, k := range keys[:4] {
		f.receipts.set(k, "00")
	}
	s := f.snapshot(t, true)
	left, _, err := l.Advance(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	right, _, err := r.Advance(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	m := Miner{"base", func(source string, b []byte) (map[string]string, error) {
		if source == "orders" {
			return map[string]string{"state": string(b)}, nil
		}
		return map[string]string{"known": "true"}, nil
	}}
	base, err := m.TestRule(ctx, f.store, s, Implication{Attribute{"orders", "state", "paid"}, Attribute{"receipts", "known", "true"}}, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := CompareAlternatives(ctx, base, left, right, 2)
	if err != nil || len(groups) != 2 {
		t.Fatal(groups, err)
	}
	loss := groups[0]
	if loss.Base != Supports || loss.Target != Contradicts || loss.Source != Contradicts || loss.Count != 4 || !slices.Equal(loss.Samples, keys[:2]) {
		t.Fatal(groups)
	}
	onlyCounts, err := CompareAlternatives(ctx, nil, left, right, 0)
	if err != nil || len(onlyCounts) != 2 || len(onlyCounts[0].Samples) != 0 || onlyCounts[0].Base != "" {
		t.Fatal(onlyCounts, err)
	}
	if _, err := CompareAlternatives(ctx, l, left, right, 2); !errors.Is(err, ErrInvalid) {
		t.Fatal("wrong base snapshot", err)
	}
	if _, err := CompareAlternatives(ctx, base, l, right, 2); !errors.Is(err, ErrInvalid) {
		t.Fatal("mixed sides", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := CompareAlternatives(canceled, base, left, right, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
