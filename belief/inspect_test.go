package belief

import (
	"slices"
	"testing"
)

func TestInspectDecodesEachReachedSourceOnce(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	for _, key := range []string{"paid", "pending", "missing", "partial"} {
		f.orders.set(key, key)
		f.receipts.set(key, "yes")
	}
	snap := f.snapshot(t, true)
	var calls []string
	m := Miner{"test", func(source string, data []byte) (map[string]string, error) {
		calls = append(calls, source)
		switch string(data) {
		case "missing":
			return map[string]string{"flag": "yes"}, nil
		case "partial":
			return map[string]string{"state": "paid"}, nil
		default:
			return map[string]string{"state": string(data), "flag": "yes"}, nil
		}
	}}
	for _, source := range []string{"orders", "receipts"} {
		rule := Implication{Attribute{"orders", "state", "paid"}, Attribute{source, "flag", "yes"}}
		b, err := m.TestRule(t.Context(), f.store, snap, rule, Policy{1, 1})
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"paid", "pending", "missing", "partial", "paid"} {
			calls = nil
			got, err := m.Inspect(b, key)
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"orders"}
			count := 1
			switch key {
			case "missing":
				count = 0
			case "pending":
			default:
				if source == "receipts" {
					want = append(want, source)
					count = 2
				} else if key == "paid" {
					count = 2
				}
			}
			if !slices.Equal(calls, want) || len(got) != count || count == 2 && got[1] != rule.Then {
				t.Fatal(source, key, calls, got)
			}
		}
	}
}
