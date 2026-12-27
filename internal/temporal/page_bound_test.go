package temporal

import (
	"math"
	"sort"
	"testing"
)

func FuzzVersionPageCeiling(f *testing.F) {
	f.Add("p", "p/child", "p/child/item", uint64(1))
	f.Add("p/9", "p:", "p:v\xff", uint64(0))
	f.Add("", "\xff", "\xff\x00", uint64(math.MaxUint64))
	f.Fuzz(func(t *testing.T, a, b, c string, seq uint64) {
		keys := []string{a, b, c}
		sort.Strings(keys)
		lower, last := keys[0], keys[2]
		ceiling := VersionPageCeiling(lower, last, seq)
		if lastKey := VersionStorageKey(last, seq); lastKey > ceiling {
			t.Fatalf("last %q > %q", lastKey, ceiling)
		}
		spans, planned := PendingAncestors(lower, last)
		for _, logical := range keys[:2] {
			if planned && logical < last && VersionStorageKeyUpperBound(logical) > VersionStorageKey(last, seq) {
				covered := false
				for _, span := range spans {
					if span.Start <= VersionStorageKeyLowerBound(logical) && span.End >= VersionStorageKeyUpperBound(logical) {
						covered = true
					}
				}
				if !covered {
					t.Fatalf("missing ancestor %q of %q", logical, last)
				}
			}
			if logical < last && VersionStorageKeyUpperBound(logical) > ceiling {
				t.Fatalf("%q in [%q,%q] exceeds %q", logical, lower, last, ceiling)
			}
		}
	})
}
