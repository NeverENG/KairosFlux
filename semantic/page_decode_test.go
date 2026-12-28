package semantic

import (
	"encoding/json"
	"maps"
	"slices"
	"testing"
)

// Fast decoding must accept exactly the same data as the original
// unmarshaler followed by the cardinality and total checks.
func FuzzPageDecoding(f *testing.F) {
	for _, s := range []string{`{"a":1,"b":2}`, `{"a":1,"a":2}`, `{"x":01}`, `{"x":1,}`, `{"x":+3}`, `{"x":9223372036854775808}`, `{"a\\b":2}`, `{"a\u0022b":1}`, `{"甲,乙":1}`, `{ "x" : 3 }`, `["","","a"]`, `["a\",\"b"]`, `["abc",null]`, `["a", "b"]`, `["a","b"]`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var counts map[string]int
		ok := json.Unmarshal(raw, &counts) == nil && len(counts) > 0 && len(counts) <= pageCapacity && total(counts, int(^uint(0)>>1)) >= 0
		h, _, err := decodeHistogram(raw)
		if (err == nil) != ok || ok && !maps.Equal(counts, h.counts) {
			t.Fatalf("histogram %q", raw)
		}
		var tags []string
		ok = json.Unmarshal(raw, &tags) == nil
		got, err := directoryTags(raw)
		if (err == nil) != ok || ok && !slices.Equal(got, tags) {
			t.Fatalf("directory %q", raw)
		}
	})
}
