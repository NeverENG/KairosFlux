package semantic

import (
	"encoding/binary"
	"strings"
	"testing"
)

// Keep the length-prefixed vocabulary used by existing KFT1 tables,
// including multi-byte lengths and embedded separators.
func TestTermFrameCompatibility(t *testing.T) {
	for _, n := range []int{0, 1, 121, 122, 123, 127, 128, 16383, 16384} {
		token := strings.Repeat("x", n)
		for _, parts := range [][]string{
			{"any", token},
			{"at", "value/地区\x00", token},
			{"family", token, "tail"},
			{"kf:semantic-index:1", token, "rev"},
		} {
			var expected []byte
			for _, s := range parts {
				expected = binary.AppendUvarint(expected, uint64(len(s)))
				expected = append(expected, s...)
			}
			if term(parts...) != string(expected) {
				t.Fatalf("%s frame changed for length %d", parts[0], n)
			}
		}
	}
}

var benchmarkFrame string

func BenchmarkTermFrame(b *testing.B) {
	for _, tc := range []struct{ name, token string }{
		{"short", "M500001"}, {"boundary", strings.Repeat("x", 120)},
		{"long", strings.Repeat("x", 4096)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchmarkFrame = term("at", "value/owner", tc.token)
			}
		})
	}
}
