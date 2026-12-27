package storage

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// Compare the predecessor search independently of projection, WAL and disk.
// A version followed by its pointer is a local inversion in a sorted import.
func BenchmarkMemTableIngest(b *testing.B) {
	const count = 8192
	sorted := make([][]byte, count)
	for i := range count / 2 {
		sorted[2*i] = fmt.Appendf(nil, "profile/%07d:current", i)
		sorted[2*i+1] = fmt.Appendf(nil, "profile/%07d:v%020d", i, 1)
	}
	for _, mode := range []string{"sorted", "version-first", "shuffled"} {
		keys := slices.Clone(sorted)
		switch mode {
		case "version-first":
			for i := 0; i < count; i += 2 {
				keys[i], keys[i+1] = keys[i+1], keys[i]
			}
		case "shuffled":
			rand.New(rand.NewSource(42)).Shuffle(count, func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
		}
		b.Run(mode, func(b *testing.B) {
			var table *SkipList
			value := []byte("present")
			for b.Loop() {
				table = newSkipList(32, 0.5)
				for i, k := range keys {
					table.insert(k, value)
					if i%4 == 0 {
						table.insert(k, nil)
					}
				}
			}
			for i, k := range keys {
				v, ok := table.search(k)
				if !ok || (i%4 == 0 && v != nil) || (i%4 != 0 && !bytes.Equal(v, value)) {
					b.Fatal(i)
				}
			}
			b.ReportMetric(float64(count+count/4)*float64(b.N)/b.Elapsed().Seconds(), "writes/s")
		})
	}
}
