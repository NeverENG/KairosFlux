package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Keep the record count and contents fixed while changing table fan-in.
// Every pass checks order, completeness and the payload of every row.
func BenchmarkScanFanIn(b *testing.B) {
	const count = 16384
	for _, tables := range []int{8, 256} {
		b.Run(fmt.Sprintf("tables=%d", tables), func(b *testing.B) {
			db := NewEngine(Options{Dir: b.TempDir(), MaxCompactionSize: 1 << 30})
			defer db.Close()
			body := bytes.Repeat([]byte("x"), 64)
			for start := 0; start < count; start += count / tables {
				rows := make([]LogEntry, count/tables)
				for j := range rows {
					rows[j] = LogEntry{Key: binary.BigEndian.AppendUint64(nil, uint64(start+j)), Value: body}
				}
				if err := db.sst.WriteToSSTable(rows); err != nil {
					b.Fatal(err)
				}
			}
			scan := func() {
				n := 0
				db.ScanRange(nil, nil, func(k, v []byte) bool {
					if len(k) != 8 || binary.BigEndian.Uint64(k) != uint64(n) || !bytes.Equal(v, body) {
						b.Fatalf("bad row %d", n)
					}
					n++
					return true
				})
				if n != count {
					b.Fatalf("saw %d rows", n)
				}
			}
			scan()
			b.ReportAllocs()
			var samples []time.Duration
			for b.Loop() {
				start := time.Now()
				scan()
				samples = append(samples, time.Since(start))
			}
			slices.Sort(samples)
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(samples[(len(samples)*q-1)/100].Microseconds()), fmt.Sprintf("p%d-us", q))
			}
		})
	}
}
