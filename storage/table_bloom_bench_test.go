package storage

import (
	"fmt"
	"io"
	"testing"
)

func tableKeys(distinct bool) [][]byte {
	keys := make([][]byte, 0, 32768)
	for i := range 16384 {
		format := "profile/%07d:%s"
		if !distinct {
			format = "profile:%07d:%s"
		}
		for _, suffix := range []string{"current", "v00000000000000000001"} {
			keys = append(keys, []byte(fmt.Sprintf(format, i, suffix)))
		}
	}
	return keys
}

func BenchmarkTableBloom(b *testing.B) {
	for _, distinct := range []bool{true, false} {
		name := "shared"
		if distinct {
			name = "distinct"
		}
		keys := tableKeys(distinct)
		b.Run(name, func(b *testing.B) {
			var pb *PartitionedBloom
			var err error
			for b.Loop() {
				pb, err = writeBloomSection(io.Discard, keys)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(pb.Encode())), "blob-B")
			for _, k := range keys {
				if !pb.MayContain(k) {
					b.Fatalf("lost %q", k)
				}
			}
			if distinct {
				for _, probe := range []struct {
					name   string
					offset int
					suffix string
				}{
					{"absent-id", 16384, "current"},
					{"absent-version", 0, "v00000000000000000002"},
				} {
					fp := 0
					for i := range 16384 {
						if pb.MayContain([]byte(fmt.Sprintf("profile/%07d:%s", probe.offset+i, probe.suffix))) {
							fp++
						}
					}
					b.ReportMetric(float64(fp), probe.name+"-fp")
				}
			}
		})
	}
}
