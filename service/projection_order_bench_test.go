package service

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// BenchmarkStandaloneHotWrite compares the projection order with every
// physical WAL record. Run below the automatic checkpoint interval.
func BenchmarkStandaloneHotWrite(b *testing.B) {
	for _, n := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("writers=%d", n), func(b *testing.B) {
			if limit := checkpointInterval(); limit > 0 && int64(b.N) >= limit {
				b.Skip("use -benchtime=512x")
			}
			dir := b.TempDir()
			cfg := config.New(config.WithMode(config.ModeStandalone), config.WithWALPath(filepath.Join(dir, "wal.log")), config.WithSSTablePath(dir))
			var mu sync.Mutex
			order := make([]uint64, 0, b.N)
			p := storage.Projection{Revision: "hot", Terms: func(_, v []byte, emit func(string)) error {
				mu.Lock()
				order = append(order, binary.BigEndian.Uint64(v))
				mu.Unlock()
				emit("profile")
				return nil
			}}
			kv, err := NewKVServerWithProjection(cfg, p)
			if err != nil {
				b.Fatal(err)
			}
			defer kv.Close()
			key := []byte("profile/hot")
			durations := make([]time.Duration, b.N)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for j := range min(n, b.N) {
				wg.Go(func() {
					<-start
					for i := j; i < b.N; i += n {
						v := make([]byte, 256)
						binary.BigEndian.PutUint64(v, uint64(i))
						begin := time.Now()
						err := kv.Write(Command{Type: CommandPut, Key: key, Value: v})
						durations[i] = time.Since(begin)
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			if b.Failed() {
				return
			}
			if len(order) != b.N {
				b.Fatal("incomplete projection", len(order))
			}
			var last []byte
			var mismatch, index int
			seen := make([]bool, b.N)
			err = kv.wal.Replay(func(op uint8, k, v []byte) error {
				if op != storage.WALOpPut || !bytes.Equal(k, key) || len(v) != 256 {
					return fmt.Errorf("unexpected record %d", index)
				}
				id := binary.BigEndian.Uint64(v)
				if id >= uint64(len(seen)) || seen[id] {
					return fmt.Errorf("unexpected id %d", id)
				}
				seen[id] = true
				if id != order[index] {
					mismatch++
				}
				last = v
				index++
				return nil
			})
			if err != nil || index != b.N {
				b.Fatal(err, index)
			}
			live, err := kv.storage.Get(key)
			if err != nil {
				b.Fatal(err)
			}
			changed := 0
			if !bytes.Equal(live, last) {
				changed = 1
			}
			b.ReportMetric(float64(changed), "head-mismatch")
			b.ReportMetric(float64(mismatch), "order-mismatches")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "writes/s")
			slices.Sort(durations)
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(durations[(b.N*q-1)/100])/1e6, fmt.Sprintf("p%d-ms", q))
			}
			if changed != 0 || mismatch != 0 {
				b.Errorf("live head mismatch=%d, projection positions mismatched=%d", changed, mismatch)
			}
		})
	}
}
