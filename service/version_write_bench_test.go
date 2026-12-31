package service

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Retain the two commands but exclude disk and projection costs.
type versionSink struct {
	TemporalRawStore
	pair [2]Command
	n    int
}

func (s *versionSink) Write(c Command) error {
	s.pair[s.n%2] = c
	s.n++
	return nil
}
func BenchmarkVersionCommands(b *testing.B) {
	for _, size := range []int{256, 65536} {
		b.Run(fmt.Sprintf("bytes=%d", size), func(b *testing.B) {
			body := bytes.Repeat([]byte("x"), size)
			sink := new(versionSink)
			ts := NewTemporalStore(sink)
			const key = "profile/0500001"
			state := ts.lockFor(key)
			state.Lock()
			defer state.Unlock()
			var seq uint64
			b.ReportAllocs()
			for b.Loop() {
				seq++
				if err := ts.writeLocked(state, key, seq, body, int64(seq), "fixture", 1); err != nil {
					b.Fatal(err)
				}
			}
			rec, ok := temporal.DecodeCheckedVersion(sink.pair[0].Value)
			head, valid := temporal.DecodeCurrentValue(sink.pair[1].Value)
			if !ok || !valid || sink.n != 2*b.N || !bytes.Equal(rec.Payload, body) || head.Seq != seq || head.PayloadHash != temporal.HashPayload(body) {
				b.Fatal("version and head disagree")
			}
		})
	}
}

// One logical key per writer, projection enabled. Time durable acknowledgement,
// then reopen and check every version independently of the timed region.
func BenchmarkProjectedWrite(b *testing.B) {
	idx, err := semantic.KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	for _, workers := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("writers=%d", workers), func(b *testing.B) {
			dir := b.TempDir()
			cfg := config.New(
				config.WithMode(config.ModeStandalone),
				config.WithWALPath(filepath.Join(dir, "wal.log")),
				config.WithSSTablePath(dir),
				config.WithMaxMemTableSize(1<<30),
			)
			open := func() *KVServer {
				kv, err := NewKVServerWithProjection(cfg, idx.Projection())
				if err != nil {
					b.Fatal(err)
				}
				return kv
			}
			kv := open()
			ts := NewTemporalStore(kv)
			keys := make([]string, workers)
			for i := range keys {
				keys[i] = fmt.Sprintf("profile/%07d", i)
			}
			payload := func(i int) []byte {
				return []byte(fmt.Sprintf(`{"owner":"M%d","region":"east","revision":%d}`, i%workers, i))
			}
			delays := make([]time.Duration, b.N)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for w := range min(workers, b.N) {
				wg.Go(func() {
					<-start
					for i := w; i < b.N; i += workers {
						body := payload(i)
						begin := time.Now()
						seq, err := ts.PutVersioned(keys[w], body, int64(i+1), "fixture", 1)
						delays[i] = time.Since(begin)
						if err != nil || seq != uint64(i/workers+1) {
							b.Errorf("write %d: seq=%d %v", i, seq, err)
							return
						}
					}
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			if err := kv.Close(); err != nil {
				b.Fatal(err)
			}
			if b.Failed() {
				return
			}
			stat, err := os.Stat(cfg.WALPath)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(stat.Size())/float64(b.N), "wal-B/op")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "versions/s")
			slices.Sort(delays)
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(delays[(b.N*q-1)/100])/1e6, fmt.Sprintf("p%d-ms", q))
			}
			kv = open()
			defer kv.Close()
			records := 0
			if err := kv.wal.Replay(func(op uint8, k, v []byte) error {
				if op != storage.WALOpPut {
					return fmt.Errorf("unexpected WAL op %d", op)
				}
				records++
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(records)/float64(b.N), "records/op")
			for i := range b.N {
				v, found, err := kv.GetVersion(keys[i%workers], uint64(i/workers+1))
				if i+workers >= b.N {
					latest, headErr := kv.Get([]byte(keys[i%workers]))
					if headErr != nil || !bytes.Equal(latest, payload(i)) {
						b.Fatalf("head %d: %v", i, headErr)
					}
				}
				if err != nil || !found || !bytes.Equal(v.Payload, payload(i)) {
					b.Fatalf("replay %d: %v", i, err)
				}
			}
		})
	}
}

// Include key lookup, sequence allocation and locking, excluding disk sync.
func (*versionSink) Get([]byte) ([]byte, error) { return nil, storage.ErrKeyNotFound }

func BenchmarkTemporalAppend(b *testing.B) {
	ts := NewTemporalStore(new(versionSink))
	body := bytes.Repeat([]byte("x"), 256)
	var n uint64
	b.ReportAllocs()
	for b.Loop() {
		n++
		seq, err := ts.PutVersioned("sample/1", body, int64(n), "fixture", 1)
		if err != nil || seq != n {
			b.Fatal(seq, err)
		}
	}
}
