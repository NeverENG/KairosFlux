package service

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Every writer has synced its record and is projecting an independent key.
// Time Close only. Resume the writers and check all replies against recovery.
func BenchmarkStandaloneCloseCut(b *testing.B) {
	for _, n := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("writers=%d", n), func(b *testing.B) {
			b.StopTimer()
			costs := make([]time.Duration, b.N)
			rejected := 0
			for round := range b.N {
				dir := b.TempDir()
				cfg := config.New(config.WithMode(config.ModeStandalone), config.WithWALPath(filepath.Join(dir, "wal.log")), config.WithSSTablePath(dir))
				var paused sync.WaitGroup
				paused.Add(n)
				resume := make(chan struct{})
				p := storage.Projection{Revision: "cut", Terms: func(_, v []byte, emit func(string)) error {
					paused.Done()
					<-resume
					emit("profile")
					return nil
				}}
				kv, err := NewKVServerWithProjection(cfg, p)
				if err != nil {
					b.Fatal(err)
				}
				commands := make([]Command, n)
				answers := make(chan error, n)
				start := make(chan struct{})
				for i := range n {
					commands[i] = Command{Type: CommandPut, Key: fmt.Appendf(nil, "p/%03d", i), Value: bytes.Repeat([]byte{byte(i)}, 256)}
					go func() { <-start; answers <- kv.Write(commands[i]) }()
				}
				close(start)
				ready := make(chan struct{})
				go func() { paused.Wait(); close(ready) }()
				select {
				case <-ready:
				case err := <-answers:
					close(resume)
					b.Fatal("premature return", err)
				}
				checkpoint := make(chan struct{})
				go func() { kv.Checkpoint(); close(checkpoint) }()
				b.StartTimer()
				begin := time.Now()
				err = kv.Close()
				costs[round] = time.Since(begin)
				b.StopTimer()
				close(resume)
				if err != nil {
					b.Fatal(err)
				}
				for range n {
					if err := <-answers; errors.Is(err, os.ErrClosed) {
						rejected++
					} else if err != nil {
						b.Fatal(err)
					}
				}
				<-checkpoint
				late := Command{Type: CommandPut, Key: []byte("late"), Value: []byte("v")}
				if err := kv.Write(late); !errors.Is(err, os.ErrClosed) {
					b.Fatal("late", err)
				}
				reopened, err := NewKVServerWithConfig(cfg)
				if err != nil {
					b.Fatal(err)
				}
				for _, c := range commands {
					if v, err := reopened.Get(c.Key); err != nil || !bytes.Equal(v, c.Value) {
						b.Fatal("replay", c.Key, err)
					}
				}
				if _, err := reopened.Get(late.Key); !errors.Is(err, storage.ErrKeyNotFound) {
					b.Fatal("late record present", err)
				}
				if err := reopened.Close(); err != nil {
					b.Fatal(err)
				}
			}
			slices.Sort(costs)
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(costs[(len(costs)*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
			}
			b.ReportMetric(float64(rejected), "rejected-durable")
			if rejected != 0 {
				b.Errorf("incorrect rejections: %d", rejected)
			}
		})
	}
}
