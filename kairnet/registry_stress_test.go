//go:build integration

package kairnet

import (
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

// 不重启监听器，循环使用同一注册表。每轮先收齐应答，再强制回收所有连接。
func TestRegistryWaves(t *testing.T) {
	s := echoServer(t)
	before := runtime.NumGoroutine()
	for _, n := range []int{1, 8, 32} {
		t.Run(fmt.Sprintf("clients=%d", n), func(t *testing.T) {
			const waves = 64
			var elapsed [waves]time.Duration
			var missed int
			var total time.Duration
			for i := range waves {
				clients := make([]*echoClient, n)
				var wg sync.WaitGroup
				for j := range clients {
					c := openEcho(t, s)
					clients[j] = c
					wg.Go(func() {
						if err := c.roundTrip(uint64(i*n + j)); err != nil {
							t.Error(err)
						}
					})
				}
				wg.Wait()
				if t.Failed() {
					return
				}
				if s.ConnMgr.Len() != n {
					t.Fatal("unexpected registry size")
				}
				start := time.Now()
				s.ConnMgr.ClearConn()
				if !s.ConnMgr.Wait(10 * time.Millisecond) {
					missed++
				}
				elapsed[i] = time.Since(start)
				total += elapsed[i]
				for _, c := range clients {
					_ = c.Close()
				}
				if s.ConnMgr.Len() != 0 {
					t.Fatal("connections retained")
				}
			}
			slices.Sort(elapsed[:])
			t.Logf("clients=%d missed=%d released/s=%.0f p50=%v p95=%v p99=%v", n, missed, float64(n*(waves-missed))/total.Seconds(), elapsed[31], elapsed[60], elapsed[63])
			if missed != 0 {
				t.Error("registry drain timed out")
			}
		})
	}
	start := time.Now()
	after := runtime.NumGoroutine()
	s.Stop()
	t.Logf("goroutines=%d->%d stop=%v", before, after, time.Since(start))
}
