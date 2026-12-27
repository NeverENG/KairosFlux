package transport

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

type closingConn struct {
	handler.Conn
	registry *ConnManager
	id       uint32
	release  chan struct{}
	once     sync.Once
}

func (c *closingConn) ID() uint32 { return c.id }
func (c *closingConn) Stop() {
	c.once.Do(func() {
		<-c.release
		c.registry.Remove(c)
	})
}

// 超时的观察者可以离开。其余观察者等待最后一个物理关闭回调，
// 后一轮的注册不能阻塞已被唤醒的等待者。
func TestRegistryWaitGenerations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cm := NewConnManager()
		if !cm.Wait(0) {
			t.Fatal("empty registry")
		}
		add := func(id uint32) *closingConn {
			c := &closingConn{registry: cm, id: id, release: make(chan struct{})}
			cm.Add(c)
			return c
		}
		a, b := add(1), add(2)
		const n = 64
		results := make(chan bool, n)
		for range n {
			go func() { results <- cm.Wait(time.Minute) }()
		}
		synctest.Wait()
		if cm.Wait(time.Millisecond) {
			t.Fatal("premature success")
		}
		go cm.ClearConn()
		synctest.Wait()
		if cm.Len() != 2 || cm.Wait(0) || len(results) != 0 {
			t.Fatal("reported empty before cleanup")
		}
		close(a.release)
		a.Stop()
		if cm.Len() != 1 || cm.Wait(0) {
			t.Fatal("lost second connection")
		}
		close(b.release)
		b.Stop()
		c := add(3)
		for range n {
			if !<-results {
				t.Fatal("lost notification")
			}
		}
		if cm.Wait(time.Millisecond) {
			t.Fatal("reused old notification")
		}
		close(c.release)
		cm.ClearConn()
		if !cm.Wait(0) || cm.Len() != 0 {
			t.Fatal("cleanup failed")
		}
	})
}

func BenchmarkRegistryIdleWait(b *testing.B) {
	cm := NewConnManager()
	for b.Loop() {
		if !cm.Wait(time.Second) {
			b.Fatal("empty registry")
		}
	}
}
