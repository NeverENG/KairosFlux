package kairnet

import (
	"sync"
	"testing"
	"time"
)

type pausedRegistration struct {
	ConnRegistry
	entered, resume chan struct{}
}

func (r *pausedRegistration) Add(c Conn) {
	close(r.entered)
	<-r.resume
	r.ConnRegistry.Add(c)
}

// 模拟 Accept 成功但注册尚未结束时的 Stop。
func TestStopDuringRegistration(t *testing.T) {
	s := NewServer()
	s.IP, s.Port = "127.0.0.1", 0
	r := &pausedRegistration{s.ConnMgr, make(chan struct{}), make(chan struct{})}
	s.ConnMgr = r
	s.Start()
	defer s.Stop()
	release := sync.OnceFunc(func() { close(r.resume) })
	defer release()
	if s.listener == nil {
		t.Fatal("listen")
	}
	client := openEcho(t, s)
	defer client.Close()
	select {
	case <-r.entered:
	case <-time.After(time.Second):
		t.Fatal("not accepted")
	}
	stopped := make(chan struct{})
	go func() { s.Stop(); close(stopped) }()
	<-s.done
	select {
	case <-stopped:
		t.Error("shutdown skipped registration")
	case <-time.After(10 * time.Millisecond):
	}
	release()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("shutdown blocked")
	}
	if s.ConnMgr.Len() != 0 {
		t.Fatal("connection escaped shutdown")
	}
}

func TestConcurrentListenerLifecycle(t *testing.T) {
	for range 16 {
		s := NewServer()
		s.IP, s.Port = "127.0.0.1", 0
		var wg sync.WaitGroup
		wg.Go(s.Start)
		wg.Go(s.Start)
		wg.Go(s.Stop)
		wg.Go(s.Stop)
		wg.Wait()
		s.Start()
		if s.listener != nil {
			select {
			case <-s.acceptDone:
			default:
				t.Fatal("accept loop outlived Stop")
			}
		}
		if !s.ConnMgr.Wait(0) {
			t.Fatal("expected empty registry")
		}
	}
}
