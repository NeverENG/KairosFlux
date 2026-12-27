package kairnet

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

type stalledReply struct {
	handler.BaseRouter
	filling chan error
}

func (h *stalledReply) Handle(r Request) {
	if len(r.MsgData()) == 0 {
		return
	}
	if err := r.Conn().(*Connection).TCPConn().SetWriteBuffer(4096); err != nil {
		h.filling <- err
		return
	}
	body := make([]byte, 256<<10)
	for i := range 64 {
		if i == 11 {
			h.filling <- nil
		}
		if err := r.Conn().SendMsg("reply", body); err != nil {
			if i < 11 {
				h.filling <- err
			}
			return
		}
	}
}

// 一个 worker、一个排队名额。慢客户端既不读回包也不发 EOF，
// 正常客户端仍须在实例设置的超时后拿到自己的回包。
func TestInstanceBackpressure(t *testing.T) {
	t.Run("inherited", func(t *testing.T) { testStalledPeer(t, 120, 0, 1) })
	t.Run("independent", func(t *testing.T) { testStalledPeer(t, 30000, 120, 1) })
}

func TestQueuedPeers(t *testing.T) { testStalledPeer(t, 120, 0, 32) }

func testStalledPeer(t *testing.T, readMs, writeMs, count int) {
	cfg := config.New()
	cfg.WorkerPoolSize, cfg.MaxWorkerTaskLen = 1, 1
	cfg.ConnReadTimeoutMs, cfg.ConnWriteTimeoutMs = readMs, writeMs
	s := NewServerWithConfig(cfg)
	cfg.ConnReadTimeoutMs, cfg.ConnWriteTimeoutMs = 30000, 30000
	s.IP, s.Port = "127.0.0.1", 0
	h := &stalledReply{filling: make(chan error, 1)}
	s.AddHandler("stall", h)
	s.AddHandler("probe", &dispatchEcho{})
	s.Start()
	defer s.Stop()
	if s.listener == nil {
		t.Fatal("listen")
	}
	slow := openEcho(t, s)
	defer slow.Close()
	if err := slow.Conn.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	for _, body := range [][]byte{{1}, nil, nil, nil} {
		frame, err := codec.NewDataPack().Pack(codec.NewMessage("stall", body))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = slow.Write(frame); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-h.filling:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	// 让慢端先用掉部分写入预算，正常连接的读超时不与它同时到期。
	time.Sleep(40 * time.Millisecond)
	clients := make([]*echoClient, count)
	for i := range clients {
		clients[i] = openEcho(t, s)
		defer clients[i].Close()
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, fast := range clients {
		wg.Go(func() {
			<-start
			defer fast.Close()
			if err := fast.SetDeadline(time.Now().Add(600 * time.Millisecond)); err != nil {
				t.Error(err)
				return
			}
			begin := time.Now()
			err := fast.roundTrip(uint64(i + 42))
			t.Logf("peer latency %v, err %v", time.Since(begin), err)
			if err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if t.Failed() {
		return
	}
	if !s.ConnMgr.Wait(time.Second) || s.ConnMgr.Len() != 0 {
		t.Fatal("connections retained")
	}
}

func TestListenerLimitsAreIndependent(t *testing.T) {
	cfg := config.New()
	cfg.MaxConn, cfg.MaxPackageSize = 1, 512
	small := NewServerWithConfig(cfg)
	cfg.MaxConn, cfg.MaxPackageSize = 2, 4096
	large := NewServerWithConfig(cfg)
	for _, s := range []*Server{small, large} {
		s.IP, s.Port = "127.0.0.1", 0
		s.AddHandler("probe", &dispatchEcho{})
		s.Start()
		defer s.Stop()
		if s.listener == nil {
			t.Fatal("listen")
		}
	}
	a, b := openEcho(t, small), openEcho(t, large)
	defer a.Close()
	defer b.Close()
	for _, c := range []*echoClient{a, b} {
		if err := c.roundTrip(1); err != nil {
			t.Fatal(err)
		}
	}
	reject := openEcho(t, small)
	defer reject.Close()
	if err := reject.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	expectRejection(t, reject.roundTrip(2))
	ok := openEcho(t, large)
	defer ok.Close()
	if err := ok.roundTrip(2); err != nil {
		t.Fatal(err)
	}
	dp := codec.NewDataPack()
	frame, err := dp.Pack(codec.NewMessage("probe", make([]byte, 1024)))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []*echoClient{a, b} {
		if err := c.SetDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(frame); err != nil {
			t.Fatal(err)
		}
		reply, err := dp.Decode(c.reader, 4096, nil)
		if c == a {
			expectRejection(t, err)
			continue
		}
		if err != nil || reply.MsgID() != "reply" || len(reply.Payload()) != 1024 {
			t.Fatalf("valid frame rejected: %v", err)
		}
	}
}

func expectRejection(t *testing.T, err error) {
	t.Helper()
	var ne net.Error
	if err == nil || (errors.As(err, &ne) && ne.Timeout()) {
		t.Fatalf("expected immediate rejection, got %v", err)
	}
}
