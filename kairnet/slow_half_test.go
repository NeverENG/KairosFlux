//go:build integration

package kairnet

import (
	"net"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

// 客户端仅关闭写方向且不读回包，用小 TCP 窗口阻塞服务端写入。
type slowHalfReply struct {
	handler.BaseRouter
	finished chan int
}

func (h *slowHalfReply) Handle(r Request) {
	if err := r.Conn().(*Connection).TCPConn().SetWriteBuffer(4096); err != nil {
		h.finished <- -1
		return
	}
	payload := make([]byte, 256<<10)
	for i := range 64 {
		if r.Conn().SendMsg("reply", payload) != nil {
			h.finished <- i
			return
		}
	}
	h.finished <- 64
}
func TestHalfCloseNoReader(t *testing.T) {
	h := &slowHalfReply{finished: make(chan int, 1)}
	s := NewServer()
	s.IP, s.Port = "127.0.0.1", 0
	s.AddHandler("probe", h)
	s.Start()
	defer s.Stop()
	if s.listener == nil {
		t.Fatal("listen")
	}
	c := openEcho(t, s)
	defer c.Close()
	tcp := c.Conn.(*net.TCPConn)
	if err := tcp.SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	req, err := codec.NewDataPack().Pack(codec.NewMessage("probe", []byte("a")))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err = c.Write(req); err != nil {
		t.Fatal(err)
	}
	if err = tcp.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-h.finished:
		t.Log(n, time.Since(start))
		if n < 1 || n >= 64 || time.Since(start) < 4500*time.Millisecond {
			t.Fatal("unexpected exit")
		}
	case <-time.After(7 * time.Second):
		t.Fatal("stuck")
	}
	if !s.ConnMgr.Wait(time.Second) || s.ConnMgr.Len() != 0 {
		t.Fatal("conn retained")
	}
}
