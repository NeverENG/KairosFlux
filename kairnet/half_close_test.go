package kairnet

import (
	"bytes"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
	"github.com/ChronoBrew/KairosFlux/kairnet/lifecycle"
)

type pausedReply struct {
	handler.BaseRouter
	entered chan *Connection
	release chan struct{}
	once    sync.Once
}

func (h *pausedReply) Handle(r Request) {
	h.once.Do(func() { h.entered <- r.Conn().(*Connection) })
	<-h.release
	if r.MsgData()[0]%2 == 0 {
		_ = r.Conn().SendMsg("reply", r.MsgData())
	} else {
		_ = r.Conn().SendBuffMsg("reply", r.MsgData())
	}
}

func TestPendingFrameAtWriteEOF(t *testing.T) {
	s := NewServer()
	s.IP, s.Port = "127.0.0.1", 0
	h := &pausedReply{entered: make(chan *Connection, 1), release: make(chan struct{})}
	s.AddHandler("probe", h)
	s.Start()
	defer s.Stop()
	release := sync.OnceFunc(func() { close(h.release) })
	defer release()
	if s.listener == nil {
		t.Fatal("listen")
	}
	c := openEcho(t, s)
	defer c.Close()
	dp := codec.NewDataPack()
	const count = 64
	for i := range count {
		frame, err := dp.Pack(codec.NewMessage("probe", []byte{byte(i)}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = c.Write(frame); err != nil {
			t.Fatal(err)
		}
	}
	var srvConn *Connection
	select {
	case srvConn = <-h.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no handler")
	}
	if err := c.Conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for srvConn.State() == lifecycle.Active && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if srvConn.State() != lifecycle.Closing {
		t.Fatalf("pending handler, state %v", srvConn.State())
	}
	release()
	var seen [count]bool
	for range count {
		reply, err := dp.Decode(c.reader, 1024, nil)
		if err != nil {
			t.Fatal("lost reply", err)
		}
		v := reply.Payload()
		if reply.MsgID() != "reply" || len(v) != 1 || v[0] >= count || seen[v[0]] {
			t.Fatal("wrong reply", v)
		}
		seen[v[0]] = true
	}
	if _, err := c.reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatal("expected end of replies", err)
	}
	if !s.ConnMgr.Wait(2*time.Second) || s.ConnMgr.Len() != 0 {
		t.Fatal("connection retained")
	}
}

type failedReply struct{ handler.BaseRouter }

func (*failedReply) PreHandle(req Request) handler.HookAction {
	if bytes.Equal(req.MsgData(), []byte("drop")) {
		return handler.HookDrop
	}
	return handler.HookPass
}
func (*failedReply) Handle(Request) { panic("test failure") }

func TestHalfCloseHookAndPanic(t *testing.T) {
	s := NewServer()
	s.IP, s.Port = "127.0.0.1", 0
	s.AddHandler("probe", &failedReply{})
	s.Start()
	defer s.Stop()
	if s.listener == nil {
		t.Fatal("listen")
	}
	c := openEcho(t, s)
	defer c.Close()
	for _, payload := range []string{"drop", "panic"} {
		frame, err := codec.NewDataPack().Pack(codec.NewMessage("probe", []byte(payload)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = c.Write(frame); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatal("handler retained frame", err)
	}
}
