package kairnet

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

type dispatchEcho struct{ handler.BaseRouter }

func (*dispatchEcho) Handle(req Request) {
	_ = req.Conn().SendMsg("reply", req.MsgData())
}

func echoServer(t testing.TB) *Server {
	t.Helper()
	s := NewServer()
	s.IP, s.Port = "127.0.0.1", 0
	s.AddHandler("probe", &dispatchEcho{})
	s.Start()
	t.Cleanup(s.Stop)
	if s.listener == nil {
		t.Fatal("listen failed")
	}
	return s
}

type echoClient struct {
	net.Conn
	reader *bufio.Reader
}

func openEcho(t testing.TB, s *Server) *echoClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", s.listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return &echoClient{conn, bufio.NewReader(conn)}
}

func (c *echoClient) roundTrip(id uint64) error {
	payload := make([]byte, 256)
	binary.BigEndian.PutUint64(payload, id)
	dp := codec.NewDataPack()
	frame, err := dp.Pack(codec.NewMessage("probe", payload))
	if err != nil {
		return err
	}
	if _, err := c.Write(frame); err != nil {
		return err
	}
	reply, err := dp.Decode(c.reader, 1024, nil)
	if err != nil {
		return err
	}
	if reply.MsgID() != "reply" || !bytes.Equal(reply.Payload(), payload) {
		return fmt.Errorf("unexpected response for %d", id)
	}
	return nil
}

// Isolate the interval between dispatch shutdown and connection shutdown.
func TestLoopbackAfterDispatcherStop(t *testing.T) {
	s := echoServer(t)
	const n = 32
	var clients [n]*echoClient
	for i := range clients {
		clients[i] = openEcho(t, s)
		if err := clients[i].roundTrip(uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	s.MsgHandle.Stop()
	var wg sync.WaitGroup
	for i, c := range clients {
		wg.Go(func() {
			for j := range 64 {
				if err := c.roundTrip(uint64(n + i*64 + j)); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	s.Stop()
	if s.ConnMgr.Len() != 0 {
		t.Fatal("connections retained", s.ConnMgr.Len())
	}
}

// Request/response on persistent v1 connections. No database work.
func BenchmarkV1DispatchLoopback(b *testing.B) {
	for _, n := range []int{1, 8, 32, 64} {
		b.Run(fmt.Sprintf("clients=%d", n), func(b *testing.B) {
			s := echoServer(b)
			lat := make([]time.Duration, b.N)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for j := range min(n, b.N) {
				c := openEcho(b, s)
				if err := c.roundTrip(uint64(b.N + j)); err != nil {
					b.Fatal(err)
				}
				wg.Go(func() {
					<-start
					for i := j; i < b.N; i += n {
						begin := time.Now()
						err := c.roundTrip(uint64(i))
						lat[i] = time.Since(begin)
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
			slices.Sort(lat)
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "frames/s")
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(lat[(b.N*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
			}
		})
	}
}
