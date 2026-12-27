package kairnet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

type delayedReply struct{ handler.BaseRouter }

func (*delayedReply) Handle(r Request) {
	time.Sleep(2 * time.Millisecond)
	_ = r.Conn().SendMsg("reply", r.MsgData())
}

// One connection per exchange. Count only verified replies as goodput.
func BenchmarkV1HalfClose(b *testing.B) {
	for _, n := range []int{1, 8, 32, 64} {
		b.Run(fmt.Sprintf("clients=%d", n), func(b *testing.B) {
			s := NewServer()
			s.IP, s.Port = "127.0.0.1", 0
			s.AddHandler("probe", &delayedReply{})
			s.Start()
			defer s.Stop()
			if s.listener == nil {
				b.Fatal("listen")
			}
			address := s.listener.Addr().String()
			exchange := func(i int) error {
				conn, err := net.DialTimeout("tcp4", address, 2*time.Second)
				if err != nil {
					return err
				}
				defer conn.Close()
				if err := conn.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
					return err
				}
				payload := make([]byte, 256)
				binary.BigEndian.PutUint64(payload, uint64(i))
				dp := codec.NewDataPack()
				frame, err := dp.Pack(codec.NewMessage("probe", payload))
				if err != nil {
					return err
				}
				if _, err = conn.Write(frame); err != nil {
					return err
				}
				if err = conn.(*net.TCPConn).CloseWrite(); err != nil {
					return err
				}
				reply, err := dp.Decode(conn, 1024, nil)
				if err != nil {
					return err
				}
				if reply.MsgID() != "reply" || !bytes.Equal(payload, reply.Payload()) {
					return fmt.Errorf("incorrect payload %d", i)
				}
				return nil
			}
			var wg sync.WaitGroup
			var lost atomic.Int64
			start := make(chan struct{})
			lat := make([]time.Duration, b.N)
			for j := range min(n, b.N) {
				wg.Go(func() {
					<-start
					for i := j; i < b.N; i += n {
						begin := time.Now()
						err := exchange(i)
						if errors.Is(err, io.EOF) {
							lost.Add(1)
							continue
						}
						if err != nil {
							b.Error(err)
							return
						}
						lat[i] = time.Since(begin)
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
			if !s.ConnMgr.Wait(5*time.Second) || s.ConnMgr.Len() != 0 {
				b.Fatal("connections retained")
			}
			slices.Sort(lat)
			lat = lat[lost.Load():]
			b.ReportMetric(float64(lost.Load()), "lost")
			b.ReportMetric(float64(len(lat))/b.Elapsed().Seconds(), "verified/s")
			if len(lat) > 0 {
				for _, q := range []int{50, 95, 99} {
					b.ReportMetric(float64(lat[(len(lat)*q-1)/100])/1e6, fmt.Sprintf("p%d-ms", q))
				}
			}
			if lost.Load() != 0 {
				b.Errorf("missing replies: %d", lost.Load())
			}
		})
	}
}
