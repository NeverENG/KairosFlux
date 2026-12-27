package transport

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ChronoBrew/KairosFlux/kairnet/lifecycle"
)

func TestPendingDispatchExit(t *testing.T) {
	for _, mode := range []string{"complete", "abort", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &Connection{lc: lifecycle.New(), idle: make(chan struct{}, 1)}
				c.lc.MarkActive()
				c.BeginDispatch()
				c.lc.Transition(lifecycle.EventEOF)
				done := make(chan bool, 1)
				go func() { done <- c.waitForDispatch() }()
				synctest.Wait()
				if len(done) != 0 {
					t.Fatal("early exit")
				}
				start := time.Now()
				switch mode {
				case "abort":
					c.lc.Close()
				case "complete":
					c.EndDispatch()
				}
				if ok := <-done; ok != (mode != "timeout") {
					t.Fatal(mode, ok)
				}
				want := time.Duration(0)
				if mode == "timeout" {
					want = connStopWriterDrainTimeout
				}
				if time.Since(start) != want {
					t.Fatal(time.Since(start))
				}
				if mode != "complete" {
					c.EndDispatch()
				}
			})
		})
	}
}

func TestClosedWriterRejectsFrames(t *testing.T) {
	c := &Connection{lc: lifecycle.New(), msgChan: make(chan []byte, 64), msgBuffChan: make(chan []byte, 64)}
	c.lc.Close()
	for range 64 {
		for _, err := range []error{c.SendMsg("reply", nil), c.SendBuffMsg("reply", nil), c.SendRawMsg([]byte("reply"))} {
			if !errors.Is(err, errConnClosed) {
				t.Fatal("accepted after close", err)
			}
		}
	}
	if len(c.msgChan)+len(c.msgBuffChan) != 0 {
		t.Fatal("leaked frames")
	}
}
