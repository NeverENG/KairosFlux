package credit

import (
	"testing"
	"testing/synctest"
)

func TestQueuedCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(100)
		p.Acquire(95)
		large, small := make(chan bool, 1), make(chan bool, 1)
		go func() { large <- p.Acquire(110) }()
		synctest.Wait()
		go func() { small <- p.Acquire(5) }()
		synctest.Wait()
		if len(small) != 0 || p.TryAcquire(1) || !p.Waiting() {
			t.Fatal("later request bypassed the head")
		}
		<-p.Pressure()
		p.Release(95)
		if p.Used() != 110 || !p.Waiting() || !<-large {
			t.Fatal("oversized head should run alone")
		}
		<-p.Pressure()
		p.Release(110)
		if p.Used() != 5 || p.Waiting() || !<-small {
			t.Fatal("second request was not reserved")
		}
		p.Release(5)
	})
}

func TestCreditBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(64)
		p.Acquire(64)
		done := make(chan bool, 64)
		for range 64 {
			go func() { done <- p.Acquire(1) }()
		}
		synctest.Wait()
		if !p.Waiting() || len(p.Pressure()) != 1 {
			t.Fatal("missing pressure")
		}
		p.Release(48)
		if p.Used() != 64 || !p.Waiting() {
			t.Fatal("partial grant")
		}
		p.Close()
		synctest.Wait()
		if len(done) != 64 || p.Waiting() || p.TryAcquire(1) || p.Acquire(1) {
			t.Fatal("queue still active")
		}
		granted := 0
		for range 64 {
			if <-done {
				granted++
			}
		}
		if granted != 48 {
			t.Fatalf("granted %d requests", granted)
		}
		p.Release(64)
		if p.Used() != 0 || p.head != nil || p.tail != nil {
			t.Fatal("retained credit or waiter")
		}
	})
}
