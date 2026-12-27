package dispatch

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

func drainPool(workers, depth uint32, h handler.Handler) *MsgHandle {
	m := NewMsgHandleWithConfig(&config.GlobalConfig{WorkerPoolSize: workers, MaxWorkerTaskLen: depth})
	m.AddRouter("read", h)
	m.StartWorkerPool()
	return m
}

type drainConn struct {
	fakeConnForDivZero
	id uint32
}

func (c *drainConn) ID() uint32 { return c.id }

type drainRequest struct {
	handler.Request
	hits atomic.Int32
}

type drainHandler struct{ handler.BaseRouter }

func (*drainHandler) Handle(req handler.Request) { req.(*drainRequest).hits.Add(1) }

// A reader can still have decoded frames after the worker pool is gone.
// Each request must either reach a worker or run on its submitting reader.
func TestDispatchDuringDrain(t *testing.T) {
	const clients, frames = 128, 64
	m := drainPool(8, 64, &drainHandler{})
	queues := m.taskQueues
	r := make([]drainRequest, clients*frames)
	var ready, done sync.WaitGroup
	ready.Add(clients)
	drain := make(chan struct{})
	for i := range clients {
		done.Go(func() {
			template := NewRequest(codec.NewMessage("read", nil), &drainConn{id: uint32(i)})
			for j := range frames {
				if j == frames/4 {
					ready.Done()
					<-drain
				}
				req := &r[i*frames+j]
				req.Request = template
				m.SendMsgToTaskQueue(req)
			}
		})
	}
	ready.Wait()
	close(drain)
	m.Stop()
	done.Wait()
	missed, duplicate := 0, 0
	for i := range r {
		switch r[i].hits.Load() {
		case 0:
			missed++
		case 1:
		default:
			duplicate++
		}
	}
	queued := 0
	for _, q := range queues {
		queued += len(q)
	}
	if missed+duplicate+queued != 0 {
		t.Fatalf("frames=%d missed=%d duplicates=%d queued=%d", len(r), missed, duplicate, queued)
	}
}

func TestStopReleasesSaturatedQueue(t *testing.T) {
	entered, release, third := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	h := &recordingHandler{onHandle: func() {
		switch calls.Add(1) {
		case 1:
			close(entered)
			<-release
		case 2:
			close(third)
		}
	}}
	m := drainPool(1, 1, h)
	req := NewRequest(codec.NewMessage("read", nil), &drainConn{})
	m.SendMsgToTaskQueue(req)
	<-entered
	m.SendMsgToTaskQueue(req)
	var wg sync.WaitGroup
	wg.Go(func() { m.SendMsgToTaskQueue(req) })
	for range 8 {
		wg.Go(m.Stop)
	}
	select {
	case <-third:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("full queue blocked shutdown")
	}
	close(release)
	wg.Wait()
	if calls.Load() != 3 || m.remaining.Load() != 0 {
		t.Fatal("lost request or worker", calls.Load(), m.remaining.Load())
	}
}

func TestPoolConfigAndLifecycle(t *testing.T) {
	cfg := &config.GlobalConfig{WorkerPoolSize: 2, MaxWorkerTaskLen: 3}
	m := NewMsgHandleWithConfig(cfg)
	cfg.WorkerPoolSize, cfg.MaxWorkerTaskLen = 7, 11
	m.StartWorkerPool()
	m.StartWorkerPool()
	if len(m.taskQueues) != 2 || cap(m.taskQueues[0]) != 3 {
		t.Fatal("queue settings changed after construction")
	}
	m.Stop()
	m.StartWorkerPool()
	if m.taskQueues != nil || m.remaining.Load() != 0 {
		t.Fatal("restarted after stop")
	}
	for range 64 {
		m := NewMsgHandleWithConfig(cfg)
		var wg sync.WaitGroup
		wg.Go(m.StartWorkerPool)
		wg.Go(m.Stop)
		wg.Wait()
		if m.taskQueues != nil || m.remaining.Load() != 0 {
			t.Fatal("worker outlived shutdown")
		}
	}
}
