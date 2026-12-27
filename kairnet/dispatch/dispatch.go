// Package dispatch 是分发层：路由表（msgID → Handler）、worker 池调度、
// panic 隔离——见 docs/rfc/bannet-重构.md C.2/C.5，msghandle.go 整体迁入。
package dispatch

import (
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/internal/metrics"
	"github.com/ChronoBrew/KairosFlux/kairnet/handler"
)

// Dispatcher 是分发层对外暴露的契约，供 transport 持有（transport 通过
// 根包传入的实例调用，不 import 本包——见 docs/rfc/bannet-重构.md C.4.2
// "transport 与 dispatch 是兄弟关系，互相不依赖，只在根包协调"）。
type Dispatcher interface {
	AddRouter(msgID string, router handler.Handler)
	DoMsgHandle(request handler.Request)
	StartWorkerPool()
	SendMsgToTaskQueue(request handler.Request)
	Stop()
}

type MsgHandle struct {
	routers        map[string]handler.Handler
	workerPoolSize uint32
	queueDepth     uint32

	// 读锁只保护投递，不跨越业务回调。停机先唤醒满队列上的发送者，
	// 再取写锁关闭队列，保证最后一笔投递先于 worker 退出。
	queueMu    sync.RWMutex
	taskQueues []chan handler.Request
	stopOnce   sync.Once
	stopCh     chan struct{}
	remaining  atomic.Int64
	drained    chan struct{}
}

func NewMsgHandle() *MsgHandle {
	return NewMsgHandleWithConfig(config.G)
}

// NewMsgHandleWithConfig 在构造时固定该实例的并发和排队上限。
func NewMsgHandleWithConfig(cfg *config.GlobalConfig) *MsgHandle {
	return &MsgHandle{
		routers:        make(map[string]handler.Handler),
		workerPoolSize: cfg.WorkerPoolSize,
		queueDepth:     cfg.MaxWorkerTaskLen,
		stopCh:         make(chan struct{}),
		drained:        make(chan struct{}),
	}
}

var _ Dispatcher = &MsgHandle{}

func (m *MsgHandle) AddRouter(msgID string, r handler.Handler) {
	if _, ok := m.routers[msgID]; ok {
		slog.Warn("kairnet duplicate route registration ignored", "msgID", msgID)
		return
	}
	m.routers[msgID] = r
}

// DoMsgHandle 分派一条请求给注册的 Handler。
//
// recover 兜底：这里执行的是外部注册的业务代码（PreHandle/Handle/PostHandle），
// 一个坏帧触发业务代码里的 nil 解引用/越界/类型断言失败等任意 panic，此前会
// 直接顺着调用栈往上冒——由 worker 池的 for range taskQueue { DoMsgHandle(request) }
// 发起的这个 goroutine 一旦 panic 不被捕获，Go 运行时会终止整个进程，不只是
// 这一个连接。审计时用一个故意 panic 的 Handler 验证过这一点是真实可触发的
// （服务端连同其它所有正常连接一起被打死），不是假设风险。
//
// worker 池场景下后果更严重：panic 不仅崩进程，还会让那个 worker 的
// for range 循环终止——如果这次侥幸没崩掉整个进程（比如未来某处加了顶层
// recover），这个 worker 也已经永久停止消费它的任务队列。故 recover 必须
// 挡在这里，而不是只挡在更外层。
//
// workerPoolSize==0 时 SendMsgToTaskQueue 会直接在调用方（transport 的连接
// 读循环）所在的 goroutine 上同步调用本方法（见下）——这里同样需要 recover，
// 否则一个业务 panic 会直接打穿读循环所在的 goroutine，效果和"没有 recover
// 的 worker 池"一样严重。
func (m *MsgHandle) DoMsgHandle(request handler.Request) {
	defer func() {
		if r := recover(); r != nil {
			metrics.PanicsRecovered.Add(1)
			slog.Error("kairnet handler panicked, recovered", "msgID", request.MsgID(),
				"panic", r, "stack", string(debug.Stack()))
		}
	}()

	h, ok := m.routers[request.MsgID()]
	if !ok {
		slog.Error("kairnet unregistered msgID", "msgID", request.MsgID())
		return
	}
	if h.PreHandle(request) == handler.HookDrop {
		return
	}
	h.Handle(request)
	h.PostHandle(request)
}

func (m *MsgHandle) StartWorkerPool() {
	m.queueMu.Lock()
	defer m.queueMu.Unlock()
	if m.workerPoolSize == 0 || m.taskQueues != nil {
		return
	}
	select {
	case <-m.stopCh:
		return
	default:
	}
	m.taskQueues = make([]chan handler.Request, m.workerPoolSize)
	m.remaining.Store(int64(m.workerPoolSize))
	for i := range m.taskQueues {
		m.taskQueues[i] = make(chan handler.Request, m.queueDepth)
		go m.StartOneWorker(i, m.taskQueues[i])
	}
}

// SendMsgToTaskQueue 是分发层唯一的请求投递入口：按连接 ID 取模分派到专属
// worker，专属队列满时 work-stealing；workerPoolSize==0 时直接同步执行。
//
// 这也是本次重构 bug②的修复点：此前 transport 层（connection.go 的
// StartReader）在 useWorkerPool==false 时会另起一个不受追踪、没有上限的
// goroutine（`go c.MsgHandle.DoMsgHandle(req)`）——见
// docs/rfc/bannet-重构.md B.4/C.3："这类 goroutine 数量不设上限，是...
// 潜在的 goroutine 数量爆炸风险"。RFC C.3 的结论很明确：不是给这类
// goroutine 补一个追踪/通知机制，而是让它不再存在——分发层统一只有这一个
// 入口，workerPoolSize==0 时的"退化模式"是这个入口内部的一个分支（直接在
// 调用方的 goroutine 上同步跑完），不是调用方自己另起炉灶。这样一来：
//
//   - 不再有游离的、生命周期不受任何对象追踪的 goroutine；
//   - 同步执行天然绑定在调用方（该连接的读循环）的 goroutine 上——它的
//     创建、执行、退出都在同一个已有的、受连接生命周期约束的 goroutine
//     里完成，不需要额外的等待/追踪原语，因为根本没有新增 goroutine；
//   - 作为直接后果，同一连接的多个请求不再可能并发乱序执行（此前
//     `go DoMsgHandle` 是"发一个不等完成就读下一帧"，多个请求的处理
//     在时间上可能重叠、完成顺序也不保证），而是像 worker 池模式一样
//     顺序处理——这是该 bug 修复要求的行为收紧，不是意外：真正需要
//     "同连接内请求并发处理"效果的部署，应该用 WorkerPoolSize>0（worker
//     池提供有限界的并发，而不是继续依赖"每帧一个不设上限的临时
//     goroutine"这个本身就是漏洞的实现细节）。
//
// workerPoolSize==0 时不做取模：Connection 曾经独立读一次
// config.G.WorkerPoolSize 快照（useWorkerPool）来决定要不要走这个方法，
// 与本结构体构造时读的快照可能不一致而导致取模除零 panic——这个不一致
// 的根源（两次独立快照）已随本次重构消失：调用方（transport）不再自己
// 判断"用不用池"，一律调用本方法，是否用池完全由这里唯一一次快照决定。
func (m *MsgHandle) SendMsgToTaskQueue(request handler.Request) {
	if m.workerPoolSize > 0 {
		conn := request.Conn()
		home := conn.ID() % m.workerPoolSize
		tracker, _ := conn.(dispatchTracker)
		if tracker != nil {
			tracker.BeginDispatch()
		}
		if m.enqueue(request, home) {
			return
		}
		if tracker != nil {
			tracker.EndDispatch()
		}
	}
	// 同步回退在读协程内执行，解码下一帧前一定已完成。
	m.DoMsgHandle(request)
}

// 可选的连接级追踪。读端收到 EOF 后只需等待自己的已投递帧。
type dispatchTracker interface {
	BeginDispatch()
	EndDispatch()
}

func (m *MsgHandle) runQueued(req handler.Request) {
	if tracker, ok := req.Conn().(dispatchTracker); ok {
		defer tracker.EndDispatch()
	}
	m.DoMsgHandle(req)
}

func (m *MsgHandle) enqueue(request handler.Request, home uint32) bool {
	m.queueMu.RLock()
	defer m.queueMu.RUnlock()
	if m.taskQueues == nil {
		return false
	}
	for i := range m.workerPoolSize {
		select {
		case m.taskQueues[(home+i)%m.workerPoolSize] <- request:
			return true
		default:
		}
	}
	// 全满时施加背压。Stop 在等待写锁前关闭 stopCh。
	select {
	case m.taskQueues[home] <- request:
		return true
	case <-m.stopCh:
		return false
	}
}

func (m *MsgHandle) StartOneWorker(workerID int, taskQueue chan handler.Request) {
	defer func() {
		if m.remaining.Add(-1) == 0 {
			close(m.drained)
		}
	}()
	slog.Debug("kairnet worker started", "workerID", workerID)
	for req := range taskQueue {
		m.runQueued(req)
	}
	slog.Debug("kairnet worker exited", "workerID", workerID)
}

// stopDrainTimeout 是 Stop 等待 worker 池排空的上限。正常关闭下这个等待
// 应该由"所有排队请求处理完"这个有限的工作量决定，设上限只是防御性的：
// 一个卡住的 Handler（比如死循环或永久阻塞的外部调用）不该让整个优雅关闭
// 流程永久挂起——超时后记录警告并继续，把"是否可接受"的判断留给运维通过
// 日志发现，而不是让 Stop 本身失去时限。
const stopDrainTimeout = 5 * time.Second

// Stop 关闭投递入口，等待所有已入队的请求处理完，最长等待 stopDrainTimeout。
// 连接读协程的同步回退独立于此，由服务器的连接关闭流程回收。
func (m *MsgHandle) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		m.queueMu.Lock()
		queues := m.taskQueues
		m.taskQueues = nil
		m.queueMu.Unlock()
		if len(queues) == 0 {
			return
		}
		for _, q := range queues {
			close(q)
		}
		select {
		case <-m.drained:
			slog.Debug("kairnet worker pool drained")
		case <-time.After(stopDrainTimeout):
			slog.Warn("kairnet worker pool did not drain within timeout, continuing shutdown anyway")
		}
	})
}
