// Package credit 提供字节级信用池（令牌桶式背压）：写入方 Acquire 占用字节信用，
// 持久化方 Release 归还信用；信用不足时 Acquire 阻塞，从而把未持久化数据的内存占用
// 限制在预算之内。它本身与具体存储无关，可被任何"写入快、落盘慢"的路径复用。
package credit

import (
	"sync"
	"sync/atomic"
)

type request struct {
	n       int64
	ready   chan struct{}
	granted bool
	next    *request
}

// Pool 是一个按字节计量的阻塞式信用池。零值不可用，请用 New 构造。
type Pool struct {
	mu         sync.Mutex
	head, tail *request
	waiting    atomic.Bool
	pressure   chan struct{}
	budget     int64 // <=0 表示不限制（背压关闭）
	used       int64
	closed     bool
}

// New 构造一个预算为 budget 字节的信用池；budget <= 0 表示不限制。
func New(budget int64) *Pool {
	return &Pool{budget: budget, pressure: make(chan struct{}, 1)}
}

// fits 报告在已用 used 之上再占 n 是否允许（调用者须持锁）。
// 规则：预算关闭、或池空（保证至少一条能写入，避免超大单条永久阻塞）、或不超预算 → 允许。
func (p *Pool) fits(n int64) bool {
	return p.budget <= 0 || p.used == 0 || n <= p.budget-p.used
}

// TryAcquire 不阻塞地尝试占用 n 字节信用，成功返回 true。
func (p *Pool) TryAcquire(n int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed && p.head == nil && p.fits(n) {
		p.used += n
		return true
	}
	return false
}

// Acquire 占用 n 字节信用；信用不足时阻塞，直到他方 Release 释放出空间。
// 池关闭时返回 false，不占用信用。
func (p *Pool) Acquire(n int64) bool {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return false
	}
	if p.head == nil && p.fits(n) {
		p.used += n
		p.mu.Unlock()
		return true
	}
	r := &request{n: n, ready: make(chan struct{})}
	if p.head == nil {
		p.head = r
		p.waiting.Store(true)
		p.Notify()
	} else {
		p.tail.next = r
	}
	p.tail = r
	p.mu.Unlock()
	<-r.ready
	return r.granted
}

// Pressure 是合并后的背压提示。归还额度可能已满足整个队列，
// 消费者真正开始落盘前应再次检查 Waiting。
func (p *Pool) Pressure() <-chan struct{} { return p.pressure }

// Waiting 只报告尚未分配额度的请求，不包含已获额度但尚未恢复调度的写者。
func (p *Pool) Waiting() bool { return p.waiting.Load() }

// Notify 在已预占的数据变得可刷盘时补发提示，不阻塞发布者。
func (p *Pool) Notify() {
	if p.Waiting() {
		select {
		case p.pressure <- struct{}{}:
		default:
		}
	}
}

// 在锁内预留额度，再按到达顺序唤醒，避免小请求反复抢占大请求的额度。
func (p *Pool) grantLocked() {
	for p.head != nil && (p.closed || p.fits(p.head.n)) {
		r := p.head
		p.head = r.next
		r.next = nil
		if !p.closed {
			p.used += r.n
			r.granted = true
		}
		close(r.ready)
	}
	if p.head == nil {
		p.tail = nil
		p.waiting.Store(false)
	} else {
		p.Notify()
	}
}

// Close 拒绝新申请并唤醒所有等待者。已预占的信用仍由持有者归还。
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	p.grantLocked()
	p.mu.Unlock()
}

// Release 归还信用，只唤醒本轮获得额度的请求。
func (p *Pool) Release(n int64) {
	p.mu.Lock()
	p.used = max(0, p.used-n)
	if p.head != nil {
		p.grantLocked()
	}
	p.mu.Unlock()
}

// Used 返回当前已占用字节数。
func (p *Pool) Used() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used
}
