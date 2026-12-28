package storage

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"

	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/credit"
	"github.com/ChronoBrew/KairosFlux/internal/metrics"
)

// Engine 是 LSM 存储引擎：它同时持有内存中的表与磁盘上的 SSTable 集合，并驱动二者
// 之间的流转。
//
// 注意区分：这里的「内存表」是 SkipList（见 skiplist.go），Engine 是持有它们并连同
// SSTable 一起管理的整条链路。
//
// 内存侧采用双表：
//   - active 接收所有 Put/Delete；
//   - dirty 是正在 flush 的不可变快照，flush 完成后置 nil。
//
// 双表使 flush 能在锁外进行：交换后 dirty 不再被写入，Get 仍可回退查询它，
// 从而避免 flush 与写入相互阻塞。
//
// 读顺序 active → dirty → SSTable；写入受字节级信用背压约束，超预算即阻塞等待 flush
// 归还信用。后台两个协程分别负责 flush 与 compaction。
type Engine struct {
	merges          evolution.Hub
	termPrefetch    atomic.Bool
	termChanges     *[termWindow]termChange
	partitionEpochs *[4096]uint64
	termEpoch       uint64 // protected by mu; increments on every projected overlay change
	active          *SkipList
	dirty           *SkipList // 正在 flush 中的不可变表，可能仍包含未 flush 的旧数据（供 Get 回退查询）
	mu              sync.RWMutex

	// flushCh 与 compactCh 是纯信号：值不携带信息，故用 struct{}。缓冲 1 + 非阻塞发送
	// 合并唤醒。独立累计成功发布次数，避免繁忙的合并线程漏掉后续工作。
	flushCh        chan struct{}
	compactCh      chan struct{}
	compactPending atomic.Uint64
	stopCh         chan struct{}

	sst *SSTable

	closed  bool         // protected by mu, fences publication after projection
	credits *credit.Pool // 字节级令牌桶背压：限制未 flush 数据的内存占用

	// 构造时从 config 快照的阈值：flush 触发大小与 compaction 触发文件数。快照而非在
	// 后台 goroutine（FlushWorker/ListenCompactCh）里读全局 config.G，避免与（测试中）
	// 并发修改全局配置形成数据竞争。
	maxSize       int
	maxCompaction int

	// opts 是构造时传入的参数，引擎此后只认它，不再读全局配置。
	opts Options

	// fileMu 串行化一切「删除 SSTable 文件」的动作：compaction 与保留期回收。
	// 二者若交错，compaction 正在读的源文件可能被回收删除——POSIX 下已打开的 fd 仍可读，
	// 于是那批已回收的数据会被写进合并输出文件，即「已回收的数据复活」。
	fileMu    sync.Mutex
	flushMu   sync.Mutex
	workers   sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// SkipNode 跳表节点
// NewEngine 按 opts 构造存储引擎。参数在此固定，此后不再读全局配置。
// 需要沿用进程配置时传 DefaultOptions()。
func NewEngine(opts Options) *Engine {
	opts = opts.withDefaults()
	mt := &Engine{
		active:        newSkipList(opts.SkipListMaxLevel, opts.SkipListP),
		flushCh:       make(chan struct{}, 1),
		compactCh:     make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
		sst:           NewSSTable(opts),
		credits:       credit.New(opts.MaxInflightBytes),
		maxSize:       opts.MaxMemTableSize,
		maxCompaction: opts.MaxCompactionSize,
		opts:          opts,
	}
	// 注册未 flush 字节数仪表，供周期性指标快照实时读取。
	// The metrics callback must not retain the entire last opened database.
	metrics.SetMemTableGauges(mt.credits.Used, opts.MaxInflightBytes)

	mt.workers.Go(mt.FlushWorker)
	mt.workers.Go(mt.ListenCompactCh)

	// 元信息扫描必须同步完成：引擎在知道磁盘上有哪些 SSTable 之前不能对外服务。
	// 此前它是 goroutine，且 LoadSSTableMetaList 会整体替换 metas，于是与并发的 AddMeta
	// 相争——启动时 WAL 重放触发的 flush 刚登记好元信息，就可能被随后完成的扫描抹掉，
	// 那个 SSTable 的数据直到下次重启前都读不到。复用块索引和随读的小型全键过滤器，其余布隆按需加载。
	mt.sst.LoadSSTableMetaList()
	return mt
}

// newSkipNode 创建新的跳表节点
func (m *Engine) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.active == nil {
		return 0
	}
	return m.active.size
}

// Get 获取指定 key 的值
// 查找顺序：active → dirty → SSTable
func (m *Engine) Get(key []byte) ([]byte, error) {
	// active 的查找必须持锁：Put/Delete 会并发改写其节点指针，无锁遍历可能跟到只连了
	// 一半的新节点，读出错值甚至解引用空指针。SSTable 查找不持锁——它要读磁盘，持锁会让
	// 写入停等 I/O；dirty 一经交换便不再被写入，故也无需持锁。
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, os.ErrClosed
	}
	if m.active == nil || m.active.head == nil {
		m.mu.RUnlock()
		return nil, ErrMemTableUnavailable
	}
	// 先在 active 中查找（最新数据）。命中墓碑(val==nil)即已删除，不再下穿。
	val, found := m.active.search(key)
	dirty := m.dirty
	m.mu.RUnlock()

	if found {
		if val == nil {
			return nil, ErrKeyNotFound
		}
		if m.opts.Projection.enabled() {
			return bytes.Clone(val), nil
		}
		return val, nil
	}

	if dirty != nil && dirty.head != nil {
		if val, found := dirty.search(key); found {
			if val == nil {
				return nil, ErrKeyNotFound
			}
			if m.opts.Projection.enabled() {
				return bytes.Clone(val), nil
			}
			return val, nil
		}
	}

	return m.getFromSSTables(key)
}

// ScanRange 在 [start,end] 闭区间升序遍历最新可见键值，跳过墓碑，对每条命中调用 fn；
// fn 返回 false 可提前停止。start/end 为空分别表示下界/上界不限。
//
// 覆盖 active + dirty + 全部 SSTable；flush 后的数据也必须对 SCAN 可见。
//
// 实现为多路归并：内存表在锁内按范围拷出快照，SSTable 以文件迭代器参与，源序按新旧排列
// （SSTable 由旧到新，其后 dirty，最后 active），故同一 key 只保留最新版本；最新版本是
// 墓碑时整条跳过。
//
// 拷贝内存表而非全程持锁，是因为归并要读磁盘：持锁会让写入停等 I/O，无锁遍历跳表又会与
// 并发写相争。拷贝量由内存表大小天然有界。
//
// fn 内若需在调用返回后继续持有 key/value，应自行拷贝。
func (m *Engine) ScanRange(start, end []byte, fn func(key, value []byte) bool) {
	if err := m.scanRange(start, end, sequential(fn), true); err != nil {
		slog.Error("scan failed", "error", err)
	}
}

// ScanRangeChecked 逐行返回与 ScanRange 相同的视图。调用者若需要完整
// 结果，应在成功后发布，遇到读取错误须丢弃此前收到的前缀。
// 回调主动停止视为成功，仅保证已消费的范围。
func (m *Engine) ScanRangeChecked(start, end []byte, fn func(key, value []byte) bool) error {
	return m.scanRange(start, end, sequential(fn), false)
}

type scanStep func(key, value []byte) (next []byte, more bool)

func sequential(fn func([]byte, []byte) bool) scanStep {
	return func(k, v []byte) ([]byte, bool) { return nil, fn(k, v) }
}

// ScanRangeSeek 固定一次视图，回调可给出下一条要读取的键下界。
// nil 或不大于当前键的下界表示顺序继续，more=false 表示停止。
// 跳过的区间不做完整性检查，遇错时调用方应丢弃已消费的前缀。
func (m *Engine) ScanRangeSeek(start, end []byte, fn func(key, value []byte) (next []byte, more bool)) error {
	return m.scanRange(start, end, fn, false)
}

func (m *Engine) scanRange(start, end []byte, fn scanStep, bestEffort bool) error {
	sources, err := m.pinScan(start, end, bestEffort)
	if err != nil || len(sources) == 0 {
		return err
	}
	mi, err := newMergeIterator(sources)
	defer mi.Close()
	if err != nil {
		return err
	}
	for mi.Next() {
		if mi.Value() == nil {
			continue
		}
		next, more := fn(mi.Key(), mi.Value())
		if !more {
			return nil
		}
		if len(next) > 0 {
			if err := mi.seek(next); err != nil {
				return err
			}
		}
	}
	return mi.Err()
}

// 兼容扫描允许略过独立故障表，但它不能遮盖任何更老的表，
// 否则可能复活旧版本或已撤回的画像。未知上界按无穷大处理。
func overlapsOlder(meta *SSTableMeta, older []*SSTableMeta) bool {
	for _, prev := range older {
		if prev.MaxKeyKnown && bytes.Compare(prev.MaxKey, meta.MinKey) < 0 {
			continue
		}
		if meta.MaxKeyKnown && bytes.Compare(meta.MaxKey, prev.MinKey) < 0 {
			continue
		}
		return true
	}
	return false
}

func (m *Engine) pinScan(start, end []byte, bestEffort bool) ([]entryIterator, error) {
	// 锁内：拷出两张内存表在范围内的条目。
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, os.ErrClosed
	}
	activeEntries := collectRange(m.active, start, end)
	dirtyEntries := collectRange(m.dirty, start, end)
	// 在同一视图内取得文件引用。只在构造迭代器时固定元数据，
	// 合并与回调均在锁外运行。
	m.sst.mu.RLock()
	m.mu.RUnlock()
	defer m.sst.mu.RUnlock()

	metas := m.sst.Metas() // 不可变快照，按落盘先后升序（最旧在前）

	// 源序即新旧序：srcIdx 越大越新，归并去重时保留它。
	var run *rangeIterator
	var sources []entryIterator
	for i, meta := range metas {
		// 先按 [MinKey,MaxKey] 排除与扫描区间无交集的文件，避免为它白开一个迭代器。
		// 对按游标推进的扫描，跳过游标之前的文件，避免文件打开数量随数据规模增长。
		if meta.MaxKeyKnown && len(start) > 0 && bytes.Compare(meta.MaxKey, start) < 0 {
			continue // 整份都在下界之前
		}
		if len(end) > 0 && len(meta.MinKey) > 0 && bytes.Compare(meta.MinKey, end) > 0 {
			continue // 整份都在上界之后
		}
		it, err := newSSTableIteratorFrom(m.sst, meta, start)
		if err != nil {
			if bestEffort && !overlapsOlder(meta, metas[:i]) {
				slog.Warn("scan: skip unreadable SSTable without older overlap", "file", meta.Filepath, "error", err)
				continue
			}
			for _, it := range sources {
				it.Close()
			}
			return nil, fmt.Errorf("scan SSTable %s: %w", meta.Filepath, err)
		}
		if !run.appendTable(it) {
			run = &rangeIterator{tables: []*sstableIterator{it}, start: start, end: end}
			sources = append(sources, run)
		}
	}
	if len(dirtyEntries) > 0 {
		sources = append(sources, newSliceIterator(dirtyEntries))
	}
	if len(activeEntries) > 0 {
		sources = append(sources, newSliceIterator(activeEntries))
	}
	return sources, nil
}

// collectRange 拷出跳表中 [start,end] 内的条目（含墓碑），调用方须持 m.mu。
// 保留墓碑：它要在归并中 shadow 更旧的 SSTable 版本。
func collectRange(sl *SkipList, start, end []byte) []LogEntry {
	if sl == nil {
		return nil
	}
	var out []LogEntry
	for p := sl.firstGTE(start); p != nil; p = p.Next[0] {
		if len(end) > 0 && bytes.Compare(p.Key, end) > 0 {
			break
		}
		out = append(out, LogEntry{Key: bytes.Clone(p.Key), Value: bytes.Clone(p.Value)})
	}
	return out
}

// SnapshotLive 返回 active+dirty 合并后的全部键值快照（active 覆盖 dirty），
// 与 ScanRange 不同：保留墓碑(value==nil)。用于 WAL checkpoint 重写——未 flush 的
// 热数据（含删除墓碑）必须完整保留，否则重放时被删的 key 会从 SSTable 复活。
// 拷贝底层字节，返回后可安全持有。
func (m *Engine) SnapshotLive() []LogEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var a, d *SkipNode
	if m.active != nil {
		a = m.active.head.Next[0]
	}
	if m.dirty != nil {
		d = m.dirty.head.Next[0]
	}

	out := make([]LogEntry, 0)
	for a != nil || d != nil {
		var key, val []byte
		switch {
		case d == nil || (a != nil && bytes.Compare(a.Key, d.Key) < 0):
			key, val = a.Key, a.Value
			a = a.Next[0]
		case a == nil || bytes.Compare(d.Key, a.Key) < 0:
			key, val = d.Key, d.Value
			d = d.Next[0]
		default: // a.Key == d.Key：active 为最新版本
			key, val = a.Key, a.Value
			a = a.Next[0]
			d = d.Next[0]
		}
		out = append(out, LogEntry{Key: bytes.Clone(key), Value: bytes.Clone(val)})
	}
	return out
}

// Put 写入值，nil 表示墓碑。
func (m *Engine) Put(key []byte, value []byte) error {
	return m.put(key, value, m.maxSize)
}

// RecoverWAL restores the unpublished engine. A checkpoint can cover both
// active and dirty tables plus a log tail. Coalesce small replay bursts
// within the normal byte credits, with a separate ceiling for tiny keys.
// The next foreground write uses the ordinary flush threshold again.
func (m *Engine) RecoverWAL(path string) (*WAL, error) {
	limit := m.maxSize
	if m.opts.MaxInflightBytes > 0 && limit < 16<<10 {
		limit = min(16*limit, 16<<10)
	}
	return RecoverWAL(path, func(op uint8, key, value []byte) error {
		if op == WALOpDelete {
			value = nil
		}
		return m.put(key, value, limit)
	})
}

func (m *Engine) put(key, value []byte, limit int) error {
	full := int64(len(key)) + int64(len(value))
	if !m.acquireCredit(full) {
		return os.ErrClosed
	}
	// A signature and its payload must remain immutable together.
	if m.opts.Projection.enabled() {
		key, value = bytes.Clone(key), bytes.Clone(value)
	}
	sig := m.opts.Projection.project(key, value)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.credits.Release(full)
		return os.ErrClosed
	}
	if m.active == nil || m.active.head == nil {
		m.mu.Unlock()
		m.credits.Release(full) // 写入未发生，归还信用
		return ErrMemTableUnavailable
	}

	delta := m.active.insert(key, value)
	if m.opts.Projection.enabled() {
		m.active.record(key, sig)
		m.recordTermChange(key, sig)
	}

	if m.active.size > limit {
		m.StartFlush()
	}
	m.mu.Unlock()

	// 覆盖写实际增量 < 预占的 full，归还多占部分，避免信用单调泄漏
	if over := full - delta; over != 0 {
		m.credits.Release(over)
	} else {
		// 投影期间的压力信号可能已被空刷消耗。归还额度时会检查剩余队列，
		// 没有多占额度时也要让等待者知道这笔数据已可刷盘。
		m.credits.Notify()
	}
	return nil
}

// acquireCredit 为本次写入预占 n 字节信用；不足时先触发 flush 以归还信用，再阻塞等待。
func (m *Engine) acquireCredit(n int64) bool {
	if m.credits.TryAcquire(n) {
		return true
	}
	select {
	case <-m.stopCh:
		return false
	default:
	}
	metrics.BackpressureStalls.Add(1)
	return m.credits.Acquire(n)
}

// InflightBytes 返回当前未 flush（active + 正在刷的 dirty）占用的字节信用，供观测/压测使用。
func (m *Engine) InflightBytes() int64 {
	return m.credits.Used()
}

// Delete 写入墓碑，遮住已刷盘的同名旧值。
func (m *Engine) Delete(key []byte) error {
	return m.Put(key, nil)
}

// Close stops background workers and retires cached SSTable descriptors.
// A pinned reader retains its handle until the last matching closeRef.
func (m *Engine) Close() error {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		m.mu.Unlock()
		m.credits.Close()
		close(m.stopCh)
		m.workers.Wait()
		m.closeErr = m.sst.closeFiles()
	})
	return m.closeErr
}

func (m *Engine) StartFlush() {
	select {
	case m.flushCh <- struct{}{}:
	default:
	}
}

// Flush 将 dirty 表数据刷入 SSTable
// 流程：
//  1. 持锁交换 active → dirty（active 变为 dirty 的不可变快照）
//  2. 创建新的空 active 表用于接受后续写入
//  3. 释放锁，在锁外将 dirty 数据写入 SSTable
//  4. flush 完成后将 dirty 置 nil
func (m *Engine) Flush() {
	m.flush(false)
}

func (m *Engine) retireDirty(before uint64) {
	m.dirty = nil
	// An external publication may have followed the new table while
	// readers still saw dirty on top. Retiring it can reveal another value.
	if before != m.sst.untracked.Load() {
		m.termEpoch += termWindow + 1
		if m.partitionEpochs != nil {
			for i := range m.partitionEpochs {
				m.partitionEpochs[i] = m.termEpoch
			}
		}
	}
}

func (m *Engine) flush(pressureOnly bool) bool {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()
	// 步骤 1-2: 持锁进行交换（快速操作）
	m.mu.Lock()
	// dirty 非 nil 说明上一次 flush 失败遗留，本次直接重试它，不再交换（避免覆盖丢数据）
	if m.dirty == nil {
		if m.active.size == 0 || (pressureOnly && !m.credits.Waiting()) {
			m.mu.Unlock()
			return false
		}
		m.dirty = m.active
		m.active = newSkipList(m.opts.SkipListMaxLevel, m.opts.SkipListP)
	}
	dirty := m.dirty
	before := m.sst.untracked.Load()
	m.mu.Unlock()

	slog.Debug("flushing memtable", "entries", dirty.size)

	allEntries := collectAllEntry(dirty)
	err := m.sst.writeTable(allEntries, dirty, pressureOnly)
	if err != nil {
		slog.Error("flush error", "error", err)
		m.StartFlush() // 重试；dirty 保留不丢数据，信用待重试成功后再释放
		return false
	}

	m.mu.Lock()
	freed := dirty.byteSize
	m.retireDirty(before)
	m.mu.Unlock()

	m.credits.Release(freed) // 归还信用，唤醒被背压阻塞的写
	slog.Debug("flush completed")
	return true
}

func (m *Engine) FlushWorker() {
	for {
		select {
		case <-m.flushCh:
			if m.flush(false) {
				m.requestCompaction()
			}
		case <-m.credits.Pressure():
			// 上一轮归还的额度可能已满足等待者，不要为旧信号再刷一张小表。
			if m.credits.Waiting() && m.flush(true) {
				m.requestCompaction()
			}
		case <-m.stopCh:
			return
		}
	}
}

func (m *Engine) getFromSSTables(key []byte) ([]byte, error) {
	view := m.sst.snapshot.Load()
	if view == nil {
		return nil, ErrKeyNotFound
	}
	v, err := m.sst.lookupNewest(*view, key)
	if err == nil || err == ErrKeyNotFound || view == m.sst.snapshot.Load() {
		return v, err
	}
	// 合并可能在读者打开文件前已切换视图并回收旧表。仅在故障且视图
	// 发生变化时固定当前视图重试一次，避免把正常回收误报成读故障。
	m.sst.mu.RLock()
	defer m.sst.mu.RUnlock()
	return m.sst.lookupNewest(m.sst.Metas(), key)
}

func (ss *SSTable) lookupNewest(metas []*SSTableMeta, key []byte) ([]byte, error) {
	// 新→旧遍历：metas 按落盘先后追加（最旧在前），故逆序取首个命中即为最新版本，
	// 避免旧 SSTable 的陈旧值盖过新 SSTable 中对同一 key 的覆盖写。
	//
	// 正确性不变量（慎改）：此处判定 newest-wins 只看 metas 顺序、不看 level。它依赖
	// 「同一 key 的最新值所在文件的创建 ts 最大」——这是当前「一次 compaction 卷走整层」机制
	// 的涌现性质（每次 L0 compaction 卷走全部 L0，新写不会被落在浅层而其它数据继续下沉），
	// 不是构造保证。重启由 LoadSSTableMetaList 按创建 ts 重建 metas 维持之（见其注释与
	// recency_test.go / recency_fuzz_test.go 守卫）。
	// 若改为 overlap-aware / 部分选择 compaction，该不变量会被打破（新写可滞留浅层、旧值
	// 经深层 compaction 获得更大 ts 而倒挂），必须改用 per-key 序号等显式 recency，否则会无声重新
	// 引入「重启后读到陈旧值」。
	for i := len(metas) - 1; i >= 0; i-- {
		meta := metas[i]
		// 用 [MinKey, MaxKey] 快速排除不可能命中的文件。MinKey 取自文件头部，恒可信；
		// MaxKey 仅在取自块索引时可信，否则跳过上界判断（宁可多扫一个文件，也不能因为
		// 猜错上界而漏掉命中的 key）。
		if bytes.Compare(key, meta.MinKey) < 0 {
			continue
		}
		if meta.MaxKeyKnown && bytes.Compare(key, meta.MaxKey) > 0 {
			continue
		}

		value, found, err := ss.readPoint(meta.Filepath, key, meta.Size)
		if err != nil {
			return nil, fmt.Errorf("read SSTable %s: %w", meta.Filepath, err)
		}
		if found {
			if value == nil {
				break
			}
			return value, nil
		}
	}
	return nil, ErrKeyNotFound
}

// FlushToSSTable 将 entries 写入临时跳表并立即 Flush 到 SSTable
// 不经过 active 表，不影响正常读写，专用于快照重放等场景
func (m *Engine) FlushToSSTable(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}

	// 创建临时跳表，按序插入（同 key 自动去重/更新）。
	// Value==nil 为墓碑，按墓碑插入而非物理删除：快照中的删除需写入墓碑以 shadow
	// 旧 SSTable 中的同名值，否则该 key 会在读路径被「复活」。
	tmp := newSkipList(m.opts.SkipListMaxLevel, m.opts.SkipListP)
	for _, entry := range entries {
		tmp.insert(entry.Key, entry.Value)
	}

	// 从临时跳表收集有序条目
	sorted := collectAllEntry(tmp)
	if len(sorted) == 0 {
		return nil
	}

	// 写入 SSTable（SSTable 内部有锁保护元数据并发安全）
	if err := m.sst.WriteToSSTable(sorted); err != nil {
		return fmt.Errorf("storage: flush snapshot to sstable: %w", err)
	}

	m.requestCompaction()

	slog.Info("FlushToSSTable completed", "entries", len(sorted))
	return nil
}

func (m *Engine) requestCompaction() {
	m.compactPending.Add(1)
	select {
	case m.compactCh <- struct{}{}:
	default:
	}
}

func (m *Engine) ListenCompactCh() {
	for {
		select {
		case <-m.compactCh:
			// A notification may cover a burst. Bound retries by actual
			// publications and release fileMu between rounds for retention.
			for range m.compactPending.Swap(0) {
				if !m.compact(0, true) {
					break
				}
			}
		case <-m.stopCh:
			return
		}
	}
}

// CompactSSTable explicitly merges the full eligible run at each level.
func (m *Engine) CompactSSTable(startLevel int) {
	m.compact(startLevel, false)
}

// A flush signal is one unit of background work per level. A reopened
// database can contain hundreds of bulk-loaded L0 files. Do not let a
// single new write pin and rewrite all of them, or start a cascade on close.
func (m *Engine) compact(startLevel int, background bool) bool {
	progressed := false
	m.fileMu.Lock()
	defer func() {
		m.fileMu.Unlock()
		if progressed {
			m.merges.Published("")
		}
	}()
	maxLevel := 10

	for level := startLevel; level < maxLevel; level++ {
		if background {
			select {
			case <-m.stopCh:
				return false
			default:
			}
		}
		files := compactionRun(m.sst.Metas(), level, m.maxCompaction, background)
		if len(files) == 0 {
			continue
		}

		slog.Info("compacting level", "level", level, "files", len(files))

		newMeta := m.sst.buildMerged(files, level+1)
		if newMeta == nil {
			slog.Error("failed to merge level", "level", level)
			continue
		}

		m.sst.addMerged(newMeta, files[len(files)-1], files)
		for _, meta := range files {
			m.sst.DeleteSSTable(meta)
		}

		progressed = true
		slog.Info("level compaction completed", "level", level)
	}
	return progressed
}

// Compactions emits coalescible hints after installing merged runs and releasing fileMu.
func (m *Engine) Compactions() evolution.PublicationSource { return &m.merges }
