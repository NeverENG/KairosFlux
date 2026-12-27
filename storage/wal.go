package storage

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"
)

// WAL 操作码
const (
	WALOpPut    uint8 = 1
	WALOpDelete uint8 = 2
)

// 文件系统权限：目录 0o755、文件 0o644（标准约定，抽成命名常量避免散落的魔法数）。
const (
	dirPerm  = 0o755
	filePerm = 0o644
)

// walMaxBatch 单次 group commit 最多攒多少个请求（每个一至两条记录）再 fsync，防止极端突发下批次无界增长。
const walMaxBatch = 256

const walBufferSize = 64 << 10

// walReq 一条待落盘的写请求；done 用于回传该请求所在批次的 fsync 结果。
type walReq struct {
	op     uint8
	key    []byte
	value  []byte
	done   chan error
	order  *walOrder
	follow *walReq // Optional second record shares admission, sync and completion.
}

// walOrder 只保留物理键和相邻发布者的信号，后继不持有前驱的值。
// 只有同键发布发生重叠时才需要分配通知通道。
type walOrder struct {
	key      string
	previous <-chan struct{}
	next     chan struct{}
}

// WALRecord 一条完整 WAL 记录，供 Rewrite 批量重建 WAL 内容时使用。
type WALRecord struct {
	Op    uint8
	Key   []byte
	Value []byte
}

// walRewrite 一次 WAL 重写请求：把 WAL 内容整体替换为 records，done 回传结果。
type walRewrite struct {
	records []WALRecord
	done    chan error
}

// WAL 存储层预写日志：standalone 模式下，写先 append + fsync 到此处再进 memtable，
// 提供单机崩溃恢复。记录格式 [op u8][klen u32][vlen u32][key][value]（BigEndian）。
// 与 Raft/raft_wal.go 一致：重放读到残缺尾部记录时直接停止（撕裂的尾写按 EOF 处理），
// 不使用 CRC。重放是幂等盲写（Put/Delete），未截断的 WAL 反复重放也安全。
//
// 写入走 group commit：所有 Append 把请求投递到 reqCh，由唯一的 flushLoop 攒批——
// 把当前排队的并发写一次性写入后只 fsync 一次，再唤醒整批等待者。这既把 N 次 fsync
// 摊销为 1 次（并发越高摊销越充分），又使 flushLoop 成为文件的唯一写者，从而不存在
// 并发 Write+Sync。持久化契约：Append 返回即代表该记录已 fsync 落盘。
type WAL struct {
	file      *os.File
	path      string
	reqCh     chan *walReq
	rewriteCh chan *walRewrite
	closeCh   chan struct{}
	done      chan struct{} // flushLoop 退出后关闭
	once      sync.Once
	closeErr  error
	synced    atomic.Uint64

	// 仅记录还在发布的物理键。commit 按日志顺序登记，调用方在锁外应用。
	publishMu sync.Mutex
	tails     map[string]*walOrder
}

// NewWAL 打开（或创建）WAL 文件，以追加模式准备写入，并启动 group commit flushLoop。
func NewWAL(path string) (*WAL, error) {
	return RecoverWAL(path, nil)
}

// RecoverWAL replays complete records and removes a torn suffix before the
// first append. The caller must exclusively own the path during recovery.
// A failed callback aborts opening without truncating the file.
func RecoverWAL(path string, apply func(uint8, []byte, []byte) error) (*WAL, error) {
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, dirPerm); err != nil {
			return nil, err
		}
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_RDWR|os.O_CREATE, filePerm)
	if err != nil {
		return nil, err
	}
	valid, size, err := scanWAL(f, apply)
	if err == nil && valid < size {
		if err = f.Truncate(valid); err == nil {
			err = f.Sync()
		}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	w := &WAL{
		file:      f,
		path:      path,
		reqCh:     make(chan *walReq),
		rewriteCh: make(chan *walRewrite),
		closeCh:   make(chan struct{}),
		done:      make(chan struct{}),
	}
	go w.flushLoop()
	return w, nil
}

// Close 停止 flushLoop（其会先排空已投递的请求）并关闭底层文件。
func (w *WAL) Close() error {
	w.once.Do(func() {
		close(w.closeCh)
		<-w.done
		w.closeErr = w.file.Close()
	})
	return w.closeErr
}

// SyncedBatches counts successful append syncs since opening this WAL.
// It excludes recovery, checkpoint rewrites and failed syncs.
func (w *WAL) SyncedBatches() uint64 { return w.synced.Load() }

// Append 追加一条记录，返回时该记录已随所在批次一起 fsync 落盘。
// 删除墓碑用 op=WALOpDelete、value 传 nil。
func (w *WAL) Append(op uint8, key, value []byte) error {
	return w.AppendAndApply(op, key, value, nil)
}

// AppendAndApply 与 Append 共用 group commit。同步成功后由调用者执行 apply，
// 同一物理键按 WAL 顺序应用，不同键可并发。apply 不能递归等待同键写入。
// apply 返回错误也不会撤销已持久化的记录。调用者负责与 Rewrite 协调。
func (w *WAL) AppendAndApply(op uint8, key, value []byte, apply func(uint8, []byte, []byte) error) error {
	if err := checkRecord(op, key, value); err != nil {
		return err
	}
	req := &walReq{op: op, key: key, value: value, done: make(chan error, 1)}
	if apply != nil {
		req.order = &walOrder{key: string(key)}
	}
	return w.submit(req, apply)
}

// AppendPairAndApply appends two distinct keys consecutively with a single
// durability barrier. This is an ordered publication, not a transaction:
// recovery of a torn suffix may yield just the first record. The caller
// must tolerate that prefix. Both keys follow the same ordering as single
// writes. As with AppendAndApply, callbacks must not wait for either key.
func (w *WAL) AppendPairAndApply(first, second WALRecord, apply func(uint8, []byte, []byte) error) error {
	if err := checkRecord(first.Op, first.Key, first.Value); err != nil {
		return err
	}
	if err := checkRecord(second.Op, second.Key, second.Value); err != nil {
		return err
	}
	if string(first.Key) == string(second.Key) {
		return fmt.Errorf("wal: ordered pair requires distinct keys")
	}
	req := &walReq{op: first.Op, key: first.Key, value: first.Value, done: make(chan error, 1),
		follow: &walReq{op: second.Op, key: second.Key, value: second.Value}}
	if apply != nil {
		req.order = &walOrder{key: string(first.Key)}
		req.follow.order = &walOrder{key: string(second.Key)}
	}
	return w.submit(req, apply)
}

func (w *WAL) submit(req *walReq, apply func(uint8, []byte, []byte) error) error {
	select {
	case w.reqCh <- req:
	case <-w.closeCh:
		return os.ErrClosed
	}
	if err := <-req.done; err != nil || apply == nil {
		return err
	}
	w.awaitApply(req.order)
	defer w.finishApply(req.order)
	if req.follow != nil {
		// Join both predecessors even on callback failure. Releasing the
		// second key early would allow its successor to overtake a writer.
		w.awaitApply(req.follow.order)
		defer w.finishApply(req.follow.order)
	}
	if err := apply(req.op, req.key, req.value); err != nil {
		return err
	}
	if r := req.follow; r != nil {
		return apply(r.op, r.key, r.value)
	}
	return nil
}

func (w *WAL) awaitApply(order *walOrder) {
	if order.previous != nil {
		<-order.previous
	}
}

// Rewrite 把 WAL 内容整体替换为 records（截断后重写并 fsync），用于 checkpoint 自清洁。
// 调用方必须保证调用期间没有并发 Append（否则会丢写）：本项目由 KVServer.cpMu 独占锁
// 让所有写静默后再调用。重写经 flushLoop 执行以维持"文件唯一写者"不变式。
func (w *WAL) Rewrite(records []WALRecord) error {
	for _, r := range records {
		if err := checkRecord(r.Op, r.Key, r.Value); err != nil {
			return err
		}
	}
	rw := &walRewrite{records: records, done: make(chan error, 1)}
	select {
	case w.rewriteCh <- rw:
		return <-rw.done
	case <-w.closeCh:
		return os.ErrClosed
	}
}

// flushLoop 是文件的唯一写者：先接收已就绪的请求，连续并发时再短暂合批，
// 全部写入后只 fsync 一次，再把结果回传给整批。两个投递通道均无缓冲，
// 每次回到 select 时所有已接收请求均已回复。关闭时尚未投递的请求由 closeCh 唤醒。
func (w *WAL) flushLoop() {
	defer close(w.done)
	batch := make([]*walReq, 0, walMaxBatch)
	var window commitWindow
	defer window.stop()
	writer := bufio.NewWriterSize(w.file, walBufferSize)
	for {
		select {
		case first := <-w.reqCh:
			// The WAL goroutine serializes both stages. Trace only batch
			// sizes and timings, never keys or payloads.
			collect := trace.StartRegion(context.Background(), "wal.collect")
			batch = window.collect(w, batch, first)
			collect.End()
			if trace.IsEnabled() {
				trace.Logf(context.Background(), "wal.requests", "%d", len(batch))
			}
			w.commit(writer, batch)
			clear(batch)
		case rw := <-w.rewriteCh:
			old := w.file
			err := w.doRewrite(rw.records)
			if w.file != old {
				// The rename may have succeeded even if directory sync failed.
				writer.Reset(w.file)
			}
			rw.done <- err
		case <-w.closeCh:
			return
		}
	}
}

// drainInto 非阻塞地把当前排队的请求追加进 batch，直到队列空或达到批次上限。
func (w *WAL) drainInto(batch *[]*walReq) {
	for len(*batch) < walMaxBatch {
		select {
		case r := <-w.reqCh:
			*batch = append(*batch, r)
		default:
			return
		}
	}
}

// A concurrent wave often arrives in two pieces, separated only by
// goroutine scheduling. Use one short grace period after observing
// contention. A singleton stream never arms a timer, and one quiet
// batch forgets prior contention. Only the WAL writer owns this timer.
type commitWindow struct{ timer *time.Timer }

func (c *commitWindow) stop() {
	if c.timer != nil {
		c.timer.Stop()
	}
}

func (c *commitWindow) collect(w *WAL, prior []*walReq, first *walReq) []*walReq {
	const minimum = 4
	batch := append(prior[:0], first)
	w.drainInto(&batch)
	if len(batch) == walMaxBatch || (len(prior) < minimum && len(batch) < minimum) {
		return batch
	}
	// Dense bursts frequently split across two durability barriers.
	// Decide once from the drained queue and the immediately preceding
	// batch. Later arrivals cannot extend the deadline.
	grace := 150 * time.Microsecond
	if len(prior) >= 16 || len(batch) >= 16 {
		grace = 350 * time.Microsecond
	}
	if c.timer == nil {
		c.timer = time.NewTimer(grace)
	} else {
		c.timer.Reset(grace)
	}
	w.gather(&batch, c.timer.C)
	return batch
}

// One deadline per busy group, never extended by a new arrival.
// Closing cuts the wait short but all accepted requests still reach commit.
func (w *WAL) gather(batch *[]*walReq, deadline <-chan time.Time) {
	for len(*batch) < walMaxBatch {
		select {
		case r := <-w.reqCh:
			*batch = append(*batch, r)
		case <-deadline:
			return
		case <-w.closeCh:
			return
		}
	}
}

// commit 顺序写入整批记录后只 fsync 一次，并把同一结果回传给批内每个等待者。
func (w *WAL) commit(writer *bufio.Writer, batch []*walReq) {
	var err error
	for _, r := range batch {
		if err == nil {
			err = bufferRecord(writer, r.op, r.key, r.value)
			if next := r.follow; err == nil && next != nil {
				err = bufferRecord(writer, next.op, next.key, next.value)
			}
		}
	}
	if err == nil {
		err = writer.Flush()
	}
	if err == nil {
		syncRegion := trace.StartRegion(context.Background(), "wal.sync")
		err = w.file.Sync()
		syncRegion.End()
		if err == nil {
			w.synced.Add(1)
		}
	}
	for _, r := range batch {
		// 在唤醒调用者之前连接同键前驱，覆盖批内与跨批写入。
		if err == nil && r.order != nil {
			w.linkApply(r.order)
			if r.follow != nil {
				w.linkApply(r.follow.order)
			}
		}
		r.done <- err
	}
}

func (w *WAL) linkApply(order *walOrder) {
	w.publishMu.Lock()
	defer w.publishMu.Unlock()
	if w.tails == nil {
		w.tails = make(map[string]*walOrder)
	}
	if prev := w.tails[order.key]; prev != nil {
		prev.next = make(chan struct{})
		order.previous = prev.next
	}
	w.tails[order.key] = order
}

func (w *WAL) finishApply(order *walOrder) {
	w.publishMu.Lock()
	if order.next == nil {
		delete(w.tails, order.key)
	} else {
		close(order.next)
	}
	w.publishMu.Unlock()
}

// doRewrite 通过"临时文件 + 原子 rename"把 WAL 内容整体替换为 records。
// 不能就地 Truncate(0)+重写：那三步非原子，若在 Truncate 之后、重写 fsync 之前崩溃，
// WAL 会残缺/清空——而快照里的 active+dirty 尚无 SSTable 副本，会丢已 ack 的写。
// 先把 records 写满并 fsync 到 tmp，再 rename 覆盖（POSIX 原子），最后 fsync 父目录
// 让 rename 本身持久。恢复时只会看到完整的旧 WAL 或完整的新 WAL，绝不残缺。
// 只由 flushLoop 调用，保持文件唯一写者不变式。
func (w *WAL) doRewrite(records []WALRecord) error {
	tmpPath := w.path + ".tmp"
	tmp, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, filePerm)
	if err != nil {
		return err
	}
	writer := bufio.NewWriterSize(tmp, walBufferSize)
	for _, r := range records {
		if err := bufferRecord(writer, r.Op, r.Key, r.Value); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := writer.Flush(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, w.path); err != nil {
		return err
	}
	// 重新打开为新文件（旧 fd 指向已被覆盖的旧 inode）。flushLoop 是唯一写者，无并发。
	_ = w.file.Close()
	f, err := os.OpenFile(w.path, os.O_APPEND|os.O_RDWR|os.O_CREATE, filePerm)
	if err != nil {
		return err
	}
	w.file = f
	return fsyncDir(filepath.Dir(w.path))
}

func checkRecord(op uint8, key, value []byte) error {
	if op != WALOpPut && op != WALOpDelete {
		return fmt.Errorf("wal: unknown operation %d", op)
	}
	if uint64(len(key)) > 1<<32-1 || uint64(len(value)) > 1<<32-1 {
		return fmt.Errorf("wal: record length exceeds format")
	}
	return nil
}

// Keep each record contiguous. Large records bypass the shared buffer
// after flushing earlier records, so they never grow its retained capacity.
func bufferRecord(w *bufio.Writer, op uint8, key, value []byte) error {
	size := 9 + len(key) + len(value)
	if size > w.Available() {
		if err := w.Flush(); err != nil {
			return err
		}
	}
	buf := w.AvailableBuffer()
	if size > cap(buf) {
		buf = make([]byte, 0, size)
	}
	_, err := w.Write(appendRecord(buf, op, key, value))
	return err
}

func appendRecord(buf []byte, op uint8, key, value []byte) []byte {
	buf = append(buf, op)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(key)))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(value)))
	buf = append(buf, key...)
	return append(buf, value...)
}

// fsyncDir fsync 目录项，使其中文件的 rename 本身持久（崩溃后 rename 不丢失）。
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Replay 从头读取全部记录，对每条调用 fn。读到残缺记录（撕裂尾写）即停止重放，
// 返回 nil；底层 IO 错误或 fn 返回错误则向上抛出。
func (w *WAL) Replay(fn func(op uint8, key, value []byte) error) error {
	f, err := os.Open(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	_, _, err = scanWAL(f, fn)
	return err
}

// Use the observed file length to identify incomplete records before
// allocating. A read error inside that boundary is not a recoverable tear.
func scanWAL(f *os.File, apply func(uint8, []byte, []byte) error) (int64, int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, 0, err
	}
	size := info.Size()
	if size == 0 {
		return 0, 0, nil
	}
	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, size), 64<<10)
	var offset int64
	var hdr [9]byte
	for offset < size {
		n := min(int64(len(hdr)), size-offset)
		if _, err := io.ReadFull(r, hdr[:n]); err != nil {
			return offset, size, err
		}
		op := hdr[0]
		if op != WALOpPut && op != WALOpDelete {
			return offset, size, fmt.Errorf("wal: unknown operation %d at offset %d", op, offset)
		}
		if n < int64(len(hdr)) {
			break
		}
		k := int64(binary.BigEndian.Uint32(hdr[1:5]))
		v := int64(binary.BigEndian.Uint32(hdr[5:9]))
		if k+v > size-offset-n {
			break
		}
		if int64(int(k+v)) != k+v {
			return offset, size, fmt.Errorf("wal: record too large at offset %d", offset)
		}
		if apply == nil {
			if _, err := r.Discard(int(k + v)); err != nil {
				return offset, size, err
			}
		} else {
			data := make([]byte, k+v)
			if _, err := io.ReadFull(r, data); err != nil {
				return offset, size, err
			}
			value := data[k:]
			if op == WALOpDelete && v == 0 {
				value = nil
			}
			if err := apply(op, data[:k:k], value); err != nil {
				return offset, size, err
			}
		}
		offset += n + k + v
	}
	return offset, size, nil
}
