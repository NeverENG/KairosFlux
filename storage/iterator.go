package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"sort"
)

// sstableIterator 顺序流式读取单个 SSTable 文件数据区的 (key,value)，key 升序。
//
// 不变量：每次 Next 都为 key/value 分配**新**切片（不复用缓冲区），因此调用方
// 可以安全持有上一次 Next 返回的 key/value——K 路归并的最小堆依赖此性质。
// 若未来为了性能改成复用单个缓冲区，会静默破坏堆中已入队的元素。
//
// 句柄生命周期（#52）：迭代器不拥有文件句柄。它经 openRef 复用 fdCache 的常驻
// 共享句柄并在 Close 时 closeRef 释放；文件本身的关闭由 fdCache 的删除路径负责。
// 共享句柄安全的前提是迭代只经 ReadAt 读（见 readAtReader）：ReadAt 不依赖也不
// 修改文件内偏移，故任意多个并发扫描可同读一个句柄，进程句柄峰值由表数界定，
// 不再随并发扫描数倍增。
type sstableIterator struct {
	hdr [4]byte // 仅迭代器内部读取长度，避免每行向 io.ReadFull 传递新分配的切片。
	// f 是 fdCache 的常驻共享句柄；ss/path 供 Close 释放引用。
	f    *os.File
	ss   *SSTable
	path string
	// rr 把 ReadAt 包装成 io.Reader 供 r 顺序流式读取，位置自持（见其 Read）。
	rr *readAtReader
	// r 是带缓冲的读取器。此前逐字段直接从 *os.File 读（键长、键、值长、值），每条记录
	// 约四次 read syscall；一层缓冲即把它摊薄到每若干条一次内核往返。
	r *bufio.Reader
	// pos 是已从文件消费的字节偏移。加了缓冲后不能再用 Seek(0, SeekCurrent) 判断位置——
	// 那返回的是底层文件偏移，已被预读推到缓冲区末尾，会让迭代提前判定越过 dataEnd。
	pos int64
	// exhausted 表示已确定该文件不含目标范围内的条目，Next 直接返回 false。
	exhausted bool
	dataEnd   int64 // 不含索引的数据区末端，老表使用文件大小
	meta      *SSTableMeta
	index     *blockIndex
	key       []byte
	value     []byte
	err       error
}

// iterReadBufSize 是迭代器的读缓冲大小。取值需覆盖若干条记录，使内核往返次数与记录数解耦。
const iterReadBufSize = 64 << 10

// readAtReader 把 ReadAt 包装成 io.Reader 供 bufio 使用：每次 Read 从自持的 pos
// 偏移读起并推进 pos。它不依赖也不修改 *os.File 的共享偏移，因此基于常驻共享句柄
// 的并发迭代器彼此无干扰（点读 searchBlock 的 ReadAt 早已依赖同一性质）。
type readAtReader struct {
	f   *os.File
	pos int64
}

func (r *readAtReader) Read(p []byte) (int, error) {
	n, err := r.f.ReadAt(p, r.pos)
	r.pos += int64(n)
	if n > 0 && err == io.EOF {
		return n, nil // 尾块读尽：下次 Read 才上报 EOF
	}
	return n, err
}

// newSSTableIteratorFrom 取得共享句柄引用并借块索引直接跳到可能含 start 的那一块，
// 避免从文件头顺序跳过。
//
// 按游标分页扫描时，二分块索引可避免每次都从文件头顺序跳到游标处。
//
// 无块索引（老格式或尾部残缺）时退回从头读，由调用方的范围裁剪保证正确性。
func newSSTableIteratorFrom(ss *SSTable, meta *SSTableMeta, start []byte) (*sstableIterator, error) {
	it, err := newSSTableIterator(ss, meta)
	if err != nil {
		return nil, err
	}
	if bytes.Compare(start, meta.MinKey) > 0 {
		it.skipBlocks(start)
		if it.err != nil {
			it.Close()
			return nil, it.err
		}
	}
	return it, nil
}

// skipBlocks 只跳过末键小于目标的完整块。块内的余行由归并器过滤。
// 已预读的缓冲区在跨块跳转后失效。引用原迭代器的文件，不能按路径重开。
func (it *sstableIterator) skipBlocks(start []byte) {
	if it.index == nil {
		it.index = it.ss.getBlockIndex(it.path)
	}
	bi := it.index
	if bi == nil || len(bi.entries) == 0 {
		return
	}
	i := sort.Search(len(bi.entries), func(i int) bool { return bytes.Compare(bi.entries[i].LastKey, start) >= 0 })
	if i == len(bi.entries) {
		it.exhausted = true
		return
	}
	off := bi.entries[i].BlockOffset
	if off < 0 || off >= it.dataEnd || bi.dataEnd != it.dataEnd {
		it.err = io.ErrUnexpectedEOF
		return
	}
	if off <= it.pos {
		return
	}
	it.pos, it.rr.pos = off, off
	if it.r != nil {
		it.r.Reset(it.rr)
	}
}

// newSSTableIterator 取得共享句柄引用并定位到数据区起点。
func newSSTableIterator(ss *SSTable, meta *SSTableMeta) (*sstableIterator, error) {
	path := meta.Filepath
	f, err := ss.openRef(path)
	if err != nil {
		return nil, err
	}
	dataEnd, err := sstableDataEnd(f, meta)
	if err != nil {
		ss.closeRef(path)
		return nil, err
	}
	return &sstableIterator{
		f:       f,
		ss:      ss,
		path:    path,
		rr:      &readAtReader{f: f},
		dataEnd: dataEnd,
		meta:    meta,
	}, nil
}

// sstableDataEnd 在分配行缓冲前确定边界。已发布的表即使恰好截在
// 记录之间，文件长度也必须与该视图一致。无尾部的老表使用实际文件大小。
func sstableDataEnd(f *os.File, meta *SSTableMeta) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	if meta.Size > 0 && size != meta.Size {
		return 0, io.ErrUnexpectedEOF
	}
	if size >= indexFooterSize {
		var footer [indexFooterSize]byte
		if _, err := f.ReadAt(footer[:], size-indexFooterSize); err != nil {
			return 0, err
		}
		if binary.BigEndian.Uint32(footer[12:]) == indexFooterMagic {
			blocks := binary.BigEndian.Uint32(footer[:4])
			end := int64(binary.BigEndian.Uint64(footer[4:12]))
			if blocks == 0 || end <= 0 || end > size-indexFooterSize-int64(blocks)*12 {
				return 0, io.ErrUnexpectedEOF
			}
			return end, nil
		}
	}
	if meta.MaxKeyKnown {
		return 0, io.ErrUnexpectedEOF
	}
	return size, nil
}

// Next 前进到下一条；返回 false 表示已耗尽或出错（用 Err 区分）。
func (it *sstableIterator) Next() bool {
	if it.err != nil || it.exhausted {
		return false
	}
	if it.pos == it.dataEnd {
		if it.meta != nil && it.meta.MaxKeyKnown && !bytes.Equal(it.key, it.meta.MaxKey) {
			it.err = io.ErrUnexpectedEOF
		}
		return false
	}
	remaining := it.dataEnd - it.pos
	if remaining < 8 {
		it.err = io.ErrUnexpectedEOF
		return false
	}

	// 只在第一次实际读行时创建缓冲，区间迭代器可从上一张表移交缓冲。
	if it.r == nil {
		it.r = bufio.NewReaderSize(it.rr, int(min(it.dataEnd, iterReadBufSize)))
	}

	if _, err := io.ReadFull(it.r, it.hdr[:]); err != nil {
		it.err = err
		return false
	}
	keyLen := binary.BigEndian.Uint32(it.hdr[:])
	if int64(keyLen) > remaining-8 {
		it.err = io.ErrUnexpectedEOF
		return false
	}
	key := make([]byte, keyLen)
	if _, err := io.ReadFull(it.r, key); err != nil {
		it.err = err
		return false
	}
	if _, err := io.ReadFull(it.r, it.hdr[:]); err != nil {
		it.err = err
		return false
	}
	valLen := binary.BigEndian.Uint32(it.hdr[:])

	if valLen == tombstoneValLen { // 墓碑：无 value 字节，value 还原为 nil
		it.pos += int64(8) + int64(keyLen)
		it.key = key
		it.value = nil
		return true
	}
	if int64(valLen) > remaining-8-int64(keyLen) {
		it.err = io.ErrUnexpectedEOF
		return false
	}
	val := make([]byte, valLen)
	if _, err := io.ReadFull(it.r, val); err != nil {
		it.err = err
		return false
	}
	it.pos += int64(8) + int64(keyLen) + int64(valLen)
	it.key = key
	it.value = val
	return true
}

func (it *sstableIterator) Key() []byte   { return it.key }
func (it *sstableIterator) Value() []byte { return it.value }
func (it *sstableIterator) Err() error    { return it.err }

// Close 释放共享句柄引用（不关闭文件——文件归 fdCache 拥有）。所有结束路径
// （正常耗尽、调用方提前停止、归并出错）都必须走到这里，否则句柄引用不归还、
// 已删除文件的句柄会被无限期延迟关闭。
func (it *sstableIterator) Close() error {
	if it.f != nil {
		it.ss.closeRef(it.path)
		it.f = nil // 幂等：重复 Close 不再释放
	}
	return nil
}

// sliceIterator 在一份已排序的条目切片上迭代，供内存表参与归并。
//
// 为何先拷贝成切片而不直接遍历跳表：跳表由写入方并发改写，无锁遍历会跟到只连了一半的
// 节点（这正是 Get 曾经的缺陷）。而归并过程要读磁盘，若全程持锁则写入会停等 I/O。
// 折中是在锁内把范围内的条目拷出来，锁外做归并——拷贝量由内存表大小天然有界。
type sliceIterator struct {
	entries []LogEntry
	pos     int
}

func newSliceIterator(entries []LogEntry) *sliceIterator {
	return &sliceIterator{entries: entries, pos: -1}
}

func (it *sliceIterator) skipBefore(target []byte) {
	rest := it.entries[it.pos+1:]
	it.pos += sort.Search(len(rest), func(i int) bool { return bytes.Compare(rest[i].Key, target) >= 0 })
}

func (it *sliceIterator) Next() bool {
	it.pos++
	return it.pos < len(it.entries)
}

func (it *sliceIterator) Key() []byte {
	if it.pos < 0 || it.pos >= len(it.entries) {
		return nil
	}
	return it.entries[it.pos].Key
}

func (it *sliceIterator) Value() []byte {
	if it.pos < 0 || it.pos >= len(it.entries) {
		return nil
	}
	return it.entries[it.pos].Value
}

func (it *sliceIterator) Err() error   { return nil }
func (it *sliceIterator) Close() error { return nil }

// rangeIterator 串联按发布时间连续且键区间严格递增的表。
// 每个键至多落在其中一张表里，整段可共用一个归并优先级和读缓冲。
// 相交、同端点或未知上界的表保持独立，仍由归并器判断新旧。
type rangeIterator struct {
	tables     []*sstableIterator
	pos        int
	start, end []byte
	done       bool
}

func (it *rangeIterator) appendTable(table *sstableIterator) bool {
	if it == nil {
		return false
	}
	last := it.tables[len(it.tables)-1].meta
	if !last.MaxKeyKnown || !table.meta.MaxKeyKnown || bytes.Compare(last.MaxKey, table.meta.MinKey) >= 0 {
		return false
	}
	it.tables = append(it.tables, table)
	return true
}

func (it *rangeIterator) moveTo(i int) {
	prev, next := it.tables[it.pos], it.tables[i]
	it.pos = i
	if prev.r != nil && int64(prev.r.Size()) >= min(next.dataEnd, iterReadBufSize) {
		next.r = prev.r
		next.r.Reset(next.rr)
	}
	prev.r = nil
}

func (it *rangeIterator) skipBefore(target []byte) {
	if len(it.end) > 0 && bytes.Compare(target, it.end) > 0 {
		it.done = true
		return
	}
	if len(it.tables) > 1 {
		rest := it.tables[it.pos:]
		n := sort.Search(len(rest), func(j int) bool { return bytes.Compare(rest[j].meta.MaxKey, target) >= 0 })
		if n == len(rest) {
			it.done = true
			return
		}
		if n > 0 {
			it.moveTo(it.pos + n)
		}
	}
	table := it.tables[it.pos]
	if bytes.Compare(target, table.meta.MinKey) > 0 {
		table.skipBlocks(target)
	}
}

func (it *rangeIterator) Next() bool {
	for !it.done {
		table := it.tables[it.pos]
		if !table.Next() {
			if table.Err() != nil || it.pos+1 == len(it.tables) {
				it.done = true
				return false
			}
			it.moveTo(it.pos + 1)
			continue
		}
		k := table.Key()
		if len(it.start) > 0 && bytes.Compare(k, it.start) < 0 {
			continue
		}
		if len(it.end) > 0 && bytes.Compare(k, it.end) > 0 {
			it.done = true
			return false
		}
		return true
	}
	return false
}

func (it *rangeIterator) Key() []byte   { return it.tables[it.pos].Key() }
func (it *rangeIterator) Value() []byte { return it.tables[it.pos].Value() }
func (it *rangeIterator) Err() error    { return it.tables[it.pos].Err() }
func (it *rangeIterator) Close() error {
	for _, table := range it.tables {
		table.Close()
	}
	return nil
}
