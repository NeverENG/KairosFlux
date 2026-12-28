// 本文件是 SSTable 的读路径：常驻句柄、块索引与布隆缓存、点查与全量读。
package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
)

func (bi *blockIndex) blockExtent(i int) (int64, int64) {
	start := bi.entries[i].BlockOffset
	if i+1 < len(bi.entries) {
		return start, bi.entries[i+1].BlockOffset
	}
	return start, bi.dataEnd
}

// openRef 取该路径的常驻句柄并增加一个引用（点读、扫描与归并共用）。返回错误表示
// 打开失败（含文件已删除的情形）。调用方必须保证每个成功返回都对应一次 closeRef，
// 错误路径同样——句柄生命周期下沉到 fdCache 的引用计数，正是 #52 的修复点。
func (ss *SSTable) openRef(path string) (*os.File, error) {
	ss.fdMu.RLock()
	if ss.fdClosed {
		ss.fdMu.RUnlock()
		return nil, os.ErrClosed
	}
	e, ok := ss.fdCache[path]
	if ok && !e.removed {
		atomic.AddInt32(&e.refs, 1) // 快路径只持 RLock：refs 必须是原子（见 fdEntry 注释）
		ss.fdMu.RUnlock()
		return e.f, nil
	}
	ss.fdMu.RUnlock()

	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	ss.fdMu.Lock()
	defer ss.fdMu.Unlock()
	if ss.fdClosed {
		f.Close()
		return nil, os.ErrClosed
	}
	if e, ok := ss.fdCache[path]; ok {
		// Another opener won while we were outside the lock.
		f.Close()
		if e.removed { // 打开期间文件被删：与 os.Open 的 ENOENT 行为一致
			return nil, &os.PathError{Op: "open", Path: path, Err: os.ErrNotExist}
		}
		atomic.AddInt32(&e.refs, 1)
		return e.f, nil
	}
	ss.fdCache[path] = &fdEntry{f: f, refs: 1}
	return f, nil
}

// closeRef 释放一次引用。引用归零且文件已标记删除时关闭句柄并剔除缓存；否则句柄
// 继续常驻（供点读与后续迭代复用）。
func (ss *SSTable) closeRef(path string) {
	ss.fdMu.Lock()
	defer ss.fdMu.Unlock()
	e, ok := ss.fdCache[path]
	if !ok {
		return // 早已在 refs 归零时被关闭剔除
	}
	n := atomic.AddInt32(&e.refs, -1)
	if n <= 0 && e.removed {
		delete(ss.fdCache, path)
		e.f.Close()
	}
}

// closeFile 关闭并剔除该路径的常驻句柄（文件被删除时调用）。若仍有迭代器引用
// （并发扫描/归并正在读该文件），仅标记 removed，待最后一个引用释放后才真正关闭
// ——保持「unlink 后已打开的 fd 仍可读」的 POSIX 语义，与修复前各迭代器持独立
// 句柄时的行为等价。
func (ss *SSTable) closeFile(path string) {
	ss.fdMu.Lock()
	defer ss.fdMu.Unlock()
	_ = ss.retireFileLocked(path)
}

// The last pin owns the eventual close in both retirement paths.
func (ss *SSTable) retireFileLocked(path string) error {
	e := ss.fdCache[path]
	if e == nil {
		return nil
	}
	e.removed = true
	if atomic.LoadInt32(&e.refs) != 0 {
		return nil
	}
	delete(ss.fdCache, path)
	return e.f.Close()
}

// closeFiles seals the cache before releasing idle handles. It never
// waits for a reader (including one calling Close from a scan callback).
func (ss *SSTable) closeFiles() error {
	ss.fdMu.Lock()
	defer ss.fdMu.Unlock()
	ss.fdClosed = true
	var result error
	for path := range ss.fdCache {
		if err := ss.retireFileLocked(path); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

func (ss *SSTable) ReadAllFromSSTable(filepath string) ([]*LogEntry, error) {
	file, err := os.Open(filepath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	end, err := sstableDataEnd(file, &SSTableMeta{})
	if err != nil {
		return nil, err
	}
	// 兼容旧的全量读取行为，返回可解码的前缀。权威点查另走 readPoint。
	it := sstableIterator{r: bufio.NewReader(file), dataEnd: end}
	entries := make([]*LogEntry, 0)
	for it.Next() {
		entries = append(entries, &LogEntry{Key: it.Key(), Value: it.Value()})
	}
	return entries, nil
}

// ReadFromSSTable 保留单文件兼容接口，false 也可能表示读取失败。
// 跨文件选择最新值时必须通过 readPoint 区分缺失与故障。
func (ss *SSTable) ReadFromSSTable(filepath string, key []byte) ([]byte, bool) {
	v, found, _ := ss.readPoint(filepath, key, 0)
	return v, found
}

func (ss *SSTable) readPoint(filepath string, key []byte, expectedSize int64) ([]byte, bool, error) {
	// 对重开的表，首个真实命中只需要块索引。直到第一次范围内
	// 未命中才解码分区过滤器，避免单个画像读取展开整张表的所有命名空间。
	load := ss.cachedBloom(filepath)
	if load != nil {
		if bloom := load(); bloom != nil && !bloom.MayContain(key) {
			return nil, false, nil
		}
	}
	if idx := ss.getBlockIndex(filepath); idx != nil {
		v, found, err := ss.searchBlock(filepath, key, idx)
		if err == nil && !found && load == nil {
			ss.getBloom(filepath)
		}
		return v, found, err
	}
	// 无索引的老表也必须区分完整记录和损坏的尾部。
	data, err := os.ReadFile(filepath)
	if err != nil {
		return nil, false, err
	}
	// 恰好截在记录边界时，单靠解码无法发现文件变短。
	if int64(len(data)) < expectedSize {
		return nil, false, io.ErrUnexpectedEOF
	}
	return searchData(data, key)
}

// 新发布的表可以直接使用写入时已构建的过滤器。
func (ss *SSTable) cacheBloom(path string, pb *PartitionedBloom) {
	ss.bloomMu.Lock()
	ss.bloomCache[path] = func() *PartitionedBloom { return pb }
	ss.bloomMu.Unlock()
}

func (ss *SSTable) cachedBloom(path string) func() *PartitionedBloom {
	ss.bloomMu.RLock()
	load := ss.bloomCache[path]
	ss.bloomMu.RUnlock()
	return load
}

// 为同一路径合并并发首读。文件 I/O 在锁外，删除缓存后加载完成也不会重新插入。
func (ss *SSTable) getBloom(path string) *PartitionedBloom {
	ss.bloomMu.Lock()
	load := ss.bloomCache[path]
	if load == nil {
		load = sync.OnceValue(func() *PartitionedBloom { return ss.loadBloomFromFile(path) })
		ss.bloomCache[path] = load
	}
	ss.bloomMu.Unlock()
	return load()
}

// loadBloomFromFile 读取紧邻索引 Footer 之前的布隆 trailer 与 blob。
// 全程用 SeekEnd 负偏移定位，不依赖 Stat().Size()，从而消除
// 「Stat 取大小 → Seek 读内容」之间文件被改写/截断的竞争窗口。
// 老格式(无 trailer，magic 不匹配)或 bloomLen 越界返回 nil。
func (ss *SSTable) loadBloomFromFile(filepath string) *PartitionedBloom {
	f, err := os.Open(filepath)
	if err != nil {
		return nil
	}
	defer f.Close()

	// 布隆 trailer 紧邻 16B 索引 Footer 之前
	if _, err := f.Seek(-(indexFooterSize + bloomTrailerSize), io.SeekEnd); err != nil {
		return nil // 文件比 footer+trailer 还短(含老格式小文件)
	}
	var bloomLen uint64
	var magic uint32
	if err := binary.Read(f, binary.BigEndian, &bloomLen); err != nil {
		return nil
	}
	if err := binary.Read(f, binary.BigEndian, &magic); err != nil {
		return nil
	}
	if magic != bloomTrailerMagic || bloomLen == 0 || bloomLen > maxBloomSectionBytes {
		return nil // 老格式 magic 不匹配，或 bloomLen 损坏/越界
	}

	// blob 紧邻 trailer 之前，同样用 SeekEnd 负偏移定位
	if _, err := f.Seek(-(indexFooterSize + bloomTrailerSize + int64(bloomLen)), io.SeekEnd); err != nil {
		return nil
	}
	blob := make([]byte, bloomLen)
	if _, err := io.ReadFull(f, blob); err != nil {
		return nil
	}
	pb, err := DecodePartitionedBloom(blob, 0, defaultBloomFPRate)
	if err != nil {
		return nil
	}
	return pb
}

// getBlockIndex 从缓存取块索引，miss 时从文件加载
func (ss *SSTable) getBlockIndex(filepath string) *blockIndex {
	ss.idxMu.RLock()
	idx, ok := ss.indexCache[filepath]
	ss.idxMu.RUnlock()
	if ok {
		return idx
	}
	idx = ss.loadBlockIndexFromFile(filepath)
	if idx == nil {
		return nil
	}
	ss.idxMu.Lock()
	ss.indexCache[filepath] = idx
	ss.idxMu.Unlock()
	return idx
}

// loadBlockIndexFromFile 从文件末尾读取块索引及数据区结束偏移
func (ss *SSTable) loadBlockIndexFromFile(filepath string) *blockIndex {
	f, err := os.Open(filepath)
	if err != nil {
		return nil
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil
	}
	return readBlockIndex(f, info.Size())
}

// 只复用顺序恢复块目录时随读的尾部。总预算按编码大小加对象开销
// 估算，用完后仍可在首次点读落空时按需加载。没有异步预热任务。
type indexRecovery struct {
	reader *bufio.Reader
	budget int
}

func (rec *indexRecovery) inlineBloom(tail []byte) *PartitionedBloom {
	const overhead = 512
	cost := len(tail) + overhead
	n := len(tail) - int(bloomTrailerSize)
	if cost > rec.budget || n < 5 || tail[0] == DefaultNamespaceSep || binary.BigEndian.Uint32(tail[1:5]) != 1 {
		return nil
	}
	if binary.BigEndian.Uint64(tail[n:]) != uint64(n) || binary.BigEndian.Uint32(tail[n+8:]) != bloomTrailerMagic {
		return nil
	}
	pb, err := DecodePartitionedBloom(tail[:n], 0, defaultBloomFPRate)
	if err != nil {
		return nil
	}
	rec.budget -= cost
	return pb
}

func readBlockIndex(f *os.File, size int64) *blockIndex {
	idx, _ := readIndexTail(f, size, nil)
	return idx
}

// readIndexTail 顺序批读块索引。文件尾部不可用时保留无索引回退，
// 不能靠猜测的上界裁剪。过滤器不可用不影响块索引。
func readIndexTail(f *os.File, size int64, recovery *indexRecovery) (*blockIndex, *PartitionedBloom) {
	end := size - indexFooterSize
	var footer [indexFooterSize]byte
	if end <= 0 {
		return nil, nil
	}
	if _, err := f.ReadAt(footer[:], end); err != nil {
		return nil, nil
	}
	count := binary.BigEndian.Uint32(footer[:4])
	start := int64(binary.BigEndian.Uint64(footer[4:12]))
	if binary.BigEndian.Uint32(footer[12:]) != indexFooterMagic || count == 0 || start <= 0 || start > end-12*int64(count) {
		return nil, nil
	}
	remaining := end - start
	section := io.NewSectionReader(f, start, remaining)
	var r *bufio.Reader
	const readAhead = 128 << 10
	if recovery != nil && recovery.reader == nil && remaining <= readAhead && recovery.budget > 0 {
		recovery.reader = bufio.NewReaderSize(nil, readAhead)
	}
	if recovery != nil && recovery.reader != nil && remaining <= int64(recovery.reader.Size()) && recovery.budget > 0 {
		r = recovery.reader
		r.Reset(section)
	} else {
		r = bufio.NewReaderSize(section, int(min(remaining, 32<<10)))
	}
	entries := make([]BlockIndexEntry, 0, min(count, 1024))
	var buf [8]byte
	for i := uint32(0); i < count; i++ {
		if _, err := io.ReadFull(r, buf[:4]); err != nil {
			return nil, nil
		}
		n := binary.BigEndian.Uint32(buf[:4])
		remaining -= 12 + int64(n)
		if remaining < 12*int64(count-i-1) {
			return nil, nil
		}
		key := make([]byte, n)
		if _, err := io.ReadFull(r, key); err != nil {
			return nil, nil
		}
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return nil, nil
		}
		off := int64(binary.BigEndian.Uint64(buf[:]))
		if off < 0 || off >= start || i == 0 && off != 0 {
			return nil, nil
		}
		if i > 0 && (off <= entries[i-1].BlockOffset || bytes.Compare(entries[i-1].LastKey, key) >= 0) {
			return nil, nil
		}
		entries = append(entries, BlockIndexEntry{LastKey: key, BlockOffset: off})
	}
	idx := &blockIndex{entries: entries, dataEnd: start}
	if count <= stripeBlocks && remaining >= int64(len(inlineMarker))+stripeBytesFor(int(count))+bloomTrailerSize {
		if magic, err := r.Peek(len(inlineMarker)); err == nil && string(magic) == inlineMarker {
			idx.termOffset = end - remaining + int64(len(inlineMarker))
			return idx, nil
		}
	}
	if recovery != nil && r == recovery.reader && int64(r.Buffered()) == remaining {
		tail, _ := r.Peek(r.Buffered())
		return idx, recovery.inlineBloom(tail)
	}
	return idx, nil
}

// searchBlock 二分块索引定位目标块，单次 ReadAt 读入整块后在内存中扫描。
// 每次点查恒定一次 read syscall，与块内条目数无关。
func (ss *SSTable) searchBlock(filepath string, key []byte, bi *blockIndex) ([]byte, bool, error) {
	idx := bi.entries
	lo, hi := 0, len(idx)-1
	for lo < hi {
		mid := (lo + hi) / 2
		if bytes.Compare(key, idx[mid].LastKey) <= 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo >= len(idx) {
		return nil, false, io.ErrUnexpectedEOF
	}

	start, end := bi.blockExtent(lo)
	if start < 0 || end <= start || end > bi.dataEnd {
		return nil, false, io.ErrUnexpectedEOF
	}

	if ss.blocks != nil && end-start >= 32<<10 && end-start <= 1<<32-1 {
		return ss.searchLargeBlock(filepath, key, start, end)
	}
	// 命中缓存的块由多个读者共享，故下方扫描只读、且命中时对 value 另行拷贝。
	buf, cached := ss.blocks.get(filepath, start)
	if !cached {
		var err error
		buf, err = ss.readExtent(filepath, start, end)
		if err != nil {
			return nil, false, err
		}
		ss.blocks.put(filepath, start, buf)
	}

	return searchData(buf, key)
}

func searchData(buf, key []byte) ([]byte, bool, error) {
	for len(buf) > 0 {
		k, v, rest, err := splitRecord(buf)
		if err != nil {
			return nil, false, err
		}
		buf = rest
		cmp := bytes.Compare(k, key)
		if cmp == 0 {
			// 脱离块缓存，保留空值与墓碑的区别。
			return bytes.Clone(v), true, nil
		}
		if cmp > 0 {
			break
		}
	}
	return nil, false, nil
}

func splitRecord(buf []byte) ([]byte, []byte, []byte, error) {
	if len(buf) < 4 {
		return nil, nil, nil, io.ErrUnexpectedEOF
	}
	n := binary.BigEndian.Uint32(buf)
	buf = buf[4:]
	if uint64(n)+4 > uint64(len(buf)) {
		return nil, nil, nil, io.ErrUnexpectedEOF
	}
	k := buf[:n]
	size := binary.BigEndian.Uint32(buf[n:])
	buf = buf[int(n)+4:]
	var v []byte
	if size != tombstoneValLen {
		if uint64(size) > uint64(len(buf)) {
			return nil, nil, nil, io.ErrUnexpectedEOF
		}
		v, buf = buf[:size], buf[size:]
	}
	return k, v, buf, nil
}
