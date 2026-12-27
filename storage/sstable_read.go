// 本文件是 SSTable 的读路径：常驻句柄、块索引与布隆缓存、点查与全量读。
package storage

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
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
	if e, ok := ss.fdCache[path]; ok { // 双检：并发者可能已填入
		if e.removed {
			f.Close() // 打开期间文件被删：与 os.Open 的 ENOENT 行为一致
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
	e, ok := ss.fdCache[path]
	if !ok {
		ss.fdMu.Unlock()
		return
	}
	e.removed = true
	if atomic.LoadInt32(&e.refs) == 0 {
		delete(ss.fdCache, path)
		e.f.Close()
	}
	ss.fdMu.Unlock()
}

func (ss *SSTable) ReadAllFromSSTable(filepath string) ([]*LogEntry, error) {
	file, err := os.Open(filepath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	// 有 footer 时数据区的终点是已知的；没有 footer（老格式，或尾部残缺）则读到 EOF。
	//
	// 无论探测结果如何都必须把偏移移回开头：readDataEndOffset 为读 footer 已经 seek 到了
	// 文件末尾附近。此前这一步写在 dataEnd > 0 的条件里，于是无 footer 的文件从末尾开始
	// 解析，恒返回 0 条记录——老格式的全量读回退路径实际从未生效。
	dataEnd := ss.readDataEndOffset(file)
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}

	// 兼容旧的全量读取行为，返回可解码的前缀。权威点查另走 readPoint。
	entries := make([]*LogEntry, 0)
	for {
		if dataEnd > 0 {
			pos, err := file.Seek(0, io.SeekCurrent)
			if err != nil {
				return nil, err
			}
			if pos >= dataEnd {
				break
			}
		}

		var keyLen uint32
		if err := binary.Read(file, binary.BigEndian, &keyLen); err != nil {
			break
		}
		keyBytes := make([]byte, keyLen)
		if _, err := io.ReadFull(file, keyBytes); err != nil {
			break
		}

		var valueLen uint32
		if err := binary.Read(file, binary.BigEndian, &valueLen); err != nil {
			break
		}
		var valueBytes []byte // 墓碑(哨兵长度)还原为 nil，无 value 字节
		if valueLen != tombstoneValLen {
			valueBytes = make([]byte, valueLen)
			if _, err := io.ReadFull(file, valueBytes); err != nil {
				break
			}
		}

		entries = append(entries, &LogEntry{Key: keyBytes, Value: valueBytes})
	}

	return entries, nil
}

// readDataEndOffset 读 Footer 返回数据结束偏移，老格式返回 -1
func (ss *SSTable) readDataEndOffset(f *os.File) int64 {
	return sstableDataEnd(f)
}

// ReadFromSSTable 保留单文件兼容接口，false 也可能表示读取失败。
// 跨文件选择最新值时必须通过 readPoint 区分缺失与故障。
func (ss *SSTable) ReadFromSSTable(filepath string, key []byte) ([]byte, bool) {
	v, found, _ := ss.readPoint(filepath, key, 0)
	return v, found
}

func (ss *SSTable) readPoint(filepath string, key []byte, expectedSize int64) ([]byte, bool, error) {
	if bloom := ss.getBloom(filepath); bloom != nil && !bloom.MayContain(key) {
		return nil, false, nil
	}
	if idx := ss.getBlockIndex(filepath); idx != nil {
		return ss.searchBlock(filepath, key, idx)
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

// writeBloomSection 在块索引之后写入分区布隆过滤器及 trailer，返回构建的
// 过滤器供调用方在 file.Sync() 之后再写入缓存——避免崩溃时出现「缓存说有
// 但文件未落盘」的不一致。
// 文件布局: ...[BlockIndex][BloomBlob][BloomLen(8B)][BloomMagic(4B)][Footer]
func (ss *SSTable) cacheBloom(fullPath string, pb *PartitionedBloom) {
	ss.bloomMu.Lock()
	ss.bloomCache[fullPath] = pb
	ss.bloomMu.Unlock()
}

// getBloom 从缓存取布隆过滤器；miss 时从文件加载（老格式返回并缓存 nil）。
func (ss *SSTable) getBloom(filepath string) *PartitionedBloom {
	ss.bloomMu.RLock()
	pb, ok := ss.bloomCache[filepath]
	ss.bloomMu.RUnlock()
	if ok {
		return pb
	}
	pb = ss.loadBloomFromFile(filepath)
	ss.bloomMu.Lock()
	ss.bloomCache[filepath] = pb // 可能为 nil(老格式)，缓存避免重复读盘
	ss.bloomMu.Unlock()
	return pb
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

	if _, err := f.Seek(-indexFooterSize, io.SeekEnd); err != nil {
		return nil
	}
	var blockCount uint32
	var indexOffset int64
	var magic uint32
	binary.Read(f, binary.BigEndian, &blockCount)
	binary.Read(f, binary.BigEndian, &indexOffset)
	binary.Read(f, binary.BigEndian, &magic)

	if magic != indexFooterMagic || blockCount == 0 || indexOffset <= 0 {
		return nil
	}

	if _, err := f.Seek(indexOffset, io.SeekStart); err != nil {
		return nil
	}
	entries := make([]BlockIndexEntry, blockCount)
	for i := uint32(0); i < blockCount; i++ {
		var keyLen uint32
		if err := binary.Read(f, binary.BigEndian, &keyLen); err != nil {
			return nil
		}
		key := make([]byte, keyLen)
		if _, err := io.ReadFull(f, key); err != nil {
			return nil
		}
		var offset int64
		if err := binary.Read(f, binary.BigEndian, &offset); err != nil {
			return nil
		}
		entries[i] = BlockIndexEntry{LastKey: key, BlockOffset: offset}
	}
	// indexOffset 既是块索引起点，也是数据区终点——即最后一块的结束偏移。
	return &blockIndex{entries: entries, dataEnd: indexOffset}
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

	// 命中缓存的块由多个读者共享，故下方扫描只读、且命中时对 value 另行拷贝。
	buf, cached := ss.blocks.get(filepath, start)
	if !cached {
		f, err := ss.openRef(filepath)
		if err != nil {
			return nil, false, err
		}
		defer ss.closeRef(filepath)
		buf = make([]byte, end-start)
		// ReadAt 不使用文件内偏移，故共享句柄可被并发读者安全复用。
		if _, err := f.ReadAt(buf, start); err != nil {
			return nil, false, err
		}
		ss.blocks.put(filepath, start, buf)
	}

	return searchData(buf, key)
}

func searchData(buf, key []byte) ([]byte, bool, error) {
	for len(buf) > 0 {
		if len(buf) < 4 {
			return nil, false, io.ErrUnexpectedEOF
		}
		n := binary.BigEndian.Uint32(buf)
		buf = buf[4:]
		if uint64(n)+4 > uint64(len(buf)) {
			return nil, false, io.ErrUnexpectedEOF
		}
		k := buf[:n]
		size := binary.BigEndian.Uint32(buf[n:])
		buf = buf[int(n)+4:]
		var v []byte
		if size != tombstoneValLen {
			if uint64(size) > uint64(len(buf)) {
				return nil, false, io.ErrUnexpectedEOF
			}
			v, buf = buf[:size], buf[size:]
		}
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
