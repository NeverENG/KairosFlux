// 本文件是 SSTable 的写路径：flush 落盘、写尾（块索引 + 布隆 + Footer）与 compaction 合并。
package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// 重启仅加载 .sst。刷盘和归并都在同目录写临时文件，完整落盘后
// 才发布，避免失败时残留的部分行被下一次启动当成新版本。
type pendingTable struct {
	*os.File
	path      string
	published bool
}

func createPending(path string) (*pendingTable, error) {
	f, err := os.OpenFile(path+".pending", os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o666)
	if err != nil {
		return nil, err
	}
	return &pendingTable{File: f, path: path}, nil
}

func (f *pendingTable) abort() {
	if !f.published {
		f.Close()
		os.Remove(f.Name())
	}
}

func (ss *SSTable) publishTable(file *pendingTable, terms *termWriter, indexStart int64, blocks []blockMeta, pb *PartitionedBloom) (int64, error) {
	if err := syncTable(file, terms); err != nil {
		return 0, err
	}
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	if err := file.Close(); err != nil {
		return 0, err
	}
	path := file.path
	if err := os.Rename(file.Name(), path); err != nil {
		return 0, err
	}
	file.published = true
	terms.publish()
	cache := make([]BlockIndexEntry, len(blocks))
	for i, b := range blocks {
		cache[i] = BlockIndexEntry{LastKey: b.lastKey, BlockOffset: b.blockOffset}
	}
	ss.idxMu.Lock()
	idx := &blockIndex{entries: cache, dataEnd: indexStart}
	if terms != nil {
		idx.termOffset = terms.inlineOffset
	}
	ss.indexCache[path] = idx
	ss.idxMu.Unlock()
	ss.cacheBloom(path, pb)
	return info.Size(), nil
}

func (ss *SSTable) WriteToSSTable(entries []LogEntry) error {
	return ss.writeTable(entries, nil, false)
}

func (ss *SSTable) writeTable(entries []LogEntry, dirty *SkipList, pressure bool) error {
	if len(entries) == 0 {
		return ErrNoEntries
	}

	// L0：memtable flush 落到 level 0；level 编进文件名以便重启恢复。
	ss.l0Mu.Lock()
	defer ss.l0Mu.Unlock()
	dir := ss.dir
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return fmt.Errorf("create data directory failed: %v", err)
	}
	if ss.lastL0 == 0 {
		// Standalone SSTable writers may skip metadata recovery.
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		ss.observeTableNames(entries)
	}
	if ss.lastL0 == math.MaxInt64 {
		return fmt.Errorf("storage: SSTable sequence exhausted")
	}
	ss.lastL0 = max(ss.lastL0+1, time.Now().UnixNano())
	filename := fmt.Sprintf("sstable_L0_%d.sst", ss.lastL0)
	fullPath := filepath.Join(dir, filename)

	file, err := createPending(fullPath)
	if err != nil {
		return fmt.Errorf("create SSTable file failed: %v", err)
	}
	defer file.abort()

	terms := ss.l0Terms(fullPath, len(entries), pressure)
	defer terms.abort()
	var prepared map[string]signature
	if dirty != nil {
		prepared = dirty.terms
	}
	enc := newTableEncoder(file, len(entries))
	for _, entry := range entries {
		terms.observe(entry.Key, entry.Value, prepared)
		if err := enc.row(entry.Key, entry.Value); err != nil {
			return fmt.Errorf("write SSTable row: %w", err)
		}
	}
	pb, err := enc.finish(terms)
	if err != nil {
		return fmt.Errorf("write SSTable tail failed: %w", err)
	}

	size, err := ss.publishTable(file, terms, enc.offset, enc.blocks, pb)
	if err != nil {
		return fmt.Errorf("publish SSTable: %w", err)
	}
	meta := &SSTableMeta{
		Level:       0,
		Filepath:    fullPath,
		MinKey:      entries[0].Key,
		MaxKey:      entries[len(entries)-1].Key,
		Size:        size,
		MaxKeyKnown: true,
	}
	ss.appendMeta(meta, dirty != nil)
	flushBytesWritten.Add(size)
	flushTablesWritten.Add(1)
	if terms != nil {
		flushSidecarBytes.Add(terms.publishedBytes)
	}
	return nil
}

// buildTableBloom 只决定 SSTable 内部布局。排序后同一非空命名空间的键
// 共享 "前缀:"，必然连续。若每个前缀平均不足八行，分区头和最小
// 64 位位图比有效过滤位更贵。保留小表和真正的共享命名空间。
func buildTableBloom(keys [][]byte) *PartitionedBloom {
	return bloomForKeys(slices.Values(keys), len(keys))
}

func bloomForKeys(keys iter.Seq[[]byte], count int) *PartitionedBloom {
	limit := max(64, count/8)
	var prev []byte
	groups := 0
	for key := range keys {
		i := bytes.IndexByte(key, DefaultNamespaceSep)
		if i <= 0 || bytes.Equal(key[:i], prev) {
			continue
		}
		prev = key[:i]
		groups++
		if groups > limit {
			if sep, ok := unusedSeparator(keys); ok {
				// 沿用已有的分隔符字段。旧读者也会把所有键路由到默认分区。
				// 共享全键过滤器失去前缀精确排除，增加位数以降低额外块读。
				pb := NewPartitionedBloom(sep, count, defaultBloomFPRate/10)
				bf := NewBloomFilter(count, pb.p)
				for k := range keys {
					bf.Add(k)
				}
				pb.partitions[""] = bf
				return pb
			}
			break
		}
	}
	return partitionKeys(keys, count, DefaultNamespaceSep, defaultBloomFPRate)
}

// 二进制键可能使用全部字节。无空闲分隔符时保留原布局。
func unusedSeparator(keys iter.Seq[[]byte]) (byte, bool) {
	var used [256]bool
	for k := range keys {
		for _, c := range k {
			used[c] = true
		}
	}
	for i, v := range used {
		if !v {
			return byte(i), true
		}
	}
	return 0, false
}

func writeBloomSection(w io.Writer, keys [][]byte) (*PartitionedBloom, error) {
	return writeBloom(w, buildTableBloom(keys))
}

func writeBloom(w io.Writer, pb *PartitionedBloom) (*PartitionedBloom, error) {
	blob := pb.Encode()
	if _, err := w.Write(blob); err != nil {
		return nil, err
	}
	if err := binary.Write(w, binary.BigEndian, uint64(len(blob))); err != nil {
		return nil, err
	}
	if err := binary.Write(w, binary.BigEndian, bloomTrailerMagic); err != nil {
		return nil, err
	}
	return pb, nil
}

// writeTail 写出 SSTable 的尾部三段：块索引、布隆过滤器、Footer。
//
// 由 WriteToSSTable 与 MergeSSTable 共用，二者的字节布局因此不可能漂移——读路径只有
// 一份解析实现，写路径也应只有一份。
//
// 每一次写入都检查错误。此前这里的 binary.Write/Write 返回值被丢弃，后果并非「少写了
// 几个字节」而是静默的数据丢失：尾部残缺的文件会让 footer magic 校验失败，重启时
// EnsureMeta 在新格式文件上算出错误的 MaxKey，[MinKey,MaxKey] 过滤随即跳过整个文件；
// 而调用方以为落盘成功——Flush 会丢弃内存副本，compaction 会删除源文件。
func writeTail(w io.Writer, blocks []blockMeta, keys [][]byte, indexStart int64) (*PartitionedBloom, error) {
	return writeIndexedTail(w, blocks, buildTableBloom(keys), indexStart, nil)
}

func writeIndexedTail(w io.Writer, blocks []blockMeta, pb *PartitionedBloom, indexStart int64, terms *termWriter) (*PartitionedBloom, error) {
	directoryEnd := indexStart
	// 块索引: [LastKeyLen(4B)][LastKey][BlockOffset(8B)] × N
	for _, b := range blocks {
		directoryEnd += 12 + int64(len(b.lastKey))
		if err := binary.Write(w, binary.BigEndian, uint32(len(b.lastKey))); err != nil {
			return nil, fmt.Errorf("write block index key length: %w", err)
		}
		if _, err := w.Write(b.lastKey); err != nil {
			return nil, fmt.Errorf("write block index key: %w", err)
		}
		if err := binary.Write(w, binary.BigEndian, b.blockOffset); err != nil {
			return nil, fmt.Errorf("write block index offset: %w", err)
		}
	}

	if terms != nil && terms.inline {
		if err := terms.writeInline(w, directoryEnd); err != nil {
			return nil, fmt.Errorf("write inline terms: %w", err)
		}
	}
	if _, err := writeBloom(w, pb); err != nil {
		return nil, fmt.Errorf("write bloom section: %w", err)
	}

	// Footer: BlockCount(4B) + IndexOffset(8B) + Magic(4B)
	if err := binary.Write(w, binary.BigEndian, uint32(len(blocks))); err != nil {
		return nil, fmt.Errorf("write footer block count: %w", err)
	}
	if err := binary.Write(w, binary.BigEndian, indexStart); err != nil {
		return nil, fmt.Errorf("write footer index offset: %w", err)
	}
	if err := binary.Write(w, binary.BigEndian, indexFooterMagic); err != nil {
		return nil, fmt.Errorf("write footer magic: %w", err)
	}
	return pb, nil
}

// MergeSSTable publishes an additional table without retiring its inputs.
func (ss *SSTable) MergeSSTable(files []*SSTableMeta, targetLevel int) *SSTableMeta {
	meta := ss.buildMerged(files, targetLevel)
	if meta != nil {
		ss.addMerged(meta, files[len(files)-1], nil)
	}
	return meta
}

func (ss *SSTable) buildMerged(files []*SSTableMeta, targetLevel int) *SSTableMeta {
	if len(files) == 0 {
		return nil
	}

	slog.Info("merging SSTable files", "files", len(files), "targetLevel", targetLevel)

	// 为每个源文件打开流式迭代器（srcIdx = 在 files 中的序号，越大越新）
	iters := make([]entryIterator, 0, len(files))
	for _, meta := range files {
		it, err := newSSTableIterator(ss, meta)
		if err != nil {
			slog.Error("failed to open SSTable iterator for merge", "file", meta.Filepath, "error", err)
			for _, opened := range iters {
				opened.Close()
			}
			return nil
		}
		iters = append(iters, it)
	}

	mi, err := newMergeIterator(iters)
	if err != nil {
		mi.Close()
		slog.Error("failed to init merge iterator", "error", err)
		return nil
	}
	defer mi.Close()

	// targetLevel 编进文件名，使重启（LoadSSTableMetaList）能恢复该文件的 level。
	// Preserve the newest input's logical order even if a concurrent flush
	// publishes before the merge completes. The middle timestamp is for uniqueness.
	newest := files[len(files)-1]
	frontier := parseCreateTsFromName(filepath.Base(newest.Filepath))
	filename := fmt.Sprintf("sstable_merged_L%d_%d_%d.sst", targetLevel, time.Now().UnixNano(), frontier)
	dir := ss.dir
	fullPath := filepath.Join(dir, filename)

	file, err := createPending(fullPath)
	if err != nil {
		slog.Error("failed to create merged SSTable", "error", err)
		return nil
	}
	defer file.abort()

	enc := newTableEncoder(file, 0)
	derived := derivedWriter{path: fullPath + ".derived"}
	if ss.newCollector != nil {
		derived.collector = ss.newCollector()
	}
	defer derived.abort()
	terms := ss.newTerms(fullPath)
	reuse := termMerge{w: terms}
	defer terms.abort()
	for mi.Next() {
		k, v := mi.Key(), mi.Value()
		derived.observe(k, v)
		reuse.observe(files, mi.source, mi.row, k, v)
		if err := enc.row(k, v); err != nil {
			slog.Error("failed to write merged entry", "error", err)
			return nil
		}
	}
	if err := mi.Err(); err != nil {
		slog.Error("merge iteration failed", "error", err)
		return nil
	}
	reuse.drain()
	count := enc.count
	if count == 0 {
		slog.Warn("no entries to merge")
		return nil
	}
	pb, err := enc.finish(terms)
	if err != nil {
		slog.Error("failed to write merged SSTable tail", "error", err)
		return nil
	}

	size, err := ss.publishTable(file, terms, enc.offset, enc.blocks, pb)
	if err != nil {
		slog.Error("failed to publish merged SSTable", "error", err)
		return nil
	}

	newMeta := &SSTableMeta{
		Level:       targetLevel,
		Filepath:    fullPath,
		MinKey:      enc.first,
		MaxKey:      enc.blocks[len(enc.blocks)-1].lastKey,
		Size:        size,
		MaxKeyKnown: true,
	}

	derived.publish()
	compactionBytesWritten.Add(size)
	if terms != nil {
		compactionSidecarBytes.Add(terms.publishedBytes)
	}
	slog.Info("SSTable merged", "level", targetLevel, "file", filename, "keys", count, "size", size)

	return newMeta
}
