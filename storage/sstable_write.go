// 本文件是 SSTable 的写路径：flush 落盘、写尾（块索引 + 布隆 + Footer）与 compaction 合并。
package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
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
	ss.indexCache[path] = &blockIndex{entries: cache, dataEnd: indexStart}
	ss.idxMu.Unlock()
	ss.cacheBloom(path, pb)
	return info.Size(), nil
}

func (ss *SSTable) WriteToSSTable(entries []LogEntry) error {
	return ss.writeTable(entries, nil)
}

func (ss *SSTable) writeTable(entries []LogEntry, prepared map[string]signature) error {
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

	terms := ss.newTerms(fullPath)
	defer terms.abort()
	// 构建数据 buffer + 块索引
	var blockIdx []blockMeta

	// 数据段先攒在内存 buffer 里再一次写出。此处的 binary.Write 不检查错误是安全的：
	// 目标是 bytes.Buffer，其 Write 按文档永不返回错误（容量不足时直接 panic）。
	var buf bytes.Buffer
	for i, entry := range entries {
		terms.observe(entry.Key, entry.Value, prepared)
		bi := i / SSTableBlockSize
		if i%SSTableBlockSize == 0 {
			blockIdx = append(blockIdx, blockMeta{blockOffset: int64(buf.Len())})
		}
		blockIdx[bi].lastKey = entry.Key

		binary.Write(&buf, binary.BigEndian, uint32(len(entry.Key)))
		buf.Write(entry.Key)
		if entry.Value == nil { // 墓碑：仅写哨兵长度，无 value 字节
			binary.Write(&buf, binary.BigEndian, tombstoneValLen)
		} else {
			binary.Write(&buf, binary.BigEndian, uint32(len(entry.Value)))
			buf.Write(entry.Value)
		}
	}

	// 写数据
	if _, err := file.Write(buf.Bytes()); err != nil {
		return err
	}

	// 数据区已写完，此处的偏移即块索引起点，也是读路径推算末块长度的依据。
	indexStart, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return fmt.Errorf("locate index offset failed: %w", err)
	}

	keys := make([][]byte, len(entries))
	for i := range entries {
		keys[i] = entries[i].Key
	}
	pb, err := writeTail(file, blockIdx, keys, indexStart)
	if err != nil {
		return fmt.Errorf("write SSTable tail failed: %w", err)
	}

	size, err := ss.publishTable(file, terms, indexStart, blockIdx, pb)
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
	ss.AddMeta(meta)
	flushBytesWritten.Add(size)
	flushTablesWritten.Add(1)
	return nil
}

// buildTableBloom 只决定 SSTable 内部布局。排序后同一非空命名空间的键
// 共享 "前缀:"，必然连续。若每个前缀平均不足八行，分区头和最小
// 64 位位图比有效过滤位更贵。保留小表和真正的共享命名空间。
func buildTableBloom(keys [][]byte) *PartitionedBloom {
	limit := max(64, len(keys)/8)
	var prev []byte
	groups := 0
	for _, key := range keys {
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
				pb := NewPartitionedBloom(sep, len(keys), defaultBloomFPRate/10)
				bf := NewBloomFilter(len(keys), pb.p)
				for _, k := range keys {
					bf.Add(k)
				}
				pb.partitions[""] = bf
				return pb
			}
			break
		}
	}
	return BuildPartitionedBloom(keys, DefaultNamespaceSep, defaultBloomFPRate)
}

// 二进制键可能使用全部字节。无空闲分隔符时保留原布局。
func unusedSeparator(keys [][]byte) (byte, bool) {
	var used [256]bool
	for _, k := range keys {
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
	pb := buildTableBloom(keys)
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
	// 块索引: [LastKeyLen(4B)][LastKey][BlockOffset(8B)] × N
	for _, b := range blocks {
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

	pb, err := writeBloomSection(w, keys)
	if err != nil {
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

	// K 路归并流式写出：value 直接落盘，仅累积块索引(每块一条)与 key(供布隆)，
	// 不再把全部源条目读入内存。
	var blockIdx []blockMeta
	var keys [][]byte
	var minKey, maxKey []byte
	var dataOffset int64
	// 数据段经 bufio 写出。循环内的 Write 不逐个检查错误是安全的：bufio.Writer 记住
	// 首个错误并在其后所有 Write 与 Flush 上返回它，而下方 bw.Flush() 的错误是被检查的。
	bw := bufio.NewWriter(file)

	derived := derivedWriter{path: fullPath + ".derived"}
	if ss.newCollector != nil {
		derived.collector = ss.newCollector()
	}
	defer derived.abort()
	terms := ss.newTerms(fullPath)
	defer terms.abort()
	count := 0
	for mi.Next() {
		k := mi.Key()
		v := mi.Value()
		derived.observe(k, v)
		terms.observe(k, v, nil)
		bi := count / SSTableBlockSize
		if count%SSTableBlockSize == 0 {
			blockIdx = append(blockIdx, blockMeta{blockOffset: dataOffset})
		}
		blockIdx[bi].lastKey = k

		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], uint32(len(k)))
		bw.Write(hdr[:])
		bw.Write(k)
		if v == nil { // 墓碑：写哨兵长度，无 value 字节
			binary.BigEndian.PutUint32(hdr[:], tombstoneValLen)
			bw.Write(hdr[:])
			dataOffset += int64(8 + len(k))
		} else {
			binary.BigEndian.PutUint32(hdr[:], uint32(len(v)))
			bw.Write(hdr[:])
			if _, werr := bw.Write(v); werr != nil {
				slog.Error("failed to write merged entry", "error", werr)
				return nil
			}
			dataOffset += int64(8 + len(k) + len(v))
		}

		keys = append(keys, k) // k 为迭代器新分配，安全持有
		if count == 0 {
			minKey = k
		}
		maxKey = k
		count++
	}
	if err := mi.Err(); err != nil {
		slog.Error("merge iteration failed", "error", err)
		return nil
	}
	if count == 0 {
		slog.Warn("no entries to merge")
		return nil
	}
	if err := bw.Flush(); err != nil {
		slog.Error("failed to flush merged data", "error", err)
		return nil
	}

	indexStart, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		slog.Error("failed to locate index offset for merged SSTable", "error", err)
		return nil
	}
	pb, err := writeTail(file, blockIdx, keys, indexStart)
	if err != nil {
		slog.Error("failed to write merged SSTable tail", "error", err)
		return nil
	}

	size, err := ss.publishTable(file, terms, indexStart, blockIdx, pb)
	if err != nil {
		slog.Error("failed to publish merged SSTable", "error", err)
		return nil
	}

	newMeta := &SSTableMeta{
		Level:       targetLevel,
		Filepath:    fullPath,
		MinKey:      minKey,
		MaxKey:      maxKey,
		Size:        size,
		MaxKeyKnown: true,
	}

	derived.publish()
	compactionBytesWritten.Add(size)
	slog.Info("SSTable merged", "level", targetLevel, "file", filename, "keys", count, "size", size)

	return newMeta
}
