// 本文件是 SSTable 的元信息管理：启动时扫描目录重建元信息，以及增删查与不可变快照发布。
package storage

import (
	"encoding/binary"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"
)

func (ss *SSTable) publishMetas() {
	ss.untracked.Add(1)
	ss.publishLayout()
}

// Only use this for a proven logical no-op. The physical prefix cache
// still compares every input's identity, regardless of this generation.
func (ss *SSTable) publishLayout() {
	snap := make([]*SSTableMeta, len(ss.metas))
	copy(snap, ss.metas)
	ss.snapshot.Store(&snap)
}

// LoadSSTableMetaList 从磁盘恢复元数据。
func (ss *SSTable) LoadSSTableMetaList() {
	ss.l0Mu.Lock()
	defer ss.l0Mu.Unlock()
	dir := ss.dir

	if err := os.MkdirAll(dir, dirPerm); err != nil {
		slog.Error("cannot create SSTable directory", "error", err)
		return
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		slog.Warn("cannot read SSTable directory", "error", err)
		return
	}

	entries = slices.DeleteFunc(entries, func(e os.DirEntry) bool {
		return e.IsDir() || filepath.Ext(e.Name()) != ".sst"
	})
	ss.observeTableNames(entries)
	// 固定分片同时限制打开的文件和过滤器预算。每片独占恢复缓冲，
	// 写回原目录位置；全部完成后才排序、发布，完成顺序不影响可见性。
	metas := make([]*SSTableMeta, len(entries))
	workers := min(4, runtime.GOMAXPROCS(0), 1+len(entries)/64)
	recoverShard := func(shard int) {
		state := indexRecovery{budget: (64 << 20) / workers}
		for i := shard; i < len(entries); i += workers {
			path := filepath.Join(dir, entries[i].Name())
			m, err := ss.recoverTable(path, &state)
			if err != nil {
				slog.Warn("failed to recover SSTable", "file", path, "error", err)
				continue
			}
			metas[i] = m
		}
	}
	var wg sync.WaitGroup
	for i := 1; i < workers; i++ {
		wg.Go(func() { recoverShard(i) })
	}
	recoverShard(0)
	wg.Wait()
	metas = slices.DeleteFunc(metas, func(m *SSTableMeta) bool { return m == nil })

	// 按最新输入的逻辑时间戳升序重建 metas，等价于内存中的发布位置——读路径靠 metas 逆序判定
	// newest-wins，按文件名字符串排序会让旧 merged 盖过新 L0 而返回陈旧值。时间戳相同时
	// 退回文件名比较以保证确定性。
	sort.Slice(metas, func(i, j int) bool {
		ti := parseCreateTsFromName(filepath.Base(metas[i].Filepath))
		tj := parseCreateTsFromName(filepath.Base(metas[j].Filepath))
		if ti != tj {
			return ti < tj
		}
		return metas[i].Filepath < metas[j].Filepath
	})

	ss.mu.Lock()
	ss.metas = metas
	ss.publishMetas()
	ss.mu.Unlock()

	slog.Info("SSTable index loaded", "files", len(metas), "dir", dir)
}

// 只打开一次文件。恢复上界所用的块索引也是扫描、点读和语义查询的索引。
func (ss *SSTable) recoverTable(path string, recovery *indexRecovery) (*SSTableMeta, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	var header [4]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if int64(size) > info.Size()-4 {
		return nil, io.ErrUnexpectedEOF
	}
	key := make([]byte, size)
	if _, err := f.ReadAt(key, 4); err != nil {
		return nil, err
	}
	meta := &SSTableMeta{
		Level: parseLevelFromName(info.Name()), Filepath: f.Name(), MinKey: key, Size: info.Size(),
	}
	idx, pb := readIndexTail(f, info.Size(), recovery)
	if idx != nil {
		meta.MaxKey = idx.entries[len(idx.entries)-1].LastKey
		meta.MaxKeyKnown = true
		ss.idxMu.Lock()
		ss.indexCache[meta.Filepath] = idx
		ss.idxMu.Unlock()
		if pb != nil {
			ss.cacheBloom(meta.Filepath, pb)
		}
	}
	return meta, nil
}

// Metas 返回按发布时间排列的不可变元数据视图。
func (ss *SSTable) Metas() []*SSTableMeta {
	if snap := ss.snapshot.Load(); snap != nil {
		return *snap
	}
	return nil
}

func (ss *SSTable) AddMeta(meta *SSTableMeta) {
	ss.appendMeta(meta, false)
}

func (ss *SSTable) appendMeta(meta *SSTableMeta, fromDirty bool) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.metas = append(ss.metas, meta)
	if fromDirty {
		ss.publishLayout()
	} else {
		ss.publishMetas()
	}
}

func (ss *SSTable) RemoveMeta(target *SSTableMeta) {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	for i, meta := range ss.metas {
		if meta == target {
			ss.metas = append(ss.metas[:i], ss.metas[i+1:]...)
			ss.publishMetas()
			return
		}
	}
}

// LevelFiles 获取指定层级的文件列表
func (ss *SSTable) LevelFiles(level int) []*SSTableMeta {
	ss.mu.RLock()
	defer ss.mu.RUnlock()

	var result []*SSTableMeta
	for _, meta := range ss.metas {
		if meta.Level == level {
			result = append(result, meta)
		}
	}
	return result
}

func (ss *SSTable) DeleteSSTable(meta *SSTableMeta) {
	if err := os.Remove(meta.Filepath); err != nil {
		slog.Warn("failed to delete SSTable", "file", meta.Filepath, "error", err)
	}
	// 与索引/布隆缓存同时剔除常驻句柄与已缓存数据块，否则每轮 compaction 泄漏一个 fd、
	// 并让已删文件的块长期占用缓存预算。
	_ = os.Remove(meta.Filepath + ".derived")
	_ = os.Remove(meta.Filepath + termSuffix)
	ss.closeFile(meta.Filepath)
	ss.blocks.dropFile(meta.Filepath)
	ss.idxMu.Lock()
	delete(ss.indexCache, meta.Filepath)
	ss.idxMu.Unlock()
	ss.bloomMu.Lock()
	delete(ss.bloomCache, meta.Filepath)
	ss.bloomMu.Unlock()
}

// The merged table shadows its inputs, never a newer concurrent flush.
// Publish the replacement and remove all retired inputs in one snapshot.
func (ss *SSTable) addMerged(meta, newest *SSTableMeta, retire []*SSTableMeta) {
	removed := make(map[*SSTableMeta]bool, len(retire))
	for _, input := range retire {
		removed[input] = true
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	at := slices.Index(ss.metas, newest)
	// Only a complete, ordered, contiguous replacement preserves shadowing.
	same := len(retire) > 0 && at+1 >= len(retire) && slices.Equal(ss.metas[at+1-len(retire):at+1], retire)
	if at < 0 {
		ss.metas = append(ss.metas, meta)
	} else {
		ss.metas = slices.Insert(ss.metas, at+1, meta)
	}
	if len(removed) > 0 {
		ss.metas = slices.DeleteFunc(ss.metas, func(m *SSTableMeta) bool { return removed[m] })
	}
	if same {
		ss.publishLayout()
	} else {
		ss.publishMetas()
	}
}

// Include merged frontiers and even files that cannot currently be decoded.
// A clock rollback must never let a new flush reuse an existing name.
func (ss *SSTable) observeTableNames(entries []os.DirEntry) {
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".sst" {
			ss.lastL0 = max(ss.lastL0, parseCreateTsFromName(e.Name()))
		}
	}
}
