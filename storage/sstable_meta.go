// 本文件是 SSTable 的元信息管理：启动时扫描目录重建元信息，以及增删查与不可变快照发布。
package storage

import (
	"encoding/binary"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
)

func (ss *SSTable) publishMetas() {
	snap := make([]*SSTableMeta, len(ss.metas))
	copy(snap, ss.metas)
	ss.snapshot.Store(&snap)
}

// LoadSSTableMetaList 从磁盘恢复元数据。
func (ss *SSTable) LoadSSTableMetaList() {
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

	metas := make([]*SSTableMeta, 0)
	count := 0

	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".sst" {
			continue
		}

		fullPath := filepath.Join(dir, entry.Name())

		file, err := os.Open(fullPath)
		if err != nil {
			slog.Warn("failed to open SSTable", "file", entry.Name(), "error", err)
			continue
		}

		meta, idx, err := readTableMeta(file)
		file.Close()
		if err != nil {
			slog.Warn("failed to read SSTable metadata", "file", entry.Name(), "error", err)
			continue
		}
		if idx != nil {
			ss.idxMu.Lock()
			ss.indexCache[fullPath] = idx
			ss.idxMu.Unlock()
		}

		metas = append(metas, meta)
		count++
	}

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

	slog.Info("SSTable index loaded", "files", count, "dir", dir)
}

// 只打开一次文件。恢复上界所用的块索引也是扫描、点读和语义查询的索引。
func readTableMeta(f *os.File) (*SSTableMeta, *blockIndex, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	var header [4]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return nil, nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if int64(size) > info.Size()-4 {
		return nil, nil, io.ErrUnexpectedEOF
	}
	key := make([]byte, size)
	if _, err := f.ReadAt(key, 4); err != nil {
		return nil, nil, err
	}
	meta := &SSTableMeta{
		Level: parseLevelFromName(info.Name()), Filepath: f.Name(), MinKey: key, Size: info.Size(),
	}
	idx := readBlockIndex(f, info.Size())
	if idx != nil {
		meta.MaxKey = idx.entries[len(idx.entries)-1].LastKey
		meta.MaxKeyKnown = true
	}
	return meta, idx, nil
}

// Metas 返回按发布时间排列的不可变元数据视图。
func (ss *SSTable) Metas() []*SSTableMeta {
	if snap := ss.snapshot.Load(); snap != nil {
		return *snap
	}
	return nil
}

func (ss *SSTable) AddMeta(meta *SSTableMeta) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.metas = append(ss.metas, meta)
	ss.publishMetas()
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
	if at < 0 {
		ss.metas = append(ss.metas, meta)
	} else {
		ss.metas = slices.Insert(ss.metas, at+1, meta)
	}
	if len(removed) > 0 {
		ss.metas = slices.DeleteFunc(ss.metas, func(m *SSTableMeta) bool { return removed[m] })
	}
	ss.publishMetas()
}
