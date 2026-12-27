package storage

import (
	"strconv"
	"strings"
	"sync/atomic"
)

// parseLevelFromName 从 SSTable 文件名解析其 level。文件名形如 `sstable_L0_<ts>.sst`
// 或 `sstable_merged_L2_<ts>.sst`——找 `_L<digits>_` 段取 level。老格式文件名不含该段
// （如 `sstable_<ts>.sst`），返回 0 保持向后兼容。level 编码进文件名而非只存内存，是为了
// 让重启（LoadSSTableMetaList）能恢复 level 结构，避免所有文件塌缩到 L0 触发全量重写。
func parseLevelFromName(name string) int {
	i := strings.Index(name, "_L")
	if i < 0 {
		return 0
	}
	rest := name[i+2:] // "_L" 之后
	j := strings.IndexByte(rest, '_')
	if j <= 0 {
		return 0
	}
	level, err := strconv.Atoi(rest[:j])
	if err != nil || level < 0 {
		return 0
	}
	return level
}

// parseCreateTsFromName reads the last timestamp. For flushes and old
// tables it is the creation time. New merges inherit the newest input's
// timestamp so concurrent newer writes stay newer across restarts.
func parseCreateTsFromName(name string) int64 {
	base := strings.TrimSuffix(name, ".sst")
	i := strings.LastIndexByte(base, '_')
	if i < 0 {
		return 0
	}
	ts, err := strconv.ParseInt(base[i+1:], 10, 64)
	if err != nil || ts < 0 {
		return 0
	}
	return ts
}

// 写放大观测：累计 flush（memtable → L0）与 compaction 各自写出的字节数。
// 写放大 = (flush + compaction) / flush，即一条数据平均被 compaction 重写多少遍。
// 零成本原子计数，供 benchmark 量化，也可后续接入 metrics。
var (
	compactionTermReads    atomic.Int64
	compactionTermReuse    atomic.Int64
	flushSidecarBytes      atomic.Int64
	compactionSidecarBytes atomic.Int64
	flushTablesWritten     atomic.Int64 // 成功发布的 L0 表数，区分小表碎片与字节放大
	flushBytesWritten      atomic.Int64
	compactionBytesWritten atomic.Int64
)

// CompactionStats 是某一刻的写放大统计。
type CompactionStats struct {
	TermReadBytes  int64 // bytes read from optional term sidecars during merge
	TermReusedRows int64 // winning physical rows copied without reprojection

	FlushBytes      int64 // flush（memtable → L0 SSTable）写出的字节
	CompactionBytes int64 // compaction 写出的字节
}

// ReadCompactionStats 读取当前写放大计数快照。
func ReadCompactionStats() CompactionStats {
	return CompactionStats{
		TermReadBytes:   compactionTermReads.Load(),
		TermReusedRows:  compactionTermReuse.Load(),
		FlushBytes:      flushBytesWritten.Load(),
		CompactionBytes: compactionBytesWritten.Load(),
	}
}

// ResetCompactionStats 清零计数（供 benchmark 隔离测量）。
func ResetCompactionStats() {
	compactionTermReads.Store(0)
	compactionTermReuse.Store(0)
	flushTablesWritten.Store(0)
	flushSidecarBytes.Store(0)
	compactionSidecarBytes.Store(0)
	flushBytesWritten.Store(0)
	compactionBytesWritten.Store(0)
}
