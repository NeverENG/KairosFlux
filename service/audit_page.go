package service

import (
	"bytes"
	"container/heap"
	"sort"
	"strings"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// 页内按逻辑键和版本号取最小的 limit 条。最大堆的堆顶是当前页最晚的写入。
type auditPage []WriteEnvelope

func beforeWrite(key string, seq uint64, other WriteEnvelope) bool {
	return key < other.LogicalKey || key == other.LogicalKey && seq < other.Seq
}

func (p auditPage) Len() int           { return len(p) }
func (p auditPage) Less(i, j int) bool { return beforeWrite(p[j].LogicalKey, p[j].Seq, p[i]) }
func (p auditPage) Swap(i, j int)      { p[i], p[j] = p[j], p[i] }
func (p *auditPage) Push(x any)        { *p = append(*p, x.(WriteEnvelope)) }
func (p *auditPage) Pop() any {
	last := len(*p) - 1
	x := (*p)[last]
	(*p)[last] = WriteEnvelope{}
	*p = (*p)[:last]
	return x
}

// 只为实际交付的记录计算校验值与来源计数。
func (p auditPage) result() ListWritesResult {
	sort.Sort(sort.Reverse(p))
	bySource := make(map[string]uint32)
	for i := range p {
		e := &p[i]
		e.HashOK = e.PersistedHash == "" || e.PersistedHash == temporal.HashPayload(e.Payload)
		bySource[e.Source]++
	}
	counts := make([]SourceCount, 0, len(bySource))
	for src, n := range bySource {
		counts = append(counts, SourceCount{Source: src, Count: n})
	}
	sort.Slice(counts, func(i, j int) bool { return counts[i].Source < counts[j].Source })
	return ListWritesResult{Entries: p, BySource: counts}
}

type rawSeeker interface {
	rawScanner
	ScanRawSeek(start, end []byte, visit func([]byte, []byte) ([]byte, bool)) error
}

// 按物理键序消费尚需验证的祖先区间，允许区间重叠。
func nextAncestor(spans []temporal.VersionSpan, k []byte) ([]temporal.VersionSpan, []byte, bool) {
	for len(spans) > 0 {
		span := spans[0]
		if string(k) < span.Start {
			return spans, []byte(span.Start), true
		}
		if string(k) < span.End {
			return spans, nil, true
		}
		spans = spans[1:]
	}
	return nil, nil, false
}

// ListWritesPage 按 (LogicalKey,Seq) 升序返回严格晚于 after 的写入。
// limit=0 表示不限制条数。每页独立固定一个视图，跨页不冻结并发写入。
// 物理键 p/child:v... 可能先于 p:v...，不能按物理顺序截断再排序。
func (s *TemporalStore) ListWritesPage(prefix string, tFromNanos, tToNanos int64, sourceFilter string, after *ListWritesCursor, limit uint32) (ListWritesResult, bool, error) {
	lower := prefix
	if after != nil && after.LogicalKey > lower {
		// 从逻辑键起扫，防止直接跳到版本键而漏掉排序更早的子键。
		lower = after.LogicalKey
	}
	upper := prefixEnd(prefix)
	scanner, ordered := s.store.(rawScanner)
	var page auditPage
	var ceiling string
	more := false
	visit := func(k, v []byte) bool {
		if ordered && more && string(k) > ceiling {
			return false
		}
		logical, seq, ok := temporal.ParseVersionStorageKey(string(k))
		if !ok || !strings.HasPrefix(logical, prefix) {
			return true
		}
		if after != nil && (logical < after.LogicalKey || logical == after.LogicalKey && seq <= after.Seq) {
			return true
		}
		if more && !beforeWrite(logical, seq, page[0]) {
			return true
		}
		rec, ok := temporal.DecodeVersionRecord(v)
		if !ok || (tFromNanos > 0 && rec.WriteNanos < tFromNanos) ||
			(tToNanos > 0 && rec.WriteNanos > tToNanos) ||
			(sourceFilter != "" && rec.Source != sourceFilter) {
			return true
		}
		full := limit > 0 && uint32(len(page)) >= limit
		if full {
			if !more && ordered {
				// 后续替换只会缩小逻辑上界，因此首次满页的物理上界始终安全。
				ceiling = temporal.VersionPageCeiling(lower, page[0].LogicalKey, page[0].Seq)
			}
			more = true
			if !beforeWrite(logical, seq, page[0]) {
				return !ordered || string(k) < ceiling
			}
		}
		e := WriteEnvelope{
			LogicalKey: logical, Seq: seq, WriteNanos: rec.WriteNanos,
			Source: rec.Source, SchemaVer: rec.SchemaVer,
			PersistedHash: rec.PersistedHash, Payload: bytes.Clone(rec.Payload),
		}
		switch {
		case limit == 0:
			page = append(page, e)
		case full:
			page[0] = e
			heap.Fix(&page, 0)
		default:
			heap.Push(&page, e)
		}
		return true
	}
	if seeker, ok := scanner.(rawSeeker); ok && limit > 0 {
		var spans []temporal.VersionSpan
		var planned bool
		err := seeker.ScanRawSeek([]byte(lower), upper, func(k, v []byte) ([]byte, bool) {
			wasFull := more
			if !visit(k, v) {
				return nil, false
			}
			if !more {
				return nil, true
			}
			// 首次看到页外命中时，页内所有版本都已读过。堆顶之后只会变小，
			// 所以只规划一次，未命中或重叠的父键区间都可继续向前推进。
			if !wasFull {
				spans, planned = temporal.PendingAncestors(lower, page[0].LogicalKey)
			}
			if !planned {
				return nil, true
			}
			var next []byte
			var keep bool
			spans, next, keep = nextAncestor(spans, k)
			return next, keep
		})
		if err != nil {
			return ListWritesResult{}, false, err
		}
	} else if ordered {
		if err := scanner.ScanRawEach([]byte(lower), upper, visit); err != nil {
			return ListWritesResult{}, false, err
		}
	} else {
		// 旧适配器没有流式顺序契约，必须检查整批返回值。
		for _, row := range s.store.ScanRaw([]byte(lower), upper) {
			visit(row.Key, row.Value)
		}
	}
	return page.result(), more, nil
}
