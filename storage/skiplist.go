// 本文件是跳表本身——一个有序的内存数据结构，不涉及 flush、compaction 或 SSTable。
// LSM 引擎（Engine）在 engine.go，它持有若干张跳表与一组 SSTable。

package storage

import (
	"bytes"
	"math/rand"
)

// SkipList 是一张有序跳表，Engine 用它承载内存中的活跃表与待 flush 的不可变表。
// 它自身不加锁——并发由持有者（Engine）统一同步。
type SkipList struct {
	terms    map[string]signature
	size     int
	level    int
	head     *SkipNode
	byteSize int64       // 当前表内 key+value 的累计字节数
	tails    []*SkipNode // 每层最后一个节点，空层指向 head
	path     []*SkipNode // 写者独占的前驱查找暂存区

	// maxLevel 与 p 是本表的层高上限与升层概率，构造时固定。此前它们是包级变量且在
	// import 时取自全局配置，既无法按实例配置，也让测试改配置成为空操作。
	maxLevel int
	p        float64
}

// SkipNode 是跳表节点。Next 的长度即该节点的层高。
type SkipNode struct {
	Next  []*SkipNode
	Key   []byte
	Value []byte
}

// newSkipList 创建一个新的空跳表
func newSkipList(maxLevel int, p float64) *SkipList {
	head := newSkipNode(maxLevel, nil, nil)
	tails := make([]*SkipNode, maxLevel)
	for i := range tails {
		tails[i] = head
	}
	return &SkipList{
		head:     head,
		tails:    tails,
		maxLevel: maxLevel,
		p:        p,
	}
}

// newSkipNode 分配一个指定层高的节点。
func newSkipNode(level int, key []byte, value []byte) *SkipNode {
	return &SkipNode{
		Next:  make([]*SkipNode, level),
		Key:   key,
		Value: value,
	}
}

// randomLevel 生成新节点的随机层级。
func (sl *SkipList) randomLevel() int {
	level := 1
	for rand.Float64() < sl.p && level < sl.maxLevel {
		level++
	}
	return level
}

// firstGTE 返回第一个键不小于 key 的节点。
func (sl *SkipList) firstGTE(key []byte) *SkipNode {
	p := sl.head
	if p == nil {
		return nil
	}
	for i := sl.level - 1; i >= 0; i-- {
		for p.Next[i] != nil && bytes.Compare(p.Next[i].Key, key) < 0 {
			p = p.Next[i]
		}
	}
	return p.Next[0]
}

// search 区分墓碑（nil, true）与不存在（nil, false）。
func (sl *SkipList) search(key []byte) ([]byte, bool) {
	p := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for p.Next[i] != nil && bytes.Compare(p.Next[i].Key, key) < 0 {
			p = p.Next[i]
		}
	}
	p = p.Next[0]
	if p != nil && bytes.Compare(p.Key, key) == 0 {
		return p.Value, true
	}
	return nil, false
}

// predecessors is used only by the serialized writer. Readers never
// mutate the scratch path, even while a dirty table is being flushed.
func (sl *SkipList) predecessors(key []byte) []*SkipNode {
	if sl.path == nil {
		sl.path = make([]*SkipNode, sl.maxLevel)
	}
	p := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for p.Next[i] != nil && bytes.Compare(p.Next[i].Key, key) < 0 {
			p = p.Next[i]
		}
		sl.path[i] = p
	}
	return sl.path
}

// Sorted imports append directly to the end of each participating level.
// An out-of-order insert may still extend a sparse level's tail.
func (sl *SkipList) insert(key []byte, value []byte) int64 {
	update := sl.tails
	var p *SkipNode
	if tail := sl.tails[0]; tail != sl.head {
		switch bytes.Compare(tail.Key, key) {
		case 0:
			p = tail
		case 1:
			update = sl.predecessors(key)
			p = update[0].Next[0]
		}
	}
	// 检查 key 是否已存在
	if p != nil && bytes.Compare(p.Key, key) == 0 {
		// key 已存在，更新值：byteSize 按新旧 value 差值调整
		delta := int64(len(value)) - int64(len(p.Value))
		p.Value = value
		sl.byteSize += delta
		return delta
	}

	// 生成新节点的随机层级
	newLevel := sl.randomLevel()
	if newLevel > sl.level {
		for i := sl.level; i < newLevel; i++ {
			update[i] = sl.head
		}
		sl.level = newLevel
	}

	// 创建新节点并插入每一层
	newNode := newSkipNode(newLevel, key, value)
	for i := 0; i < newLevel; i++ {
		newNode.Next[i] = update[i].Next[i]
		update[i].Next[i] = newNode
		if newNode.Next[i] == nil {
			sl.tails[i] = newNode
		}
	}

	sl.size++
	delta := int64(len(key)) + int64(len(value))
	sl.byteSize += delta
	return delta
}

// delete 物理移除节点。引擎的 Delete 通过 insert 写墓碑，以遮住旧表中的值。
func (sl *SkipList) delete(key []byte) bool {
	if sl.level == 0 {
		return false
	}
	update := sl.predecessors(key)
	p := update[0].Next[0]
	if p == nil || bytes.Compare(p.Key, key) != 0 {
		return false
	}

	for i := 0; i < sl.level; i++ {
		if update[i].Next[i] != p {
			break
		}
		update[i].Next[i] = p.Next[i]
		if sl.tails[i] == p {
			sl.tails[i] = update[i]
		}
	}

	for sl.level > 0 && sl.head.Next[sl.level-1] == nil {
		sl.level--
		sl.path[sl.level] = nil
	}

	sl.byteSize -= int64(len(p.Key)) + int64(len(p.Value))
	delete(sl.terms, string(p.Key))
	sl.size--
	return true
}

func collectAllEntry(sl *SkipList) []LogEntry {
	logEntries := make([]LogEntry, 0, sl.size)

	p := sl.head.Next[0]
	for p != nil {
		logEntries = append(logEntries, LogEntry{
			Key:   p.Key,
			Value: p.Value,
		})
		p = p.Next[0]
	}
	return logEntries
}
