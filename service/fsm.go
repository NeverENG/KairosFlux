package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/internal/fold"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/predicate"
	"github.com/ChronoBrew/KairosFlux/proto"
	"github.com/ChronoBrew/KairosFlux/raft"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// CommandType 是写命令的类型。具名类型 + 具名常量使拼写只存在此处一份，调用点不再重复
// "Put"/"Delete" 字面量——散落的字面量一旦拼错，switch 会落空，命令既不写入也不删除。
//
// 它不是编译期强校验：无类型字符串常量可隐式转为 CommandType，故 Type: "Pt" 仍能编译。
// 强校验需改为 int 枚举，但 Command 经 json.Marshal 写入 Raft 日志，改变数值表示会破坏
// 既有日志的兼容性，故底层类型保持字符串。
type CommandType string

const (
	CommandPut    CommandType = "Put"
	CommandDelete CommandType = "Delete"
)

type Command struct {
	Type  CommandType
	Key   []byte
	Value []byte
}

type KVServer struct {
	raft    *raft.Raft
	storage *storage.Engine
	wal     *storage.WAL // standalone 模式的存储层 WAL；raft 模式为 nil

	// cpMu 协调写入与 WAL checkpoint：每次写用 RLock 把 wal.Append+storage.Put
	// 两步一起罩住（写之间仍并发，不影响 group commit）；checkpoint 用 Lock 独占，
	// 待所有写静默后 active+dirty 快照才必然一致，此时重写 WAL 才不丢"已落 WAL 未进
	// memtable"的在途写。
	cpMu       sync.RWMutex
	writeCount atomic.Int64
	closing    atomic.Bool
}

// NewKVServer 创建 KVServer，按运行模式初始化存储与持久化路径。
// standalone：构建存储层 WAL 并重放到 memtable，不启动 Raft。
// raft：启动 Raft，写经其日志，不使用存储层 WAL。
func NewKVServer() *KVServer {
	kv, err := newKVServer(config.G)
	if err != nil {
		slog.Error("failed to open storage WAL", "path", config.G.WALPath, "error", err)
		panic("failed to open storage WAL: " + err.Error())
	}
	return kv
}

// NewKVServerWithConfig 与 NewKVServer 同构，只是配置来自显式参数而不是
// 包级 config.G——kairosflux 引擎（仓库根 kairosflux.go）为每个实例构造独立
// 数据目录时用它，WAL 打开失败以 error 返回而不是 panic（嵌入方可以选择
// 如何处理）。
func NewKVServerWithConfig(cfg *config.GlobalConfig) (*KVServer, error) {
	return newKVServer(cfg)
}

// newKVServer 与 NewKVServer 同构，只是配置来自显式参数而不是包级 config.G
// ——kairosflux 引擎（仓库根 kairosflux.go）为每个实例构造独立数据目录时用
// 它，WAL 打开失败以 error 返回而不是 panic（嵌入方可以选择如何处理）。
func newKVServer(cfg *config.GlobalConfig) (*KVServer, error) {
	return NewKVServerWithProjection(cfg, storage.Projection{})
}

// NewKVServerWithProjection installs the projection before WAL replay.
func NewKVServerWithProjection(cfg *config.GlobalConfig, p storage.Projection) (*KVServer, error) {
	opts := storage.OptionsFromConfig(cfg)
	opts.Projection = p
	opts.NewCollector = func() storage.Collector { return &fold.Stream{} }
	kv := &KVServer{
		storage: storage.NewEngine(opts),
	}

	if cfg.Mode == config.ModeStandalone {
		wal, err := storage.RecoverWAL(cfg.WALPath, kv.applyRecord)
		if err != nil {
			_ = kv.storage.Close()
			return nil, err
		}
		kv.wal = wal
		return kv, nil
	}

	// raft 模式：写经 Raft 日志
	kv.raft = raft.NewRaft(cfg.Peers, cfg.Me)
	return kv, nil
}

// Run 运行 FSM。standalone 模式下写已在 Write 中直接落 WAL+存储，无需 apply 循环。
func (k *KVServer) Run() {
	if k.raft == nil {
		slog.Info("KVServer started in standalone mode (no Raft apply loop)")
		return
	}
	slog.Info("KVServer started, waiting for Raft entries")
	for entry := range k.raft.ApplyCh {
		k.Apply(entry)
	}
}

// Write 统一写入入口：standalone 直接落 WAL+存储；raft 经日志提交后由 apply 循环落盘。
func (k *KVServer) Write(cmd Command) error {
	if k.raft == nil {
		return k.writeStandalone(cmd)
	}
	index, err := k.AppendEntry(cmd)
	if err != nil {
		return err
	}
	return k.WaitForCommit(index)
}

// writeStandalone 先 append+fsync WAL，再写 memtable，提供单机崩溃恢复。
// 全程持 cpMu.RLock（与 checkpoint 的 Lock 互斥），确保 append 与 Put 两步之间
// 不会被 checkpoint 抢入截断——否则会丢"已落 WAL 但尚未进 memtable"的在途写。
func (k *KVServer) writeStandalone(cmd Command) error {
	if k.closing.Load() {
		return os.ErrClosed
	}
	k.cpMu.RLock()
	err := k.applyStandalone(cmd)
	k.cpMu.RUnlock()
	if err != nil {
		return err
	}
	k.maybeCheckpoint(1)
	return nil
}

// writeVersionPair keeps checkpoint exclusion through both publications.
// A close after sync can leave the pair for replay; a torn unacknowledged
// tail may contain an orphan version, never a pointer preceding its version.
func (k *KVServer) writeVersionPair(version, head Command) error {
	if k.closing.Load() {
		return os.ErrClosed
	}
	k.cpMu.RLock()
	err := k.wal.AppendPairAndApply(
		storage.WALRecord{Op: storage.WALOpPut, Key: version.Key, Value: version.Value},
		storage.WALRecord{Op: storage.WALOpPut, Key: head.Key, Value: head.Value},
		k.publishRecord)
	k.cpMu.RUnlock()
	if err != nil {
		return err
	}
	k.maybeCheckpoint(2)
	return nil
}

// applyStandalone 执行一条写的 WAL append + memtable 落地，调用方须持 cpMu.RLock。
func (k *KVServer) applyStandalone(cmd Command) error {
	switch cmd.Type {
	case CommandPut:
		// 与 MemTable 一致，nil 为墓碑，非 nil 空切片为普通值。
		if cmd.Value != nil {
			return k.wal.AppendAndApply(storage.WALOpPut, cmd.Key, cmd.Value, k.publishRecord)
		}
		fallthrough
	case CommandDelete:
		return k.wal.AppendAndApply(storage.WALOpDelete, cmd.Key, nil, k.publishRecord)
	}
	return nil
}

// publishRecord 只在 WAL 同步成功后执行。关库先封住 WAL，再关闭内存表。
// 此时未能进入内存表的记录已由 WAL 接管，重开时重放，不应通知调用方重试。
// 日志接收、写入和同步错误都在本回调之前返回，不能按此规则处理。
func (k *KVServer) publishRecord(op uint8, key, value []byte) error {
	err := k.applyRecord(op, key, value)
	if err == os.ErrClosed && k.closing.Load() {
		return nil
	}
	return err
}

// 实时发布和重放共享同一套操作语义。
func (k *KVServer) applyRecord(op uint8, key, value []byte) error {
	if op == storage.WALOpDelete {
		return k.storage.Delete(key)
	}
	return k.storage.Put(key, value)
}

// checkpointInterval 每累计多少次写触发一次 WAL 自清洁重写。取 2×MaxMemTableSize：
// 略高于单表 flush 阈值，保证 checkpoint 时通常已有历史数据落 SSTable 可回收，
// 同时把 WAL 稳态大小约束在未 flush 热数据量级。
func checkpointInterval() int64 {
	return int64(2 * config.G.MaxMemTableSize)
}

// maybeCheckpoint 累计写达到阈值时触发一次 checkpoint。Add 原子自增保证同一阈值
// 仅一个 goroutine 命中触发。
func (k *KVServer) maybeCheckpoint(records int64) {
	n := checkpointInterval()
	if n <= 0 {
		return
	}
	if k.writeCount.Add(records)%n < records {
		k.Checkpoint()
	}
}

// Checkpoint 独占静默所有写后，把 WAL 整体重写为未 flush 热数据(active+dirty，含墓碑)
// 快照，回收已落 SSTable 的历史 WAL，令 WAL 大小有界。standalone 专用；raft 模式
// 无存储层 WAL，为 no-op。
func (k *KVServer) Checkpoint() {
	if k.wal == nil || k.closing.Load() {
		return
	}
	k.cpMu.Lock()
	defer k.cpMu.Unlock()
	if k.closing.Load() {
		return
	}

	live := k.storage.SnapshotLive()
	records := make([]storage.WALRecord, len(live))
	for i, e := range live {
		op := storage.WALOpPut
		if e.Value == nil { // nil=墓碑；空切片[]byte{}非 nil=普通写
			op = storage.WALOpDelete
		}
		records[i] = storage.WALRecord{Op: op, Key: e.Key, Value: e.Value}
	}
	if err := k.wal.Rewrite(records); err != nil && !(err == os.ErrClosed && k.closing.Load()) {
		slog.Error("WAL checkpoint rewrite failed", "error", err)
	}
}

// Close 不等待前台写入投影，允许从该回调内关闭。单机模式先停止接收并排空已提交给
// WAL 的请求，再停止存储。不能持 cpMu 等待正在执行的写入或依赖它的 checkpoint。
func (k *KVServer) Close() error {
	var err error
	if k.wal != nil {
		k.closing.Store(true)
		err = k.wal.Close()
	}
	if k.storage != nil {
		err = errors.Join(err, k.storage.Close())
	}
	return err
}

// Apply 应用日志到存储
func (k *KVServer) Apply(entry raft.LogEntry) {
	if entry.IsSnapshot {
		go k.replaySnapshot(entry)
		return
	}

	var cmd Command
	if err := json.Unmarshal(entry.Command, &cmd); err != nil {
		slog.Error("failed to unmarshal command", "error", err)
		return
	}

	switch cmd.Type {
	case CommandPut:
		if err := k.storage.Put(cmd.Key, cmd.Value); err != nil {
			slog.Error("failed to put", "error", err)
		}
	case CommandDelete:
		if err := k.storage.Delete(cmd.Key); err != nil {
			slog.Error("failed to delete", "error", err)
		}
	}
}

// replaySnapshot 异步重放快照中的日志条目到临时表并 Flush 到 SSTable
func (k *KVServer) replaySnapshot(entry raft.LogEntry) {
	entries := raft.DeserializeLogEntries(entry.Command)
	if len(entries) == 0 {
		return
	}

	kvEntries := make([]storage.LogEntry, 0, len(entries))
	for _, e := range entries {
		var cmd Command
		if err := json.Unmarshal(e.Command, &cmd); err != nil {
			continue
		}
		switch cmd.Type {
		case CommandPut:
			kvEntries = append(kvEntries, storage.LogEntry{Key: cmd.Key, Value: cmd.Value})
		case CommandDelete:
			kvEntries = append(kvEntries, storage.LogEntry{Key: cmd.Key, Value: nil})
		}
	}

	if err := k.storage.FlushToSSTable(kvEntries); err != nil {
		slog.Error("snapshot replay failed", "error", err)
	}
}

// Get 读取 key 的最新值。key 不存在时返回 storage.ErrKeyNotFound，调用方以
// errors.Is 判别，从而与读盘失败等真实故障区分开。
//
// 字面量未命中时回退尝试按 :current 指针解析版本化记录（时态内核 M0，见
// docs/rfc/时态内核-M0-版本化与as-of.md）：PUT_VERSIONED 从不写字面量 key 本身，
// 只写 "key:vSEQ" 版本键与 "key:current" 指针键，故对已被版本化写过的逻辑键，
// 字面量查找必然落空，必须由这里的回退步骤解析出当前版本的负载。这一实现
// 落点是唯一的——v1 Router.handleGet 与 v2 RouterV2.handleGet 都经同一个
// KVStore.Get 到这里，因此"GET 对版本化记录透明"对两个协议版本自动成立，
// 不需要在 router 层各自实现一遍。
// 对既有纯 v1 PUT 写入的 key：字面量查找直接命中，回退步骤不会被触达，
// 行为与改动前逐字节相同（零回归）。
func (k *KVServer) Get(key []byte) ([]byte, error) {
	value, err := k.storage.Get(key)
	if err == nil && value != nil {
		return value, nil
	}
	if err != nil && !errors.Is(err, storage.ErrKeyNotFound) {
		return nil, err
	}
	return k.getViaCurrentPointer(key)
}

// getViaCurrentPointer 是 Get 的版本化回退路径：读 :current 指针 → 取指针指向
// 的版本键 → 拆出该版本的 payload。指针损坏、指针指向的版本键缺失（孤儿指针，
// 理论上不应发生，见 temporal 包关于崩溃安全写序的说明）均按未命中处理，不
// 当作故障向上抛——GET 对"这个 key 从未被写过"与"这个 key 的时态记录内部
// 不一致"两种情形，从客户端视角看应该是同一种可观察结果（NotFound），后一种
// 情形的诊断应走 REPLAY_FINGERPRINT 对账，不是让普通 GET 报错。
func (k *KVServer) getViaCurrentPointer(key []byte) ([]byte, error) {
	curRaw, err := k.storage.Get([]byte(temporal.CurrentStorageKey(string(key))))
	if err != nil {
		return nil, err
	}
	cur, ok := temporal.DecodeCurrentValue(curRaw)
	if !ok {
		return nil, storage.ErrKeyNotFound
	}
	verRaw, err := k.storage.Get([]byte(temporal.VersionStorageKey(string(key), cur.Seq)))
	if err != nil {
		return nil, err
	}
	// DecodeVersionRecord（不是 DecodeVersionValue）：这个版本键可能是 M0
	// 旧格式，也可能是 M2 起带操作元数据信封的新格式（见 internal/temporal
	// 包关于 envelopeMarkerBit 的判据文档），GET 的透明回退路径必须两种都
	// 认得，否则新格式记录的 payload 会被误读成信封内部字节。
	rec, ok := temporal.DecodeVersionRecord(verRaw)
	if !ok {
		return nil, storage.ErrKeyNotFound
	}
	return rec.Payload, nil
}

// maxScanResults 限制单次扫描返回条目数，防止无谓词大范围扫描撑爆内存。
const maxScanResults = 10000

// Scan 在 [start,end] 闭区间扫描全部数据（内存表 + 已落盘的 SSTable），对满足谓词的
// 条目收集 key/value 拷贝后返回（只回传命中切片）。底层切片归存储层所有，故必须拷贝。
//
// limit 为本次最多返回的条目数，<=0 取默认上限 maxScanResults。它必须一路传到扫描里：
// 按游标分批取数时，limit 必须下传；否则每次都物化到默认上限，造成多余扫描。
func (k *KVServer) Scan(start, end []byte, pred predicate.Predicate, limit int) []proto.ScanEntry {
	out, err := k.ScanChecked(start, end, pred, limit)
	if err != nil {
		slog.Error("scan failed", "error", err)
	}
	return out
}

// ScanChecked 仅在所有已消费行读取成功后返回结果。协议层不能把故障
// 之前读到的前缀当成完整的一页。
func (k *KVServer) ScanChecked(start, end []byte, pred predicate.Predicate, limit int) ([]proto.ScanEntry, error) {
	if limit <= 0 || limit > maxScanResults {
		limit = maxScanResults
	}
	out := make([]proto.ScanEntry, 0)
	err := k.storage.ScanRangeChecked(start, end, func(key, value []byte) bool {
		// 时态内核内部键（版本键 "key:vSEQ"、当前指针键 "key:current"）对业务 SCAN
		// 不可见——SCAN 面向"一个逻辑键一行"的既有契约，这两类键是 PUT_VERSIONED
		// 私有的记账结构，泄漏出去会让调用方看到同一条逻辑记录裂成多条不相关的
		// "key"。过滤必须在这个回调里做（而不是在收集到 out 之后再筛），否则一段
		// 恰好夹杂大量内部键的范围会在触发 limit 截断时不公平地挤占真实业务条目
		// 的名额。M0 刻意选择"隐藏"而非"解析出当前值当作这一行"：后者需要把
		// [start,end] 往指针键的后缀范围外扩才能不漏掉边界上的 :current，属于
		// SCAN 语义的后续重新设计（M1+），M0 先保持零回归+零内部键泄漏这个更
		// 保守、更容易验证正确性的立场。
		if _, _, ok := temporal.ParseVersionStorageKey(string(key)); ok {
			return true
		}
		if temporal.IsCurrentStorageKey(string(key)) {
			return true
		}
		if !pred.Eval(value) {
			return true
		}
		out = append(out, proto.ScanEntry{
			Key:   bytes.Clone(key),
			Value: bytes.Clone(value),
		})
		if len(out) >= limit {
			if limit == maxScanResults {
				slog.Warn("scan truncated at result limit", "limit", limit)
			}
			return false
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ScanRaw 按 [start,end] 闭区间原样扫描底层存储，不做 Scan 那样的内部键过滤——
// 专供时态内核自身读取版本键/current 指针使用（TemporalStore 的
// ListVersions/GetAsOf/ReplayFingerprint），与面向业务 SCAN 协议的 Scan
// （过滤内部键，见其注释）刻意区分，不合并成一个带开关的方法：调用方是谁、
// 该不该看见内部键，在类型签名上就该是两个不同的方法，不是一个隐藏参数。
func (k *KVServer) ScanRaw(start, end []byte) []proto.ScanEntry {
	out, err := collectRaw(k, start, end)
	if err != nil {
		slog.Error("raw scan failed", "error", err)
	}
	return out
}

// ScanRawEach 在同一个存储视图上按物理键字节序升序扫描，回调中借用的字节不能被修改或保留。
// 若返回错误，调用者必须丢弃已经收到的前缀。
func (k *KVServer) ScanRawEach(start, end []byte, visit func([]byte, []byte) bool) error {
	return k.storage.ScanRangeChecked(start, end, visit)
}

// ScanRawSeek 允许在当前扫描视图内前进到下一个相关键区间。
func (k *KVServer) ScanRawSeek(start, end []byte, visit func([]byte, []byte) ([]byte, bool)) error {
	return k.storage.ScanRangeSeek(start, end, visit)
}

/* Put 直接写入存储（仅用于测试，生产环境应通过 Raft 写入）
func (k *KVServer) Put(key []byte, value []byte) error {
	return k.storage.Put(key, value)
}
*/

/* Delete 直接删除存储中的值（仅用于测试，生产环境应通过 Raft 写入）
func (k *KVServer) Delete(key []byte) error {
	return k.storage.Delete(key)
}
*/

// Raft 获取 Raft 实例
func (k *KVServer) Raft() *raft.Raft {
	return k.raft
}

// AppendEntry 通过 Raft 追加日志
func (k *KVServer) AppendEntry(cmd Command) (int, error) {
	cmdBytes, err := EncodeCommand(cmd)
	if err != nil {
		return -1, err
	}
	index, err := k.raft.AppendEntry(cmdBytes)
	if err != nil {
		return -1, err
	}
	return index, nil
}

// WaitForCommit 等待日志被提交
func (k *KVServer) WaitForCommit(index int) error {
	// 检查当前提交索引
	k.raft.WaitCommitIndex(index)
	return nil

}

// WaitUntilReady 在单节点集群下阻塞直到本节点成为 Leader，避免客户端端口已开放
// 但 Raft 尚未选主时写请求被拒（AppendEntry 返回 not leader，见 #86）。
// 单节点选主必达且很快，故无需超时。多节点集群直接返回不阻塞：Follower 永远不会
// 成为 Leader，且其端口需立即开放以提供本地读；多节点选主窗口内的写失败需由客户端
// 重试关闭，超出本修复范围。
func (k *KVServer) WaitUntilReady() {
	if k.raft == nil {
		return // standalone：无选主，端口可立即开放
	}
	if len(config.G.Peers) != 1 {
		return
	}
	slog.Info("single-node: waiting for leader before serving clients")
	for {
		if state, _ := k.raft.State(); state == raft.Leader {
			slog.Info("leader ready, opening client port")
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// EncodeCommand 编码命令为 JSON
func EncodeCommand(cmd Command) ([]byte, error) {
	return json.Marshal(cmd)
}

// Derived looks up an optional digest-checked compaction result.
func (k *KVServer) Derived(id [32]byte) ([]byte, bool) { return k.storage.Derived(id) }

// LookupTerms reads one pinned physical view of the configured projection.
func (k *KVServer) LookupTerms(ctx context.Context, revision string, terms ...string) ([]storage.LogEntry, storage.ProbeStats, error) {
	return k.storage.LookupTerms(ctx, revision, terms...)
}

// TrackTerms retains a caller-owned prefix for repeated queries.
func (k *KVServer) TrackTerms(revision string, terms ...string) *storage.TermCursor {
	return k.storage.TrackTerms(revision, terms...)
}
