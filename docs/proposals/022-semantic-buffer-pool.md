# KFP 022 · 有限内存下的语义页与自适应批读

2026-12-28 · [按需语义存储](021-persistent-reachability.md) · [千万词项对照](../reports/2026-12-28-semantic-buffer.md)

两个 Agent 同时调查某个实体。一个反复确认几个候选身份，另一个排查数千个可能的反例。前者需要稳定的热点延迟，后者需要并行读取陌生路径。两者可以共享已经校验的统计，但每次调查仍需明确自己依据的发布代。

## 一次调查读一代

在创建或重新打开引擎时设置 `Options.SemanticBufferBytes`。默认 16 MiB，负数关闭共享和前瞻。调用方只需提供希望核对的词项。

```go
endpoint := semantic.Endpoint{
    Family: semantic.Family{Source: "signals", Template: "key/*"},
    Path: "value",
}
counts, generation, err := index.ReadTermCounts(ctx, w, plan, endpoint, tokens)
if err != nil {
    return err
}
stats := db.SemanticBufferStats()
log.Printf("generation=%d answers=%d resident=%d loads=%d", generation, len(counts), stats.Resident, stats.Loads)
```

[Workplace](../../workplace/catalog.go) 在读屏障内解析一次目录头，固定 Survey 和 Snapshot。批次保序并保留重复项，已知列中缺失的词项返回零，未知列返回 ErrNotFound。读取者退出前等待所有子请求结束，失败时丢弃整批。长批次会延迟物理回收，调用方应设置上下文期限。底层已发出的同步 GetVersion 需自行完成。

## 页由谁持有

| 对象 | 决策依据 | 生命周期 |
| --- | --- | --- |
| 目录头、发布代、可达性 | WAL 与持久化引用图 | 每次读头，回收沿用原来的证明 |
| Survey 根、键族、六层目录、直方图 | 工作空间物理前缀、页类型、内容摘要 | 首次按需读取，重复访问晋升，受预算约束 |
| 正在修订的统计和倒排记录 | 当前调查的私有写集 | 成功封存根后释放大列展开页及可重建的倒排记录，保留关系分数 |
| 当前批次的后续路径 | 实际缺页、在途负载、剩余许可 | 仅在同一批次内提前执行 |

独立引擎拥有独立的[页池](../../internal/pagepool/pool.go)。同一个 Workplace 中跨代未变化的页拥有相同地址。新代只需加载变化的路径。不同 Workplace 即使内容相同也不共享缓存值，但共享总预算，当前没有租户配额保证。未提供页池的通用归档继续串行读取。无需迁移已有 WAL 或 SSTable。

[语义层](../../semantic/buffer.go)在缺页时校验归档地址、序号和内容摘要。叶页解码时计算总数及所有词项散列的字典序最小值和最大值。给定前缀对应连续区间，两端都落在区间内即可证明整页落在该前缀下。每次复用仍核对路径、基数与当前上限，避免把旧路径的验证结论带到新代。写者复制目录和叶内容后修改，下一次增量先按受影响词项恢复倒排记录。

LSM 合并只改变物理布局。语义回收成功后，在释放读屏障前按内容地址驱逐各类表示，并解绑尚未完成的加载。迟到的加载不能覆盖新填充。缓存热度不增加持久引用计数，重启从空池开始，维护遍历直接读归档。

## 有界执行

- 池按摘要分为 1 到 16 片。每片有试用和保护两个 LRU 队列。二次命中晋升，保护区约占上限的 75%，溢出时将最久未用页降级。只淘汰试用页，单页超过可用试用容量时直接返回给请求者。
- 同页并发缺失共享一次加载，等待者可单独取消。分片锁只覆盖元数据，最多同时执行 32 个加载。失败结果不入池。
- [执行器](../../internal/pagepool/execute.go)对少于 8 项的批次串行处理。连续两条路径发生实际缺页时尝试宽度 3，窗口中过半路径缺页时扩大到 5，否则退回串行。整个引擎最多额外执行 4 条路径，在途加载达到 8 时停止发起新前瞻。计数 Prefetched 表示提前调度的路径数，其中可能有命中。
- Resident 是缓存中的估算字节，包含解码结构、键和条目开销。独立于 Go 堆、LSM 缓存、快照、活跃查询引用、未封存写集和结果数组。Stats 逐片采样，适合观测趋势。首次大规模构建仍需要容纳输入统计。后续应测量单次超大修订的峰值并评估分段封存。

验证入口包括 [页池测试](../../internal/pagepool/pool_test.go)、[跨版本与作用域测试](../../semantic/buffer_test.go) 和 [Workplace 重启、并发与回收测试](../../workplace/checkpoint_test.go)。
