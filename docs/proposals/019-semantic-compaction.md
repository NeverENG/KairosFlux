# KFP 019 · 语义压缩

2026-12-28 · 单机 WAL 引擎，延续 [持久化语义目录](018-persistent-semantic-catalog.md)。

一位 Agent 在第 1 代目录上创建了实验分支。随后数据经历两次修订，线上目录已到第 3 代。此时能否删除第 2 代的统计？

要分两次判断。先确定哪些代需要继续打开，再沿这些代的引用找到所有仍有用途的物理块。第 2 代独有的统计可以退出，和第 1 或第 3 代共用的统计必须留下。原始快照独立保存，仍可按 ID 取证。

## 如何使用

```go
policy := workplace.Retention{
    KeepLast: 2,
    Snapshots: []string{review.Snapshot.ID()},
    DryRun: true,
}
preview, err := w.CompactSemantic(ctx, policy)
if err != nil {
    return err
}
log.Printf("live=%d eligible=%d bytes=%d", preview.Live,
    preview.Reclaimable, preview.ReclaimableBytes)
```

确认保留策略后，可以把 `DryRun` 改为 `false` 做一次回收，也可以由调用方启动一个随进程运行的观察循环。实际执行时重新检查可达性，预览结果不会授权删除某一批旧地址。

```go
policy.DryRun = false
return w.FollowCompaction(ctx, policy, func(r workplace.CompactionReport) error {
    log.Printf("retired=%d historical gaps=%d", r.Retired, r.Unavailable)
    return nil
})
```

- 默认不启动回收。一次调用覆盖该 Workplace 的所有目录。传入零值策略会执行回收，每个目录至少留当前代。每个 Workplace 宜由一个维护者统一指定策略。
- `KeepLast` 包含当前代。`Snapshots` 只在本次调用或观察循环内生效。重启后由调用者重新提供。通过该 Workplace 归档创建的分支，其持久化 basis 自动固定相同快照的目录代。历史 basis 和创建中断留下的完整 basis 也保守保留。
- 使用 `idx.OpenCatalogGeneration(ctx, w, plan, generation)` 重新打开保留代。未发布的代返回 `ErrNotFound`，已回收的历史根返回 `ErrCatalogRetired`。扩大窗口或事后建分支不能复原已回收的历史根。`Unavailable` 记录本次策略命中但历史根缺失的代数。
- 快照仍可通过 `evidence.Open` 打开。只持有快照 ID 不会自动保留其派生目录。需要保留派生统计时应在回收前固定分支或显式传入快照 ID。

## 哪些内容能被回收

| 对象 | 处理 |
| --- | --- |
| 最新代、窗口内历史代、分支和显式指定快照对应的代 | 保留 Survey 根、键族、词频叶页和视图的并集 |
| 未引用的受管对象，包括发布失败时留下的块 | 经校验后写入删除记录 |
| Evidence、Snapshot、依赖图、Branch、历史目录指针和业务版本 | 保持原有独立寻址与生命周期 |
| 原有非受管目录、应用自行保存的 Survey | 继续读取，排除在回收范围外 |

新目录在本地引擎上把 Survey 和视图写入 Workplace 下的独立归档 `kf:managed:v1:`，目录头标注 `Managed`。旧目录下次成功发布新代时自然进入受管格式。旧二进制不认识新的归档位置和分片列，升级后不应混用旧写入者。自定义存储若未暴露本地维护能力，不能回收或读取受管目录。

## 分片为什么稳定

[高基数列](../../semantic/survey_pages.go)以词项 SHA-256 的二进制前缀递归分区。每个叶页最多容纳 128 个不同词项。小列沿用内联字段，叶页按前缀顺序记录在键族里。页内只保存精确计数，不引入近似误差。

一次计数修订只改变所属页的内容地址。替换词项可能触及两个路径，越过阈值时可以局部分裂或合并。不同列或代只要产生完全相同的页，就能共享同一份数据。恢复时检查摘要、页容量、重复词项、计数及行数约束。

页数限制只约束不同词项数量。单个超长词项、关系分数和大型键族描述仍可能很大。当前会重新遍历变更键族中的列并核对已有页。页复用减少持久化写入，CPU 和读取成本仍与该键族规模有关。

## LSM 与认知的发布顺序

1. [存储引擎](../../storage/engine.go)安装合并结果并释放文件锁，然后发出可合并的提示。[维护循环](../../workplace/compaction.go)在启动时先核对一次，随后按提示重新读取持久状态。无需额外定时器。
2. 目录读取、发布到 CAS 完成、分支 basis 写入使用同一 Workplace 的共享锁。回收取得独占锁。并发发布者仍由 CAS 决定胜者。其他 Workplace 有独立的锁。
3. [版本遍历](../../internal/maintenance/inventory.go)校验物理版本、指针目标和摘要。按范围读取分支基础、受管块和目录头。遍历保留根时不调用模型、不重建倒排表。扫描失败、当前根缺失或保留闭包不完整会在删除前退出。
4. 先回收废弃的历史根，再回收无引用的子块。[本地 WAL](../../service/archive_maintenance.go)按键加锁并复核首版内容，先删除 current 指针，再删除版本记录，同时清理进程内序号缓存。中断后可能留下没有指针的块，下轮会重新遍历。整轮允许部分完成，返回值中包含已成功处理的数量。
5. 后续正常的 LSM 合并逐步覆盖旧值。报告中的字节数只统计有效载荷，不包括版本信封、WAL、索引和墓碑，无法据此推算本轮释放的磁盘空间。

## 可复现实验

```sh
go test -count=1 -v ./semantic -run '^TestSurveyPageLocality$'
go test -count=1 -race -v ./internal/maintenance ./workplace -run 'Test(InventoryRequiresCompleteTargets|SemanticCompaction|CompactionPublicationBarrier|CatalogWAL)$'
```

| 实验 | 本次观测 |
| --- | --- |
| [内存归档，10 万个不同词项](../../semantic/survey_pages_test.go) | 1,027 页，单个计数加一复用 1,026 页，新增 1 页。删除一页后恢复报错 |
| [嵌入式 WAL 和 SSTable](../../workplace/compaction_test.go)，32 KiB 写入预算 | 1,024 条来源记录，788 条参与发现，236 条留作验证。第 1 代有分支，第 3 代为当前代。26 个受管块中保留 23 个，回收 3 个，共 2,429 字节有效载荷 |
| 重新写入已回收内容，模拟发布中断，关闭重启 | 分支可读，已退出目录代的原始快照可读，恢复结果与全量 Discover 一致，继续发布到第 5 代 |
| 两个句柄并发发布与回收 | 回收等待发布 CAS 完成。真实 L0 合并触发启动核对之后的第二次观察 |

> [KFP 020](020-incremental-semantic-storage.md) 已实现分层统计目录与热态入边传播，以下记录本提案落地时的计划。

下一步应优先测量两个成本。首先在页目录记录变更路径，让单词项修订跳过其他页的序列化。其次按合并涉及的 Workplace 和内容范围增量核对，缩短当前全量遍历持有独占锁的时间。当前观察者收到引擎级合并提示，目录数量增加时需关注无关唤醒和写入等待。尚未验证分布式回收、断电恢复或千万级工作负载。
