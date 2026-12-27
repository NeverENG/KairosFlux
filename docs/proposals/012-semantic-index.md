# KFP 012 · 随 LSM 维护的语义索引

实验性嵌入式 Go API，承接 [KFP 009](009-semantic-discovery.md) 和 [KFP 011](011-ontology-investigation.md)。索引用于缩小原始证据的检索范围，命中不等于业务结论。

## 1. 按记录写入，按位列读取

`storage.Projection` 把一个物理键值对映射成若干确定性词项。引擎只认识词项、投影版本和可选的可见性指针。上层 `semantic.Index` 复用 Model.Decode，把实体族、路径与标量组合、匿名标量编成长度分隔的词项。一个引擎实例可以启用一份投影，默认关闭。解码器须支持并发，修改解码语义时必须改变 Revision。

| 阶段 | 行为 |
| --- | --- |
| Put、Delete、WAL 重放 | 在同一内存表中替换 128 位行签名。删除写入零签名。解码失败的记录保留为候选 |
| Flush | 复用 dirty 表的签名。每 64 行一个数据块，最多 64 个块组成一组，按位转置后写入同名 .terms 文件 |
| Compaction | 对归并去重后的输出流生成位列，包含零签名的墓碑。合并表继承最新输入的逻辑顺序 |
| 重启 | 直接读取原有文件。投影版本变化、位列缺失或校验失败时，对受影响的组流式重新投影 |
| 回收 | 主表退役时一并清理伴随文件。读取已持有主表句柄，可在伴随文件消失时回退 |

一个词项从 SHA-256 摘要取五个位置。每组内每列按块存储 64 位行掩码，末组只写实际块数。每列的 CRC 绑定文件名、投影版本、列偏移和位图。满组每 4096 条物理记录使用 66048 字节。校验用于检测意外损坏。索引文件写入临时文件并同步，原子改名后再发布主表元数据，失败时主表仍可用。

## 2. 如何避免旧记录重新出现

行级求交要求同一条记录同时满足所有签名位。同一块中一条记录含 blue、另一条含 rare，无法直接构成命中。哈希碰撞仍可能产生候选，最终以原文精确比较。

另一个问题是覆盖写。若旧表的 x 命中，新表的 x 已改值，新表对原条件的掩码可能全零。查询沿旧到新的顺序保留候选键，根据新表的最小键和每块末键定位可能遮蔽它们的块。这些块即使没有候选也要检查。内存表按 dirty、active 顺序覆盖。

版本化数据额外在同一读视图内批量查找 :current，核对序号与载荷摘要，排除历史版本以及尚未发布的版本。ProbeStats 单独报告候选块、遮蔽块、指针块、索引读取字节和精确核验行数。遮蔽块包含在候选阶段读取数中。指针阶段可能再次读取同一块。

## 3. 以证据切片接入调查

以下片段假设已有 ctx、数据目录 dir 和独立归档 archive，所在函数返回 error。端点所属的 source 与记录写入者分开命名。

```go
idx, err := semantic.KV().Index("profiles")
if err != nil {
    return err
}
db, err := kf.NewEmbedded(kf.Options{DataDir: dir, Projection: idx.Projection()})
if err != nil {
    return err
}
defer db.Close()

watch, err := idx.Watch(db, semantic.Filter{
    Template: "profile/*",
    Contains: []string{"M500001"},
    Equal: map[string]string{"value/region": "east"},
})
if err != nil {
    return err
}
source, stats, err := watch.Read(ctx, "cut-1")
if err != nil {
    return err
}
snap, err := evidence.Capture(ctx, archive, evidence.Scope{Name: "east", Until: 100}, source)
if err != nil {
    return err
}
fmt.Println(snap.ID(), stats)
return nil
```

单次查询可用 Index.Select。Watch.Read 是主动拉取。修订之后再次读取，向 Snapshot.Advance 提供新切片，使用 Snapshot.Diff 查看增加、撤销和替换。位置由来源适配器声明。筛选结果始终标记为不完整，空结果不能证明整个源不存在匹配。跨源结论仍受原有验证规则约束。Discover 和 Belief 对既有快照的全量构建不会自动改写成实时查询。

## 4. 重用条件与成本边界

一个 Watch 绑定一个引擎和固定条件。只缓存不可变表阶段的候选和指针，分别按约 4 MiB 的键值及条目估算控制保留量。新增表继续覆盖旧候选，新指针键没有历史缓存时重新核对旧表。对小结果额外保留一份独立副本，键值与条目合计估算不超过 1 MiB。引擎在固定读视图时记录内存写入代次和不可变表清单的身份。两者均未改变时，游标可直接复制已验证结果，包含空集。任何投影写入、删除、刷盘完成或表清单变化都会阻止直接复用，此时叠加当前内存表并复核候选。合并、回收或元数据重载破坏表前缀时重新扫描。游标不持有文件句柄，丢弃后可重新查询。

当前内存侧仍遍历 active 和 dirty，读取视图建立时要等待文件回收锁。大结果集会物化候选与返回行。签名过密时过滤收益会下降，额外的索引内存未计入原始写入字节信用。归档、WAL 及现有 SST 主文件格式不变。

## 5. 复现

```sh
go test ./storage -run 'TestTerm|TestProbe|TestProjection|TestMergeCannot|TestAutomaticProjection|TestDisjoint'
go test ./semantic -run 'TestSemanticBlockPruning|TestIndexEvidenceAndReplay' -v
go test ./semantic -run '^$' -bench '^BenchmarkSemanticMillion$' -benchmem -benchtime=1x -v
```

[百万行基准](../../semantic/index_bench_test.go) 使用临时 SSTable，每个逻辑键一个版本和一个指针，无并发修订。先核对全量解码结果，再执行选择性查询和预热后的相同查询。建表不计入读耗时。该实验不测 WAL 吞吐、网络延迟或高并发尾延迟。

## 6. A2A 刷新

[selection.Skill](../../skills/selection/selection.go) 把服务端预先批准的一条 Watch、独立归档、Scope 和行数上限绑定为一个技能。通过现有 a2a.NewHandler 显式注册。请求方调用 selection.Refresh，传入预期来源与范围，只接收归档引用，再从获准访问的归档核对清单。部署方负责鉴权和传输。

同一技能串行发布。首次调用使用 Capture，随后用 Advance 复用未修订的证据。游标表示筛选结果的内容摘要。超出行数限制时不会发布新清单，原有快照仍可复验。行数限制在查询完成之后执行，不能作为搜索内存上限。Scope 标识调用方选定的业务范围，过滤器不会自动执行时间裁剪。见 [本地 HTTP 联测](../../skills/selection/selection_test.go)。
