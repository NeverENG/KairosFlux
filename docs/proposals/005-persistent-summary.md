# KFP 005 · 持久化区间摘要与 SST 合并

实验性嵌入式接口，承接 [KFP 004](004-evidence-snapshots.md)。本文更新其中有关重启后需要重新 Build 的限制。

## 一次写入，两条恢复路径

假设某个规则要识别“出现 A，随后出现 B”。左边区间只出现 A，右边只出现 B。两边单独从初始状态求值都为假，直接合并真假值会丢失跨区间的匹配。持久化时必须保留每个可能入口状态的转移，以及它在区间内消费的位置。

另一个约束是 SST 的物理键序与事件的业务顺序相互独立。两个时间区间可能交错分布在多张 SST 上，SST 层级也不表示业务时间。KairosFlux 先在固定快照上按业务顺序生成区间摘要，再把**可合并的次序显式写入键**。归并流只需要识别这些记录。

```text
Snapshot + Definition → Profile.Index
                            │ Save
                            ├── checkpoint    绑定证据、规则与预期指纹
                            └── ordered leaves
                                    │ WAL → MemTable → L0
                                    │ merge iterator
                                    ├── L1.sst          保留叶记录
                                    └── L1.sst.derived  可重建的组合结果
```

### 使用

以下代码假定 db 是嵌入式 Engine，snap 已通过 evidence.Capture 或 Open 校验。调用方保存 snapshotID 和 checkpointID，并在重启后用同一规则版本恢复。

```go
index, err := profile.Build(snap, def, 64)
if err != nil { return err }
snapshotID := snap.ID()
checkpointID, err := index.Save(ctx, db)
if err != nil { return err }

// 重启后
pinned, err := evidence.Open(ctx, db, snapshotID)
if err != nil { return err }
restored, stats, err := profile.Restore(ctx, db, checkpointID, pinned, def)
if err != nil { return err }

next, report, err := restored.Refresh(revisedSnapshot)
if err != nil { return err }
```

stats.LeafReads 统计读取的持久化叶摘要数量，stats.DerivedHits 统计用组合结果替代一组叶摘要的次数。两者都不含快照、检查点和索引的读取成本。Refresh 产生新内存索引，需要再次调用 Save 才会持久化修订。调用方负责更换解码器时更新 Revision。

## 合成的正确性条件

**转移代数**。每条路径的长度表示前进的状态数，路径内容是从零开始的局部行号。对入口 j，取左区间路径 L，再取右区间入口 j + len(L) 的路径 R。将 R 的行号加上左区间行数后拼接。这个运算满足结合律，保留先后顺序。Profile 为确定匹配和可能匹配各提供一路路径。存储内核不解释两路各自的语义。

**两种指纹**。一组最多 16 个叶摘要。每个叶的规范编码包含行数和所有入口路径。按顺序连接叶摘要的定长十六进制 SHA-256，再计算 SHA-256，得到系列 ID。键采用 `kf:fold:v1:<series>:<ordinal>:<count>`，序号和总数用固定宽度十六进制编码。检查点另存由内存 Summary.Then 预测的完整转移指纹。不同分块只要生成完全相同的转移字节，就可以共享组合结果。相同的最终真假值不足以共享。

**证据绑定**。检查点按快照的规范引用顺序保存规范化事件，绑定快照 ID、规则版本、步骤、块大小和有序区间描述。先写叶记录，最后写 `kf:profile:v1:<checkpointID>`。沿用版本 1 的只创建写入和精确校验。恢复时按快照重新绑定引用，按业务顺序重建分组，在当前覆盖声明下解释见证。组合结果不携带原实体、业务名称或可直接引用的旧证明。

**合并边界**。storage.Collector 每次合并创建一个实例，接收 K 路归并完成冲突消解后的数据，包括墓碑。service 注入 fold.Stream。它只处理约定命名空间内的版本 1，逐条验证信封、转移形状、连续序号和系列指纹。缺叶、截断、墓碑或跨层分散都可能使一组没有输出。即使只有部分叶进入当次合并，也永远保留底层的有效原始记录。不同层的叶可以通过点查组成完整区间。

## 文件与故障边界

- SST 主文件、块索引、Bloom、Footer 和 WAL 编码保持兼容。L0 不写伴随文件。合并时按需创建同目录临时文件，主表同步成功后发布伴随文件，再发布表元数据。回收原 SST 时一并删除对应伴随文件。
- 伴随文件由结果字节、按摘要排序的定长目录和尾部组成。每个目录项含 32 字节指纹、8 字节偏移、4 字节长度。尾部含项数和 KFD1 标识。查找对每个候选文件做二分，检查偏移边界、1 MiB 单项上限和负载指纹。写入期间的目录内存与合成结果数量成正比。
- 临时文件失败、伴随文件缺失、损坏或并发回收均按未命中处理。回退会精确读取叶并重新校验组合指纹。没有可验证组合且叶读取失败时直接返回错误。可以从仍然可用的原始快照显式 Build。命中组合不会额外审计每个叶的健康状态。
- 使用可信本地归档并保留上述两个键前缀。检查点含规范化业务事件，沿用证据归档的权限边界。没有自动回收未引用检查点、孤立叶或崩溃留下的临时文件。

## 当前取舍与复验

恢复不会调用业务 Decode，但仍要打开完整快照、加载规范化事件并排序。恢复后的一个摘要块可以覆盖原来的多个叶，后续局部修改可能重算更大范围。保存时同时限制叶数和行数，反复保存恢复后每个块仍至多覆盖原配置块大小的 16 倍。重新保存的物理分块可能改变检查点 ID。

这套代数适用于每消费一个位置前进一个状态的有序匹配。其他算子可以实现独立的 Collector。Compaction 不调用模型，也不会自动推断原始业务键的含义。

| 实验 | 预期结果 |
| --- | --- |
| 三个单行块分布在两张 L0，尚未合并 | 读取 3 个叶 |
| 合到 L1 并执行检查点，随后重启 | 两次恢复各命中 1 个组合，读取 0 个叶 |
| 截断伴随文件再恢复 | 读取 3 个叶，完整见证与合并前一致 |
| 将 B 修订为 X，保留一个未知事件 | 仅解码 1 条，结论从 True 变为 Unknown |
| 多次恢复、多组、多入口路径 | 每个入口的路径与直接 Summarize 相等 |

```sh
go test ./service -run TestPersistentSummaryCompaction -v
go test ./profile -run TestCheckpointRoundTrips
go test ./storage -run TestDerivedIndexAndRetirement
go test ./internal/fold
```
