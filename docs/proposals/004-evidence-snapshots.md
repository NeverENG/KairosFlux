# KFP 004 · 可复现的跨源快照和可修订的画像

状态为实验性嵌入式 API。延续 [KFP 003](003-evidence-and-profiles.md) 的有序子序列语义。

一个因子先出现信号 A，随后满足条件 B。行情源修订了一条观测，研究 Agent 需要知道旧报告还能不能引用、今天算出来的结论有没有变化、哪些计算值得重做。三个问题需要三种不同的判断。

## 1  固定一次实际读取

假设行情源在分区 3 的偏移 981，公告源的导出批次为 74。两者可以包含同名键、相同序号，甚至相同字节。一次读取的身份由下列内容确定。

| 层级 | 固定的内容 | 约束 |
|---|---|---|
| Scope | 选择契约名称、半开业务窗口 | 名称需包含数据集、筛选规则及其版本 |
| Cut | 源名称、原生位置、完整性声明 | 每个预期源必须显式出现，位置只比较是否相等 |
| Ref | 源、逻辑事件键、键内序号、负载 SHA-256 | 每源每键至多一个版本，键代表事件 |
| Snapshot | 格式版本和上述有序清单的 SHA-256 | 相同清单与传入顺序无关，改变覆盖声明会改变 ID |

源适配器在自己的事务快照、导出批次或日志边界下列举引用，并保证位置与清单相符。无稳定边界的源应标注不完整。内核校验精确版本和内容，无法自行证明源没有漏报，也不能从两个位置推断全局事务或因果一致性。若 B 引用尚未被选入的 A，应由适配器补齐依赖或降低覆盖声明。首次捕获的预期源集合由调用方负责。

版本序号只在源和键内有意义。回填的业务时间可以更早。更新源实例、重置序号时需要更换源身份。引用中的 Source 标识数据源，和写入记录中标识写入者的 Source 含义不同。

## 2  从写入到恢复

1. `evidence.Capture` 复制并排序清单，通过 `Reader.GetVersion` 对每个引用检查键、序号、实际负载和已有的持久化摘要。即使两个源提供相同摘要，仍分别校验。
2. 以 `kf:evidence:v1:block:<hash>` 为逻辑键保存负载。以 `PutVersionedIf` 期望序号 0 创建，已存在时精确校验版本 1。跨快照共享相同字节。
3. 最后以 `kf:evidence:v1:manifest:<id>` 写清单。调用方持久保存返回的 ID。没有可变的 latest 指针参与回放。
4. 单机引擎沿用 WAL、MemTable、Flush 和 Compaction。版本记录先于 current 写入，打开快照只依赖版本记录。物理 SST 重排不影响清单身份。中途失败可能留下孤立块，最后一次写入报错也可能已有可读清单，可按原输入重试。
5. `evidence.Open` 校验 ID、规范编码和每个唯一块，再返回内存快照。丢失、损坏或错配直接报错。上游声明不完整可以产生 Unknown，存储损坏不能降级成 Unknown。

归档含原始负载，建议使用有独立权限的专用本地引擎。前缀是约定，普通写接口没有强制隔离。摘要校验不能认证来源。当前没有自动回收、自动发现清单、跨进程快照锁或独立加密机制。

### 从独立 Agent 的快照组合证据

调用方通过 `selection.Refresh` 分别取回已校验的浏览与订单快照后，可用 `evidence.Join(ctx, archive, browse, orders)` 把两个来源固定到同一份本地清单，再交给 `profile.Build` 或 `Tracker.Refresh`。只需要已打开的快照和可写的目标归档。使用前应核对预期来源集合并确认允许将原始负载保存到目标归档。调用失败时保留上一版，不能把没有响应的来源当作空切片。

Join 要求各输入使用完全相同的 Scope，拒绝同名来源，保留每个源的位置与完整性。即便两个源都使用 `event:1`，每条引用仍可通过来源独立解析。各源可能在不同时间取样，调用方负责选择可共同解释的版本。Join 不推断实体身份，也不保证跨库事务一致性。每次组合会核对全部引用。只有后续画像和依赖刷新按差异计算。见[双 Agent 画像联测](../../skills/selection/profile_test.go)。

## 3  修订如何传播

下面的 Go 片段假定 archive 是嵌入式引擎，quotes 和 notices 是适配器提供的 evidence.Source，def 是确定性的 profile.Definition。

```go
scope := evidence.Scope{Name: "signal/v1", From: start, Until: end}
before, err := evidence.Capture(ctx, archive, scope, quotes, notices)
if err != nil { return err }
index, err := profile.Build(before, def, 64)
if err != nil { return err }

// 传入完整的新清单。原来存在、现在缺席的键表示撤回。
after, err := before.Advance(ctx, archive, revisedQuotes, notices)
if err != nil { return err }
next, report, err := index.Refresh(after)
if err != nil { return err }

answer := next.Result(group)
impact, touched := report.Groups[group]
```

`Snapshot.Diff` 归并两个清单，生成新增、撤回、替换和位置、覆盖变化。窗口或源集合变化要求重新 Build。同源同键同序号出现不同摘要会拒绝比较。Advance 只向上游取新增或更换的引用，仍检查目标归档中的内容。一个离线源可以沿用老位置和引用，不能据此声称获得了最新数据。

profile 的解码器接收负载字节。异构源可在负载中带类型和 schema 版本。改变解码、分组或规则时需更换 Definition.Revision 并重新 Build。业务顺序按 At、Order 排列，组内并列且无法消歧时拒绝求值。旧版单源 Load 只接受未限定 Source 的引用。

| 变化 | 旧证明 | 计算处理 |
|---|---|---|
| 只有源位置变化 | 继续成立 | 共享已有分组 |
| 插入更早的匹配事件 | 原正向见证仍在时继续成立 | 最早见证可能变化，平移后缀摘要 |
| 见证被新版本替换，动作不变 | 旧版本引用失效 | 可复用转移，重绑新见证 |
| 事件迁移到另一组 | 评估移出和移入两组 | 窗口外的事件不参与匹配 |
| 完整性从真变为假 | 负向证明失去前提 | 复用动作摘要，False 转为 Unknown |

Report.Groups 只枚举受影响的已知分组。正向证明只依赖完整的确定匹配路径。对 False 和 Unknown，任何组内输入或整体覆盖变化都会保守地标记旧证明失效。ValueChanged 比较三值结果，WitnessChanged 比较确定和可能路径。所有源 Complete 的合取决定覆盖，Report.CoverageChanged 还适用于从未出现的空组，订阅这类结果的调用方应重新查询。旧快照上的答案始终保留其历史含义。

## 4  哪些摘要可以跨快照复用

在规则固定的条件下，每个入口状态的转移和相对见证只依赖连续的 (Kind, Unknown) 序列。用旧块首事件的源和键在新业务顺序中定位候选，逐项确认动作相等后，平移所有入口状态的两条见证路径，再从新计划解析引用。未覆盖的间隙重新计算。最后按顺序合成，公开的 Summary.Then 仍拒绝跨计划拼接。

这个条件只适用于当前有序子序列算子。引入持续时间、数值阈值或跨行算子时，必须重新定义转移依赖，不能直接复用此判据。

在 TestLocalizedRevision 中，4,096 条记录按 64 条分块，中间一条 A 修订为 B。只解码 1 条，复用 4,032 条对应的转移，重算 64 条，结论从 False 变为 True。这里计量的是摘要工作量。清单仍需遍历，Open 会加载全部唯一负载，更新会遍历事件并重排受影响组。摘要驻留内存，重启需要 Build。持续插入还可能产生小块。不能从这个例子推出端到端加速比。

下一步可以按源和键范围对清单分页，通过页摘要跳过未变分区，并在同一快照 ID 和规则版本下持久化转移。先测量大量小修订时的归档读取量、分组排序成本和块碎片率，再决定是否把相关数据下推到 SST。

## 5  复验

```sh
go test ./evidence ./profile
go test ./profile -run TestLocalizedRevision -v
go test ./service -run TestSnapshotAcrossCheckpointAndCompaction
go test -race ./evidence ./profile ./service
```

随机测试用固定种子连续修订 500 轮，每轮对三个组独立全量回放并比较完整结果。存储测试让前两份快照经过 L1 合并和检查点，第三份走 WAL 恢复，重启后逐一按 ID 校验。
