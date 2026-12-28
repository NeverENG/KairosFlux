# KFP 018 · 持久化语义目录

2026-12-28 · 单机嵌入式实现。延续 [KFP 017](017-workplace-index.md) 的索引和数据模型。

一个采样系统通过两个标识符把读数关联到设备。第一次调查只有一个标识符可用，未达到两个独立匹配的发现门槛。进程停止后，设备来源补齐了另一个标识符。重启时，目录应记得原先的一个匹配，也应知道哪些规则关心这条关系。这样一条新证据就足以触发候选关系出现。

## 三个入口

| 入口 | 语义 | 读取成本 |
|---|---|---|
| [ReadCatalog](../../workplace/catalog.go) | 浏览最后发布的实体和候选关系，返回快照 ID 和代号。无需传入规则实现 | 当前指针及一块目录视图 |
| [OpenCatalog](../../workplace/catalog.go) | 打开已发布快照、目录、规则结果和依赖读集。需要同版本、同顺序的规则 | 校验证据、统计块和依赖图，重建派生索引 |
| [Follow](../../workplace/follow.go) | 首次建立目录，随后自动恢复、核对实时来源、追赶变化并持续观察 | 启动时还要读取当前语义索引。相同切片复用原代号 |

三者使用同一份 Plan。ReadCatalog 和 OpenCatalog 读取已发布的事实边界。如果有新数据写入而观察者尚未发布，两者会读到上一个完整版本。需要持续跟进时由宿主运行 Follow。

```go
plan := workplace.Plan{
    CatalogName: "instruments",
    Scope: evidence.Scope{Name: "window", Until: 50},
    Domain: "samples",
    References: []string{"sensors"},
    Limit: 512, MinDistinct: 2,
    Rules: rules,
}

// 发布者持有 ctx、按 KFP 017 打开的 idx 和用户创建的 w。
err := idx.Follow(ctx, w, plan, func(ctx context.Context, u workplace.Update) error {
    return onPublished(ctx, u.Generation, u.Catalog, u.Dependencies)
})
```

其他读取者可以独立调用下列接口。

```go
catalog, generation, err := idx.ReadCatalog(ctx, w, plan)
state, err := idx.OpenCatalog(ctx, w, plan)
```

空 CatalogName 保持原有内存模式。具名目录按 Workplace 隔离，同名目录绑定空间内的选择范围、来源集合、模型与投影修订、行数上限和发现门槛。完整恢复另行核对规则签名。更换契约时使用新名称。未知目录返回 ErrNotFound，损坏或契约不符会报告错误。

## 发布协议

```text
Workplace / CatalogName / Generation
  ├── Snapshot   证据清单及内容块
  ├── Survey     键族统计块地址和所有非零匹配分数
  ├── Graph      规则版本、输出、实际读集和投影摘要
  └── View       可独立浏览的实体与候选关系
```

这些记录都使用引擎现有的版本化存储，经过同一条 WAL、MemTable、SSTable 和 Compaction 路径。发布者先写入按内容寻址的不可变块，再用预期代号执行一次 PutVersionedIf 切换指针。Generation 就是这条指针的版本序号。压缩不会产生新的认知版本。

- 切换前中断，旧指针继续有效。重试可直接复用已经落盘的块。两个竞争写者只有一个能发布，另一个得到 ErrCatalogConflict，应重新打开最新代。
- 切换后才调用 accept。回调失败不会撤回已经提交的指针。重新订阅可能再次收到同一代。下游按空间、目录名和代号实现幂等。
- 原始写入和目录发布各自提交。当前集合观察允许合并通知。追赶期间拒绝缺失或退回旧版本的来源键。业务撤销应作为新的版本表达。
- 结构视图本身不包含快照 ID，由受校验的发布指针绑定。内容相同的证据修订可以沿用视图，版本依赖仍看得到这次变化。轻量读取只验证所读指针和视图，不能代替对完整证据的核验。

## 关系如何增量演进

[Survey](../../semantic/survey.go) 保存字段类型分布、有效值和词频。[检查点](../../semantic/survey_archive.go)按键族分块，保存时校验并复用未修改的块。持久状态还保留低于门槛的匹配贡献。恢复时通过词频重建正反两个方向的词项索引，无需再次解码业务数据、枚举匹配对或调用规则。

[关系维护](../../semantic/overlap.go)把一次修订归并为若干个字段和词项的最终频次。记查询侧词频为 q，目标词频为 t。

| 条件 | 对一条关系的贡献 |
|---|---|
| q 或 t 为零 | 无 |
| q 大于零且 t 等于一 | 命中数增加 q，独立匹配数增加一 |
| q 大于零且 t 大于一 | 冲突数增加 q |

每次只访问该词项另一侧的字段，减去旧贡献并加入新贡献。更新两侧时，中间状态的贡献前后抵消。输出时再按当前字段覆盖率计算缺失数和未知数，并按门槛过滤。独立匹配达到门槛仍只代表候选关系，后续确认由 Verification 和 Belief 负责。

## 实测

Apple M5 Pro，Go 1.26.12，开启竞态检测。使用真实单机引擎、32 KiB MemTable 写入预算、256 条合成采样和 2 条设备记录。两轮测试各在关库重开后测量三次，时间不含引擎启动。后台 WAL 重放或合并可能调用存储投影解码器，测试用等价的独立适配器单独统计目录回调。

| 操作 | 六次观察范围 | 指针之外的 GetVersion 调用 |
|---|---:|---:|
| ReadCatalog | 0.249–0.694 ms | 1 |
| OpenCatalog | 7.261–13.654 ms | 262–263 |

两条路径都没有调用目录业务解码器和规则 Eval，返回的目录逐项一致。以上是样例范围，不能解释为尾延迟、生产吞吐或同等工作量的加速比。

| 发布代号 | 变化 | 结果 |
|---|---|---|
| 1 | 初始仅有一个独立匹配 | 候选未出现，执行两条规则 |
| 2 | 观察者离线时修正第二个标识符 | 候选出现，重算一条，复用一条 |
| 2 | 无变化再次启动 | 保持代号，复用两条 |
| 3 | 两个设备使用同一标识符 | 撤回候选，重算一条 |
| 4 | 恢复唯一映射 | 候选重新出现，重算一条 |
| 5 | 仅版本变化，内容相同 | 证据差量一项，两条规则均复用，没有新建结构视图或重新提交键族块 |

两轮分别观测到 2,513,092 和 2,513,058 字节后台合并写入。另有独立子进程在第二代指针写入前直接退出，不执行 Close。父进程从 WAL 恢复第一代，两个写者竞争追赶，最终只有一次第二代发布。[随机频次对照](../../semantic/overlap_test.go)对 2,048 轮双侧频率变化逐轮核对全量计数。

```sh
go test -race ./workplace -run '^Test(PersistentCatalog|CatalogWAL|RelationWithdrawal)$' -count=2 -v
go test -race ./semantic -run '^Test(SurveyDeltas|IncrementalOverlap)$' -count=2 -v
go vet ./...
go test ./... -timeout=6m
```

## 后续边界

> [KFP 019](019-semantic-compaction.md) 已加入词频分片和受管目录回收。下文记录本提案落地时的边界。

完整打开仍需读取快照内容和词频。当前按键族重写变动统计块，并整体封存关系分数与依赖图。高基数键族和高扇出词项有额外内存成本。优先测量大词典分片、稀疏关系块和图节点分页。失败留下的未引用块暂未自动回收。这里验证的是单机进程退出和重启，尚未覆盖机器断电或分布式发布。
