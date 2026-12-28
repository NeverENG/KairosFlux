# KFP 017 · Workplace 原生语义索引

2026-12-28 · 单机嵌入式实现。沿用 [KFP 016](016-workplace.md) 的物理键，多个用户空间共享一个版本引擎和一份投影。索引、快照和依赖传播分别回答三个问题。

1. 哪些当前版本属于这个空间和来源？
2. 哪些证据变化足以改变实体结构或候选关系？
3. 哪些规则实际读取过这些变化？

## 接入

在打开引擎前声明来源。空间由用户按需创建。以下示例只监听一个已存在的空间，使用调用方提供的 ctx、dir、name 和接收更新的 accept 回调。

```go
func follow(ctx context.Context, dir, name string,
    accept func(context.Context, workplace.Update) error) error {
    idx, err := workplace.NewIndex(semantic.KV(), "measurements", "devices")
    if err != nil { return err }
    db, err := kf.Open(kf.Options{DataDir: dir, Projection: idx.Projection()})
    if err != nil { return err }
    defer db.Close()
    w, err := workplace.Open(ctx, db, name)
    if err != nil { return err }
    return idx.Follow(ctx, w, workplace.Plan{
        Scope: evidence.Scope{Name: "telemetry", Until: 100},
        Domain: "measurements", References: []string{"devices"},
        Limit: 4096, MinDistinct: 3,
    }, accept)
}
```

kf 是根包别名。长期运行的进程应复用同一引擎。Scope 固定选择契约与区间，来源适配器负责数据范围。Limit 是每个来源的当前行数上限，超限终止本次观察，禁止发布截断结果。无需预列键族、字段或具体的业务键。

| 接口 | 用途 |
|---|---|
| [Index.Bind](../../workplace/index.go) | 绑定一个空间和来源。写入仍可通过原有 w.Source 执行 |
| Select / Watch | 精确查询，或复用同一查询的已验证结果 |
| Subscribe / SubscribeAll | 观察条件集合，或有上限地发现未知键族 |
| [Index.Follow](../../workplace/follow.go) | 在单个空间内观察多个来源，交付快照、差量、结构目录、规则图及传播报告 |
| [ReadEntity / ReadCandidate](../../semantic/catalog_projection.go) | 在 dependency.Rule 中读取语义对象，缺失也计入依赖 |

## 从物理键到语义对象

**引擎层**只认识固定宽度的键前缀。[Projection.PartitionBytes](../../storage/term_index.go) 为零时沿用原有查询协议。启用后首个查询参数必须是完整前缀，后面至少有一个词项。版本键及其当前版本指针必须属于同一分区。分区宽度、布局版本、来源集合和模型版本共同约束索引修订。

**写入与合并**沿用既有的 128 位行签名和列式条带。写入将分区加入行签名，MemTable 从跳表下界开始读取，到分区末尾停止。SSTable 先排除不相交的文件，按块末键二分定位可能相交的区间，再读取对应条带。边界块、缺失索引和校验回退都先精确比对前缀，再验证可见版本和词项。Compaction 沿用已有的行与投影版本校验，安全时复用条带，否则重新生成。物理合并不产生新的业务修订。

**缓存和唤醒**采用两条独立路径。引擎在分区投影首次写入后分配 4096 个 uint64 水位，共 32 KiB，记录各桶最近写入的全局序号。即使其他分区的写入已覆盖 512 项变化记录，冷分区仍可证明自己没有变化。桶碰撞只会增加检查，未跟踪写入会使证明失效。提交信号按精确前缀分发，每种注册宽度只查一次路由表。只有提交后的当前版本可以进入结果。

**语义层**通过 [Partitions](../../semantic/partition.go) 把物理前缀还原成来源，传给解码器和 Evidence 的键都保留本地形式。既有物理键只保存来源名的摘要，因此启动时必须给出来源名集合。顺序不影响修订，变更集合需要重新打开投影。旧条带与新修订不兼容时走精确回退，后续合并逐步重建。

**认知层**通过 [Survey](../../semantic/survey.go) 保留当前快照和每个键族的字段、类型和词频。修订时减去旧贡献，再加入新贡献。相同内容的新版本仍出现在证据差量中，结构发现可以跳过解码。发现阶段跳过预留验证集。解码失败丢弃临时统计，下一次从完整快照恢复。目录按实体或关系的稳定地址投影，快照 ID 只保留在投影外层。版本读、内容读、结构读可以分别失效。

## 单机验证

合成数据运行在真实嵌入式引擎上。以下两轮共享引擎测试均开启 Go 竞态检测。物理布局会随并发顺序改变，以下数据用来解释工作量。

| 项目 | 第一轮 | 第二轮 |
|---|---:|---:|
| 并发空间数 | 16 | 16 |
| 已提交版本总数 | 2112 | 2112 |
| 刷盘字节 | 1,026,821 | 1,027,604 |
| 后台合并字节 | 547,580 | 547,342 |
| 目标查询数据块读取 / 跳过 | 6 / 55 | 6 / 55 |
| 另读的版本指针块 | 6 | 6 |
| 精确验证的行数 | 64 | 64 |

- 16 个空间各写同名的 128 个键。只在一个空间修订 64 条。目标命中 64 条，其他 15 个各命中 128 条。逐项核对来源、版本和内容摘要，关闭并重新打开引擎后再次核对。
- 同源从 24 条增至 48 条，同时改写一个键。25 个证据差量使目录从一个键族增至两个，四条规则中三条重算、一条复用。查询上限降至 47 时拒绝交付部分结果。
- 两个设备标识发生冲突又恢复。跨源候选关系依次出现、撤回、恢复，每次只执行关系读取者，另一个结构读取者复用。每轮目录与全量发现逐项相等。
- 另一组 144 条证据的实验，初始发现解码 137 条，其余为验证样本。相同内容的新版本解码 0 条，单条内容修订解码 2 条。故意触发解码失败后恢复时重新解码 137 条。该数字只计 Survey，不包含索引写入和查询验证。
- 画像联调在一个引擎上绑定五个实时来源、发布日志与收件箱。另一个空间写入相同订单键和不兼容的归属值。目标空间完成八次本地 HTTP A2A 发布，离线撤销恢复后只复核一项，复用 48 条规则。

## 复现与边界

```sh
go test -race ./storage -run '^TestPartition' -count=3
go test -race ./workplace -v -count=2
go test -race ./semantic -run '^Test(SurveyDeltas|DiscoverNewMember|DiscoverAndReattribute|UnseenOrderHistory)$' -v
go vet ./...
go test ./... -timeout=5m
```

工作空间提供逻辑隔离，底层数据库句柄仍属于可信代码。宿主负责鉴权、授权和外部传输。Follow 交付的是各源当前切片，允许合并通知，没有跨源全局时钟。若业务要求逐版追赶，使用稳定键族和 Discovery.History。默认 Follow 的统计及规则图驻留内存。设置 CatalogName 可使用 [KFP 018](018-persistent-semantic-catalog.md) 的持久目录和重启追赶。

候选关系仍需独立验证。当前实现节省了未变化证据的重复解码。快照差量仍遍历引用。KFP 018 增加了按变更词项维护的双向匹配索引。
