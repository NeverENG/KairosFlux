# KFP 016 · Workplace 是用户创建的工作空间

状态为单机嵌入式实现。入口见 [workplace](../../workplace/workplace.go)。

同一条观察可以被不同的 Agent 用于不同目标。例如，一份构建记录既可供发布团队判断版本质量，也可供研究团队分析开发节奏。两个团队可以各自维护名为 main 的分支，并给自己的分析 Agent 分配同名订阅。任何一个团队修正结论，另一个团队保留原有版本和进度。

## 各层分别回答什么问题

| 层 | 问题 | 生命周期 |
|---|---|---|
| Engine | 版本如何写入、合并、恢复 | 引擎负责 WAL 和 LSM |
| Workplace | 这次工作属于哪个空间 | 用户命名并创建，目录持久化稳定 ID |
| Source | 数据来自哪个版本流 | 空间内按源、逻辑键维护序列 |
| Scope / Snapshot | 选择哪个区间，依据哪些版本 | 一个空间可拥有多个选择和不可变快照 |
| Branch | 在哪条探索路径上修改判断 | 各空间独立发布同名分支 |
| Feed / Inbox | 哪些变化已被哪个 Agent 接收 | 发布与接收使用各自的持久化游标 |

Workplace 只依赖版本存储、Evidence 和 Evolution 接口。角色、别名、业务事件、规则和模型由应用提供。已有的 Audience、Roster、Attribution 仍可作为画像扩展使用。创建工作空间无需初始化这些模块。

## 从写入到分支

下面片段使用已打开的嵌入式引擎 db 和上下文 ctx。首次创建需要明确的用户动作。重新进入用 workplace.Open，切换时替换调用方持有的句柄。后台任务保留启动时的句柄。

```go
w, err := workplace.Create(ctx, db, "研究")
if err != nil { return err }
series, err := w.Source("measurements")
if err != nil { return err }

raw := []byte("3")
seq, ok, err := series.PutVersionedIf("x", 0, raw, 1, "instrument", 1)
if err != nil { return err }
if !ok { return errors.New("x already exists") }

snap, err := w.Capture(ctx, evidence.Scope{Name: "sample", Until: 10},
    evidence.Source{Cut: evidence.Cut{
        Name: "measurements", Position: "first",
        Refs: []evidence.Ref{evidence.Pin("x", seq, raw)},
    }})
if err != nil { return err }
_, err = branch.Create(ctx, w.Archive(), "main", "owner",
    dependency.Input{Snapshot: snap}, rules...)
return err
```

- workplace.List 读取按创建顺序排列的目录。Open 对未知名称返回 ErrNotFound。并发同名创建只有一次成功。目录是一个条件写入的版本记录，每次扩展重写当前列表，适用于少量用户空间。
- Source 在逻辑键外添加空间和源地址。Archive 使用独立地址保存内核元数据。GetVersion、CurrentVersion、条件写和 WatchVersion 遵循同一映射，使用者看到原逻辑键。
- Capture 接收本地 Scope，未指定 Reader 时按来源名打开本地版本流。显式 Reader 表示导入调用者授权的外部切片。Snapshot 的 Scope 已包含空间标识，后续派生快照直接沿用，不重复限定。
- 保存语义调查、画像、分支或消费进度时，传入同一个 w.Archive()。A2A 发布端用 w.SubscriptionID(stream, consumer) 派生路由，传给发布技能、通知目标和接收端。远端应使用发布端给出的值，本地另建同名空间会得到不同 ID。

## 边界与回归测试

命名空间防止通过这些接口误读、误写和误投。持有底层引擎的代码仍能访问物理记录。应用负责用户授权、外部来源授权和 A2A 身份认证。旧库不自动迁移，也不会自动生成默认空间。

本地 Source 支持版本访问和按键观察。Semantic Index 的全库投影仍以显式授权的独立来源引擎为边界。直接用共享引擎做全库扫描不能获得 Workplace 级过滤。后续应在索引生成、查询和缓存复用三处同时引入空间约束。

[工作空间测试](../../workplace/workplace_test.go)覆盖并发创建、同一来源的不同解释、同名分支重启恢复、同名键跨空间修订和本地版本追赶。[A2A 联调](../../semantic/continuous_test.go)覆盖跨空间通知、拉取拒绝、同名日志和收件箱隔离，以及停止后从原空间恢复并撤回旧证明。

```sh
go test -race ./workplace
go test -race ./semantic -run '^TestDiscoverNewMember$' -count=2
```
