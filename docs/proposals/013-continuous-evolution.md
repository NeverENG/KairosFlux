# KFP 013 · 从版本提交到画像撤回

2026-12-28 · 单机内核已实现，跨 Agent 使用 HTTP 回环验证。

会员甲的一条付款先被撤回，随后恢复。如果下游只读取最新值，它会继续持有第一次付款的旧证明。KairosFlux 把这个问题分成两个独立的进度。源键上的序号决定哪些事实需要计算，订阅上的发布序号决定消费者还缺哪些变化。**可以合并唤醒信号，每一版仍须处理。**

## 从写入到收件箱

| 阶段 | 依据 | 故障处理 |
|---|---|---|
| [写入](../../service/temporal_store.go) | 单机版本与当前指针成功发布后唤醒该键的观察者。嵌入式与同一 Engine 的 v2 路由共享版本写入器 | 条件写失败不会唤醒。写入线程不执行规则、不等待 HTTP |
| [观察](../../evolution/observe.go) | 每个输入在一次观察中最多占一个队列位置。注册后立即检查当前头，处理期间的新提交可再排一次 | 启动重新查头，恢复无需保存内存队列 |
| [证据](../../evolution/follow.go) | 按来源和逻辑键从上次快照的固定引用走到已提交头。逐版核对键、序号和摘要，通过 Snapshot.Advance 建立新快照 | 缺版、摘要不符或来源回退时停止。旧快照保留，可用于解释历史 |
| [画像](../../profile/attribution/evolve.go) | Tracker.Refresh 更新受影响事件组，Dependency.Apply 按实际读取字段传播。Feed.Publish 通过条件追加发布检查点 | 事件快照即各输入的恢复位置。先保存检查点，后移动发布头。争用失败不会覆盖赢家 |
| [通知](../../skills/changes/notify.go) | 每个消费者有独立工作协程。发布端通过 A2A 主动发送订阅名、发布序号和检查点 ID | 不在通知中传入目的地址、原始凭据或身份记录。启动对已有发布头重新发送，失败从 100 ms 退避至最多 5 s，单次请求上限 30 s |
| [接收](../../skills/changes/inbox.go) | 从预先授权的发布端分页补收，先持久化完整批次，再逐次 ACK | 收到相同序号时核对内容。确认回包丢失可以重试。收件箱提交不代表已执行外部动作 |

一次写成功只代表该版本已提交。刷新的可见性是异步的。要判断消费进度，应比较 Feed.Head 与对应 Inbox.Head。发布序号和源版本号属于不同空间，不能直接比较。

## 启动

首次使用时准备一个已验证的身份视图、事件快照、查询与规则，调用 Tracker.Save 得到 seed。已有发布头时直接恢复其检查点，允许省略 seed。关键装配如下，完整的本地双 Agent 示例见 [TestAutonomousProfileDelivery](../../semantic/evolve_a2a_test.go) 与[初始绑定](../../semantic/evolve_test.go)。

```go
feed := attribution.Feed{Store: journal, Name: "tenant-a/main/payer-v1"}
plan := attribution.Plan{
    Seed: seed,
    Bindings: bindings,
    Rules: rules,
    Inputs: []evolution.Input{
        {Source: "payments", Key: "txn/1", Store: payments},
    },
}

// 发布端暴露每个消费者专用的读取与确认技能。
reader := feed.Bind(access, bindings, rules...)
pull, err := changes.Skill(reader, "tenant-a/reminders", 128)
if err != nil { return err }

// 接收端只向本地配置的发布者取数。
inbox := changes.Inbox{Store: local, Subscription: "tenant-a/reminders"}
wake, err := inbox.NotifySkill(pullClient, publisherURL, 128)
if err != nil { return err }

// 分别把 pull 和 wake 装到两端经过授权的 a2a.NewHandler，启动后运行。
return changes.Run(ctx, feed, plan, changes.Target{
    Subscription: inbox.Subscription, Client: notifyClient, URL: consumerURL,
    Retry: reportDeliveryError,
})
```

- 每个租户、分支和规则契约使用不同 Feed 名。每个消费者有独立订阅、服务端访问边界与收件箱。示例中 128 是单批变更上限。使用受信任的 URL、独立连接池和带认证的 HTTP 客户端。订阅名本身不提供鉴权。
- Run 会阻塞到取消或内核错误。取消后等待返回，再关闭服务和存储。网络失败仅让对应通知工作协程重试。来源缺版或规则执行失败时检查 Run 返回的错误，恢复来源后使用相同配置重新启动。监控 Retry 与订阅积压，错误回调应快速返回。
- Bindings.Events 指向可写的证据归档，留空时使用 Feed.Store。Base 和 Studies 必须保留读取权限。规则与解码函数需保持契约兼容。必须保留所有未处理的源版本、发布记录及其引用的历史证明。
- 其他业务可以直接使用 evolution.Follow，回调负责持久化接收的新快照和业务结果。初次回调包含起始快照，业务应按快照标识幂等处理。仅需感知最新状态时可使用 evolution.Observe。

## 本地复验

```sh
go test -race ./evolution -count=3
go test -race ./semantic -run '^Test(EvolvePayment|EvolveReopen|AutonomousProfileDelivery)$' -count=3 -timeout=2m -v
```

| 实验 | 断言与观察 |
|---|---|
| 同键连续写入 | 连续 32 个相同内容的版本，在第 9 版打断，从第 8 版重新追赶到 32 |
| 两个库使用相同的 event:1 | 两个写者各提交 32 次。核对全部 64 次快照差异，每次恰好推进一个来源的一个版本 |
| 付款人画像 | 登记和账务两个来源的身份研究绑定 48 个付款人。付款证明换版、撤回、恢复时每次重算 1 条规则，复用 47 条 |
| 真实关库重开 | 发布到第 2 版后停止演进，源库写入第 3、4 版，关闭全部库再重开。模拟第 3 版缺失，发布头仍停在 2。恢复后仅发布 3、4 |
| 两个 HTTP Agent | 研究端离线，提醒端继续追赶。运行器停止期间再写两次，恢复后两个收件箱各核验 20 次发布、18 次旧证明替换。两端首次成功处理的回复均人为丢弃 |

在 Apple M5 Pro 本地竞态检查的一轮中，连续 16 次源修订到在线收件箱可见共约 903 ms。计时包括连续写入和测试端每 5 ms 的观察，另一端离线。该数字是整批联调观察，不能换算为单次延迟分位数或生产吞吐。

## 范围与下一步

本轮使用合成数据和真实单机引擎。付款撤回通过一次新版本将事件从 paid 更正为 reversed。事件不再支持原结论，部分证据下结论退回未知。恢复时也替换上一版“未知”的证明。证据失效仅影响后续判断，历史解释仍可复查。

本节描述逐键模式。按语义条件发现新键及重新调查身份映射见 [KFP 014](014-semantic-subscriptions.md)。

逐键模式跟踪明确授权的版本化键与部分切片。可跟踪尚未写入的已配置键。身份本体在该计划中固定，未实现桥记录变化后的自动重新调查、动态发现新键、物理删除推断、跨源事务顺序或 Raft 跟随。每个键各自保序，独立来源交错期间可能产生中间判断。对外不可逆动作应在执行前重新验证当前证明并按业务动作去重。

规则计算已增量化。快照清单仍需遍历所选引用，发布还需保存检查点。下一轮应以宽切片、热点写入和长时间离线追赶为独立压测维度，测量每次修订的归档字节、发布积压和从提交到消费的延迟分布。
