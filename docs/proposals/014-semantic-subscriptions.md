# KFP 014 · 语义订阅与身份重新调查

2026-12-28 · 单机版本化引擎，已通过合成数据与回环 A2A 联调。

本文保留初版静态成员、当前集合模式的测量结果。动态成员、逐版追赶和按绑定复核见 [KFP 015](015-cognitive-index.md)。

一条未登记过的订单写入后，提醒 Agent 应该知道付款人是谁。如果账务系统随后更正了归属，即使订单没有再次写入，提醒 Agent 也应该知道旧证明失效了。为此，订阅同时观察两类变化。

| 变化 | 例子 | 内核动作 |
|---|---|---|
| 事件集合 | 新订单付款、状态变成已撤销、同一订单改了账户 | 更新当前命中的证据引用，通过新旧事件组路由受影响的画像 |
| 身份依据 | 一份账务映射将账户转给另一位会员 | 对变化的来源重做候选发现与验证，再核对该角色的归属。未改写订单时复用事件索引 |

## 选择订阅语义

| 需要 | 接口 | 进度依据 |
|---|---|---|
| 已知键的每次修订都要交付 | [KFP 013](013-continuous-evolution.md) 的 Plan.Inputs | 对照每个已提交版本，缺版即停止 |
| 未知键进入或离开某个条件，关注当前归属 | Plan.Discovery | 语义查询结果和调查检查点。恢复时重选当前集合 |
| 自定义认知投影，无需画像和 Feed | [semantic.Observe](../../semantic/subscription.go) | 回调收到当前各来源的选取结果，调用方自行持久化 |

同一计划只选一种输入模式。发现模式允许合并唤醒。如果一次支付在两次索引读取之间完成又撤回，这笔支付可能从未出现在订阅结果中。已发布的变化仍然通过有序 Feed 可靠补收。需要逐笔审计的业务应保留版本历史。

## 一次性装配

[可执行示例](../../semantic/continuous_test.go)从空订单快照和没有映射的本体启动。会员与账户来自同一授权范围内的完整端点字典。先用相应 Index.Projection 打开三个业务库，再创建订阅。以下片段省略已经打开的引擎和预先授权的本地绑定。

```go
paid, err := ordersIndex.Subscribe(orders, semantic.Filter{
    Template: "txn/*",
    Equal: map[string]string{"value/state": "paid"},
}, 100)
if err != nil { return err }

ledger, err := billingIndex.Subscribe(billing, semantic.Filter{Template: "bill#*"}, 100)
if err != nil { return err }
register, err := registryIndex.Subscribe(registry, semantic.Filter{Template: "entry/*"}, 100)
if err != nil { return err }

authority := func(s semantic.Subscription) semantic.Authority {
    return semantic.Authority{
        Family: s, Role: payer, MinDistinct: 5, Budget: 4,
        Policy: belief.Policy{MinDiscovery: 5, MinValidation: 3},
    }
}
plan.Discovery = &semantic.Discovery{
    Events: []semantic.Subscription{paid},
    Authorities: []semantic.Authority{authority(ledger), authority(register)},
}
return changes.Run(ctx, feed, plan, reminders)
```

- 模板使用模型定义的实体族，KV 模型将 txn/719 解析为 txn/*。无需注册任何一笔订单或映射记录的键。筛选条件支持模板、字段相等和任意位置的词项。
- [Audience.Queries](../../profile/attribution/audience.go) 通过端点字典的模型解码器筛选会员，按角色、对象和调用方提供的稳定别名生成初始查询。别名冲突或成员超限会拒绝整组。别名会出现在 A2A 消息中，应使用允许向该消费者披露的标识。
- 初始事件快照为每个事件来源保留一个可为空的部分切片。事件解码器负责将账户标识解析为精确的账户版本，再调用 attribution.Group。原始账户值与会员编号无需相同。
- 每个输入使用独立逻辑来源名。Bindings.Studies 为每个身份来源提供可写的本地调查归档。保留历史研究供检查点与下游重放。更换租户、订阅范围、角色语义、成员名单或规则契约时使用新的 Feed。
- 只有来源方明确保证一个完整键族覆盖该角色与范围时，才能把这个族声明为 Authority。带字段过滤或任意值条件的选择不能作为完整身份依据。事件选取始终保持部分覆盖。

## 提交到修订

1. [Evolution](../../evolution/observe.go) 在写入成功后只发送来源信号。启动先注册再读。调度时同时取出已排队的来源，处理过程中到达的信号留到下一轮。写入线程不调用模型、规则或网络。
2. [Subscription](../../semantic/subscription.go) 复用语义索引的 ReadSince 和 WatchStamp。在无法复用进程内标记时核对有序引用。稳定位置由索引契约、条件和实际引用决定。超限返回错误，禁止用截断结果覆盖旧画像。
3. [Discovery.Follow](../../semantic/continuous.go) 核对每个身份来源的位置和验证策略。变化时重建该来源的候选空间，使用留出样本验证引用，再与固定端点字典联结。新字段可能产生竞争假设，所以不能只复核旧候选。缺乏支持、竞争未决或验证样本重复时保留待证义务。
4. [Feed.Evolve](../../profile/attribution/evolve.go) 把本轮事件快照与本体一起交给 Tracker.Refresh。归属变化通过原有角色路由传播，证据未变的事件无需重解码。检查点提交后由原有 A2A 通知、补收和确认链路交付。

## 身份冲突如何影响其他人

默认延续 [KFP 011](011-ontology-investigation.md) 的完整路径要求。任何双向唯一性碰撞都使该路径无法证明一对一身份。

若业务保证独立实体对可以分开裁决，可对相应来源显式设置 `PerBinding: true`。内核分别保留左、右端点的碰撞见证，检查当前主体与目标账户是否参与争议。全局概念仍保留真实基数和首个冲突。该选择保存在本体检查点中，恢复后继续生效。两种策略均需多个独立来源一致支持，不能靠多数票覆盖反例。

## 实测与复现

```sh
go test -race ./semantic -count=3 -timeout=2m -v \
  -run '^Test(DiscoverAndReattribute|AudienceBounds|ObserveMembership|CollisionScope|PendingSourceBatch)$'
```

真实单机内核、合成的 48 位会员和 48 个账户、订单库、登记库、账务库以及 HTTP 回环提醒 Agent。登记记录使用 principal 和 ref.code，账务记录使用 party 和 debit。发现过程只给出业务角色与端点族，映射字段由研究过程确定。

| 发布 | 观测结果 |
|---|---|
| 1 | 从空订单集合建立归属，缺少付款证据时为未知 |
| 2 | 新订单命中，付款人 M0 成立。解码 1 条，重算 1 条，复用 47 条。其他键族中相同正文未进入画像 |
| 3–4 | 账务库先改一条记录，产生短暂逆向碰撞。严格模式撤回 48 份证明，按实体校验撤回 2 份。交换完成后核对全部会员，2 人冲突、46 人仍获佐证 |
| 5–6 | 登记库完成相同交换。M0 回到未知，M1 获得原订单证明。订单解码次数为 0 |
| 7–8 | 停止运行器后将原订单改为撤销。重启后 M1 的旧证明撤回，随后未登记的新订单重新命中 |
| 9–10 | 移除一条账务记录的必要字段，整条关系无法验证，48 份证明退回待证。恢复字段后自动重新调查并恢复 |

**范围与代价**。按实体校验减少了误伤，但角色证据统一换版仍需复查 48 个对象，证明标识也可能变化。单个键族的发现上限控制返回行数，不保证固定内存。当前观察固定端点字典与授权角色，尚不自动扩大会员范围。各库没有跨源事务时钟。操作错误、来源超限等会停止运行器，最后发布的结果只能代表旧检查点，应监控 Run 返回值与消费进度。上述联调验证正确性，未测生产规模吞吐。
