# KFP 011 · 从一条记录出发调查业务角色

实验性嵌入式 Go API，承接 [KFP 010](010-concept-identity-inquiry.md)。入口见 [调查器](../../semantic/investigation.go) 和 [HTTP 联测](../../semantic/investigation_test.go)。

## 1. 一个没有预设目标的问题

给定会员源中的 `m:M0`，我们能从现有证据确认它有哪些业务关系？调用方只提供源和记录键。内核从固定快照解码出会员实体族，在已授权的能力和已有认知中寻找以会员为起点的角色。也可以给出 Role 或 Target 缩小范围。

假设登记系统与账单系统都能举证会员和账户之间的 owner 关系。另一个系统只掌握付款人 payer。即使三个来源都将 M0 指向 X900，付款人证据也不能用来确认所有者。

| 对象 | 如何确定身份 | 为什么要分开 |
| --- | --- | --- |
| Predicate | 起点实体族、终点实体族、角色名 | 方向和业务含义都参与比较 |
| Capability | 角色、桥来源、范围、游标、模型版本、Study ID | 描述可以提供什么，不能充当证据 |
| Ontology | 一份端点快照上，每个角色按来源保留一个当前版本 | 同源修订替换旧观察，历史视图仍可查询 |
| Investigation | 问题、候选角色、调查步骤、调用预算 | 允许查到一半停下，稍后按缺口续查 |

## 2. 发现与授权

发布方用 `identity.Publish(ctx, study, predicate)` 生成一对技能，交给现有 `a2a.NewHandler`。每个此类服务发布一个固定 Study 的一个角色。旧的 `identity.Skill` 仍然只接受求证。

请求方使用 `identity.Discover(ctx, client, url, model, archive)`。它读取指定地址的 Agent Card，检查 describe 与 inquire 两项技能，通过同步 A2A 调用取得结构化能力声明。网络地址和归档均由本地配置，客户端拒绝重定向，不采用远端给出的接口地址。

调用方必须核准 Provider 对应的来源与角色，配置认证、截止时间及归档权限。发现只在给定地址内进行。地址可信不代表两个业务源独立，上游复制仍需单独治理。业务角色名是授权方提供的初始词汇。

## 3. 可检查的调查过程

以下片段假定已有上下文、基础快照和经授权的 Provider，所在函数返回 error。

```go
model := semantic.KV()
vocabulary, err := model.Ontology(base)
if err != nil {
    return err
}
q := semantic.Question{Source: "members", Key: "m:M0"}
plan, err := vocabulary.Plan(ctx, q, registry, billing)
if err != nil {
    return err
}
fmt.Println(plan.Steps())
report, err := plan.Run(ctx, 2)
if err != nil {
    return err
}
for _, a := range report.Attempts {
    fmt.Println(a.Domain, a.Action, a.Deferred, a.Err)
}
for _, c := range report.Conclusions {
    fmt.Println(c.Role, c.Before.State, c.After.State, c.After.Evidence)
}
return nil
```

Plan 不发出远端请求。Run 优先复用固定证据，随后检查修订、复核已有候选、探索新角色。第一次请求命中后，同一角色的后续探索会切换为求证。出现反例就暂停该角色的剩余调用，其他角色仍可继续。

预算按求证调用次数计算，失败也消耗一次。能力发现和本地复用不占此预算。单个来源失败记录在 Attempt.Err，调用方需要同时查看调查步骤和结论。没有适用能力会返回 ErrNoCapability。需要续查时，使用 report.Ontology 重新 Plan，传入下一轮获准访问的 Provider。

## 4. 数据修订与撤回

求证响应必须匹配声明的 Study ID。即使游标相同，只要归档 ID 变化，计划就会先撤下旧证据。新版本超时、预算不足或对方仍然返回旧归档，都会留下待查项。对于同一个角色，至少两份不同来源、桥记录内容不重复的证据一致，且所有登记来源都给出映射，才能得到 corroborated。不同来源之间对该实体的分歧会产生 conflicting。单条桥路径内出现双向唯一性冲突时，沿用 KFP 010 的整条路径限制。

| 实验 | M0 | M2 |
| --- | --- | --- |
| 两个来源一致 | 已佐证 | 已佐证 |
| 调换账单中 M0 与 M1 的映射 | 冲突 | 已佐证 |
| 恢复原映射并重新求证 | 已佐证 | 映射未变 |

版本更新由新声明触发。省略某个 Provider 不会撤销已有归档，调用方需要主动刷新声明。基础端点快照变更后，应新建 Ontology 并用匹配的新 Study 重新验证。当前没有后台订阅。

## 5. 匿名字段怎样取得业务解释

`ontology.Interpret(ctx, unnamedStudy, minNovel)` 从已有角色出发，比较未命名数据中的字段路径。先剔除提议源在整个词汇表中的证据。剩余来源必须能独立佐证每个映射，并与提议源的桥记录内容不同。新路径还需满足只在留出侧出现的不同实体对数量下限。

联测中，匿名源的 48 个实体对均匹配 owner。交换两个目标时，命中率仍为 100%，但结果会附带一组可追溯的冲突记录。把登记源本身作为匿名输入时只剩一个独立来源，判断保持待证。多个角色都能解释数据时全部返回，调用方可据此继续调查。解释结果不会自动改写词汇表。

## 6. 恢复与边界

`ontology.Save(ctx, archive)` 以内容寻址保存基础快照 ID、解码版本、按角色与来源排序的归档引用和待查状态。使用 `model.OpenOntology(ctx, base, archive, id, archivesByDomain)` 恢复，已验证项从原 Study 重建。缺少必要归档会报错。待查项继续保留，网络凭据和调用历史不在清单内。

目前支持结构化的单条记录、出向角色调查。它不能从任意自然语言生成开放式研究计划，也不能凭无标注数据发明可靠的业务名称。语义路径依赖内存索引，跨信任域隔离、规模上限和在线延迟尚未验证。

## 7. 一笔付款应该进入谁的画像

会员键与账户键可以完全不同。付款事件入库时，适配器需要给出获准的业务角色、当时的目标账户引用和业务对象。事件解码器通过 `attribution.Group(payer, accountRef, "book")` 生成分组。分组包含完整的角色谓词与目标引用，同名账户的另一版本不能自动继承历史事件。解码必须只依赖事件负载与固定定义，变更映射需更新 Definition.Revision。账户正常修订也会切断这一绑定，确认版本连续性之前应重新验证，不能仅凭键名沿用旧画像。

读取时调用 `attribution.Lookup(index, ontology, payer, "m:M0", "book")`。身份与事件使用同一个 Scope，端点证据必须符合 Ontology 的完整性条件，事件证据可以是部分切片。

| 返回状态 | 处理 |
| --- | --- |
| Identity.State 为 pending 或 conflicting | Result 为空，不对该会员归因。查看 Identity.Evidence 并补证 |
| Identity.State 为 corroborated，Result.Value 为 unknown | 身份已核实，当前没有足够的事件证据判定 |
| Identity.State 为 corroborated，Result.Value 为 true 或 false | 按 Profile 的见证与覆盖语义处理，并保留证明 |

Decision 包含身份见证、事件快照 ID 和画像结果。Proof 把角色、身份见证和事件证明合成可比较的摘要，不能替代原始归档。单次查询固定在传入的两份视图上。持续消费的场景可使用下面的订阅接口。见[角色与画像联测](../../semantic/attribution_test.go)。

## 8. 已经使用了旧结论的 Agent 如何得知变化

假设一个 Agent 已经用「M0 支付过这本书」生成了提醒。账单系统宣布身份映射改版，但暂时没有返回新证据。这时付款人归属已失去必要的佐证，应撤回依赖它的提醒。提醒无需等待支付事件再发生一次变化。

在本地用 [attribution.Track](../../profile/attribution/track.go) 同时绑定事件索引、角色视图、具名查询和依赖规则。以下规则只在确有付款时输出提醒所依赖的证明。缺失字段也会被记录为依赖，补证后能重新执行。

```go
queries := map[string]attribution.Query{
    "payment": {Predicate: payer, Key: "m:M0", Object: "book"},
}
rule := dependency.Rule{
    ID: "reminder", Revision: "1",
    Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
        value, ok := v.Projected("payment", "value")
        if !ok || string(value) != string(profile.True) {
            return nil, nil
        }
        proof, _ := v.Projected("payment", "proof")
        return dependency.Fields{"proof": proof}, nil
    },
}
current, err := attribution.Track(ctx, index, ontology, queries, rule)
if err != nil {
    return err
}
next, report, err := current.Refresh(ctx, investigation.Ontology, events)
if err != nil {
    return err
}
```

这里的 `investigation` 是 `Investigation.Run` 返回的 Report。上游提供新版能力但暂无调用预算时，也要传入预算为零得到的新视图。仅身份发生变化可将 `events` 传为 nil。调用方负责确定新旧版本顺序，并一起发布 `next` 和 `report`。读取 `next.Graph().Get("reminder", "proof")` 可判断提醒是否仍然成立，`next.Explain("payment")` 提供身份与事件两条证据链。

| 字段 | 何时读取 |
| --- | --- |
| state | 始终存在。区分待补证、冲突和已佐证 |
| target | 已佐证时可用，包含目标账户的完整 evidence.Ref JSON。按账户行动的规则需要读取它 |
| value | 已佐证时可用。字段缺失表示禁止归因，unknown 表示事件证据不足 |
| complete | 已佐证时可用，表示事件选择范围的覆盖声明 |
| proof | 已佐证时可用。证明更新可能保持同一答案 |

`report.Withdrawn` 以别名列出需撤下的旧证明。身份受阻、目标换人或结论变化都会产生撤回。消费者可按旧证明匹配缓存，避免迟到的撤回误删新答案。同一目标和结论下仅见证改变时，订阅 proof 的规则收到更新，订阅 value 的规则保持复用。订阅别名要随业务使用边界隔离。

`report.ChangedRoles` 包含证据槽变化的角色，`Rechecked` 统计实际重新判断的别名。替换一个来源会复查该角色的订阅，独立角色保留。事件修订按分组复查，覆盖声明变化也会复查没有任何事件的已归因对象。下游传播由 Dependency 按字段决定。身份更新可以保持同一事件快照 ID，消费者不能仅凭 Graph.SnapshotID 跳过刷新。

Tracker 是进程内不可变分支。规则由可信调用方提供，能访问事件快照，须在授权范围内执行。外部轮询、当前订阅版本的发布、跨进程投递与确认由应用管理。取消或规则报错不会发布部分结果，调用方已知有更新但未成功验证时应暂停使用旧结论。详见[撤回与并发分支联测](../../semantic/attribution_track_test.go)。

### 重启后接续归因与撤回

如果付款证明需要在第二天继续使用，应保存本次订阅所依赖的两条证据链。一次身份修订就能让付款失去归属，即使付款记录没有任何改变。用 `Tracker.Save` 返回的清单 ID 标识这次决策。单独保存事件快照 ID 无法区分这些情况。

```go
id, err := current.Save(ctx, checkpoints)
if err != nil {
    return err
}
// 将 id 与消费者已确认的版本一起保存在应用自己的持久化状态中。

restored, err := attribution.Restore(ctx, checkpoints, id, attribution.Bindings{
    Model:      model,
    Definition: paymentDefinition,
    Base:       endpoints,
    Events:     payments,
    Studies:    authorizedStudies,
}, rule)
if err != nil {
    return err
}
before, err := restored.Explain("payment")
if err != nil {
    return err
}
next, impact, err := restored.Refresh(ctx, restored.Ontology(), revisedPayments)
if err != nil {
    return err
}
if proof, ok := impact.Withdrawn["payment"]; ok && proof == before.Proof {
    // 仅撤回仍引用该证明的旧决策，避免误删后续已修订的决定。
}
```

- 保存时先固定 Ontology、Profile 和依赖图，最后发布包含查询、两份快照 ID 和三个子检查点 ID 的不可变清单。失败后可能留下可复用的子记录。清单含业务标识和查询条件，归档须受访问控制。
- 调用方保留端点、事件与各域的证据档案。Base 或 Events 留空时从清单所在档案读取。Studies 按来源域提供有权访问的历史研究。恢复只读本地提供的档案，不联系在线 Agent。已验证的研究丢失时会报错，未完成的请求仍为待证，不能用较新的材料悄悄替换历史结论。
- 仅接收可信清单 ID。恢复按原顺序提供规则，模型、事件解码器和规则语义改变时更新各自修订号。恢复会校验身份路径与字段投影，重建分组路由和订阅边，复用规则输出，不重跑事件解码和规则求值。
- 同一研究从不同进程重开，按端点快照、能力声明、研究 ID、证据快照和验证状态判断变化。事件补发仍会生成新证明。只推进事件时沿用 `restored.Ontology()`，身份有变化时传入新版视图。
- 恢复说明历史决定当时的依据。采取新行动前还需要核对更新和权限。单份清单不记录未投递的撤回消息。需要逐次接收变化时可使用下面的 Feed。

见[跨进程重放、补证、撤回和补发联测](../../semantic/attribution_replay_test.go)。

### 逐次接收画像变化

付款身份可能经历“已确认 → 待补证 → 已确认”，首尾甚至是同一份证明。只比较首尾会漏掉中间的撤回。一个 Feed 让应用按**发布序号**消费每次变化，清单 ID 用来复验证据。应用为租户、用途与分支分配不同名称，按访问权限隔离存储。

发布方先读 `feed.Head(ctx)`，基于返回的清单恢复、调查并刷新，保留读到的序号。第一条记录的预期序号为 0。

```go
feed := attribution.Feed{Store: archive, Name: "orders/payer"}
published, err := feed.Publish(ctx, expected, next)
if err != nil {
    return err
}
if !published {
    // 并发发布者已推进。重新读取 Head 并复核冲突，避免用旧分支覆盖新结论。
}
```

接收方使用稳定的消费者名。用同一个名字的多个进程有机会同时收到同一条变化。

```go
delivery, err := feed.Next(ctx, "reminders", bindings, rule)
if err != nil || delivery == nil {
    return err
}
// 在消费者自己的事务中，以订阅名、消费者名和序号去重。
// 只在事务持久化之后确认。apply 是应用提供的函数。
if err := apply(feed.Name, "reminders", delivery.Sequence(),
    delivery.Changed, delivery.Withdrawn, delivery.Tracker); err != nil {
    return err
}
advanced, err := delivery.Ack(ctx)
if err != nil {
    return err
}
if !advanced {
    // 该序号已由其他处理者确认。重新读取 Next。
}
```

- `Changed` 是排序后的别名集合，第一条包含所有别名，补发证明也会触发变化。仅更新证明时不撤回原动作。目标、真值改变或身份失去佐证时，`Withdrawn` 给出旧证明。相同清单再次发布也有独立序号，需要确认。
- `Next` 先读取消费者进度，再检查已发布头，仅处理紧随确认序号的记录。版本缺口、证据不可读或前驱不匹配均返回错误。恢复需要一个可同时读取前后两个版本的授权档案。停止使用或丢弃历史数据前，先核对所有消费者的进度。
- 发布和确认分别在独立的逻辑键上做条件追加。使用单个 KairosFlux 实例管理同一存储目录。订阅固定范围、查询、模型修订、画像定义及有序规则版本。更换约定应新建 Feed 并显式处理旧订阅的剩余动作。
- 这是本地拉取接口。它提供至少一次读取语义，外部通知、订单等副作用由应用保证幂等。只按证明去重无法区分首尾相同的两次发布。一次确认返回错误时可能已写入，应重新读取进度。历史撤回应按顺序处理，新的不可逆动作仍应复核最新授权与证据。

详见[独立消费者、并发发布和重新归属测试](../../semantic/attribution_feed_test.go)。

### 多个消费者同时追赶

当多个 Agent 在同一个权限范围内跟随同一份订阅时，应用可以为这组消费者建立一个 `FeedReader`。例如，客服提醒与站内通知可能都需要同一笔付款的最新证明。它们分别读取自己的进度。只有两次恢复在时间上重叠，且订阅约定、前驱和目标清单都相同，才合并为一次恢复。

```go
access, revoke := context.WithCancel(serviceContext)
defer revoke()
reader := feed.Bind(access, bindings, rules...)

// 同一个 reader 可以交给该授权范围内的多个并发处理者。
delivery, err := reader.Next(requestContext, "reminders")
if err != nil || delivery == nil {
    return err
}
// 继续逐个消费，完成本地事务后由当前消费者单独调用 delivery.Ack。
```

- 绑定时复制档案映射、事件步骤和规则列表。档案句柄与回调需要支持并发。授权由宿主应用管理，权限变化时先调用 `revoke`，再用新的档案与规则重新绑定。不同授权范围使用独立实例。
- 单个请求取消只退出本次等待。最后一个等待者退出会取消本次恢复。权限上下文结束后拒绝继续读取及新发起的确认。已经交付的材料不能远程收回，已经进入底层写入的确认可能完成。
- 任务结束后移除合并记录，失败不缓存。每个读者实例最多同时执行八项恢复，其余任务可取消地等待。上限只管正在执行的恢复，不限制请求总数、消费游标读取或外部投递。没有取消接口的档案读取要等其自身返回。
- 变更名单和撤回表属于各个调用方。已验证的画像及依赖图按不可变视图使用。消费者进度、确认写入和幂等键都独立。单消费者或互不重叠的查询继续使用 `Feed.Next` 即可。

参见[取消、撤权和阻塞测试](../../profile/attribution/reader_test.go)与[连续补发联测](../../semantic/attribution_feed_test.go)。

跨进程消费者可以通过 [A2A 画像变更技能](../zh-CN/a2a.md#按订阅向另一个进程交付画像撤回)按序接收已发布的撤回和恢复，源端保留原始证明。每个已授权的订阅独立确认。消费者另行负责本地副作用和重放去重。

### 消费者错峰到达

一次付款补发使证据从 A 变成 B，下一次又从 B 变成 C。普通共享读者只合并同时进行的恢复。若两个版本的请求没有重叠，B 会打开两次。可以按授权范围显式选择保留最近一次验证成功的变更。

```go
access, revoke := context.WithCancel(serviceContext)
defer revoke()
reader := feed.BindRecent(access, bindings, rules...)
```

| 读取方式 | 适用场景 | 上一次读取完成后保留的结果 |
| --- | --- | --- |
| `Feed.Next` | 偶尔查一次，直接读归档 | 无 |
| `Feed.Bind` | 多个消费者正在同时追赶 | 无 |
| `Feed.BindRecent` | 连续补发、错峰追赶、可负担两份已恢复视图 | 最近一次变更的差异和至多两个检查点 |

- 每次读取都重新检查消费者进度、已发布的日志头、前驱检查点和订阅约定。只有约定和前后检查点同时相同，才可直接沿用差异。若 A → B 后又回到 B → A，可以沿用两端视图，但会重新计算撤回方向。已确认序号始终独立。
- 读取旧版本也可能替换最近一次变更。高延迟的旧请求不会把新消费者的进度往回移。失败及已取消的恢复结果不进入窗口。窗口未命中时仍需打开历史归档。
- 同一授权期内，窗口命中的历史材料不会重新读盘校验。需要每次重新检查档案可读性时使用普通读者。更换权限、证据存储、模型、规则或租户时，先取消权限上下文，再重新绑定。取消后拒绝后续读取和确认，并异步清空保留的视图。已经交给调用方的数据不受回收控制。
- 保留上限按检查点数量计算。每个检查点包含画像、依赖图和身份依据，体积与规则数和别名数有关。恢复中的临时对象、已交给消费者的对象、底层归档和缓存另计。相同授权范围的消费者可以共享一个读者，无需给每个 HTTP 连接单独创建读者。

参见[授权取消与替换测试](../../profile/attribution/recent_test.go)、[落后消费者重新打开历史](../../semantic/attribution_feed_test.go)和[本地与 A2A 对照](../../semantic/attribution_remote_test.go)。
