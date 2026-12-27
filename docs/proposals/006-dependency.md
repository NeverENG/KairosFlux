# KFP 006 · 从实际读取到增量失效传播

实验性嵌入式 API。延续 [跨源快照](004-evidence-snapshots.md) 和 [持久化摘要](005-persistent-summary.md)。

一份报告引用了“信号出现后得到确认”的判断和两条原始记录。行情源把确认记录重新发布了一次，版本号变了，字节没变。使用判断做筛选的因子可以继续使用缓存，显示原始引用的报告需要更新。两者读取同一个画像，但对修订的反应不同。

## 1. 让一次读取决定下一次失效

规则在执行中通过 dependency.View 读入数据。内核记录这一次真正读取的地址，维护从地址到规则的反向索引。规则没有读取的字段不会触发该规则。

| 读取 | 触发条件 |
| --- | --- |
| Payload(source, key) | 新增、撤回或内容摘要变化 |
| Pin(source, key) | 精确版本身份变化，包括相同内容重新发布 |
| Keys(source) | 该源的键集合变化 |
| Complete(source) | 该源的完整性声明变化 |
| Position(source) | 上游游标变化 |
| Projected(alias, field) | 外部投影字段出现、消失或字节变化 |
| Get(rule, field) | 前置规则的一个输出字段出现、消失或字节变化 |

缺失也会建立依赖。存在但长度为零的字段与缺失字段有区别。已知源上的缺键可以等待补录，未声明的源会使计算失败。枚举键只订阅集合，处理内容时应继续调用 Payload。涉及“不存在”的业务结论还应读取 Complete，覆盖不足时由规则表达不确定性。

## 2. 传播和停止

每次刷新都从一个不可变分支出发。图按以下顺序执行。

1. Snapshot.Diff 产生精确版本差分。按源比较覆盖和游标，按字段比较投影。
2. 通过旧反向索引，只把直接读取变化字段的规则加入最小堆。规则注册顺序必须满足拓扑顺序。自引用、前向读取及未知前置规则会使整批失败。
3. 规则从新分支读取已经更新的前置输出。多条路径汇合时保留所有直接原因，只运行一次。
4. 比较旧输出与新输出。只传播变化字段。记录了执行但 Changed 为空，表示在此停止。
5. 单独比较旧读取集与新读取集。即使输出完全相同，也要移除过期的边并建立新边。

例如规则根据配置从 A 切换到 B，二者当前值恰好都是 7。下游消费者无需重新计算。下一次 A 变化不再触发该规则，B 变化会触发。只比较输出而保留旧读取集，会在后续修订中产生错误缓存。

Graph.Reads 可查询一个结果的直接依据，Graph.Subscribers 可反查一个地址的直接读者。Report.Steps 按执行顺序列出 Rule、Causes、Changed。Reused 只统计完全未执行的规则。直接原因沿 Output 地址向前追溯可解释整条传播路径。因子执行错误或上下文取消时，不发布半完成的新图。旧图可以继续读取或推进另一条分支。

### 解释为何触发时，保留哪些事实

读取集回答「这条规则看过什么」，包括当时不存在的字段。直接原因回答「这次有哪些已订阅的字段发生变化」。即使一次求值反复查同一字段，它在两个列表中都至多出现一次。一次改动可以同时来自多个上游，各原因按读取地址排序，顺序与上游到达次序无关。

[View](../../dependency/view.go) 对短读取集直接在结果切片中去重。遇到第九个不同地址时才建立辅助索引，避免宽规则反复遍历整个读取集。每次差分对同一地址只发送一次变动，每个订阅列表中同一规则只出现一次，因而调度时可以直接积累原因。返回给调用方的原因列表与图中保存的读取集相互独立。更改报告不会影响下一次传播。

### 旧分支如何保留

图将拓扑顺序中相邻的 64 条规则放在同一内存页中，末页按实际条数分配。一次刷新有规则需要重算时才复制页目录。第一次写入某页时复制这一页的节点头，未变的输出字节和读取集仍由新旧分支共享。各页独立分配，避免仅保留一页时连带保留其余旧节点。

最小堆总是先弹出序号最小的待执行规则，新增订阅者只能位于其后。因此写入位置严格向前，记住当前可写页即可保证同页只复制一次。规则失败或调用取消会丢弃新分支，原分支仍可查询。保存检查点时按拓扑顺序重新拼成 v1 的扁平数组。页大小属于内存实现细节，不参与检查点标识。

### 一次改动如何移交大量订阅

一个付款提醒可以从会员 A 的付款证明改读会员 B 的证明，而「存在付款」依然为真。只使用布尔结果的规则可以继续复用，证明需要跟随新付款人。下一次更换 B 的凭证时，仍需触发这条提醒规则。实际示例见 [跨源付款人联测](../../semantic/attribution_track_test.go)。

[反向索引](../../dependency/subscribers.go) 按读取地址分桶，记录每个字段的有序订阅者。一次刷新始终通过旧索引调度。规则在新分支上求值，合并比较前后两份有序读取集，将成员变化记录到对应字段。每条规则至多运行一次，所以每个字段的变更列表天然按拓扑序排列，且没有重复项。

全部规则成功后，每个变化字段只合并一次订阅者列表，每个命中桶只复制一次。同一个字段上即使有数千人同时改读，也无需逐条复制整个列表。每次刷新只在最终发布时切换到新索引。取消或失败不会影响旧分支。归档仍保存正向读取集，恢复时按规则顺序重建反向索引。

## 3. 画像的四个观察面

Index.Project 可以为通用图导出一个命名分组。Index.Track 把一份画像和下游图绑定，统一推进和恢复。

| 字段 | 内容 |
| --- | --- |
| value | true、false 或 unknown |
| witness | 确定和可能两条见证路径的 JSON |
| complete | 当前窗口的整体覆盖声明 |
| proof | 当前证明的 SHA-256 指纹 |

肯定结论的 proof 绑定确定匹配路径，否定或未知结论还依赖窗口内全部版本和覆盖声明。指纹包含分组、规则版本、步骤及窗口。它标识当前选用的证明。更早的匹配替换了首选见证时，旧证明仍可能成立。需要判断旧证明是否已失效时，应查看 Profile.Groups[group].ProofInvalidated。

修订按旧事件和新事件定位分组。内容相同的版本替换复用解码结果，动作相同的区间复用 Summary 并重绑版本。只有覆盖发生变化时直接使用现有路径长度重新判断。即便绑定的分组从未出现过，完整性下降也会把其 False 更新为 Unknown。

### 接入示例

假定 index 已由 profile.Build 产生，next 是调用方选择的新快照。规则的返回值应具有稳定的字节表示。

```go
groups := map[string]profile.Group{
    "signal": {Subject: "asset:42"},
}
rules := []dependency.Rule{
    {
        ID: "filter", Revision: "v1",
        Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
            value, ok := v.Projected("signal", "value")
            if !ok { return nil, dependency.ErrInvalid }
            return dependency.Fields{"decision": value}, nil
        },
    },
    {
        ID: "citation", Revision: "v1",
        Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
            decision, _ := v.Get("filter", "decision")
            if string(decision) != "true" { return dependency.Fields{}, nil }
            path, _ := v.Projected("signal", "witness")
            return dependency.Fields{"evidence": path}, nil
        },
    },
}
tracker, err := index.Track(ctx, groups, rules...)
if err != nil { return err }
updated, report, err := tracker.Refresh(ctx, next)
if err != nil { return err }
receipt, err := updated.Save(ctx, db)
if err != nil { return err }

// 保存 receipt。重启后使用相同的规则定义和分组绑定。
restored, err := profile.RestoreTracker(ctx, db, receipt, def, groups, rules...)
if err != nil { return err }
```

不使用画像时，直接调用 dependency.Build(ctx, dependency.Input{Snapshot: snap}, rules...)。多个画像或其他计算引擎可以在同一 Input.Projections 中发布同一快照的不同字段集合。Graph.Refresh 接收完整投影，省略已有字段表示撤回。投影别名必须唯一。

### 只更新变化的别名

当生产者能确定全部变化范围时，使用 [Graph.Apply](../../dependency/patch.go)。例如一条新证据使付款人暂时无法确认，同时另一个投影被删除。

```go
patch := dependency.ProjectionDelta{
    Before: graph.SnapshotID(),
    After:  nextCut.ID(),
    Replace: map[string]dependency.Fields{
        "payer": {"state": []byte("pending")},
        "expired": nil,
    },
}
next, report, err := graph.Apply(ctx, nextCut, patch)
```

- 省略别名表示沿用原值。列出的别名按整组字段替换，所以上例会撤回 payer 曾经发布的 value、target 和 proof。nil 删除别名，空字段表保留别名，长度为零的字节串仍然表示字段存在。
- 图校验前后快照 ID，并对底层证据执行通常的快照差分。证据和投影变化汇合到同一传播队列。一次调用中每条受影响的规则最多执行一次。出错时保留旧图，不发布部分结果。
- 身份变化可以沿用同一事件快照 ID。调用方必须在产生差分的原分支上应用更新。只凭事件快照 ID 无法识别两个持有不同投影的分支。对省略部分是否有效没有把握时，请提供完整投影给 Refresh。
- 内部按别名分桶，只复制命中的桶并冻结新字段。桶数量由初次绑定规模决定，后续大量新增别名可以通过一次完整刷新重新分桶。保存时仍按扁平字段表生成检查点，布局和进程内散列种子不进入归档。
- Profile.Tracker 也使用稀疏更新。同一分组的多个别名共用一次证明计算，恢复检查点时从订阅声明重建反向索引。
- [跨源画像订阅](../../profile/attribution/track.go) 为已佐证对象维护从事件分组到查询别名的反向索引。包括暂无事件的分组，便于识别第一笔补录。事件更新可直接访问相关订阅。角色改版需要重建受影响的归属，覆盖声明变化时要复查全部已绑定对象。

## 4. 持久化与边界

Graph.Save 通过现有版本化存储把输出与实际读取集封存到 kf:dependency:v1: 前缀。Graph.Restore 校验快照 ID、投影摘要、规则名称、版本及顺序，恢复正向边并重建反向索引，过程中不执行规则。Tracker.Save 成功后返回快照、画像、依赖图三个 ID。应保留同一归档中的原始快照并持久保存这张回执。各记录分别写入，失败可能留下孤立记录。

- 规则必须是确定性、无外部副作用的函数。View 只在本次同步计算内有效。读取系统时间、网络、闭包内的可变配置等不会自动登记。应先将这些输入版本化。实现变化需提升 Revision 并重建。
- 模型调用、通知、交易等外部执行不在规则回调中进行。可以由上层消费已成功发布的差分。当前需主动调用 Refresh，没有后台订阅服务。
- 规则执行按需进行。快照 Diff 仍线性比较清单，Tracker 的画像和图分别校验差分。稀疏更新时会复制目录和命中页，规则读取集改变时还要复制命中的反向索引桶，合并对应的订阅者列表，非肯定证明可能遍历整组记录。检查点仍整图保存。不能从未执行规则的比例推导端到端加速比。

## 5. 复验

```sh
go test ./dependency -count=1
go test ./dependency -run '^$' -bench '^BenchmarkRuleFanout$' -benchtime=128x -count=3 -benchmem
go test ./profile -run TestTrackedProfileAfterRestart -v
go test -race ./dependency ./profile ./evidence ./service
```

固定种子的 300 轮随机修订逐轮比较全部节点输出、读取集和反向索引。嵌入式重启测试绑定五个规则，依次验证同内容换版本、结论翻转、否定证明输入增加、覆盖下降和仅游标前进。每步分别执行 2、3、1、4、0 个规则。
