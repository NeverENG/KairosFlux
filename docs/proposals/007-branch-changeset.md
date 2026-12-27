# KFP 007 · Branch、ChangeSet 与合入前试算

实验性嵌入式 Go API。基于 [Evidence 与 Snapshot](004-evidence-snapshots.md)、[Summary](005-persistent-summary.md) 和 [Dependency](006-dependency.md)。

两个 Agent 从同一份快照开始。第一个放宽条件 A，第二个放宽条件 B。各自的分支都没有触发信号。合在一起却同时满足了两个条件，改变了信号和报告。按键比较只能得出两个字段互不重叠，KairosFlux 还会列出这两个合入后新出现的结果，留给调用方审核。

## 1. 固定事实，分支修改解释

- **Basis** 固定已归档的 Snapshot ID 和只读投影。可以传入 profile.Index.Project 生成的投影。来源、证据、已封存的 Summary 保持原样。
- **Claim** 是可增删的命名认知字段，例如分类假设、解释、参数或策略选择。值是字节串，删除保留墓碑。规则通过 View.Projected(branch.Space, key) 读取这些字段。
- **Commit** 引用 Basis、认知状态和依赖图检查点，记录作者与有序父提交。内容相同的提交共享 ID。Agent 名称是审计标签，身份认证由调用方负责。
- **Branch** 是名字、已发布序号和提交 ID 的不可变句柄。Fork 只创建一个指向同一提交的头。后续 Edit 和 Preview 都生成候选计划，Apply 才推进名字对应的头。

同一分支族共用一份有序规则定义。分支可以选择不同的策略参数或已注册规则的不同执行路径。当前不合并任意代码、模型权重、不同证据快照或上游数据库里的写入。

## 2. 从实际读取判断决定是否仍然成立

一个 Agent 为“允许上线”写说明时，读取了 decision.pass。另一个 Agent 调整了阈值。预览会在目标分支的依赖图上试算合成状态。

| 观察 | 处理 |
| --- | --- |
| 阈值变化，pass 没变 | 只读取 pass 的说明仍可保留 |
| pass 改变 | Conflicts 指出需要重新判断的说明及具体读取地址 |
| 原先读取的缺失字段被补入 | 缺失和存在不同，触发依据冲突 |
| 规则从读取 A 改为 B，输出相同 | Rewired 记录读取集变化，后续订阅转向 B |
| 合成输出与两个父提交都不同 | Combined 要求显式审核 |

Edit 回调由 Graph.Observe 追踪。一次回调返回的所有字段共享读取集。应拆分无关决定，避免把一项决定的依据绑定到其他字段。只有通过传入的 View 读取的内容才会被追踪。闭包、网络和模型上下文中的隐式依据需要调用方显式带入。回调和规则应无外部副作用。

检查对象是**保留的决定**。预览将每个保留字段在所属父提交中观察的地址，与候选状态的同一地址逐一比较。两边都检查。检查边界在提交之间，同一批主动改写的字段由作者一起负责。它能识别可观察值的变化，无法判定两段自然语言是否在含义上矛盾。

## 3. 三方合并

1. 从两个头沿父边追溯，选取唯一不被其他共同祖先包含的共同祖先。多个同等候选返回 ErrBase，不按时间戳猜测。来源已被包含时返回 ErrAlreadyMerged。
2. 依次比较 Base、Target、Source 的字段。值、墓碑和读取集均参与比较。两边同时修改且结果不同会阻止试算。PreviewWith 可以按键选择 KeepTarget 或 TakeSource，未解决的键继续阻塞。
3. 在目标图上运行一次增量 Refresh。固定快照对象相同时跳过证据清单差分。只调度变化字段的读者，输出不变就停止下游传播。
4. 验证保留决定的前提。若说明依赖的输出已改变，选择字段版本无法绕过此检查。应在对应分支重新形成该决定，或明确撤回后再次预览。
5. 将所有相对目标变化的输出与来源对照。若值或存在性也不同于来源，就属于 Combined。普通 Apply 返回 ErrReview。审核后可调用 ApplyReviewed，仍然不能越过 ErrConflict。
6. 保存候选图、状态和提交，以原序号条件更新目标头。目标已前进返回 ErrStale，应重新 Open 并预览。来源按预览时的提交固定，之后的来源更新留待下一次合并。

### 如何读 ChangeSet

| 字段 | 含义 |
| --- | --- |
| Base / Target / Source | 合并依据的三个提交 ID |
| Changes | 从祖先到来源的净修改，包括读取集 |
| Applied | 候选相对目标实际改变的字段，尚未发布 |
| Conflicts | 直接写冲突的三个版本，或失去前提的分支、字段和读取地址 |
| Impact | 本轮执行了哪些规则、直接原因、改变的输出和复用规则数 |
| Rewired | 读取路径发生变化的规则 |
| Combined | 两个父提交均未给出的输出地址 |

当写冲突未解决时，Candidate 为空，Impact 不可用。预览报告是独立副本，修改显示字段不会修改候选状态或取消审核要求。可用 Candidate().Get 查询试算后的输出。

## 4. 接入示例

以下片段假设 db 为单机嵌入式引擎，snap 已在其中归档，rules 是有序 dependency.Rule 列表，使用 branch.Space 中的参数。

```go
main, err := branch.Create(ctx, db, "main", "owner",
    dependency.Input{Snapshot: snap}, rules...)
if err != nil { return err }

research, err := main.Fork(ctx, "research")
if err != nil { return err }

edit, err := research.Edit(ctx, "analyst",
    func(v *dependency.View) ([]branch.Edit, error) {
        if !v.Complete("quotes") { return nil, evidence.ErrInvalid }
        return []branch.Edit{{Key: "threshold", Value: []byte("0.7")}}, nil
    })
if err != nil { return err }
research, err = edit.Apply(ctx)
if err != nil { return err }

plan, err := main.Preview(ctx, research, "reviewer")
if err != nil { return err }
// 展示 plan.ChangeSet。普通合入在有冲突或需要审核时返回错误。
merged, err := plan.Apply(ctx)
if err != nil { return err }
```

重启后调用 branch.Open(ctx, db, "main", rules...)，用相同规则 ID、版本与顺序恢复图，无需执行 Eval。branch.Checkout(ctx, db, commitID, rules...) 可打开历史提交，先 Fork 再发布。读取历史提交的 Claim 可查看依据和墓碑。

## 5. 持久化与成本

分支记录使用 kf:branch:v1: 前缀和现有 WAL、LSM、版本化条件写入。图仍使用 KFP 006 的归档。CurrentVersion 只读取已发布指针并检查该版本的负载摘要，跳过尚未发布的版本。合并基准搜索只遍历提交头，再读取共同祖先的字段状态。

发布只对单个目标头实施条件更新。适用范围为同一可信嵌入式引擎。失败或竞争可能留下不可达内容，当前没有自动垃圾回收。预览不写归档，但会调用受影响的计算函数。认知状态和图按完整检查点保存，历史遍历和保留决定的验证仍有线性成本。当前没有后台 Agent 调度、跨进程锁或分布式多头事务。

## 6. 复验

```sh
go test ./branch -count=1 -v
go test ./service -run TestCurrentVersionRequiresPublishedPointer
go test -race ./branch ./dependency ./profile ./evidence ./service
```

测试覆盖双亲均未产生的输出、双方的读取前提、写入与删除冲突、选边后的再次检查、分支并发推进、历史检出、交叉合并、同值换依赖和重启恢复。
